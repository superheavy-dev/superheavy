use std::error::Error;
use std::ffi::OsString;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand, ValueEnum};
use superheavy_core::Bypass;
use superheavy_estimate::cli::{self as estimate, EstimateArgs};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use superheavy_telemetry::{Event, Exit, Product, Telemetry};
use tokio::signal::unix::{SignalKind, signal};

#[derive(Parser, Debug)]
#[command(
    name = "superheavy",
    version,
    about = "Superheavy is an open-source read cache for Snowflake.",
    propagate_version = true,
    subcommand_required = true,
    arg_required_else_help = true
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    #[command(about = estimate::ABOUT, long_about = estimate::LONG_ABOUT)]
    Estimate(EstimateArgs),
    /// Plan, approve and run the copy of the Snowflake tables Superheavy serves
    #[command(subcommand, arg_required_else_help = true, long_about = superheavy_sync::LONG_ABOUT)]
    Sync(superheavy_sync::Command),
    /// Run Superheavy's servers from a superheavy.toml
    #[command(
        long_about = "Run Superheavy's servers from a superheavy.toml.\n\nWith listen set, Snowflake drivers connect to the address it prints; with [pgwire] set,\nPostgres clients connect to the address it prints. Both answer from the same copy and the\nsame local cache. Set bypass = true in the file to send every Snowflake query live to\nSnowflake; the change applies within a second, or at once on SIGHUP, with no restart and\nno dropped connection."
    )]
    Serve {
        /// Superheavy's configuration file
        #[arg(value_name = "CONFIG.TOML")]
        config: PathBuf,
        /// Which of the configured servers to run
        #[arg(long, value_enum, default_value_t = Role::All)]
        role: Role,
    },
    /// Show or change whether anonymous usage telemetry is sent
    #[command(
        long_about = "Show or change whether anonymous usage telemetry is sent.\n\nstatus says whether it is on and why, enable and disable turn it on and off for this user\naccount, and show prints the last batches the collector accepted. Every field is listed at\nhttps://superheavy.dev/docs/telemetry."
    )]
    Telemetry {
        #[arg(value_parser = ["status", "enable", "disable", "show"])]
        action: String,
    },
}

fn main() -> ExitCode {
    superheavy_telemetry::serve_sender();
    let argv: Vec<OsString> = std::env::args_os().collect();
    let tracked = tracked(&argv);
    let flags = flags_given(&argv);
    let matches = match Cli::command().try_get_matches_from(&argv) {
        Ok(matches) => matches,
        Err(e) => {
            if let Some((product, name)) = tracked
                && e.use_stderr()
            {
                let mut telemetry = Telemetry::start(product);
                let event = command_event(&telemetry, name, flags, None, Exit::UsageError, None);
                telemetry.record(event);
                telemetry.finish();
            }
            e.exit();
        }
    };
    let command = Cli::from_arg_matches(&matches)
        .unwrap_or_else(|e| e.exit())
        .command;
    let mut telemetry = tracked.map(|(product, _)| match &command {
        Command::Sync(superheavy_sync::Command::Run { root, .. }) => {
            Telemetry::start_in_root(product, root)
        }
        _ => Telemetry::start(product),
    });
    let mut finished = None;
    let (days, result) = match command {
        Command::Estimate(args) => {
            let days = Some(args.days);
            let mut estimate = None;
            let result = run_estimate(args, &mut estimate);
            finished = estimate.map(Event::Estimate);
            (days, result)
        }
        Command::Sync(command) => {
            let days = match &command {
                superheavy_sync::Command::Plan { days, .. } => Some(*days),
                _ => None,
            };
            let off = Telemetry::off(Product::Sync);
            let sending = telemetry.as_ref().unwrap_or(&off);
            (days, superheavy_sync::run(command, sending, &mut finished))
        }
        Command::Serve { config, role } => (None, run_server(config, role)),
        Command::Telemetry { action } => {
            return superheavy_telemetry::command(std::slice::from_ref(&action));
        }
    };
    let (code, exit, error_kind) = match &result {
        Ok(()) => (ExitCode::SUCCESS, Exit::Ok, None),
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::Interrupted) =>
        {
            (ExitCode::from(130), Exit::Interrupted, None)
        }
        Err(e) => {
            eprintln!("error: {e}");
            (
                ExitCode::FAILURE,
                Exit::Failed,
                Some(superheavy_telemetry::error_kind(e.as_ref())),
            )
        }
    };
    if let (Some((_, name)), Some(mut telemetry)) = (tracked, telemetry.take()) {
        let event = command_event(&telemetry, name, flags, days, exit, error_kind);
        telemetry.record(event);
        if let Some(event) = finished {
            telemetry.record(event);
        }
        telemetry.finish();
    }
    code
}

/// The product and command name telemetry reports ARGV under, read before parsing so that a
/// usage error is reported too.
fn tracked(argv: &[OsString]) -> Option<(Product, &'static str)> {
    let word = |i: usize| argv.get(i).and_then(|a| a.to_str());
    match (word(1)?, word(2)) {
        ("estimate", _) => Some((Product::Estimate, "estimate")),
        ("sync", Some("plan")) => Some((Product::Sync, "sync_plan")),
        ("sync", Some("approve")) => Some((Product::Sync, "sync_approve")),
        ("sync", Some("run")) => Some((Product::Sync, "sync_run")),
        _ => None,
    }
}

/// The reported flags given on ARGV for its innermost subcommand, in the order that subcommand
/// defines them; read even when ARGV does not parse, and never from a value.
fn flags_given(argv: &[OsString]) -> Vec<String> {
    let Ok(matches) = Cli::command()
        .ignore_errors(true)
        .try_get_matches_from(argv)
    else {
        return Vec::new();
    };
    let mut command = Cli::command();
    let mut matches = &matches;
    while let Some((name, sub)) = matches.subcommand() {
        let Some(found) = command.find_subcommand(name) else {
            return Vec::new();
        };
        command = found.clone();
        matches = sub;
    }
    command
        .get_arguments()
        .map(|a| a.get_id().as_str())
        .filter(|id| matches.value_source(id) == Some(ValueSource::CommandLine))
        .filter(|id| superheavy_telemetry::FLAGS.contains(id))
        .map(str::to_string)
        .collect()
}

fn command_event(
    telemetry: &Telemetry,
    command: &'static str,
    flags: Vec<String>,
    days: Option<u32>,
    exit: Exit,
    error_kind: Option<String>,
) -> Event {
    Event::Command(superheavy_telemetry::Command {
        command,
        flags,
        days,
        duration_ms: telemetry.elapsed_ms(),
        exit,
        error_kind,
    })
}

fn run_estimate(
    args: EstimateArgs,
    finished: &mut Option<superheavy_telemetry::Estimate>,
) -> Result<(), Box<dyn Error>> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
        .block_on(estimate::run(args, finished))
}

const SERVE_REPORT_EVERY: Duration = Duration::from_secs(24 * 60 * 60);

const REREAD_EVERY: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Role {
    /// Every server the file configures
    All,
    /// Only the server for Snowflake drivers, set by listen
    Serve,
    /// Only the Postgres listener, set by [pgwire]
    Pgwire,
}

fn run_server(path: PathBuf, role: Role) -> Result<(), Box<dyn Error>> {
    let config = Config::load(&path)?;
    let runs_serve = role != Role::Pgwire && config.serve.is_some();
    let pgwire = match role {
        Role::Serve => None,
        _ => superheavy_pgwire::config::Config::of(&config),
    };
    if role == Role::Serve && !runs_serve {
        return Err(format!("{}: --role serve needs listen", path.display()).into());
    }
    if role == Role::Pgwire && pgwire.is_none() {
        return Err(format!("{}: --role pgwire needs [pgwire]", path.display()).into());
    }
    let root = config.copy.as_ref().map(|m| m.work_dir.clone());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
        .block_on(async {
            let mut stop = std::pin::pin!(shutdown()?);
            let mut hangup = signal(SignalKind::hangup())?;
            let reader = match &config.copy {
                Some(mirror) if runs_serve || pgwire.is_some() => {
                    Some(superheavy_frontdoor::serving::Reader::open(mirror).await?)
                }
                _ => None,
            };
            let bypass = Bypass::new(config.bypass);
            let dashboard = match (&config.ui, &config.serve) {
                (Some(ui), Some(serve)) if runs_serve => {
                    let peers = match ui.peers_dns.as_deref() {
                        None | Some("") => None,
                        Some(name) => Some(
                            name.parse::<superheavy_dashboard::Peers>()
                                .map_err(|e| format!("[ui] peers_dns = {name:?}: {e}"))?,
                        ),
                    };
                    let listener = tokio::net::TcpListener::bind(ui.listen)
                        .await
                        .map_err(|e| {
                            format!("listening for the dashboard on {}: {e}", ui.listen)
                        })?;
                    let mirror = reader.as_ref().map(|reader| superheavy_dashboard::Mirror {
                        catalog: superheavy_core::FileCatalog::new(reader.store.clone()),
                        source: superheavy_core::SourceId(reader.mirror.source.clone()),
                        bypass: bypass.clone(),
                    });
                    Some((
                        listener,
                        serve.clients.allow.clone(),
                        mirror,
                        ui.estimate.clone(),
                        peers,
                    ))
                }
                _ => None,
            };
            let front_door = match runs_serve {
                true => Some(tokio::select! {
                    bound = FrontDoor::bind_with(&config, reader.clone(), bypass.clone()) => bound?,
                    () = &mut stop => return Ok(()),
                }),
                false => None,
            };
            let first_read = if front_door.is_some() && bypass.is_on() {
                superheavy_pgwire::FirstRead::Retried
            } else {
                superheavy_pgwire::FirstRead::Required
            };
            let pgwire = match (pgwire, &reader) {
                (Some(pgwire), Some(reader)) => Some(tokio::select! {
                    bound = superheavy_pgwire::Server::bind_with(&pgwire, reader.clone(), first_read) => bound?,
                    () = &mut stop => return Ok(()),
                }),
                _ => None,
            };
            if let Some(front_door) = &front_door {
                println!("superheavy listening on {}", front_door.local_addr());
                if let Some(addr) = front_door.metrics_addr() {
                    println!("metrics on http://{addr}/metrics");
                }
            }
            if let Some(pgwire) = &pgwire {
                println!("postgres listening on {}", pgwire.local_addr());
            }
            let switch = front_door.as_ref().and_then(FrontDoor::bypass);
            if let Some(switch) = switch.clone() {
                tokio::spawn(async move {
                    let mut failed = None;
                    loop {
                        tokio::select! {
                            () = tokio::time::sleep(REREAD_EVERY) => {}
                            _ = hangup.recv() => {}
                        }
                        match Config::load(&path) {
                            Ok(Config { bypass: on, .. }) => {
                                failed = None;
                                if switch.set(on) != on {
                                    let _ = writeln!(std::io::stdout(), "{}", bypass_line(on));
                                }
                            }
                            Err(e) => {
                                let e = e.to_string();
                                if failed.as_ref() != Some(&e) {
                                    let _ = writeln!(std::io::stderr(), "bypass unchanged: {e}");
                                    failed = Some(e);
                                }
                            }
                        }
                    }
                });
            }
            let fallbacks = front_door.as_ref().map(FrontDoor::fallbacks);
            let telemetry = match (&root, &fallbacks) {
                (Some(root), Some(_)) if config.telemetry => {
                    Telemetry::start_in_root(Product::Serve, root)
                }
                _ => Telemetry::off(Product::Serve),
            };
            if let Some(fallbacks) = &fallbacks {
                fallbacks.set_counting(telemetry.sends());
            }
            if let (Some((listener, allow, mirror, estimate, peers)), Some(fallbacks)) =
                (dashboard, &fallbacks)
            {
                println!("dashboard on http://{}", listener.local_addr()?);
                let dashboard = superheavy_dashboard::Dashboard::new(
                    fallbacks.clone(),
                    allow,
                    mirror,
                    estimate,
                );
                tokio::spawn(superheavy_dashboard::serve(
                    listener,
                    Arc::new(match peers {
                        Some(peers) => dashboard.with_peers(peers),
                        None => dashboard,
                    }),
                ));
            }
            if switch.is_some_and(|s| s.is_on()) {
                let _ = writeln!(std::io::stdout(), "{}", bypass_line(true));
            }
            let serve = async {
                let front_door = async {
                    match front_door {
                        Some(front_door) => front_door.serve().await,
                        None => std::future::pending().await,
                    }
                };
                let pgwire = async {
                    match pgwire {
                        Some(pgwire) => pgwire.serve().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    () = front_door => {}
                    () = pgwire => {}
                    () = stop => {}
                }
            };
            match &fallbacks {
                Some(fallbacks) => {
                    superheavy_telemetry::report_while(
                        fallbacks,
                        SERVE_REPORT_EVERY,
                        |statements| telemetry.send(&[Event::ServeStatements(statements)]),
                        serve,
                    )
                    .await;
                }
                None => serve.await,
            }
            Ok(())
        })
}

fn bypass_line(on: bool) -> &'static str {
    if on {
        "bypass on: every Snowflake query goes live to Snowflake"
    } else {
        "bypass off: Superheavy answers eligible queries from the copy"
    }
}

/// Resolves on SIGTERM or SIGINT. The handlers are installed before this returns, so a signal
/// sent after it returns is never lost.
fn shutdown() -> std::io::Result<impl Future<Output = ()>> {
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    fn parse(line: &str) -> Result<Command, ErrorKind> {
        Cli::try_parse_from(line.split_whitespace())
            .map(|cli| cli.command)
            .map_err(|e| e.kind())
    }

    fn flags(line: &str) -> Vec<String> {
        flags_given(
            &line
                .split_whitespace()
                .map(OsString::from)
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn the_flags_sent_are_the_options_given_never_their_values() {
        assert_eq!(
            flags("superheavy sync plan --days 3 --include DB.S.ROOT"),
            ["days", "include"]
        );
        assert_eq!(
            flags("superheavy sync plan --credit-price 1 --days 366 --plan --root"),
            ["credit_price", "days", "root", "plan"]
        );
        assert_eq!(
            flags("superheavy estimate -c prod --yes --days 7 --json"),
            ["connection", "days", "json", "yes"]
        );
        assert_eq!(
            flags("superheavy sync approve --revision 0f --plan p.json DB.S.T"),
            ["revision", "plan"]
        );
        assert!(flags("superheavy serve superheavy.toml").is_empty());
    }

    #[test]
    fn the_command_definition_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn estimate_takes_the_flags_it_always_took() {
        let Ok(Command::Estimate(args)) = parse(
            "superheavy estimate -c prod --credit-price 2.6 --days 14 --commitment 120000 \
             --commitment-end 2027-06-30 --out figures.csv --json --yes",
        ) else {
            panic!("estimate did not parse");
        };
        assert_eq!(args.connection.as_deref(), Some("prod"));
        assert_eq!(args.credit_price, Some(2.6));
        assert_eq!(args.days, 14);
        assert_eq!(args.commitment, Some(120000.0));
        assert_eq!(args.commitment_end.as_deref(), Some("2027-06-30"));
        assert_eq!(args.out, Some(PathBuf::from("figures.csv")));
        assert!(args.json && args.yes && !args.show_sql);

        let Ok(Command::Estimate(args)) = parse("superheavy estimate") else {
            panic!("a bare estimate did not parse");
        };
        assert_eq!(args.days, 30);
        assert!(args.connection.is_none() && args.out.is_none());
    }

    #[test]
    fn estimate_refuses_what_it_always_refused() {
        for line in [
            "superheavy estimate --days 0",
            "superheavy estimate --days 366",
            "superheavy estimate --credit-price -1",
            "superheavy estimate --commitment 100",
            "superheavy estimate --commitment-end 2027-01-01",
            "superheavy estimate --commitment 100 --commitment-end 2027-13-01",
            "superheavy estimate DB.S.T",
        ] {
            assert!(parse(line).is_err(), "{line}");
        }
    }

    #[test]
    fn sync_takes_plan_approve_and_run() {
        let Ok(Command::Sync(superheavy_sync::Command::Plan {
            credit_price_usd,
            days,
            include,
            exclude,
            plan,
            ..
        })) = parse(
            "superheavy sync plan --credit-price 3 --include DB.S.A --include DB.S.B --exclude DB.S.C",
        )
        else {
            panic!("sync plan did not parse");
        };
        assert_eq!(credit_price_usd, 3.0);
        assert_eq!(days, 7);
        assert_eq!(include, ["DB.S.A", "DB.S.B"]);
        assert_eq!(exclude, ["DB.S.C"]);
        assert_eq!(plan, PathBuf::from("superheavy-plan.json"));

        let Ok(Command::Sync(superheavy_sync::Command::Approve {
            revision,
            plan,
            tables,
        })) = parse("superheavy sync approve --revision 0f --plan p.json DB.S.A DB.S.B")
        else {
            panic!("sync approve did not parse");
        };
        assert_eq!(revision, "0f");
        assert_eq!(plan, PathBuf::from("p.json"));
        assert_eq!(tables, ["DB.S.A", "DB.S.B"]);

        let Ok(Command::Sync(superheavy_sync::Command::Run { root, plan })) =
            parse("superheavy sync run --root mirror")
        else {
            panic!("sync run did not parse");
        };
        assert_eq!(root, PathBuf::from("mirror"));
        assert_eq!(plan, PathBuf::from("superheavy-plan.json"));
    }

    #[test]
    fn serve_takes_one_configuration_file() {
        assert!(matches!(
            parse("superheavy serve superheavy.toml"),
            Ok(Command::Serve { config, role: Role::All }) if config.as_os_str() == "superheavy.toml"
        ));
        assert!(parse("superheavy serve").is_err());
        assert!(parse("superheavy serve a.toml b.toml").is_err());
    }

    #[test]
    fn serve_takes_a_role() {
        for (word, role) in [
            ("all", Role::All),
            ("serve", Role::Serve),
            ("pgwire", Role::Pgwire),
        ] {
            assert!(
                matches!(
                    parse(&format!("superheavy serve --role {word} superheavy.toml")),
                    Ok(Command::Serve { role: parsed, .. }) if parsed == role
                ),
                "{word}"
            );
        }
        assert_eq!(
            parse("superheavy serve --role sync superheavy.toml").err(),
            Some(ErrorKind::InvalidValue)
        );
    }

    #[test]
    fn the_old_binary_names_and_bare_commands_are_not_commands() {
        for line in ["superheavy", "superheavy sync"] {
            assert_eq!(
                parse(line).err(),
                Some(ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand),
                "{line}"
            );
        }
        for line in [
            "superheavy plan --credit-price 3",
            "superheavy run --root mirror",
            "superheavy sync mirror DB.S.T",
            "superheavy front-door superheavy.toml",
            "superheavy pgwire pgwire.toml",
            "superheavy bypass on superheavy.toml",
            "superheavy superheavy-estimate",
            "superheavy superheavy-sync plan --credit-price 3",
        ] {
            assert_eq!(
                parse(line).err(),
                Some(ErrorKind::InvalidSubcommand),
                "{line}"
            );
        }
    }
}
