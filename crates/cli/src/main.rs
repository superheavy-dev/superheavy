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
    /// Run Superheavy's servers and sync from a superheavy.toml
    #[command(
        long_about = "Run Superheavy's servers and sync from a superheavy.toml.\n\nWith listen set, Snowflake drivers connect to the address it prints; with [pgwire] set,\nPostgres clients connect to the address it prints. Both answer from the same copy and the\nsame local cache. With [sync] set, the sync daemon keeps the copy: it copies the tables in\nits databases and schemas whose reads save more than their copies cost, within\nmax_usd_per_day, and keeps its list of copied tables in the copy's store. Set bypass = true\nin the file to send every Snowflake query live to Snowflake; the change applies within a\nsecond, or at once on SIGHUP, with no restart and no dropped connection.\n\n--dry-run prints which tables sync would copy, keep and stop copying, and what they would\ncost per day, then exits without writing to the store or changing Snowflake."
    )]
    Serve {
        /// Superheavy's configuration file
        #[arg(value_name = "CONFIG.TOML")]
        config: PathBuf,
        /// Which of the configured servers to run
        #[arg(long, value_enum, default_value_t = Role::All)]
        role: Role,
        /// Print what [sync] would copy and what it would cost, then exit
        #[arg(long)]
        dry_run: bool,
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
    let mut telemetry = tracked.map(|(product, _)| Telemetry::start(product));
    let mut finished = None;
    let (days, result) = match command {
        Command::Estimate(args) => {
            let days = Some(args.days);
            let mut estimate = None;
            let result = run_estimate(args, &mut estimate);
            finished = estimate.map(Event::Estimate);
            (days, result)
        }
        Command::Serve {
            config,
            role,
            dry_run,
        } => (None, run_server(config, role, dry_run)),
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
    /// Only the sync daemon, set by [sync]
    Sync,
}

fn run_server(path: PathBuf, role: Role, dry_run: bool) -> Result<(), Box<dyn Error>> {
    let config = Config::load(&path)?;
    let sync = match dry_run || matches!(role, Role::All | Role::Sync) {
        true => superheavy_sync::Settings::of(&config, |name| std::env::var(name))
            .map_err(|e| format!("{}: {e}", path.display()))?,
        false => None,
    };
    if dry_run {
        if !matches!(role, Role::All | Role::Sync) {
            return Err("--dry-run previews [sync]; leave out --role or pass --role sync".into());
        }
        let Some(sync) = sync else {
            return Err(format!("{}: --dry-run needs [sync]", path.display()).into());
        };
        let preview = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the Tokio runtime starts")
            .block_on(superheavy_sync::dry_run(&sync))?;
        print!("{preview}");
        return Ok(());
    }
    let runs_serve = matches!(role, Role::All | Role::Serve) && config.serve.is_some();
    let pgwire = match role {
        Role::All | Role::Pgwire => superheavy_pgwire::config::Config::of(&config),
        Role::Serve | Role::Sync => None,
    };
    let sync = sync.filter(|_| matches!(role, Role::All | Role::Sync));
    if let Some(sync) = &sync {
        sync.check_key()
            .map_err(|e| format!("{}: [sync] {e}", path.display()))?;
    }
    if role == Role::Serve && !runs_serve {
        return Err(format!("{}: --role serve needs listen", path.display()).into());
    }
    if role == Role::Pgwire && pgwire.is_none() {
        return Err(format!("{}: --role pgwire needs [pgwire]", path.display()).into());
    }
    if role == Role::Sync && sync.is_none() {
        return Err(format!("{}: --role sync needs [sync]", path.display()).into());
    }
    let root = config.copy.as_ref().map(|m| m.work_dir.clone());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
        .block_on(async {
            let mut stop = std::pin::pin!(superheavy_sync::shutdown_or_exit()?);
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
            let sync_telemetry = match (&sync, &root) {
                (Some(_), Some(root)) if config.telemetry => {
                    std::fs::create_dir_all(root)?;
                    Telemetry::start_in_root(Product::Sync, root)
                }
                _ => Telemetry::off(Product::Sync),
            };
            let (stopping, stopped) = tokio::sync::watch::channel(false);
            let syncing = async {
                let Some(sync) = &sync else {
                    return std::future::pending().await;
                };
                println!("sync keeping the copy in {}", sync.store());
                let mut stopped = stopped.clone();
                let stop = async move {
                    let _ = stopped.wait_for(|stopped| *stopped).await;
                };
                superheavy_sync::run(sync, &sync_telemetry, stop).await;
            };
            let mut syncing = std::pin::pin!(syncing);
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
            let serving = async {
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
            };
            tokio::select! {
                () = serving => {}
                () = &mut syncing => {}
            }
            stopping.send_replace(true);
            if sync.is_some() {
                syncing.await;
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
            flags("superheavy estimate -c prod --yes --days 7 --json"),
            ["connection", "days", "json", "yes"]
        );
        assert!(flags("superheavy serve superheavy.toml").is_empty());
        assert!(flags("superheavy serve --role sync --dry-run superheavy.toml").is_empty());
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
    fn serve_takes_one_configuration_file() {
        assert!(matches!(
            parse("superheavy serve superheavy.toml"),
            Ok(Command::Serve { config, role: Role::All, dry_run: false }) if config.as_os_str() == "superheavy.toml"
        ));
        assert!(matches!(
            parse("superheavy serve superheavy.toml --dry-run"),
            Ok(Command::Serve {
                role: Role::All,
                dry_run: true,
                ..
            })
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
            ("sync", Role::Sync),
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
            parse("superheavy serve --role copy superheavy.toml").err(),
            Some(ErrorKind::InvalidValue)
        );
    }

    #[test]
    fn the_old_binary_names_and_bare_commands_are_not_commands() {
        assert_eq!(
            parse("superheavy").err(),
            Some(ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand)
        );
        for line in [
            "superheavy plan --credit-price 3",
            "superheavy run --root mirror",
            "superheavy sync",
            "superheavy sync plan --credit-price 3",
            "superheavy sync approve --revision 0f",
            "superheavy sync run --root sync",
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
