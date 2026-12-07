use std::error::Error;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use superheavy_estimate::cli::{self as estimate, EstimateArgs};
use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use superheavy_telemetry::{Event, Exit, Product, Telemetry};

#[derive(Parser, Debug)]
#[command(
    name = "superheavy",
    version,
    about = "Superheavy, a read layer in front of Snowflake.",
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
    /// Plan, approve and run the mirror of the Snowflake tables Superheavy serves
    #[command(subcommand, arg_required_else_help = true, long_about = superheavy_sync::LONG_ABOUT)]
    Sync(superheavy_sync::Command),
    /// Run sync and Superheavy's server in your own cloud, reached through a tunnel
    #[command(subcommand, arg_required_else_help = true, long_about = superheavy_deploy::LONG_ABOUT)]
    Deploy(superheavy_deploy::Command),
    /// Forward Snowflake driver traffic to the account in a configuration file
    #[command(
        long_about = "Forward Snowflake driver traffic to the account in a configuration file.\n\nPoint a driver's host and port at the address it prints."
    )]
    FrontDoor {
        /// The front door's configuration file
        #[arg(value_name = "CONFIG.TOML")]
        config: PathBuf,
    },
    /// Answer Postgres clients from the mirror, scoped per tenant by signed tokens
    #[command(
        long_about = "Answer Postgres clients from the mirror, scoped per tenant by signed tokens.\n\nPoint psql, an ORM or any Postgres driver at the address it prints. Statements are read-only\nSELECTs over mirrored tables; with [tenancy], each connection's password is a signed token\nand every statement reads only that tenant's rows."
    )]
    Pgwire {
        /// The listener's configuration file
        #[arg(value_name = "CONFIG.TOML")]
        config: PathBuf,
    },
    /// Send every query live to Snowflake, or serve from the mirror again
    #[command(
        long_about = "Send every query live to Snowflake, or serve from the mirror again.\n\non makes the front door with this configuration file send every query live to Snowflake from\nits next statement, off resumes serving from the mirror, and status says which is in effect.\nClients stay connected and need no change. The switch persists across restarts."
    )]
    Bypass {
        #[arg(value_parser = ["on", "off", "status"])]
        action: String,
        /// The front door's configuration file
        #[arg(value_name = "CONFIG.TOML")]
        config: PathBuf,
    },
    /// Show or change whether anonymous usage telemetry is sent
    #[command(
        long_about = "Show or change whether anonymous usage telemetry is sent.\n\nstatus says whether it is on and why, enable and disable turn it on and off for this user\naccount, and show prints the last batches the collector accepted. Every field is listed in\nTELEMETRY.md."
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
        Command::Deploy(command) => (None, superheavy_deploy::run(command)),
        Command::FrontDoor { config } => (None, front_door(config)),
        Command::Pgwire { config } => (None, pgwire(config)),
        Command::Bypass { action, config } => (None, bypass(&action, &config)),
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

const FRONT_DOOR_REPORT_EVERY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

fn front_door(config: PathBuf) -> Result<(), Box<dyn Error>> {
    let config = Config::load(&config)?;
    let root = config.mirror.as_ref().map(|m| m.work_dir.clone());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
        .block_on(async {
            let mut stop = std::pin::pin!(shutdown()?);
            let dashboard = match &config.ui {
                Some(ui) => {
                    let listener = tokio::net::TcpListener::bind(ui.listen)
                        .await
                        .map_err(|e| {
                            format!("listening for the dashboard on {}: {e}", ui.listen)
                        })?;
                    let mirror = match &config.mirror {
                        Some(mirror) => Some(superheavy_dashboard::Mirror {
                            catalog: superheavy_core::FileCatalog::new(
                                superheavy_frontdoor::serving::store(mirror).await?,
                            ),
                            source: superheavy_core::SourceId(mirror.source.clone()),
                            bypass: mirror.bypass_file(),
                        }),
                        None => None,
                    };
                    Some((
                        listener,
                        config.clients.allow.clone(),
                        mirror,
                        ui.estimate.clone(),
                    ))
                }
                None => None,
            };
            let front_door = tokio::select! {
                bound = FrontDoor::bind(config) => bound?,
                () = &mut stop => return Ok(()),
            };
            println!("front door listening on {}", front_door.local_addr());
            if let Some(addr) = front_door.metrics_addr() {
                println!("metrics on http://{addr}/metrics");
            }
            let front_door_fallbacks = front_door.fallbacks();
            let telemetry = match &root {
                Some(root) => Telemetry::start_in_root(Product::FrontDoor, root),
                None => Telemetry::off(Product::FrontDoor),
            };
            front_door_fallbacks.set_counting(telemetry.sends());
            if let Some((listener, allow, mirror, estimate)) = dashboard {
                println!("dashboard on http://{}", listener.local_addr()?);
                tokio::spawn(superheavy_dashboard::serve(
                    listener,
                    std::sync::Arc::new(superheavy_dashboard::Dashboard::new(
                        front_door_fallbacks.clone(),
                        allow,
                        mirror,
                        estimate,
                    )),
                ));
            }
            let serve = async {
                tokio::select! {
                    () = front_door.serve() => {}
                    () = stop => {}
                }
            };
            superheavy_telemetry::report_while(
                &front_door_fallbacks,
                FRONT_DOOR_REPORT_EVERY,
                |statements| telemetry.send(&[Event::FrontDoorStatements(statements)]),
                serve,
            )
            .await;
            Ok(())
        })
}

fn pgwire(config: PathBuf) -> Result<(), Box<dyn Error>> {
    let config = superheavy_pgwire::config::Config::load(&config)?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
        .block_on(async {
            let mut stop = std::pin::pin!(shutdown()?);
            let server = tokio::select! {
                bound = superheavy_pgwire::Server::bind(config) => bound?,
                () = &mut stop => return Ok(()),
            };
            println!("postgres listening on {}", server.local_addr());
            tokio::select! {
                () = server.serve() => {}
                () = stop => {}
            }
            Ok(())
        })
}

/// Resolves on SIGTERM or SIGINT. The handlers are installed before this returns, so a signal
/// sent after it returns is never lost.
fn shutdown() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

fn bypass(action: &str, config: &Path) -> Result<(), Box<dyn Error>> {
    let loaded = Config::load(config)?;
    let Some(mirror) = &loaded.mirror else {
        return Err(format!(
            "{} has no [mirror] table, so this front door already sends every query live",
            config.display()
        )
        .into());
    };
    let file = mirror.bypass_file();
    let at = |e: std::io::Error| format!("{}: {e}", file.display());
    match action {
        "on" => {
            std::fs::create_dir_all(&mirror.work_dir)
                .map_err(|e| format!("{}: {e}", mirror.work_dir.display()))?;
            std::fs::write(&file, b"").map_err(at)?;
        }
        "off" => match std::fs::remove_file(&file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(at(e).into()),
            _ => {}
        },
        _ => {}
    }
    if file.try_exists().map_err(at)? {
        println!("bypass on: every query goes live to Snowflake");
    } else {
        println!("bypass off: eligible queries are served from the mirror");
    }
    Ok(())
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
            ["credit_price", "days", "plan"]
        );
        assert_eq!(
            flags("superheavy estimate -c prod --yes --days 7 --json"),
            ["connection", "days", "json", "yes"]
        );
        assert_eq!(
            flags("superheavy sync approve --revision 0f --plan p.json DB.S.T"),
            ["revision", "plan"]
        );
        assert!(flags("superheavy front-door fd.toml").is_empty());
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
    fn bypass_takes_an_action_and_one_configuration_file() {
        assert!(matches!(
            parse("superheavy bypass on front-door.toml"),
            Ok(Command::Bypass { action, config })
                if action == "on" && config.as_os_str() == "front-door.toml"
        ));
        assert!(parse("superheavy bypass maybe front-door.toml").is_err());
        assert!(parse("superheavy bypass on").is_err());
    }

    #[test]
    fn bypass_on_and_off_create_and_remove_the_file_the_front_door_reads() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("front-door.toml");
        std::fs::write(
            &config,
            "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\n\
             audit_log = \"audit.jsonl\"\n[clients]\nallow = []\n\
             [mirror]\nsource = \"ACME\"\nstore = \"mirror\"\nwork_dir = \"worker\"\n",
        )
        .unwrap();
        let file = dir.path().join("worker").join("bypass");
        for (action, on) in [
            ("status", false),
            ("off", false),
            ("on", true),
            ("on", true),
            ("status", true),
            ("off", false),
        ] {
            bypass(action, &config).unwrap();
            assert_eq!(file.exists(), on, "{action}");
        }
    }

    #[test]
    fn bypass_without_a_mirror_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("front-door.toml");
        std::fs::write(
            &config,
            "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\n\
             audit_log = \"audit.jsonl\"\n[clients]\nallow = []\n",
        )
        .unwrap();
        assert!(bypass("on", &config).is_err());
    }

    #[test]
    fn front_door_takes_one_configuration_file() {
        assert!(matches!(
            parse("superheavy front-door front-door.toml"),
            Ok(Command::FrontDoor { config }) if config.as_os_str() == "front-door.toml"
        ));
        assert!(parse("superheavy front-door").is_err());
        assert!(parse("superheavy front-door a.toml b.toml").is_err());
    }

    #[test]
    fn pgwire_takes_one_configuration_file() {
        assert!(matches!(
            parse("superheavy pgwire pgwire.toml"),
            Ok(Command::Pgwire { config }) if config.as_os_str() == "pgwire.toml"
        ));
        assert!(parse("superheavy pgwire").is_err());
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
