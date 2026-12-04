use std::process::ExitCode;

use clap::{CommandFactory, FromArgMatches, Parser, parser::ValueSource};
use superheavy_estimate::cli::{self, EstimateArgs};
use superheavy_telemetry::{Event, Exit, Product, Telemetry};

#[derive(Parser)]
#[command(name = "superheavy-estimate", version, about = cli::ABOUT, long_about = cli::LONG_ABOUT)]
struct Command {
    #[command(flatten)]
    args: EstimateArgs,
}

fn main() -> ExitCode {
    superheavy_telemetry::serve_sender();
    let argv: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if argv.get(1).is_some_and(|a| a == "telemetry") {
        let args: Vec<String> = argv[2..]
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        return superheavy_telemetry::command(Product::Estimate, &args);
    }
    let mut telemetry = Telemetry::start(Product::Estimate);
    let matches = match Command::command().try_get_matches_from(&argv) {
        Ok(matches) => matches,
        Err(e) => {
            if e.use_stderr() {
                telemetry.record(command_event(
                    &telemetry,
                    Vec::new(),
                    None,
                    Exit::UsageError,
                    None,
                ));
                telemetry.finish();
            }
            e.exit();
        }
    };
    let flags = Command::command()
        .get_arguments()
        .map(|a| a.get_id().as_str())
        .filter(|id| matches.value_source(id) == Some(ValueSource::CommandLine))
        .filter(|id| superheavy_telemetry::FLAGS.contains(id))
        .map(str::to_string)
        .collect();
    let command = Command::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    let days = Some(command.args.days);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    let mut finished = None;
    let result = runtime.block_on(cli::run(command.args, &mut finished));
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
    telemetry.record(command_event(&telemetry, flags, days, exit, error_kind));
    if let Some(estimate) = finished {
        telemetry.record(Event::Estimate(estimate));
    }
    telemetry.finish();
    code
}

fn command_event(
    telemetry: &Telemetry,
    flags: Vec<String>,
    days: Option<u32>,
    exit: Exit,
    error_kind: Option<String>,
) -> Event {
    Event::Command(superheavy_telemetry::Command {
        command: "estimate",
        flags,
        days,
        duration_ms: telemetry.elapsed_ms(),
        exit,
        error_kind,
    })
}
