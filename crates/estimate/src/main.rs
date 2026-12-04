use std::process::ExitCode;

use clap::Parser;
use superheavy_estimate::cli::{self, EstimateArgs};

#[derive(Parser)]
#[command(name = "superheavy-estimate", version, about = cli::ABOUT, long_about = cli::LONG_ABOUT)]
struct Command {
    #[command(flatten)]
    args: EstimateArgs,
}

fn main() -> ExitCode {
    let command = Command::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    match runtime.block_on(cli::run(command.args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e)
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::Interrupted) =>
        {
            ExitCode::from(130)
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
