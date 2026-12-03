use std::path::PathBuf;
use std::process::ExitCode;

use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;

const USAGE: &str = "usage: superheavy front-door <config.toml>

Starts a front door that forwards Snowflake driver traffic to the account in the configuration
file. Point a driver's host and port at the address it prints.";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [command, config] = args.as_slice() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    if command != "front-door" {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    let config = match Config::load(&PathBuf::from(config)) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    runtime.block_on(async {
        let front_door = match FrontDoor::bind(config).await {
            Ok(front_door) => front_door,
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        };
        println!("front door listening on {}", front_door.local_addr());
        tokio::select! {
            () = front_door.serve() => ExitCode::SUCCESS,
            _ = tokio::signal::ctrl_c() => ExitCode::SUCCESS,
        }
    })
}
