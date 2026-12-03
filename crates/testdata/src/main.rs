use std::process::ExitCode;

use serde_json::json;
use superheavy_testdata::{SEED, digest, generate};

const USAGE: &str = "usage: superheavy-testdata expected

  expected  print the expected digest of every generated table as JSON";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["expected"] => {
            println!("{}", expected_json());
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn expected_json() -> String {
    let tables: Vec<_> = generate(SEED)
        .iter()
        .map(|table| {
            let d = digest(table);
            json!({
                "name": table.name,
                "rows": d.rows,
                "sum_high": d.sum_high.to_string(),
                "sum_low": d.sum_low.to_string(),
            })
        })
        .collect();
    serde_json::to_string_pretty(&json!({ "seed": SEED, "tables": tables }))
        .expect("JSON values always serialize")
}
