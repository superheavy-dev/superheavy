use std::collections::BTreeSet;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::SystemTime;

use superheavy_core::selection::{CostModel, Policy, TableFacts, select};
use superheavy_core::{Ineligible, SourceId, TableRef};
use superheavy_snowflake::{
    Client, Connection, KeyPair, list_tables, parse_table_name, read_policies, read_usage,
    warehouse_credits_per_hour,
};

mod plan;

use plan::{Inputs, Plan};

const USAGE: &str = "usage:
  superheavy-sync plan --credit-price <usd> [--days <n>] [--include <table>]... [--exclude <table>]... [--plan <file>]
  superheavy-sync approve [--plan <file>] <table>...

plan reads the Snowflake account's access logs for the last <n> days (default 7), picks the
tables worth mirroring and writes them to the plan file (superheavy-plan.json by default). A
re-plan keeps the include and exclude lists, and the approvals of tables that were not
recreated. approve records the owner's approval of selected tables; nothing is mirrored until
it is approved.

Connection: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE (also the
warehouse sync is priced on), SNOWFLAKE_DATABASE and SNOWFLAKE_PRIVATE_KEY_PATH. Reading the
logs needs the SNOWFLAKE.GOVERNANCE_VIEWER and SNOWFLAKE.USAGE_VIEWER database roles.
SNOWFLAKE_QUERY_TAG replaces the default query tag.";

const DEFAULT_PLAN: &str = "superheavy-plan.json";
const DEFAULT_DAYS: u32 = 7;
const DEFAULT_QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"plan"}"#;
const POLL_INTERVAL_SECONDS: f64 = 20.0;
const RESUME_MINIMUM_SECONDS: f64 = 60.0;
const UNLOAD_BYTES_PER_MINUTE: f64 = 22e9;

enum Command {
    Plan {
        credit_price_usd: f64,
        days: u32,
        include: Vec<String>,
        exclude: Vec<String>,
        plan: PathBuf,
    },
    Approve {
        tables: Vec<String>,
        plan: PathBuf,
    },
}

fn parse(args: &[String]) -> Option<Command> {
    let (command, rest) = args.split_first()?;
    let mut plan = PathBuf::from(DEFAULT_PLAN);
    let mut credit_price_usd = None;
    let mut days = DEFAULT_DAYS;
    let (mut include, mut exclude, mut tables) = (Vec::new(), Vec::new(), Vec::new());
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--plan" => plan = rest.next()?.into(),
            "--credit-price" if command == "plan" => {
                credit_price_usd = Some(rest.next()?.parse().ok().filter(|p: &f64| *p > 0.0)?)
            }
            "--days" if command == "plan" => {
                days = rest.next()?.parse().ok().filter(|d: &u32| *d > 0)?
            }
            "--include" if command == "plan" => include.push(rest.next()?.clone()),
            "--exclude" if command == "plan" => exclude.push(rest.next()?.clone()),
            table if command == "approve" && !table.starts_with("--") => {
                tables.push(table.to_string())
            }
            _ => return None,
        }
    }
    match command.as_str() {
        "plan" => Some(Command::Plan {
            credit_price_usd: credit_price_usd?,
            days,
            include,
            exclude,
            plan,
        }),
        "approve" if !tables.is_empty() => Some(Command::Approve { tables, plan }),
        _ => None,
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = parse(&args) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let result = match command {
        Command::Plan {
            credit_price_usd,
            days,
            include,
            exclude,
            plan,
        } => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the Tokio runtime starts")
            .block_on(plan_tables(
                credit_price_usd,
                days,
                &include,
                &exclude,
                &plan,
            )),
        Command::Approve { tables, plan } => approve(&tables, &plan),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn plan_tables(
    credit_price_usd: f64,
    days: u32,
    include: &[String],
    exclude: &[String],
    path: &Path,
) -> Result<(), Box<dyn Error>> {
    let env = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let account = env("SNOWFLAKE_ACCOUNT")?;
    let warehouse = env("SNOWFLAKE_WAREHOUSE")?;
    let client = Client::new(
        Connection {
            account: account.clone(),
            user: env("SNOWFLAKE_USER")?,
            role: env("SNOWFLAKE_ROLE")?,
            warehouse: warehouse.clone(),
            database: env("SNOWFLAKE_DATABASE")?,
            schema: None,
        },
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH")?.as_ref())?,
    )?
    .with_query_tag(std::env::var("SNOWFLAKE_QUERY_TAG").unwrap_or(DEFAULT_QUERY_TAG.into()));
    let source = SourceId(account);

    let previous = if path.exists() {
        Some(read_plan(path)?)
    } else {
        None
    };
    let mut lists = match &previous {
        Some(previous) => previous.lists(&source)?,
        None => Default::default(),
    };
    for (names, list) in [(include, &mut lists.include), (exclude, &mut lists.exclude)] {
        for name in names {
            list.insert(parse_table_name(&source, name)?);
        }
    }

    let usage = read_usage(&client, &source, days).await?;
    let wanted: BTreeSet<TableRef> = usage
        .families
        .iter()
        .flat_map(|f| f.tables.iter().cloned())
        .chain(lists.include.iter().cloned())
        .filter(|t| !usage.other_objects.contains_key(t))
        .collect();
    let listed = list_tables(&client, &wanted).await?;
    let policies = read_policies(&client).await;
    let credits_per_hour = warehouse_credits_per_hour(&client, &warehouse).await?;

    let facts: Vec<TableFacts> = listed
        .values()
        .map(|l| TableFacts {
            table: l.table.clone(),
            bytes: l.bytes,
            writes: usage.writes.get(&l.table).copied().unwrap_or(0),
            policy: match &policies {
                Ok(policies) => policies.of(&l.table),
                Err(e) => Policy::Unreadable(e.to_string()),
            },
            ineligible: l.ineligible.clone(),
        })
        .chain(usage.other_objects.iter().map(|(table, kind)| TableFacts {
            table: table.clone(),
            bytes: 0,
            writes: 0,
            policy: Policy::None,
            ineligible: vec![Ineligible::UnsupportedObject {
                kind: kind.to_lowercase(),
            }],
        }))
        .collect();
    let model = CostModel {
        credit_price_usd,
        credits_per_hour,
        unload_bytes_per_second: UNLOAD_BYTES_PER_MINUTE / 60.0,
        resume_minimum_seconds: RESUME_MINIMUM_SECONDS,
        poll_interval_seconds: POLL_INTERVAL_SECONDS,
    };
    let selection = select(&usage.families, &facts, &lists, &model, f64::from(days));
    let mut plan = plan::build(
        &selection,
        &Inputs {
            generated_at: now(),
            source: &source,
            window: &usage.window,
            model: &model,
            sync_warehouse: &warehouse,
            lists: &lists,
            listed: &listed,
            unattributed_queries: usage.unattributed_queries,
        },
    );
    let dropped = previous
        .map(|previous| plan.carry_approvals(&previous))
        .unwrap_or_default();
    write_plan(path, &plan)?;
    print!("{}", plan.summary(&dropped));
    println!("Wrote {}", path.display());
    Ok(())
}

fn approve(tables: &[String], path: &Path) -> Result<(), Box<dyn Error>> {
    let mut plan = read_plan(path)?;
    let at = now();
    plan.approve(tables, &at)?;
    write_plan(path, &plan)?;
    for table in tables {
        println!("approved {table} at {at}");
    }
    Ok(())
}

fn now() -> String {
    humantime::format_rfc3339_seconds(SystemTime::now()).to_string()
}

fn read_plan(path: &Path) -> Result<Plan, Box<dyn Error>> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?)
}

fn write_plan(path: &Path, plan: &Plan) -> Result<(), Box<dyn Error>> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let text = serde_json::to_string_pretty(plan).expect("plans always serialize");
    std::fs::write(&temporary, text + "\n")?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Vec<String> {
        text.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn plan_needs_a_positive_credit_price_and_approve_needs_tables() {
        assert!(matches!(
            parse(&args("plan --credit-price 4.05 --days 3 --include DB.S.T --plan p.json")),
            Some(Command::Plan { days: 3, ref include, .. }) if include == &["DB.S.T"]
        ));
        for bad in [
            "plan",
            "plan --credit-price 0",
            "plan --credit-price 2 --days 0",
            "plan --credit-price 2 DB.S.T",
            "approve",
            "approve --days 3 DB.S.T",
            "mirror DB.S.T",
        ] {
            assert!(parse(&args(bad)).is_none(), "{bad}");
        }
        assert!(matches!(
            parse(&args("approve DB.S.A DB.S.B")),
            Some(Command::Approve { ref tables, .. }) if tables.len() == 2
        ));
    }
}
