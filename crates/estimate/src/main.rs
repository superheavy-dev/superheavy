use std::collections::BTreeMap;
use std::error::Error;
use std::path::PathBuf;
use std::process::ExitCode;

use superheavy_core::rightsizing::{AutoSuspend, Billing, Stretch, Warehouse};
use superheavy_core::selection::Policy;
use superheavy_estimate::{
    Commitment, CreditPrice, Inputs, LIST_CREDIT_PRICE_USD, estimate, plan, report,
};
use superheavy_snowflake::account_usage::{self, Busy, WarehouseSettings};
use superheavy_snowflake::{Client, Connection, KeyPair, connected_account, read_policies};

const USAGE: &str = "usage:
  superheavy-estimate [--credit-price <usd>] [--days <n>] [--commitment <usd a year> --commitment-end <YYYY-MM-DD>] [--out <file>] [--show-sql]

Reads the Snowflake account's usage logs for the last <n> days (default 30), prints what Superheavy
would save in dollars a month, and writes every figure with its formula to a CSV file
(superheavy-estimate.csv by default). It runs only SELECTs on SNOWFLAKE.ACCOUNT_USAGE and SHOW
WAREHOUSES, connects to nothing but the account's snowflakecomputing.com host, and writes no SQL
text or literal anywhere: the text of one query per query shape is checked in memory and dropped.

--show-sql prints every statement the estimate runs, with what it feeds, and exits without
connecting.

--credit-price defaults to the on-demand Enterprise list price in AWS us-east-1. With
--commitment and --commitment-end it also prints what the savings do inside a prepaid capacity
commitment and at renewal.

Connection: SNOWFLAKE_ACCOUNT (organization-account), SNOWFLAKE_USER, SNOWFLAKE_ROLE,
SNOWFLAKE_WAREHOUSE and SNOWFLAKE_PRIVATE_KEY_PATH (an unencrypted PKCS#8 key only you can read).
The role needs the SNOWFLAKE.GOVERNANCE_VIEWER and SNOWFLAKE.USAGE_VIEWER database roles and USAGE
on the warehouse. SNOWFLAKE.SECURITY_VIEWER adds client tools to the read breakdown, and MONITOR
on a warehouse lets the estimate read its AUTO_SUSPEND.";

const DEFAULT_OUT: &str = "superheavy-estimate.csv";
const DEFAULT_DAYS: u32 = 30;
const QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"estimate"}"#;

struct Args {
    credit_price: Option<f64>,
    days: u32,
    commitment: Option<(f64, String)>,
    out: PathBuf,
    show_sql: bool,
}

fn parse(args: &[String]) -> Option<Args> {
    let mut parsed = Args {
        credit_price: None,
        days: DEFAULT_DAYS,
        commitment: None,
        out: PathBuf::from(DEFAULT_OUT),
        show_sql: false,
    };
    let (mut amount, mut end) = (None, None);
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let mut value = || rest.next();
        match arg.as_str() {
            "--credit-price" => {
                parsed.credit_price = Some(value()?.parse().ok().filter(|p: &f64| *p > 0.0)?)
            }
            "--days" => {
                parsed.days = value()?
                    .parse()
                    .ok()
                    .filter(|d: &u32| (1..=365).contains(d))?
            }
            "--commitment" => amount = Some(value()?.parse().ok().filter(|a: &f64| *a > 0.0)?),
            "--commitment-end" => {
                end = Some(value()?.clone()).filter(|d| days_from_civil(d).is_some())
            }
            "--out" => parsed.out = value()?.into(),
            "--show-sql" => parsed.show_sql = true,
            _ => return None,
        }
    }
    parsed.commitment = match (amount, end) {
        (Some(amount), Some(end)) => Some((amount, end)),
        (None, None) => None,
        _ => return None,
    };
    Some(parsed)
}

/// Days since 1970-01-01 of a YYYY-MM-DD date.
fn days_from_civil(date: &str) -> Option<i64> {
    let mut parts = date.get(..10)?.split('-');
    let (y, m, d): (i64, i64, i64) = (
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    );
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(args) = parse(&args) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    if args.show_sql {
        for (what, sql) in account_usage::statements() {
            println!("-- {what}\n{sql};\n");
        }
        return ExitCode::SUCCESS;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    match runtime.block_on(run(args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

async fn run(args: Args) -> Result<(), Box<dyn Error>> {
    let client = Client::new(
        Connection {
            account: env("SNOWFLAKE_ACCOUNT")?,
            user: env("SNOWFLAKE_USER")?,
            role: env("SNOWFLAKE_ROLE")?,
            warehouse: env("SNOWFLAKE_WAREHOUSE")?,
            database: "SNOWFLAKE".into(),
            schema: None,
        },
        KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH")?.as_ref())?,
    )?
    .with_query_tag(QUERY_TAG);

    let source = connected_account(&client).await?;
    let lookback = account_usage::lookback(&client, args.days).await?;
    let metering = account_usage::metering(&client, &lookback).await?;
    let workload = account_usage::workload(&client, &lookback).await?;
    let families = account_usage::read_families(&client, &source, &lookback).await?;
    let tables = families
        .iter()
        .flat_map(|f| f.family.tables.iter().cloned())
        .collect();
    let table_bytes = account_usage::table_bytes(&client, &tables).await?;
    let table_writes = account_usage::table_writes(&client, &source, &lookback).await?;
    let account_policies = read_policies(&client).await?;
    let policies = tables
        .iter()
        .map(|t| (t.clone(), account_policies.of(t)))
        .filter(|(_, p)| *p != Policy::None)
        .collect();
    let region = account_usage::region(&client).await?;
    let settings = account_usage::visible_warehouses(&client).await?;

    let commitment = match args.commitment {
        Some((annual_usd, end)) => {
            let days = days_from_civil(&end)
                .zip(days_from_civil(&lookback.to))
                .map(|(e, t)| e - t);
            Some(Commitment {
                annual_usd,
                months_left: days.unwrap_or(0).max(0) as f64 / superheavy_estimate::DAYS_PER_MONTH,
                end,
            })
        }
        None => None,
    };
    let inputs = Inputs {
        lookback,
        region,
        price: CreditPrice {
            usd: args.credit_price.unwrap_or(LIST_CREDIT_PRICE_USD),
            assumed: args.credit_price.is_none(),
        },
        metering,
        workload,
        families,
        table_bytes,
        table_writes,
        policies,
        commitment,
    };
    let plan = plan(&inputs);
    let busy = account_usage::busy(&client, &inputs.lookback, &plan.served_hashes).await?;
    let warehouses = warehouses(&inputs, &busy, &settings);
    let estimate = estimate(&inputs, &plan, &warehouses);

    print!("{}", report::text(&inputs, &plan, &estimate));
    std::fs::write(
        &args.out,
        report::csv(&report::rows(&inputs, &plan, &estimate)),
    )?;
    println!("\nEvery figure and its formula: {}", args.out.display());
    Ok(())
}

/// The warehouses that metered compute over the lookback, with their busy stretches.
fn warehouses(inputs: &Inputs, busy: &[Busy], settings: &[WarehouseSettings]) -> Vec<Warehouse> {
    let settings: BTreeMap<&str, Option<u64>> = settings
        .iter()
        .map(|s| (s.name.as_str(), s.auto_suspend_seconds))
        .collect();
    inputs
        .metering
        .warehouses
        .iter()
        .filter(|w| w.compute > 0.0)
        .map(|w| {
            let mine: Vec<&Busy> = busy.iter().filter(|b| b.warehouse == w.warehouse).collect();
            let kind = mine
                .iter()
                .map(|b| b.warehouse_type.as_str())
                .find(|t| *t != "STANDARD");
            Warehouse {
                name: w.warehouse.clone(),
                metered_compute: w.compute,
                attributed_compute: w.attributed_compute,
                auto_suspend: match settings.get(w.warehouse.as_str()) {
                    Some(Some(seconds)) => AutoSuspend::Seconds(*seconds),
                    Some(None) => AutoSuspend::Never,
                    None => AutoSuspend::Unknown,
                },
                billing: match kind {
                    None => Billing::Uptime,
                    Some(kind) => Billing::Other(kind.to_string()),
                },
                stretches: mine
                    .iter()
                    .map(|b| Stretch {
                        cluster: b.cluster,
                        served: b.served,
                        start_ms: b.start_ms,
                        end_ms: b.end_ms,
                        credits_per_hour: b.credits_per_hour,
                    })
                    .collect(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_count_days_from_the_epoch() {
        assert_eq!(days_from_civil("1970-01-01"), Some(0));
        assert_eq!(days_from_civil("2026-12-04"), Some(20_791));
        assert_eq!(days_from_civil("2027-03-01T00:00:00Z"), Some(20_878));
        assert_eq!(days_from_civil("2026-13-01"), None);
    }

    #[test]
    fn a_commitment_needs_both_its_amount_and_its_end_date() {
        let args = |list: &[&str]| parse(&list.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert!(args(&["--commitment", "1200000"]).is_none());
        assert!(args(&["--commitment-end", "2027-06-30"]).is_none());
        let both =
            args(&["--commitment", "1200000", "--commitment-end", "2027-06-30"]).expect("args");
        assert_eq!(
            both.commitment,
            Some((1_200_000.0, "2027-06-30".to_string()))
        );
        assert!(args(&["--days", "0"]).is_none());
        assert!(args(&["--credit-price", "-1"]).is_none());
    }
}
