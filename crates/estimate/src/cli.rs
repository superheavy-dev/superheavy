//! The `estimate` command: its arguments, the interactive path and the plain one.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use superheavy_core::rightsizing::{AutoSuspend, Billing, Stretch, Warehouse};
use superheavy_core::selection::Policy;
use superheavy_snowflake::account_usage::{self, Busy, WarehouseSettings};
use superheavy_snowflake::{
    Client, Connection, Credential, KeyPair, connected_account, read_policies, sign_in_with_browser,
};

use crate::connection::{self, Auth, Settings};
use crate::{
    Commitment, CreditPrice, DAYS_PER_MONTH, Inputs, LIST_CREDIT_PRICE_USD, NEXT_STEP, estimate,
    pdf, plan, report,
};

const QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"estimate"}"#;
const DEFAULT_OUT: &str = "superheavy-estimate.csv";
const DEFAULT_PDF: &str = "superheavy-estimate.pdf";
const SIGN_IN_TIMEOUT: Duration = Duration::from_secs(300);

/// One line for --help.
pub const ABOUT: &str = "Estimate what Superheavy would save on your Snowflake bill.";

/// The full description for --help.
pub const LONG_ABOUT: &str = "Estimate what Superheavy would save on your Snowflake bill.\n\nReads the account's usage logs for the last --days days and prints the savings in dollars a\nmonth as a conservative range, with every figure and its formula in a CSV file. It runs only\nSELECTs on SNOWFLAKE.ACCOUNT_USAGE and SHOW WAREHOUSES, connects only to the account's\nsnowflakecomputing.com host (or the connection's host) and, unless telemetry is off,\ntel.superheavy.dev, follows no redirects, and writes no SQL text or literal anywhere.\nHTTPS_PROXY is honoured, with TLS end to end.\n\nTelemetry sends anonymous usage data and nothing read from the account: the flags given (not\ntheir values), how long each stage took, error kinds, counts and the savings figures. Every\nfield is listed in TELEMETRY.md. Turn it off with `superheavy telemetry disable` or\nDO_NOT_TRACK=1; `superheavy telemetry status` says whether it is on.\n\nThe connection comes from the Snowflake CLI's connections.toml (--connection, else its\ndefault), with SNOWFLAKE_ACCOUNT, SNOWFLAKE_HOST, SNOWFLAKE_USER, SNOWFLAKE_ROLE,\nSNOWFLAKE_WAREHOUSE, SNOWFLAKE_AUTHENTICATOR and SNOWFLAKE_PRIVATE_KEY_PATH taking precedence.\nauthenticator = \"externalbrowser\" signs in through the browser, which needs a terminal and\nno --yes or --json; a key pair or a programmatic access token works unattended. The role needs the SNOWFLAKE.GOVERNANCE_VIEWER and SNOWFLAKE.USAGE_VIEWER database\nroles and USAGE on the warehouse.";

/// The arguments of `estimate`.
#[derive(clap::Args, Debug)]
pub struct EstimateArgs {
    /// Named connection from ~/.snowflake/connections.toml
    #[arg(short, long)]
    pub connection: Option<String>,
    /// Your price per credit in US dollars [default: on-demand Enterprise list price, AWS us-east-1]
    #[arg(long, value_parser = positive)]
    pub credit_price: Option<f64>,
    /// Days of usage logs to read
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u32).range(1..=365))]
    pub days: u32,
    /// Prepaid capacity commitment in US dollars a year
    #[arg(long, requires = "commitment_end", value_parser = positive)]
    pub commitment: Option<f64>,
    /// End date of the commitment (YYYY-MM-DD)
    #[arg(long, requires = "commitment", value_parser = civil_date)]
    pub commitment_end: Option<String>,
    /// CSV file for every figure and its formula [default: superheavy-estimate.csv; none with --json]
    #[arg(long)]
    pub out: Option<PathBuf>,
    /// Also write a PDF report to share, printed by the Hatchmark CLI [default path: superheavy-estimate.pdf]
    #[arg(long, value_name = "PATH", num_args = 0..=1, default_missing_value = DEFAULT_PDF, value_parser = pdf_path)]
    pub pdf: Option<PathBuf>,
    /// Write the PDF report without opening it [default: opens on a terminal, outside CI]
    #[arg(long, requires = "pdf")]
    pub no_open: bool,
    /// Print the figures as JSON on stdout instead of the report
    #[arg(long)]
    pub json: bool,
    /// Ask nothing: use the named or default connection and run
    #[arg(short, long)]
    pub yes: bool,
    /// Print every statement the estimate runs, with what it feeds, and exit without connecting
    #[arg(long)]
    pub show_sql: bool,
}

fn positive(value: &str) -> Result<f64, String> {
    value
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| format!("{value} is not a positive number"))
}

fn pdf_path(value: &str) -> Result<PathBuf, String> {
    let split = value.len().saturating_sub(4);
    let stem = value.get(..split).unwrap_or_default();
    let ends_in_pdf = value
        .get(split..)
        .is_some_and(|end| end.eq_ignore_ascii_case(".pdf"));
    if ends_in_pdf && !stem.is_empty() && !stem.ends_with(['/', '\\']) {
        Ok(PathBuf::from(value))
    } else {
        Err("--pdf needs a path ending in .pdf".to_string())
    }
}

fn civil_date(value: &str) -> Result<String, String> {
    days_from_civil(value)
        .map(|_| value.to_string())
        .ok_or_else(|| format!("{value} is not a YYYY-MM-DD date"))
}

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

struct Ui {
    interactive: bool,
    stages: RefCell<BTreeMap<&'static str, u64>>,
}

impl Ui {
    async fn step<T, E>(
        &self,
        stage: &'static str,
        label: &str,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let started = Instant::now();
        let spinner = self.interactive.then(|| {
            let spinner = cliclack::spinner();
            spinner.start(label);
            spinner
        });
        let result = work.await;
        let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.stages.borrow_mut().insert(stage, ms);
        if let Some(spinner) = spinner {
            match &result {
                Ok(_) => spinner.stop(label),
                Err(_) => spinner.error(label),
            }
        }
        result
    }

    fn note(&self, message: &str) {
        if self.interactive {
            let _ = cliclack::log::info(message);
        } else {
            eprintln!("{message}");
        }
    }
}

/// Runs the estimate. Without a terminal, or with --yes or --json, it asks nothing. A finished
/// estimate leaves its telemetry event in FINISHED.
pub async fn run(
    args: EstimateArgs,
    finished: &mut Option<superheavy_telemetry::Estimate>,
) -> Result<(), Box<dyn Error>> {
    if args.show_sql {
        for (what, sql) in account_usage::statements() {
            println!("-- {what}\n{sql};\n");
        }
        return Ok(());
    }
    if args.pdf.is_some() {
        pdf::check()?;
    }
    if std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
        console::set_colors_enabled(false);
        console::set_colors_enabled_stderr(false);
    }
    let ui = Ui {
        interactive: !args.yes
            && !args.json
            && std::io::stdin().is_terminal()
            && std::io::stderr().is_terminal(),
        stages: RefCell::default(),
    };
    if ui.interactive {
        cliclack::intro("Superheavy savings estimate")?;
    }

    let env = |name: &str| std::env::var(name).ok();
    let connections = match connection::snowflake_home(env) {
        Some(home) => connection::load(&home)?,
        None => connection::Connections::default(),
    };
    let name = match args.connection.clone() {
        Some(name) => Some(name),
        None if env("SNOWFLAKE_ACCOUNT").is_some() => None,
        None if ui.interactive && connections.entries.len() > 1 => {
            let default = connection::default_name(&connections, env);
            let mut select = cliclack::select("Which Snowflake connection?");
            for name in connections.names() {
                select = select.item(name.to_string(), name, "");
            }
            if let Some(default) = default {
                select = select.initial_value(default);
            }
            Some(select.interact()?)
        }
        None => connection::default_name(&connections, env),
    };
    let table = match &name {
        Some(name) => Some(connections.get(name).ok_or_else(|| {
            format!(
                "no connection named {name} in {}",
                connections
                    .file
                    .as_ref()
                    .map_or("~/.snowflake/connections.toml".into(), |f| f
                        .display()
                        .to_string())
            )
        })?),
        None => None,
    };
    let Settings {
        account,
        host,
        user,
        role,
        warehouse,
        auth,
    } = connection::resolve(table, env)?;

    if auth == Auth::Browser && !ui.interactive {
        return Err(
            "this connection signs in through the browser, which needs a terminal and \
                    no --yes or --json. To run unattended, give the connection a key pair \
                    (authenticator = \"snowflake_jwt\" with private_key_file, or \
                    SNOWFLAKE_AUTHENTICATOR=snowflake_jwt with SNOWFLAKE_PRIVATE_KEY_PATH) or a \
                    programmatic access token (authenticator = \"programmatic_access_token\" \
                    with token_file_path), or pick another connection with --connection"
                .into(),
        );
    }
    if ui.interactive
        && !cliclack::confirm(format!(
            "Run read-only queries on {account} as role {role}, on warehouse {warehouse}?"
        ))
        .initial_value(true)
        .interact()?
    {
        cliclack::outro_cancel("Nothing was run.")?;
        return Ok(());
    }

    let auth_label = match auth {
        Auth::KeyPair(_) => "key_pair",
        Auth::ProgrammaticAccessToken(_) => "programmatic_access_token",
        Auth::OAuth(_) => "oauth",
        Auth::Browser => "browser",
    };
    let credential = match auth {
        Auth::KeyPair(path) => Credential::KeyPair(KeyPair::from_pkcs8_pem_file(&path)?),
        Auth::ProgrammaticAccessToken(token) => Credential::ProgrammaticAccessToken(token),
        Auth::OAuth(token) => Credential::OAuth(token),
        Auth::Browser => {
            let open = |url: &str| {
                ui.note(&format!(
                    "Sign in to {account} in your browser. If it does not open, visit:\n{url}"
                ));
                open_in_default_app(url);
            };
            let token = ui
                .step("sign_in", "Waiting for the browser sign-in", async {
                    tokio::time::timeout(
                        SIGN_IN_TIMEOUT,
                        sign_in_with_browser(&account, host.as_deref(), &role, open),
                    )
                    .await
                    .map_err(|_| "the browser sign-in took longer than 5 minutes".to_string())?
                    .map_err(|e| e.to_string())
                })
                .await?;
            Credential::OAuth(token)
        }
    };
    let mut client = Client::with_credential(
        Connection {
            account,
            user,
            role,
            warehouse,
            database: "SNOWFLAKE".into(),
            schema: None,
        },
        credential,
    )?
    .with_query_tag(QUERY_TAG);
    if let Some(host) = &host {
        client = client.with_host(host)?;
    }

    let source = ui
        .step("connect", "Connecting", connected_account(&client))
        .await?;
    let lookback = ui
        .step(
            "lookback",
            "Finding the lookback window",
            account_usage::lookback(&client, args.days),
        )
        .await?;
    let metering = ui
        .step(
            "metering",
            "Reading what each warehouse billed",
            account_usage::metering(&client, &lookback),
        )
        .await?;
    let workload = ui
        .step(
            "workload",
            "Attributing compute to queries",
            account_usage::workload(&client, &lookback),
        )
        .await?;
    let families = ui
        .step(
            "families",
            "Checking each query shape against the allowlist",
            account_usage::read_families(&client, &source, &lookback),
        )
        .await?;
    let tables = families
        .iter()
        .flat_map(|f| f.family.tables.iter().cloned())
        .collect();
    let (table_bytes, table_writes, account_policies, region, settings, resized) = ui
        .step(
            "tables",
            "Reading table sizes, writes and policies",
            async {
                Ok::<_, superheavy_snowflake::Error>((
                    account_usage::table_bytes(&client, &tables).await?,
                    account_usage::table_writes(&client, &source, &lookback).await?,
                    read_policies(&client).await?,
                    account_usage::region(&client).await?,
                    account_usage::visible_warehouses(&client).await?,
                    account_usage::resized_warehouses(&client, &lookback).await?,
                ))
            },
        )
        .await?;
    let policies = tables
        .iter()
        .map(|t| (t.clone(), account_policies.of(t)))
        .filter(|(_, p)| *p != Policy::None)
        .collect();

    let commitment = match (args.commitment, args.commitment_end.clone()) {
        (Some(annual_usd), Some(end)) => {
            let days = days_from_civil(&end)
                .zip(days_from_civil(&lookback.to))
                .map(|(e, t)| e - t);
            Some(Commitment {
                annual_usd,
                months_left: days.unwrap_or(0).max(0) as f64 / DAYS_PER_MONTH,
                end,
            })
        }
        _ => None,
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
    let busy = ui
        .step(
            "replay",
            "Replaying warehouse uptime with and without the served reads",
            account_usage::busy(&client, &inputs.lookback, &plan.served_hashes),
        )
        .await?;
    let estimate = estimate(
        &inputs,
        &plan,
        &warehouses(&inputs, &busy, &settings, &resized),
    );
    let rows = report::rows(&inputs, &plan, &estimate);
    *finished = Some(crate::telemetry::event(
        &inputs,
        &plan,
        &estimate,
        auth_label,
        ui.stages.take(),
    ));

    let out = match (&args.out, args.json) {
        (Some(out), _) => Some(out.clone()),
        (None, false) => Some(PathBuf::from(DEFAULT_OUT)),
        (None, true) => None,
    };
    if let Some(out) = &out {
        std::fs::write(out, report::csv(&rows))?;
    }
    if let Some(path) = &args.pdf {
        let csv = out.as_ref().map(|out| out.display().to_string());
        let project = pdf::project(&inputs, &plan, &estimate, csv.as_deref());
        let absolute = std::env::current_dir()?.join(path);
        ui.step("pdf", "Printing the PDF report with Hatchmark", async {
            pdf::render(&project, &absolute)
        })
        .await?;
        if !args.no_open
            && std::io::stdout().is_terminal()
            && std::env::var_os("CI").is_none_or(|v| v.is_empty())
        {
            open_in_default_app(&absolute.to_string_lossy());
        }
    }
    if args.json {
        println!("{}", report::json(&rows));
        return Ok(());
    }

    print!("{}", report::text(&inputs, &plan, &estimate));
    let pdf_note = args
        .pdf
        .as_ref()
        .map(|path| format!(". PDF report: {}", path.display()))
        .unwrap_or_default();
    let out = out
        .expect("a CSV path without --json")
        .display()
        .to_string();
    if ui.interactive {
        let value = |item: &str| {
            rows.iter()
                .find(|r| r.section == "savings" && r.item == item)
                .map_or(0.0, |r| r.value)
        };
        cliclack::outro(format!(
            "Net savings {} to {} a month. Every figure and its formula: {out}{pdf_note}",
            report::usd(value("net_low_usd_per_month")),
            report::usd(value("net_high_usd_per_month")),
        ))?;
    } else {
        println!("\nEvery figure and its formula: {out}{pdf_note}");
    }
    println!();
    if args.pdf.is_none() {
        println!(
            "Want a report to share? Run this → {}",
            console::style(rerun_with_pdf(&args)).bold()
        );
    }
    println!(
        "Try it in your cloud?   Run this → {}",
        console::style(deploy(&args)).bold()
    );
    Ok(())
}

fn deploy(args: &EstimateArgs) -> String {
    let mut words = vec![NEXT_STEP.to_string()];
    if let Some(connection) = &args.connection {
        words.push(format!("--connection {}", shell_word(connection)));
    }
    if let Some(price) = args.credit_price {
        words.push(format!("--credit-price {price}"));
    }
    words.join(" ")
}

fn rerun_with_pdf(args: &EstimateArgs) -> String {
    let mut words = vec!["superheavy".to_string(), "estimate".to_string()];
    let mut flag = |name: &str, value: String| {
        words.push(name.to_string());
        words.push(shell_word(&value));
    };
    if let Some(connection) = &args.connection {
        flag("--connection", connection.clone());
    }
    if let Some(price) = args.credit_price {
        flag("--credit-price", price.to_string());
    }
    if args.days != 30 {
        flag("--days", args.days.to_string());
    }
    if let (Some(amount), Some(end)) = (args.commitment, &args.commitment_end) {
        flag("--commitment", amount.to_string());
        flag("--commitment-end", end.clone());
    }
    if let Some(out) = &args.out {
        flag("--out", out.display().to_string());
    }
    words.push("--pdf".to_string());
    words.join(" ")
}

fn shell_word(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:@%+=,".contains(c));
    if plain {
        word.to_string()
    } else {
        format!("'{}'", word.replace('\'', r"'\''"))
    }
}

fn open_in_default_app(url: &str) {
    let command = if cfg!(target_os = "macos") {
        ("open", vec![url])
    } else if cfg!(windows) {
        ("rundll32", vec!["url.dll,FileProtocolHandler", url])
    } else {
        ("xdg-open", vec![url])
    };
    let _ = std::process::Command::new(command.0)
        .args(command.1)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

fn warehouses(
    inputs: &Inputs,
    busy: &[Busy],
    settings: &[WarehouseSettings],
    resized: &std::collections::BTreeSet<String>,
) -> Vec<Warehouse> {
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
                    Some(kind) => Billing::Other(kind.to_string()),
                    None if resized.contains(&w.warehouse) || mine.iter().any(|b| b.resized) => {
                        Billing::Resized
                    }
                    None => Billing::Uptime,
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
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: EstimateArgs,
    }

    #[test]
    fn dates_count_days_from_the_epoch() {
        assert_eq!(days_from_civil("1970-01-01"), Some(0));
        assert_eq!(days_from_civil("2026-12-04"), Some(20_791));
        assert_eq!(days_from_civil("2027-03-01T00:00:00Z"), Some(20_878));
        assert_eq!(days_from_civil("2026-13-01"), None);
    }

    #[test]
    fn a_commitment_needs_both_its_amount_and_its_end_date() {
        let args = |list: &[&str]| {
            Cli::try_parse_from(std::iter::once("estimate").chain(list.iter().copied()))
                .map(|cli| cli.args)
        };
        assert!(args(&["--commitment", "1200000"]).is_err());
        assert!(args(&["--commitment-end", "2027-06-30"]).is_err());
        let both = args(&["--commitment", "1200000", "--commitment-end", "2027-06-30"]).unwrap();
        assert_eq!(both.commitment, Some(1_200_000.0));
        assert_eq!(both.commitment_end.as_deref(), Some("2027-06-30"));
        assert_eq!(args(&[]).unwrap().days, 30);
        assert!(args(&["--days", "0"]).is_err());
        assert!(args(&["--credit-price", "-1"]).is_err());
        assert!(args(&["--commitment-end", "2027-13-01", "--commitment", "1"]).is_err());
    }

    fn parse(list: &[&str]) -> EstimateArgs {
        Cli::try_parse_from(std::iter::once("estimate").chain(list.iter().copied()))
            .expect("arguments parse")
            .args
    }

    #[test]
    fn pdf_takes_an_optional_path() {
        assert_eq!(parse(&[]).pdf, None);
        assert_eq!(
            parse(&["--pdf"]).pdf,
            Some(PathBuf::from("superheavy-estimate.pdf"))
        );
        assert_eq!(
            parse(&["--pdf", "--yes"]).pdf,
            Some(PathBuf::from("superheavy-estimate.pdf"))
        );
        assert_eq!(
            parse(&["--pdf", "q4.pdf"]).pdf,
            Some(PathBuf::from("q4.pdf"))
        );
        assert_eq!(
            parse(&["--pdf", "Q4.PDF"]).pdf,
            Some(PathBuf::from("Q4.PDF"))
        );
        for path in [
            "Quarterly estimate",
            "report.png",
            "report.pdf.png",
            ".pdf",
            "dir/.pdf",
            "report.pdf/.",
            "Trailing dot.pdf/.",
            "x.pdf/",
        ] {
            let error = Cli::try_parse_from(["estimate", "--pdf", path])
                .err()
                .unwrap_or_else(|| panic!("{path} is accepted"));
            assert!(
                error
                    .to_string()
                    .contains("--pdf needs a path ending in .pdf"),
                "{error}"
            );
        }
        assert!(parse(&["--pdf", "--no-open"]).no_open);
        assert!(!parse(&["--pdf"]).no_open);
        assert!(
            Cli::try_parse_from(["estimate", "--no-open"]).is_err(),
            "--no-open needs --pdf"
        );
    }

    #[test]
    fn the_hint_repeats_the_flags_that_change_the_figures() {
        assert_eq!(rerun_with_pdf(&parse(&[])), "superheavy estimate --pdf");
        assert_eq!(
            rerun_with_pdf(&parse(&[
                "-c",
                "prod west",
                "--credit-price",
                "2.60",
                "--days",
                "14",
                "--commitment",
                "1200000",
                "--commitment-end",
                "2027-06-30",
                "--out",
                "it's.csv",
                "--yes",
                "--json",
            ])),
            "superheavy estimate --connection 'prod west' --credit-price 2.6 --days 14 \
             --commitment 1200000 --commitment-end 2027-06-30 --out 'it'\\''s.csv' --pdf"
        );
        assert_eq!(
            rerun_with_pdf(&parse(&["--days", "30"])),
            "superheavy estimate --pdf"
        );
    }

    #[test]
    fn the_deploy_hint_carries_the_connection_and_the_credit_price() {
        assert_eq!(deploy(&parse(&[])), "superheavy deploy aws");
        assert_eq!(
            deploy(&parse(&[
                "-c",
                "prod west",
                "--credit-price",
                "2.60",
                "--days",
                "14"
            ])),
            "superheavy deploy aws --connection 'prod west' --credit-price 2.6"
        );
    }
}
