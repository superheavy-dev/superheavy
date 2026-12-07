//! The estimate as a PDF report, printed by the Hatchmark CLI from a project written to a
//! temporary directory.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};

use superheavy_core::rightsizing::recommendations;

use crate::report::{action_label, share_label};
use crate::{
    DAYS_PER_MONTH, Estimate, Inputs, Plan, Range, SHORT_LOOKBACK_DAYS, Share, Tier,
    solo_resume_factor,
};

const TOP: usize = 5;
const HOURS_PER_SCALED_MONTH: f64 = DAYS_PER_MONTH * 24.0;
const REPORT: &str = "estimate";

/// The command that installs the Hatchmark CLI.
pub const INSTALL: &str = "npm install -g hatchmark";

/// Why the PDF report could not be printed.
#[derive(Debug)]
pub enum Error {
    /// The hatchmark command is not on the PATH.
    Missing,
    /// Hatchmark ran and failed, with its own explanation.
    Failed(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Missing => write!(
                f,
                "the PDF report is printed by the Hatchmark CLI (https://hatchmark.dev), which is not \
                 installed. Install it with Node.js 22.18 or later: {INSTALL}"
            ),
            Error::Failed(why) => write!(f, "Hatchmark could not print the PDF report: {why}"),
        }
    }
}

impl std::error::Error for Error {}

fn hatchmark() -> Command {
    let mut command = Command::new(if cfg!(windows) {
        "hatchmark.cmd"
    } else {
        "hatchmark"
    });
    command
        .stdin(Stdio::null())
        .env("HATCHMARK_TELEMETRY_DISABLED", "1");
    command
}

fn spawn_error(error: std::io::Error) -> Error {
    if error.kind() == std::io::ErrorKind::NotFound {
        Error::Missing
    } else {
        Error::Failed(error.to_string())
    }
}

/// Checks that the hatchmark command runs, so a missing install is reported before the estimate
/// connects to the account.
pub fn check() -> Result<(), Error> {
    let output = hatchmark()
        .args(["version", "--json"])
        .output()
        .map_err(spawn_error)?;
    if output.status.success() {
        Ok(())
    } else {
        Err(Error::Failed(failure(&output)))
    }
}

/// Writes PROJECT to a temporary directory and prints its report to OUT, an absolute path.
/// Hatchmark downloads a headless Chromium once when it finds no Chrome, Edge or Chromium.
pub fn render(project: &[(String, String)], out: &Path) -> Result<(), Error> {
    let io = |error: std::io::Error| Error::Failed(error.to_string());
    let dir = tempfile::tempdir().map_err(io)?;
    for (path, contents) in project {
        let path = dir.path().join(path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(io)?;
        }
        std::fs::write(path, contents).map_err(io)?;
    }
    let output = hatchmark()
        .arg("render")
        .arg(REPORT)
        .arg("--cwd")
        .arg(dir.path())
        .arg("--out")
        .arg(out)
        .args(["--install-browser", "--json"])
        .output()
        .map_err(spawn_error)?;
    if output.status.success() {
        Ok(())
    } else {
        Err(Error::Failed(failure(&output)))
    }
}

fn failure(output: &std::process::Output) -> String {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let diagnostics: Vec<String> = serde_json::from_str::<serde_json::Value>(stdout.trim())
        .ok()
        .and_then(|result| result.get("diagnostics").cloned())
        .and_then(|d| d.as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter(|d| d.get("severity").and_then(|s| s.as_str()) == Some("error"))
        .filter_map(|d| {
            let message = d.get("message")?.as_str()?;
            Some(match d.get("help").and_then(|h| h.as_str()) {
                Some(help) => format!("{message} ({help})"),
                None => message.to_string(),
            })
        })
        .collect();
    if !diagnostics.is_empty() {
        return diagnostics.join("; ");
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stderr = stderr.trim();
    if stderr.is_empty() {
        format!("hatchmark exited with {}", output.status)
    } else {
        stderr.to_string()
    }
}

struct Csv(String);

impl Csv {
    fn new(columns: &[&str]) -> Self {
        let mut csv = Csv(String::new());
        csv.text_row(columns);
        csv
    }

    fn text_row(&mut self, fields: &[&str]) {
        let row: Vec<String> = fields
            .iter()
            .map(|f| format!("\"{}\"", f.replace('"', "\"\"")))
            .collect();
        let _ = writeln!(self.0, "{}", row.join(","));
    }

    fn row(&mut self, text: &[&str], numbers: &[f64]) {
        let mut fields: Vec<String> = text
            .iter()
            .map(|f| format!("\"{}\"", f.replace('"', "\"\"")))
            .collect();
        fields.extend(
            numbers
                .iter()
                .map(|n| format!("{}", if n.is_finite() { *n + 0.0 } else { 0.0 })),
        );
        let _ = writeln!(self.0, "{}", fields.join(","));
    }
}

enum Format {
    Usd,
    UsdCents,
    Number(u8),
    Percent,
}

impl Format {
    fn yaml(&self) -> String {
        match self {
            Format::Usd => "  type: currency\n  decimals: 0\n".into(),
            Format::UsdCents => "  type: currency\n  decimals: 2\n".into(),
            Format::Number(decimals) => format!("  type: number\n  decimals: {decimals}\n"),
            Format::Percent => "  type: percent\n  decimals: 0\n".into(),
        }
    }
}

struct Metric {
    label: &'static str,
    table: &'static str,
    column: &'static str,
    format: Format,
}

fn metric(
    label: &'static str,
    table: &'static str,
    column: &'static str,
    format: Format,
) -> Metric {
    Metric {
        label,
        table,
        column,
        format,
    }
}

impl Metric {
    fn yaml(&self) -> String {
        let mut out = format!(
            "label: {}\ntype: aggregate\ntable: {}\naggregate: sum\ncolumn: {}\n",
            self.label, self.table, self.column
        );
        let _ = write!(out, "format:\n{}better: neutral\n", self.format.yaml());
        out
    }
}

/// Text from the account, with every Markdown and reference character made literal.
pub fn markdown(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_ascii_punctuation() {
            out.push('\\');
        }
        if c.is_control() {
            out.push(' ');
        } else {
            out.push(c);
        }
    }
    out
}

fn date(text: &str) -> Option<jiff::civil::Date> {
    text.get(..10)?.parse().ok()
}

fn period(inputs: &Inputs) -> String {
    let from = date(&inputs.lookback.from);
    let to = date(&inputs.lookback.to).map(|to| {
        let midnight = inputs.lookback.to[10..]
            .chars()
            .all(|c| matches!(c, 'T' | '0' | ':' | '.' | 'Z' | ' '));
        if midnight {
            to
        } else {
            to.tomorrow().unwrap_or(to)
        }
    });
    match (from, to) {
        (Some(from), Some(end)) => {
            let start = if from < end {
                from
            } else {
                end.yesterday().unwrap_or(end)
            };
            format!(
                "period:\n  asOf: {}\n  range: {{ start: {start}, end: {end} }}\n  compare: none\n",
                end.yesterday().unwrap_or(end)
            )
        }
        _ => format!(
            "period:\n  asOf: {}\n  range: all_time\n  compare: none\n",
            &jiff::Timestamp::now().to_string()[..10]
        ),
    }
}

fn block(out: &mut String, yaml: &str) {
    let _ = write!(out, "\n```hatchmark\n{yaml}```\n\n");
}

/// The Hatchmark project that prints the estimate: each file's path inside the project and its
/// contents. Every figure is a row in a CSV source and every number in the words a metric, so
/// the words and the tables print the same values. CSV names the file that holds every figure
/// and its formula, when one was written.
pub fn project(
    inputs: &Inputs,
    plan: &Plan,
    estimate: &Estimate,
    csv: Option<&str>,
) -> Vec<(String, String)> {
    let price = inputs.price.usd;
    let m = estimate.months_per_window;
    let month = |credits: f64| credits * m * price;
    let mut files = Vec::new();
    let mut metrics: Vec<(&'static str, Metric)> = Vec::new();
    let mut sources: Vec<&'static str> = Vec::new();

    let sync = estimate.sync_credits_per_month * price;
    let tier = plan
        .tier
        .map_or("no deployment needed".to_string(), |t: Tier| {
            format!(
                "2 x {}, {:.1} GB mirror, AWS us-east-1 on-demand prices",
                t.instance,
                plan.hot_set_bytes as f64 / 1e9
            )
        });
    let lines = [
        (
            "Warehouse time that stops".to_string(),
            Range {
                low: estimate.avoided_compute_range.low * m * price,
                high: estimate.avoided_compute_range.high * m * price,
            },
        ),
        (
            "Cloud services: saved, or at the low end the lost daily allowance and sync polling"
                .to_string(),
            Range {
                low: -estimate.cloud_services_increase_bound * m * price,
                high: estimate.cloud_services_saved * m * price,
            },
        ),
        (
            format!(
                "Sync copies ({:.1} credits a month, {:.1} times at the low end)",
                estimate.sync_credits_per_month + 0.0,
                solo_resume_factor()
            ),
            Range {
                low: -solo_resume_factor() * sync,
                high: -sync,
            },
        ),
        (
            format!("Infrastructure in your cloud ({tier})"),
            Range {
                low: -estimate.infrastructure_usd_per_month,
                high: -estimate.infrastructure_usd_per_month,
            },
        ),
    ];
    let mut savings = Csv::new(&["line", "low_month", "high_month", "low_year", "high_year"]);
    for (line, range) in &lines {
        savings.row(
            &[line],
            &[range.low, range.high, range.low * 12.0, range.high * 12.0],
        );
    }
    files.push(("data/savings.csv".to_string(), savings.0));
    sources.push("savings");
    for (name, label) in [
        ("low_month", "Low, a month"),
        ("high_month", "High, a month"),
        ("low_year", "Low, a year"),
        ("high_year", "High, a year"),
    ] {
        metrics.push((name, metric(label, "savings", name, Format::Usd)));
    }

    let read_total: f64 = plan.shares.values().sum();
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0);
    let reads_total: u64 = plan.queries.values().sum();
    let served_reads = plan.queries.get(&Share::Served).copied().unwrap_or(0);
    let reads_a_month = |share: &Share| plan.queries.get(share).copied().unwrap_or(0) as f64 * m;
    let mut reads = Csv::new(&["reads", "answered_by", "reads_month", "spend_month"]);
    for (share, credits) in &plan.shares {
        reads.row(
            &[
                share_label(*share),
                if *share == Share::Served {
                    "Mirror"
                } else {
                    "Snowflake"
                },
            ],
            &[reads_a_month(share), month(*credits)],
        );
    }
    files.push(("data/reads.csv".to_string(), reads.0));
    sources.push("reads");
    metrics.push((
        "reads_month",
        metric("Reads a month", "reads", "reads_month", Format::Number(0)),
    ));
    metrics.push((
        "spend_month",
        metric("Spend a month", "reads", "spend_month", Format::Usd),
    ));
    let fallbacks: Vec<(&Share, &f64)> = plan
        .shares
        .iter()
        .filter(|(share, credits)| **share != Share::Served && **credits > 0.0)
        .collect();
    if !fallbacks.is_empty() {
        let mut csv = Csv::new(&["reads", "spend_month"]);
        for (share, credits) in &fallbacks {
            csv.row(&[share_label(**share)], &[month(**credits)]);
        }
        files.push(("data/fallbacks.csv".to_string(), csv.0));
        sources.push("fallbacks");
        metrics.push((
            "fallback_spend",
            metric("Spend a month", "fallbacks", "spend_month", Format::Usd),
        ));
    }

    let mut constructs: BTreeMap<String, f64> = BTreeMap::new();
    for (name, credits) in &plan.constructs {
        *constructs
            .entry(superheavy_telemetry::construct(name))
            .or_default() += credits;
    }
    if !constructs.is_empty() {
        let mut csv = Csv::new(&["construct", "spend_month"]);
        for (name, credits) in &constructs {
            csv.row(&[name], &[month(*credits)]);
        }
        files.push(("data/constructs.csv".to_string(), csv.0));
        sources.push("constructs");
        metrics.push((
            "construct_spend",
            metric("Spend a month", "constructs", "spend_month", Format::Usd),
        ));
    }

    let recommended = recommendations(&estimate.warehouses);
    if !recommended.is_empty() {
        let mut csv = Csv::new(&["warehouse", "action", "low", "high"]);
        for r in &recommended {
            csv.row(
                &[&r.warehouse, &action_label(r.action)],
                &[month(r.saves_compute_low), month(r.saves_compute_high)],
            );
        }
        files.push(("data/warehouses.csv".to_string(), csv.0));
        sources.push("warehouses");
        metrics.push((
            "saved_low",
            metric("Saved a month, low", "warehouses", "low", Format::Usd),
        ));
        metrics.push((
            "saved_high",
            metric("Saved a month, high", "warehouses", "high", Format::Usd),
        ));
    }

    let served_per_month = served_reads as f64 * m;
    let share = |part: f64, whole: f64| if whole > 0.0 { part / whole } else { 0.0 };
    let facts: [(&'static str, &'static str, Format, f64); 9] = [
        ("credit_price", "Credit price", Format::UsdCents, price),
        (
            "lookback_days",
            "Lookback days",
            Format::Number(1),
            inputs.lookback.days,
        ),
        (
            "month_days",
            "Days in a month",
            Format::Number(2),
            DAYS_PER_MONTH,
        ),
        ("scaled_by", "Scaled by", Format::Number(0), m),
        (
            "served_spend",
            "Read spend from the mirror",
            Format::Percent,
            share(served, read_total),
        ),
        (
            "served_reads",
            "Reads from the mirror",
            Format::Percent,
            share(served_reads as f64, reads_total as f64),
        ),
        (
            "free_reads",
            "Reads with no warehouse",
            Format::Number(0),
            inputs.workload.warehouse_free_reads as f64,
        ),
        (
            "mirror_reads_month",
            "Mirror reads a month",
            Format::Number(0),
            served_per_month,
        ),
        (
            "mirror_reads_hour",
            "Mirror reads an hour",
            Format::Number(1),
            served_per_month / HOURS_PER_SCALED_MONTH,
        ),
    ];
    let names: Vec<&str> = facts.iter().map(|f| f.0).collect();
    let mut fact_rows = Csv::new(&names);
    fact_rows.row(&[], &facts.iter().map(|f| f.3).collect::<Vec<_>>());
    files.push(("data/facts.csv".to_string(), fact_rows.0));
    sources.push("facts");
    for (name, label, format, _) in facts {
        metrics.push((name, metric(label, "facts", name, format)));
    }

    let mut project = String::from(
        "version: 1\nname: Superheavy\ndataDir: data\nmetricsDir: metrics\ndashboardsDir: dashboards\noutDir: dist\nlocale: en-US\ncurrency: USD\ntimezone: UTC\ntelemetry: false\nsources:\n",
    );
    for source in &sources {
        let _ = write!(
            project,
            "  {source}:\n    type: csv\n    path: data/{source}.csv\n"
        );
    }
    files.push(("hatchmark.yaml".to_string(), project));
    for (name, metric) in &metrics {
        files.push((format!("metrics/{name}.yaml"), metric.yaml()));
    }

    let mut report = format!(
        "---\ntitle: Superheavy savings estimate\n{}---\n\n",
        period(inputs)
    );
    let _ = writeln!(
        report,
        "Net savings of **{{{{low_month}}}} to {{{{high_month}}}} a month**, {{{{low_year}}}} to {{{{high_year}}}} a year.\n"
    );
    let _ = writeln!(
        report,
        "The lookback holds {{{{lookback_days}}}} days of usage logs, scaled to a {{{{month_days}}}}-day month. Region {}. Credit price {{{{credit_price}}}}{}.",
        markdown(&inputs.region),
        if inputs.price.assumed {
            ", the on-demand Enterprise list price in us-east-1; pass \\-\\-credit\\-price with yours"
        } else {
            ""
        }
    );
    if inputs.lookback.days < SHORT_LOOKBACK_DAYS {
        let _ = writeln!(
            report,
            "\n**Only {{{{lookback_days}}}} days of history, so every monthly figure is that history scaled {{{{scaled_by}}}} times.** Run again once the account has a week or more."
        );
    }
    block(
        &mut report,
        "type: table\ntitle: Net savings\nby: [line]\nmetrics: [low_month, high_month, low_year, high_year]\nsort:\n  by: high_month\n  order: desc\n",
    );
    let _ = writeln!(
        report,
        "The low end takes the least warehouse time that stops, every cloud-services increase and no cloud-services saving, and charges each sync copy a whole resume. Infrastructure leaves out the sync controller, NAT, monitoring and data transfer.\n"
    );

    let _ = writeln!(
        report,
        "---\n\n## Reads answered from the mirror and by Snowflake\n\nSuperheavy answers {{{{served_spend}}}} of read spend ({{{{served_reads}}}} of reads) from the mirror. The rest goes to Snowflake. {{{{free_reads}}}} successful SELECTs were answered by the result cache or metadata. They use no warehouse compute and are not counted."
    );
    block(
        &mut report,
        "type: pie\ntitle: Read spend a month\nby: answered_by\nmetric: spend_month\nheight: compact\n",
    );
    block(
        &mut report,
        "type: table\ntitle: Reads by who answers them\nby: [reads, answered_by]\nmetrics: [reads_month, spend_month]\npercentOfTotal: [spend_month]\nsort:\n  by: spend_month\n  order: desc\n",
    );
    let _ = writeln!(report, "---\n\n## Top reasons reads stay on Snowflake\n");
    if !fallbacks.is_empty() {
        block(
            &mut report,
            &format!(
                "type: bar_list\ntitle: Read spend a month that stays on Snowflake\nmetric: fallback_spend\nby: reads\nlimit: {TOP}\n"
            ),
        );
    } else {
        let _ = writeln!(
            report,
            "None: every attributed read is answered from the mirror.\n"
        );
    }
    if !constructs.is_empty() {
        block(
            &mut report,
            &format!(
                "type: bar_list\ntitle: Constructs outside the allowlist, by the read spend they keep on Snowflake\nmetric: construct_spend\nby: construct\nlimit: {TOP}\n"
            ),
        );
        let _ = writeln!(
            report,
            "A function that is not a Snowflake built-in, such as a user-defined function, is listed as function other.\n"
        );
    }

    let _ = writeln!(
        report,
        "## Embedded BI headroom\n\nThe mirror takes {{{{mirror_reads_month}}}} reads a month, {{{{mirror_reads_hour}}}} an hour on average over the lookback. None of them waits for a Snowflake warehouse to resume or for a cluster to free up."
    );
    if recommended.is_empty() {
        let _ = writeln!(
            report,
            "\nNo warehouse suspends, shrinks or splits once the served reads move.\n"
        );
    } else {
        block(
            &mut report,
            "type: table\ntitle: Warehouses once the served reads move\nby: [warehouse, action]\nmetrics: [saved_low, saved_high]\nsort:\n  by: saved_high\n  order: desc\n",
        );
    }
    let _ = writeln!(
        report,
        "Peak clusters come from a replay of each warehouse's uptime with and without the served reads. Latency is not estimated: the usage logs hold no timing for answers from the mirror.\n"
    );
    if let Some(csv) = csv {
        let _ = write!(report, "Every figure and its formula: {}. ", markdown(csv));
    }
    let _ = writeln!(
        report,
        "Printed by superheavy {}. The estimate runs only read-only queries on the account's usage views. This report holds no SQL text or literal.",
        markdown(env!("CARGO_PKG_VERSION"))
    );
    files.push((format!("reports/{REPORT}.md"), report));
    files
}
