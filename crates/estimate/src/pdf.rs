//! The estimate as a PDF report, printed by the Hatchmark CLI from a project written to a
//! temporary directory.

use std::fmt::{self, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};

use superheavy_core::rightsizing::recommendations;

use crate::report::{action_label, share_label};
use crate::{Estimate, Inputs, Plan, Range, SHORT_LOOKBACK_DAYS, Share, Tier, solo_resume_factor};

const TOP: usize = 5;
const REPORT: &str = "estimate";
const LOGO: &str = include_str!("../../../docs/logo/light.svg");
const WHAT: &str = "**A Snowflake cache in your own cloud.** Superheavy is an open-source read cache for Snowflake. It copies the tables your tools read most into object storage in your cloud and answers eligible queries there with DuckDB. Superheavy answers eligible queries on its own servers. Otherwise, including on an engine error, it forwards the query to Snowflake. Snowflake keeps every table and remains the source of truth.";

/// The command that installs the Hatchmark CLI.
pub const INSTALL: &str = "npm install -g hatchmark";

/// The oldest Hatchmark CLI that prints the report.
pub const MINIMUM: &str = "0.1.1";

/// Why the PDF report could not be printed.
#[derive(Debug)]
pub enum Error {
    /// The hatchmark command is not on the PATH.
    Missing,
    /// The installed Hatchmark is older than [`MINIMUM`]; holds the version it reported.
    Outdated(String),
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
            Error::Outdated(found) => write!(
                f,
                "the PDF report needs Hatchmark {MINIMUM} or later, and {found} is installed. \
                 Update it: {INSTALL}"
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

/// Checks that the hatchmark command runs and is at least [`MINIMUM`], so a missing or outdated
/// install is reported before the estimate connects to the account.
pub fn check() -> Result<(), Error> {
    let output = hatchmark()
        .args(["version", "--json"])
        .output()
        .map_err(spawn_error)?;
    if output.status.success() {
        supported(&output.stdout)
    } else {
        Err(Error::Failed(failure(&output)))
    }
}

/// Whether the output of `hatchmark version --json` names a version at least [`MINIMUM`].
pub fn supported(version_json: &[u8]) -> Result<(), Error> {
    let found = serde_json::from_slice::<serde_json::Value>(version_json)
        .ok()
        .and_then(|v| v.get("version")?.as_str().map(str::to_string))
        .unwrap_or_else(|| "an unknown version".to_string());
    match (release(&found), release(MINIMUM)) {
        (Some(found), Some(minimum)) if found >= minimum => Ok(()),
        _ => Err(Error::Outdated(found)),
    }
}

fn release(version: &str) -> Option<[u64; 3]> {
    let mut parts = version
        .split(['-', '+'])
        .next()?
        .split('.')
        .map(|part| part.parse().ok());
    Some([parts.next()??, parts.next()??, parts.next()??])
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
    let servers = plan
        .tier
        .map_or("Superheavy server in your cloud".to_string(), |t: Tier| {
            format!("Superheavy server in your cloud ({})", t.instance)
        });
    let lines = [
        (
            "Snowflake warehouse time that stops".to_string(),
            Range {
                low: estimate.avoided_compute_range.low * m * price,
                high: estimate.avoided_compute_range.high * m * price,
            },
        ),
        (
            "Snowflake cloud services".to_string(),
            Range {
                low: -estimate.cloud_services_increase_bound * m * price,
                high: estimate.cloud_services_saved * m * price,
            },
        ),
        (
            "Snowflake credits to keep the copy in sync".to_string(),
            Range {
                low: -solo_resume_factor() * sync,
                high: -sync,
            },
        ),
        (
            servers,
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
        ("low_month", "Low end"),
        ("high_month", "High end"),
        ("low_year", "Low end, a year"),
        ("high_year", "High end, a year"),
    ] {
        metrics.push((name, metric(label, "savings", name, Format::Usd)));
    }

    let read_total: f64 = plan.shares.values().sum();
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0);
    let mut reads = Csv::new(&["answered_by", "spend_month"]);
    for (share, credits) in &plan.shares {
        reads.row(
            &[if *share == Share::Served {
                "Superheavy"
            } else {
                "Snowflake"
            }],
            &[month(*credits)],
        );
    }
    files.push(("data/reads.csv".to_string(), reads.0));
    sources.push("reads");
    metrics.push((
        "spend_month",
        metric("Read spend a month", "reads", "spend_month", Format::Usd),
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
            metric(
                "Read spend a month",
                "fallbacks",
                "spend_month",
                Format::Usd,
            ),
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
            metric("Saved a month, low end", "warehouses", "low", Format::Usd),
        ));
        metrics.push((
            "saved_high",
            metric("Saved a month, high end", "warehouses", "high", Format::Usd),
        ));
    }

    let facts: [(&'static str, &'static str, Format, f64); 4] = [
        ("credit_price", "Credit price", Format::UsdCents, price),
        (
            "high_availability",
            "Servers with high availability a month",
            Format::Usd,
            estimate.high_availability_usd_per_month,
        ),
        (
            "lookback_days",
            "Days of usage logs",
            Format::Number(1),
            inputs.lookback.days,
        ),
        (
            "served_spend",
            "Read spend Superheavy answers",
            Format::Percent,
            if read_total > 0.0 {
                served / read_total
            } else {
                0.0
            },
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
        "version: 1\nname: Savings estimate\nbrand:\n  logo: logo.svg\ndataDir: data\nmetricsDir: metrics\ndashboardsDir: dashboards\noutDir: dist\nlocale: en-US\ncurrency: USD\ntimezone: UTC\ntelemetry: false\nsources:\n",
    );
    for source in &sources {
        let _ = write!(
            project,
            "  {source}:\n    type: csv\n    path: data/{source}.csv\n"
        );
    }
    files.push(("hatchmark.yaml".to_string(), project));
    files.push(("logo.svg".to_string(), LOGO.to_string()));
    for (name, metric) in &metrics {
        files.push((format!("metrics/{name}.yaml"), metric.yaml()));
    }

    let mut report = format!(
        "---\ntitle: Snowflake savings estimate\n{}pdf:\n  paper: letter\n---\n\n",
        period(inputs)
    );
    let _ = writeln!(
        report,
        "Superheavy would save this Snowflake account **{{{{low_month}}}} to {{{{high_month}}}} a month**, {{{{low_year}}}} to {{{{high_year}}}} a year, after its own running cost.\n"
    );
    let _ = writeln!(report, "## What Superheavy is\n\n{WHAT}\n");
    let _ = writeln!(
        report,
        "## Where the savings come from\n\nSuperheavy would answer {{{{served_spend}}}} of the account's read spend. The rest stays on Snowflake."
    );
    block(
        &mut report,
        "type: table\ntitle: Net savings a month\nsubtitle: false\nby: [line]\nmetrics: [low_month, high_month]\nsort:\n  by: high_month\n  order: desc\n",
    );
    let _ = writeln!(
        report,
        "The low end counts the least warehouse time that stops and a whole warehouse resume for every sync. {}\n",
        if inputs.price.assumed {
            "Priced at {{credit_price}} a credit, the list price; \\-\\-credit\\-price sets yours."
        } else {
            "Priced at {{credit_price}} a credit."
        }
    );
    if let Some(t) = plan.tier {
        let _ = writeln!(
            report,
            "With high availability, two {} servers behind a load balancer, the servers would cost {{{{high_availability}}}} a month instead.\n",
            t.instance
        );
    }
    if inputs.lookback.days < SHORT_LOOKBACK_DAYS {
        let _ = writeln!(
            report,
            "**Based on only {{{{lookback_days}}}} days of usage logs.**\n"
        );
    }
    let _ = write!(
        report,
        "## Next step\n\nSet up Superheavy in your cloud: [superheavy.dev/docs/quickstart](https://superheavy.dev/docs/quickstart)."
    );
    if let Some(csv) = csv {
        let _ = write!(report, " Every figure and its formula: {}.", markdown(csv));
    }
    let _ = writeln!(report, "\n\n---\n\n## Detail");
    block(
        &mut report,
        "type: pie\ntitle: Who answers the read spend\nsubtitle: Read spend a month\nby: answered_by\nmetric: spend_month\nheight: compact\n",
    );
    if !fallbacks.is_empty() {
        block(
            &mut report,
            &format!(
                "type: bar_list\ntitle: Why the other reads stay on Snowflake\nsubtitle: Read spend a month\nmetric: fallback_spend\nby: reads\nlimit: {TOP}\n"
            ),
        );
    }
    if !recommended.is_empty() {
        block(
            &mut report,
            "type: table\ntitle: Warehouses once the served reads move\nsubtitle: false\nby: [warehouse, action]\nmetrics: [saved_low, saved_high]\nsort:\n  by: saved_high\n  order: desc\n",
        );
    }
    files.push((format!("reports/{REPORT}.md"), report));
    files
}
