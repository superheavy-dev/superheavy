//! Anonymous usage telemetry for Superheavy's command-line tools.
//!
//! Every field that can leave the machine is declared in `collector/schema.json`, which the
//! collector enforces and TELEMETRY.md lists. A batch that does not match it is dropped before it
//! is sent. Telemetry is off when SUPERHEAVY_TELEMETRY is off, 0 or false, when DO_NOT_TRACK is
//! set, in CI, or when `enabled = false` is in the settings file; the environment is read before
//! the file, so an opt-out in the environment never reads or writes it.

use std::collections::BTreeMap;
use std::io::{IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

mod names;

pub use names::{FLAGS, construct, fallback, object_kind, region, source_type};

/// Where batches go unless SUPERHEAVY_TELEMETRY_ENDPOINT names another URL.
pub const ENDPOINT: &str = "https://tel.superheavy.dev/v1/batch";
/// The page that lists every field and how to turn telemetry off.
pub const DOCS: &str = "https://github.com/superheavy-dev/superheavy/blob/main/TELEMETRY.md";
/// The schema every batch must match, shared with the collector.
pub const SCHEMA: &str = include_str!("../../../collector/schema.json");

const SCHEMA_VERSION: u16 = 1;
const TIMEOUT: Duration = Duration::from_secs(3);
const SEND_VARIABLE: &str = "SUPERHEAVY_TELEMETRY_SEND";
const SEND_ARGUMENT: &str = "--superheavy-telemetry-send";
const ROOT_VARIABLE: &str = "SUPERHEAVY_TELEMETRY_SEND_ROOT";
const SETTINGS_FILE: &str = "telemetry.toml";
const SENT_FILE: &str = "telemetry-sent.jsonl";
const KEPT_BATCHES: usize = 10;
const CI_VARIABLES: [&str; 12] = [
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "BUILDKITE",
    "CIRCLECI",
    "JENKINS_URL",
    "TF_BUILD",
    "TEAMCITY_VERSION",
    "CODEBUILD_BUILD_ID",
    "BITBUCKET_BUILD_NUMBER",
    "TRAVIS",
    "DRONE",
];

/// The binary that sends a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    Estimate,
    Sync,
    FrontDoor,
}

/// One event. The fields of each are documented in collector/schema.json.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    Command(Command),
    Estimate(Estimate),
    SyncPlan(SyncPlan),
    SyncApprove(SyncApprove),
    SyncHeartbeat(SyncHeartbeat),
    FrontDoorStatements(FrontDoorStatements),
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Command {
    pub command: &'static str,
    pub flags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub days: Option<u32>,
    pub duration_ms: u64,
    pub exit: Exit,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Exit {
    Ok,
    UsageError,
    Failed,
    Interrupted,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Estimate {
    pub auth: &'static str,
    pub stage_ms: BTreeMap<&'static str, u64>,
    pub queries: u64,
    pub read_families: u64,
    pub tables: u64,
    pub warehouses: u64,
    pub share_pct: BTreeMap<&'static str, f64>,
    pub constructs: BTreeMap<String, u64>,
    pub hot_set_bytes: u64,
    pub spend_usd_per_month: f64,
    pub net_low_usd_per_month: f64,
    pub net_high_usd_per_month: f64,
    pub savings_low_pct: f64,
    pub savings_high_pct: f64,
    pub credit_price_usd: f64,
    pub credit_price_assumed: bool,
    pub commitment: bool,
    pub snowflake_cloud: String,
    pub snowflake_region: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SyncPlan {
    pub days: u32,
    pub tables_listed: u64,
    pub tables_selected: u64,
    pub tables_not_selected: u64,
    pub tables_blocked: u64,
    pub block_reasons: BTreeMap<String, u64>,
    pub families: u64,
    pub family_outcomes: BTreeMap<String, u64>,
    pub incomplete_sibling_census: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SyncApprove {
    pub tables: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SyncHeartbeat {
    pub reason: Beat,
    pub uptime_s: u64,
    pub tables: u64,
}

/// Why a running `sync run` sends a heartbeat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Beat {
    Start,
    Daily,
    Stop,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct FrontDoorStatements {
    pub period_s: u64,
    pub served: u64,
    pub live: u64,
    pub fallbacks: BTreeMap<&'static str, u64>,
}

/// The most fallback keys one [FrontDoorStatements] carries.
pub const TOP_FALLBACKS: usize = 32;

/// The queries a running front door answered from the mirror, and why each other one went to
/// Snowflake, as keys from [fallback] only. Counting never waits: each count is one atomic
/// increment. A front door whose telemetry cannot send reports nothing; its [Fallbacks::totals]
/// still count, for its own dashboard.
#[derive(Debug)]
pub struct Fallbacks {
    counting: AtomicBool,
    since: std::sync::Mutex<tokio::time::Instant>,
    served: AtomicU64,
    reasons: Box<[AtomicU64]>,
    served_total: AtomicU64,
    reasons_total: Box<[AtomicU64]>,
}

/// The counts of a front door since it started.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    pub served: u64,
    pub live: u64,
    /// Every key with a count above zero, the most frequent first.
    pub fallbacks: Vec<(&'static str, u64)>,
}

impl Default for Fallbacks {
    fn default() -> Self {
        let zeros = || {
            names::fallback_keys()
                .iter()
                .map(|_| AtomicU64::new(0))
                .collect()
        };
        Fallbacks {
            counting: AtomicBool::new(true),
            since: std::sync::Mutex::new(tokio::time::Instant::now()),
            served: AtomicU64::new(0),
            reasons: zeros(),
            served_total: AtomicU64::new(0),
            reasons_total: zeros(),
        }
    }
}

impl Fallbacks {
    /// Turns the counts [Fallbacks::report] returns on or off; set it off when the telemetry it
    /// would be sent with is off.
    pub fn set_counting(&self, on: bool) {
        self.counting.store(on, Ordering::Relaxed);
    }

    pub fn served(&self) {
        self.served_total.fetch_add(1, Ordering::Relaxed);
        if self.counting.load(Ordering::Relaxed) {
            self.served.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Counts a query sent to Snowflake for REASON, under the key [fallback] gives it.
    pub fn live(&self, reason: &str) {
        let index = names::fallback_index(reason);
        self.reasons_total[index].fetch_add(1, Ordering::Relaxed);
        if self.counting.load(Ordering::Relaxed) {
            self.reasons[index].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The counts since the front door started, whether or not telemetry is on. Reading them
    /// resets nothing.
    pub fn totals(&self) -> Totals {
        let mut fallbacks: Vec<(&'static str, u64)> = names::fallback_keys()
            .iter()
            .zip(&self.reasons_total)
            .map(|(key, count)| (key.as_str(), count.load(Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect();
        fallbacks.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        Totals {
            served: self.served_total.load(Ordering::Relaxed),
            live: fallbacks.iter().map(|(_, count)| count).sum(),
            fallbacks,
        }
    }

    /// The counts since the last report, with the [TOP_FALLBACKS] most frequent keys, and starts
    /// counting again; `None` when no query was counted.
    pub fn report(&self) -> Option<FrontDoorStatements> {
        let since = std::mem::replace(
            &mut *self
                .since
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            tokio::time::Instant::now(),
        );
        let served = self.served.swap(0, Ordering::Relaxed);
        let mut reasons: Vec<(&'static str, u64)> = names::fallback_keys()
            .iter()
            .zip(&self.reasons)
            .map(|(key, count)| (key.as_str(), count.swap(0, Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect();
        let live = reasons.iter().map(|(_, count)| count).sum::<u64>();
        if served + live == 0 {
            return None;
        }
        reasons.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        Some(FrontDoorStatements {
            period_s: since.elapsed().as_secs(),
            served,
            live,
            fallbacks: reasons.into_iter().take(TOP_FALLBACKS).collect(),
        })
    }
}

/// Runs SERVE, handing SEND the [Fallbacks::report] of FALLBACKS every EVERY while it runs and
/// once more when it ends, however it ends.
pub async fn report_while<T>(
    fallbacks: &Fallbacks,
    every: Duration,
    send: impl Fn(FrontDoorStatements),
    serve: impl Future<Output = T>,
) -> T {
    let report = || {
        if let Some(statements) = fallbacks.report() {
            send(statements);
        }
    };
    let daily = async {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        loop {
            ticks.tick().await;
            report();
        }
    };
    let outcome = tokio::select! {
        outcome = serve => outcome,
        _ = daily => unreachable!("reports never end"),
    };
    report();
    outcome
}

/// Why telemetry is on or off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Variable,
    DoNotTrack,
    Ci,
    Settings,
    NoSettingsDirectory,
    Default,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub on: bool,
    pub reason: Reason,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Settings {
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    install_id: Option<String>,
    #[serde(default)]
    notice_shown: bool,
}

type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

fn process_env(name: &str) -> Option<String> {
    std::env::var_os(name).map(|v| v.into_string().unwrap_or_else(|_| "\u{FFFD}".into()))
}

fn set(env: Env, name: &str) -> Option<String> {
    env(name).filter(|v| !v.trim().is_empty())
}

fn falsy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no" | "disable" | "disabled"
    )
}

/// The opt-out the environment sets, if any. It decides before any file is read.
fn environment_off(env: Env) -> Option<Reason> {
    if set(env, "SUPERHEAVY_TELEMETRY").is_some_and(|v| falsy(&v)) {
        return Some(Reason::Variable);
    }
    if set(env, "DO_NOT_TRACK")
        .is_some_and(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false"))
    {
        return Some(Reason::DoNotTrack);
    }
    if CI_VARIABLES.iter().any(|name| set(env, name).is_some()) {
        return Some(Reason::Ci);
    }
    None
}

fn settings_directory(env: Env) -> Option<PathBuf> {
    let absolute = |value: String| Some(PathBuf::from(value)).filter(|p| p.is_absolute());
    let base = if cfg!(windows) {
        set(env, "APPDATA").and_then(absolute)
    } else {
        set(env, "XDG_CONFIG_HOME").and_then(absolute).or_else(|| {
            set(env, "HOME")
                .and_then(absolute)
                .map(|h| h.join(".config"))
        })
    };
    base.map(|b| b.join("superheavy"))
}

fn read_settings(path: &Path) -> Result<Settings, ()> {
    match read_file(path) {
        Ok(text) => toml::from_str(&text).map_err(|_| ()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
        Err(_) => Err(()),
    }
}

/// The text of the regular file at PATH. Anything else, such as a FIFO, is an error rather than an
/// open that waits for a writer.
fn read_file(path: &Path) -> std::io::Result<String> {
    let mut file = open(std::fs::OpenOptions::new().read(true), path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    Ok(text)
}

/// Opens PATH without waiting on a FIFO: a FIFO with no writer opens for reading at once, and one
/// with no reader fails to open for writing.
fn open(options: &mut std::fs::OpenOptions, path: &Path) -> std::io::Result<std::fs::File> {
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(options, libc::O_NONBLOCK);
    options.open(path)
}

fn write_settings(path: &Path, settings: &Settings) -> std::io::Result<()> {
    let text = toml::to_string(settings).map_err(std::io::Error::other)?;
    write_private(path, text.as_bytes())
}

fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(format!(".{}.tmp", std::process::id()));
    let temporary = PathBuf::from(temporary);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = open(&mut options, &temporary)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    file.write_all(bytes)?;
    std::fs::rename(&temporary, path)
}

fn valid_id(id: &Option<String>) -> Option<String> {
    id.as_deref()
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .filter(random_uuid)
        .map(|id| id.hyphenated().to_string())
}

fn random_uuid(id: &uuid::Uuid) -> bool {
    id.get_version_num() == 4 && id.get_variant() == uuid::Variant::RFC4122
}

/// Changes the settings file under a lock, re-reading it first, so that two processes changing
/// it at once never undo each other. CHANGE gets what was read and returns what to write, or
/// None to leave the file as it is.
fn update_settings(
    path: &Path,
    change: impl FnOnce(Result<Settings, ()>) -> Option<Settings>,
) -> std::io::Result<Option<Settings>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut lock = path.as_os_str().to_owned();
    lock.push(".lock");
    let lock = open(
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false),
        &PathBuf::from(lock),
    )?;
    if !lock.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    lock.lock()?;
    let settings = change(read_settings(path));
    if let Some(settings) = &settings {
        write_settings(path, settings)?;
    }
    Ok(settings)
}

/// Whether telemetry is on in ENV, and why.
pub fn status(env: Env) -> Status {
    if let Some(reason) = environment_off(env) {
        return Status { on: false, reason };
    }
    let Some(directory) = settings_directory(env) else {
        return Status {
            on: false,
            reason: Reason::NoSettingsDirectory,
        };
    };
    match read_settings(&directory.join(SETTINGS_FILE)) {
        Err(()) => Status {
            on: false,
            reason: Reason::Settings,
        },
        Ok(Settings {
            enabled: Some(on), ..
        }) => Status {
            on,
            reason: Reason::Settings,
        },
        Ok(_) => Status {
            on: true,
            reason: Reason::Default,
        },
    }
}

#[derive(Debug)]
enum Mode {
    Off,
    Notice,
    On(Sender),
}

#[derive(Debug)]
struct Sender {
    install_id: String,
    session_id: String,
    endpoint: String,
    debug: bool,
    tty: bool,
    agent: &'static str,
    root: Option<PathBuf>,
}

impl Sender {
    fn new(env: Env, install_id: String, root: Option<&Path>) -> Sender {
        Sender {
            install_id,
            session_id: uuid::Uuid::new_v4().hyphenated().to_string(),
            endpoint: set(env, "SUPERHEAVY_TELEMETRY_ENDPOINT").unwrap_or(ENDPOINT.into()),
            debug: set(env, "SUPERHEAVY_TELEMETRY_DEBUG").is_some_and(|v| !falsy(&v)),
            tty: std::io::stderr().is_terminal(),
            agent: agent(env),
            root: root.map(Path::to_path_buf),
        }
    }
}

/// The telemetry of one process: the events it records and where they go.
#[derive(Debug)]
pub struct Telemetry {
    product: Product,
    mode: Mode,
    started: Instant,
    events: Vec<Event>,
}

impl Telemetry {
    /// Decides from the environment and the settings file whether this process sends anything.
    /// On the first run it prints the notice to stderr, stores a random install id and sends
    /// nothing.
    pub fn start(product: Product) -> Telemetry {
        Self::start_in(product, None, &process_env, &mut std::io::stderr())
    }

    /// [Telemetry::start] for a process that keeps its state in ROOT, such as `sync run`. The
    /// install id and whether the notice was shown are kept in ROOT/telemetry.toml, so that a
    /// container whose home directory does not persist keeps one install id. `enabled = false`
    /// in that file or in the user's settings file turns it off. Nothing is written while ROOT
    /// does not exist, and nothing is sent from that run.
    pub fn start_in_root(product: Product, root: &Path) -> Telemetry {
        Self::start_in(product, Some(root), &process_env, &mut std::io::stderr())
    }

    /// Telemetry that records and sends nothing.
    pub fn off(product: Product) -> Telemetry {
        Telemetry {
            product,
            mode: Mode::Off,
            started: Instant::now(),
            events: Vec::new(),
        }
    }

    fn start_in(
        product: Product,
        root: Option<&Path>,
        env: Env,
        stderr: &mut dyn Write,
    ) -> Telemetry {
        let mode = Self::mode(env, root, stderr);
        Telemetry {
            product,
            mode,
            started: Instant::now(),
            events: Vec::new(),
        }
    }

    fn mode(env: Env, root: Option<&Path>, stderr: &mut dyn Write) -> Mode {
        if sendable(env, root).is_none() {
            return Mode::Off;
        }
        let Some(path) = root
            .map(Path::to_path_buf)
            .or_else(|| settings_directory(env))
            .map(|directory| directory.join(SETTINGS_FILE))
        else {
            return Mode::Off;
        };
        let Ok(settings) = read_settings(&path) else {
            return Mode::Off;
        };
        if let Some(install_id) = valid_id(&settings.install_id)
            && settings.notice_shown
        {
            return Mode::On(Sender::new(env, install_id, root));
        }
        if root.is_some_and(|root| !root.is_dir()) {
            return Mode::Off;
        }
        let seen = root
            .and_then(|_| settings_directory(env))
            .and_then(|directory| read_settings(&directory.join(SETTINGS_FILE)).ok())
            .filter(|settings| settings.notice_shown)
            .and_then(|settings| valid_id(&settings.install_id));
        let first_run = update_settings(&path, |read| {
            let mut settings = read.ok().filter(|s| s.enabled != Some(false))?;
            settings.notice_shown = true;
            settings.install_id = Some(
                valid_id(&settings.install_id)
                    .or_else(|| seen.clone())
                    .unwrap_or_else(|| uuid::Uuid::new_v4().hyphenated().to_string()),
            );
            Some(settings)
        });
        let Ok(Some(settings)) = first_run else {
            return Mode::Off;
        };
        if let Some(install_id) = seen.and(valid_id(&settings.install_id)) {
            return Mode::On(Sender::new(env, install_id, root));
        }
        let _ = writeln!(stderr, "{}", notice());
        Mode::Notice
    }

    /// Whether this process may send anything: telemetry is on and this is not the run that
    /// printed the notice.
    pub fn sends(&self) -> bool {
        matches!(self.mode, Mode::On(_))
    }

    /// Milliseconds since [Telemetry::start].
    pub fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub fn record(&mut self, event: Event) {
        if matches!(self.mode, Mode::On(_)) {
            self.events.push(event);
        }
    }

    /// Sends the recorded events with [Telemetry::send].
    pub fn finish(self) {
        self.send(&self.events);
    }

    /// Hands EVENTS to a detached copy of this binary that sends them, so the caller never waits
    /// on the network. Nothing is sent when the environment or a settings file has turned
    /// telemetry off since [Telemetry::start]: this checks before handing them over, and that copy
    /// checks again just before it posts.
    pub fn send(&self, events: &[Event]) {
        let Some((sender, body)) = self.outgoing(&process_env, events) else {
            return;
        };
        if sender.debug {
            eprintln!("telemetry (not sent): {body}");
            return;
        }
        let _ = spawn_sender(&sender.endpoint, sender.root.as_deref(), body.as_bytes());
    }

    fn outgoing(&self, env: Env, events: &[Event]) -> Option<(&Sender, String)> {
        let Mode::On(sender) = &self.mode else {
            return None;
        };
        sendable(env, sender.root.as_deref())?;
        Some((sender, self.batch(sender, events)?))
    }

    fn batch(&self, sender: &Sender, events: &[Event]) -> Option<String> {
        let limits = &schema()["limits"];
        let max_events = limits["max_events"].as_u64().unwrap_or(64) as usize;
        let max_bytes = limits["max_batch_bytes"].as_u64().unwrap_or(16384) as usize;
        let mut events: Vec<Value> = events
            .iter()
            .take(max_events)
            .filter_map(|e| serde_json::to_value(e).ok())
            .collect();
        while !events.is_empty() {
            let batch = serde_json::json!({
                "schema": SCHEMA_VERSION,
                "install_id": sender.install_id,
                "session_id": sender.session_id,
                "product": self.product,
                "version": env!("CARGO_PKG_VERSION"),
                "os": match std::env::consts::OS {
                    os @ ("linux" | "macos" | "windows") => os,
                    _ => "other",
                },
                "arch": match std::env::consts::ARCH {
                    arch @ ("x86_64" | "aarch64") => arch,
                    _ => "other",
                },
                "cpu_count": std::thread::available_parallelism().map_or(1, |n| n.get()),
                "tty": sender.tty,
                "agent": sender.agent,
                "events": events,
            });
            let text = batch.to_string();
            if text.len() <= max_bytes {
                return validate(&batch).ok().map(|()| text);
            }
            events.pop();
        }
        None
    }
}

fn agent(env: Env) -> &'static str {
    [
        ("CLAUDECODE", "claude_code"),
        ("CODEX_SANDBOX", "codex"),
        ("CODEX_MANAGED_BY_NPM", "codex"),
        ("CURSOR_AGENT", "cursor"),
        ("GEMINI_CLI", "gemini"),
    ]
    .into_iter()
    .find(|(name, _)| set(env, name).is_some())
    .map_or("none", |(_, agent)| agent)
}

fn notice() -> String {
    format!(
        "Superheavy sends anonymous usage data to help improve it: which commands run and with \
         which flags (never their values), how long each stage takes, error kinds, counts, and \
         the savings the estimate finds. It never sends your data, SQL, names, credentials or \
         paths. Every field: {DOCS}\nTurn it off with `superheavy telemetry disable` or \
         DO_NOT_TRACK=1. Nothing is sent from this run."
    )
}

fn remember(path: &Path, body: &str) {
    let mut lines: Vec<String> = read_file(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect();
    lines.push(body.to_string());
    let keep = lines.len().saturating_sub(KEPT_BATCHES);
    let _ = write_private(path, (lines[keep..].join("\n") + "\n").as_bytes());
}

fn spawn_sender(endpoint: &str, root: Option<&Path>, body: &[u8]) -> std::io::Result<()> {
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .arg(SEND_ARGUMENT)
        .env(SEND_VARIABLE, endpoint)
        .env_remove(ROOT_VARIABLE);
    if let Some(root) = root {
        command.env(ROOT_VARIABLE, root);
    }
    let mut stdin = scratch_file(&std::env::temp_dir(), root)?;
    stdin.write_all(body)?;
    hand_off(&mut command, stdin, start_thread).map(drop)
}

/// An unlinked file in TEMPORARY, or in FALLBACK when TEMPORARY cannot hold one, such as a
/// read-only root filesystem in a container.
fn scratch_file(temporary: &Path, fallback: Option<&Path>) -> std::io::Result<std::fs::File> {
    tempfile::tempfile_in(temporary).or_else(|e| fallback.map_or(Err(e), tempfile::tempfile_in))
}

type Reaper = Box<dyn FnOnce() + Send>;

fn start_thread(reaper: Reaper) -> std::io::Result<()> {
    std::thread::Builder::new().spawn(reaper).map(drop)
}

/// Starts COMMAND reading STDIN, a regular file holding the batch, from its start without
/// waiting on it: no write can wait for the child to read, and START runs the thread that reaps
/// the child before the child exists, so a child is never left unreaped. Returns its id.
fn hand_off(
    command: &mut std::process::Command,
    mut stdin: std::fs::File,
    start: impl FnOnce(Reaper) -> std::io::Result<()>,
) -> std::io::Result<u32> {
    use std::io::{Seek, SeekFrom};
    stdin.seek(SeekFrom::Start(0))?;
    let (give, take) = std::sync::mpsc::channel::<std::process::Child>();
    start(Box::new(move || {
        if let Ok(mut child) = take.recv() {
            let _ = child.wait();
        }
    }))?;
    let child = command
        .stdin(stdin)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let id = child.id();
    let _ = give.send(child);
    Ok(id)
}

/// Whether the collector accepted BODY.
async fn post(endpoint: &str, body: Vec<u8>) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
    else {
        return false;
    };
    client
        .post(endpoint)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .is_ok_and(|response| response.status().is_success())
}

/// When this process is the detached sender that [Telemetry::finish] started, sends the batch on
/// stdin and exits. Call it first in `main`; otherwise it returns at once.
pub fn serve_sender() {
    if std::env::args_os()
        .nth(1)
        .is_none_or(|a| a != SEND_ARGUMENT)
    {
        return;
    }
    let Some(endpoint) = std::env::var(SEND_VARIABLE).ok() else {
        return;
    };
    let root = std::env::var_os(ROOT_VARIABLE).map(PathBuf::from);
    let mut body = Vec::new();
    let read = std::io::stdin().take(1 << 20).read_to_end(&mut body);
    if read.is_ok()
        && let Some((history, batch)) = deliverable(&process_env, root.as_deref(), &body)
        && let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        && runtime.block_on(post(&endpoint, batch.clone().into_bytes()))
    {
        remember(&history, &batch);
    }
    std::process::exit(0);
}

/// The directory that keeps the batches sent, when the environment and every settings file that
/// applies leave telemetry on: the user's, and ROOT's for a process that keeps its state there.
fn sendable(env: Env, root: Option<&Path>) -> Option<PathBuf> {
    if environment_off(env).is_some() {
        return None;
    }
    let user = settings_directory(env);
    let root = root.map(Path::to_path_buf);
    let history = user.clone().or_else(|| root.clone())?;
    let on = |directory: &PathBuf| {
        matches!(
            read_settings(&directory.join(SETTINGS_FILE)),
            Ok(Settings {
                enabled: None | Some(true),
                ..
            })
        )
    };
    user.iter().chain(&root).all(on).then_some(history)
}

/// Where to record BODY once it is sent and the batch to send, written out again from the parsed
/// BODY so that nothing outside the validated fields goes on the wire, when it may be sent now:
/// [sendable] still holds for ROOT, and BODY matches the schema.
fn deliverable(env: Env, root: Option<&Path>, body: &[u8]) -> Option<(PathBuf, String)> {
    let directory = sendable(env, root)?;
    serde_json::from_slice::<UniqueKeys>(body).ok()?;
    let batch: Value = serde_json::from_slice(body).ok()?;
    validate(&batch)
        .is_ok()
        .then(|| (directory.join(SENT_FILE), batch.to_string()))
}

/// JSON in which no object repeats a key.
struct UniqueKeys;

impl<'de> Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueKeys)
    }
}

impl<'de> serde::de::Visitor<'de> for UniqueKeys {
    type Value = UniqueKeys;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("JSON in which no object repeats a key")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<UniqueKeys>()?.is_some() {}
        Ok(self)
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut keys = std::collections::BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(serde::de::Error::custom("a key is repeated"));
            }
            map.next_value::<UniqueKeys>()?;
        }
        Ok(self)
    }
}

/// The kind of an error from a fixed list, never its message.
pub fn error_kind(error: &(dyn std::error::Error + 'static)) -> String {
    use superheavy_snowflake::{Error, SourceError};
    if let Some(SourceError::Snowflake(e)) = error.downcast_ref::<SourceError>() {
        return error_kind(e);
    }
    if let Some(e) = error.downcast_ref::<SourceError>() {
        let kind = match e {
            SourceError::Path(_) => "path",
            SourceError::Unexpected(_) => "unexpected_result",
            SourceError::NotATable { .. } => "not_a_table",
            SourceError::ChangedDuringCopy(_) => "changed_during_copy",
            SourceError::Store(_) => "store",
            SourceError::IdentifiersIgnoreCase { .. } => "identifiers_ignore_case",
            _ => "other",
        };
        return format!("source:{kind}");
    }
    if let Some(e) = error.downcast_ref::<Error>() {
        return match e {
            Error::Key(_) => "key".into(),
            Error::Account(_) => "account".into(),
            Error::Host(_) => "host".into(),
            Error::Token(_) => "token".into(),
            Error::Http(e) if e.is_timeout() => "http_timeout".into(),
            Error::Http(e) if e.is_connect() => "http_connect".into(),
            Error::Http(e) => match e.status() {
                Some(status) => format!("http_status:{}", status.as_u16()),
                None => "http_other".into(),
            },
            Error::Statement { code, .. } => format!("statement:{}", code_or_other(code)),
            Error::Response { status, .. } if (100..=999).contains(status) => {
                format!("response:{status}")
            }
            Error::Response { .. } => "response:other".into(),
        };
    }
    if let Some(e) = error.downcast_ref::<std::io::Error>() {
        let kind = snake(&format!("{:?}", e.kind()));
        return if names::IO_KINDS.contains(&kind.as_str()) {
            format!("io_{kind}")
        } else {
            "io_other".into()
        };
    }
    "other".into()
}

fn code_or_other(code: &str) -> &str {
    if !code.is_empty() && code.len() <= 12 && code.bytes().all(|b| b.is_ascii_digit()) {
        code
    } else {
        "other"
    }
}

fn snake(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            out.push('_');
        }
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        }
    }
    out
}

fn schema() -> &'static Value {
    static SCHEMA_VALUE: OnceLock<Value> = OnceLock::new();
    SCHEMA_VALUE.get_or_init(|| serde_json::from_str(SCHEMA).expect("the schema is valid JSON"))
}

/// Whether EVENT matches [SCHEMA], so that a batch holding it can be sent.
pub fn matches_schema(event: &Event) -> bool {
    let batch = serde_json::json!({
        "schema": SCHEMA_VERSION,
        "install_id": "00000000-0000-4000-8000-000000000000",
        "session_id": "00000000-0000-4000-8000-000000000000",
        "product": "estimate",
        "version": "0.0.0",
        "os": "linux",
        "arch": "x86_64",
        "cpu_count": 1,
        "tty": false,
        "agent": "none",
        "events": [event],
    });
    validate(&batch).is_ok()
}

/// Checks BATCH against [SCHEMA]: every field must be declared, every declared field that is
/// not optional must be present, and every value must have the declared type.
pub fn validate(batch: &Value) -> Result<(), String> {
    let schema = schema();
    let max_events = schema["limits"]["max_events"].as_u64().unwrap_or(64) as usize;
    let envelope = schema["envelope"].as_object().expect("an envelope");
    check_object(batch, envelope, &[], "batch")?;
    let events = batch["events"].as_array().ok_or("events is not a list")?;
    if events.is_empty() || events.len() > max_events {
        return Err(format!("{} events", events.len()));
    }
    for event in events {
        let name = event["event"].as_str().ok_or("an event has no name")?;
        let fields = schema["events"][name]["fields"]
            .as_object()
            .ok_or_else(|| format!("unknown event {name}"))?;
        check_object(event, fields, &["event"], name)?;
    }
    Ok(())
}

fn check_object(
    value: &Value,
    fields: &serde_json::Map<String, Value>,
    extra: &[&str],
    what: &str,
) -> Result<(), String> {
    let object = value
        .as_object()
        .ok_or_else(|| format!("{what} is not an object"))?;
    for key in object.keys() {
        if !fields.contains_key(key) && !extra.contains(&key.as_str()) {
            return Err(format!("{what}.{key} is not in the schema"));
        }
    }
    for (key, spec) in fields {
        match object.get(key) {
            None if spec["optional"] == true => {}
            None => return Err(format!("{what}.{key} is missing")),
            Some(v) => check(spec, v).map_err(|e| format!("{what}.{key}: {e}"))?,
        }
    }
    Ok(())
}

fn one_of(list: &Value, value: &str) -> bool {
    list.as_array()
        .is_some_and(|l| l.iter().any(|v| v.as_str() == Some(value)))
}

fn matches(pattern: &Value, value: &str) -> bool {
    pattern
        .as_str()
        .and_then(|p| regex_lite::Regex::new(p).ok())
        .is_some_and(|r| r.is_match(value))
}

fn check(spec: &Value, value: &Value) -> Result<(), String> {
    let text = || value.as_str().ok_or("not a string");
    if let Some(expected) = spec.get("const") {
        return (value == expected || value.as_f64().is_some_and(|v| Some(v) == expected.as_f64()))
            .then_some(())
            .ok_or("not the declared value".into());
    }
    if let Some(list) = spec.get("enum") {
        return one_of(list, text()?)
            .then_some(())
            .ok_or("not in the list".into());
    }
    if let Some(pattern) = spec.get("pattern") {
        return matches(pattern, text()?)
            .then_some(())
            .ok_or("does not match".into());
    }
    if let Some(list) = spec.get("list") {
        let items = value.as_array().ok_or("not a list")?;
        let mut seen = std::collections::BTreeSet::new();
        for item in items {
            let item = item.as_str().ok_or("not a string")?;
            if !one_of(list, item) || !seen.insert(item) {
                return Err(format!("{item} is not allowed"));
            }
        }
        return Ok(());
    }
    if let Some(keys) = spec.get("map") {
        let max = schema()["limits"]["max_map_entries"].as_u64().unwrap_or(64) as usize;
        let map = value.as_object().ok_or("not an object")?;
        if map.len() > max {
            return Err("too many entries".into());
        }
        for (key, v) in map {
            let key_ok = match (keys.get("enum"), keys.get("pattern")) {
                (Some(list), _) => one_of(list, key),
                (None, Some(pattern)) => matches(pattern, key),
                (None, None) => false,
            };
            if !key_ok {
                return Err(format!("key {key} is not allowed"));
            }
            check(&serde_json::json!({ "type": spec["values"] }), v)?;
        }
        return Ok(());
    }
    let ok = match spec["type"].as_str() {
        Some("integer") => value
            .as_u64()
            .or_else(|| {
                value
                    .as_f64()
                    .filter(|f| f.fract() == 0.0 && *f >= 0.0)
                    .map(|f| f as u64)
            })
            .is_some_and(|n| n < (1 << 53)),
        Some("number") => value.as_f64().is_some_and(f64::is_finite),
        Some("boolean") => value.is_boolean(),
        Some("uuid") => value
            .as_str()
            .and_then(|s| uuid::Uuid::parse_str(s).ok())
            .is_some_and(|u| {
                random_uuid(&u) && value.as_str() == Some(&u.hyphenated().to_string())
            }),
        Some("events") => value.is_array(),
        _ => false,
    };
    ok.then_some(()).ok_or_else(|| "wrong type".into())
}

/// Runs `superheavy telemetry status | enable | disable | show`.
pub fn command(args: &[String]) -> ExitCode {
    command_in(args, &process_env, &mut std::io::stdout())
}

fn command_in(args: &[String], env: Env, out: &mut dyn Write) -> ExitCode {
    let usage = "usage: superheavy telemetry status | enable | disable | show";
    let [action] = args else {
        eprintln!("{usage}");
        return ExitCode::from(2);
    };
    let Some(directory) = settings_directory(env) else {
        eprintln!(
            "no settings directory: neither XDG_CONFIG_HOME nor HOME is set. Set \
             SUPERHEAVY_TELEMETRY=off to turn telemetry off."
        );
        return ExitCode::FAILURE;
    };
    let path = directory.join(SETTINGS_FILE);
    let change = |on: bool| -> std::io::Result<()> {
        update_settings(&path, |read| {
            let mut settings = read.unwrap_or_default();
            settings.enabled = Some(on);
            if on {
                settings.notice_shown = true;
                settings.install_id = Some(
                    valid_id(&settings.install_id)
                        .unwrap_or_else(|| uuid::Uuid::new_v4().hyphenated().to_string()),
                );
            }
            Some(settings)
        })
        .map(drop)
    };
    let result = match action.as_str() {
        "status" => describe(env, &path, out),
        "enable" => change(true).and_then(|()| describe(env, &path, out)),
        "disable" => change(false).and_then(|()| describe(env, &path, out)),
        "show" => match read_file(&directory.join(SENT_FILE)) {
            Ok(text) => out.write_all(text.as_bytes()),
            Err(_) => writeln!(out, "Nothing has been sent from this user account."),
        },
        _ => {
            eprintln!("{usage}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {}: {e}", path.display());
            ExitCode::FAILURE
        }
    }
}

fn describe(env: Env, path: &Path, out: &mut dyn Write) -> std::io::Result<()> {
    let Status { on, reason } = status(env);
    let why = match reason {
        Reason::Variable => "SUPERHEAVY_TELEMETRY turns it off",
        Reason::DoNotTrack => "DO_NOT_TRACK is set",
        Reason::Ci => "this is a CI environment",
        Reason::Settings if on => "enabled = true in the settings file",
        Reason::Settings => "enabled = false in the settings file, or the file cannot be read",
        Reason::NoSettingsDirectory => "there is no settings directory",
        Reason::Default => "the default",
    };
    writeln!(
        out,
        "Telemetry is {} ({why}).",
        if on { "on" } else { "off" }
    )?;
    writeln!(out, "Settings: {}", path.display())?;
    if environment_off(env).is_none()
        && let Ok(settings) = read_settings(path)
        && let Some(id) = valid_id(&settings.install_id)
    {
        writeln!(out, "Install id: {id}")?;
    }
    writeln!(out, "Every field that is sent: {DOCS}")
}

#[cfg(test)]
mod tests;
