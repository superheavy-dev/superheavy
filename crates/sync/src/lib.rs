//! The sync daemon: it keeps the copy of the Snowflake tables Superheavy serves, picking the
//! tables in the `[sync]` scope of `superheavy.toml` whose reads save more than their copies
//! cost, within the daily cap.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};
use superheavy_core::policy::{LONGEST_POLL, PolicyState, TablePolicies};
use superheavy_core::selection::{
    CostModel, Decision, Family, Limits, Lists, Policy, STOP_RATIO, Selection, TableFacts,
    select_within,
};
use superheavy_core::{Ident, Ineligible, SourceId, TableRef};
use superheavy_frontdoor::config::Config;
use superheavy_snowflake::{
    Client, Connection, KeyPair, ListedTable, PolicyPoller, SnowflakeSource, Stage, StageKind,
    Statements, UsageLog, connected_account, list_tables, live_policies, missing_policy_privileges,
    parse_table_name, read_policies, read_usage, table_name, warehouse_credits_per_hour,
};
use superheavy_store::{DirectoryStore, S3Store};

#[cfg(test)]
mod adversarial;
mod auto;
mod changes;
mod classes;
mod describe;
mod policies;
mod run;
mod scope;
mod telemetry;

pub use run::shutdown_or_exit;
use scope::Scope;
use superheavy_telemetry::{Event, SyncHeartbeat, Telemetry};

const DEFAULT_DAYS: u32 = 7;
const SYNC_QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"sync"}"#;
const STAGE: &str = "SYNC_STAGE";
const POLL_EVERY_SECONDS: u64 = 60;
const CENSUS_EVERY_SECONDS: u64 = 600;
const STOP_WITHIN_SECONDS: u64 = 20;
const POLICY_EVERY: Duration = Duration::from_secs(300);
const LONGEST_INTERVAL_SECONDS: u64 = 24 * 60 * 60;
const POLL_TIMEOUT: Duration = Duration::from_secs(120);
const RESUME_MINIMUM_SECONDS: f64 = 60.0;
const HEARTBEAT_EVERY: Duration = Duration::from_secs(24 * 60 * 60);
const UNLOAD_BYTES_PER_MINUTE: f64 = 22e9;
const REPLAN_EVERY_SECONDS: u64 = 6 * 60 * 60;
const MIN_DELETE_DELAY: Duration = Duration::from_secs(60 * 60);
const RESTART_FIRST: Duration = Duration::from_secs(5);
const RESTART_LONGEST: Duration = Duration::from_secs(5 * 60);
const CACHE_DWELL_SECONDS: u64 = 24 * 60 * 60;
const DEFAULT_TOLERANCE_SECONDS: u64 = 300;
const TIGHTEST_TOLERANCE_SECONDS: u64 = 60;

/// The `[sync]` and `[copy]` sections of a `superheavy.toml`, checked: everything the sync
/// daemon needs before it connects to Snowflake.
#[derive(Clone)]
pub struct Settings {
    source: SourceId,
    store: String,
    root: PathBuf,
    scope: Scope,
    lists: Lists,
    credit_price_usd: f64,
    connection: Connection,
    stage_schema: String,
    policy_role: Option<String>,
    private_key: PathBuf,
    storage_integration: Option<Ident>,
    serve_as: Vec<Ident>,
    tightest_tolerance: Duration,
    every: Intervals,
    stop_within: Duration,
    selecting: Selecting,
}

impl Settings {
    /// The sync daemon's settings in CONFIG, or `None` when it has no `[sync]`. ENV reads
    /// `SNOWFLAKE_PRIVATE_KEY_PATH` when `[sync]` sets no `private_key_path`, and the
    /// `SUPERHEAVY_*_SECONDS` intervals.
    pub fn of(
        config: &Config,
        env: impl Fn(&str) -> Result<String, std::env::VarError>,
    ) -> Result<Option<Self>, String> {
        let Some(sync) = &config.sync else {
            return Ok(None);
        };
        let copy = config
            .copy
            .as_ref()
            .ok_or("[sync] needs [copy]: sync writes the copy to its store")?;
        let source = SourceId(copy.source.clone());
        let parse = |key: &str, name: &String| {
            parse_table_name(&source, name).map_err(|e| format!("[sync] {key}: {name}: {e}"))
        };
        let parts = |key: &str, names: &[String], want: usize, what: &str| {
            names
                .iter()
                .map(|name| match parse(key, name)? {
                    t if t.path.len() == want => Ok(name.clone()),
                    _ => Err(format!("[sync] {key}: {name} is not {what}")),
                })
                .collect::<Result<Vec<_>, String>>()
        };
        let mut containers = parts("databases", &sync.databases, 1, "a database name")?;
        containers.extend(parts(
            "schemas",
            &sync.schemas,
            2,
            "a schema; name it as DATABASE.SCHEMA",
        )?);
        let mut lists = Lists::default();
        for name in &sync.include {
            match parse("include", name)? {
                t if t.path.len() == 3 => lists.include.insert(t),
                _ => {
                    return Err(format!(
                        "[sync] include: {name} is not a table; name it as DATABASE.SCHEMA.TABLE"
                    ));
                }
            };
        }
        let mut excluded = Vec::new();
        for name in &sync.exclude {
            match parse("exclude", name)? {
                t if t.path.len() == 3 => {
                    lists.exclude.insert(t);
                }
                _ => excluded.push(name.clone()),
            }
        }
        if let Some(table) = lists.include.intersection(&lists.exclude).next() {
            return Err(format!(
                "[sync] {} is both included and excluded",
                table_name(table)
            ));
        }
        let scope = Scope::new(
            &source,
            &containers,
            &excluded,
            sync.protected,
            sync.max_usd_per_day,
        )?;
        if let Some(table) = lists.include.iter().find(|t| !scope.contains(t)) {
            return Err(format!(
                "[sync] include: {} is outside databases and schemas, or inside exclude",
                table_name(table)
            ));
        }
        let tolerances = copy
            .tolerance_seconds
            .into_iter()
            .chain(copy.tolerances.values().copied());
        let tightest = tolerances.fold(DEFAULT_TOLERANCE_SECONDS, u64::min);
        if tightest < TIGHTEST_TOLERANCE_SECONDS {
            return Err(format!(
                "[copy] a tolerance of {tightest}s is under the {TIGHTEST_TOLERANCE_SECONDS}s sync can keep"
            ));
        }
        let private_key = match &sync.private_key_path {
            Some(path) => path.clone(),
            None => PathBuf::from(env("SNOWFLAKE_PRIVATE_KEY_PATH").ok().ok_or(
                "[sync] needs private_key_path, or SNOWFLAKE_PRIVATE_KEY_PATH in the environment",
            )?),
        };
        Ok(Some(Self {
            source,
            store: copy.store.clone(),
            root: copy.work_dir.join("sync"),
            scope,
            lists,
            credit_price_usd: sync.credit_price,
            connection: Connection {
                account: sync.account.clone(),
                user: sync.user.clone(),
                role: sync.role.clone(),
                warehouse: sync.warehouse.clone(),
                database: sync.database.clone(),
                schema: None,
            },
            stage_schema: sync.schema.clone(),
            policy_role: sync.policy_role.clone(),
            private_key,
            storage_integration: sync.storage_integration.clone().map(Ident),
            serve_as: sync.serve_as_roles.iter().cloned().map(Ident).collect(),
            tightest_tolerance: Duration::from_secs(tightest),
            every: intervals(&env)?,
            stop_within: stop_within(&env)?,
            selecting: selecting(&env)?,
        }))
    }

    /// The copy's store: a directory, or `s3://bucket/prefix`.
    pub fn store(&self) -> &str {
        &self.store
    }

    /// The directory the daemon keeps its local copies, lock and event log in.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn stage(&self, kind: StageKind) -> Stage {
        Stage {
            database: Ident(self.connection.database.clone()),
            schema: Ident(self.stage_schema.clone()),
            name: Ident(stage_name(&kind)),
            kind,
        }
    }

    /// Reads the private key, so that a missing or unreadable key stops Superheavy at start
    /// rather than leaving sync to retry it.
    pub fn check_key(&self) -> Result<(), Box<dyn Error>> {
        KeyPair::from_pkcs8_pem_file(&self.private_key)?;
        Ok(())
    }

    fn connect(&self) -> Result<(Client, Client), Box<dyn Error>> {
        let client = |role: &str| -> Result<Client, Box<dyn Error>> {
            Ok(Client::new(
                Connection {
                    role: role.to_string(),
                    ..self.connection.clone()
                },
                KeyPair::from_pkcs8_pem_file(&self.private_key)?,
            )?
            .with_query_tag(SYNC_QUERY_TAG.to_string()))
        };
        let policy_role = self.policy_role.as_deref().unwrap_or(&self.connection.role);
        Ok((client(&self.connection.role)?, client(policy_role)?))
    }

    async fn connected(&self, client: &Client) -> Result<SourceId, Box<dyn Error>> {
        let account = connected_account(client).await?;
        if account != self.source {
            return Err(format!(
                "[copy] source is {}, but [sync] connects to account {}",
                self.source.0, account.0
            )
            .into());
        }
        Ok(account)
    }

    fn poll_every(&self, configured: Duration) -> Duration {
        configured.min(self.tightest_tolerance / 3)
    }
}

enum Store {
    S3(S3Store),
    Directory(DirectoryStore),
}

impl Store {
    async fn copied(&self, source: &SourceId) -> Result<auto::CacheState, String> {
        Ok(match self {
            Store::S3(store) => auto::CacheState::load(store, source).await?.0,
            Store::Directory(store) => auto::CacheState::load(store, source).await?.0,
        })
    }

    fn stage_kind(&self, integration: Option<&Ident>) -> StageKind {
        match (self, integration) {
            (Store::S3(store), Some(integration)) => StageKind::External {
                url: store.url(),
                integration: integration.clone(),
            },
            _ => StageKind::Internal,
        }
    }
}

async fn open_store(location: &str) -> Result<Store, Box<dyn Error>> {
    Ok(match location.strip_prefix("s3://") {
        Some(location) => {
            let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
            Store::S3(S3Store::new(bucket, prefix).await?)
        }
        None => Store::Directory(DirectoryStore::open(Path::new(location))?),
    })
}

/// Prints what the sync daemon would copy, keep and stop copying under SETTINGS, and what the
/// copied tables would cost per day, without writing to the store or changing Snowflake.
pub async fn dry_run(settings: &Settings) -> Result<String, Box<dyn Error>> {
    preview(settings, settings.connect()?).await
}

async fn preview(
    settings: &Settings,
    (client, policy_client): (Client, Client),
) -> Result<String, Box<dyn Error>> {
    let (selecting, every) = (&settings.selecting, &settings.every);
    let source = settings.connected(&client).await?;
    let state = match settings.store.starts_with("s3://") || Path::new(&settings.store).exists() {
        true => open_store(&settings.store).await?.copied(&source).await?,
        false => auto::CacheState::default(),
    };
    let copied: BTreeSet<TableRef> = state.tables(&source)?.into_keys().collect();
    let replanner = Replanner {
        client,
        policy_client,
        warehouse: settings.connection.warehouse.clone(),
        source: source.clone(),
        credit_price_usd: settings.credit_price_usd,
        lists: settings.lists.clone(),
        scope: settings.scope.clone(),
        window: selecting.window,
        poll_interval: settings.poll_every(every.poll),
        serve_as: settings.serve_as.clone(),
    };
    let proposal = replanner.propose(&copied).await?;
    Ok(format!(
        "Scope: {}\n{}Dry run: nothing was copied, removed or written.\n",
        settings.scope.describe(),
        auto::preview(&source, &state, &proposal, selecting.dwell)?
    ))
}

/// Runs the sync daemon under SETTINGS until STOP resolves, sending its heartbeats through
/// TELEMETRY. When the daemon fails, for example on a Snowflake login error or a change to
/// `state/copied.json` it did not make, it is written to standard error and the daemon starts
/// again from the store's state, 5 s later at first and up to 5 minutes later after repeated
/// failures. On a stop it sends no new statement, cancels the statements Snowflake is still
/// running and returns within `SUPERHEAVY_STOP_WITHIN_SECONDS` (20 s by default).
pub async fn run(settings: &Settings, telemetry: &Telemetry, stop: impl Future<Output = ()>) {
    restarting(settings, || settings.connect(), telemetry, stop).await;
}

async fn restarting(
    settings: &Settings,
    connect: impl Fn() -> Result<(Client, Client), Box<dyn Error>>,
    telemetry: &Telemetry,
    stop: impl Future<Output = ()>,
) {
    let (stopping, stopped) = tokio::sync::watch::channel(false);
    let stop = async {
        stop.await;
        stopping.send_replace(true);
    };
    let attempts = async {
        let mut wait = RESTART_FIRST;
        loop {
            let started = tokio::time::Instant::now();
            let mut until = stopped.clone();
            let ran = daemon(
                settings,
                &connect,
                async move {
                    let _ = until.wait_for(|stopped| *stopped).await;
                },
                |beat| telemetry.send(&[Event::SyncHeartbeat(beat)]),
            )
            .await;
            let Err(e) = ran else { return };
            if *stopped.borrow() {
                eprintln!("error: sync: {e}");
                return;
            }
            if started.elapsed() >= RESTART_LONGEST {
                wait = RESTART_FIRST;
            }
            eprintln!(
                "error: sync: {e}; starting sync again in {} s",
                wait.as_secs()
            );
            let mut until = stopped.clone();
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                _ = until.wait_for(|stopped| *stopped) => return,
            }
            wait = (wait * 2).min(RESTART_LONGEST);
        }
    };
    tokio::join!(stop, attempts);
}

async fn daemon(
    settings: &Settings,
    connect: impl FnOnce() -> Result<(Client, Client), Box<dyn Error>>,
    stop: impl Future<Output = ()>,
    heartbeat: impl Fn(SyncHeartbeat),
) -> Result<(), Box<dyn Error>> {
    let (every, selecting) = (&settings.every, &settings.selecting);
    let timing = run::Timing {
        poll_every: settings.poll_every(every.poll),
        poll_timeout: POLL_TIMEOUT,
    };
    let (client, policy_client) = connect()?;
    let statements = Statements::default();
    let (client, policy_client) = (
        client.tracked_by(&statements),
        policy_client.tracked_by(&statements),
    );
    let mut stop = std::pin::pin!(stop);
    let (account, store, copied, stage) = {
        let started = async {
            let account = settings.connected(&client).await?;
            let store = open_store(&settings.store).await?;
            let copied = store.copied(&account).await?;
            let stage = settings.stage(store.stage_kind(settings.storage_integration.as_ref()));
            client.query(&stage.create_statement(), &[]).await?;
            Ok::<_, Box<dyn Error>>((account, store, copied, stage))
        };
        let mut started = std::pin::pin!(started);
        tokio::select! {
            started = &mut started => started?,
            () = &mut stop => {
                statements.stop();
                statements.cancel(run::stop_deadline(settings.stop_within)).await;
                return Ok(());
            }
        }
    };
    let replanner = Replanner {
        client: client.clone(),
        policy_client: policy_client.clone(),
        warehouse: settings.connection.warehouse.clone(),
        source: account.clone(),
        credit_price_usd: settings.credit_price_usd,
        lists: settings.lists.clone(),
        scope: settings.scope.clone(),
        window: selecting.window,
        poll_interval: timing.poll_every,
        serve_as: settings.serve_as.clone(),
    };
    let selector = run::Selector {
        every: selecting.every,
        dwell: selecting.dwell,
        delete_delay: selecting.every.max(MIN_DELETE_DELAY),
        replan: async move |copied| replanner.propose(&copied).await.map_err(|e| e.to_string()),
    };
    let poller = PolicyPoller::new(policy_client.clone(), account.clone(), every.policy);
    let census_client = settings.policy_role.as_ref().map(|_| policy_client);
    let serving = classes::Serving {
        policies: Some(poller),
        serve_as: settings.serve_as.clone(),
        warehouse: Some(classes::Warehouse::new(
            client.clone(),
            settings.connection.warehouse.clone(),
        )),
    };
    let stop = run::Stop {
        signal: stop,
        statements,
        within: settings.stop_within,
    };
    let tables = copied.tables.len() as u64;
    let root = settings.root.as_path();
    let census_every = every.census;
    let source_id = account.clone();
    let copying = async move {
        match store {
            Store::S3(store) => {
                let source = |store| {
                    daemon_source(store, client, census_client, account, stage, census_every)
                };
                run::run_selecting(
                    root,
                    source_id,
                    BTreeMap::new(),
                    store,
                    source,
                    serving,
                    timing,
                    stop,
                    Some(selector),
                )
                .await
            }
            Store::Directory(store) => {
                let source = |store| {
                    daemon_source(store, client, census_client, account, stage, census_every)
                };
                run::run_selecting(
                    root,
                    source_id,
                    BTreeMap::new(),
                    store,
                    source,
                    serving,
                    timing,
                    stop,
                    Some(selector),
                )
                .await
            }
        }
    };
    telemetry::with_heartbeats(tables, HEARTBEAT_EVERY, heartbeat, Box::pin(copying)).await
}

fn policy_blind_spot(
    privileges: Result<Vec<String>, superheavy_snowflake::Error>,
) -> Option<String> {
    match privileges {
        Ok(missing) if missing.is_empty() => None,
        Ok(missing) => Some(format!(
            "the role lacks {} on the account, so Snowflake would hide policies from it",
            missing.join(", ")
        )),
        Err(e) => Some(format!(
            "the role's account privileges could not be read: {e}"
        )),
    }
}

struct PolicyCheck {
    client: Client,
    poller: PolicyPoller,
    account: SourceId,
    blind_spot: Option<String>,
    privileges_unread: bool,
    serve_as: Vec<Ident>,
    unread: std::sync::Mutex<BTreeSet<TableRef>>,
}

impl PolicyCheck {
    async fn new(client: Client, account: SourceId, serve_as: Vec<Ident>) -> Self {
        let privileges = missing_policy_privileges(&client).await;
        Self {
            poller: PolicyPoller::new(client.clone(), account.clone(), POLICY_EVERY),
            privileges_unread: privileges.is_err(),
            blind_spot: policy_blind_spot(privileges),
            serve_as,
            client,
            account,
            unread: Default::default(),
        }
    }

    fn unread(&self, table: &TableRef) {
        self.unread
            .lock()
            .expect("lock poisoned")
            .insert(table.clone());
    }

    async fn now(&self, table: &TableRef, created_on: Option<&str>) -> Policy {
        let read = match self.blind_spot {
            Some(_) => Ok(Vec::new()),
            None => live_policies(&self.client, &self.account, table).await,
        };
        if self.privileges_unread || read.is_err() {
            self.unread(table);
        }
        let policy = policy_seen(self.blind_spot.as_deref(), read);
        let Policy::Protected(names) = policy else {
            return policy;
        };
        let read = self.poller.cycle(std::slice::from_ref(table)).await;
        if read.is_err() {
            self.unread(table);
        }
        enforced(
            names,
            read.ok().and_then(|cycle| cycle.states.into_iter().next()),
            table,
            created_on,
            &self.serve_as,
        )
    }
}

fn enforced(
    names: Vec<String>,
    read: Option<PolicyState>,
    table: &TableRef,
    created_on: Option<&str>,
    serve_as: &[Ident],
) -> Policy {
    let created_on = created_on.and_then(created_on_nanos);
    match read.map(|state| (state.table == *table, state.policies)) {
        Some((true, TablePolicies::Read(read)))
            if created_on == Some(read.created_on) && read.mirrorable(table, serve_as).is_ok() =>
        {
            Policy::Enforced(names)
        }
        _ => Policy::Protected(names),
    }
}

fn created_on_nanos(listed: &str) -> Option<i64> {
    // Snowflake: TZH:TZM renders a UTC offset as "Z", not "+00:00".
    let utc = listed
        .strip_suffix('Z')
        .or_else(|| listed.strip_suffix("+00:00"))?;
    let at = humantime::parse_rfc3339(&format!("{utc}Z")).ok()?;
    i64::try_from(at.duration_since(std::time::UNIX_EPOCH).ok()?.as_nanos()).ok()
}

fn policy_seen(
    blind_spot: Option<&str>,
    read: Result<Vec<String>, superheavy_snowflake::Error>,
) -> Policy {
    match (read, blind_spot) {
        (Ok(policies), _) if !policies.is_empty() => Policy::Protected(policies),
        (Ok(_), Some(why)) => Policy::Unreadable(why.to_string()),
        (Ok(_), None) => Policy::None,
        (Err(e), _) => Policy::Unreadable(e.to_string()),
    }
}

struct Reading {
    usage: UsageLog,
    listed: BTreeMap<TableRef, ListedTable>,
    unread: BTreeSet<TableRef>,
    facts: Vec<TableFacts>,
    model: CostModel,
    outside: BTreeSet<TableRef>,
    window_days: f64,
}

#[allow(
    clippy::too_many_arguments,
    reason = "each argument is one input of the planning read that plan and run share"
)]
async fn read_planning(
    client: &Client,
    warehouse: &str,
    source: &SourceId,
    credit_price_usd: f64,
    seconds: u64,
    lists: &Lists,
    scope: Option<&Scope>,
    copied: &BTreeSet<TableRef>,
    poll_interval: Duration,
) -> Result<Reading, Box<dyn Error>> {
    let usage = read_usage(client, source, seconds).await?;
    let read: BTreeSet<TableRef> = usage
        .families
        .iter()
        .flat_map(|f| f.tables.iter().cloned())
        .chain(lists.include.iter().cloned())
        .chain(copied.iter().cloned())
        .collect();
    let in_scope = |table: &TableRef| scope.is_none_or(|s| s.contains(table));
    let outside = read.iter().filter(|t| !in_scope(t)).cloned().collect();
    let wanted: BTreeSet<TableRef> = read
        .into_iter()
        .filter(|t| !usage.other_objects.contains_key(t) && (in_scope(t) || copied.contains(t)))
        .collect();
    let listing = list_tables(client, &wanted).await?;
    let (listed, mut unread) = (listing.tables, listing.unread);
    let policies = read_policies(client).await;
    if policies.is_err() {
        unread.extend(listed.keys().cloned());
    }
    let credits_per_hour = warehouse_credits_per_hour(client, warehouse).await?;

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
        poll_interval_seconds: poll_interval.as_secs_f64(),
    };
    Ok(Reading {
        usage,
        listed,
        unread,
        facts,
        model,
        outside,
        window_days: seconds as f64 / 86_400.0,
    })
}

async fn select_reading(
    reading: &Reading,
    lists: &Lists,
    scope: Option<&Scope>,
    check: &PolicyCheck,
    stop_ratio: f64,
    budgeted: bool,
) -> Selection {
    let limits = Limits {
        stop_ratio,
        sync_credits_per_day: scope
            .filter(|_| budgeted)
            .map(|s| s.max_usd_per_day / reading.model.credit_price_usd),
        outside: reading.outside.clone(),
    };
    let protected_allowed = scope.is_none_or(|s| s.protected);
    select_checked(
        &reading.usage.families,
        reading.facts.clone(),
        lists,
        &reading.model,
        reading.window_days,
        &limits,
        async |table| match check
            .now(
                table,
                reading.listed.get(table).map(|l| l.created_on.as_str()),
            )
            .await
        {
            Policy::Enforced(names) if !protected_allowed => Policy::Protected(names),
            policy => policy,
        },
    )
    .await
}

async fn select_checked(
    families: &[Family],
    mut facts: Vec<TableFacts>,
    lists: &Lists,
    model: &CostModel,
    days: f64,
    limits: &Limits,
    mut live: impl AsyncFnMut(&TableRef) -> Policy,
) -> Selection {
    let mut checked = BTreeSet::new();
    for fact in &mut facts {
        if matches!(fact.policy, Policy::Protected(_)) {
            if let policy @ Policy::Enforced(_) = live(&fact.table).await {
                fact.policy = policy;
            }
            checked.insert(fact.table.clone());
        }
    }
    loop {
        let selection = select_within(families, &facts, lists, model, days, limits);
        let unchecked: Vec<&TableRef> = selection
            .tables
            .iter()
            .filter(|(table, choice)| {
                matches!(choice.decision, Decision::Selected(_)) && !checked.contains(*table)
            })
            .map(|(table, _)| table)
            .collect();
        if unchecked.is_empty() {
            return selection;
        }
        for table in unchecked {
            let policy = live(table).await;
            if policy != Policy::None {
                for fact in facts.iter_mut().filter(|f| &f.table == table) {
                    fact.policy = policy.clone();
                }
            }
            checked.insert(table.clone());
        }
    }
}

struct Replanner {
    client: Client,
    policy_client: Client,
    warehouse: String,
    source: SourceId,
    credit_price_usd: f64,
    lists: Lists,
    scope: Scope,
    window: Duration,
    poll_interval: Duration,
    serve_as: Vec<Ident>,
}

impl Replanner {
    async fn propose(&self, copied: &BTreeSet<TableRef>) -> Result<auto::Proposal, Box<dyn Error>> {
        let reading = read_planning(
            &self.client,
            &self.warehouse,
            &self.source,
            self.credit_price_usd,
            self.window.as_secs(),
            &self.lists,
            Some(&self.scope),
            copied,
            self.poll_interval,
        )
        .await?;
        let check = PolicyCheck::new(
            self.policy_client.clone(),
            self.source.clone(),
            self.serve_as.clone(),
        )
        .await;
        let scope = Some(&self.scope);
        let add = select_reading(&reading, &self.lists, scope, &check, STOP_RATIO, true).await;
        let keep = select_reading(
            &reading,
            &self.lists,
            scope,
            &check,
            auto::KEEP_RATIO,
            false,
        )
        .await;
        let bytes = reading
            .listed
            .iter()
            .map(|(table, listed)| (table.clone(), listed.bytes))
            .collect();
        let unread: BTreeSet<TableRef> = reading
            .unread
            .iter()
            .cloned()
            .chain(check.unread.into_inner().expect("lock poisoned"))
            .collect();
        Ok(auto::Proposal::from_selections(
            (
                reading.usage.window.from.clone(),
                reading.usage.window.to.clone(),
            ),
            self.credit_price_usd,
            self.scope.max_usd_per_day,
            &add,
            &keep,
            &self.lists.include,
            copied,
            &unread,
            &bytes,
            describe::describe_block,
        ))
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Selecting {
    every: Duration,
    dwell: Duration,
    window: Duration,
}

fn selecting(
    var: &impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Selecting, String> {
    let within = |name: &str, default: u64, range: std::ops::RangeInclusive<u64>| {
        whole_seconds(var, name, default, range)
    };
    Ok(Selecting {
        every: within(
            "SUPERHEAVY_REPLAN_EVERY_SECONDS",
            REPLAN_EVERY_SECONDS,
            60..=7 * LONGEST_INTERVAL_SECONDS,
        )?,
        dwell: within(
            "SUPERHEAVY_CACHE_DWELL_SECONDS",
            CACHE_DWELL_SECONDS,
            0..=30 * LONGEST_INTERVAL_SECONDS,
        )?,
        window: within(
            "SUPERHEAVY_REPLAN_WINDOW_SECONDS",
            u64::from(DEFAULT_DAYS) * LONGEST_INTERVAL_SECONDS,
            3_600..=30 * LONGEST_INTERVAL_SECONDS,
        )?,
    })
}

fn stage_name(kind: &StageKind) -> String {
    match kind {
        StageKind::Internal => STAGE.into(),
        // Snowflake: CREATE STAGE IF NOT EXISTS keeps an existing stage's URL and integration, so
        // each pair gets a stage of its own.
        StageKind::External { url, integration } => format!(
            "{STAGE}_{}",
            Sha256::digest(format!("{url}\n{}", integration.0))
                .iter()
                .take(6)
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        ),
    }
}

fn daemon_source<S>(
    store: S,
    client: Client,
    census_client: Option<Client>,
    account: SourceId,
    stage: Stage,
    census_every: Duration,
) -> SnowflakeSource<S> {
    let source = SnowflakeSource::new(client, account, store, stage)
        .with_policy_states()
        .check_siblings_every(census_every, Duration::MAX)
        .expect("intervals are above zero and at most a day");
    match census_client {
        Some(census_client) => source.with_census_client(census_client),
        None => source,
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Intervals {
    poll: Duration,
    census: Duration,
    policy: Duration,
}

fn whole_seconds(
    var: &impl Fn(&str) -> Result<String, std::env::VarError>,
    name: &str,
    default: u64,
    range: std::ops::RangeInclusive<u64>,
) -> Result<Duration, String> {
    let refused = |value: &dyn std::fmt::Debug| {
        format!(
            "{name} must be a whole number of seconds from {} to {}, not {value:?}",
            range.start(),
            range.end()
        )
    };
    let value = match var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(Duration::from_secs(default)),
        Err(std::env::VarError::NotUnicode(value)) => return Err(refused(&value)),
    };
    match value.parse::<u64>() {
        Ok(seconds) if range.contains(&seconds) => Ok(Duration::from_secs(seconds)),
        _ => Err(refused(&value)),
    }
}

fn stop_within(
    var: &impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Duration, String> {
    whole_seconds(
        var,
        "SUPERHEAVY_STOP_WITHIN_SECONDS",
        STOP_WITHIN_SECONDS,
        2..=600,
    )
}

fn intervals(
    var: &impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Intervals, String> {
    let within = |name: &str, default: u64, range: std::ops::RangeInclusive<u64>| {
        whole_seconds(var, name, default, range)
    };
    let seconds = |name: &str, default: u64| within(name, default, 1..=LONGEST_INTERVAL_SECONDS);
    Ok(Intervals {
        poll: seconds("SUPERHEAVY_POLL_EVERY_SECONDS", POLL_EVERY_SECONDS)?,
        census: seconds("SUPERHEAVY_CENSUS_EVERY_SECONDS", CENSUS_EVERY_SECONDS)?,
        policy: within(
            "SUPERHEAVY_POLICY_EVERY_SECONDS",
            POLICY_EVERY.as_secs(),
            RESUME_MINIMUM_SECONDS as u64..=LONGEST_POLL.as_secs(),
        )?,
    })
}

/// Runs WORK to completion on a new multi-threaded Tokio runtime, then shuts the runtime down
/// without waiting for blocking work WORK left behind, such as the local copy a stopped daemon
/// was building, so that a stop ends the process within its deadline.
pub fn block_on<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts");
    let output = runtime.block_on(work);
    runtime.shutdown_timeout(run::EXIT_MARGIN / 2);
    output
}

#[cfg(test)]
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
}

#[cfg(test)]
pub(crate) fn test_settings(text: &str) -> Result<Settings, String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let path = dir.path().join("superheavy.toml");
    std::fs::write(&path, text).map_err(|e| e.to_string())?;
    let config = Config::load(&path).map_err(|e| e.to_string())?;
    Settings::of(&config, |_| Err(std::env::VarError::NotPresent))
        .map(|s| s.expect("[sync] is set"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use superheavy_core::policy::{Classification, ReadPolicies, RowAccess};
    use superheavy_core::selection::{Block, Selected};

    fn t(name: &str) -> TableRef {
        parse_table_name(&SourceId("acct".into()), name).unwrap()
    }

    fn protected_a(table: &TableRef) -> Policy {
        if *table == t("DB.S.A") {
            Policy::Protected(vec!["masking policy DB.S.MP".into()])
        } else {
            Policy::None
        }
    }

    #[test]
    fn a_policy_the_logs_do_not_show_yet_blocks_selected_and_included_tables() {
        let families = [Family {
            id: "reads_a_and_b".into(),
            tables: [t("DB.S.A"), t("DB.S.B")].into(),
            queries: 10,
            credits: 50.0,
            predicates: Vec::new(),
            unsupported: Vec::new(),
        }];
        let facts: Vec<TableFacts> = ["DB.S.A", "DB.S.B", "DB.S.C"]
            .map(|name| TableFacts {
                table: t(name),
                bytes: 1_000,
                writes: 1,
                policy: Policy::None,
                ineligible: Vec::new(),
            })
            .to_vec();
        let lists = Lists {
            include: [t("DB.S.A"), t("DB.S.C")].into(),
            exclude: Default::default(),
        };
        let model = CostModel {
            credit_price_usd: 4.0,
            credits_per_hour: 1.0,
            unload_bytes_per_second: UNLOAD_BYTES_PER_MINUTE / 60.0,
            resume_minimum_seconds: RESUME_MINIMUM_SECONDS,
            poll_interval_seconds: 60.0,
        };
        let mut asked = Vec::new();
        let selection = runtime().block_on(select_checked(
            &families,
            facts,
            &lists,
            &model,
            1.0,
            &Limits::default(),
            async |table: &TableRef| {
                asked.push(table.clone());
                protected_a(table)
            },
        ));
        let decision = |name: &str| selection.tables[&t(name)].decision.clone();
        assert!(matches!(decision("DB.S.A"), Decision::Blocked(_)));
        assert!(matches!(decision("DB.S.C"), Decision::Selected(_)));
        assert!(!matches!(decision("DB.S.B"), Decision::Selected(_)));
        asked.sort();
        asked.dedup();
        assert_eq!(asked, [t("DB.S.A"), t("DB.S.B"), t("DB.S.C")]);
    }

    async fn fake_clients() -> (Client, Client, superheavy_snowflake::fake::Requests) {
        use superheavy_snowflake::Rows;

        let (client, sent) = superheavy_snowflake::fake::fake_account(|sql| {
            let rows: Vec<Vec<&str>> = if sql.starts_with("select current_organization_name()") {
                vec![vec!["acct"]]
            } else if sql.starts_with("select to_varchar(dateadd(second,") {
                vec![vec!["2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z"]]
            } else if sql.starts_with("show warehouses like") {
                vec![vec!["X-Small"]]
            } else {
                vec![]
            };
            Ok(Rows {
                columns: (0..rows.first().map_or(0, Vec::len))
                    .map(|i| i.to_string())
                    .collect(),
                rows: rows
                    .into_iter()
                    .map(|r| r.into_iter().map(|v| Some(v.to_string())).collect())
                    .collect(),
            })
        })
        .await;
        let (policy_client, _) = superheavy_snowflake::fake::fake_account(|sql| {
            Ok(
                if sql == "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())" {
                    Rows {
                        columns: vec!["NOW".into()],
                        rows: vec![vec![Some("1000".into())]],
                    }
                } else {
                    Rows {
                        columns: [
                            "created_on",
                            "name",
                            "database_name",
                            "schema_name",
                            "dropped_on",
                        ]
                        .map(String::from)
                        .to_vec(),
                        rows: vec![],
                    }
                },
            )
        })
        .await;
        (client, policy_client, sent)
    }

    #[test]
    fn unset_intervals_poll_every_minute_list_siblings_every_ten_and_read_policies_every_five() {
        assert_eq!(
            intervals(&|_: &str| Err(std::env::VarError::NotPresent)),
            Ok(Intervals {
                poll: Duration::from_secs(60),
                census: Duration::from_secs(600),
                policy: Duration::from_secs(300),
            })
        );
    }

    #[test]
    fn intervals_are_read_in_whole_seconds_from_the_environment() {
        let set = |poll: &'static str, census: &'static str, policy: &'static str| {
            intervals(&move |name: &str| match name {
                "SUPERHEAVY_POLL_EVERY_SECONDS" => Ok(poll.into()),
                "SUPERHEAVY_CENSUS_EVERY_SECONDS" => Ok(census.into()),
                "SUPERHEAVY_POLICY_EVERY_SECONDS" => Ok(policy.into()),
                _ => Err(std::env::VarError::NotPresent),
            })
        };
        assert_eq!(
            set("300", "3600", "900"),
            Ok(Intervals {
                poll: Duration::from_secs(300),
                census: Duration::from_secs(3600),
                policy: Duration::from_secs(900),
            })
        );
        assert_eq!(
            set("1", "86400", "60"),
            Ok(Intervals {
                poll: Duration::from_secs(1),
                census: Duration::from_secs(86400),
                policy: Duration::from_secs(60),
            })
        );
        assert_eq!(
            set("120", "30", "3600"),
            Ok(Intervals {
                poll: Duration::from_secs(120),
                census: Duration::from_secs(30),
                policy: Duration::from_secs(3600),
            })
        );
    }

    #[test]
    fn a_policy_interval_under_a_minute_or_over_an_hour_is_refused() {
        for value in ["1", "59", "3601", "86400"] {
            let error = intervals(&|asked: &str| {
                (asked == "SUPERHEAVY_POLICY_EVERY_SECONDS")
                    .then(|| value.to_string())
                    .ok_or(std::env::VarError::NotPresent)
            })
            .unwrap_err();
            assert_eq!(
                error,
                format!(
                    "SUPERHEAVY_POLICY_EVERY_SECONDS must be a whole number of seconds from 60 to \
                     3600, not {value:?}"
                )
            );
        }
    }

    #[test]
    fn an_interval_that_is_not_whole_seconds_from_one_to_a_day_is_refused_by_name() {
        for name in [
            "SUPERHEAVY_POLL_EVERY_SECONDS",
            "SUPERHEAVY_CENSUS_EVERY_SECONDS",
            "SUPERHEAVY_POLICY_EVERY_SECONDS",
        ] {
            for value in [
                "0",
                "-5",
                "1.5",
                "60s",
                "",
                " 60",
                "1e3",
                "86401",
                "18446744073709551616",
            ] {
                let error = intervals(&|asked: &str| {
                    (asked == name)
                        .then(|| value.to_string())
                        .ok_or(std::env::VarError::NotPresent)
                })
                .unwrap_err();
                assert!(
                    error.starts_with(name) && error.contains(&format!("{value:?}")),
                    "{name}={value:?}: {error}"
                );
            }
        }
    }

    #[test]
    fn policies_are_read_in_the_policy_role_when_one_is_set() {
        let roles = |policy_role: &str| {
            let settings = test_settings(&sync_config("", policy_role)).unwrap();
            let policy = settings.policy_role.clone();
            (settings.connection.role, policy)
        };
        assert_eq!(
            roles("policy_role = \"POLICY_READER\"\n"),
            ("SYNC_ROLE".to_string(), Some("POLICY_READER".to_string()))
        );
        assert_eq!(roles(""), ("SYNC_ROLE".to_string(), None));
    }

    #[test]
    fn an_empty_policy_read_proves_nothing_to_a_role_that_cannot_see_every_policy() {
        let blind = "the role lacks APPLY JOIN POLICY on the account";
        assert_eq!(
            policy_seen(Some(blind), Ok(Vec::new())),
            Policy::Unreadable(blind.into())
        );
        assert_eq!(policy_seen(None, Ok(Vec::new())), Policy::None);
        assert_eq!(
            policy_seen(Some(blind), Ok(vec!["masking policy DB.S.MP".into()])),
            Policy::Protected(vec!["masking policy DB.S.MP".into()])
        );
    }

    fn read_as(table: &TableRef, policies: TablePolicies) -> PolicyState {
        PolicyState {
            table: table.clone(),
            read_from: superheavy_core::SourceInstant(0),
            read_until: superheavy_core::SourceInstant(1),
            max_age_seconds: 150,
            policies,
        }
    }

    fn masked(row_access: Option<Classification>) -> TablePolicies {
        TablePolicies::Read(Box::new(ReadPolicies {
            created_on: CREATED_ON_NANOS,
            columns: vec![
                (Ident("ID".into()), "NUMBER(38,0)".into()),
                (Ident("SSN".into()), "VARCHAR(11)".into()),
            ],
            excluded: [Ident("SSN".into())].into(),
            live: Default::default(),
            row_access: row_access.map(|classification| RowAccess {
                policy: t("DB.GOV.BY_REGION"),
                body_hash: "00".into(),
                classification,
            }),
        }))
    }

    fn role_only() -> Classification {
        Classification::RoleOnly {
            roles: ["ANALYST".to_string()].into(),
            database_roles: Default::default(),
            tests_current_role: true,
            mapping_tables: Vec::new(),
        }
    }

    const CREATED_ON: &str = "2026-12-01T00:00:00.000000000+00:00";
    const CREATED_ON_NANOS: i64 = 1_796_083_200_000_000_000;

    const OPTION_A: [&str; 4] = [
        "DB.S.MASKED",
        "DB.S.FILTERED",
        "DB.S.UNCLASSIFIED",
        "DB.S.UNKNOWN",
    ];

    fn read_now(table: &TableRef) -> PolicyState {
        let policies = match table_name(table).as_str() {
            "DB.S.MASKED" => masked(None),
            "DB.S.FILTERED" => masked(Some(role_only())),
            "DB.S.UNCLASSIFIED" => masked(Some(Classification::Unclassifiable {
                reason: "it calls CURRENT_USER()".into(),
            })),
            _ => TablePolicies::Unknown {
                reason: "the policy role lacks APPLY JOIN POLICY".into(),
            },
        };
        read_as(table, policies)
    }

    fn policy_names(table: &TableRef) -> Vec<String> {
        match table_name(table).as_str() {
            "DB.S.MASKED" | "DB.S.UNKNOWN" => vec!["masking policy DB.GOV.MASK_SSN".into()],
            _ => vec![
                "masking policy DB.GOV.MASK_SSN".into(),
                "row access policy DB.GOV.BY_REGION".into(),
            ],
        }
    }

    fn option_a_selection(serve_as: &[Ident]) -> Selection {
        let facts: Vec<TableFacts> = OPTION_A
            .map(|name| TableFacts {
                table: t(name),
                bytes: 1_000,
                writes: 1,
                policy: Policy::Protected(policy_names(&t(name))),
                ineligible: Vec::new(),
            })
            .to_vec();
        let lists = Lists {
            include: OPTION_A.map(t).into(),
            exclude: Default::default(),
        };
        let model = CostModel {
            credit_price_usd: 4.0,
            credits_per_hour: 1.0,
            unload_bytes_per_second: UNLOAD_BYTES_PER_MINUTE / 60.0,
            resume_minimum_seconds: RESUME_MINIMUM_SECONDS,
            poll_interval_seconds: 60.0,
        };
        runtime().block_on(select_checked(
            &[],
            facts,
            &lists,
            &model,
            1.0,
            &Limits::default(),
            async |table: &TableRef| {
                enforced(
                    policy_names(table),
                    Some(read_now(table)),
                    table,
                    Some(CREATED_ON),
                    serve_as,
                )
            },
        ))
    }

    #[test]
    fn tables_the_copy_keeps_under_their_policies_are_selected() {
        let serve_as = [Ident("BI_READER".into())];
        let selection = option_a_selection(&serve_as);
        let decision = |name: &str| selection.tables[&t(name)].decision.clone();
        for name in ["DB.S.MASKED", "DB.S.FILTERED"] {
            assert_eq!(
                decision(name),
                Decision::Selected(Selected::Included),
                "{name}"
            );
        }
        for name in ["DB.S.UNCLASSIFIED", "DB.S.UNKNOWN"] {
            assert_eq!(
                decision(name),
                Decision::Blocked(vec![Block::Policy(Policy::Protected(policy_names(&t(
                    name
                ))))]),
                "{name}"
            );
        }
    }

    #[test]
    fn row_access_without_serve_as_roles_or_unknown_policies_stay_blocked() {
        let selection = option_a_selection(&[]);
        let decision = |name: &str| selection.tables[&t(name)].decision.clone();
        assert_eq!(
            decision("DB.S.MASKED"),
            Decision::Selected(Selected::Included)
        );
        for name in ["DB.S.FILTERED", "DB.S.UNCLASSIFIED", "DB.S.UNKNOWN"] {
            assert!(matches!(decision(name), Decision::Blocked(_)), "{name}");
        }
    }

    #[test]
    fn only_a_read_of_the_same_table_and_incarnation_that_shows_its_policies_enforced_clears_it() {
        let serve_as = [Ident("BI_READER".into())];
        let names = vec!["masking policy DB.GOV.MASK_SSN".to_string()];
        let masked_table = t("DB.S.MASKED");
        let check = |read: Option<PolicyState>, created_on: Option<&str>| {
            enforced(names.clone(), read, &masked_table, created_on, &serve_as)
        };
        assert_eq!(
            check(Some(read_now(&masked_table)), Some(CREATED_ON)),
            Policy::Enforced(names.clone())
        );
        let mut dropped_column = masked(None);
        if let TablePolicies::Read(read) = &mut dropped_column {
            read.columns.retain(|(name, _)| name.0 != "SSN");
        }
        for (read, created_on) in [
            (None, Some(CREATED_ON)),
            (Some(read_now(&t("DB.S.OTHER"))), Some(CREATED_ON)),
            (
                Some(read_as(&t("DB.S.OTHER"), masked(None))),
                Some(CREATED_ON),
            ),
            (Some(read_now(&masked_table)), None),
            (
                Some(read_now(&masked_table)),
                Some("2026-12-01T00:00:00.000000001+00:00"),
            ),
            (
                Some(read_now(&masked_table)),
                Some("2026-11-30T16:00:00.000000000-08:00"),
            ),
            (Some(read_now(&masked_table)), Some("c0")),
            (
                Some(read_as(&masked_table, dropped_column)),
                Some(CREATED_ON),
            ),
        ] {
            assert_eq!(
                check(read, created_on),
                Policy::Protected(names.clone()),
                "{created_on:?}"
            );
        }
    }

    #[test]
    fn selection_re_plans_every_six_hours_over_seven_days_and_keeps_a_table_a_day_unless_set() {
        assert_eq!(
            selecting(&|_| Err(std::env::VarError::NotPresent)).unwrap(),
            Selecting {
                every: Duration::from_secs(6 * 3_600),
                dwell: Duration::from_secs(24 * 3_600),
                window: Duration::from_secs(7 * 86_400),
            }
        );
        let set = |name: &str| {
            match name {
                "SUPERHEAVY_REPLAN_EVERY_SECONDS" => Some("600"),
                "SUPERHEAVY_CACHE_DWELL_SECONDS" => Some("0"),
                "SUPERHEAVY_REPLAN_WINDOW_SECONDS" => Some("7200"),
                _ => None,
            }
            .map(String::from)
            .ok_or(std::env::VarError::NotPresent)
        };
        assert_eq!(
            selecting(&set).unwrap(),
            Selecting {
                every: Duration::from_secs(600),
                dwell: Duration::ZERO,
                window: Duration::from_secs(7_200),
            }
        );
        for (name, value) in [
            ("SUPERHEAVY_REPLAN_EVERY_SECONDS", "59"),
            ("SUPERHEAVY_REPLAN_WINDOW_SECONDS", "3599"),
            ("SUPERHEAVY_CACHE_DWELL_SECONDS", "1.5"),
        ] {
            let refused = selecting(&|n| {
                (n == name)
                    .then(|| value.to_string())
                    .ok_or(std::env::VarError::NotPresent)
            });
            assert!(refused.unwrap_err().contains(name));
        }
    }

    fn upper(name: &str) -> TableRef {
        parse_table_name(&SourceId("ACCT".into()), name).unwrap()
    }

    fn sync_config(copy: &str, sync: &str) -> String {
        format!(
            "[copy]\nsource = \"ACCT\"\nstore = \"store\"\nwork_dir = \"/var/lib/superheavy/worker\"\n{copy}\
             [sync]\ndatabases = [\"DB\"]\nmax_usd_per_day = 5.0\ncredit_price = 3.0\n\
             account = \"myorg-acct\"\nuser = \"SYNC\"\nrole = \"SYNC_ROLE\"\nwarehouse = \"WH\"\n\
             database = \"SUPERHEAVY\"\nschema = \"SYNC\"\nprivate_key_path = \"keys/rsa_key.p8\"\n{sync}"
        )
    }

    #[test]
    fn a_sync_section_becomes_a_scope_pins_and_a_connection() {
        let settings = test_settings(&sync_config(
            "tolerance_seconds = 600\n[copy.tolerances]\n\"DB.S.HOT\" = 90\n",
            "schemas = [\"Other.Public\"]\ninclude = [\"DB.S.PIN\"]\nexclude = [\"DB.PII\", \"DB.S.NOPE\"]\n\
             protected = true\nserve_as_roles = [\"BI\"]\npolicy_role = \"POLICY\"\n",
        ))
        .unwrap();
        assert_eq!(settings.source, SourceId("ACCT".into()));
        assert_eq!(settings.root, Path::new("/var/lib/superheavy/worker/sync"));
        assert!(settings.store.ends_with("/store"));
        assert!(settings.private_key.ends_with("keys/rsa_key.p8"));
        assert!(settings.private_key.is_absolute());
        assert_eq!(settings.scope.include, ["DB", "OTHER.PUBLIC"]);
        assert_eq!(settings.scope.exclude, ["DB.PII"]);
        assert!(settings.scope.protected);
        assert_eq!(settings.scope.max_usd_per_day, 5.0);
        assert_eq!(settings.lists.include, [upper("DB.S.PIN")].into());
        assert_eq!(settings.lists.exclude, [upper("DB.S.NOPE")].into());
        assert_eq!(settings.credit_price_usd, 3.0);
        assert_eq!(settings.connection.role, "SYNC_ROLE");
        assert_eq!(settings.connection.database, "SUPERHEAVY");
        assert_eq!(settings.stage_schema, "SYNC");
        assert_eq!(settings.policy_role.as_deref(), Some("POLICY"));
        assert_eq!(settings.serve_as, [Ident("BI".into())]);
        assert_eq!(settings.storage_integration, None);
        assert_eq!(
            settings.poll_every(Duration::from_secs(60)),
            Duration::from_secs(30)
        );
        assert_eq!(
            test_settings(&sync_config("", ""))
                .unwrap()
                .poll_every(Duration::from_secs(600)),
            Duration::from_secs(100)
        );
    }

    #[test]
    fn every_sync_mistake_is_refused_before_connecting() {
        for (copy, sync, reason) in [
            ("", "include = [\"DB.S\"]\n", "include: DB.S is not a table"),
            (
                "",
                "include = [\"OTHER.S.T\"]\n",
                "OTHER.S.T is outside databases and schemas",
            ),
            (
                "",
                "include = [\"DB.S.T\"]\nexclude = [\"DB.S.T\"]\n",
                "DB.S.T is both included and excluded",
            ),
            (
                "",
                "include = [\"DB.S.T\"]\nexclude = [\"DB.S\"]\n",
                "DB.S.T is outside databases and schemas, or inside exclude",
            ),
            ("", "schemas = [\"DB\"]\n", "schemas: DB is not a schema"),
            (
                "",
                "schemas = [\"DB.S.T\"]\n",
                "schemas: DB.S.T is not a schema",
            ),
            ("", "include = [\"DB..T\"]\n", "[sync] include: DB..T"),
            ("tolerance_seconds = 30\n", "", "a tolerance of 30s"),
            (
                "[copy.tolerances]\n\"DB.S.T\" = 59\n",
                "",
                "a tolerance of 59s",
            ),
        ] {
            let error = test_settings(&sync_config(copy, sync))
                .err()
                .unwrap_or_default();
            assert!(error.contains(reason), "{sync}: {error}");
        }
        let databases =
            sync_config("", "").replace("databases = [\"DB\"]", "databases = [\"DB.S\"]");
        let error = test_settings(&databases).err().unwrap_or_default();
        assert!(
            error.contains("databases: DB.S is not a database name"),
            "{error}"
        );
    }

    #[test]
    fn the_private_key_path_falls_back_to_the_environment_and_is_required() {
        let text = sync_config("", "").replace("private_key_path = \"keys/rsa_key.p8\"\n", "");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("superheavy.toml");
        std::fs::write(&path, text).unwrap();
        let config = Config::load(&path).unwrap();
        let error = Settings::of(&config, |_| Err(std::env::VarError::NotPresent))
            .err()
            .unwrap();
        assert!(error.contains("SNOWFLAKE_PRIVATE_KEY_PATH"), "{error}");
        let settings = Settings::of(&config, |name| {
            (name == "SNOWFLAKE_PRIVATE_KEY_PATH")
                .then(|| "/keys/sync.p8".to_string())
                .ok_or(std::env::VarError::NotPresent)
        })
        .unwrap()
        .unwrap();
        assert_eq!(settings.private_key, Path::new("/keys/sync.p8"));
    }

    #[tokio::test]
    async fn an_s3_store_with_a_storage_integration_puts_the_stage_on_the_store_root() {
        let store = open_store("s3://bucket/copies/sync-run/").await.unwrap();
        let integration = Ident("S3_INT".into());
        let kind = store.stage_kind(Some(&integration));
        let url = "s3://bucket/copies/sync-run/";
        assert_eq!(
            kind,
            StageKind::External {
                url: url.into(),
                integration: integration.clone(),
            }
        );
        let elsewhere = StageKind::External {
            url: "s3://bucket/copies/other/".into(),
            integration: integration.clone(),
        };
        assert!(stage_name(&kind).starts_with("SYNC_STAGE_"));
        assert_ne!(stage_name(&kind), stage_name(&elsewhere));
        let other_integration = StageKind::External {
            url: url.into(),
            integration: Ident("S3_INT_2".into()),
        };
        assert_ne!(stage_name(&kind), stage_name(&other_integration));
        assert_eq!(store.stage_kind(None), StageKind::Internal);
        assert_eq!(stage_name(&StageKind::Internal), "SYNC_STAGE");
        let directory = tempfile::tempdir().unwrap();
        let local = open_store(directory.path().to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(local.stage_kind(Some(&integration)), StageKind::Internal);
    }

    #[tokio::test]
    async fn a_prefix_a_stage_url_could_resolve_differently_fails_at_start_naming_it() {
        for prefix in ["copies/sync run", "copies/a+b", "copies/caf\u{e9}"] {
            let error = open_store(&format!("s3://bucket/{prefix}"))
                .await
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains(&format!("{prefix:?}")), "{error}");
        }
    }

    fn dry_run_settings(store: &Path) -> Settings {
        let mut settings = test_settings(&sync_config("", "")).unwrap();
        settings.store = store.to_string_lossy().into_owned();
        settings
    }

    async fn state_with(store: &Path, names: &[&str]) -> superheavy_store::DirectoryStore {
        let store = superheavy_store::DirectoryStore::open(store).unwrap();
        let mut state = auto::CacheState::default();
        for name in names {
            state.add(
                &parse_table_name(&SourceId("ACCT".into()), name).unwrap(),
                &Default::default(),
                std::time::SystemTime::now() - Duration::from_secs(3_600),
            );
        }
        state.save(&store, &mut None).await.unwrap();
        store
    }

    #[tokio::test]
    async fn a_dry_run_stops_copying_tables_snowflake_no_longer_lists_and_writes_nothing() {
        use superheavy_core::{ObjectPath, ObjectStore};

        let dir = tempfile::tempdir().unwrap();
        let store = state_with(dir.path(), &["DB.S.GONE", "DB.S.NOW_A_VIEW"]).await;
        let before = store.get(&ObjectPath(auto::STATE.into())).await.unwrap();
        let (client, policy_client, sent) = fake_clients().await;
        let printed = preview(&dry_run_settings(dir.path()), (client, policy_client))
            .await
            .unwrap();
        for table in ["DB.S.GONE", "DB.S.NOW_A_VIEW"] {
            assert!(
                printed.contains(&format!(
                    "stop copying {table}: blocked: not listed by SHOW TABLES for this role"
                )),
                "{printed}"
            );
        }
        assert!(printed.contains("Copied tables (2):"), "{printed}");
        assert!(
            printed.contains("Estimated sync cost: USD 0.00/day for 0 copied tables"),
            "{printed}"
        );
        assert!(
            printed.ends_with("Dry run: nothing was copied, removed or written.\n"),
            "{printed}"
        );
        let after = store.get(&ObjectPath(auto::STATE.into())).await.unwrap();
        assert_eq!(before, after);
        let objects = store.list(&ObjectPath(String::new())).await.unwrap();
        assert_eq!(objects, [ObjectPath(auto::STATE.into())]);
        let changes: Vec<String> = sent
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| {
                let sql = sql.trim_start().to_ascii_uppercase();
                ["CREATE", "COPY", "ALTER", "DROP", "INSERT", "PUT", "REMOVE"]
                    .iter()
                    .any(|verb| sql.starts_with(verb))
            })
            .cloned()
            .collect();
        assert!(changes.is_empty(), "{changes:?}");
    }

    #[tokio::test]
    async fn a_dry_run_refuses_a_connection_to_another_account() {
        let dir = tempfile::tempdir().unwrap();
        let mut settings = dry_run_settings(dir.path());
        settings.source = SourceId("MYORG-OTHER".into());
        let (client, policy_client, _) = fake_clients().await;
        let error = preview(&settings, (client, policy_client))
            .await
            .err()
            .unwrap()
            .to_string();
        assert_eq!(
            error,
            "[copy] source is MYORG-OTHER, but [sync] connects to account ACCT"
        );
    }

    #[tokio::test]
    async fn a_dry_run_names_an_unreadable_state() {
        use superheavy_core::{ObjectPath, ObjectStore, PutMode};

        let dir = tempfile::tempdir().unwrap();
        let store = superheavy_store::DirectoryStore::open(dir.path()).unwrap();
        store
            .put(
                &ObjectPath(auto::STATE.into()),
                b"[]".to_vec(),
                PutMode::Overwrite,
            )
            .await
            .unwrap();
        let (client, policy_client, _) = fake_clients().await;
        let error = preview(&dry_run_settings(dir.path()), (client, policy_client))
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.starts_with("state/copied.json in the copy's store is unreadable"),
            "{error}"
        );
    }

    mod fail_closed {
        use super::*;
        use superheavy_core::policy::MappingTable;

        fn read(
            live: &[&str],
            columns: &[&str],
            excluded: &[&str],
            row_access: Option<(Classification, &str)>,
        ) -> TablePolicies {
            TablePolicies::Read(Box::new(ReadPolicies {
                created_on: CREATED_ON_NANOS,
                columns: columns
                    .iter()
                    .map(|c| (Ident((*c).into()), "VARCHAR".into()))
                    .collect(),
                excluded: excluded.iter().map(|c| Ident((*c).into())).collect(),
                live: live.iter().map(|s| s.to_string()).collect(),
                row_access: row_access.map(|(classification, policy)| RowAccess {
                    policy: t(policy),
                    body_hash: "00".into(),
                    classification,
                }),
            }))
        }

        fn names() -> Vec<String> {
            vec!["masking policy DB.GOV.M".into()]
        }

        fn check(table: &str, policies: TablePolicies, serve_as: &[Ident]) -> Policy {
            let table = t(table);
            enforced(
                names(),
                Some(read_as(&table, policies)),
                &table,
                Some(CREATED_ON),
                serve_as,
            )
        }

        fn role_only_db(database_roles: &[&str], mapping: &[&str]) -> Classification {
            Classification::RoleOnly {
                roles: ["ANALYST".to_string()].into(),
                database_roles: database_roles.iter().map(|r| r.to_string()).collect(),
                tests_current_role: false,
                mapping_tables: mapping
                    .iter()
                    .map(|m| MappingTable {
                        table: t(m),
                        created_on: CREATED_ON_NANOS,
                        change_token: "c".into(),
                    })
                    .collect(),
            }
        }

        fn bi() -> Vec<Ident> {
            vec![Ident("BI".into())]
        }

        #[test]
        fn every_live_kind_blocks_even_beside_a_role_only_row_access_policy() {
            for live in [
                "aggregation policy DB.GOV.A",
                "join policy DB.GOV.J",
                "row access policy DB.GOV.INACTIVE",
                "storage lifecycle policy DB.GOV.X",
            ] {
                for row_access in [None, Some((role_only(), "DB.GOV.R"))] {
                    assert_eq!(
                        check(
                            "DB.S.T",
                            read(&[live], &["ID", "SSN"], &["SSN"], row_access),
                            &bi()
                        ),
                        Policy::Protected(names()),
                        "{live}"
                    );
                }
            }
        }

        #[test]
        fn all_columns_masked_or_no_columns_blocks() {
            for (columns, excluded) in [
                (&["ID", "SSN"][..], &["ID", "SSN"][..]),
                (&["SSN"][..], &["SSN"][..]),
                (&[][..], &[][..]),
            ] {
                for row_access in [None, Some((role_only(), "DB.GOV.R"))] {
                    assert_eq!(
                        check("DB.S.T", read(&[], columns, excluded, row_access), &bi()),
                        Policy::Protected(names()),
                        "{columns:?} {excluded:?}"
                    );
                }
            }
        }

        #[test]
        fn row_access_rules() {
            let unclassifiable = Classification::Unclassifiable {
                reason: "it calls CURRENT_USER()".into(),
            };
            let blocked = [
                (unclassifiable.clone(), "DB.GOV.R", bi()),
                (role_only(), "DB.GOV.R", vec![]),
                (role_only_db(&["DR"], &[]), "OTHER.GOV.R", bi()),
                (role_only_db(&["DR"], &["OTHER.MAP.T"]), "DB.GOV.R", bi()),
                (
                    role_only_db(&["DR"], &["DB.MAP.T", "OTHER.MAP.T"]),
                    "DB.GOV.R",
                    bi(),
                ),
            ];
            for (classification, policy, serve_as) in blocked {
                assert_eq!(
                    check(
                        "DB.S.T",
                        read(&[], &["ID"], &[], Some((classification.clone(), policy))),
                        &serve_as
                    ),
                    Policy::Protected(names()),
                    "{classification:?} {policy} {serve_as:?}"
                );
            }
            let accepted = [
                (role_only(), "OTHER.GOV.R"),
                (role_only_db(&[], &["OTHER.MAP.T"]), "OTHER.GOV.R"),
                (role_only_db(&["DR"], &["DB.MAP.T"]), "DB.GOV.R"),
            ];
            for (classification, policy) in accepted {
                assert_eq!(
                    check(
                        "DB.S.T",
                        read(&[], &["ID"], &[], Some((classification.clone(), policy))),
                        &bi()
                    ),
                    Policy::Enforced(names()),
                    "{classification:?} {policy}"
                );
            }
        }

        #[test]
        fn masking_only_needs_no_serve_as_role() {
            assert_eq!(
                check("DB.S.T", read(&[], &["ID", "SSN"], &["SSN"], None), &[]),
                Policy::Enforced(names())
            );
        }

        #[test]
        fn unknown_missing_or_other_table_reads_block() {
            let table = t("DB.S.T");
            let good = read(&[], &["ID", "SSN"], &["SSN"], None);
            let other_source = TableRef {
                source: SourceId("other".into()),
                path: table.path.clone(),
            };
            let lower = TableRef {
                source: table.source.clone(),
                path: vec![Ident("db".into()), Ident("s".into()), Ident("t".into())],
            };
            for state in [
                None,
                Some(read_as(
                    &table,
                    TablePolicies::Unknown { reason: "x".into() },
                )),
                Some(read_as(&other_source, good.clone())),
                Some(read_as(&lower, good.clone())),
                Some(read_as(&t("DB.S.T2"), good.clone())),
            ] {
                assert_eq!(
                    enforced(names(), state.clone(), &table, Some(CREATED_ON), &bi()),
                    Policy::Protected(names()),
                    "{state:?}"
                );
            }
        }

        fn include_all(names: &[&str]) -> Lists {
            Lists {
                include: names.iter().map(|n| t(n)).collect(),
                exclude: Default::default(),
            }
        }

        fn model() -> CostModel {
            CostModel {
                credit_price_usd: 4.0,
                credits_per_hour: 1.0,
                unload_bytes_per_second: UNLOAD_BYTES_PER_MINUTE / 60.0,
                resume_minimum_seconds: RESUME_MINIMUM_SECONDS,
                poll_interval_seconds: 60.0,
            }
        }

        #[test]
        fn select_checked_never_clears_and_never_rechecks_unreadable() {
            let p = || Policy::Protected(names());
            let e = || Policy::Enforced(names());
            let u = |r: &str| Policy::Unreadable(r.into());
            let cases: Vec<(&str, Policy, Policy)> = vec![
                ("DB.S.AU_P_LIVE_NONE", p(), Policy::None),
                ("DB.S.AU_P_LIVE_UNREADABLE", p(), u("live")),
                ("DB.S.AU_P_LIVE_PROTECTED", p(), p()),
                ("DB.S.AU_U_LIVE_ENFORCED", u("logs"), e()),
                ("DB.S.AU_U_LIVE_NONE", u("logs"), Policy::None),
                ("DB.S.AU_N_LIVE_PROTECTED", Policy::None, p()),
                ("DB.S.AU_N_LIVE_UNREADABLE", Policy::None, u("live")),
                ("DB.S.AU_P_LIVE_ENFORCED", p(), e()),
                ("DB.S.AU_N_LIVE_ENFORCED", Policy::None, e()),
                ("DB.S.AU_N_LIVE_NONE", Policy::None, Policy::None),
            ];
            let all: Vec<&str> = cases.iter().map(|c| c.0).collect();
            let facts = cases
                .iter()
                .map(|(name, au, _)| TableFacts {
                    table: t(name),
                    bytes: 1_000,
                    writes: 1,
                    policy: au.clone(),
                    ineligible: Vec::new(),
                })
                .collect();
            let calls = std::cell::RefCell::new(Vec::<TableRef>::new());
            let selection = runtime().block_on(select_checked(
                &[],
                facts,
                &include_all(&all),
                &model(),
                1.0,
                &Limits::default(),
                async |table: &TableRef| {
                    calls.borrow_mut().push(table.clone());
                    cases
                        .iter()
                        .find(|c| t(c.0) == *table)
                        .map(|c| c.2.clone())
                        .unwrap()
                },
            ));
            let calls = calls.into_inner();
            for name in ["DB.S.AU_U_LIVE_ENFORCED", "DB.S.AU_U_LIVE_NONE"] {
                assert!(!calls.contains(&t(name)), "{name} rechecked");
            }
            let mut per_table = BTreeMap::new();
            for c in &calls {
                *per_table.entry(c.clone()).or_insert(0) += 1;
            }
            assert!(per_table.values().all(|n| *n == 1), "{per_table:?}");
            let decision = |name: &str| selection.tables[&t(name)].decision.clone();
            for name in [
                "DB.S.AU_P_LIVE_ENFORCED",
                "DB.S.AU_N_LIVE_ENFORCED",
                "DB.S.AU_N_LIVE_NONE",
            ] {
                assert_eq!(
                    decision(name),
                    Decision::Selected(Selected::Included),
                    "{name}"
                );
            }
            for (name, want) in [
                ("DB.S.AU_P_LIVE_NONE", p()),
                ("DB.S.AU_P_LIVE_UNREADABLE", p()),
                ("DB.S.AU_P_LIVE_PROTECTED", p()),
                ("DB.S.AU_U_LIVE_ENFORCED", u("logs")),
                ("DB.S.AU_U_LIVE_NONE", u("logs")),
                ("DB.S.AU_N_LIVE_PROTECTED", p()),
                ("DB.S.AU_N_LIVE_UNREADABLE", u("live")),
            ] {
                assert_eq!(
                    decision(name),
                    Decision::Blocked(vec![Block::Policy(want)]),
                    "{name}"
                );
            }
        }

        #[test]
        fn created_on_must_match_to_the_nanosecond_in_utc() {
            let table = t("DB.S.T");
            let good = || Some(read_as(&table, read(&[], &["ID", "SSN"], &["SSN"], None)));
            for listed in [CREATED_ON, "2026-12-01T00:00:00.000000000Z"] {
                assert_eq!(
                    enforced(names(), good(), &table, Some(listed), &bi()),
                    Policy::Enforced(names()),
                    "{listed:?}"
                );
            }
            for listed in [
                "2026-12-01T00:00:00.000000000+0000",
                "2026-12-01T00:00:00.000000001Z",
                "2026-12-01T00:00:00.000000000+00:00Z",
                "Z",
                "2026-12-01T00:00:00.000000000 +00:00",
                " 2026-12-01T00:00:00.000000000+00:00",
                "2026-12-01T09:00:00.000000000+09:00",
                "2026-11-30T23:59:59.999999999+00:00",
                "2026-12-01T00:00:00.000000001+00:00",
                "2026-12-01 00:00:00.000000000+00:00x",
                "1969-12-31T23:59:59.999999999+00:00",
                "2300-01-01T00:00:00.000000000+00:00",
                "",
                "+00:00",
            ] {
                assert_eq!(
                    enforced(names(), good(), &table, Some(listed), &bi()),
                    Policy::Protected(names()),
                    "{listed:?}"
                );
            }
        }
    }

    mod unread_tables {
        use super::*;
        use superheavy_snowflake::Rows;

        fn rows(rows: Vec<Vec<&str>>) -> Rows {
            Rows {
                columns: (0..rows.first().map_or(0, Vec::len))
                    .map(|i| i.to_string())
                    .collect(),
                rows: rows
                    .into_iter()
                    .map(|r| r.into_iter().map(|v| Some(v.to_string())).collect())
                    .collect(),
            }
        }

        async fn clients(show_tables_fails: bool, policies_fail: bool) -> (Client, Client) {
            let (client, _) = superheavy_snowflake::fake::fake_account(move |sql| {
                let lower = sql.trim_start().to_ascii_lowercase();
                if lower.starts_with("select current_organization_name()") {
                    Ok(rows(vec![vec!["acct"]]))
                } else if lower.starts_with("select to_varchar(dateadd(second,") {
                    Ok(rows(vec![vec!["2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z"]]))
                } else if lower.starts_with("show warehouses like") {
                    Ok(rows(vec![vec!["X-Small"]]))
                } else if lower.starts_with("show databases") {
                    Ok(rows(vec![vec!["DB", "STANDARD"]]))
                } else if lower.starts_with("show tables in") {
                    if show_tables_fails {
                        Err("000630 Statement reached its statement or warehouse timeout of 30 second(s) and was canceled.".into())
                    } else {
                        Ok(rows(vec![vec![
                            "S", "A", "2026-01-01T00:00:00.000000000+00:00", "TABLE", "10",
                            "1000", "1", "N", "N", "N", "N", "N",
                        ]]))
                    }
                } else if lower.contains("snowflake.account_usage.policy_references") && policies_fail {
                    Err("000603 SQL execution internal error: Processing aborted due to error 300005:1234".into())
                } else {
                    Ok(rows(vec![]))
                }
            })
            .await;
            let (policy_client, _) = superheavy_snowflake::fake::fake_account(|sql| {
                Ok(
                    if sql == "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())" {
                        Rows {
                            columns: vec!["NOW".into()],
                            rows: vec![vec![Some("1000".into())]],
                        }
                    } else {
                        Rows {
                            columns: [
                                "created_on",
                                "name",
                                "database_name",
                                "schema_name",
                                "dropped_on",
                            ]
                            .map(String::from)
                            .to_vec(),
                            rows: vec![],
                        }
                    },
                )
            })
            .await;
            (client, policy_client)
        }

        async fn printed(show_tables_fails: bool, policies_fail: bool) -> String {
            let dir = tempfile::tempdir().unwrap();
            state_with(dir.path(), &["DB.S.A"]).await;
            let pair = clients(show_tables_fails, policies_fail).await;
            match preview(&dry_run_settings(dir.path()), pair).await {
                Ok(s) => s,
                Err(e) => format!("ERROR: {e}"),
            }
        }

        #[tokio::test]
        async fn a_listed_copied_table_in_its_dwell_is_kept() {
            let out = printed(false, false).await;
            eprintln!("{out}");
            assert!(!out.contains("stop copying DB.S.A"), "{out}");
        }

        #[tokio::test]
        async fn a_show_tables_statement_error_must_not_evict_the_database() {
            let out = printed(true, false).await;
            eprintln!("{out}");
            assert!(!out.contains("stop copying DB.S.A"), "{out}");
        }

        #[tokio::test]
        async fn a_failed_policy_read_must_not_evict_every_copied_table() {
            let out = printed(false, true).await;
            eprintln!("{out}");
            assert!(!out.contains("stop copying DB.S.A"), "{out}");
        }

        #[tokio::test]
        async fn a_dry_run_on_a_missing_local_store_creates_nothing() {
            let dir = tempfile::tempdir().unwrap();
            let store = dir.path().join("never-made");
            let pair = clients(false, false).await;
            let out = preview(&dry_run_settings(&store), pair)
                .await
                .map_err(|e| e.to_string());
            eprintln!("{out:?}");
            assert!(!store.exists(), "the dry run created {}", store.display());
        }
    }
}
