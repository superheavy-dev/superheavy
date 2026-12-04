use std::collections::BTreeSet;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use sha2::{Digest, Sha256};
use superheavy_core::selection::{
    CostModel, Decision, Family, Lists, Policy, Selection, TableFacts, select,
};
use superheavy_core::{Ident, Ineligible, SourceId, TableRef};
use superheavy_snowflake::{
    Client, Connection, KeyPair, PolicyPoller, SnowflakeSource, SourceError, Stage, StageKind,
    connected_account, created_on_siblings, list_tables, live_policies, missing_policy_privileges,
    parse_table_name, read_policies, read_usage, table_name, warehouse_credits_per_hour,
};
use superheavy_store::S3Store;

#[cfg(test)]
mod adversarial;
mod plan;
mod policies;
mod run;
mod telemetry;

use plan::{Inputs, Plan};
use superheavy_telemetry::{Event, Exit, Product, Telemetry};

const USAGE: &str = "usage:
  superheavy-sync plan --credit-price <usd> [--days <n>] [--include <table>]... [--exclude <table>]... [--plan <file>]
  superheavy-sync approve --revision <revision> [--plan <file>] <table>...
  superheavy-sync run --root <dir> [--plan <file>]
  superheavy-sync telemetry status | enable | disable | show

plan reads the Snowflake account's access logs for the last <n> days (default 7), picks the
tables worth mirroring and writes them to the plan file (superheavy-plan.json by default). A
re-plan keeps the include and exclude lists, and the approvals of tables that were not
recreated and are still selected. plan and approve re-read the policies of each table they
select or approve, so a policy set since the access logs were last refreshed blocks it. approve
records the owner's approval of selected tables; nothing is mirrored until it is approved.
run mirrors the approved tables into <dir> until SIGTERM or SIGINT, and appends every poll,
copy, row-count check and commit to <dir>/events.jsonl. On a stop the poll and copy in flight
finish first; a run started on the same <dir> resumes from its state. It polls every 60 s, or
every third of the tightest tolerance_seconds of an approved table in the plan file when that
is shorter (300 by default, at least 60), and lists the account for cloned siblings every
600 s; SUPERHEAVY_POLL_EVERY_SECONDS and SUPERHEAVY_CENSUS_EVERY_SECONDS set other whole numbers
of seconds from 1 to 86400. Each poll and listing runs metadata statements that count as
Snowflake cloud-services usage, so these intervals set the fixed cost of keeping the mirror
fresh. plan prices copies at the interval run would poll at with the previous plan's approved
tolerances.

Connection: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE (also the
warehouse sync is priced on), SNOWFLAKE_DATABASE and SNOWFLAKE_PRIVATE_KEY_PATH. Reading the
logs needs the SNOWFLAKE.GOVERNANCE_VIEWER and SNOWFLAKE.USAGE_VIEWER database roles.

Policies are read as the same user in SNOWFLAKE_POLICY_ROLE, or in SNOWFLAKE_ROLE when it is not
set. That role needs APPLY MASKING POLICY, APPLY ROW ACCESS POLICY, APPLY AGGREGATION POLICY,
APPLY PROJECTION POLICY and APPLY JOIN POLICY on the account, held directly or through a granted
role: Snowflake hides policies from a role without them, so without them every table is blocked.
It also needs USAGE on each database and schema and a privilege such as REFERENCES on each
table it checks, or the read fails and the table is blocked. These privileges can also change policies, so keep them on a role used only for reading them.
run reads the policies of every approved table in that role every 60 s, on SNOWFLAKE_WAREHOUSE,
and stores them beside the mirror: the columns masking and projection policies reach, policies
that keep a table live, and each row access policy with a hash of its body and the role names
of the tables the body reads, which the role needs SELECT on. A cycle that cannot prove the role
sees every policy marks every table's policies unknown.

For each selected table the plan lists the other tables, live or dropped, with the same
created_on; tables created in the same millisecond count as well as tables cloned together. A
dropped one stops the table from mirroring until it is purged, and so does a live one whose change
token equals the table's (a clone neither has written since) or cannot be read, until a write
separates the two. With any other live one, only a copy the table is written to during is refused
and retried. The list is read in the policy role and shows only the tables that role can see.
SNOWFLAKE_QUERY_TAG replaces the default query tag.

run also needs SNOWFLAKE_SCHEMA, the schema of the internal stage SYNC_STAGE that copies unload
to; run creates the stage when it is missing.

superheavy-sync sends anonymous usage telemetry to tel.superheavy.dev: the command and the
names of its flags, durations, error kinds, and counts of tables, query shapes, copies and their
results. It never sends names, SQL, data or credentials; every field is listed in TELEMETRY.md.
superheavy-sync telemetry disable, SUPERHEAVY_TELEMETRY=off or DO_NOT_TRACK=1 turns it off, and
it is off in CI.";

const DEFAULT_PLAN: &str = "superheavy-plan.json";
const DEFAULT_DAYS: u32 = 7;
const PLAN_QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"plan"}"#;
const SYNC_QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"sync"}"#;
const STAGE: &str = "SYNC_STAGE";
const POLL_EVERY_SECONDS: u64 = 60;
const CENSUS_EVERY_SECONDS: u64 = 600;
const LONGEST_INTERVAL_SECONDS: u64 = 24 * 60 * 60;
const POLL_TIMEOUT: Duration = Duration::from_secs(120);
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
        revision: String,
    },
    Run {
        plan: PathBuf,
        root: PathBuf,
    },
}

/// Parses ARGS, adding to FLAGS each option it reads, even when it then finds an error.
fn parse(args: &[String], flags: &mut Vec<String>) -> Option<Command> {
    let (command, rest) = args.split_first()?;
    let mut plan = PathBuf::from(DEFAULT_PLAN);
    let mut credit_price_usd = None;
    let mut days = DEFAULT_DAYS;
    let mut revision = None;
    let mut root = None;
    let (mut include, mut exclude, mut tables) = (Vec::new(), Vec::new(), Vec::new());
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        if let Some(flag) = arg.strip_prefix("--").map(|f| f.replace('-', "_"))
            && superheavy_telemetry::FLAGS.contains(&flag.as_str())
            && !flags.contains(&flag)
        {
            flags.push(flag);
        }
        match arg.as_str() {
            "--plan" => plan = rest.next()?.into(),
            "--revision" if command == "approve" => revision = Some(rest.next()?.clone()),
            "--root" if command == "run" => root = Some(PathBuf::from(rest.next()?)),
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
        "approve" if !tables.is_empty() => Some(Command::Approve {
            tables,
            plan,
            revision: revision?,
        }),
        "run" => Some(Command::Run { plan, root: root? }),
        _ => None,
    }
}

fn main() -> ExitCode {
    superheavy_telemetry::serve_sender();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("telemetry") {
        return superheavy_telemetry::command(Product::Sync, &args[1..]);
    }
    let mut telemetry = Telemetry::start(Product::Sync);
    let name = match args.first().map(String::as_str) {
        Some("plan") => Some("sync_plan"),
        Some("approve") => Some("sync_approve"),
        Some("run") => Some("sync_run"),
        _ => None,
    };
    let mut flags: Vec<String> = Vec::new();
    let parsed = parse(&args, &mut flags);
    let command_event = |telemetry: &Telemetry, days, exit, error_kind| {
        name.map(|command| {
            Event::Command(superheavy_telemetry::Command {
                command,
                flags: flags.clone(),
                days,
                duration_ms: telemetry.elapsed_ms(),
                exit,
                error_kind,
            })
        })
    };
    let Some(command) = parsed else {
        eprintln!("{USAGE}");
        if let Some(event) = command_event(&telemetry, None, Exit::UsageError, None) {
            telemetry.record(event);
        }
        telemetry.finish();
        return ExitCode::from(2);
    };
    let mut finished = None;
    let (days, result) = match command {
        Command::Plan {
            credit_price_usd,
            days,
            include,
            exclude,
            plan,
        } => (
            Some(days),
            runtime().block_on(plan_tables(
                credit_price_usd,
                days,
                &include,
                &exclude,
                &plan,
                &mut finished,
            )),
        ),
        Command::Approve {
            tables,
            plan,
            revision,
        } => (
            None,
            runtime().block_on(approve_tables(&tables, &plan, &revision, &mut finished)),
        ),
        Command::Run { plan, root } => (None, runtime().block_on(run_daemon(&plan, &root))),
    };
    let (code, exit, error_kind) = match &result {
        Ok(()) => (ExitCode::SUCCESS, Exit::Ok, None),
        Err(e) => {
            eprintln!("error: {e}");
            (
                ExitCode::FAILURE,
                Exit::Failed,
                Some(superheavy_telemetry::error_kind(e.as_ref())),
            )
        }
    };
    if let Some(event) = command_event(&telemetry, days, exit, error_kind) {
        telemetry.record(event);
    }
    if let Some(event) = finished {
        telemetry.record(event);
    }
    telemetry.finish();
    code
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the Tokio runtime starts")
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

fn connections(var: impl Fn(&str) -> Option<String>) -> Result<(Connection, Connection), String> {
    let get = |name: &str| var(name).ok_or_else(|| format!("{name} is not set"));
    let connection = |role: String| -> Result<Connection, String> {
        Ok(Connection {
            account: get("SNOWFLAKE_ACCOUNT")?,
            user: get("SNOWFLAKE_USER")?,
            role,
            warehouse: get("SNOWFLAKE_WAREHOUSE")?,
            database: get("SNOWFLAKE_DATABASE")?,
            schema: None,
        })
    };
    let role = get("SNOWFLAKE_ROLE")?;
    let policy_role = var("SNOWFLAKE_POLICY_ROLE").unwrap_or_else(|| role.clone());
    Ok((connection(role)?, connection(policy_role)?))
}

fn connect(default_query_tag: &str) -> Result<(Client, Client), Box<dyn Error>> {
    let (main, policy) = connections(|name| std::env::var(name).ok())?;
    let client = |connection| -> Result<Client, Box<dyn Error>> {
        Ok(Client::new(
            connection,
            KeyPair::from_pkcs8_pem_file(env("SNOWFLAKE_PRIVATE_KEY_PATH")?.as_ref())?,
        )?
        .with_query_tag(std::env::var("SNOWFLAKE_QUERY_TAG").unwrap_or(default_query_tag.into())))
    };
    Ok((client(main)?, client(policy)?))
}

async fn policy_blind_spot(client: &Client) -> Option<String> {
    match missing_policy_privileges(client).await {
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

async fn policy_now(
    client: &Client,
    account: &SourceId,
    blind_spot: Option<&str>,
    table: &TableRef,
) -> Policy {
    let read = match blind_spot {
        Some(_) => Ok(Vec::new()),
        None => live_policies(client, account, table).await,
    };
    policy_seen(blind_spot, read)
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

async fn plan_tables(
    credit_price_usd: f64,
    days: u32,
    include: &[String],
    exclude: &[String],
    path: &Path,
    finished: &mut Option<Event>,
) -> Result<(), Box<dyn Error>> {
    plan_with(
        credit_price_usd,
        days,
        include,
        exclude,
        path,
        finished,
        || {
            let warehouse = env("SNOWFLAKE_WAREHOUSE")?;
            let (client, policy_client) = connect(PLAN_QUERY_TAG)?;
            Ok((warehouse, client, policy_client))
        },
    )
    .await
}

async fn plan_with(
    credit_price_usd: f64,
    days: u32,
    include: &[String],
    exclude: &[String],
    path: &Path,
    finished: &mut Option<Event>,
    open: impl FnOnce() -> Result<(String, Client, Client), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let every = intervals(&|name: &str| std::env::var(name))?;
    let _lock = Lock::take(path)?;
    let (warehouse, client, policy_client) = open()?;
    let source = connected_account(&client).await?;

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
        poll_interval_seconds: previous
            .as_ref()
            .map_or(every.poll, |previous| {
                previous.poll_every_ignoring_refused(every.poll)
            })
            .as_secs_f64(),
    };
    let blind_spot = policy_blind_spot(&policy_client).await;
    let selection = select_checked(
        &usage.families,
        facts,
        &lists,
        &model,
        f64::from(days),
        async |table| policy_now(&policy_client, &source, blind_spot.as_deref(), table).await,
    )
    .await;
    let selected: BTreeSet<TableRef> = selection
        .tables
        .iter()
        .filter(|(_, choice)| matches!(choice.decision, Decision::Selected(_)))
        .map(|(table, _)| table.clone())
        .collect();
    let siblings = match created_on_siblings(&policy_client, &selected).await {
        Err(e @ SourceError::IncompleteCensus { .. }) => Err(e.to_string()),
        census => Ok(census?),
    };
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
            siblings: &siblings,
            unattributed_queries: usage.unattributed_queries,
        },
    );
    let dropped = previous
        .map(|previous| plan.carry_approvals(&previous))
        .unwrap_or_default();
    let revision = write_plan(path, &plan)?;
    *finished = Some(Event::SyncPlan(telemetry::plan_event(
        &selection, &plan, days,
    )));
    print!("{}", plan.summary(&dropped));
    println!("Wrote {} at revision {revision}", path.display());
    Ok(())
}

async fn select_checked(
    families: &[Family],
    mut facts: Vec<TableFacts>,
    lists: &Lists,
    model: &CostModel,
    days: f64,
    mut live: impl AsyncFnMut(&TableRef) -> Policy,
) -> Selection {
    let mut checked = BTreeSet::new();
    loop {
        let selection = select(families, &facts, lists, model, days);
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

async fn approve_tables(
    tables: &[String],
    path: &Path,
    revision: &str,
    finished: &mut Option<Event>,
) -> Result<(), Box<dyn Error>> {
    let (client, policy_client) = connect(PLAN_QUERY_TAG)?;
    let account = connected_account(&client).await?;
    let blind_spot = policy_blind_spot(&policy_client).await;
    approve(tables, path, revision, &account, async |table| {
        policy_now(&policy_client, &account, blind_spot.as_deref(), table).await
    })
    .await?;
    *finished = Some(Event::SyncApprove(superheavy_telemetry::SyncApprove {
        tables: tables.len() as u64,
    }));
    Ok(())
}

async fn approve(
    tables: &[String],
    path: &Path,
    revision: &str,
    account: &SourceId,
    mut live: impl AsyncFnMut(&TableRef) -> Policy,
) -> Result<(), Box<dyn Error>> {
    let _lock = Lock::take(path)?;
    let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    if revision_of(&bytes) != revision {
        return Err(format!(
            "{} is no longer at revision {revision}; review the plan again and approve its current revision",
            path.display()
        )
        .into());
    }
    let mut plan: Plan =
        serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
    let at = now();
    if plan.source != account.0 {
        return Err(format!(
            "{} plans account {}, but the connection is to account {}",
            path.display(),
            plan.source,
            account.0
        )
        .into());
    }
    let source = SourceId(plan.source.clone());
    let tables = tables
        .iter()
        .map(|name| parse_table_name(&source, name).map(|table| table_name(&table)))
        .collect::<Result<Vec<_>, _>>()?;
    plan.approve(&tables, &at, revision)?;
    for name in &tables {
        match live(&parse_table_name(&source, name)?).await {
            Policy::None => {}
            Policy::Protected(policies) => {
                return Err(format!("{name} is protected by {}", policies.join(", ")).into());
            }
            Policy::Unreadable(e) => {
                return Err(format!("the policies on {name} could not be read: {e}").into());
            }
        }
    }
    let revision = write_plan(path, &plan)?;
    for table in &tables {
        println!("approved {table} at {at}");
    }
    println!("{} is now at revision {revision}", path.display());
    Ok(())
}

async fn run_daemon(path: &Path, root: &Path) -> Result<(), Box<dyn Error>> {
    let every = intervals(&|name: &str| std::env::var(name))?;
    daemon(
        path,
        root,
        |name| std::env::var(name).ok(),
        || connect(SYNC_QUERY_TAG),
        run::Timing {
            poll_every: every.poll,
            poll_timeout: POLL_TIMEOUT,
        },
        every.census,
        run::shutdown,
    )
    .await
}

async fn daemon<S: Future<Output = ()>>(
    path: &Path,
    root: &Path,
    var: impl Fn(&str) -> Option<String>,
    connect: impl FnOnce() -> Result<(Client, Client), Box<dyn Error>>,
    timing: run::Timing,
    census_every: Duration,
    stop: impl FnOnce() -> std::io::Result<S>,
) -> Result<(), Box<dyn Error>> {
    let plan = read_plan(path)?;
    let approved = plan.approved()?;
    let timing = run::Timing {
        poll_every: plan.poll_every(timing.poll_every)?,
        ..timing
    };
    let (client, policy_client) = connect()?;
    let account = connected_account(&client).await?;
    if plan.source != account.0 {
        return Err(format!(
            "{} plans account {}, but the connection is to account {}",
            path.display(),
            plan.source,
            account.0
        )
        .into());
    }
    let required = |name: &str| var(name).ok_or_else(|| format!("{name} is not set"));
    let s3 = s3_mirror(&var).await?;
    let kind = s3
        .as_ref()
        .map_or(StageKind::Internal, |(_, kind)| kind.clone());
    let stage = Stage {
        database: Ident(required("SNOWFLAKE_DATABASE")?),
        schema: Ident(required("SNOWFLAKE_SCHEMA")?),
        name: Ident(stage_name(&kind)),
        kind,
    };
    client.query(&stage.create_statement(), &[]).await?;
    let poller = PolicyPoller::new(policy_client.clone(), account.clone());
    let census_client = var("SNOWFLAKE_POLICY_ROLE").map(|_| policy_client);
    let stop = stop()?;
    match s3 {
        Some((store, _)) => {
            let source =
                |store| daemon_source(store, client, census_client, account, stage, census_every);
            run::run(root, approved, store, source, Some(poller), timing, stop).await
        }
        None => {
            let store = run::directory_store(root)?;
            let source =
                |store| daemon_source(store, client, census_client, account, stage, census_every);
            run::run(root, approved, store, source, Some(poller), timing, stop).await
        }
    }
}

/// The S3 store at SUPERHEAVY_S3_BUCKET and SUPERHEAVY_S3_PREFIX, and an external stage on its
/// root through SNOWFLAKE_STORAGE_INTEGRATION, when SUPERHEAVY_S3_BUCKET is set.
async fn s3_mirror(
    var: &impl Fn(&str) -> Option<String>,
) -> Result<Option<(S3Store, StageKind)>, Box<dyn Error>> {
    let Some(bucket) = var("SUPERHEAVY_S3_BUCKET") else {
        return Ok(None);
    };
    let required = |name: &str| var(name).ok_or_else(|| format!("{name} is not set"));
    let store = S3Store::new(&bucket, &required("SUPERHEAVY_S3_PREFIX")?).await?;
    let kind = StageKind::External {
        url: store.url(),
        integration: Ident(required("SNOWFLAKE_STORAGE_INTEGRATION")?),
    };
    Ok(Some((store, kind)))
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
        .with_policy_states(crate::policies::POLICY_MAX_AGE)
        .check_siblings_every(census_every, Duration::MAX)
        .expect("intervals are above zero and at most a day");
    match census_client {
        Some(census_client) => source.with_census_client(census_client),
        None => source,
    }
}

#[derive(Debug, PartialEq)]
struct Intervals {
    poll: Duration,
    census: Duration,
}

fn intervals(
    var: &impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Intervals, String> {
    let seconds = |name: &str, default: u64| {
        let refused = |value: &dyn std::fmt::Debug| {
            format!(
                "{name} must be a whole number of seconds from 1 to {LONGEST_INTERVAL_SECONDS}, \
                 not {value:?}"
            )
        };
        let value = match var(name) {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(Duration::from_secs(default)),
            Err(std::env::VarError::NotUnicode(value)) => return Err(refused(&value)),
        };
        match value.parse::<u64>() {
            Ok(seconds) if (1..=LONGEST_INTERVAL_SECONDS).contains(&seconds) => {
                Ok(Duration::from_secs(seconds))
            }
            _ => Err(refused(&value)),
        }
    };
    Ok(Intervals {
        poll: seconds("SUPERHEAVY_POLL_EVERY_SECONDS", POLL_EVERY_SECONDS)?,
        census: seconds("SUPERHEAVY_CENSUS_EVERY_SECONDS", CENSUS_EVERY_SECONDS)?,
    })
}

fn now() -> String {
    humantime::format_rfc3339_seconds(SystemTime::now()).to_string()
}

fn read_plan(path: &Path) -> Result<Plan, Box<dyn Error>> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?)
}

fn write_plan(path: &Path, plan: &Plan) -> Result<String, Box<dyn Error>> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(format!(".{}.tmp", std::process::id()));
    let text = serde_json::to_string_pretty(plan).expect("plans always serialize") + "\n";
    std::fs::write(&temporary, &text)?;
    std::fs::rename(&temporary, path)?;
    Ok(revision_of(text.as_bytes()))
}

fn revision_of(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

struct Lock(PathBuf);

impl Lock {
    fn take(plan: &Path) -> Result<Lock, String> {
        let mut path = plan.as_os_str().to_owned();
        path.push(".lock");
        let path = PathBuf::from(path);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(_) => Ok(Lock(path)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(format!(
                "{} exists: another plan or approve is updating {}; remove it if none is running",
                path.display(),
                plan.display()
            )),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }
}

impl Drop for Lock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(text: &str) -> Vec<String> {
        text.split_whitespace().map(String::from).collect()
    }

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

    fn plan_file(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "superheavy-sync-{}-{name}.json",
            std::process::id()
        ));
        let tables = ["DB.S.A", "DB.S.B"].map(|table| {
            serde_json::json!({
                "table": table, "created_on": "c0", "decision": "selected",
                "not_eligible_because": [], "families": [], "removed_credits_per_day": 0,
                "layout": {"sort_by": [], "index_on": []}
            })
        });
        let plan = serde_json::json!({
            "generated_at": "2026-12-03T01:00:00Z", "source": "acct",
            "window": {"from": "f", "to": "t", "days": 1},
            "cost_model": {"credit_price_usd": 1, "sync_warehouse": "WH", "credits_per_hour": 1,
                           "unload_bytes_per_second": 1, "resume_minimum_seconds": 60,
                           "poll_interval_seconds": 20, "stop_ratio": 2},
            "include": [], "exclude": [], "not_priced": [], "families": [],
            "tables": tables
        });
        std::fs::write(&path, serde_json::to_vec(&plan).unwrap()).unwrap();
        path
    }

    #[tokio::test]
    async fn replanning_with_the_suggested_exclude_recovers_from_a_refused_tolerance() {
        use superheavy_snowflake::Rows;

        let path = plan_file("exclude-recovery");
        let mut plan = read_plan(&path).unwrap();
        plan.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        plan.tables[0].tolerance_seconds = 0;
        write_plan(&path, &plan).unwrap();

        let (client, _) = superheavy_snowflake::fake::fake_account(|sql| {
            let rows: Vec<Vec<&str>> = if sql.starts_with("select current_organization_name()") {
                vec![vec!["acct"]]
            } else if sql.starts_with("select to_varchar(dateadd(day,") {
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
        let result = plan_with(1.0, 1, &[], &["DB.S.A".into()], &path, &mut None, || {
            Ok(("W".into(), client, policy_client))
        })
        .await;
        let recovered = read_plan(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        assert!(result.is_ok(), "{result:?}");
        assert_eq!(recovered.exclude, ["DB.S.A"]);
        assert!(recovered.approved().unwrap().is_empty());
    }

    #[tokio::test]
    async fn run_refuses_an_approved_tolerance_under_a_minute_before_connecting() {
        let path = plan_file("tolerance");
        let mut plan = read_plan(&path).unwrap();
        plan.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        plan.tables[0].tolerance_seconds = 59;
        write_plan(&path, &plan).unwrap();
        let error = daemon(
            &path,
            &std::env::temp_dir(),
            |_| None,
            || -> Result<(Client, Client), Box<dyn Error>> { panic!("connected") },
            run::Timing {
                poll_every: Duration::from_secs(60),
                poll_timeout: POLL_TIMEOUT,
            },
            Duration::from_secs(600),
            || -> std::io::Result<std::future::Pending<()>> { panic!("started") },
        )
        .await
        .unwrap_err();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            error.to_string(),
            "DB.S.A: tolerance_seconds is 59; set it to at least 60, or plan again with --exclude DB.S.A to serve it from Snowflake only"
        );
    }

    #[test]
    fn unset_intervals_poll_every_minute_and_list_siblings_every_ten_minutes() {
        assert_eq!(
            intervals(&|_: &str| Err(std::env::VarError::NotPresent)),
            Ok(Intervals {
                poll: Duration::from_secs(60),
                census: Duration::from_secs(600),
            })
        );
    }

    #[test]
    fn intervals_are_read_in_whole_seconds_from_the_environment() {
        let set = |poll: &'static str, census: &'static str| {
            intervals(&move |name: &str| match name {
                "SUPERHEAVY_POLL_EVERY_SECONDS" => Ok(poll.into()),
                "SUPERHEAVY_CENSUS_EVERY_SECONDS" => Ok(census.into()),
                _ => Err(std::env::VarError::NotPresent),
            })
        };
        assert_eq!(
            set("300", "3600"),
            Ok(Intervals {
                poll: Duration::from_secs(300),
                census: Duration::from_secs(3600),
            })
        );
        assert_eq!(
            set("1", "86400"),
            Ok(Intervals {
                poll: Duration::from_secs(1),
                census: Duration::from_secs(86400),
            })
        );
        assert_eq!(
            set("120", "30"),
            Ok(Intervals {
                poll: Duration::from_secs(120),
                census: Duration::from_secs(30),
            })
        );
    }

    #[test]
    fn an_interval_that_is_not_whole_seconds_from_one_to_a_day_is_refused_by_name() {
        for name in [
            "SUPERHEAVY_POLL_EVERY_SECONDS",
            "SUPERHEAVY_CENSUS_EVERY_SECONDS",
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

    #[tokio::test]
    async fn an_s3_bucket_puts_the_stage_on_the_store_root() {
        let vars = std::collections::BTreeMap::from([
            ("SUPERHEAVY_S3_BUCKET", "bucket"),
            ("SUPERHEAVY_S3_PREFIX", "/mirrors/sync-run/"),
            ("SNOWFLAKE_STORAGE_INTEGRATION", "S3_INT"),
        ]);
        let var = |name: &str| vars.get(name).map(|v| v.to_string());
        let (store, kind) = s3_mirror(&var).await.unwrap().unwrap();
        let url = "s3://bucket/mirrors/sync-run/";
        assert_eq!(store.url(), url);
        assert_eq!(
            kind,
            StageKind::External {
                url: url.into(),
                integration: Ident("S3_INT".into()),
            }
        );
        let elsewhere = StageKind::External {
            url: "s3://bucket/mirrors/other/".into(),
            integration: Ident("S3_INT".into()),
        };
        assert!(stage_name(&kind).starts_with("SYNC_STAGE_"));
        assert_ne!(stage_name(&kind), stage_name(&elsewhere));
        let other_integration = StageKind::External {
            url: url.into(),
            integration: Ident("S3_INT_2".into()),
        };
        assert_ne!(stage_name(&kind), stage_name(&other_integration));
        assert_eq!(stage_name(&StageKind::Internal), "SYNC_STAGE");

        assert!(s3_mirror(&|_: &str| None).await.unwrap().is_none());
        let no_integration = |name: &str| {
            (name != "SNOWFLAKE_STORAGE_INTEGRATION")
                .then(|| var(name))
                .flatten()
        };
        let error = s3_mirror(&no_integration).await.err().unwrap().to_string();
        assert!(
            error.contains("SNOWFLAKE_STORAGE_INTEGRATION is not set"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_prefix_a_stage_url_could_resolve_differently_fails_at_start_naming_it() {
        for prefix in ["mirrors/sync run", "mirrors/a+b", "mirrors/caf\u{e9}"] {
            let var = |name: &str| match name {
                "SUPERHEAVY_S3_BUCKET" => Some("bucket".into()),
                "SUPERHEAVY_S3_PREFIX" => Some(prefix.into()),
                "SNOWFLAKE_STORAGE_INTEGRATION" => Some("S3_INT".into()),
                _ => None,
            };
            let error = s3_mirror(&var).await.err().unwrap().to_string();
            assert!(error.contains(&format!("{prefix:?}")), "{error}");
        }
    }

    #[tokio::test]
    async fn a_changed_storage_integration_selects_a_different_stage() {
        let stage = async |integration: &str| {
            let var = |name: &str| match name {
                "SUPERHEAVY_S3_BUCKET" => Some("bucket".into()),
                "SUPERHEAVY_S3_PREFIX" => Some("/mirrors/sync-run/".into()),
                "SNOWFLAKE_STORAGE_INTEGRATION" => Some(integration.into()),
                _ => None,
            };
            let (_, kind) = s3_mirror(&var).await.unwrap().unwrap();
            Stage {
                database: Ident("D".into()),
                schema: Ident("S".into()),
                name: Ident(stage_name(&kind)),
                kind,
            }
        };
        let old = stage("S3_INT_OLD").await;
        let new = stage("S3_INT_NEW").await;
        assert_ne!(
            old.name,
            new.name,
            "the second CREATE must not reuse the first stage: {} vs {}",
            old.create_statement(),
            new.create_statement()
        );
    }

    #[test]
    fn policies_are_read_in_the_policy_role_when_one_is_set() {
        let env = |policy_role: Option<&'static str>| {
            let mut vars = std::collections::BTreeMap::from([
                ("SNOWFLAKE_ACCOUNT", "org-acct"),
                ("SNOWFLAKE_USER", "SVC"),
                ("SNOWFLAKE_ROLE", "PLANNER"),
                ("SNOWFLAKE_WAREHOUSE", "WH"),
                ("SNOWFLAKE_DATABASE", "DB"),
            ]);
            if let Some(role) = policy_role {
                vars.insert("SNOWFLAKE_POLICY_ROLE", role);
            }
            move |name: &str| vars.get(name).map(|v| v.to_string())
        };
        let (main, policy) = connections(env(Some("POLICY_READER"))).unwrap();
        assert_eq!(
            (main.role.as_str(), policy.role.as_str()),
            ("PLANNER", "POLICY_READER")
        );
        assert_eq!(
            (policy.user.as_str(), policy.warehouse.as_str()),
            ("SVC", "WH")
        );
        let (main, policy) = connections(env(None)).unwrap();
        assert_eq!(
            (main.role.as_str(), policy.role.as_str()),
            ("PLANNER", "PLANNER")
        );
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

    #[test]
    fn approve_refuses_every_table_when_one_has_a_policy_now() {
        let path = plan_file("refuse");
        let before = std::fs::read(&path).unwrap();
        let refused = runtime().block_on(approve(
            &["DB.S.B".into(), "DB.S.A".into()],
            &path,
            &revision_of(&before),
            &SourceId("acct".into()),
            async |table: &TableRef| protected_a(table),
        ));
        let after = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.unwrap_err().to_string().contains("DB.S.MP"));
        assert_eq!(before, after);
    }

    #[test]
    fn approve_records_tables_without_a_policy() {
        let path = plan_file("record");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        runtime()
            .block_on(approve(
                &["DB.S.B".into()],
                &path,
                &revision,
                &SourceId("acct".into()),
                async |table: &TableRef| protected_a(table),
            ))
            .unwrap();
        let plan = read_plan(&path).unwrap();
        let mut lock = path.clone().into_os_string();
        lock.push(".lock");
        let lock_left = PathBuf::from(lock).exists();
        std::fs::remove_file(&path).unwrap();
        assert!(plan.tables[1].approved.is_some());
        assert!(plan.tables[0].approved.is_none());
        assert!(!lock_left);
    }

    #[test]
    fn approve_refuses_a_plan_replaced_since_its_revision_was_reviewed() {
        let path = plan_file("replaced");
        let reviewed = std::fs::read(&path).unwrap();
        let reviewed_revision: String = Sha256::digest(&reviewed)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let mut replacement: serde_json::Value = serde_json::from_slice(&reviewed).unwrap();
        replacement["tables"][0]["created_on"] = "replacement".into();
        std::fs::write(&path, serde_json::to_vec(&replacement).unwrap()).unwrap();
        let replaced = std::fs::read(&path).unwrap();
        let refused = runtime().block_on(approve(
            &["DB.S.A".into()],
            &path,
            &reviewed_revision,
            &SourceId("acct".into()),
            async |_: &TableRef| Policy::None,
        ));
        let after = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.is_err());
        assert_eq!(after, replaced);
    }

    #[test]
    fn approve_names_tables_the_way_snowflake_resolves_them() {
        let path = plan_file("typed");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        runtime()
            .block_on(approve(
                &["db.s.b".into()],
                &path,
                &revision,
                &SourceId("acct".into()),
                async |_: &TableRef| Policy::None,
            ))
            .unwrap();
        let plan = read_plan(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(plan.tables[1].approved.is_some());
    }

    #[test]
    fn approve_refuses_a_plan_for_another_account() {
        let path = plan_file("account");
        let bytes = std::fs::read(&path).unwrap();
        let refused = runtime().block_on(approve(
            &["DB.S.A".into()],
            &path,
            &revision_of(&bytes),
            &SourceId("OTHER".into()),
            async |_: &TableRef| Policy::None,
        ));
        let after = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.unwrap_err().to_string().contains("account OTHER"));
        assert_eq!(after, bytes);
    }

    #[test]
    fn approve_refuses_while_another_update_holds_the_lock() {
        let path = plan_file("locked");
        let bytes = std::fs::read(&path).unwrap();
        let mut lock = path.clone().into_os_string();
        lock.push(".lock");
        std::fs::write(&lock, "").unwrap();
        let refused = runtime().block_on(approve(
            &["DB.S.A".into()],
            &path,
            &revision_of(&bytes),
            &SourceId("acct".into()),
            async |_: &TableRef| Policy::None,
        ));
        let after = std::fs::read(&path).unwrap();
        let lock_kept = PathBuf::from(&lock).exists();
        std::fs::remove_file(&lock).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.unwrap_err().to_string().contains(".lock exists"));
        assert_eq!(after, bytes);
        assert!(lock_kept);
    }

    #[test]
    fn plan_needs_a_positive_credit_price_and_approve_needs_tables() {
        assert!(matches!(
            parse(&args("plan --credit-price 4.05 --days 3 --include DB.S.T --plan p.json"), &mut Vec::new()),
            Some(Command::Plan { days: 3, ref include, .. }) if include == &["DB.S.T"]
        ));
        for bad in [
            "plan",
            "plan --credit-price 0",
            "plan --credit-price 2 --days 0",
            "plan --credit-price 2 DB.S.T",
            "approve",
            "approve --days 3 DB.S.T",
            "approve DB.S.T",
            "approve --revision DB.S.T",
            "mirror DB.S.T",
        ] {
            assert!(parse(&args(bad), &mut Vec::new()).is_none(), "{bad}");
        }
        assert!(matches!(
            parse(&args("approve --revision 0f DB.S.A DB.S.B"), &mut Vec::new()),
            Some(Command::Approve { ref tables, ref revision, .. })
                if tables.len() == 2 && revision == "0f"
        ));
    }

    #[test]
    fn the_flags_sent_are_the_options_parsed_not_their_values() {
        let mut flags = Vec::new();
        let parsed = parse(
            &args("plan --credit-price 1 --days 366 --plan --root"),
            &mut flags,
        );
        assert!(
            matches!(parsed, Some(Command::Plan { ref plan, .. }) if plan == Path::new("--root"))
        );
        assert_eq!(flags, ["credit_price", "days", "plan"]);
    }
}
