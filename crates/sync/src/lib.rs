use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use sha2::{Digest, Sha256};
use superheavy_core::policy::{LONGEST_POLL, PolicyState, TablePolicies};
use superheavy_core::selection::{
    CostModel, Decision, Family, Limits, Lists, Policy, STOP_RATIO, Selection, TableFacts,
    select_within,
};
use superheavy_core::{Ident, Ineligible, SourceId, TableRef};
use superheavy_snowflake::{
    Client, Connection, KeyPair, ListedTable, PolicyPoller, SnowflakeSource, SourceError, Stage,
    StageKind, Statements, UsageLog, connected_account, created_on_siblings, list_tables,
    live_policies, missing_policy_privileges, parse_table_name, read_policies, read_usage,
    table_name, warehouse_credits_per_hour,
};
use superheavy_store::S3Store;

#[cfg(test)]
mod adversarial;
mod auto;
mod changes;
mod classes;
mod plan;
mod policies;
mod run;
mod scope;
mod telemetry;

use plan::{Inputs, Plan};
use scope::Scope;
use superheavy_telemetry::{Event, SyncHeartbeat, Telemetry};

/// The full description of `superheavy sync` for --help.
pub const LONG_ABOUT: &str = "Plan, approve and run the copy of the Snowflake tables Superheavy serves.

plan reads the Snowflake account's access logs for the last <n> days (default 7), picks the
tables worth copying and writes them to the plan file (superheavy-plan.json by default). A
re-plan keeps the include and exclude lists, and the approvals of tables that were not
recreated and are still selected. plan and approve re-read the policies of each table they
select or approve, so a policy set since the access logs were last refreshed blocks it. approve
records the owner's approval of selected tables; nothing is mirrored until it is approved.

plan --scope <database|schema>... --max-usd-per-day <usd> limits the plan to the tables in those
databases and schemas instead: --exclude also takes a database or schema inside it, tables under
masking, projection or row access policies stay out unless --protected is given, and families are
picked only while the plan's sync cost stays within the daily cap. approve --revision <revision>
with no tables approves the scope and every table selected in it. A re-plan keeps the scope and its
approval; giving --scope again replaces the scope, and its approval holds only if nothing changed.

With an approved scope, run picks the copied tables itself. Every 6 hours it reads the last 7 days
of access logs again and copies a table in the scope once its reads save at least twice what its
copies cost. It stops copying a table once its reads save less than its copies cost, but not
within 24 hours of starting to copy it; a table a policy, an exclusion or the scope now keeps out
stops at once. Tables pinned with --include are always copied. When the copied tables would cost
more than the daily cap, the tables whose reads save the least per dollar of copying are dropped
first. A new table is served only once its first copy passes the same checks as every copy. To
stop copying a table, run first takes its copy out of service, so Snowflake answers its reads,
then stops polling it, and deletes its files at a re-plan at least an hour later. Each change is
a copy_add, copy_add_skipped, copy_evict, copy_evicted or copy_deleted event in <dir>/events.jsonl
with its reason and numbers, and <dir>/copied.json lists the copied tables. plan --root <dir> shows them and
what the next re-plan would change.
run mirrors the approved tables into <dir> until SIGTERM or SIGINT, and appends every poll,
copy, row-count check and commit to <dir>/events.jsonl. On a stop it sends no new statement,
abandons the poll and copy in flight, cancels the statements Snowflake is still running and logs
each one, and exits within 20 s, or SUPERHEAVY_STOP_WITHIN_SECONDS (2 to 600); a second signal
exits at once. A run started on the same <dir> resumes from its state. It polls every 60 s, or
every third of the tightest tolerance_seconds of an approved table in the plan file when that
is shorter (300 by default, at least 60), and lists the account for cloned siblings every
600 s; SUPERHEAVY_POLL_EVERY_SECONDS and SUPERHEAVY_CENSUS_EVERY_SECONDS set other whole numbers
of seconds from 1 to 86400. Each poll and listing runs metadata statements that count as
Snowflake cloud-services usage, so these intervals set the fixed cost of keeping the copy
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
run reads the policies of every approved table in that role every 300 s, on SNOWFLAKE_WAREHOUSE,
and stores them beside the copy: the columns masking and projection policies reach, policies
that keep a table live, and each row access policy with a hash of its body and the role names
of the tables the body reads, which the role needs SELECT on. A cycle that cannot prove the role
sees every policy marks every table's policies unknown. SUPERHEAVY_POLICY_EVERY_SECONDS sets
another whole number of seconds from 60 to 3600; a table whose policies were last read more than
two intervals and 30 s before goes to Snowflake. Right after each read, SNOWFLAKE_ROLE suspends
SNOWFLAKE_WAREHOUSE unless a copy round or another statement is running on it, which needs
OPERATE on the warehouse.

For each selected table the plan lists the other tables, live or dropped, with the same
created_on; tables created in the same millisecond count as well as tables cloned together. A
dropped one stops the table from being copied until it is purged, and so does a live one whose change
token equals the table's (a clone neither has written since) or cannot be read, until a write
separates the two. With any other live one, only a copy the table is written to during is refused
and retried. The list is read in the policy role and shows only the tables that role can see.
SNOWFLAKE_QUERY_TAG replaces the default query tag.

run also needs SNOWFLAKE_SCHEMA, the schema of the internal stage SYNC_STAGE that copies unload
to; run creates the stage when it is missing. Each copy round runs its unloads back to back and
then suspends SNOWFLAKE_WAREHOUSE when no statement runs or waits on it, so the warehouse bills
no idle time while the round writes the copy; without OPERATE on the warehouse, run says so
once in the event log and leaves it to its AUTO_SUSPEND.

With SUPERHEAVY_S3_BUCKET set, the copy is in S3 under SUPERHEAVY_S3_PREFIX, which must also be
set, read and written with the standard AWS credential chain; otherwise it is in <dir>/store.
Copies unload under superheavy/ in SYNC_STAGE, and run downloads each file into the copy, four at
a time, through a URL it signs when the download starts. It removes each unload from the stage
once its files are downloaded or its copy is abandoned, retries a removal that failed, and every
hour removes unloads under superheavy/ that are over a day old, such as those of a run that
stopped mid-copy.
This needs USAGE on SNOWFLAKE_DATABASE and SNOWFLAKE_SCHEMA and CREATE STAGE on the schema, or
READ and WRITE on an existing SYNC_STAGE. With SNOWFLAKE_STORAGE_INTEGRATION also set, copies
unload through an external stage on that integration straight into the bucket, and the
integration's role must be able to write to the prefix.

A table with change tracking on (ALTER TABLE ... SET CHANGE_TRACKING = TRUE, run by its owner)
and a retention time of at least a day is copied in full once; after that, when rows were only
inserted, each copy unloads just the inserted rows, read with the CHANGES clause between the
instant of the committed copy and a new one, and commits them as an Iceberg append on top of it.
A copy goes back to a full unload, and says why in a full_copy event, when the table was recreated
or swapped, its columns, change tracking or policies changed, the committed copy is older than the
retention time allows, any row was updated or deleted (including TRUNCATE), the table's row counts
at the two instants disagree with the copy and the inserted rows, or the last append did not
commit. Appends since the last full copy are rewritten by a full copy once they hold more than half
of the table's rows or 64 data files.

A Snowflake-managed Iceberg table whose files sit under the copy's own S3 bucket and prefix is
served in place instead of unloaded: each copy reads the metadata file Snowflake writes for the
table between two reads of its version, and commits it only when every file it names is in the
store, the snapshot has no delete files, its schema never changed and holds the table's columns in
the types Superheavy would write, and its row count matches. Otherwise, and for an Iceberg table
another catalog manages, one with a name mapping, one with a retention time of 0 days or one a
policy hides a column of, the table is judged ineligible and stays live. Reading the metadata file
location needs OWNERSHIP of the table, and SHOW ICEBERG TABLES needs SELECT on it.

A table under a row access policy whose body depends only on role context is served from one
copy per role class. SNOWFLAKE_SERVE_AS_ROLES lists, comma-separated and as Snowflake stores
their names, the roles whose sessions may read such tables from the copy, typically the role a
BI tool connects with. Granting each to SNOWFLAKE_USER gives sync that role's read access, so
list only roles meant for this; each also needs to write to the stage. run copies the table once
per class of these roles, under the first role of the class with no secondary roles, and
withdraws a class's copy once the policy, its mapping tables or the classes change. Without it,
or for any other role, such tables stay live. plan and approve read the same variable and accept a
policy-protected table only when Superheavy can copy it under its policies: no policy keeps it
live, a masking or projection policy leaves a column, and a row access policy is role-only and has
a serve-as role. Every other protected table stays blocked.

superheavy sync sends anonymous usage telemetry to tel.superheavy.dev: the command and the
names of its flags, durations, error kinds, and counts of tables and query shapes. run also sends
a heartbeat with its uptime and the number of approved tables when it starts, once a day and when
it stops, and keeps its anonymous install id in telemetry.toml in the root directory. It never
sends names, SQL, data or credentials; every field is listed at
https://superheavy.dev/docs/telemetry. superheavy telemetry disable, SUPERHEAVY_TELEMETRY=off or
DO_NOT_TRACK=1 turns it off, and it is off in CI. superheavy telemetry disable also stops a run
that is already running; the variables apply from the next start.";

const DEFAULT_PLAN: &str = "superheavy-plan.json";
const DEFAULT_DAYS: u32 = 7;
const PLAN_QUERY_TAG: &str = r#"{"app":"superheavy","purpose":"plan"}"#;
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
const CACHE_DWELL_SECONDS: u64 = 24 * 60 * 60;

/// The subcommands of `superheavy sync`.
#[derive(clap::Subcommand, Debug)]
pub enum Command {
    /// Pick the tables worth copying from the access logs and write them to the plan file
    Plan {
        /// Your price per credit in US dollars
        #[arg(id = "credit_price", long = "credit-price", value_name = "USD", value_parser = positive)]
        credit_price_usd: f64,
        /// Days of access logs to read
        #[arg(long, default_value_t = DEFAULT_DAYS, value_parser = clap::value_parser!(u32).range(1..))]
        days: u32,
        /// Copy this table whenever it is eligible, even when it does not pay for itself or would
        /// pass the daily cap
        #[arg(long, value_name = "TABLE")]
        include: Vec<String>,
        /// Never copy this table, or any table in this database or schema
        #[arg(long, value_name = "TABLE|SCHEMA")]
        exclude: Vec<String>,
        /// Let sync pick tables in this database or schema from the reads; replaces the scope
        #[arg(long = "scope", value_name = "DATABASE|SCHEMA")]
        scope: Vec<String>,
        /// Let the scope hold policy-protected tables when the copy can keep their policies
        #[arg(long, requires = "scope")]
        protected: bool,
        /// The most sync may spend on copies per day in the scope, in US dollars
        #[arg(id = "max_usd_per_day", long = "max-usd-per-day", value_name = "USD", value_parser = positive, requires = "scope")]
        max_usd_per_day: Option<f64>,
        /// The directory sync run keeps its copies in: also show which tables are copied and what
        /// the next re-plan would change
        #[arg(long, value_name = "DIR")]
        root: Option<PathBuf>,
        /// The plan file
        #[arg(long, value_name = "FILE", default_value = DEFAULT_PLAN)]
        plan: PathBuf,
    },
    /// Record the owner's approval of the plan's scope, or of selected tables, at a reviewed revision of the plan
    Approve {
        /// The revision of the plan that was reviewed, as plan and approve print it
        #[arg(long)]
        revision: String,
        /// The plan file
        #[arg(long, value_name = "FILE", default_value = DEFAULT_PLAN)]
        plan: PathBuf,
        /// The tables to approve, for a plan without a scope
        #[arg(value_name = "TABLE")]
        tables: Vec<String>,
    },
    /// Copy the approved tables into a directory until SIGTERM or SIGINT
    Run {
        /// The directory the copy and its event log live in
        #[arg(long, value_name = "DIR")]
        root: PathBuf,
        /// The plan file
        #[arg(long, value_name = "FILE", default_value = DEFAULT_PLAN)]
        plan: PathBuf,
    },
}

fn positive(value: &str) -> Result<f64, String> {
    value
        .parse::<f64>()
        .ok()
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| format!("{value} is not a positive number"))
}

/// Runs one `superheavy sync` subcommand to completion. A finished plan or approval leaves its
/// telemetry event in FINISHED; run sends its heartbeats through TELEMETRY.
pub fn run(
    command: Command,
    telemetry: &Telemetry,
    finished: &mut Option<Event>,
) -> Result<(), Box<dyn Error>> {
    match command {
        Command::Plan {
            credit_price_usd,
            days,
            include,
            exclude,
            scope,
            protected,
            max_usd_per_day,
            root,
            plan,
        } => runtime().block_on(plan_tables(
            credit_price_usd,
            days,
            &Asked {
                root,
                include,
                exclude,
                scope,
                protected,
                max_usd_per_day,
            },
            &plan,
            finished,
        )),
        Command::Approve {
            tables,
            plan,
            revision,
        } => runtime().block_on(approve_tables(&tables, &plan, &revision, finished)),
        Command::Run { plan, root } => {
            let runtime = runtime();
            let ran = runtime.block_on(run_daemon(&plan, &root, telemetry));
            runtime.shutdown_timeout(run::EXIT_MARGIN / 2);
            ran
        }
    }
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

struct PolicyCheck {
    client: Client,
    poller: PolicyPoller,
    account: SourceId,
    blind_spot: Option<String>,
    serve_as: Vec<Ident>,
}

impl PolicyCheck {
    async fn new(client: Client, account: SourceId) -> Self {
        Self {
            poller: PolicyPoller::new(client.clone(), account.clone(), POLICY_EVERY),
            blind_spot: policy_blind_spot(&client).await,
            serve_as: serve_as_roles(std::env::var("SNOWFLAKE_SERVE_AS_ROLES").ok()),
            client,
            account,
        }
    }

    async fn now(&self, table: &TableRef, created_on: Option<&str>) -> Policy {
        let read = match self.blind_spot {
            Some(_) => Ok(Vec::new()),
            None => live_policies(&self.client, &self.account, table).await,
        };
        let policy = policy_seen(self.blind_spot.as_deref(), read);
        let Policy::Protected(names) = policy else {
            return policy;
        };
        let read = self.poller.cycle(std::slice::from_ref(table)).await;
        enforced(
            names,
            read.ok().and_then(|states| states.into_iter().next()),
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

#[derive(Default)]
struct Asked {
    root: Option<PathBuf>,
    include: Vec<String>,
    exclude: Vec<String>,
    scope: Vec<String>,
    protected: bool,
    max_usd_per_day: Option<f64>,
}

async fn plan_tables(
    credit_price_usd: f64,
    days: u32,
    asked: &Asked,
    path: &Path,
    finished: &mut Option<Event>,
) -> Result<(), Box<dyn Error>> {
    plan_with(credit_price_usd, days, asked, path, finished, || {
        let warehouse = env("SNOWFLAKE_WAREHOUSE")?;
        let (client, policy_client) = connect(PLAN_QUERY_TAG)?;
        Ok((warehouse, client, policy_client))
    })
    .await
}

fn scope_asked(
    source: &SourceId,
    asked: &Asked,
    previous: Option<&Scope>,
) -> Result<(Option<Scope>, Vec<String>), String> {
    let mut containers = Vec::new();
    let mut tables = Vec::new();
    for name in &asked.exclude {
        if parse_table_name(source, name)
            .map_err(|e| format!("{name}: {e}"))?
            .path
            .len()
            < 3
        {
            containers.push(name.clone());
        } else {
            tables.push(name.clone());
        }
    }
    if asked.scope.is_empty() {
        if let Some(name) = containers.first() {
            return Err(format!(
                "{name} is a database or schema; excluding one changes the scope, so give the whole scope with --scope"
            ));
        }
        return Ok((previous.cloned(), tables));
    }
    let max_usd_per_day = asked
        .max_usd_per_day
        .ok_or("--scope needs --max-usd-per-day, the most sync may spend on copies per day")?;
    let mut scope = Scope::new(
        source,
        &asked.scope,
        &containers,
        asked.protected,
        max_usd_per_day,
    )?;
    if let Some(previous) = previous.filter(|p| p.same_bounds(&scope)) {
        scope.approved.clone_from(&previous.approved);
    }
    Ok((Some(scope), tables))
}

async fn plan_with(
    credit_price_usd: f64,
    days: u32,
    asked: &Asked,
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
    let (scope, excluded_tables) = scope_asked(
        &source,
        asked,
        previous.as_ref().and_then(|p| p.scope.as_ref()),
    )?;
    for (names, list) in [
        (&asked.include, &mut lists.include),
        (&excluded_tables, &mut lists.exclude),
    ] {
        for name in names {
            list.insert(parse_table_name(&source, name)?);
        }
    }

    let poll_interval = previous.as_ref().map_or(every.poll, |previous| {
        previous.poll_every_ignoring_refused(every.poll)
    });
    let reading = read_planning(
        &client,
        &warehouse,
        &source,
        credit_price_usd,
        u64::from(days) * 86_400,
        &lists,
        scope.as_ref(),
        &match &asked.root {
            Some(root) => auto::copied_tables(root, &source)?,
            None => BTreeSet::new(),
        },
        poll_interval,
    )
    .await?;
    let check = PolicyCheck::new(policy_client.clone(), source.clone()).await;
    let selection =
        select_reading(&reading, &lists, scope.as_ref(), &check, STOP_RATIO, true).await;
    let (usage, listed, model) = (&reading.usage, &reading.listed, &reading.model);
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
            model,
            sync_warehouse: &warehouse,
            lists: &lists,
            listed,
            siblings: &siblings,
            unattributed_queries: usage.unattributed_queries,
        },
    );
    plan.scope = scope;
    let dropped = previous
        .map(|previous| plan.carry_approvals(&previous))
        .unwrap_or_default();
    let revision = write_plan(path, &plan)?;
    *finished = Some(Event::SyncPlan(telemetry::plan_event(
        &selection, &plan, days,
    )));
    print!("{}", plan.summary(&dropped));
    if let (Some(root), Some(scope)) = (
        &asked.root,
        plan.scope.as_ref().filter(|s| s.approved.is_some()),
    ) {
        let keep = select_reading(
            &reading,
            &lists,
            Some(scope),
            &check,
            auto::KEEP_RATIO,
            false,
        )
        .await;
        let bytes = listed.iter().map(|(t, l)| (t.clone(), l.bytes)).collect();
        let proposal = auto::Proposal::from_selections(
            (usage.window.from.clone(), usage.window.to.clone()),
            credit_price_usd,
            scope.max_usd_per_day,
            &selection,
            &keep,
            &lists.include,
            &bytes,
            plan::describe_block,
        );
        let dwell = selecting(&|name| std::env::var(name).ok())?.dwell;
        print!("{}", auto::preview(root, &source, &proposal, dwell)?);
    }
    println!("Wrote {} at revision {revision}", path.display());
    Ok(())
}

struct Reading {
    usage: UsageLog,
    listed: BTreeMap<TableRef, ListedTable>,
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
    let listed = list_tables(client, &wanted).await?;
    let policies = read_policies(client).await;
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

async fn approve_tables(
    tables: &[String],
    path: &Path,
    revision: &str,
    finished: &mut Option<Event>,
) -> Result<(), Box<dyn Error>> {
    let (client, policy_client) = connect(PLAN_QUERY_TAG)?;
    let account = connected_account(&client).await?;
    let check = PolicyCheck::new(policy_client, account.clone()).await;
    approve(
        tables,
        path,
        revision,
        &account,
        async |table, created_on| check.now(table, Some(created_on)).await,
    )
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
    mut live: impl AsyncFnMut(&TableRef, &str) -> Policy,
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
    let tables = match (tables.is_empty(), plan.scope.is_some()) {
        (true, true) => plan.approve_scope(&at, revision)?,
        (true, false) => {
            return Err(format!(
                "{} has no scope; name the tables to approve",
                path.display()
            )
            .into());
        }
        (false, true) => {
            return Err(format!(
                "{} has a scope; approve the scope with superheavy sync approve --revision {revision}",
                path.display()
            )
            .into());
        }
        (false, false) => {
            let tables = tables
                .iter()
                .map(|name| parse_table_name(&source, name).map(|table| table_name(&table)))
                .collect::<Result<Vec<_>, _>>()?;
            plan.approve(&tables, &at, revision)?;
            tables
        }
    };
    for name in &tables {
        let created_on = plan
            .tables
            .iter()
            .find(|t| &t.table == name)
            .and_then(|t| t.created_on.as_deref())
            .ok_or_else(|| format!("{name} has no recorded identity"))?;
        match live(&parse_table_name(&source, name)?, created_on).await {
            Policy::None | Policy::Enforced(_) => {}
            Policy::Protected(policies) => {
                return Err(format!("{name} is protected by {}", policies.join(", ")).into());
            }
            Policy::Unreadable(e) => {
                return Err(format!("the policies on {name} could not be read: {e}").into());
            }
        }
    }
    let revision = write_plan(path, &plan)?;
    if let Some(scope) = &plan.scope {
        println!("approved the scope {} at {at}", scope.describe());
    }
    for table in &tables {
        println!("approved {table} at {at}");
    }
    println!("{} is now at revision {revision}", path.display());
    Ok(())
}

async fn run_daemon(path: &Path, root: &Path, telemetry: &Telemetry) -> Result<(), Box<dyn Error>> {
    let every = intervals(&|name: &str| std::env::var(name))?;
    let stop_within = stop_within(&|name: &str| std::env::var(name))?;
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
        every.policy,
        stop_within,
        run::shutdown_or_exit,
        |beat| telemetry.send(&[Event::SyncHeartbeat(beat)]),
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "each argument is one outside dependency that tests replace"
)]
async fn daemon<S: Future<Output = ()>>(
    path: &Path,
    root: &Path,
    var: impl Fn(&str) -> Option<String>,
    connect: impl FnOnce() -> Result<(Client, Client), Box<dyn Error>>,
    timing: run::Timing,
    census_every: Duration,
    policy_every: Duration,
    stop_within: Duration,
    stop: impl FnOnce() -> std::io::Result<S>,
    heartbeat: impl Fn(SyncHeartbeat),
) -> Result<(), Box<dyn Error>> {
    let plan = read_plan(path)?;
    let approved = plan.approved()?;
    let scope = plan.scope.clone().filter(|s| s.approved.is_some());
    let selecting = selecting(&var)?;
    let timing = run::Timing {
        poll_every: plan.poll_every(timing.poll_every)?,
        ..timing
    };
    let (client, policy_client) = connect()?;
    let statements = Statements::default();
    let (client, policy_client) = (
        client.tracked_by(&statements),
        policy_client.tracked_by(&statements),
    );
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
    let replanner = match scope {
        Some(scope) => Some(Replanner {
            client: client.clone(),
            policy_client: policy_client.clone(),
            warehouse: required("SNOWFLAKE_WAREHOUSE")?,
            lists: plan.lists(&account)?,
            source: account.clone(),
            credit_price_usd: plan.cost_model.credit_price_usd,
            scope,
            window: selecting.window,
            poll_interval: timing.poll_every,
        }),
        None if approved.is_empty() => {
            return Err(
                "the plan approves no tables; approve some with superheavy sync approve".into(),
            );
        }
        None => None,
    };
    let selector = replanner.map(|replanner| run::Selector {
        every: selecting.every,
        dwell: selecting.dwell,
        delete_delay: selecting.every.max(MIN_DELETE_DELAY),
        replan: async move |copied| replanner.propose(&copied).await.map_err(|e| e.to_string()),
    });
    let poller = PolicyPoller::new(policy_client.clone(), account.clone(), policy_every);
    let census_client = var("SNOWFLAKE_POLICY_ROLE").map(|_| policy_client);
    let serving = classes::Serving {
        policies: Some(poller),
        serve_as: serve_as_roles(var("SNOWFLAKE_SERVE_AS_ROLES")),
        warehouse: var("SNOWFLAKE_WAREHOUSE")
            .map(|name| classes::Warehouse::new(client.clone(), name)),
    };
    let stop = run::Stop {
        signal: stop()?,
        statements,
        within: stop_within,
    };
    let tables = approved.len() as u64;
    let source_id = account.clone();
    let mirror = async move {
        match s3 {
            Some((store, _)) => {
                let source = |store| {
                    daemon_source(store, client, census_client, account, stage, census_every)
                };
                run::run_selecting(
                    root, source_id, approved, store, source, serving, timing, stop, selector,
                )
                .await
            }
            None => {
                let store = run::directory_store(root)?;
                let source = |store| {
                    daemon_source(store, client, census_client, account, stage, census_every)
                };
                run::run_selecting(
                    root, source_id, approved, store, source, serving, timing, stop, selector,
                )
                .await
            }
        }
    };
    telemetry::with_heartbeats(tables, HEARTBEAT_EVERY, heartbeat, Box::pin(mirror)).await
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
        let check = PolicyCheck::new(self.policy_client.clone(), self.source.clone()).await;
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
            &bytes,
            plan::describe_block,
        ))
    }
}

#[derive(Debug, PartialEq)]
struct Selecting {
    every: Duration,
    dwell: Duration,
    window: Duration,
}

fn selecting(var: &impl Fn(&str) -> Option<String>) -> Result<Selecting, String> {
    let env = |name: &str| var(name).ok_or(std::env::VarError::NotPresent);
    let within = |name: &str, default: u64, range: std::ops::RangeInclusive<u64>| {
        whole_seconds(&env, name, default, range)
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

fn serve_as_roles(list: Option<String>) -> Vec<Ident> {
    list.iter()
        .flat_map(|list| list.split(','))
        .map(str::trim)
        .filter(|role| !role.is_empty())
        .map(|role| Ident(role.to_string()))
        .collect()
}

async fn s3_mirror(
    var: &impl Fn(&str) -> Option<String>,
) -> Result<Option<(S3Store, StageKind)>, Box<dyn Error>> {
    let Some(bucket) = var("SUPERHEAVY_S3_BUCKET") else {
        return Ok(None);
    };
    let required = |name: &str| var(name).ok_or_else(|| format!("{name} is not set"));
    let store = S3Store::new(&bucket, &required("SUPERHEAVY_S3_PREFIX")?).await?;
    let kind = match var("SNOWFLAKE_STORAGE_INTEGRATION") {
        Some(integration) => StageKind::External {
            url: store.url(),
            integration: Ident(integration),
        },
        None => StageKind::Internal,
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
        .with_policy_states()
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
    use std::collections::BTreeMap;
    use superheavy_core::policy::{Classification, ReadPolicies, RowAccess};
    use superheavy_core::selection::{Block, Selected};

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

    async fn fake_clients() -> (Client, Client) {
        use superheavy_snowflake::Rows;

        let (client, _) = superheavy_snowflake::fake::fake_account(|sql| {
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
        (client, policy_client)
    }

    async fn plan_asked(path: &Path, asked: &Asked) -> Result<(), Box<dyn Error>> {
        let (client, policy_client) = fake_clients().await;
        plan_with(1.0, 1, asked, path, &mut None, || {
            Ok(("W".into(), client, policy_client))
        })
        .await
    }

    #[tokio::test]
    async fn a_replan_keeps_an_approved_scope_until_it_is_given_differently() {
        let path = plan_file("replan-scope");
        let scoped = Asked {
            scope: vec!["DB".into()],
            max_usd_per_day: Some(5.0),
            ..Asked::default()
        };
        plan_asked(&path, &scoped).await.unwrap();
        let revision = revision_of(&std::fs::read(&path).unwrap());
        approve(
            &[],
            &path,
            &revision,
            &SourceId("ACCT".into()),
            async |_: &TableRef, _: &str| Policy::None,
        )
        .await
        .unwrap();
        plan_asked(&path, &Asked::default()).await.unwrap();
        let kept = read_plan(&path).unwrap().scope.unwrap();
        plan_asked(
            &path,
            &Asked {
                max_usd_per_day: Some(9.0),
                ..scoped
            },
        )
        .await
        .unwrap();
        let changed = read_plan(&path).unwrap().scope.unwrap();
        let refused = plan_asked(
            &path,
            &Asked {
                exclude: vec!["DB.PII".into()],
                ..Asked::default()
            },
        )
        .await;
        std::fs::remove_file(&path).unwrap();
        assert_eq!(kept.include, ["DB"]);
        assert_eq!(kept.approved.unwrap().revision, revision);
        assert_eq!(changed.max_usd_per_day, 9.0);
        assert!(changed.approved.is_none());
        assert!(refused.is_err());
    }

    #[tokio::test]
    async fn replanning_with_the_suggested_exclude_recovers_from_a_refused_tolerance() {
        let path = plan_file("exclude-recovery");
        let mut plan = read_plan(&path).unwrap();
        plan.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        plan.tables[0].tolerance_seconds = 0;
        write_plan(&path, &plan).unwrap();

        let (client, policy_client) = fake_clients().await;
        let result = plan_with(
            1.0,
            1,
            &Asked {
                exclude: vec!["DB.S.A".into()],
                ..Asked::default()
            },
            &path,
            &mut None,
            || Ok(("W".into(), client, policy_client)),
        )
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
            Duration::from_secs(300),
            Duration::from_secs(20),
            || -> std::io::Result<std::future::Pending<()>> { panic!("started") },
            |_| panic!("heartbeat"),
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
    }

    #[tokio::test]
    async fn an_s3_bucket_without_a_storage_integration_unloads_through_the_internal_stage() {
        let var = |name: &str| match name {
            "SUPERHEAVY_S3_BUCKET" => Some("bucket".into()),
            "SUPERHEAVY_S3_PREFIX" => Some("mirrors/sync-run".into()),
            _ => None,
        };
        let (store, kind) = s3_mirror(&var).await.unwrap().unwrap();
        assert_eq!(store.url(), "s3://bucket/mirrors/sync-run/");
        assert_eq!(kind, StageKind::Internal);
        assert_eq!(stage_name(&kind), "SYNC_STAGE");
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
            async |table: &TableRef, _: &str| protected_a(table),
        ));
        let after = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.unwrap_err().to_string().contains("DB.S.MP"));
        assert_eq!(before, after);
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

    fn option_a_plan(name: &str, serve_as: &[Ident]) -> (Selection, PathBuf) {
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
        let selection = runtime().block_on(select_checked(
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
        ));
        let listed: BTreeMap<TableRef, superheavy_snowflake::ListedTable> = OPTION_A
            .map(|name| {
                (
                    t(name),
                    superheavy_snowflake::ListedTable {
                        table: t(name),
                        created_on: CREATED_ON.into(),
                        rows: 10,
                        bytes: 1_000,
                        retention_days: 1,
                        ineligible: Vec::new(),
                    },
                )
            })
            .into();
        let plan = plan::build(
            &selection,
            &Inputs {
                generated_at: "2026-12-06T00:00:00Z".into(),
                source: &SourceId("acct".into()),
                window: &superheavy_snowflake::Window {
                    from: "f".into(),
                    to: "t".into(),
                    days: 1,
                },
                model: &model,
                sync_warehouse: "WH",
                lists: &lists,
                listed: &listed,
                siblings: &Ok(Default::default()),
                unattributed_queries: 0,
            },
        );
        let path = std::env::temp_dir().join(format!(
            "superheavy-sync-{}-{name}.json",
            std::process::id()
        ));
        write_plan(&path, &plan).unwrap();
        (selection, path)
    }

    #[test]
    fn tables_the_mirror_copies_under_their_policies_are_planned_and_approved() {
        let serve_as = [Ident("BI_READER".into())];
        let (selection, path) = option_a_plan("option-a", &serve_as);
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
        let revision = revision_of(&std::fs::read(&path).unwrap());
        let approved = runtime().block_on(approve(
            &["DB.S.MASKED".into(), "DB.S.FILTERED".into()],
            &path,
            &revision,
            &SourceId("acct".into()),
            async |table: &TableRef, created_on: &str| {
                enforced(
                    policy_names(table),
                    Some(read_now(table)),
                    table,
                    Some(created_on),
                    &serve_as,
                )
            },
        ));
        let plan = read_plan(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        approved.unwrap();
        let approved: Vec<&str> = plan
            .tables
            .iter()
            .filter(|t| t.approved.is_some())
            .map(|t| t.table.as_str())
            .collect();
        assert_eq!(approved, ["DB.S.FILTERED", "DB.S.MASKED"]);
    }

    #[test]
    fn row_access_without_serve_as_roles_or_unknown_policies_stay_blocked_and_unapprovable() {
        let (selection, path) = option_a_plan("no-serve-as", &[]);
        let decision = |name: &str| selection.tables[&t(name)].decision.clone();
        assert_eq!(
            decision("DB.S.MASKED"),
            Decision::Selected(Selected::Included)
        );
        for name in ["DB.S.FILTERED", "DB.S.UNCLASSIFIED", "DB.S.UNKNOWN"] {
            assert!(matches!(decision(name), Decision::Blocked(_)), "{name}");
        }
        let before = std::fs::read(&path).unwrap();
        let revision = revision_of(&before);
        for name in ["DB.S.FILTERED", "DB.S.UNKNOWN"] {
            let refused = runtime().block_on(approve(
                &[name.into()],
                &path,
                &revision,
                &SourceId("acct".into()),
                async |_: &TableRef, _: &str| Policy::None,
            ));
            assert!(
                refused.unwrap_err().to_string().contains("is not selected"),
                "{name}"
            );
        }
        let serve_as = [Ident("BI_READER".into())];
        let (_, selected_path) = option_a_plan("selected-then-changed", &serve_as);
        let selected_before = std::fs::read(&selected_path).unwrap();
        let selected_revision = revision_of(&selected_before);
        for (name, serve_as, unknown) in [
            ("DB.S.FILTERED", &[][..], false),
            ("DB.S.MASKED", &serve_as[..], true),
        ] {
            let refused = runtime().block_on(approve(
                &[name.into()],
                &selected_path,
                &selected_revision,
                &SourceId("acct".into()),
                async |table: &TableRef, created_on: &str| {
                    let read = if unknown {
                        read_as(
                            table,
                            TablePolicies::Unknown {
                                reason: "the policy role lacks APPLY JOIN POLICY".into(),
                            },
                        )
                    } else {
                        read_now(table)
                    };
                    enforced(
                        policy_names(table),
                        Some(read),
                        table,
                        Some(created_on),
                        serve_as,
                    )
                },
            ));
            assert_eq!(
                refused.unwrap_err().to_string(),
                format!(
                    "{name} is protected by {}",
                    policy_names(&t(name)).join(", ")
                )
            );
        }
        let after = std::fs::read(&path).unwrap();
        let selected_after = std::fs::read(&selected_path).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(&selected_path).unwrap();
        assert_eq!(before, after);
        assert_eq!(selected_before, selected_after);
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
    fn approve_records_tables_without_a_policy() {
        let path = plan_file("record");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        runtime()
            .block_on(approve(
                &["DB.S.B".into()],
                &path,
                &revision,
                &SourceId("acct".into()),
                async |table: &TableRef, _: &str| protected_a(table),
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

    fn scoped_plan_file(name: &str) -> PathBuf {
        let path = plan_file(name);
        let mut plan = read_plan(&path).unwrap();
        plan.scope =
            Some(Scope::new(&SourceId("acct".into()), &["DB".into()], &[], false, 5.0).unwrap());
        write_plan(&path, &plan).unwrap();
        path
    }

    #[test]
    fn selection_re_plans_every_six_hours_over_seven_days_and_keeps_a_table_a_day_unless_set() {
        assert_eq!(
            selecting(&|_| None).unwrap(),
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
            let refused = selecting(&|n| (n == name).then(|| value.to_string()));
            assert!(refused.unwrap_err().contains(name));
        }
    }

    #[test]
    fn approving_a_scope_approves_it_with_every_selected_table_at_the_reviewed_revision() {
        let path = scoped_plan_file("scope-approve");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        runtime()
            .block_on(approve(
                &[],
                &path,
                &revision,
                &SourceId("acct".into()),
                async |_: &TableRef, _: &str| Policy::None,
            ))
            .unwrap();
        let plan = read_plan(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let approval = plan.scope.unwrap().approved.unwrap();
        assert_eq!(approval.revision, revision);
        assert!(plan.tables.iter().all(|t| t.approved.is_some()));
    }

    #[test]
    fn a_scope_is_approved_whole_and_tables_only_without_one() {
        let path = scoped_plan_file("scope-by-name");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        let by_name = runtime().block_on(approve(
            &["DB.S.A".into()],
            &path,
            &revision,
            &SourceId("acct".into()),
            async |_: &TableRef, _: &str| Policy::None,
        ));
        let protected = runtime().block_on(approve(
            &[],
            &path,
            &revision,
            &SourceId("acct".into()),
            async |table: &TableRef, _: &str| protected_a(table),
        ));
        let untouched = read_plan(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(by_name.is_err());
        assert!(protected.is_err());
        assert!(untouched.scope.unwrap().approved.is_none());
        assert!(untouched.tables.iter().all(|t| t.approved.is_none()));

        let path = plan_file("no-scope");
        let revision = revision_of(&std::fs::read(&path).unwrap());
        let nothing = runtime().block_on(approve(
            &[],
            &path,
            &revision,
            &SourceId("acct".into()),
            async |_: &TableRef, _: &str| Policy::None,
        ));
        std::fs::remove_file(&path).unwrap();
        assert!(nothing.is_err());
    }

    #[test]
    fn a_scope_needs_a_cap_and_keeps_its_approval_only_while_its_bounds_hold() {
        let source = SourceId("acct".into());
        let asked = |scope: &[&str], exclude: &[&str], cap: Option<f64>| Asked {
            scope: scope.iter().map(|s| s.to_string()).collect(),
            exclude: exclude.iter().map(|s| s.to_string()).collect(),
            max_usd_per_day: cap,
            ..Asked::default()
        };
        assert!(scope_asked(&source, &asked(&["DB"], &[], None), None).is_err());
        assert!(scope_asked(&source, &asked(&[], &["DB.PII"], None), None).is_err());
        assert!(scope_asked(&source, &asked(&["DB.S.T"], &[], Some(1.0)), None).is_err());

        let (scope, tables) = scope_asked(
            &source,
            &asked(&["db"], &["db.pii", "DB.S.T"], Some(5.0)),
            None,
        )
        .unwrap();
        let mut approved = scope.unwrap();
        assert_eq!(approved.include, ["DB"]);
        assert_eq!(approved.exclude, ["DB.PII"]);
        assert_eq!(tables, ["DB.S.T"]);
        approved.approved = Some(scope::ScopeApproval {
            at: "t".into(),
            revision: "r".into(),
        });

        let (kept, _) =
            scope_asked(&source, &asked(&[], &["DB.S.U"], None), Some(&approved)).unwrap();
        assert_eq!(kept.unwrap().approved, approved.approved);
        let (same, _) = scope_asked(
            &source,
            &asked(&["DB"], &["DB.PII"], Some(5.0)),
            Some(&approved),
        )
        .unwrap();
        assert_eq!(same.unwrap().approved, approved.approved);
        for (scope, exclude, cap) in [
            (&["DB", "DB2"][..], &["DB.PII"][..], 5.0),
            (&["DB"][..], &[][..], 5.0),
            (&["DB"][..], &["DB.PII"][..], 6.0),
        ] {
            let (changed, _) =
                scope_asked(&source, &asked(scope, exclude, Some(cap)), Some(&approved)).unwrap();
            assert!(
                changed.unwrap().approved.is_none(),
                "{scope:?} {exclude:?} {cap}"
            );
        }
        let mut protected = asked(&["DB"], &["DB.PII"], Some(5.0));
        protected.protected = true;
        let (changed, _) = scope_asked(&source, &protected, Some(&approved)).unwrap();
        assert!(changed.unwrap().approved.is_none());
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
            async |_: &TableRef, _: &str| Policy::None,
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
                async |_: &TableRef, _: &str| Policy::None,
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
            async |_: &TableRef, _: &str| Policy::None,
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
            async |_: &TableRef, _: &str| Policy::None,
        ));
        let after = std::fs::read(&path).unwrap();
        let lock_kept = PathBuf::from(&lock).exists();
        std::fs::remove_file(&lock).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(refused.unwrap_err().to_string().contains(".lock exists"));
        assert_eq!(after, bytes);
        assert!(lock_kept);
    }

    #[derive(clap::Parser)]
    struct Sync {
        #[command(subcommand)]
        command: Command,
    }

    fn parse(args: &[String]) -> Option<Command> {
        clap::Parser::try_parse_from(
            std::iter::once("sync".to_string()).chain(args.iter().cloned()),
        )
        .ok()
        .map(|sync: Sync| sync.command)
    }

    #[test]
    fn plan_needs_a_positive_credit_price_and_approve_needs_a_revision() {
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
            "approve DB.S.T",
            "approve --revision",
            "plan --credit-price 2 --protected",
            "plan --credit-price 2 --max-usd-per-day 5",
            "plan --credit-price 2 --scope DB --max-usd-per-day 0",
            "mirror DB.S.T",
        ] {
            assert!(parse(&args(bad)).is_none(), "{bad}");
        }
        assert!(matches!(
            parse(&args("approve --revision 0f DB.S.A DB.S.B")),
            Some(Command::Approve { ref tables, ref revision, .. })
                if tables.len() == 2 && revision == "0f"
        ));
        assert!(matches!(
            parse(&args("approve --revision 0f")),
            Some(Command::Approve { ref tables, .. }) if tables.is_empty()
        ));
        assert!(matches!(
            parse(&args("plan --credit-price 2 --scope DB --scope DB2.S --exclude DB.PII --protected --max-usd-per-day 5")),
            Some(Command::Plan { ref scope, ref exclude, protected: true, max_usd_per_day: Some(5.0), .. })
                if scope == &["DB", "DB2.S"] && exclude == &["DB.PII"]
        ));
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
        fn approve_refuses_every_regression_and_leaves_the_plan_untouched() {
            let serve_as = [Ident("BI_READER".into())];
            let (_, path) = option_a_plan("fail-closed", &serve_as);
            let before = std::fs::read(&path).unwrap();
            let revision = revision_of(&before);
            let regressions: Vec<(&str, Policy, &str)> = vec![
                (
                    "DB.S.MASKED",
                    Policy::Unreadable("cycle failed".into()),
                    "could not be read",
                ),
                ("DB.S.MASKED", Policy::Protected(names()), "is protected by"),
                (
                    "DB.S.FILTERED",
                    Policy::Protected(names()),
                    "is protected by",
                ),
                (
                    "DB.S.UNCLASSIFIED",
                    Policy::Enforced(names()),
                    "is not selected",
                ),
                ("DB.S.UNKNOWN", Policy::None, "is not selected"),
            ];
            for (bad, policy, message) in regressions {
                let refused = runtime().block_on(approve(
                    &["DB.S.MASKED".into(), "DB.S.FILTERED".into(), bad.into()],
                    &path,
                    &revision,
                    &SourceId("acct".into()),
                    async |table: &TableRef, _: &str| {
                        if *table == t(bad) {
                            policy.clone()
                        } else {
                            Policy::Enforced(names())
                        }
                    },
                ));
                let err = refused.unwrap_err().to_string();
                assert!(err.contains(message), "{bad}: {err}");
                assert_eq!(std::fs::read(&path).unwrap(), before, "{bad}");
            }
            for live in [
                read(
                    &["aggregation policy DB.GOV.A"],
                    &["ID", "SSN"],
                    &["SSN"],
                    None,
                ),
                read(&[], &["SSN"], &["SSN"], None),
            ] {
                let refused = runtime().block_on(approve(
                    &["DB.S.MASKED".into()],
                    &path,
                    &revision,
                    &SourceId("acct".into()),
                    async |table: &TableRef, created_on: &str| {
                        enforced(
                            names(),
                            Some(read_as(table, live.clone())),
                            table,
                            Some(created_on),
                            &serve_as,
                        )
                    },
                ));
                assert!(refused.unwrap_err().to_string().contains("is protected by"));
                assert_eq!(std::fs::read(&path).unwrap(), before);
            }
            std::fs::remove_file(&path).unwrap();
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
}
