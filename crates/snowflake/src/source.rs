use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, ObjectPath, ObjectStore, Observed, Poll, SourceAdapter,
    SourceId, SourceInstant, SourceVersion, StoreError, TableRef,
};

use crate::metadata::{self, ListedContainer, ShowColumn, TableFacts};
use crate::siblings::{self, Census, Container, ListedTable, Retention, Standing, Within};
use crate::stage::Landing;
use crate::{Client, Rows, Stage};

pub(crate) const TOKENS_PER_SELECT: usize = 100;
const SHOW_LIMIT: usize = 10_000;
pub(crate) const DOES_NOT_EXIST: [&str; 2] = ["002003", "002043"];
const SERVER_NOW: &str = "DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
/// How long Snowflake runs any statement that reads table versions before cancelling it, in whole
/// seconds.
const POLL_STATEMENT_LIMIT: Duration = Duration::from_secs(120);

#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    #[error(transparent)]
    Snowflake(#[from] crate::Error),
    #[error("{0:?} is not a database.schema.table in this source")]
    Path(TableRef),
    #[error("unexpected Snowflake result: {0}")]
    Unexpected(String),
    #[error("{table:?} is a {kind}, not a table, and is never mirrored")]
    NotATable { table: TableRef, kind: String },
    #[error("{0:?} changed during the copy in a way the copy cannot cover; copy it again")]
    ChangedDuringCopy(TableRef),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("{table:?} is not copied while its policies stand as they do: {reason}")]
    Policies { table: TableRef, reason: String },
    #[error("the roles in session of serve-as role {0:?} changed while it was copied")]
    ClassChanged(Ident),
    #[error(
        "QUOTED_IDENTIFIERS_IGNORE_CASE is TRUE for {user}, so quoted names that differ only in \
         case read as one table; run ALTER USER {user} SET QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE"
    )]
    IdentifiersIgnoreCase { user: String },
    #[error(
        "the sibling check every {every:?} must be shorter than the smallest freshness tolerance, \
         {tolerance:?}"
    )]
    SiblingCheckInterval {
        every: Duration,
        tolerance: Duration,
    },
    #[error(
        "{0:?} shares its created_on and change token with another table, live or dropped, so no \
         read tells their data apart; copy it again after either is written or dropped for good"
    )]
    SharedVersion(TableRef),
    #[error(
        "{listing} returned {SHOW_LIMIT} rows, the most one listing returns, so the census of \
         tables sharing a created_on is incomplete"
    )]
    IncompleteCensus { listing: String },
    /// SHOW DATABASES HISTORY or SHOW SCHEMAS HISTORY failed at every sibling check since
    /// `since`, nanoseconds since the Unix epoch on the source's clock. Until a check lists them,
    /// polls confirm no table and give up on every table from the last check that listed them, and
    /// no copy sends a warehouse statement, since the next check would give up on it again.
    #[error(
        "the account's databases and schemas could not be listed at any sibling check since \
         {since}, so no table is confirmed or copied until one can: {failure}"
    )]
    ContainersUnlisted { since: i64, failure: String },
    /// A statement on the connection given with [`SnowflakeSource::with_census_client`] failed.
    /// Snowflake's message can name that connection's role, so only its code is kept.
    #[error("the census connection could not {operation}: {failure}")]
    Census {
        operation: &'static str,
        failure: String,
    },
}

/// Polls run only metadata statements, which Snowflake answers without a warehouse. A full
/// copy unloads the table as Parquet to `stage` and moves the files into `store`.
///
/// Tables cloned together share created_on and change token, so their versions match and a
/// one-way SWAP between them is unseen. [`SnowflakeSource::check_siblings`] lists the account
/// on its own clock, and a poll confirms a table only within one interval after a check that
/// found no other table with the table's created_on and token. A table swapped with such a
/// sibling and the sibling dropped, both between the poll and the check of its cycle, is not
/// seen. A copy or an eligibility verdict checks the account before its opening read and after
/// its closing read, so a sibling cloned, dropped and purged from retention between those two
/// checks is not seen either. A time-travel read follows the table's name, so a swap with a
/// sibling that shares the table's created_on can move other data under the copy's read; such a
/// copy stages only if the change token is the same at its opening and closing reads.
///
/// SHOW TABLES HISTORY does not list the tables of a dropped schema or database, and UNDROP
/// brings them back, so a sibling can appear, be swapped in and be hidden again between two
/// checks. Each check also lists every database and schema, live or dropped. When that listing
/// shows an undrop since the check before, or cannot be read in full, every checked table is
/// lost since the check before; so is a table with a sibling the check before did not list with
/// the same created_on, change token and drop state, or that the check before did not see.
/// Polls report the loss until a copy of the table that started after the check commits.
///
/// SHOW TABLES HISTORY lists only the tables the connection's role can see, so a clone in a
/// database hidden from that role can be swapped in unseen. The checks need a role that can see
/// every database a swap could come from: give them the policy-reader role's connection with
/// [`SnowflakeSource::with_census_client`]. A narrower role leaves this window open.
pub struct SnowflakeSource<S> {
    pub(crate) client: Client,
    /// `client` with every statement limited to `poll_statement_limit`, for the statements that
    /// read table versions.
    pub(crate) poll_client: Client,
    poll_statement_limit: Duration,
    census_client: Option<Client>,
    source: SourceId,
    pub(crate) store: S,
    pub(crate) stage: Stage,
    pub(crate) http: reqwest::Client,
    pub(crate) sibling_check_every: Duration,
    pub(crate) census: Mutex<Option<Census>>,
    counts: Mutex<Counts>,
    pub(crate) policy_states: Option<Duration>,
    pub(crate) landings: Mutex<Vec<(Landing, bool)>>,
}

/// Row counts polls read after their token reads, each waiting for the next poll of its table.
/// A count read between two token reads that give the same version, of the same table by its
/// created_on and shape, is the table's count at that version: a write in between moves the
/// token, and a swap with a table of another created_on changes the created_on the later read
/// sees. A swap away and back between the two polls with a table sharing the created_on, a clone
/// sibling, can pair that table's count; the row-count guard then fires against a correct copy
/// and the table is copied again. Only a poll that started after the earlier one finished can
/// close the pair, as its token read must follow the count. A table may hold other data from the
/// moment a check raises its loss, so a poll that runs while the census holds a loss for the
/// table, raised, claimed by a copy or settled since the poll started, reads no count, and a
/// count pairs only under the loss generation it was stored at.
#[derive(Default)]
struct Counts {
    /// Polls finished so far.
    finished: u64,
    pending: HashMap<[Ident; 3], Pending>,
    /// Per table, how many times a check raised its loss or a copy settled it.
    losses: HashMap<[Ident; 3], u64>,
}

impl Counts {
    fn losses(&self, path: &[Ident; 3]) -> u64 {
        self.losses.get(path).copied().unwrap_or_default()
    }

    fn lose(&mut self, path: [Ident; 3]) {
        *self.losses.entry(path).or_default() += 1;
    }
}

struct Pending {
    version: SourceVersion,
    rows: u64,
    /// The value of `finished` once the poll that read the count finished.
    after: u64,
    /// The table's loss generation when the count was stored.
    losses: u64,
}

pub(crate) struct Observation {
    pub facts: TableFacts,
    pub token: String,
    pub at: SourceInstant,
    pub version: SourceVersion,
    pub counted: Option<u64>,
    pub confirms: bool,
    /// The table's policies when the source reads policy states, `None` otherwise.
    pub policies: Option<crate::protected::Policies>,
}

impl Observation {
    pub(crate) fn data_version(&self) -> SourceVersion {
        crate::protected::with_policies(self.facts.version(&self.token), self.policies.as_ref())
    }
}

impl<S> SnowflakeSource<S> {
    /// Reads the tables of `source`, whose paths are database, schema and table names.
    pub fn new(client: Client, source: SourceId, store: S, stage: Stage) -> Self {
        Self {
            poll_client: client.clone().with_statement_timeout(POLL_STATEMENT_LIMIT),
            poll_statement_limit: POLL_STATEMENT_LIMIT,
            client,
            census_client: None,
            source,
            store,
            stage,
            http: reqwest::Client::new(),
            sibling_check_every: Duration::from_secs(60),
            census: Mutex::new(None),
            counts: Mutex::default(),
            landings: Mutex::default(),
            policy_states: None,
        }
    }

    /// Reads the policy poller's state for each table from `store` and copies only the columns
    /// it leaves servable. A table whose state is missing, unknown, older than `max_age`, read
    /// for other columns than the table has now, or that a policy keeps live is not copied.
    /// The state is part of every version this source reports, so a policy change is a change
    /// to the table and its next copy follows the new state.
    pub fn with_policy_states(mut self, max_age: Duration) -> Self {
        self.policy_states = Some(max_age);
        self
    }

    /// Sets how often [`SnowflakeSource::check_siblings`] runs, 60 s unless set. Polls confirm
    /// only within one interval after a check, so it must be shorter than `smallest_tolerance`,
    /// the tightest freshness tolerance served from this source.
    pub fn check_siblings_every(
        mut self,
        every: Duration,
        smallest_tolerance: Duration,
    ) -> Result<Self, SourceError> {
        if every.is_zero() || every >= smallest_tolerance {
            return Err(SourceError::SiblingCheckInterval {
                every,
                tolerance: smallest_tolerance,
            });
        }
        self.sibling_check_every = every;
        Ok(self)
    }

    /// Has Snowflake cancel each statement that reads table versions after `seconds` instead of
    /// [`POLL_STATEMENT_LIMIT`], for tests that cannot wait that long.
    #[cfg(any(test, feature = "fake"))]
    pub fn with_poll_statement_limit(mut self, seconds: u64) -> Self {
        self.poll_statement_limit = Duration::from_secs(seconds);
        self.poll_client = self
            .client
            .clone()
            .with_statement_timeout(self.poll_statement_limit);
        self
    }

    /// Lists the account for sibling checks through `client` instead of the connection that
    /// reads the tables. A check that names a table with a lowercase letter fails while
    /// QUOTED_IDENTIFIERS_IGNORE_CASE is TRUE for `client`.
    pub fn with_census_client(mut self, client: Client) -> Self {
        self.census_client = Some(client);
        self
    }

    /// The interval at which [`SnowflakeSource::check_siblings`] must run.
    pub fn sibling_check_interval(&self) -> Duration {
        self.sibling_check_every
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub(crate) async fn observe(
        &self,
        tables: &[TableRef],
    ) -> Result<(SourceInstant, Vec<Option<Observation>>), SourceError> {
        let paths = tables
            .iter()
            .map(|table| self.path(table))
            .collect::<Result<Vec<_>, _>>()?;
        let check_case = !case_stable(paths.iter().flatten().copied());
        let requested_at = if check_case {
            tokio::try_join!(
                server_now(&self.poll_client),
                self.require_case_sensitive_identifiers()
            )?
            .0
        } else {
            server_now(&self.poll_client).await?
        };
        let mut schemas: BTreeMap<(&Ident, &Ident), BTreeSet<&Ident>> = BTreeMap::new();
        for table in tables {
            let [database, schema, name] = self.path(table)?;
            schemas.entry((database, schema)).or_default().insert(name);
        }
        let mut facts = self.read_facts(&schemas).await?;
        let present: Vec<[&Ident; 3]> = facts.keys().copied().collect();
        let mut tokens: HashMap<[&Ident; 3], (SourceInstant, String)> = HashMap::new();
        for batch in present.chunks(TOKENS_PER_SELECT) {
            let (batch, (at, read)) = match read_tokens(&self.poll_client, requested_at, batch)
                .await
            {
                Err(SourceError::Snowflake(crate::Error::Statement { code, .. }))
                    if DOES_NOT_EXIST.contains(&code.as_str()) =>
                {
                    let mut again: BTreeMap<(&Ident, &Ident), BTreeSet<&Ident>> = BTreeMap::new();
                    for [database, schema, name] in batch {
                        again.entry((*database, *schema)).or_default().insert(*name);
                    }
                    let listed = self.read_facts(&again).await?;
                    facts.retain(|path, _| !batch.contains(path) || listed.contains_key(path));
                    let remaining: Vec<[&Ident; 3]> = batch
                        .iter()
                        .copied()
                        .filter(|path| listed.contains_key(path))
                        .collect();
                    if remaining.is_empty() {
                        continue;
                    }
                    let read = read_tokens(&self.poll_client, requested_at, &remaining).await?;
                    (remaining, read)
                }
                read => (batch.to_vec(), read?),
            };
            tokens.extend(batch.into_iter().zip(read.into_iter().map(|t| (at, t))));
        }
        let facts_again = self.read_facts(&schemas).await?;
        let observed = {
            let census = self.census.lock().expect("census lock");
            tables
                .iter()
                .map(|table| {
                    let path = self.path(table).expect("checked above");
                    facts.get(&path).map(|facts| {
                        let (at, token) = tokens[&path].clone();
                        let standing = census.as_ref().map_or(Standing::Unchecked, |census| {
                            siblings::standing(
                                census,
                                &path.map(Clone::clone),
                                facts.table.created_on,
                                &token,
                            )
                        });
                        let version = match standing {
                            Standing::Collides => {
                                facts.version(&format!("{token}/{}", uuid::Uuid::new_v4()))
                            }
                            Standing::Clean | Standing::Unchecked => facts.version(&token),
                        };
                        let counted = facts_again
                            .get(&path)
                            .filter(|again| again.version(&token) == facts.version(&token))
                            .map(|again| again.table.rows);
                        let held = counted.is_some();
                        let confirms = held
                            && standing == Standing::Clean
                            && census.as_ref().is_some_and(|census| {
                                census.unlisted.is_none()
                                    && siblings::in_cycle(
                                        census,
                                        self.sibling_check_every,
                                        requested_at,
                                    )
                                    && siblings::in_cycle(census, self.sibling_check_every, at)
                            });
                        Observation {
                            facts: facts.clone(),
                            token,
                            at,
                            version,
                            counted,
                            confirms,
                            policies: None,
                        }
                    })
                })
                .collect::<Vec<_>>()
        };
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        Ok((requested_at, observed))
    }

    pub(crate) async fn verdict(
        &self,
        table: &TableRef,
        before: &Observation,
        reasons: Vec<Ineligible>,
    ) -> Result<CopyOutcome, SourceError>
    where
        S: ObjectStore + Sync,
    {
        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let after = observed.into_iter().next().flatten();
        let verdict = ineligible_verdict(
            table,
            before.data_version(),
            after.as_ref().map(Observation::data_version).as_ref(),
            reasons,
        )?;
        let after = after.expect("an Ineligible verdict saw the table again");
        self.require_unshared(table, &after).await?;
        Ok(verdict)
    }

    pub(crate) async fn require_unshared(
        &self,
        table: &TableRef,
        seen: &Observation,
    ) -> Result<bool, SourceError> {
        let path = self.path(table)?.map(Clone::clone);
        let census = self.sibling_census(std::slice::from_ref(&path)).await?;
        match siblings::standing(&census, &path, seen.facts.table.created_on, &seen.token) {
            Standing::Clean => Ok(siblings::shares_created_on(&census, &path)),
            Standing::Collides | Standing::Unchecked => {
                Err(SourceError::SharedVersion(table.clone()))
            }
        }
    }

    /// Checks the account for tables cloned together with any of `tables`. Polls confirm a
    /// table only within one interval after this check, so it must run on that clock. A check
    /// that lists the tables but not every database and schema still stores what it found, and
    /// returns [`SourceError::ContainersUnlisted`], or [`SourceError::IdentifiersIgnoreCase`]
    /// when the listing stopped because quoted names ignore case on the census connection.
    pub async fn check_siblings(&self, tables: &[TableRef]) -> Result<(), SourceError> {
        let paths: Vec<[Ident; 3]> = tables
            .iter()
            .map(|t| self.path(t).map(|p| p.map(Clone::clone)))
            .collect::<Result<_, _>>()?;
        let mut census = self.sibling_census(&paths).await?;
        let listing = account_containers(self.census_client(), async || {
            self.require_case_sensitive_census().await
        });
        let mut ignore_case = None;
        match self
            .on_census_client("list the account's databases and schemas", listing)
            .await
        {
            Ok(containers) => census.containers = Some(containers),
            Err(e) => {
                census.unlisted = Some((census.at, e.to_string()));
                if let SourceError::IdentifiersIgnoreCase { .. } = e {
                    ignore_case = Some(e);
                }
            }
        }
        let gone: Vec<Container> = {
            let stored = self.census.lock().expect("census lock");
            match (stored.as_ref(), &census.containers) {
                (Some(previous), Some(after)) => previous
                    .containers
                    .as_deref()
                    .map(|before| {
                        siblings::gone_after_listed_retention(before, after, previous.at)
                            .into_iter()
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default(),
                _ => Vec::new(),
            }
        };
        let retention = match &census.containers {
            Some(after) if !gone.is_empty() => self.read_retention(&gone, after).await,
            _ => Retention::default(),
        };
        let (raised, unlisted): (Vec<[Ident; 3]>, _) = {
            let mut stored = self.census.lock().expect("census lock");
            let previous = stored.take();
            if let (Some((since, _)), Some((first, _))) = (
                &mut census.unlisted,
                previous.as_ref().and_then(|p| p.unlisted.as_ref()),
            ) {
                *since = *first;
            }
            let unlisted = census.unlisted.clone();
            siblings::follow(previous, &mut census, &retention);
            let raised = census
                .lost
                .iter()
                .filter(|(_, lost)| lost.raised == census.generation)
                .map(|(path, _)| path.clone())
                .collect();
            *stored = Some(census);
            (raised, unlisted)
        };
        let mut counts = self.counts.lock().expect("counts lock");
        for path in raised {
            counts.lose(path);
        }
        match (ignore_case, unlisted) {
            (Some(e), _) => Err(e),
            (None, Some((since, failure))) => Err(SourceError::ContainersUnlisted {
                since: since.0,
                failure,
            }),
            (None, None) => Ok(()),
        }
    }

    /// Fails with the error of the last sibling check when it could not list every database
    /// and schema, so no copy spends warehouse time while it holds.
    pub fn require_containers_listed(&self) -> Result<(), SourceError> {
        let census = self.census.lock().expect("census lock");
        match census.as_ref().and_then(|c| c.unlisted.clone()) {
            Some((since, failure)) => Err(SourceError::ContainersUnlisted {
                since: since.0,
                failure,
            }),
            None => Ok(()),
        }
    }

    pub(crate) async fn sibling_census(&self, paths: &[[Ident; 3]]) -> Result<Census, SourceError> {
        let at = server_now(&self.client).await?;
        let census_client = self.census_client();
        let listing = "list the account's tables";
        let (listed, mut check_case) = match self
            .on_census_client(listing, account_listing(census_client))
            .await?
        {
            Some(listed) => (listed, false),
            None => {
                self.require_case_sensitive_census().await?;
                let listed = self
                    .on_census_client(listing, tables_by_schema(census_client))
                    .await?;
                (listed, true)
            }
        };
        let wanted = siblings::tokens_to_read(paths, &listed);
        if !check_case && !case_stable(wanted.iter().flatten()) {
            self.require_case_sensitive_census().await?;
            check_case = true;
        }
        let refs: Vec<[&Ident; 3]> = wanted.iter().map(|p| p.each_ref()).collect();
        let mut tokens = HashMap::new();
        for batch in refs.chunks(TOKENS_PER_SELECT) {
            let (_, read) = self
                .on_census_client("read change tokens", read_tokens(census_client, at, batch))
                .await?;
            tokens.extend(batch.iter().map(|p| p.map(Clone::clone)).zip(read));
        }
        if check_case {
            self.require_case_sensitive_census().await?;
        }
        Ok(siblings::census(at, paths, &listed, &tokens))
    }

    /// What SHOW PARAMETERS reports of the retention that bounds `gone`, each dropped container
    /// that `after` no longer lists: the account's for a database, and its live database's for
    /// a schema. A value it cannot read stays `None`, so the container counts as undropped.
    async fn read_retention(&self, gone: &[Container], after: &[Container]) -> Retention {
        let client = self.census_client();
        let mut retention = Retention::default();
        let account = async {
            let rows = client
                .query_rows(
                    "SHOW PARAMETERS LIKE '%DATA_RETENTION_TIME_IN_DAYS' IN ACCOUNT",
                    &[],
                )
                .await?;
            Ok::<_, SourceError>((
                retention_days(&rows, "MIN_DATA_RETENTION_TIME_IN_DAYS")?,
                retention_days(&rows, "DATA_RETENTION_TIME_IN_DAYS")?,
            ))
        };
        if let Ok((min, days)) = self
            .on_census_client("read the account's retention", account)
            .await
        {
            retention.min = Some(min);
            retention.account = Some(days);
        }
        let databases: BTreeMap<i64, &Ident> = gone
            .iter()
            .filter_map(|c| match c.within {
                Within::Database(database) => after
                    .iter()
                    .find(|d| {
                        d.within == Within::Account
                            && d.dropped_on.is_none()
                            && d.created_on == database
                    })
                    .map(|d| (database, &d.name)),
                _ => None,
            })
            .collect();
        let check_case = !case_stable(databases.values().copied());
        if check_case && self.require_case_sensitive_census().await.is_err() {
            return retention;
        }
        for (created_on, name) in databases {
            let read = async {
                let rows = client
                    .query_rows(
                        &format!(
                            "SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN DATABASE {}",
                            quote(name)
                        ),
                        &[],
                    )
                    .await?;
                retention_days(&rows, "DATA_RETENTION_TIME_IN_DAYS")
            };
            let days = self
                .on_census_client("read a database's retention", read)
                .await
                .ok();
            retention.databases.insert(created_on, days);
        }
        if check_case && self.require_case_sensitive_census().await.is_err() {
            retention.databases.clear();
        }
        retention
    }

    fn census_client(&self) -> &Client {
        self.census_client.as_ref().unwrap_or(&self.client)
    }

    async fn require_case_sensitive_census(&self) -> Result<(), SourceError> {
        self.on_census_client(
            "read its session parameters",
            case_sensitive_identifiers(self.census_client()),
        )
        .await
    }

    async fn on_census_client<T>(
        &self,
        operation: &'static str,
        read: impl Future<Output = Result<T, SourceError>>,
    ) -> Result<T, SourceError> {
        let read = read.await;
        match self.census_client {
            Some(_) => read.map_err(|e| withheld(operation, e)),
            None => read,
        }
    }

    pub(crate) fn path<'a>(&self, table: &'a TableRef) -> Result<[&'a Ident; 3], SourceError> {
        match table.path.as_slice() {
            [database, schema, name] if table.source == self.source => Ok([database, schema, name]),
            _ => Err(SourceError::Path(table.clone())),
        }
    }

    async fn read_facts<'a>(
        &self,
        schemas: &BTreeMap<(&'a Ident, &'a Ident), BTreeSet<&'a Ident>>,
    ) -> Result<HashMap<[&'a Ident; 3], TableFacts>, SourceError> {
        let mut facts = HashMap::new();
        for ((database, schema), names) in schemas {
            for table in self.read_schema(database, schema, names).await? {
                let name = names
                    .get(&table.table.name)
                    .expect("read_schema returns only requested tables");
                facts.insert([*database, *schema, *name], table);
            }
        }
        Ok(facts)
    }

    async fn read_schema(
        &self,
        database: &Ident,
        schema: &Ident,
        names: &BTreeSet<&Ident>,
    ) -> Result<Vec<TableFacts>, SourceError> {
        let qualified = format!("{}.{}", quote(database), quote(schema));
        let mut tables = Vec::new();
        let mut from = String::new();
        loop {
            let show = format!("SHOW TABLES IN SCHEMA {qualified} LIMIT {SHOW_LIMIT}{from}");
            let page = match self.poll_client.query_rows(&show, &[]).await {
                Err(crate::Error::Statement { code, .. })
                    if DOES_NOT_EXIST.contains(&code.as_str()) =>
                {
                    return Ok(Vec::new());
                }
                result => metadata::parse_show_tables(&result?).map_err(SourceError::Unexpected)?,
            };
            let full = page.len() >= SHOW_LIMIT;
            if let Some(last) = page.last() {
                from = format!(" FROM {}", literal(&last.name.0));
            }
            tables.extend(page.into_iter().filter(|t| names.contains(&t.name)));
            if !full {
                break;
            }
        }
        let mut columns: HashMap<Ident, Vec<ShowColumn>> = HashMap::new();
        let mut add = |result: Rows| -> Result<(), SourceError> {
            for column in metadata::parse_show_columns(&result).map_err(SourceError::Unexpected)? {
                columns
                    .entry(column.table.clone())
                    .or_default()
                    .push(column);
            }
            Ok(())
        };
        let in_table =
            |table: &Ident| format!("SHOW COLUMNS IN TABLE {qualified}.{}", quote(table));
        match tables.as_slice() {
            [] => {}
            [table] => add(self.show_columns(&in_table(&table.name)).await?)?,
            _ => {
                let all = self
                    .poll_client
                    .query_rows(&format!("SHOW COLUMNS IN SCHEMA {qualified}"), &[])
                    .await?;
                if all.rows.len() < SHOW_LIMIT {
                    add(all)?;
                } else {
                    for table in &tables {
                        add(self.show_columns(&in_table(&table.name)).await?)?;
                    }
                }
            }
        }
        tables
            .into_iter()
            .map(|table| match columns.remove(&table.name) {
                Some(columns) => Ok(TableFacts { table, columns }),
                None => Err(SourceError::Unexpected(format!(
                    "SHOW COLUMNS listed no columns for {}",
                    table.name.0
                ))),
            })
            .collect()
    }

    pub(crate) async fn view_kind(
        &self,
        [database, schema, name]: [&Ident; 3],
    ) -> Result<Option<String>, SourceError> {
        let show = format!(
            "SHOW VIEWS LIKE {} IN SCHEMA {}.{} LIMIT {SHOW_LIMIT}",
            literal(&name.0),
            quote(database),
            quote(schema)
        );
        match self.client.query_rows(&show, &[]).await {
            Err(crate::Error::Statement { code, .. })
                if DOES_NOT_EXIST.contains(&code.as_str()) =>
            {
                Ok(None)
            }
            result => metadata::parse_show_views(&result?, name).map_err(SourceError::Unexpected),
        }
    }

    pub(crate) async fn require_case_sensitive_identifiers(&self) -> Result<(), SourceError> {
        case_sensitive_identifiers(&self.poll_client).await
    }

    async fn show_columns(&self, sql: &str) -> Result<Rows, SourceError> {
        let result = self.poll_client.query_rows(sql, &[]).await?;
        if result.rows.len() >= SHOW_LIMIT {
            return Err(SourceError::Unexpected(format!(
                "{sql} returned {} rows, the most SHOW returns",
                result.rows.len()
            )));
        }
        Ok(result)
    }
}

/// Snowflake's QUOTED_IDENTIFIERS_IGNORE_CASE stores and resolves the letters of double-quoted
/// identifiers as uppercase, so it cannot change what a name without lowercase letters resolves
/// to (https://docs.snowflake.com/en/sql-reference/identifiers-syntax).
/// Only ASCII names are judged, since how it uppercases other letters is not documented.
pub(crate) fn case_stable<'a>(names: impl IntoIterator<Item = &'a Ident>) -> bool {
    names.into_iter().all(|name| {
        name.0
            .bytes()
            .all(|b| b.is_ascii() && !b.is_ascii_lowercase())
    })
}

fn withheld(operation: &'static str, error: SourceError) -> SourceError {
    let plain =
        |s: &str| (1..=8).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric());
    let failure = match &error {
        SourceError::Snowflake(crate::Error::Statement {
            code, sql_state, ..
        }) if plain(code) && plain(sql_state) => {
            format!("Snowflake error {code} (SQLSTATE {sql_state})")
        }
        SourceError::Snowflake(crate::Error::Statement { .. }) => "a Snowflake error".into(),
        SourceError::Snowflake(crate::Error::Response { status, .. }) => format!("HTTP {status}"),
        SourceError::Snowflake(crate::Error::Http(e)) => e.status().map_or_else(
            || "no HTTP response".into(),
            |s| format!("HTTP {}", s.as_u16()),
        ),
        SourceError::Unexpected(_) => "an unexpected result".into(),
        _ => return error,
    };
    SourceError::Census { operation, failure }
}

fn retention_days(rows: &Rows, key: &str) -> Result<i64, SourceError> {
    let value = metadata::parse_show_parameter(rows, key).map_err(SourceError::Unexpected)?;
    value
        .parse()
        .map_err(|_| SourceError::Unexpected(format!("{key} is {value:?}")))
}

async fn case_sensitive_identifiers(client: &Client) -> Result<(), SourceError> {
    let rows = client
        .query_rows(
            "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION",
            &[],
        )
        .await?;
    match metadata::parse_show_parameter(&rows, "QUOTED_IDENTIFIERS_IGNORE_CASE")
        .map_err(SourceError::Unexpected)?
        .as_str()
    {
        "false" => Ok(()),
        "true" => Err(SourceError::IdentifiersIgnoreCase {
            user: client.user().to_string(),
        }),
        other => Err(SourceError::Unexpected(format!(
            "QUOTED_IDENTIFIERS_IGNORE_CASE is {other:?}"
        ))),
    }
}

pub(crate) async fn server_now(client: &Client) -> Result<SourceInstant, SourceError> {
    let rows = client.query(&format!("SELECT {SERVER_NOW}"), &[]).await?;
    match rows.as_slice() {
        [row] => match row.as_slice() {
            [Some(nanos)] => nanos.parse().map(SourceInstant).ok(),
            _ => None,
        },
        _ => None,
    }
    .ok_or_else(|| SourceError::Unexpected(format!("CURRENT_TIMESTAMP returned {rows:?}")))
}

pub(crate) async fn read_tokens(
    client: &Client,
    requested_at: SourceInstant,
    tables: &[[&Ident; 3]],
) -> Result<(SourceInstant, Vec<String>), SourceError> {
    let names: Vec<String> = tables
        .iter()
        .map(|path| path.map(quote).join("."))
        .collect();
    let calls = std::iter::once(SERVER_NOW)
        .chain(std::iter::repeat_n(
            "SYSTEM$LAST_CHANGE_COMMIT_TIME(?)",
            names.len(),
        ))
        .collect::<Vec<_>>()
        .join(", ");
    let bindings: Vec<&str> = names.iter().map(String::as_str).collect();
    let rows = client.query(&format!("SELECT {calls}"), &bindings).await?;
    let (read_at, tokens) = match rows.as_slice() {
        [row] if row.len() == names.len() + 1 => (&row[0], &row[1..]),
        _ => {
            return Err(SourceError::Unexpected(format!(
                "change token SELECT for {} tables returned {rows:?}",
                names.len()
            )));
        }
    };
    let read_at = match read_at.as_deref().and_then(|t| t.parse().ok()) {
        Some(read_at) if SourceInstant(read_at) >= requested_at => SourceInstant(read_at),
        read_at => {
            return Err(SourceError::Unexpected(format!(
                "change tokens read at {read_at:?}, before the instant {requested_at:?} read ahead of them"
            )));
        }
    };
    let tokens = tokens
        .iter()
        .zip(&names)
        .map(|(token, name)| match token {
            Some(t) if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) => Ok(t.clone()),
            other => Err(SourceError::Unexpected(format!(
                "change token of {name} is {other:?}"
            ))),
        })
        .collect::<Result<_, _>>()?;
    Ok((read_at, tokens))
}

pub(crate) async fn account_tables(client: &Client) -> Result<Vec<ListedTable>, SourceError> {
    match account_listing(client).await? {
        Some(listed) => Ok(listed),
        None => tables_by_schema(client).await,
    }
}

async fn account_listing(client: &Client) -> Result<Option<Vec<ListedTable>>, SourceError> {
    let all = client
        .query_rows(
            &format!("SHOW TABLES HISTORY IN ACCOUNT LIMIT {SHOW_LIMIT}"),
            &[],
        )
        .await?;
    if all.rows.len() >= SHOW_LIMIT {
        return Ok(None);
    }
    metadata::parse_show_tables_history(&all)
        .map(Some)
        .map_err(SourceError::Unexpected)
}

async fn tables_by_schema(client: &Client) -> Result<Vec<ListedTable>, SourceError> {
    let parse =
        |rows: &Rows| metadata::parse_show_tables_history(rows).map_err(SourceError::Unexpected);
    let schemas = client
        .query_rows(&format!("SHOW SCHEMAS IN ACCOUNT LIMIT {SHOW_LIMIT}"), &[])
        .await?;
    let schemas = metadata::parse_show_schemas(&schemas).map_err(SourceError::Unexpected)?;
    if schemas.len() >= SHOW_LIMIT {
        return Err(SourceError::IncompleteCensus {
            listing: "SHOW SCHEMAS IN ACCOUNT".into(),
        });
    }
    let mut tables = Vec::new();
    for [database, schema] in schemas {
        let qualified = format!("{}.{}", quote(&database), quote(&schema));
        let mut from = String::new();
        loop {
            let show =
                format!("SHOW TABLES HISTORY IN SCHEMA {qualified} LIMIT {SHOW_LIMIT}{from}");
            let mut page = match client.query_rows(&show, &[]).await {
                Err(crate::Error::Statement { code, .. })
                    if DOES_NOT_EXIST.contains(&code.as_str()) =>
                {
                    break;
                }
                result => parse(&result?)?,
            };
            if page.len() < SHOW_LIMIT {
                tables.extend(page);
                break;
            }
            let last = page.last().expect("a full page").path[2].clone();
            page.retain(|t| t.path[2] != last);
            tables.extend(page);
            let pattern = ["\\", "_", "%"]
                .iter()
                .fold(last.0.clone(), |p, c| p.replace(c, &format!("\\{c}")));
            let like = format!(
                "SHOW TABLES HISTORY LIKE {} IN SCHEMA {qualified} LIMIT {SHOW_LIMIT}",
                literal(&pattern)
            );
            let named = parse(&client.query_rows(&like, &[]).await?)?;
            if named.len() >= SHOW_LIMIT {
                return Err(SourceError::IncompleteCensus { listing: like });
            }
            tables.extend(named.into_iter().filter(|t| t.path[2] == last));
            from = format!(" FROM {}", literal(&last.0));
        }
    }
    Ok(tables)
}

/// Every database and schema the role sees in the account, live or dropped inside retention.
/// The schemas of a dropped database are not listed. SHOW SCHEMAS HISTORY IN ACCOUNT cannot
/// page across databases, so when one page cannot hold the account it is read again database by
/// database.
pub(crate) async fn account_containers(
    client: &Client,
    check_case: impl AsyncFn() -> Result<(), SourceError>,
) -> Result<Vec<Container>, SourceError> {
    let databases = history_by_name(client, "DATABASES", "").await?;
    let live: HashMap<&Ident, i64> = databases
        .iter()
        .filter(|d| d.dropped_on.is_none())
        .map(|d| (&d.name, d.created_on))
        .collect();
    let account = client
        .query_rows(
            &format!("SHOW SCHEMAS HISTORY IN ACCOUNT LIMIT {SHOW_LIMIT}"),
            &[],
        )
        .await?;
    let schemas = if account.rows.len() < SHOW_LIMIT {
        metadata::parse_show_containers_history(&account).map_err(SourceError::Unexpected)?
    } else {
        let checked = !case_stable(live.keys().copied());
        if checked {
            check_case().await?;
        }
        let mut schemas = Vec::new();
        for database in live.keys() {
            let scope = format!(" IN DATABASE {}", quote(database));
            schemas.extend(history_by_name(client, "SCHEMAS", &scope).await?);
        }
        if checked {
            check_case().await?;
        }
        schemas
    };
    let schemas = schemas.iter().map(|s| Container {
        within: match s.database.as_ref().and_then(|d| live.get(d)) {
            Some(database) => Within::Database(*database),
            None => Within::UnlistedDatabase,
        },
        name: s.name.clone(),
        created_on: s.created_on,
        dropped_on: s.dropped_on,
        retention_days: s.retention_days,
    });
    Ok(databases
        .iter()
        .map(|d| Container {
            within: Within::Account,
            name: d.name.clone(),
            created_on: d.created_on,
            dropped_on: d.dropped_on,
            retention_days: d.retention_days,
        })
        .chain(schemas)
        .collect())
}

/// Every row of SHOW `kind` HISTORY`scope`, paged by name. A page can end between generations of
/// one name, so every full page is cut before its last name and that name is listed on its own
/// with LIKE, which ignores case.
async fn history_by_name(
    client: &Client,
    kind: &str,
    scope: &str,
) -> Result<Vec<ListedContainer>, SourceError> {
    let parse = |rows: &Rows| {
        metadata::parse_show_containers_history(rows).map_err(SourceError::Unexpected)
    };
    let mut listed = Vec::new();
    let mut after: Option<Ident> = None;
    loop {
        let from = after
            .as_ref()
            .map_or(String::new(), |name| format!(" FROM {}", literal(&name.0)));
        let show = format!("SHOW {kind} HISTORY{scope} LIMIT {SHOW_LIMIT}{from}");
        let mut page = parse(&client.query_rows(&show, &[]).await?)?;
        let full = page.len() >= SHOW_LIMIT;
        page.retain(|c| Some(&c.name) != after.as_ref());
        if !full {
            listed.extend(page);
            return Ok(listed);
        }
        let last = page.last().expect("a full page").name.clone();
        page.retain(|c| c.name != last);
        listed.extend(page);
        let pattern = ["\\", "_", "%"]
            .iter()
            .fold(last.0.clone(), |p, c| p.replace(c, &format!("\\{c}")));
        let like = format!(
            "SHOW {kind} HISTORY LIKE {}{scope} LIMIT {SHOW_LIMIT}",
            literal(&pattern)
        );
        let named = parse(&client.query_rows(&like, &[]).await?)?;
        if named.len() >= SHOW_LIMIT {
            return Err(SourceError::IncompleteCensus { listing: like });
        }
        listed.extend(named.into_iter().filter(|c| c.name == last));
        after = Some(last);
    }
}

/// Another table that SHOW TABLES HISTORY lists with a table's created_on: live, or dropped and
/// still inside retention, so it can be undropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedOnSibling {
    pub table: TableRef,
    pub dropped: bool,
    /// Whether every copy of the table is refused with [`SourceError::SharedVersion`] while
    /// this sibling exists: it is dropped, its change token equals the table's, or a token could
    /// not be read. Otherwise only a copy the table is written to during is refused.
    pub refuses_every_copy: bool,
}

impl CreatedOnSibling {
    /// The sibling's name and what it does to copies of the table, worded for its owner.
    pub fn consequence(&self) -> String {
        let name = crate::table_name(&self.table);
        if self.dropped {
            format!(
                "{name} (dropped): this table will not mirror until the dropped table is purged"
            )
        } else if self.refuses_every_copy {
            format!("{name}: this table will not mirror until a write separates it from {name}")
        } else {
            format!("{name}: a copy written to during its run is refused and retried")
        }
    }
}

/// For each of `tables` that is live, every other table the account lists with its
/// created_on, judged against the table's change token as the adapter's sibling check judges
/// it. Tables cloned together share created_on, and so do tables created in the same
/// millisecond. SHOW TABLES HISTORY lists only what `client`'s role can see.
pub async fn created_on_siblings(
    client: &Client,
    tables: &BTreeSet<TableRef>,
) -> Result<BTreeMap<TableRef, Vec<CreatedOnSibling>>, SourceError> {
    let at = server_now(client).await?;
    let listed = account_tables(client).await?;
    let paths: Vec<[Ident; 3]> = tables
        .iter()
        .filter_map(|t| t.path.clone().try_into().ok())
        .collect();
    let wanted = siblings::tokens_to_read(&paths, &listed);
    let refs: Vec<[&Ident; 3]> = wanted.iter().map(|p| p.each_ref()).collect();
    let mut tokens = HashMap::new();
    for batch in refs.chunks(TOKENS_PER_SELECT) {
        if let Ok((_, read)) = read_tokens(client, at, batch).await {
            tokens.extend(batch.iter().map(|p| p.map(Clone::clone)).zip(read));
        }
    }
    let mut siblings = BTreeMap::new();
    for table in tables {
        let Some(created_on) = listed
            .iter()
            .find(|t| !t.dropped && t.path[..] == table.path[..])
            .map(|t| t.created_on)
        else {
            continue;
        };
        let token = listed
            .iter()
            .find(|t| t.path[..] == table.path[..])
            .and_then(|t| tokens.get(&t.path));
        let others: Vec<CreatedOnSibling> = listed
            .iter()
            .filter(|t| t.created_on == created_on && (t.dropped || t.path[..] != table.path[..]))
            .map(|t| CreatedOnSibling {
                table: TableRef {
                    source: table.source.clone(),
                    path: t.path.to_vec(),
                },
                dropped: t.dropped,
                refuses_every_copy: t.dropped
                    || token.is_none()
                    || tokens.get(&t.path).is_none_or(|other| Some(other) == token),
            })
            .collect();
        if !others.is_empty() {
            siblings.insert(table.clone(), others);
        }
    }
    Ok(siblings)
}

impl<S: ObjectStore + Send + Sync> SourceAdapter for SnowflakeSource<S> {
    type Error = SourceError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, SourceError> {
        let paths: Vec<[Ident; 3]> = tables
            .iter()
            .map(|table| self.path(table).map(|path| path.map(Clone::clone)))
            .collect::<Result<_, _>>()?;
        let (started, losses): (u64, Vec<u64>) = {
            let counts = self.counts.lock().expect("counts lock");
            (
                counts.finished,
                paths.iter().map(|path| counts.losses(path)).collect(),
            )
        };
        let (requested_at, observed) = Box::pin(self.observe_policies(tables)).await?;
        let (lost, outstanding): (Vec<Option<SourceInstant>>, Vec<bool>) = {
            let census = self.census.lock().expect("census lock");
            paths
                .iter()
                .map(|path| match census.as_ref() {
                    Some(census) => (
                        siblings::lost_since(census, path),
                        census.lost.contains_key(path),
                    ),
                    None => (None, false),
                })
                .unzip()
        };
        let mut counts = self.counts.lock().expect("counts lock");
        let held: Vec<Option<u64>> = paths
            .iter()
            .zip(losses.into_iter().zip(outstanding))
            .map(|(path, (losses, outstanding))| {
                let now = counts.losses(path);
                (!outstanding && losses == now).then_some(now)
            })
            .collect();
        let rows: Vec<Option<u64>> = paths
            .iter()
            .zip(&observed)
            .zip(&held)
            .map(|((path, observation), held)| {
                let losses = (*held)?;
                let o = observation.as_ref().filter(|o| o.counted.is_some())?;
                let earlier = counts.pending.get(path)?;
                (earlier.after <= started
                    && earlier.version == o.version
                    && earlier.losses == losses)
                    .then_some(earlier.rows)
            })
            .collect();
        counts.finished += 1;
        let finished = counts.finished;
        Ok(tables
            .iter()
            .zip(paths)
            .zip(observed.into_iter().zip(rows).zip(lost).zip(held))
            .map(
                |((table, path), (((observation, rows), lost_since), held))| {
                    counts.pending.remove(&path);
                    let Some(o) = observation else {
                        return Poll {
                            table: table.clone(),
                            requested_at,
                            observed_at: requested_at,
                            confirms: false,
                            observed: Observed::Missing,
                            lost_since,
                        };
                    };
                    if let (Some(rows), Some(losses)) = (o.counted, held) {
                        counts.pending.insert(
                            path,
                            Pending {
                                version: o.version.clone(),
                                rows,
                                after: finished,
                                losses,
                            },
                        );
                    }
                    Poll {
                        table: table.clone(),
                        requested_at,
                        observed_at: o.at,
                        confirms: o.confirms,
                        observed: Observed::Present {
                            version: o.version,
                            rows,
                        },
                        lost_since,
                    }
                },
            )
            .collect())
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        self.copy(table, staging).await
    }

    fn poll_statement_limit(&self) -> Option<Duration> {
        Some(self.poll_statement_limit)
    }

    /// A committed copy settles the loss it carried in [`StagedCopy::lost_since`]; after any
    /// other end polls report the loss again.
    fn copy_ended(&self, table: &TableRef, committed: bool) {
        let Ok(path) = self.path(table) else {
            return;
        };
        let path = path.map(Clone::clone);
        let settled = match self.census.lock().expect("census lock").as_mut() {
            Some(census) => {
                let settled = census.lost.contains_key(&path);
                siblings::settle(census, &path, committed);
                settled
            }
            None => false,
        };
        if settled {
            self.counts.lock().expect("counts lock").lose(path);
        }
    }

    /// Downloads into the store the files that copies staged on an internal stage since the
    /// last round, and removes from the stage what every attempt unloaded there. Before this, a
    /// staged copy's files on an internal stage are not in the store.
    async fn round_staged(&self) {
        let landings = std::mem::take(&mut *self.landings.lock().expect("landings lock"));
        for (landing, keep) in landings {
            let _ = self
                .stage
                .land(&self.client, &self.http, &self.store, landing, keep)
                .await;
        }
    }
}

fn ineligible_verdict(
    table: &TableRef,
    before: SourceVersion,
    after: Option<&SourceVersion>,
    reasons: Vec<Ineligible>,
) -> Result<CopyOutcome, SourceError> {
    if after != Some(&before) {
        return Err(SourceError::ChangedDuringCopy(table.clone()));
    }
    Ok(CopyOutcome::Ineligible {
        version: before,
        reasons,
    })
}

pub(crate) fn quote(ident: &Ident) -> String {
    format!("\"{}\"", ident.0.replace('"', "\"\""))
}

pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

#[cfg(test)]
mod tests {
    mod adversarial;
    mod role_classes_adversarial;
    use super::*;
    use superheavy_core::{
        Catalog, FileCatalog, IcebergLocation, MirrorTable, PollRecord, Sighting, SnapshotId,
        TableState, Watermark,
    };

    #[test]
    fn a_verdict_binds_only_to_a_version_read_again_after_judging() {
        let table = TableRef {
            source: SourceId("s".into()),
            path: vec![Ident("T".into())],
        };
        let reasons = vec![Ineligible::Precision {
            column: Ident("TS".into()),
            detail: "1 value".into(),
        }];
        let a = SourceVersion::new(b"a".to_vec());
        let b = SourceVersion::new(b"b".to_vec());
        assert_eq!(
            ineligible_verdict(&table, a.clone(), Some(&a), reasons.clone()).unwrap(),
            CopyOutcome::Ineligible {
                version: a.clone(),
                reasons: reasons.clone(),
            }
        );
        for after in [Some(&b), None] {
            assert!(matches!(
                ineligible_verdict(&table, a.clone(), after, reasons.clone()),
                Err(SourceError::ChangedDuringCopy(t)) if t == table
            ));
        }
    }

    fn recorded(json: &str) -> Rows {
        let json: serde_json::Value = serde_json::from_str(json).unwrap();
        Rows {
            columns: serde_json::from_value(json["columns"].clone()).unwrap(),
            rows: serde_json::from_value(json["rows"].clone()).unwrap(),
        }
    }

    fn rows(columns: &[&str], rows: &[&[&str]]) -> Rows {
        Rows {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| Some(v.to_string())).collect())
                .collect(),
        }
    }

    struct Account {
        schema_tables: Result<Rows, String>,
        account_tables: Rows,
        /// The account listing once the flag is set.
        later_account_tables: Option<(std::sync::Arc<std::sync::atomic::AtomicBool>, Rows)>,
        ignore_case: Vec<&'static str>,
        token_clock: fn(i64) -> i64,
        token: fn(&str) -> &'static str,
        recreated_after_first_read: bool,
        column_added_after_first_read: bool,
        /// Columns of table A after X, each of X's type.
        more_columns_of_a: &'static [&'static str],
        /// IS_ROLE_IN_SESSION(tested) in a session whose current role is `current`, before and
        /// after the first COPY INTO.
        in_session: fn(current: &str, tested: &str, after_copy: bool) -> bool,
        /// IS_DATABASE_ROLE_IN_SESSION(tested) in a session whose current role is `current`
        /// and whose current database is `database`.
        in_database_session: fn(current: &str, database: &str, tested: &str) -> bool,
        resolve_role: fn(&str) -> String,
        /// The row count SHOW TABLES reports from its second read on.
        rows_after_first_read: Option<&'static str>,
        /// The change token every token read reports from the second on.
        token_after_first_read: Option<&'static str>,
        containers: Containers,
        parameters: Parameters,
    }

    /// What SHOW PARAMETERS LIKE '%DATA_RETENTION_TIME_IN_DAYS' IN ACCOUNT answers, and what
    /// SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN DATABASE answers for each named
    /// database. Any other database does not exist.
    #[derive(Clone)]
    struct Parameters {
        account: Result<Rows, String>,
        databases: Vec<(&'static str, Result<Rows, String>)>,
    }

    /// SHOW PARAMETERS rows of (key, value, level).
    fn parameters(listed: &[(&str, &str, &str)]) -> Rows {
        rows(
            &["key", "value", "default", "level", "description", "type"],
            &listed
                .iter()
                .map(|&(key, value, level)| [key, value, "", level, "", "NUMBER"])
                .collect::<Vec<_>>()
                .iter()
                .map(|r| r.as_slice())
                .collect::<Vec<_>>(),
        )
    }

    /// Retention as an account with no settings of its own reports it.
    fn default_parameters() -> Parameters {
        Parameters {
            account: Ok(parameters(&[
                ("DATA_RETENTION_TIME_IN_DAYS", "1", ""),
                ("MIN_DATA_RETENTION_TIME_IN_DAYS", "0", ""),
            ])),
            databases: vec![(
                "SUPERHEAVY_TEST",
                Ok(parameters(&[("DATA_RETENTION_TIME_IN_DAYS", "1", "")])),
            )],
        }
    }

    /// What SHOW DATABASES HISTORY and SHOW SCHEMAS HISTORY IN ACCOUNT answer, as (databases,
    /// schemas), changed by a test between checks.
    type Containers = std::sync::Arc<std::sync::Mutex<Listing>>;

    type Listing = (Result<Rows, String>, Result<Rows, String>);

    /// SHOW DATABASES HISTORY rows of (name, created_on, dropped_on).
    fn databases(listed: &[(&str, &str, Option<&str>)]) -> Rows {
        Rows {
            columns: ["created_on", "name", "dropped_on", "retention_time"]
                .map(str::to_owned)
                .to_vec(),
            rows: listed
                .iter()
                .map(|(name, created, dropped)| {
                    vec![
                        Some(created.to_string()),
                        Some(name.to_string()),
                        dropped.map(str::to_owned),
                        Some("1".into()),
                    ]
                })
                .collect(),
        }
    }

    /// SHOW SCHEMAS HISTORY rows of (database, name, created_on, dropped_on).
    fn schemas(listed: &[(&str, &str, &str, Option<&str>)]) -> Rows {
        Rows {
            columns: [
                "created_on",
                "name",
                "database_name",
                "dropped_on",
                "retention_time",
            ]
            .map(str::to_owned)
            .to_vec(),
            rows: listed
                .iter()
                .map(|(database, name, created, dropped)| {
                    vec![
                        Some(created.to_string()),
                        Some(name.to_string()),
                        Some(database.to_string()),
                        dropped.map(str::to_owned),
                        Some("1".into()),
                    ]
                })
                .collect(),
        }
    }

    fn with_dropped_on(mut rows: Rows) -> Rows {
        rows.columns.push("dropped_on".into());
        for row in &mut rows.rows {
            row.push(None);
        }
        rows
    }

    impl Default for Account {
        fn default() -> Self {
            Self {
                schema_tables: Ok(recorded(include_str!(
                    "../tests/recorded/show_tables_kinds.json"
                ))),
                account_tables: with_dropped_on(recorded(include_str!(
                    "../tests/recorded/show_tables_kinds.json"
                ))),
                later_account_tables: None,
                ignore_case: Vec::new(),
                token_clock: |now| now,
                token: |_| "7",
                recreated_after_first_read: false,
                column_added_after_first_read: false,
                more_columns_of_a: &[],
                in_session: |_, _, _| false,
                in_database_session: |_, _, _| false,
                resolve_role: str::to_owned,
                containers: std::sync::Arc::new(std::sync::Mutex::new((
                    Ok(databases(&[("SUPERHEAVY_TEST", "0.000000001", None)])),
                    Ok(schemas(&[(
                        "SUPERHEAVY_TEST",
                        "M2_ADAPTER",
                        "0.000000001",
                        None,
                    )])),
                ))),
                rows_after_first_read: None,
                token_after_first_read: None,
                parameters: default_parameters(),
            }
        }
    }

    const CLOCK: &str = "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";
    const CASE: &str = "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION";

    async fn source(
        account: Account,
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
    ) {
        let (source, requests, _) =
            source_before(account, |_| Box::pin(std::future::ready(()))).await;
        (source, requests)
    }

    async fn source_before(
        account: Account,
        before: impl Fn(String) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>>
        + Send
        + Sync
        + 'static,
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
        crate::fake::Timeouts,
    ) {
        let clock = std::sync::atomic::AtomicI64::new(1_000);
        let ignore_case = std::sync::Mutex::new(account.ignore_case);
        let schema_reads = std::sync::atomic::AtomicUsize::new(0);
        let column_reads = std::sync::atomic::AtomicUsize::new(0);
        let token_reads = std::sync::atomic::AtomicUsize::new(0);
        let current_role = std::sync::Mutex::new("R".to_string());
        let current_database = std::sync::Mutex::new(None::<String>);
        let copied = std::sync::atomic::AtomicBool::new(false);
        let (client, requests, timeouts) = crate::fake::fake_account_before(
            move |sql| {
                Ok(if sql == CLOCK {
                    let now = clock.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    rows(&["NOW"], &[&[&now.to_string()]])
                } else if sql == CASE {
                    let mut values = ignore_case.lock().unwrap();
                    let value = if values.is_empty() {
                        "false"
                    } else {
                        values.remove(0)
                    };
                    rows(
                        &["key", "value"],
                        &[&["QUOTED_IDENTIFIERS_IGNORE_CASE", value]],
                    )
                } else if sql.starts_with("SHOW TABLES IN SCHEMA") {
                    let mut tables = account.schema_tables.clone()?;
                    let reads = schema_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if account.recreated_after_first_read && reads > 0 {
                        let created_on = tables.columns.iter().position(|c| c == "created_on");
                        for row in &mut tables.rows {
                            row[created_on.unwrap()] = Some("1.000".into());
                        }
                    }
                    if let Some(count) = account.rows_after_first_read.filter(|_| reads > 0) {
                        let column = tables.columns.iter().position(|c| c == "rows").unwrap();
                        for row in &mut tables.rows {
                            row[column] = Some(count.into());
                        }
                    }
                    tables
                } else if sql.starts_with("SHOW TABLES HISTORY IN SCHEMA") {
                    with_dropped_on(account.schema_tables.clone()?)
                } else if sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000" {
                    match &account.later_account_tables {
                        Some((switched, later))
                            if switched.load(std::sync::atomic::Ordering::SeqCst) =>
                        {
                            later.clone()
                        }
                        _ => account.account_tables.clone(),
                    }
                } else if sql == "SHOW SCHEMAS IN ACCOUNT LIMIT 10000" {
                    rows(
                        &["database_name", "name"],
                        &[&["SUPERHEAVY_TEST", "M2_ADAPTER"]],
                    )
                } else if sql.starts_with("SHOW DATABASES HISTORY") {
                    account.containers.lock().unwrap().0.clone()?
                } else if sql.starts_with("SHOW SCHEMAS HISTORY IN DATABASE") {
                    schemas(&[])
                } else if sql == "SHOW SCHEMAS HISTORY IN ACCOUNT LIMIT 10000" {
                    account.containers.lock().unwrap().1.clone()?
                } else if sql == "SHOW PARAMETERS LIKE '%DATA_RETENTION_TIME_IN_DAYS' IN ACCOUNT" {
                    account.parameters.account.clone()?
                } else if let Some(database) = sql
                    .strip_prefix("SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN DATABASE ")
                {
                    account
                        .parameters
                        .databases
                        .iter()
                        .find(|(name, _)| database == format!("\"{name}\""))
                        .map_or_else(
                            || Err(format!("002003: Database {database} does not exist")),
                            |(_, rows)| rows.clone(),
                        )?
                } else if sql.starts_with("SHOW COLUMNS IN TABLE") {
                    let mut columns =
                        recorded(include_str!("../tests/recorded/show_columns_kinds.json"));
                    let reads = column_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let added = account.column_added_after_first_read && reads > 0;
                    for (table, column) in [
                        ("A", "X"),
                        ("B", "X"),
                        ("CASE_T", "a"),
                        ("CASE_T", "A"),
                        ("LOWER_T", "x"),
                    ]
                    .into_iter()
                    .chain(added.then_some(("A", "Y")))
                    .chain(account.more_columns_of_a.iter().map(|c| ("A", *c)))
                    {
                        let mut row = columns.rows[0].clone();
                        row[0] = Some(table.into());
                        row[2] = Some(column.into());
                        columns.rows.push(row);
                    }
                    columns
                } else if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                    let read_at =
                        (account.token_clock)(clock.load(std::sync::atomic::Ordering::SeqCst));
                    let reads = token_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut row = vec![read_at.to_string()];
                    row.extend(calls.split(", ").map(|call| {
                        account
                            .token_after_first_read
                            .filter(|_| reads > 0)
                            .unwrap_or_else(|| (account.token)(call))
                            .to_string()
                    }));
                    let row: Vec<&str> = row.iter().map(String::as_str).collect();
                    rows(&["NOW"], &[&row])
                } else if sql.starts_with("ALTER SESSION SET") || sql.starts_with("REMOVE @") {
                    rows(&["status"], &[])
                } else if sql.starts_with("COPY INTO") {
                    copied.store(true, std::sync::atomic::Ordering::SeqCst);
                    rows(&["FILE_NAME", "FILE_SIZE", "ROW_COUNT"], &[])
                } else if let Some(role) = sql.strip_prefix("USE ROLE ") {
                    *current_role.lock().unwrap() = (account.resolve_role)(role.trim_matches('"'));
                    rows(&["status"], &[])
                } else if sql == "USE SECONDARY ROLES NONE" {
                    rows(&["status"], &[])
                } else if let Some(database) = sql.strip_prefix("USE DATABASE ") {
                    *current_database.lock().unwrap() =
                        Some(database.trim_matches('"').to_string());
                    rows(&["status"], &[])
                } else if let Some(tests) = sql.strip_prefix("SELECT CURRENT_ROLE()") {
                    let current = current_role.lock().unwrap().clone();
                    let after_copy = copied.load(std::sync::atomic::Ordering::SeqCst);
                    let (tests, database_tests) = tests
                        .split_once(", CURRENT_DATABASE()")
                        .map_or((tests, None), |(r, d)| (r, Some(d)));
                    let mut row = vec![Some(current.clone())];
                    for tested in tests.split("IS_ROLE_IN_SESSION('").skip(1) {
                        let tested = tested.split('\'').next().unwrap();
                        row.push(Some(
                            (account.in_session)(&current, tested, after_copy).to_string(),
                        ));
                    }
                    if let Some(database_tests) = database_tests {
                        let database = current_database.lock().unwrap().clone();
                        row.push(database.clone());
                        for tested in database_tests
                            .split("IS_DATABASE_ROLE_IN_SESSION('")
                            .skip(1)
                        {
                            let tested = tested.split('\'').next().unwrap();
                            let held = database.as_deref().is_some_and(|database| {
                                (account.in_database_session)(&current, database, tested)
                            });
                            row.push(Some(held.to_string()));
                        }
                    }
                    Rows {
                        columns: vec!["CURRENT_ROLE()".to_string()],
                        rows: vec![row],
                    }
                } else {
                    panic!("unexpected statement {sql}")
                })
            },
            before,
        )
        .await;
        let source = SnowflakeSource::new(
            client,
            SourceId("s".into()),
            superheavy_store::MemoryStore::default(),
            Stage {
                database: Ident("D".into()),
                schema: Ident("S".into()),
                name: Ident("STAGE".into()),
                kind: crate::StageKind::Internal,
            },
        );
        (source, requests, timeouts)
    }

    fn table(schema: &str, name: &str) -> TableRef {
        TableRef {
            source: SourceId("s".into()),
            path: ["SUPERHEAVY_TEST", schema, name]
                .map(|p| Ident(p.into()))
                .to_vec(),
        }
    }

    fn in_lowercase_database(name: &str) -> TableRef {
        TableRef {
            source: SourceId("s".into()),
            path: ["superheavy_test", "M2_ADAPTER", name]
                .map(|p| Ident(p.into()))
                .to_vec(),
        }
    }

    #[tokio::test]
    async fn a_poll_reports_the_server_instant_read_before_its_first_read() {
        let (source, requests) = source(Account::default()).await;
        let polls = source
            .poll(&[in_lowercase_database("P_KINDS")])
            .await
            .unwrap();
        assert_eq!(polls[0].requested_at, SourceInstant(1_000));
        assert!(matches!(polls[0].observed, Observed::Present { .. }));
        let requests = requests.lock().unwrap();
        let mut opening = requests[..2].to_vec();
        opening.sort();
        assert_eq!(opening, [CLOCK, CASE], "{requests:?}");
        assert!(
            requests[2..]
                .iter()
                .any(|r| r.starts_with("SHOW TABLES IN SCHEMA"))
        );
        let tokens = requests
            .iter()
            .position(|r| r.starts_with(&format!("{CLOCK}, SYSTEM$LAST_CHANGE_COMMIT_TIME(")))
            .unwrap();
        assert!(
            requests[tokens + 1..]
                .iter()
                .any(|r| r.starts_with("SHOW TABLES IN SCHEMA")),
            "the facts are read again after the tokens"
        );
        assert_eq!(requests.last().map(String::as_str), Some(CASE));
    }

    #[tokio::test]
    async fn every_read_carries_the_instant_of_the_statement_that_read_it() {
        let (source, _) = source(Account {
            token_clock: |now| now + 5_000,
            ..one_table_account("A", false)
        })
        .await;
        let t = table("M2_ADAPTER", "A");
        let polls = source.poll(std::slice::from_ref(&t)).await.unwrap();
        assert_eq!(polls[0].requested_at, SourceInstant(1_000));
        assert_eq!(polls[0].observed_at, SourceInstant(6_001));
        let Ok(CopyOutcome::Staged(staged)) =
            source.full_copy(&t, &ObjectPath("staging".into())).await
        else {
            panic!("A is eligible")
        };
        assert!(staged.before_at.0 > 5_000 && staged.before_at < staged.after_at);
    }

    #[tokio::test]
    async fn a_poll_outside_a_clean_check_adds_no_confirmation() {
        let (source, _) = source(Account::default()).await;
        let t = table("M2_ADAPTER", "P_KINDS");
        let confirmed = |poll: &Poll| {
            let sighting = superheavy_core::Sighting {
                at: poll.observed_at,
                version: Some(version(poll)),
                confirms: poll.confirms,
            };
            superheavy_core::PollRecord::new(
                SourceId("s".into()),
                poll.requested_at,
                None,
                std::collections::BTreeMap::from([(t.clone(), sighting)]),
                None,
            )
            .confirmed(&t)
        };
        let unchecked = source.poll(std::slice::from_ref(&t)).await.unwrap();
        assert!(!unchecked[0].confirms);
        assert_eq!(confirmed(&unchecked[0]), None);
        source
            .check_siblings(std::slice::from_ref(&t))
            .await
            .unwrap();
        let checked = source.poll(std::slice::from_ref(&t)).await.unwrap();
        assert!(checked[0].confirms);
        assert_eq!(confirmed(&checked[0]), Some(checked[0].observed_at));
    }

    #[tokio::test]
    async fn a_column_added_between_the_facts_reads_confirms_nothing() {
        for added in [false, true] {
            let (source, _) = source(Account {
                column_added_after_first_read: added,
                ..one_table_account("A", false)
            })
            .await;
            let t = table("M2_ADAPTER", "A");
            source
                .check_siblings(std::slice::from_ref(&t))
                .await
                .unwrap();
            let polls = source.poll(std::slice::from_ref(&t)).await.unwrap();
            assert!(matches!(polls[0].observed, Observed::Present { .. }));
            assert_eq!(polls[0].confirms, !added, "column added: {added}");
        }
    }

    #[tokio::test]
    async fn the_census_lists_every_other_table_with_a_tables_created_on() {
        let (source, requests) = source(siblings_account(|_| "7")).await;
        let tables = BTreeSet::from([
            table("M2_ADAPTER_SIBLINGS", "A"),
            table("M2_ADAPTER_SIBLINGS_SRC", "A"),
            table("M2_ADAPTER_SIBLINGS", "C"),
        ]);
        let siblings = created_on_siblings(&source.client, &tables).await.unwrap();
        let sibling = |name: &str, dropped| CreatedOnSibling {
            table: table("M2_ADAPTER_SIBLINGS", name),
            dropped,
            refuses_every_copy: true,
        };
        assert_eq!(
            siblings,
            BTreeMap::from([(
                table("M2_ADAPTER_SIBLINGS", "A"),
                vec![sibling("B", false), sibling("C", true)]
            )])
        );
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.starts_with("SHOW TABLES HISTORY IN SCHEMA")),
            "{requests:?}"
        );
    }

    fn history(rows: Vec<Vec<Option<String>>>) -> Rows {
        Rows {
            columns: [
                "database_name",
                "schema_name",
                "name",
                "created_on",
                "dropped_on",
            ]
            .map(str::to_owned)
            .to_vec(),
            rows,
        }
    }

    fn generation(name: &str, created_on: &str, dropped: bool) -> Vec<Option<String>> {
        let mut row = ["DB", "S", name, created_on]
            .map(|v| Some(v.to_owned()))
            .to_vec();
        row.push(dropped.then(|| "1700000002.000".to_string()));
        row
    }

    async fn census_across_a_page_boundary(
        hot: &'static str,
        padding: usize,
    ) -> (
        Result<BTreeMap<TableRef, Vec<CreatedOnSibling>>, SourceError>,
        Vec<String>,
    ) {
        let t = TableRef {
            source: SourceId("s".into()),
            path: ["DB", "S", "T"].map(|p| Ident(p.into())).to_vec(),
        };
        let mut page: Vec<_> = (0..9_999)
            .map(|i| generation(&format!("A{i:04}"), "1699999999.000", false))
            .collect();
        page.push(generation(hot, "1699999998.000", true));
        let mut generations = vec![
            generation(hot, "1699999998.000", true),
            generation(hot, "1700000000.000", true),
            generation(hot, "1700000001.000", false),
            generation(&hot.to_lowercase(), "1700000000.000", false),
        ];
        generations.extend((0..padding).map(|_| generation(hot, "1699999990.000", true)));
        let from = format!(
            r#"SHOW TABLES HISTORY IN SCHEMA "DB"."S" LIMIT 10000 FROM {}"#,
            literal(hot)
        );
        let (client, requests) = crate::fake::fake_account(move |sql| {
            Ok(match sql {
                "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000" => history(page.clone()),
                "SHOW SCHEMAS IN ACCOUNT LIMIT 10000" => {
                    rows(&["database_name", "name"], &[&["DB", "S"]])
                }
                r#"SHOW TABLES HISTORY IN SCHEMA "DB"."S" LIMIT 10000"# => history(page.clone()),
                CLOCK => rows(&["NOW"], &[&["1000"]]),
                sql if sql.starts_with(&format!("{CLOCK}, ")) => {
                    let mut row = vec!["1000"];
                    row.extend(sql.matches("SYSTEM$LAST_CHANGE_COMMIT_TIME").map(|_| "7"));
                    rows(&["NOW"], &[&row])
                }
                sql if sql.starts_with(r#"SHOW TABLES HISTORY LIKE "#) => {
                    history(generations.clone())
                }
                sql if sql == from => history(vec![generation("T", "1700000000.000", false)]),
                _ => panic!("unexpected statement {sql}"),
            })
        })
        .await;
        let census = created_on_siblings(&client, &BTreeSet::from([t])).await;
        let requests = requests.lock().unwrap().clone();
        (census, requests)
    }

    #[tokio::test]
    async fn a_name_whose_generations_cross_a_full_page_keeps_every_generation() {
        let (census, requests) = census_across_a_page_boundary("H", 0).await;
        let census = census.unwrap();
        let t = TableRef {
            source: SourceId("s".into()),
            path: ["DB", "S", "T"].map(|p| Ident(p.into())).to_vec(),
        };
        assert_eq!(
            census.get(&t),
            Some(&vec![CreatedOnSibling {
                table: TableRef {
                    source: SourceId("s".into()),
                    path: ["DB", "S", "H"].map(|p| Ident(p.into())).to_vec(),
                },
                dropped: true,
                refuses_every_copy: true,
            }]),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn the_exact_name_listing_escapes_like_wildcards() {
        let (_, requests) = census_across_a_page_boundary(r"H_%\", 0).await;
        assert!(
            requests.contains(
                &r#"SHOW TABLES HISTORY LIKE 'H\\_\\%\\\\' IN SCHEMA "DB"."S" LIMIT 10000"#
                    .to_string()
            ),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn a_name_that_fills_its_own_listing_makes_the_census_incomplete() {
        let (census, _) = census_across_a_page_boundary("H", 9_996).await;
        assert!(
            matches!(
                census,
                Err(SourceError::IncompleteCensus { ref listing })
                    if listing == r#"SHOW TABLES HISTORY LIKE 'H' IN SCHEMA "DB"."S" LIMIT 10000"#
            ),
            "{census:?}"
        );
    }

    async fn copy_beside_a_sibling(
        dropped: bool,
        token: fn(&str) -> &'static str,
    ) -> (String, Result<CopyOutcome, SourceError>, bool) {
        let mut account = one_table_account("A", false);
        let rows = &mut account.account_tables;
        let name = rows.columns.iter().position(|c| c == "name").unwrap();
        let dropped_on = rows.columns.iter().position(|c| c == "dropped_on").unwrap();
        let mut sibling = rows.rows[0].clone();
        sibling[name] = Some("B".into());
        if dropped {
            sibling[dropped_on] = Some("2.000".into());
        }
        rows.rows.push(sibling);
        account.token = token;
        let (source, requests) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let mut siblings = created_on_siblings(&source.client, &BTreeSet::from([a.clone()]))
            .await
            .unwrap();
        let [b] = siblings.remove(&a).unwrap().try_into().unwrap();
        let outcome = source.full_copy(&a, &ObjectPath("staging".into())).await;
        let unloaded = requests
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql.starts_with("COPY INTO"));
        (b.consequence(), outcome, unloaded)
    }

    #[tokio::test]
    async fn a_dropped_sibling_stops_every_copy_and_the_plan_says_so() {
        let (consequence, outcome, unloaded) = copy_beside_a_sibling(true, |_| "7").await;
        assert_eq!(
            consequence,
            "SUPERHEAVY_TEST.M2_ADAPTER.B (dropped): this table will not mirror until the dropped \
             table is purged"
        );
        assert!(
            matches!(outcome, Err(SourceError::SharedVersion(_))),
            "{outcome:?}"
        );
        assert!(!unloaded);
    }

    #[tokio::test]
    async fn an_untouched_live_clone_stops_every_copy_and_the_plan_says_so() {
        let (consequence, outcome, unloaded) = copy_beside_a_sibling(false, |_| "7").await;
        assert_eq!(
            consequence,
            "SUPERHEAVY_TEST.M2_ADAPTER.B: this table will not mirror until a write separates it \
             from SUPERHEAVY_TEST.M2_ADAPTER.B"
        );
        assert!(
            matches!(outcome, Err(SourceError::SharedVersion(_))),
            "{outcome:?}"
        );
        assert!(!unloaded);
    }

    #[tokio::test]
    async fn a_written_live_clone_lets_an_unwritten_copy_through_and_the_plan_says_so() {
        let (consequence, outcome, unloaded) =
            copy_beside_a_sibling(false, |call| if call.contains("\"B\"") { "5" } else { "7" })
                .await;
        assert_eq!(
            consequence,
            "SUPERHEAVY_TEST.M2_ADAPTER.B: a copy written to during its run is refused and retried"
        );
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(unloaded);
    }

    /// The watermark a reader of the catalog sees for `state` under `latest`.
    async fn watermark(state: &TableState, latest: &PollRecord) -> Watermark {
        let catalog = FileCatalog::new(superheavy_store::MemoryStore::default());
        catalog.publish_poll(latest, None).await.unwrap();
        catalog.commit(state, None).await.unwrap();
        catalog
            .reading(&state.table)
            .await
            .unwrap()
            .unwrap()
            .watermark()
    }

    fn record(poll: &Poll, previous: Option<&PollRecord>) -> PollRecord {
        let sighting = Sighting {
            at: poll.observed_at,
            version: match &poll.observed {
                Observed::Present { version, .. } => Some(version.clone()),
                Observed::Missing => None,
            },
            confirms: poll.confirms,
        };
        PollRecord::new(
            poll.table.source.clone(),
            poll.requested_at,
            None,
            BTreeMap::from([(poll.table.clone(), sighting)]),
            previous,
        )
    }

    /// A copy of A is confirmed by polls in the cycle of a check that lists no sibling of A. A
    /// table with A's created_on and another change token then appears, as through UNDROP
    /// SCHEMA, so polls in that same cycle still confirm. The next check lists it.
    #[tokio::test]
    async fn a_sibling_that_appears_between_checks_withdraws_every_confirmation_since_the_earlier_check()
     {
        let switched = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut account = one_table_account("A", false);
        let mut later = account.account_tables.clone();
        let name = later.columns.iter().position(|c| c == "name").unwrap();
        let mut twin = later.rows[0].clone();
        twin[name] = Some("B".into());
        later.rows.push(twin);
        account.later_account_tables = Some((switched.clone(), later));
        account.token = |call| if call.contains("\"B\"") { "5" } else { "7" };
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);

        source.check_siblings(a_only).await.unwrap();
        let first_check = source.census.lock().unwrap().as_ref().unwrap().at;
        let Ok(CopyOutcome::Staged(staged)) =
            source.full_copy(&a, &ObjectPath("staging".into())).await
        else {
            panic!("A has no sibling, so its copy stages");
        };
        let mut state = TableState::new(a.clone(), staged.read_at);
        state.begin_copy(staged.before_at);
        state
            .open_copy(Sighting {
                at: staged.before_at,
                version: Some(staged.before.clone()),
                confirms: false,
            })
            .unwrap();
        state
            .commit(
                &staged,
                MirrorTable {
                    table: a.clone(),
                    iceberg: IcebergLocation("s3://mirror/a".into()),
                    snapshot: SnapshotId(1),
                },
                ObjectPath("manifest".into()),
            )
            .unwrap();
        let before = source.poll(a_only).await.unwrap().remove(0);
        assert!(before.confirms && before.lost_since.is_none(), "{before:?}");
        state.observe(&before, None);
        let first = record(&before, None);

        switched.store(true, std::sync::atomic::Ordering::SeqCst);
        let unseen = source.poll(a_only).await.unwrap().remove(0);
        assert!(unseen.confirms, "the check's cycle still holds: {unseen:?}");
        state.observe(&unseen, Some(&first));
        let second = record(&unseen, Some(&first));
        match watermark(&state, &second).await {
            Watermark::Copied { equal_at, .. } => {
                assert!(equal_at.contains(&unseen.observed_at), "{equal_at:?}")
            }
            other => panic!("{other:?}"),
        }

        source.check_siblings(a_only).await.unwrap();
        let after = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(after.lost_since, Some(first_check), "{after:?}");
        state.observe(&after, Some(&second));
        let third = record(&after, Some(&second));
        match watermark(&state, &third).await {
            Watermark::Copied { equal_at, .. } => {
                assert_eq!(
                    equal_at,
                    BTreeSet::from([staged.read_at]),
                    "{first_check:?}"
                )
            }
            other => panic!("{other:?}"),
        }
        assert!(state.needs_copy(), "{state:?}");
        let again = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(
            again.lost_since,
            Some(first_check),
            "reported until a copy: {again:?}"
        );
    }

    #[tokio::test]
    async fn a_missing_schema_is_reported_at_the_server_instant() {
        let (source, _) = source(Account {
            schema_tables: Err("002043".into()),
            ..Account::default()
        })
        .await;
        let polls = source.poll(&[table("GONE", "T")]).await.unwrap();
        assert_eq!(polls[0].observed, Observed::Missing);
        assert_eq!(polls[0].requested_at, SourceInstant(1_000));
    }

    #[tokio::test]
    async fn a_poll_fails_when_its_tokens_were_read_before_its_instant() {
        let (source, _) = source(Account {
            token_clock: |_| 999,
            ..Account::default()
        })
        .await;
        assert!(matches!(
            source.poll(&[table("M2_ADAPTER", "P_KINDS")]).await,
            Err(SourceError::Unexpected(m)) if m.contains("change tokens read at")
        ));
    }

    #[tokio::test]
    async fn a_poll_fails_closed_when_quoted_identifiers_ignore_case_at_either_end() {
        for ignore_case in [vec!["true"], vec!["false", "true"]] {
            let (source, _) = source(Account {
                ignore_case: ignore_case.clone(),
                ..Account::default()
            })
            .await;
            assert!(
                matches!(
                    source.poll(&[in_lowercase_database("P_KINDS")]).await,
                    Err(SourceError::IdentifiersIgnoreCase { user }) if user == "U"
                ),
                "{ignore_case:?}"
            );
        }
    }

    #[tokio::test]
    async fn uppercase_names_are_read_without_asking_whether_quoted_names_ignore_case() {
        let (source, requests) = source(Account {
            ignore_case: vec!["true"; 8],
            ..Account::default()
        })
        .await;
        let tables = [table("M2_ADAPTER", "P_KINDS")];
        source.check_siblings(&tables).await.unwrap();
        let polls = source.poll(&tables).await.unwrap();
        assert!(matches!(polls[0].observed, Observed::Present { .. }));
        assert!(!requests.lock().unwrap().iter().any(|r| r == CASE));
    }

    #[tokio::test]
    async fn a_lowercase_stage_name_checks_copies_but_not_polls() {
        let (mut source, requests) = source(Account {
            ignore_case: vec!["true"; 8],
            ..one_table_account("A", false)
        })
        .await;
        source.stage.name = Ident("stage".into());
        let t = table("M2_ADAPTER", "A");
        source.poll(std::slice::from_ref(&t)).await.unwrap();
        assert!(!requests.lock().unwrap().iter().any(|r| r == CASE));
        let copy = source.full_copy(&t, &ObjectPath("staging".into())).await;
        assert!(
            matches!(copy, Err(SourceError::IdentifiersIgnoreCase { .. })),
            "{copy:?}"
        );
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.starts_with("COPY INTO"))
        );
    }

    fn siblings_account(token: fn(&str) -> &'static str) -> Account {
        let account = recorded(include_str!("../tests/recorded/show_tables_history.json"));
        let schema = account
            .columns
            .iter()
            .position(|c| c == "schema_name")
            .unwrap();
        let dropped = account
            .columns
            .iter()
            .position(|c| c == "dropped_on")
            .unwrap();
        let mut clones = account.clone();
        clones.rows.retain(|row| {
            row[schema].as_deref() == Some("M2_ADAPTER_SIBLINGS") && row[dropped].is_none()
        });
        Account {
            schema_tables: Ok(clones),
            account_tables: account,
            token,
            ..Account::default()
        }
    }

    fn version(poll: &Poll) -> SourceVersion {
        match &poll.observed {
            Observed::Present { version, .. } => version.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_poll_in_the_cycle_of_a_clean_check_confirms() {
        let (source, requests) = source(Account::default()).await;
        let kinds = [table("M2_ADAPTER", "P_KINDS")];
        assert!(
            !source.poll(&kinds).await.unwrap()[0].confirms,
            "no check yet"
        );
        source.check_siblings(&kinds).await.unwrap();
        let checked = source.poll(&kinds).await.unwrap();
        assert!(checked[0].confirms);
        let requests = requests.lock().unwrap();
        let polls_listed = requests
            .iter()
            .filter(|r| r.starts_with("SHOW TABLES HISTORY IN ACCOUNT"))
            .count();
        assert_eq!(polls_listed, 1, "only the check lists the account");
    }

    #[tokio::test]
    async fn a_poll_after_the_cycle_reports_changes_but_does_not_confirm() {
        static WRITTEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let (source, _) = source(Account {
            token: |_| match WRITTEN.load(std::sync::atomic::Ordering::SeqCst) {
                true => "8",
                false => "7",
            },
            ..Account::default()
        })
        .await;
        let source = source
            .check_siblings_every(Duration::from_nanos(2), Duration::from_secs(1))
            .unwrap();
        let kinds = [table("M2_ADAPTER", "P_KINDS")];
        source.check_siblings(&kinds).await.unwrap();
        let within = source.poll(&kinds).await.unwrap();
        assert!(within[0].confirms);
        WRITTEN.store(true, std::sync::atomic::Ordering::SeqCst);
        let after = source.poll(&kinds).await.unwrap();
        assert!(!after[0].confirms);
        assert_ne!(version(&within[0]), version(&after[0]));
    }

    #[tokio::test]
    async fn a_check_that_finds_a_sibling_with_the_same_token_blocks_confirmation() {
        let (source, requests) = source(siblings_account(|_| "7")).await;
        let a = [table("M2_ADAPTER_SIBLINGS", "A")];
        source.check_siblings(&a).await.unwrap();
        let first = source.poll(&a).await.unwrap();
        let second = source.poll(&a).await.unwrap();
        assert!(!first[0].confirms && !second[0].confirms);
        assert_ne!(version(&first[0]), version(&second[0]));
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.contains("'\"SUPERHEAVY_TEST\".\"M2_ADAPTER_SIBLINGS\".\"B\"'")),
            "the live sibling's token is read"
        );
    }

    #[tokio::test]
    async fn a_dropped_sibling_blocks_confirmation_whatever_the_live_tokens() {
        let (source, requests) = source(siblings_account(|call| {
            if call.contains("\"B\"") { "8" } else { "7" }
        }))
        .await;
        let a = [table("M2_ADAPTER_SIBLINGS", "A")];
        source.check_siblings(&a).await.unwrap();
        assert!(!source.poll(&a).await.unwrap()[0].confirms);
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.contains("\"C\"'")),
            "a dropped sibling's token is never read"
        );
    }

    #[tokio::test]
    async fn the_sibling_check_must_run_more_often_than_the_tightest_tolerance() {
        let (source, _) = source(Account::default()).await;
        assert!(matches!(
            source.check_siblings_every(Duration::from_secs(60), Duration::from_secs(60)),
            Err(SourceError::SiblingCheckInterval { .. })
        ));
    }

    fn case_collision_account(recreated_after_first_read: bool) -> Account {
        one_table_account("CASE_T", recreated_after_first_read)
    }

    fn one_table_account(table: &str, recreated_after_first_read: bool) -> Account {
        let mut tables = recorded(include_str!("../tests/recorded/show_tables_kinds.json"));
        let name = tables.columns.iter().position(|c| c == "name").unwrap();
        tables
            .rows
            .retain(|row| row[name].as_deref() == Some("P_KINDS"));
        tables.rows[0][name] = Some(table.into());
        Account {
            schema_tables: Ok(tables.clone()),
            account_tables: with_dropped_on(tables),
            recreated_after_first_read,
            ..Account::default()
        }
    }

    fn present_rows(poll: &Poll) -> Option<u64> {
        match poll.observed {
            Observed::Present { rows, .. } => rows,
            Observed::Missing => panic!("{poll:?}"),
        }
    }

    /// A commit lands between a poll's first SHOW TABLES and its token read: the token is the
    /// commit's, and only the read after it has the commit's row count. The next poll's token
    /// read closes the pair.
    #[tokio::test]
    async fn a_row_count_is_reported_once_the_next_poll_reads_the_same_version() {
        let account = Account {
            rows_after_first_read: Some("4"),
            ..one_table_account("A", false)
        };
        let (source, _) = source(account).await;
        let a = [table("M2_ADAPTER", "A")];
        let first = source.poll(&a).await.unwrap();
        assert_eq!(present_rows(&first[0]), None, "{first:?}");
        let second = source.poll(&a).await.unwrap();
        assert_eq!(present_rows(&second[0]), Some(4), "{second:?}");
    }

    /// The token moves between two polls, so the count the first read after its token belongs
    /// to neither version; the poll after the second closes a pair at the new version.
    #[tokio::test]
    async fn a_count_is_never_paired_across_a_change_of_token() {
        let account = Account {
            token_after_first_read: Some("8"),
            ..one_table_account("A", false)
        };
        let (source, _) = source(account).await;
        let a = [table("M2_ADAPTER", "A")];
        let mut seen = Vec::new();
        for _ in 0..3 {
            seen.push(present_rows(&source.poll(&a).await.unwrap()[0]));
        }
        assert_eq!(seen, [None, None, Some(0)]);
    }

    /// Two polls run at once, so neither's token read is known to follow the other's count.
    #[tokio::test]
    async fn polls_that_overlap_never_pair_their_counts() {
        let (source, _) = source(one_table_account("A", false)).await;
        let a = [table("M2_ADAPTER", "A")];
        let (x, y) = tokio::join!(source.poll(&a), source.poll(&a));
        assert_eq!(present_rows(&x.unwrap()[0]), None);
        assert_eq!(present_rows(&y.unwrap()[0]), None);
        assert_eq!(present_rows(&source.poll(&a).await.unwrap()[0]), Some(0));
    }

    #[tokio::test]
    async fn swap_in_the_gap_before_second_facts_start() {
        let (source, _) = world(
            vec![empty("A", "1000"), empty("B", "2000")],
            |show, tables| match show {
                2 => {
                    tables[0].rows = 1;
                    tables[0].token = 1;
                }
                3 => {
                    tables[0].name = "B";
                    tables[1].name = "A";
                }
                _ => {}
            },
            |_, _| {},
        )
        .await;
        let a = [in_d("A")];
        let first = source.poll(&a).await.unwrap();
        let second = source.poll(&a).await.unwrap();
        let third = source.poll(&a).await.unwrap();
        assert_eq!(present_rows(&first[0]), None);
        assert_eq!(present_rows(&second[0]), None);
        assert_eq!(present_rows(&third[0]), Some(0));
        match (&first[0].observed, &second[0].observed, &third[0].observed) {
            (
                Observed::Present { version: old, .. },
                Observed::Present { version: new, .. },
                Observed::Present {
                    version: paired, ..
                },
            ) => {
                assert_ne!(old, new);
                assert_eq!(new, paired);
            }
            observations => panic!("{observations:?}"),
        }
    }

    #[tokio::test]
    async fn drop_after_token_keeps_unaffected_observations() {
        let (source, requests) = world(
            vec![empty("A", "1000"), empty("B", "2000")],
            |show, tables| {
                if show == 2 {
                    tables.remove(0);
                }
            },
            |_, _| {},
        )
        .await;
        let tables = [in_d("A"), in_d("B")];
        let first = source.poll(&tables).await.unwrap();
        assert!(matches!(
            first[0].observed,
            Observed::Present { rows: None, .. }
        ));
        assert!(!first[0].confirms);
        assert!(matches!(
            first[1].observed,
            Observed::Present { rows: None, .. }
        ));
        let second = source.poll(&tables).await.unwrap();
        assert_eq!(second[0].observed, Observed::Missing);
        assert_eq!(present_rows(&second[1]), Some(0));
        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|sql| sql.starts_with(&format!("{CLOCK}, ")))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn a_reported_loss_cannot_pair_a_pre_loss_count() {
        let a = in_d("A");
        let b = in_d("B");
        let (source, _) = world(
            vec![
                Tab {
                    rows: 1,
                    ..empty("A", "1000")
                },
                Tab {
                    rows: 9,
                    ..empty("B", "2000")
                },
            ],
            |show, tables| {
                if show == 3 {
                    tables[0].rows = 2;
                }
            },
            |_, _| {},
        )
        .await;
        let first = source.poll(&[a.clone(), b.clone()]).await.unwrap();
        let prior_version = match &first[0].observed {
            Observed::Present {
                version,
                rows: None,
            } => version,
            other => panic!("{other:?}"),
        };
        *source.census.lock().unwrap() = Some(Census {
            at: SourceInstant(1000),
            tables: HashMap::new(),
            containers: None,
            unlisted: None,
            generation: 1,
            lost: HashMap::from([(
                a.path.clone().try_into().unwrap(),
                siblings::Lost {
                    since: SourceInstant(999),
                    raised: 1,
                    copying: None,
                },
            )]),
        });

        let second = source.poll(&[b.clone(), a.clone()]).await.unwrap();
        assert_eq!(second[0].table, b);
        assert_eq!(second[0].lost_since, None);
        assert_eq!(present_rows(&second[0]), Some(9));
        assert_eq!(second[1].table, a);
        assert_eq!(second[1].lost_since, Some(SourceInstant(999)));
        let Observed::Present { version, .. } = &second[1].observed else {
            panic!("{second:?}");
        };
        assert_eq!(version, prior_version);
        assert_eq!(
            present_rows(&second[1]),
            None,
            "A now has 2 rows; {second:?}"
        );
    }

    #[tokio::test]
    async fn a_claimed_loss_cannot_pair_a_pre_loss_count() {
        assert_no_pre_loss_count_when_a_copy_claims_loss(false).await;
    }

    #[tokio::test]
    async fn a_loss_settled_between_polls_cannot_pair_a_pre_loss_count() {
        assert_no_pre_loss_count_when_a_copy_claims_loss(true).await;
    }

    async fn assert_no_pre_loss_count_when_a_copy_claims_loss(committed: bool) {
        let a = in_d("A");
        let tables = std::slice::from_ref(&a);
        let (source, _) = world(
            vec![Tab {
                rows: 1,
                ..empty("A", "1000")
            }],
            |show, tables| {
                if show == 3 {
                    tables[0].rows = 2;
                }
            },
            |_, _| {},
        )
        .await;
        let first = source.poll(tables).await.unwrap();
        let Observed::Present {
            version: first_version,
            rows: None,
        } = &first[0].observed
        else {
            panic!("{first:?}");
        };
        let path: [Ident; 3] = a.path.clone().try_into().unwrap();
        let mut census = Census {
            at: SourceInstant(1000),
            tables: HashMap::new(),
            containers: None,
            unlisted: None,
            generation: 1,
            lost: HashMap::from([(
                path.clone(),
                siblings::Lost {
                    since: SourceInstant(999),
                    raised: 1,
                    copying: None,
                },
            )]),
        };
        assert_eq!(
            siblings::claim(&mut census, &path).unwrap().since,
            SourceInstant(999)
        );
        *source.census.lock().unwrap() = Some(census);
        if committed {
            source.copy_ended(&a, true);
        }

        let next = source.poll(tables).await.unwrap();
        assert_eq!(next[0].lost_since, None);
        let Observed::Present { version, .. } = &next[0].observed else {
            panic!("{next:?}");
        };
        assert_eq!(version, first_version);
        assert_eq!(present_rows(&next[0]), None, "A now has 2 rows: {next:?}");
    }

    #[derive(Clone)]
    struct Tab {
        name: &'static str,
        created_on: &'static str,
        rows: u64,
        token: u64,
    }

    /// A fake account of tables A and B in schema D.S. `before_show` and `before_tokens` change
    /// the tables before the n-th SHOW TABLES or token statement answers, counting from 1.
    async fn world(
        tables: Vec<Tab>,
        before_show: fn(usize, &mut Vec<Tab>),
        before_tokens: fn(usize, &mut Vec<Tab>),
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
    ) {
        let tables = std::sync::Mutex::new(tables);
        let shows = std::sync::atomic::AtomicUsize::new(0);
        let token_reads = std::sync::atomic::AtomicUsize::new(0);
        let (client, requests) = crate::fake::fake_account(move |sql| {
            use std::sync::atomic::Ordering::SeqCst;
            let mut tables = tables.lock().unwrap();
            if sql == CLOCK {
                return Ok(rows(&["NOW"], &[&["1000"]]));
            }
            if sql == CASE {
                return Ok(rows(
                    &["key", "value"],
                    &[&["QUOTED_IDENTIFIERS_IGNORE_CASE", "false"]],
                ));
            }
            let history = sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000";
            if sql.starts_with("SHOW TABLES IN SCHEMA") || history {
                if !history {
                    before_show(shows.fetch_add(1, SeqCst) + 1, &mut tables);
                }
                let listed: Vec<Vec<String>> = tables
                    .iter()
                    .map(|t| {
                        [
                            t.name,
                            t.created_on,
                            &t.rows.to_string(),
                            "1",
                            "OFF",
                            "TABLE",
                            "D",
                            "S",
                        ]
                        .into_iter()
                        .map(str::to_owned)
                        .chain(std::iter::repeat_n("N".to_owned(), 6))
                        .collect()
                    })
                    .collect();
                let listed: Vec<Vec<&str>> = listed
                    .iter()
                    .map(|r| r.iter().map(String::as_str).collect())
                    .collect();
                let listed: Vec<&[&str]> = listed.iter().map(Vec::as_slice).collect();
                let result = rows(
                    &[
                        "name",
                        "created_on",
                        "rows",
                        "retention_time",
                        "change_tracking",
                        "kind",
                        "database_name",
                        "schema_name",
                        "is_external",
                        "is_event",
                        "is_hybrid",
                        "is_iceberg",
                        "is_dynamic",
                        "is_interactive",
                    ],
                    &listed,
                );
                return Ok(if history {
                    with_dropped_on(result)
                } else {
                    result
                });
            }
            if sql.starts_with("SHOW COLUMNS") {
                let fixed = r#"{"type":"FIXED","precision":10,"scale":0,"nullable":true}"#;
                let listed: Vec<[&str; 3]> = tables.iter().map(|t| [t.name, "X", fixed]).collect();
                let listed: Vec<&[&str]> = listed.iter().map(|r| &r[..]).collect();
                return Ok(rows(&["table_name", "column_name", "data_type"], &listed));
            }
            if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                before_tokens(token_reads.fetch_add(1, SeqCst) + 1, &mut tables);
                let mut row = vec!["1001".to_string()];
                for call in calls.split(", ") {
                    match tables
                        .iter()
                        .find(|t| call.contains(&format!("\"{}\"", t.name)))
                    {
                        Some(t) => row.push(t.token.to_string()),
                        None => return Err("002003".into()),
                    }
                }
                let row: Vec<&str> = row.iter().map(String::as_str).collect();
                return Ok(rows(&["NOW"], &[&row]));
            }
            if sql.starts_with("COPY INTO") {
                return Ok(rows(&["FILE_NAME", "FILE_SIZE", "ROW_COUNT"], &[]));
            }
            if sql.starts_with("ALTER SESSION SET") || sql.starts_with("REMOVE @") {
                return Ok(rows(&["status"], &[]));
            }
            panic!("unexpected statement {sql}");
        })
        .await;
        let source = SnowflakeSource::new(
            client,
            SourceId("s".into()),
            superheavy_store::MemoryStore::default(),
            Stage {
                database: Ident("D".into()),
                schema: Ident("S".into()),
                name: Ident("STAGE".into()),
                kind: crate::StageKind::Internal,
            },
        );
        (source, requests)
    }

    fn in_d(name: &str) -> TableRef {
        TableRef {
            source: SourceId("s".into()),
            path: ["D", "S", name].map(|p| Ident(p.into())).to_vec(),
        }
    }

    fn empty(name: &'static str, created_on: &'static str) -> Tab {
        Tab {
            name,
            created_on,
            rows: 0,
            token: 0,
        }
    }

    /// Empty A and B have the same token, as the token counts writes. A row lands in A after
    /// the first poll's token read, and A is swapped with B after its second facts read, so the
    /// next token read of A gives the first one's token again, now B's.
    #[tokio::test]
    async fn a_swap_with_a_table_of_the_same_token_never_supplies_a_count() {
        let (source, _) = world(
            vec![empty("A", "1000"), empty("B", "2000")],
            |show, tables| {
                if show == 2 {
                    tables[0].rows = 1;
                    tables[0].token = 1;
                }
            },
            |read, tables| {
                if read == 2 {
                    tables[0].name = "B";
                    tables[1].name = "A";
                }
            },
        )
        .await;
        let a = [in_d("A")];
        for poll in 1..=3 {
            let polls = source.poll(&a).await.unwrap();
            assert_eq!(present_rows(&polls[0]), None, "poll {poll}: {polls:?}");
        }
        let polls = source.poll(&a).await.unwrap();
        assert_eq!(present_rows(&polls[0]), Some(0), "{polls:?}");
    }

    /// A is dropped after the facts read and before the token read, which fails the token
    /// statement that names A.
    #[tokio::test]
    async fn a_table_dropped_before_its_token_read_is_missing_and_the_others_still_poll() {
        let (source, requests) = world(
            vec![empty("A", "1000"), empty("B", "2000")],
            |_, _| {},
            |read, tables| {
                if read == 1 {
                    tables.remove(0);
                }
            },
        )
        .await;
        let polls = source.poll(&[in_d("A"), in_d("B")]).await.unwrap();
        assert_eq!(polls[0].observed, Observed::Missing, "{polls:?}");
        assert!(
            matches!(polls[1].observed, Observed::Present { .. }),
            "{polls:?}"
        );
        let token_reads = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with(&format!("{CLOCK}, ")))
            .count();
        assert_eq!(token_reads, 2);
    }

    #[tokio::test]
    async fn an_ineligible_verdict_carries_the_version_both_reads_saw() {
        let (source, _) = source(case_collision_account(false)).await;
        let t = table("M2_ADAPTER", "CASE_T");
        let polled = source.poll(std::slice::from_ref(&t)).await.unwrap();
        let Observed::Present { version, .. } = &polled[0].observed else {
            panic!("{polled:?}")
        };
        match source.full_copy(&t, &ObjectPath("staging".into())).await {
            Ok(CopyOutcome::Ineligible {
                version: judged,
                reasons,
            }) => {
                assert_eq!(judged, *version);
                assert!(matches!(reasons[..], [Ineligible::CaseCollision { .. }]));
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_table_recreated_while_judged_gets_no_verdict() {
        let (source, _) = source(case_collision_account(true)).await;
        let t = table("M2_ADAPTER", "CASE_T");
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Err(SourceError::ChangedDuringCopy(changed)) if changed == t
        ));
    }

    #[tokio::test]
    async fn a_table_recreated_while_copied_is_not_staged() {
        let (source, requests) = source(one_table_account("A", true)).await;
        let t = table("M2_ADAPTER", "A");
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Err(SourceError::ChangedDuringCopy(changed)) if changed == t
        ));
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("COPY INTO"))
        );
    }

    #[tokio::test]
    async fn a_copy_of_a_table_sharing_its_created_on_needs_the_same_token_at_both_reads() {
        static A_READS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let mut account = one_table_account("A", false);
        let name = account
            .account_tables
            .columns
            .iter()
            .position(|c| c == "name")
            .unwrap();
        let mut sibling = account.account_tables.rows[0].clone();
        sibling[name] = Some("B".into());
        account.account_tables.rows.push(sibling);
        account.token = |call| match call.contains("\"B\"") {
            true => "5",
            false => match A_READS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 | 1 => "7",
                _ => "8",
            },
        };
        let (source, requests) = source(account).await;
        let t = table("M2_ADAPTER", "A");
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Err(SourceError::SharedVersion(refused)) if refused == t
        ));
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("COPY INTO"))
        );
    }

    #[tokio::test]
    async fn a_copy_unloads_each_decimal_column_at_its_declared_precision_and_scale() {
        let (source, requests) = source(one_table_account("A", false)).await;
        let t = table("M2_ADAPTER", "A");
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Ok(CopyOutcome::Staged(_))
        ));
        let requests = requests.lock().unwrap();
        let copy = requests
            .iter()
            .find(|sql| sql.starts_with("COPY INTO"))
            .unwrap();
        assert!(
            copy.contains(r#"SELECT "X"::NUMBER(38,0) AS "X" FROM"#),
            "{copy}"
        );
    }

    const X_TYPE: &str = r#"{"type":"FIXED","precision":38,"scale":0,"nullable":true}"#;

    fn policy_state(
        t: &TableRef,
        read_from: i64,
        columns: &[&str],
        excluded: &[&str],
    ) -> superheavy_core::policy::PolicyState {
        use superheavy_core::policy::{PolicyState, ReadPolicies, TablePolicies};
        PolicyState {
            table: t.clone(),
            read_from: SourceInstant(read_from),
            read_until: SourceInstant(read_from + 1),
            policies: TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 100,
                columns: columns
                    .iter()
                    .map(|c| (Ident(c.to_string()), X_TYPE.to_string()))
                    .collect(),
                excluded: excluded.iter().map(|c| Ident(c.to_string())).collect(),
                live: Default::default(),
                row_access: None,
            })),
        }
    }

    fn created_at(mut account: Account, created_on: &str) -> Account {
        let tables = account.schema_tables.as_mut().unwrap();
        let column = tables
            .columns
            .iter()
            .position(|c| c == "created_on")
            .unwrap();
        tables.rows[0][column] = Some(created_on.into());
        account.account_tables = with_dropped_on(tables.clone());
        account
    }

    async fn policy_source(
        more_columns_of_a: &'static [&'static str],
        state: Option<superheavy_core::policy::PolicyState>,
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
    ) {
        let (source, requests) = source(Account {
            more_columns_of_a,
            ..created_at(one_table_account("A", false), "0.000000100")
        })
        .await;
        let source = source.with_policy_states(Duration::from_secs(60));
        if let Some(state) = state {
            superheavy_core::policy::PolicyStates::new(&source.store)
                .write(&state)
                .await
                .unwrap();
        }
        (source, requests)
    }

    fn unload(requests: &crate::fake::Requests) -> Option<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .find(|sql| sql.starts_with("COPY INTO"))
            .cloned()
    }

    #[tokio::test]
    async fn a_copy_waits_for_a_policy_state_read_after_the_table_was_created() {
        use superheavy_core::policy::PolicyStates;

        let t = table("M2_ADAPTER", "A");
        let account = Account {
            more_columns_of_a: &["Y"],
            ..created_at(one_table_account("A", false), "0.000000900")
        };
        let (source, requests) = source(account).await;
        let source = source.with_policy_states(Duration::from_secs(60));

        PolicyStates::new(&source.store)
            .write(&policy_state(&t, 800, &["X", "Y"], &[]))
            .await
            .unwrap();
        let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
        assert_eq!(unload(&requests), None, "copy outcome: {outcome:?}");
        assert!(matches!(outcome, Err(SourceError::Policies { .. })));
    }

    #[tokio::test]
    async fn a_table_swapped_in_under_the_name_waits_for_its_own_policy_state() {
        assert_policy_state_not_reused_after_swap(empty("B", "0.000000100")).await;
    }

    #[tokio::test]
    async fn a_written_clone_swapped_in_under_the_name_keeps_the_table_live() {
        assert_policy_state_not_reused_after_swap(Tab {
            token: 1,
            ..empty("B", "0.000000300")
        })
        .await;
    }

    async fn assert_policy_state_not_reused_after_swap(other: Tab) {
        use superheavy_core::policy::{PolicyStates, TablePolicies};

        let (source, requests) = world(
            vec![empty("A", "0.000000300"), other],
            |show, tables| {
                if show == 3 {
                    tables[0].name = "B";
                    tables[1].name = "A";
                }
            },
            |_, _| {},
        )
        .await;
        let source = source.with_policy_states(Duration::from_secs(60));
        let t = in_d("A");
        let mut prior = policy_state(&t, 800, &["X"], &[]);
        let TablePolicies::Read(read) = &mut prior.policies else {
            unreachable!();
        };
        read.columns[0].1 = r#"{"type":"FIXED","precision":10,"scale":0,"nullable":true}"#.into();
        read.created_on = 300;
        PolicyStates::new(&source.store)
            .write(&prior)
            .await
            .unwrap();

        let first = source.poll(std::slice::from_ref(&t)).await.unwrap();
        let swapped = source.poll(std::slice::from_ref(&t)).await.unwrap();
        assert_ne!(version(&first[0]), version(&swapped[0]));
        let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
        assert_eq!(unload(&requests), None, "copy outcome: {outcome:?}");
        assert!(matches!(outcome, Err(SourceError::Policies { .. })));
    }

    #[tokio::test]
    async fn a_copy_leaves_out_the_columns_a_masking_or_projection_policy_reaches() {
        let t = table("M2_ADAPTER", "A");
        let (source, requests) = policy_source(
            &["SSN"],
            Some(policy_state(&t, 200, &["X", "SSN"], &["SSN"])),
        )
        .await;
        let polled = source.poll(std::slice::from_ref(&t)).await.unwrap();
        let staged = match source.full_copy(&t, &ObjectPath("staging".into())).await {
            Ok(CopyOutcome::Staged(staged)) => staged,
            other => panic!("{other:?}"),
        };
        assert_eq!(staged.after, version(&polled[0]));
        let copy = unload(&requests).unwrap();
        assert!(
            copy.contains(r#"SELECT "X"::NUMBER(38,0) AS "X" FROM"#),
            "{copy}"
        );
        assert!(!copy.contains("SSN"), "{copy}");
    }

    #[tokio::test]
    async fn without_policy_states_every_column_is_unloaded() {
        let (source, requests) = source(Account {
            more_columns_of_a: &["SSN"],
            ..one_table_account("A", false)
        })
        .await;
        let t = table("M2_ADAPTER", "A");
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Ok(CopyOutcome::Staged(_))
        ));
        assert!(unload(&requests).unwrap().contains(r#""SSN""#));
    }

    #[tokio::test]
    async fn a_table_is_not_copied_until_a_current_state_read_its_columns() {
        use superheavy_core::policy::{Classification, PolicyState, RowAccess, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let unknown = PolicyState {
            policies: TablePolicies::Unknown {
                reason: "SQL error 003001".into(),
            },
            ..policy_state(&t, 200, &["X"], &[])
        };
        let mut live = policy_state(&t, 200, &["X"], &[]);
        let mut row_access = live.clone();
        let mut replaced = live.clone();
        if let TablePolicies::Read(read) = &mut replaced.policies {
            read.created_on = 99;
        }
        if let TablePolicies::Read(read) = &mut live.policies {
            read.live.insert("aggregation policy D.S.AGG".into());
        }
        if let TablePolicies::Read(read) = &mut row_access.policies {
            read.row_access = Some(RowAccess {
                policy: table("M2_ADAPTER", "RAP"),
                body_hash: "00".into(),
                classification: Classification::Unclassifiable {
                    reason: "reads a table".into(),
                },
            });
        }
        let cases: [(&str, &'static [&'static str], Option<PolicyState>); 8] = [
            ("has not read", &[], None),
            ("003001", &[], Some(unknown)),
            ("another table under this name", &[], Some(replaced)),
            (
                "longer than",
                &[],
                Some(policy_state(&t, 1_000 - 61_000_000_000, &["X"], &[])),
            ),
            (
                "other columns",
                &["Y"],
                Some(policy_state(&t, 200, &["X"], &[])),
            ),
            (
                "every column",
                &[],
                Some(policy_state(&t, 200, &["X"], &["X"])),
            ),
            ("live", &[], Some(live)),
            ("row access policy", &[], Some(row_access)),
        ];
        for (case, more, state) in cases {
            let (source, requests) = policy_source(more, state).await;
            match source.full_copy(&t, &ObjectPath("staging".into())).await {
                Err(SourceError::Policies { table, reason }) => {
                    assert_eq!(table, t, "{case}");
                    assert!(reason.contains(case), "{case}: {reason}");
                }
                other => panic!("{case}: {other:?}"),
            }
            assert_eq!(unload(&requests), None, "{case}");
        }
    }

    #[tokio::test]
    async fn a_policy_change_changes_the_version_and_a_rereading_cycle_does_not() {
        let t = table("M2_ADAPTER", "A");
        let (source, _) =
            policy_source(&["SSN"], Some(policy_state(&t, 200, &["X", "SSN"], &[]))).await;
        let states = superheavy_core::policy::PolicyStates::new(&source.store);
        let poll = async || version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
        let first = poll().await;
        states
            .write(&policy_state(&t, 500, &["X", "SSN"], &[]))
            .await
            .unwrap();
        assert_eq!(poll().await, first);
        states
            .write(&policy_state(&t, 600, &["X", "SSN"], &["SSN"]))
            .await
            .unwrap();
        let tagged = poll().await;
        assert_ne!(tagged, first);
        states
            .write(&superheavy_core::policy::PolicyState {
                policies: superheavy_core::policy::TablePolicies::Unknown {
                    reason: "SQL error 003001".into(),
                },
                ..policy_state(&t, 700, &[], &[])
            })
            .await
            .unwrap();
        let unknown = poll().await;
        assert_ne!(unknown, first);
        assert_ne!(unknown, tagged);
    }

    fn class_state(
        t: &TableRef,
        tests_current_role: bool,
        mapping_token: &str,
        body_hash: &str,
    ) -> superheavy_core::policy::PolicyState {
        use superheavy_core::policy::{Classification, MappingTable, RowAccess, TablePolicies};
        let mut state = policy_state(t, 200, &["X"], &[]);
        if let TablePolicies::Read(read) = &mut state.policies {
            read.row_access = Some(RowAccess {
                policy: table("M2_ADAPTER", "BY_REGION"),
                body_hash: body_hash.into(),
                classification: Classification::RoleOnly {
                    database_roles: Default::default(),
                    roles: ["ADMIN", "EAST", "WEST"].map(String::from).into(),
                    tests_current_role,
                    mapping_tables: vec![MappingTable {
                        table: table("M2_ADAPTER", "REGION_ROLES"),
                        created_on: 1,
                        change_token: mapping_token.into(),
                    }],
                },
            });
        }
        state
    }

    async fn class_source(
        in_session: fn(&str, &str, bool) -> bool,
        state: superheavy_core::policy::PolicyState,
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
    ) {
        class_source_with_mapping_sibling(in_session, |_, _, _| false, state, false, true).await
    }

    async fn class_source_with_mapping_sibling(
        in_session: fn(&str, &str, bool) -> bool,
        in_database_session: fn(&str, &str, &str) -> bool,
        state: superheavy_core::policy::PolicyState,
        mapping_sibling: bool,
        census_contains_mapping: bool,
    ) -> (
        SnowflakeSource<superheavy_store::MemoryStore>,
        crate::fake::Requests,
    ) {
        let mut account = created_at(one_table_account("A", false), "0.000000100");
        let tables = account.schema_tables.as_mut().unwrap();
        let column = |name: &str| tables.columns.iter().position(|c| c == name).unwrap();
        let (name, created_on) = (column("name"), column("created_on"));
        let mut mapping = tables.rows[0].clone();
        mapping[name] = Some("REGION_ROLES".into());
        mapping[created_on] = Some("0.000000001".into());
        if mapping_sibling {
            let mut sibling = mapping.clone();
            sibling[name] = Some("OTHER_REGION_ROLES".into());
            tables.rows.push(sibling);
        }
        tables.rows.push(mapping);
        let mut listed = tables.clone();
        if !census_contains_mapping {
            listed.rows.pop();
        }
        account.account_tables = with_dropped_on(listed);
        let (source, requests) = source(Account {
            in_session,
            in_database_session,
            ..account
        })
        .await;
        let source = source.with_policy_states(Duration::from_secs(60));
        superheavy_core::policy::PolicyStates::new(&source.store)
            .write(&state)
            .await
            .unwrap();
        (source, requests)
    }

    fn regions(current: &str, tested: &str, _: bool) -> bool {
        matches!(
            (current, tested),
            ("BI_EAST" | "BI_EAST_2", "EAST") | ("BI_WEST", "WEST")
        )
    }

    fn roles(names: &[&str]) -> Vec<Ident> {
        names.iter().map(|n| Ident(n.to_string())).collect()
    }

    fn staging(key: &crate::ClassKey) -> ObjectPath {
        ObjectPath(format!("staging/{}", serde_json::to_string(key).unwrap()))
    }

    #[tokio::test]
    async fn serve_as_roles_with_equal_role_tests_share_one_copy_unloaded_as_that_role_alone() {
        let t = table("M2_ADAPTER", "A");
        let (source, requests) = class_source(regions, class_state(&t, false, "7", "h1")).await;
        let polled = version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
        let copies = source
            .class_copies(&t, &roles(&["BI_WEST", "BI_EAST", "BI_EAST_2"]), staging)
            .await
            .unwrap();
        let key = |held: &[&str]| crate::ClassKey {
            in_session: ["ADMIN", "EAST", "WEST"]
                .map(|r| (r.to_string(), held.contains(&r)))
                .into(),
            current_role: crate::CurrentRole::Untested,
            database_roles_in_session: Default::default(),
        };
        let shared: Vec<(crate::ClassKey, Vec<Ident>)> = copies
            .iter()
            .map(|c| (c.key.clone(), c.roles.clone()))
            .collect();
        assert_eq!(
            shared,
            [
                (key(&["EAST"]), roles(&["BI_EAST", "BI_EAST_2"])),
                (key(&["WEST"]), roles(&["BI_WEST"])),
            ]
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
            .into_iter()
            .collect::<Vec<_>>()
        );
        let mut versions = Vec::new();
        for class in &copies {
            let copy = class.copy.as_ref().unwrap();
            assert_eq!(copy.key, class.key);
            let CopyOutcome::Staged(staged) = &copy.outcome else {
                panic!("{:?}", copy.outcome)
            };
            assert_eq!(staged.after, crate::class_version(&polled, &class.key));
            assert_ne!(staged.after, polled);
            versions.push(staged.after.clone());
        }
        assert_ne!(versions[0], versions[1]);
        let requests = requests.lock().unwrap();
        let copies_at: Vec<usize> = requests
            .iter()
            .enumerate()
            .filter(|(_, sql)| sql.starts_with("COPY INTO"))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(copies_at.len(), 2);
        for (at, role) in copies_at.into_iter().zip(["BI_WEST", "BI_EAST"]) {
            assert_eq!(requests[at - 4], format!("USE ROLE \"{role}\""));
            assert_eq!(requests[at - 3], "USE SECONDARY ROLES NONE");
            assert!(requests[at - 2].starts_with("SELECT CURRENT_ROLE()"));
            assert!(requests[at + 1].starts_with("SELECT CURRENT_ROLE()"));
        }
    }

    fn east_analysts(current: &str, database: &str, tested: &str) -> bool {
        current == "BI_EAST" && database == "SUPERHEAVY_TEST" && tested == "EAST_ANALYST"
    }

    #[tokio::test]
    async fn database_role_classes_are_probed_and_unloaded_in_the_tables_database() {
        use superheavy_core::policy::{Classification, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let mut state = class_state(&t, false, "7", "h1");
        if let TablePolicies::Read(read) = &mut state.policies
            && let Some(Classification::RoleOnly {
                roles,
                database_roles,
                ..
            }) = read.row_access.as_mut().map(|r| &mut r.classification)
        {
            *roles = BTreeSet::from(["WEST".to_string()]);
            *database_roles = BTreeSet::from(["EAST_ANALYST".to_string()]);
        }
        let (source, requests) =
            class_source_with_mapping_sibling(regions, east_analysts, state, false, true).await;
        let copies = source
            .class_copies(&t, &roles(&["BI_WEST", "BI_EAST"]), staging)
            .await
            .unwrap();
        let key = |west: bool, east: bool| crate::ClassKey {
            in_session: BTreeMap::from([("WEST".to_string(), west)]),
            current_role: crate::CurrentRole::Untested,
            database_roles_in_session: BTreeMap::from([("EAST_ANALYST".to_string(), east)]),
        };
        let keys: Vec<(crate::ClassKey, Vec<Ident>)> = copies
            .iter()
            .map(|c| (c.copy.as_ref().unwrap().key.clone(), c.roles.clone()))
            .collect();
        assert_eq!(
            keys,
            [
                (key(false, true), roles(&["BI_EAST"])),
                (key(true, false), roles(&["BI_WEST"])),
            ]
        );
        let requests = requests.lock().unwrap();
        let copies_at: Vec<usize> = requests
            .iter()
            .enumerate()
            .filter(|(_, sql)| sql.starts_with("COPY INTO"))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(copies_at.len(), 2);
        let probe = "SELECT CURRENT_ROLE(), IS_ROLE_IN_SESSION('WEST'), CURRENT_DATABASE(), \
                     IS_DATABASE_ROLE_IN_SESSION('EAST_ANALYST')";
        for (at, role) in copies_at.into_iter().zip(["BI_EAST", "BI_WEST"]) {
            assert_eq!(requests[at - 5], format!("USE ROLE \"{role}\""));
            assert_eq!(requests[at - 4], "USE SECONDARY ROLES NONE");
            assert_eq!(requests[at - 3], "USE DATABASE \"SUPERHEAVY_TEST\"");
            assert_eq!(requests[at - 2], probe);
            assert_eq!(requests[at + 1], probe);
        }
    }

    #[tokio::test]
    async fn a_class_session_whose_current_database_leaves_the_tables_fails_its_probe() {
        use superheavy_core::policy::{Classification, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let mut state = class_state(&t, false, "7", "h1");
        if let TablePolicies::Read(read) = &mut state.policies
            && let Some(Classification::RoleOnly { database_roles, .. }) =
                read.row_access.as_mut().map(|r| &mut r.classification)
        {
            *database_roles = BTreeSet::from(["EAST_ANALYST".to_string()]);
        }
        let other = TableRef {
            source: t.source.clone(),
            path: ["OTHER_DB", "M2_ADAPTER", "A"]
                .map(|p| Ident(p.into()))
                .to_vec(),
        };
        let (source, requests) =
            class_source_with_mapping_sibling(regions, east_analysts, state, false, true).await;
        let session_tests = crate::protected::RoleTests {
            roles: BTreeSet::new(),
            database_roles: BTreeSet::from(["EAST_ANALYST".to_string()]),
            tests_current_role: false,
            mapping_tables: Vec::new(),
        };
        let session = crate::classes::ClassSession {
            role: &Ident("BI_EAST".into()),
            tests: &session_tests,
            database: &other.path[0],
        };
        let result = session
            .run(&source.client, &["USE DATABASE \"SUPERHEAVY_TEST\""])
            .await;
        assert!(
            matches!(&result, Err(SourceError::Unexpected(why)) if why.contains("current database")),
            "{result:?}"
        );
        assert_eq!(unload(&requests), None);
    }

    #[tokio::test]
    async fn a_database_role_policy_stored_in_another_database_stages_no_class() {
        use superheavy_core::policy::{Classification, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let mut state = class_state(&t, false, "7", "h1");
        if let TablePolicies::Read(read) = &mut state.policies
            && let Some(access) = read.row_access.as_mut()
            && let Classification::RoleOnly { database_roles, .. } = &mut access.classification
        {
            *database_roles = BTreeSet::from(["EAST_ANALYST".to_string()]);
            access.policy.path[0] = Ident("GOVERNANCE".into());
        }
        let (source, requests) =
            class_source_with_mapping_sibling(regions, east_analysts, state, false, true).await;
        let refused = source.class_copies(&t, &roles(&["BI_EAST"]), staging).await;
        assert!(
            matches!(&refused, Err(SourceError::Policies { reason, .. }) if reason.contains("outside the table's database")),
            "{refused:?}"
        );
        assert_eq!(unload(&requests), None);
    }

    #[tokio::test]
    async fn class_copy_rejects_a_different_primary_role() {
        let t = table("M2_ADAPTER", "A");
        let (source, requests) = source(Account {
            resolve_role: str::to_ascii_uppercase,
            ignore_case: vec!["true"],
            in_session: regions,
            ..created_at(one_table_account("A", false), "0.000000100")
        })
        .await;
        let source = source.with_policy_states(Duration::from_secs(60));
        superheavy_core::policy::PolicyStates::new(&source.store)
            .write(&class_state(&t, false, "7", "h1"))
            .await
            .unwrap();

        let result = source.class_copies(&t, &roles(&["bi_east"]), staging).await;

        assert!(
            result.is_err() && unload(&requests).is_none(),
            "a request for bi_east must not stage a copy as BI_EAST: {result:?}"
        );
    }

    #[tokio::test]
    async fn a_mapping_table_replaced_since_the_policy_cycle_stages_no_class() {
        use superheavy_core::policy::{Classification, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let mut state = class_state(&t, false, "7", "h1");
        if let TablePolicies::Read(read) = &mut state.policies
            && let Some(Classification::RoleOnly { mapping_tables, .. }) =
                read.row_access.as_mut().map(|r| &mut r.classification)
        {
            mapping_tables[0].created_on = 2;
        }
        let (source, requests) = class_source(regions, state).await;
        let copies = source
            .class_copies(&t, &roles(&["BI_EAST"]), staging)
            .await
            .unwrap();
        assert!(matches!(
            &copies[0].copy,
            Err(SourceError::Policies { reason, .. }) if reason.contains("REGION_ROLES")
        ));
        assert_eq!(unload(&requests), None);
    }

    #[tokio::test]
    async fn a_class_whose_roles_change_during_its_unload_is_not_staged() {
        let t = table("M2_ADAPTER", "A");
        let (source, requests) = class_source(
            |current, tested, after_copy| match after_copy {
                false => regions(current, tested, after_copy),
                true => current == "BI_EAST" && matches!(tested, "EAST" | "WEST"),
            },
            class_state(&t, false, "7", "h1"),
        )
        .await;
        let copies = source
            .class_copies(&t, &roles(&["BI_EAST"]), staging)
            .await
            .unwrap();
        assert!(matches!(
            &copies[0].copy,
            Err(SourceError::ClassChanged(role)) if role.0 == "BI_EAST"
        ));
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.starts_with("COPY INTO"))
        );
    }

    #[tokio::test]
    async fn the_current_role_splits_classes_only_when_the_body_can_name_it() {
        let t = table("M2_ADAPTER", "A");
        let (source, _) = class_source(|_, _, _| false, class_state(&t, true, "7", "h1")).await;
        let copies = source
            .class_copies(&t, &roles(&["BI_ONE", "BI_TWO", "ADMIN"]), staging)
            .await
            .unwrap();
        let current: Vec<(crate::CurrentRole, Vec<Ident>)> = copies
            .iter()
            .map(|c| (c.key.current_role.clone(), c.roles.clone()))
            .collect();
        assert_eq!(
            current,
            [
                (crate::CurrentRole::Named("ADMIN".into()), roles(&["ADMIN"])),
                (crate::CurrentRole::Other, roles(&["BI_ONE", "BI_TWO"])),
            ]
        );
    }

    #[tokio::test]
    async fn class_copies_need_a_role_only_row_access_policy() {
        use superheavy_core::policy::{Classification, TablePolicies};
        let t = table("M2_ADAPTER", "A");
        let mut unclassifiable = class_state(&t, false, "7", "h1");
        if let TablePolicies::Read(read) = &mut unclassifiable.policies {
            read.row_access.as_mut().unwrap().classification = Classification::Unclassifiable {
                reason: "calls CURRENT_USER".into(),
            };
        }
        for state in [unclassifiable, policy_state(&t, 0, &["X"], &[])] {
            let (source, requests) = class_source(regions, state).await;
            assert!(matches!(
                source.class_copies(&t, &roles(&["BI_EAST"]), staging).await,
                Err(SourceError::Policies { .. })
            ));
            assert!(
                !requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|sql| sql.starts_with("USE ROLE"))
            );
        }
        let (source, requests) = class_source(regions, class_state(&t, false, "7", "h1")).await;
        assert!(matches!(
            source.full_copy(&t, &ObjectPath("staging".into())).await,
            Err(SourceError::Policies { .. })
        ));
        assert_eq!(unload(&requests), None);
    }

    #[tokio::test]
    async fn a_mapping_table_or_body_change_changes_every_class_version() {
        let t = table("M2_ADAPTER", "A");
        let (source, _) = class_source(regions, class_state(&t, false, "7", "h1")).await;
        let states = superheavy_core::policy::PolicyStates::new(&source.store);
        let poll = async || version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
        let key = crate::ClassKey {
            in_session: [("EAST".to_string(), true)].into(),
            current_role: crate::CurrentRole::Untested,
            database_roles_in_session: Default::default(),
        };
        let first = crate::class_version(&poll().await, &key);
        states
            .write(&class_state(&t, false, "8", "h1"))
            .await
            .unwrap();
        let mapped = crate::class_version(&poll().await, &key);
        states
            .write(&class_state(&t, false, "8", "h2"))
            .await
            .unwrap();
        let rewritten = crate::class_version(&poll().await, &key);
        assert_ne!(mapped, first);
        assert_ne!(rewritten, mapped);
        assert_ne!(rewritten, first);
    }

    #[tokio::test]
    async fn an_account_too_large_for_one_page_is_read_schema_by_schema() {
        let mut account_tables = with_dropped_on(recorded(include_str!(
            "../tests/recorded/show_tables_kinds.json"
        )));
        let row = account_tables.rows[0].clone();
        account_tables.rows = vec![row; 10_000];
        let (source, requests) = source(Account {
            account_tables,
            ..Account::default()
        })
        .await;
        source
            .check_siblings(&[table("M2_ADAPTER", "P_KINDS")])
            .await
            .unwrap();
        let requests = requests.lock().unwrap();
        assert!(requests.contains(&"SHOW SCHEMAS IN ACCOUNT LIMIT 10000".to_string()));
        assert!(
            requests.contains(
                &"SHOW TABLES HISTORY IN SCHEMA \"SUPERHEAVY_TEST\".\"M2_ADAPTER\" LIMIT 10000"
                    .to_string()
            )
        );
    }

    /// A state holding the copy `staged` of `table`.
    fn committed(table: &TableRef, staged: &superheavy_core::StagedCopy) -> TableState {
        let mut state = TableState::new(table.clone(), staged.read_at);
        state.begin_copy(staged.before_at);
        state
            .open_copy(Sighting {
                at: staged.before_at,
                version: Some(staged.before.clone()),
                confirms: false,
            })
            .unwrap();
        state
            .commit(
                staged,
                MirrorTable {
                    table: table.clone(),
                    iceberg: IcebergLocation("s3://mirror/a".into()),
                    snapshot: SnapshotId(1),
                },
                ObjectPath("manifest".into()),
            )
            .unwrap();
        state
    }

    /// A with a twin B, listed from the first switch on, of A's created_on and with `token`.
    fn twin_appears(
        token: fn(&str) -> &'static str,
    ) -> (Account, std::sync::Arc<std::sync::atomic::AtomicBool>) {
        let switched = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut account = one_table_account("A", false);
        let mut later = account.account_tables.clone();
        let name = later.columns.iter().position(|c| c == "name").unwrap();
        let mut twin = later.rows[0].clone();
        twin[name] = Some("B".into());
        later.rows.push(twin);
        account.later_account_tables = Some((switched.clone(), later));
        account.token = token;
        (account, switched)
    }

    /// The fake clock starts at 1000 and the first check reads it first, so a loss found by the
    /// second check dates from 1000. The poll that first carries it is never applied, as when
    /// the controller fails to store the state; the next poll must still carry it.
    #[tokio::test]
    async fn a_loss_whose_poll_is_never_applied_is_reported_again_until_a_copy_commits() {
        let (account, switched) =
            twin_appears(|call| if call.contains("\"B\"") { "5" } else { "7" });
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        let Ok(CopyOutcome::Staged(staged)) =
            source.full_copy(&a, &ObjectPath("staging".into())).await
        else {
            panic!("A has no sibling, so its copy stages");
        };
        let mut state = committed(&a, &staged);
        let before = source.poll(a_only).await.unwrap().remove(0);
        assert!(before.confirms && before.lost_since.is_none(), "{before:?}");
        state.observe(&before, None);
        let first = record(&before, None);
        switched.store(true, std::sync::atomic::Ordering::SeqCst);
        let unseen = source.poll(a_only).await.unwrap().remove(0);
        assert!(unseen.confirms, "{unseen:?}");
        state.observe(&unseen, Some(&first));
        let second = record(&unseen, Some(&first));

        source.check_siblings(a_only).await.unwrap();
        let discarded = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(discarded.lost_since, Some(SourceInstant(1_000)));
        let retried = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(
            retried.lost_since,
            Some(SourceInstant(1_000)),
            "{retried:?}"
        );
        state.observe(&retried, Some(&second));
        let revision = state.revision;
        state.observe(&retried, Some(&second));
        assert_eq!(
            state.revision, revision,
            "applying the loss again changes nothing"
        );
        let third = record(&retried, Some(&second));
        match watermark(&state, &third).await {
            Watermark::Copied { equal_at, .. } => {
                assert_eq!(equal_at, BTreeSet::from([staged.read_at]))
            }
            other => panic!("{other:?}"),
        }
        assert!(state.needs_copy());

        source.check_siblings(a_only).await.unwrap();
        let next_cycle = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(next_cycle.lost_since, Some(SourceInstant(1_000)));
        let Ok(CopyOutcome::Staged(_)) = source.full_copy(&a, &ObjectPath("recopy".into())).await
        else {
            panic!("B has another token, so the copy stages");
        };
        let during_copy = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(during_copy.lost_since, None, "{during_copy:?}");
        SourceAdapter::copy_ended(&source, &a, true);
        let after_copy = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(after_copy.lost_since, None, "{after_copy:?}");
    }

    /// The loss found by the second check dates from the first, at 1000. A copy stages with it,
    /// and the store that would record the copy fails, so the copy ends uncommitted.
    #[tokio::test]
    async fn a_staged_copy_whose_store_fails_leaves_the_loss_to_the_polls() {
        let (account, switched) =
            twin_appears(|call| if call.contains("\"B\"") { "5" } else { "7" });
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        let Ok(CopyOutcome::Staged(staged)) =
            source.full_copy(&a, &ObjectPath("staging".into())).await
        else {
            panic!("A has no sibling, so its copy stages");
        };
        let mut state = committed(&a, &staged);
        let before = source.poll(a_only).await.unwrap().remove(0);
        state.observe(&before, None);
        let first = record(&before, None);
        switched.store(true, std::sync::atomic::Ordering::SeqCst);
        let unseen = source.poll(a_only).await.unwrap().remove(0);
        assert!(unseen.confirms, "{unseen:?}");
        state.observe(&unseen, Some(&first));
        let second = record(&unseen, Some(&first));
        source.check_siblings(a_only).await.unwrap();

        let Ok(CopyOutcome::Staged(recopy)) =
            source.full_copy(&a, &ObjectPath("recopy".into())).await
        else {
            panic!("B has another token, so the copy stages");
        };
        assert_eq!(recopy.lost_since, Some(SourceInstant(1_000)));
        SourceAdapter::copy_ended(&source, &a, false);
        let next = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(next.lost_since, Some(SourceInstant(1_000)), "{next:?}");
        state.observe(&next, Some(&second));
        match watermark(&state, &record(&next, Some(&second))).await {
            Watermark::Copied { equal_at, .. } => {
                assert_eq!(equal_at, BTreeSet::from([staged.read_at]))
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_copy_that_does_not_stage_leaves_the_loss_reported() {
        let (account, switched) = twin_appears(|_| "7");
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        switched.store(true, std::sync::atomic::Ordering::SeqCst);
        source.check_siblings(a_only).await.unwrap();
        let discarded = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(discarded.lost_since, Some(SourceInstant(1_000)));
        let refused = source.full_copy(&a, &ObjectPath("staging".into())).await;
        assert!(
            matches!(refused, Err(SourceError::SharedVersion(_))),
            "{refused:?}"
        );
        let after = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(after.lost_since, Some(SourceInstant(1_000)), "{after:?}");
    }

    /// Databases SUPERHEAVY_TEST (live) and OLD_DB (dropped); schemas M2_ADAPTER and SPARE
    /// (live) and OTHER (dropped), every one created before the first check at 1000.
    fn baseline() -> Listing {
        (
            Ok(databases(&[
                ("SUPERHEAVY_TEST", "0.000000001", None),
                ("OLD_DB", "0.000000050", Some("0.000000060")),
            ])),
            Ok(schemas(&[
                ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
                (
                    "SUPERHEAVY_TEST",
                    "OTHER",
                    "0.000000080",
                    Some("0.000000090"),
                ),
                ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
            ])),
        )
    }

    fn baseline_with(schemas_after: &[(&str, &str, &str, Option<&str>)]) -> Listing {
        (baseline().0, Ok(schemas(schemas_after)))
    }

    /// The lost_since of a poll of A after a second check that lists `after` where the first
    /// listed the baseline. The first check is at 1000.
    async fn lost_after(after: Listing) -> Option<SourceInstant> {
        lost_between(baseline(), after).await
    }

    async fn lost_between(before: Listing, after: Listing) -> Option<SourceInstant> {
        lost_between_with(before, after, default_parameters())
            .await
            .0
    }

    /// The lost_since of `lost_between` with `parameters`, and the SHOW PARAMETERS statements
    /// the second check sent.
    async fn lost_between_with(
        before: Listing,
        after: Listing,
        parameters: Parameters,
    ) -> (Option<SourceInstant>, Vec<String>) {
        let account = Account {
            parameters,
            ..one_table_account("A", false)
        };
        *account.containers.lock().unwrap() = before;
        let containers = account.containers.clone();
        let (source, requests) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        let first = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(
            first.lost_since, None,
            "the first check has nothing to compare"
        );
        *containers.lock().unwrap() = after;
        let sent = statements(&requests);
        let checked = source.check_siblings(a_only).await;
        assert!(
            matches!(
                checked,
                Ok(()) | Err(SourceError::ContainersUnlisted { .. })
            ),
            "{checked:?}"
        );
        let read = requests.lock().unwrap()[sent..]
            .iter()
            .filter(|r| r.starts_with("SHOW PARAMETERS") && r.contains("RETENTION"))
            .cloned()
            .collect();
        (
            source.poll(a_only).await.unwrap().remove(0).lost_since,
            read,
        )
    }

    #[tokio::test]
    async fn a_dropped_schema_that_disappears_before_its_retention_ends_is_an_undrop() {
        let after = baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
        ]);
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    /// Sets the retention_time SHOW lists for the rows named `name`.
    fn retained(mut rows: Rows, name: &str, days: &str) -> Rows {
        let names = rows.columns.iter().position(|c| c == "name").unwrap();
        let retention = rows
            .columns
            .iter()
            .position(|c| c == "retention_time")
            .unwrap();
        for row in &mut rows.rows {
            if row[names].as_deref() == Some(name) {
                row[retention] = Some(days.into());
            }
        }
        rows
    }

    /// OTHER was dropped at 90 with no retention in a database and account with none, so it was
    /// purgeable before the first check at 1000 and can no longer be undropped. Finding that
    /// takes one statement for the account and one for OTHER's database.
    #[tokio::test]
    async fn a_dropped_schema_purged_after_its_retention_ended_is_no_undrop() {
        let (lost, read) =
            lost_between_with(other_retained("0"), other_gone(), no_retention()).await;
        assert_eq!(lost, None);
        assert_eq!(
            read,
            [
                "SHOW PARAMETERS LIKE '%DATA_RETENTION_TIME_IN_DAYS' IN ACCOUNT",
                r#"SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN DATABASE "SUPERHEAVY_TEST""#,
            ]
        );
    }

    /// The baseline with OTHER, dropped at 90, listed with `days` of retention.
    fn other_retained(days: &str) -> Listing {
        let (databases_before, schemas_before) = baseline();
        (
            databases_before,
            Ok(retained(schemas_before.unwrap(), "OTHER", days)),
        )
    }

    fn other_gone() -> Listing {
        baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
        ])
    }

    /// An account, and SUPERHEAVY_TEST in it, that set DATA_RETENTION_TIME_IN_DAYS to 0, with
    /// no minimum.
    fn no_retention() -> Parameters {
        retention("0", "0", Ok(("0", "ACCOUNT")))
    }

    /// Parameters with the account's DATA_RETENTION_TIME_IN_DAYS, its
    /// MIN_DATA_RETENTION_TIME_IN_DAYS, and SUPERHEAVY_TEST's DATA_RETENTION_TIME_IN_DAYS with
    /// the level it is set at.
    fn retention(account: &str, min: &str, database: Result<(&str, &str), &str>) -> Parameters {
        Parameters {
            account: Ok(parameters(&[
                ("DATA_RETENTION_TIME_IN_DAYS", account, "ACCOUNT"),
                ("MIN_DATA_RETENTION_TIME_IN_DAYS", min, "ACCOUNT"),
            ])),
            databases: vec![(
                "SUPERHEAVY_TEST",
                database
                    .map(|(days, level)| {
                        parameters(&[("DATA_RETENTION_TIME_IN_DAYS", days, level)])
                    })
                    .map_err(str::to_owned),
            )],
        }
    }

    /// OTHER is listed with 0 days, but SUPERHEAVY_TEST has 30 of its own, which OTHER inherits
    /// unless it set 0 itself, and the listing cannot tell which. OTHER, dropped at 90, can be
    /// undropped until 90 + 30 days.
    #[tokio::test]
    async fn a_listed_retention_shorter_than_its_databases_parameter_is_no_purge() {
        let (lost, _) = lost_between_with(
            other_retained("0"),
            other_gone(),
            retention("0", "0", Ok(("30", "DATABASE"))),
        )
        .await;
        assert_eq!(lost, Some(SourceInstant(1_000)));
    }

    /// OTHER is listed with 0 days and its database and account set 0, but the account keeps
    /// every object for at least 7 days.
    #[tokio::test]
    async fn a_minimum_retention_above_the_listed_one_is_no_purge() {
        let (lost, _) = lost_between_with(
            other_retained("0"),
            other_gone(),
            retention("0", "7", Ok(("0", "ACCOUNT"))),
        )
        .await;
        assert_eq!(lost, Some(SourceInstant(1_000)));
    }

    /// SUPERHEAVY_TEST sets nothing, so SHOW PARAMETERS IN DATABASE reports the account's 2
    /// days at level ACCOUNT, and OTHER inherits them through it.
    #[tokio::test]
    async fn a_schema_inherits_the_accounts_retention_through_its_database() {
        let (lost, _) = lost_between_with(
            other_retained("0"),
            other_gone(),
            retention("2", "0", Ok(("2", "ACCOUNT"))),
        )
        .await;
        assert_eq!(lost, Some(SourceInstant(1_000)));
    }

    /// OLD_DB was dropped at 60 and is listed with 0 days. It inherits the account's
    /// retention, so it is purged only when the account has none.
    #[tokio::test]
    async fn a_dropped_database_inherits_the_accounts_retention() {
        let old_db = |days: &str| -> Listing {
            let (databases, schemas) = baseline();
            (Ok(retained(databases.unwrap(), "OLD_DB", days)), schemas)
        };
        let gone = || -> Listing {
            (
                Ok(databases(&[("SUPERHEAVY_TEST", "0.000000001", None)])),
                baseline().1,
            )
        };
        let (lost, read) = lost_between_with(old_db("0"), gone(), no_retention()).await;
        assert_eq!(lost, None);
        assert_eq!(
            read,
            ["SHOW PARAMETERS LIKE '%DATA_RETENTION_TIME_IN_DAYS' IN ACCOUNT"],
            "a database needs no database parameter"
        );
        let (lost, _) = lost_between_with(
            old_db("0"),
            gone(),
            retention("1", "0", Ok(("0", "DATABASE"))),
        )
        .await;
        assert_eq!(lost, Some(SourceInstant(1_000)));
    }

    /// Each retention parameter that cannot be read leaves OTHER's purge unproven.
    #[tokio::test]
    async fn an_unreadable_retention_parameter_is_no_purge() {
        let mut unreadable = vec![
            retention("0", "0", Err("003001: SQL access control error")),
            retention("0", "0", Ok(("unlimited", "DATABASE"))),
            retention("0", "", Ok(("0", "ACCOUNT"))),
            Parameters {
                account: Err("003001: SQL access control error".into()),
                ..no_retention()
            },
            Parameters {
                account: Ok(parameters(&[("DATA_RETENTION_TIME_IN_DAYS", "0", "")])),
                ..no_retention()
            },
        ];
        unreadable.push(Parameters {
            databases: Vec::new(),
            ..no_retention()
        });
        for parameters in unreadable {
            let (lost, _) = lost_between_with(other_retained("0"), other_gone(), parameters).await;
            assert_eq!(lost, Some(SourceInstant(1_000)));
        }
    }

    /// No dropped container is gone after its listed retention, so the check reads no
    /// parameter.
    #[tokio::test]
    async fn a_check_with_no_retention_to_judge_reads_no_parameter() {
        let (lost, read) = lost_between_with(baseline(), baseline(), default_parameters()).await;
        assert_eq!(lost, None);
        assert!(read.is_empty(), "{read:?}");
        let (lost, read) = lost_between_with(baseline(), other_gone(), no_retention()).await;
        assert_eq!(
            lost,
            Some(SourceInstant(1_000)),
            "OTHER is listed with 1 day"
        );
        assert!(read.is_empty(), "{read:?}");
    }

    /// DB2 holds a dropped schema X. X can be undropped, swapped from and hidden again by
    /// dropping DB2, which hides X from SHOW SCHEMAS HISTORY.
    #[tokio::test]
    async fn a_dropped_schema_gone_with_its_database_is_an_undrop() {
        let with_db2 = |db2_dropped: Option<&str>, x: bool| {
            let mut listed = vec![
                ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
                (
                    "SUPERHEAVY_TEST",
                    "OTHER",
                    "0.000000080",
                    Some("0.000000090"),
                ),
                ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
            ];
            if x {
                listed.push(("DB2", "X", "0.000000045", Some("0.000000046")));
            }
            (
                Ok(databases(&[
                    ("SUPERHEAVY_TEST", "0.000000001", None),
                    ("OLD_DB", "0.000000050", Some("0.000000060")),
                    ("DB2", "0.000000040", db2_dropped),
                ])),
                Ok(schemas(&listed)),
            )
        };
        assert_eq!(
            lost_between(with_db2(None, true), with_db2(Some("0.000002000"), false)).await,
            Some(SourceInstant(1_000))
        );
        assert_eq!(
            lost_between(with_db2(None, true), with_db2(None, false)).await,
            Some(SourceInstant(1_000)),
            "X gone while DB2 stays live"
        );
    }

    /// B shares A's created_on with another change token and is written between the checks.
    #[tokio::test]
    async fn a_write_to_a_clone_sibling_with_another_token_is_no_loss() {
        static WRITTEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        let (mut account, switched) = twin_appears(|call| match call.contains("\"B\"") {
            false => "7",
            true if WRITTEN.load(std::sync::atomic::Ordering::SeqCst) => "6",
            true => "5",
        });
        switched.store(true, std::sync::atomic::Ordering::SeqCst);
        account.account_tables = account.later_account_tables.take().unwrap().1;
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        WRITTEN.store(true, std::sync::atomic::Ordering::SeqCst);
        source.check_siblings(a_only).await.unwrap();
        let poll = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(poll.lost_since, None, "{poll:?}");
        assert!(poll.confirms, "{poll:?}");
    }

    /// The undrop of a schema raises a loss since the first check, at 1000. The copy after it
    /// stages, so the loss leaves the polls and travels with the staged copy to whoever stores
    /// it, which keeps it whether or not the copy commits.
    #[tokio::test]
    async fn a_staged_copy_carries_the_loss_it_takes_from_the_polls() {
        let account = one_table_account("A", false);
        *account.containers.lock().unwrap() = baseline();
        let containers = account.containers.clone();
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        source.check_siblings(a_only).await.unwrap();
        *containers.lock().unwrap() = baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            ("SUPERHEAVY_TEST", "OTHER", "0.000000080", None),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
        ]);
        source.check_siblings(a_only).await.unwrap();
        let Ok(CopyOutcome::Staged(staged)) =
            source.full_copy(&a, &ObjectPath("staging".into())).await
        else {
            panic!("A has no sibling, so its copy stages");
        };
        assert_eq!(staged.lost_since, Some(SourceInstant(1_000)));
        let after = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(after.lost_since, None, "{after:?}");
    }

    #[tokio::test]
    async fn a_dropped_schema_dropped_again_is_an_undrop() {
        let after = baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            (
                "SUPERHEAVY_TEST",
                "OTHER",
                "0.000000080",
                Some("0.000002000"),
            ),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
        ]);
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    #[tokio::test]
    async fn a_live_schema_created_before_the_last_check_and_not_live_in_it_is_an_undrop() {
        let after = baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            (
                "SUPERHEAVY_TEST",
                "OTHER",
                "0.000000080",
                Some("0.000000090"),
            ),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000085", None),
            ("SUPERHEAVY_TEST", "H", "0.000000070", None),
        ]);
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    #[tokio::test]
    async fn a_dropped_schema_undropped_and_renamed_over_a_dropped_name_is_an_undrop() {
        let after = baseline_with(&[
            ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
            (
                "SUPERHEAVY_TEST",
                "SPARE",
                "0.000000085",
                Some("0.000002000"),
            ),
            ("SUPERHEAVY_TEST", "SPARE", "0.000000080", None),
        ]);
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    #[tokio::test]
    async fn a_dropped_database_dropped_again_is_an_undrop() {
        let mut after = baseline();
        after.0 = Ok(databases(&[
            ("SUPERHEAVY_TEST", "0.000000001", None),
            ("OLD_DB", "0.000000050", Some("0.000002000")),
        ]));
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    #[tokio::test]
    async fn an_incomplete_container_listing_counts_as_an_undrop() {
        let full: Vec<(&str, &str, Option<&str>)> =
            vec![("X", "0.000000001", Some("0.000000002")); SHOW_LIMIT];
        let after = (Ok(databases(&full)), baseline().1);
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    #[tokio::test]
    async fn a_failed_container_listing_counts_as_an_undrop() {
        let after = (baseline().0, Err("000606".to_string()));
        assert_eq!(lost_after(after).await, Some(SourceInstant(1_000)));
    }

    fn statements(requests: &crate::fake::Requests) -> usize {
        requests.lock().unwrap().len()
    }

    /// Container history fails at three checks in a row, for databases and then for schemas, and
    /// lists again at the fourth. Polls give up on A from the last check that listed them
    /// throughout, no copy sends a statement until history lists again, and then one copy
    /// settles the loss.
    #[tokio::test]
    async fn container_history_that_keeps_failing_holds_copies_without_a_statement_until_it_lists()
    {
        let account = one_table_account("A", false);
        *account.containers.lock().unwrap() = baseline();
        let containers = account.containers.clone();
        let (source, requests) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        let staging = ObjectPath("staging".into());
        source.check_siblings(a_only).await.unwrap();
        assert_eq!(source.poll(a_only).await.unwrap()[0].lost_since, None);
        let Ok(CopyOutcome::Staged(_)) = source.full_copy(&a, &staging).await else {
            panic!("a copy stages while history lists");
        };
        SourceAdapter::copy_ended(&source, &a, true);

        let mut unlisted_since = None;
        for failing in [
            (Err("000606".to_string()), baseline().1),
            (baseline().0, Err("000606".to_string())),
            (Err("000606".to_string()), Err("000606".to_string())),
        ] {
            *containers.lock().unwrap() = failing;
            let checked = source.check_siblings(a_only).await;
            let Err(SourceError::ContainersUnlisted { since, failure }) = &checked else {
                panic!("{checked:?}");
            };
            assert!(failure.contains("000606"), "{failure}");
            assert_eq!(*unlisted_since.get_or_insert(*since), *since, "one streak");
            let polled = source.poll(a_only).await.unwrap().remove(0);
            assert_eq!(polled.lost_since, Some(SourceInstant(1_000)), "{polled:?}");
            let sent = statements(&requests);
            let held = source.full_copy(&a, &staging).await;
            assert!(
                matches!(&held, Err(SourceError::ContainersUnlisted { since, .. }) if Some(*since) == unlisted_since),
                "{held:?}"
            );
            assert_eq!(statements(&requests), sent, "a held copy sends nothing");
        }

        *containers.lock().unwrap() = baseline();
        source.check_siblings(a_only).await.unwrap();
        let polled = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(polled.lost_since, Some(SourceInstant(1_000)));
        let Ok(CopyOutcome::Staged(recopy)) = source.full_copy(&a, &staging).await else {
            panic!("copies resume once history lists");
        };
        assert_eq!(recopy.lost_since, Some(SourceInstant(1_000)));
        SourceAdapter::copy_ended(&source, &a, true);
        source.check_siblings(a_only).await.unwrap();
        let settled = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(settled.lost_since, None, "{settled:?}");
        assert!(settled.confirms);
    }

    #[tokio::test]
    async fn the_first_failed_history_census_cannot_confirm() {
        let account = one_table_account("A", false);
        let mut unrestricted = Vec::new();
        for failures in [(true, false), (false, true)] {
            let (databases, schemas) = baseline();
            let failure = || Err("000606 not authorized".to_string());
            *account.containers.lock().unwrap() = (
                if failures.0 { failure() } else { databases },
                if failures.1 { failure() } else { schemas },
            );
            let (source, _) = source(Account {
                containers: account.containers.clone(),
                ..one_table_account("A", false)
            })
            .await;
            let a = [table("M2_ADAPTER", "A")];
            assert!(matches!(
                source.check_siblings(&a).await,
                Err(SourceError::ContainersUnlisted { .. })
            ));
            let poll = source.poll(&a).await.unwrap().remove(0);
            if poll.confirms && poll.lost_since.is_none() {
                unrestricted.push((failures, poll));
            }
        }
        assert!(
            unrestricted.is_empty(),
            "failed first censuses provided unrestricted confirmations: {unrestricted:?}"
        );
    }

    #[tokio::test]
    async fn history_failing_from_the_first_check_holds_copies_and_keeps_the_loss() {
        let account = one_table_account("A", false);
        *account.containers.lock().unwrap() = (Err("000606".to_string()), baseline().1);
        let containers = account.containers.clone();
        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        let staging = ObjectPath("staging".into());
        let checked = source.check_siblings(a_only).await;
        assert!(
            matches!(checked, Err(SourceError::ContainersUnlisted { .. })),
            "{checked:?}"
        );
        let held = source.full_copy(&a, &staging).await;
        assert!(
            matches!(held, Err(SourceError::ContainersUnlisted { .. })),
            "{held:?}"
        );
        let polled = source.poll(a_only).await.unwrap().remove(0);
        assert!(!polled.confirms, "{polled:?}");
        let second = source.check_siblings(a_only).await;
        assert!(
            matches!(second, Err(SourceError::ContainersUnlisted { .. })),
            "{second:?}"
        );
        let polled2 = source.poll(a_only).await.unwrap().remove(0);
        assert!(!polled2.confirms, "{polled2:?}");
        assert!(polled2.lost_since.is_some(), "{polled2:?}");
        *containers.lock().unwrap() = baseline();
        source.check_siblings(a_only).await.unwrap();
        let polled3 = source.poll(a_only).await.unwrap().remove(0);
        assert_eq!(polled3.lost_since, polled2.lost_since);
    }

    #[tokio::test]
    async fn a_copy_preparing_when_history_fails_must_not_unload() {
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        let gate = std::sync::Mutex::new(Some((started, held)));
        let account = one_table_account("A", false);
        *account.containers.lock().unwrap() = baseline();
        let containers = account.containers.clone();
        let (source, requests, _) = source_before(account, move |sql| {
            let gate = if sql.starts_with("SHOW TABLES IN SCHEMA") {
                gate.lock().unwrap().take()
            } else {
                None
            };
            Box::pin(async {
                if let Some((started, held)) = gate {
                    started.send(()).unwrap();
                    held.await.unwrap();
                }
            })
        })
        .await;
        let a = table("M2_ADAPTER", "A");
        let tables = std::slice::from_ref(&a);
        source.check_siblings(tables).await.unwrap();
        let staging = ObjectPath("staging".into());
        let (_, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(source.full_copy(&a, &staging), async {
                waiting.await.unwrap();
                containers.lock().unwrap().0 = Err("000606 not authorized".into());
                let failed = source.check_siblings(tables).await;
                release.send(()).unwrap();
                assert!(matches!(
                    failed,
                    Err(SourceError::ContainersUnlisted { .. })
                ));
            })
        })
        .await
        .unwrap();
        let sent = requests.lock().unwrap();
        let unloads = sent
            .iter()
            .filter(|sql| sql.starts_with("COPY INTO"))
            .count();
        assert_eq!(unloads, 0, "sent COPY INTO after history failed");
    }

    #[tokio::test]
    async fn successful_poll_and_unload_timeouts_on_the_wire() {
        let (source, _, timeouts) = source_before(one_table_account("A", false), |_| {
            Box::pin(std::future::ready(()))
        })
        .await;
        let a = table("M2_ADAPTER", "A");
        let tables = std::slice::from_ref(&a);
        source.check_siblings(tables).await.unwrap();
        timeouts.lock().unwrap().clear();
        source.poll(tables).await.unwrap();
        let poll = std::mem::take(&mut *timeouts.lock().unwrap());
        assert!(
            poll.iter()
                .any(|(sql, _)| sql.contains("SYSTEM$LAST_CHANGE_COMMIT_TIME"))
        );
        assert!(poll.iter().all(|(_, seconds)| *seconds == 120), "{poll:?}");
        let copied = source.full_copy(&a, &ObjectPath("staging".into())).await;
        assert!(matches!(copied, Ok(CopyOutcome::Staged(_))), "{copied:?}");
        let sent = timeouts.lock().unwrap();
        let unloads: Vec<_> = sent
            .iter()
            .filter(|(sql, _)| sql.contains("COPY INTO"))
            .collect();
        assert_eq!(unloads.len(), 1);
        assert_eq!(unloads[0].1, 600);
    }

    /// A census connection's failure can name its role, so only the code is kept.
    #[tokio::test]
    async fn a_failed_container_listing_on_the_census_connection_keeps_only_the_code() {
        let account = one_table_account("A", false);
        let listed = account.account_tables.clone();
        let (source, _) = source(account).await;
        let (census, _) = crate::fake::fake_account(move |sql| {
            if sql == CASE {
                Ok(rows(
                    &["key", "value"],
                    &[&["QUOTED_IDENTIFIERS_IGNORE_CASE", "false"]],
                ))
            } else if sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000" {
                Ok(listed.clone())
            } else {
                Err("003001 Insufficient privileges for role SECRET_ROLE".into())
            }
        })
        .await;
        let source = source.with_census_client(census);
        let a = table("M2_ADAPTER", "A");
        let checked = source.check_siblings(std::slice::from_ref(&a)).await;
        let Err(SourceError::ContainersUnlisted { failure, .. }) = &checked else {
            panic!("{checked:?}");
        };
        assert!(failure.contains("003001"), "{failure}");
        assert!(!failure.contains("SECRET_ROLE"), "{failure}");
    }

    /// Every statement a poll sends, the class mapping reads included, asks Snowflake to cancel
    /// it at the limit the source reports; a copy's unload keeps the longer default.
    #[tokio::test]
    async fn poll_statements_carry_the_limit_the_source_reports() {
        let (source, _) = source(one_table_account("A", false)).await;
        assert_eq!(
            SourceAdapter::poll_statement_limit(&source),
            Some(Duration::from_secs(120))
        );
        let (client, _, timeouts) =
            crate::fake::fake_account_timed(|sql| Err(format!("002003 {sql}"))).await;
        let limited = SnowflakeSource::new(
            client,
            SourceId("s".into()),
            superheavy_store::MemoryStore::default(),
            Stage {
                database: Ident("D".into()),
                schema: Ident("S".into()),
                name: Ident("STAGE".into()),
                kind: crate::StageKind::Internal,
            },
        );
        let _ = limited.poll(&[table("M2_ADAPTER", "A")]).await;
        let _ = limited
            .mappings_unchanged(
                &[superheavy_core::policy::MappingTable {
                    table: table("M2_ADAPTER", "M"),
                    created_on: 0,
                    change_token: "7".into(),
                }],
                SourceInstant(1),
            )
            .await;
        let _ = limited.client.query("SELECT 1", &[]).await;
        let sent = timeouts.lock().unwrap().clone();
        let (polled, other) = sent.split_at(sent.len() - 1);
        assert!(polled.len() >= 2, "{sent:?}");
        assert!(
            polled.iter().all(|(_, timeout)| *timeout == 120),
            "{sent:?}"
        );
        assert_eq!(other, [("SELECT 1".to_string(), 600)]);
    }

    #[tokio::test]
    async fn plain_drops_creates_and_renames_of_containers_are_no_undrop() {
        let renamed_database = (
            Ok(databases(&[
                ("RENAMED", "0.000000001", None),
                ("OLD_DB", "0.000000050", Some("0.000000060")),
            ])),
            Ok(schemas(&[
                ("RENAMED", "M2_ADAPTER", "0.000000001", None),
                ("RENAMED", "OTHER", "0.000000080", Some("0.000000090")),
                ("RENAMED", "SPARE", "0.000000085", None),
            ])),
        );
        for (change, after) in [
            ("nothing", baseline()),
            (
                "SPARE dropped and NEW created",
                baseline_with(&[
                    ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
                    (
                        "SUPERHEAVY_TEST",
                        "OTHER",
                        "0.000000080",
                        Some("0.000000090"),
                    ),
                    (
                        "SUPERHEAVY_TEST",
                        "SPARE",
                        "0.000000085",
                        Some("0.000002000"),
                    ),
                    ("SUPERHEAVY_TEST", "NEW", "0.000002000", None),
                ]),
            ),
            (
                "SPARE renamed",
                baseline_with(&[
                    ("SUPERHEAVY_TEST", "M2_ADAPTER", "0.000000001", None),
                    (
                        "SUPERHEAVY_TEST",
                        "OTHER",
                        "0.000000080",
                        Some("0.000000090"),
                    ),
                    ("SUPERHEAVY_TEST", "SPARE_2", "0.000000085", None),
                ]),
            ),
            ("the database renamed", renamed_database),
        ] {
            assert_eq!(lost_after(after).await, None, "{change}");
        }
    }

    #[tokio::test]
    async fn a_census_connection_that_ignores_identifier_case_fails_every_check_naming_a_lowercase_twin()
     {
        let account = one_table_account("A", false);
        let mut listed = account.account_tables.clone();
        let name = listed.columns.iter().position(|c| c == "name").unwrap();
        let mut twin = listed.rows[0].clone();
        twin[name] = Some("a".into());
        listed.rows.push(twin);
        let (source, _) = source(account).await;
        let (census, _) = crate::fake::fake_account(move |sql| {
            if sql == CASE {
                Ok(rows(
                    &["key", "value"],
                    &[&["QUOTED_IDENTIFIERS_IGNORE_CASE", "true"]],
                ))
            } else if sql == "SHOW TABLES HISTORY IN ACCOUNT LIMIT 10000" {
                Ok(listed.clone())
            } else {
                Err("000606".into())
            }
        })
        .await;
        let source = source.with_census_client(census);
        let a = table("M2_ADAPTER", "A");
        let a_only = std::slice::from_ref(&a);
        let checked = source.check_siblings(a_only).await;
        assert!(
            matches!(checked, Err(SourceError::IdentifiersIgnoreCase { .. })),
            "{checked:?}"
        );
        assert!(!source.poll(a_only).await.unwrap()[0].confirms);
        let copy = source.full_copy(&a, &ObjectPath("staging".into())).await;
        assert!(
            matches!(copy, Err(SourceError::IdentifiersIgnoreCase { .. })),
            "{copy:?}"
        );
    }

    #[tokio::test]
    async fn a_poll_spanning_a_settled_loss_neither_reuses_nor_stores_a_count() {
        use std::future::{Future, poll_fn};
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::Poll as TaskPoll;

        let switched = std::sync::Arc::new(AtomicBool::new(false));
        let mut account = one_table_account("A", false);
        let mut later = account.account_tables.clone();
        let name = later.columns.iter().position(|c| c == "name").unwrap();
        let mut twin = later.rows[0].clone();
        twin[name] = Some("B".into());
        later.rows.push(twin);
        account.later_account_tables = Some((switched.clone(), later));
        account.token = |call| if call.contains("\"B\"") { "5" } else { "7" };

        let (source, _) = source(account).await;
        let a = table("M2_ADAPTER", "A");
        let tables = std::slice::from_ref(&a);
        let path: [Ident; 3] = a.path.clone().try_into().unwrap();
        source.check_siblings(tables).await.unwrap();
        let first = source.poll(tables).await.unwrap();
        assert_eq!(present_rows(&first[0]), None);
        let mut in_flight = std::pin::pin!(source.poll(tables));
        poll_fn(|cx| {
            assert!(in_flight.as_mut().poll(cx).is_pending());
            TaskPoll::Ready(())
        })
        .await;

        switched.store(true, Ordering::SeqCst);
        source.check_siblings(tables).await.unwrap();
        let loss = siblings::claim(source.census.lock().unwrap().as_mut().unwrap(), &path);
        assert!(loss.is_some());
        source.copy_ended(&a, true);
        assert!(
            !source
                .census
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .lost
                .contains_key(&path)
        );

        let crossing = in_flight.await.unwrap();
        assert_eq!(crossing[0].lost_since, None);
        assert_eq!(present_rows(&crossing[0]), None, "{crossing:?}");
        let first_after = source.poll(tables).await.unwrap();
        assert_eq!(present_rows(&first_after[0]), None, "{first_after:?}");
        let second_after = source.poll(tables).await.unwrap();
        assert_eq!(present_rows(&second_after[0]), Some(0), "{second_after:?}");
    }

    #[tokio::test]
    async fn a_copy_naming_a_lowercase_column_fails_closed_when_quoted_names_ignore_case() {
        let (source, requests) = source(Account {
            ignore_case: vec!["true"; 64],
            ..one_table_account("LOWER_T", false)
        })
        .await;
        let t = table("M2_ADAPTER", "LOWER_T");
        let copy = source.full_copy(&t, &ObjectPath("staging".into())).await;
        let requests = requests.lock().unwrap();
        let sent = requests.iter().find(|sql| sql.starts_with("COPY INTO"));
        assert!(
            matches!(copy, Err(SourceError::IdentifiersIgnoreCase { .. })),
            "copy {copy:?}; asked QUOTED_IDENTIFIERS_IGNORE_CASE: {}; sent on the ignore-case session: {sent:?}",
            requests.iter().any(|r| r == CASE)
        );
    }

    #[tokio::test]
    async fn a_census_naming_a_lowercase_database_fails_closed_when_quoted_names_ignore_case() {
        let names: Vec<String> = (0..10_000).map(|i| format!("S{i}")).collect();
        let listed: Vec<(&str, &str, &str, Option<&str>)> = names
            .iter()
            .map(|s| ("SUPERHEAVY_TEST", s.as_str(), "0.000000001", None))
            .collect();
        let account = Account {
            ignore_case: vec!["true"; 64],
            containers: std::sync::Arc::new(std::sync::Mutex::new((
                Ok(databases(&[
                    ("SUPERHEAVY_TEST", "0.000000001", None),
                    ("mydb", "0.000000002", None),
                    ("MYDB", "0.000000003", None),
                ])),
                Ok(schemas(&listed)),
            ))),
            ..Account::default()
        };
        let (source, requests) = source(account).await;
        let checked = source
            .check_siblings(&[table("M2_ADAPTER", "P_KINDS")])
            .await;
        let requests = requests.lock().unwrap();
        let sent = requests
            .iter()
            .find(|sql| sql.contains(r#"IN DATABASE "mydb""#));
        assert!(
            matches!(checked, Err(SourceError::IdentifiersIgnoreCase { .. })) || sent.is_none(),
            "check {checked:?}; asked QUOTED_IDENTIFIERS_IGNORE_CASE: {}; sent on the ignore-case session: {sent:?}",
            requests.iter().any(|r| r == CASE)
        );
    }

    #[tokio::test]
    async fn a_paged_census_naming_a_lowercase_database_reports_that_quoted_names_ignore_case() {
        let names: Vec<String> = (0..10_000).map(|i| format!("S{i}")).collect();
        let listed: Vec<(&str, &str, &str, Option<&str>)> = names
            .iter()
            .map(|s| ("SUPERHEAVY_TEST", s.as_str(), "0.000000001", None))
            .collect();
        let account = Account {
            ignore_case: vec!["true"; 64],
            containers: std::sync::Arc::new(std::sync::Mutex::new((
                Ok(databases(&[
                    ("SUPERHEAVY_TEST", "0.000000001", None),
                    ("mydb", "0.000000002", None),
                ])),
                Ok(schemas(&listed)),
            ))),
            ..Account::default()
        };
        let (source, requests) = source(account).await;
        let checked = source
            .check_siblings(&[table("M2_ADAPTER", "P_KINDS")])
            .await;
        assert!(
            matches!(&checked, Err(SourceError::IdentifiersIgnoreCase { user }) if user == "U"),
            "{checked:?}"
        );
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|sql| sql.contains(r#"IN DATABASE "mydb""#))
        );
        assert!(matches!(
            source.require_containers_listed(),
            Err(SourceError::ContainersUnlisted { .. })
        ));
    }

    #[test]
    fn only_ascii_names_without_lowercase_letters_skip_the_case_check() {
        let upper_ascii_only = |s: &str| s.chars().all(|c| c.is_ascii() && !c.is_ascii_lowercase());
        let cases = [
            "",
            "A",
            "a",
            "Ab",
            "aB",
            "P_KINDS",
            "A B",
            "A\tB",
            "A\nB",
            "A\"B",
            "\"",
            "\"\"",
            "A$1_",
            "1",
            "_",
            "-",
            "A.B",
            "A'B",
            "A\\B",
            "\u{0}",
            "\u{7f}",
            "Ä",
            "ä",
            "ǅ",
            "ß",
            "İ",
            "ı",
            "\u{FF21}",
            "\u{FF41}",
            "\u{1D400}",
            "A\u{0301}",
            "Ω",
            "ω",
            "ﬀ",
            "ǈ",
            "ɐ",
            "ꞵ",
            "abc",
            "ABC",
            "ABc",
            "zZ",
            "Z",
            "z",
            "@",
            "[",
            "`",
            "{",
        ];
        for name in cases {
            let ident = Ident(name.into());
            assert_eq!(case_stable([&ident]), upper_ascii_only(name), "{name:?}");
        }
        for b in 0u8..=0x7f {
            let name = (b as char).to_string();
            let ident = Ident(name.clone());
            assert_eq!(
                case_stable([&ident]),
                !(b as char).is_ascii_lowercase(),
                "{b:#x}"
            );
        }
        let (a, b) = (Ident("A".into()), Ident("b".into()));
        assert!(!case_stable([&a, &b]));
        assert!(case_stable(std::iter::empty::<&Ident>()));
    }
}
