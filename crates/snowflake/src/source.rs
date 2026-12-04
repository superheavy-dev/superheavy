use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, ObjectPath, ObjectStore, Observed, Poll, SourceAdapter,
    SourceId, SourceInstant, SourceVersion, StoreError, TableRef,
};

use crate::metadata::{self, ShowColumn, TableFacts};
use crate::siblings::{self, Census, ListedTable, Standing};
use crate::{Client, Rows, Stage};

const TOKENS_PER_SELECT: usize = 100;
const SHOW_LIMIT: usize = 10_000;
const DOES_NOT_EXIST: [&str; 2] = ["002003", "002043"];
const SERVER_NOW: &str = "DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())";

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
/// brings them back, so a sibling can appear between two checks. A poll after a check that
/// lists a sibling the check before it did not reports the table lost since that earlier check,
/// and so does the first poll after a check that is the first to see a table.
///
/// SHOW TABLES HISTORY lists only the tables the connection's role can see, so a clone in a
/// database hidden from that role can be swapped in unseen. The checks need a role that can see
/// every database a swap could come from: give them the policy-reader role's connection with
/// [`SnowflakeSource::with_census_client`]. A narrower role leaves this window open.
pub struct SnowflakeSource<S> {
    pub(crate) client: Client,
    census_client: Option<Client>,
    source: SourceId,
    pub(crate) store: S,
    pub(crate) stage: Stage,
    pub(crate) http: reqwest::Client,
    pub(crate) sibling_check_every: Duration,
    pub(crate) census: Mutex<Option<Census>>,
}

pub(crate) struct Observation {
    pub facts: TableFacts,
    pub token: String,
    pub at: SourceInstant,
    pub version: SourceVersion,
    pub confirms: bool,
}

impl Observation {
    pub(crate) fn data_version(&self) -> SourceVersion {
        self.facts.version(&self.token)
    }
}

impl<S> SnowflakeSource<S> {
    /// Reads the tables of `source`, whose paths are database, schema and table names.
    pub fn new(client: Client, source: SourceId, store: S, stage: Stage) -> Self {
        Self {
            client,
            census_client: None,
            source,
            store,
            stage,
            http: reqwest::Client::new(),
            sibling_check_every: Duration::from_secs(60),
            census: Mutex::new(None),
        }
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

    /// Lists the account for sibling checks through `client` instead of the connection that
    /// reads the tables.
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
        let (requested_at, ()) = tokio::try_join!(
            server_now(&self.client),
            self.require_case_sensitive_identifiers()
        )?;
        let mut schemas: BTreeMap<(&Ident, &Ident), BTreeSet<&Ident>> = BTreeMap::new();
        for table in tables {
            let [database, schema, name] = self.path(table)?;
            schemas.entry((database, schema)).or_default().insert(name);
        }
        let facts = self.read_facts(&schemas).await?;
        let present: Vec<[&Ident; 3]> = facts.keys().copied().collect();
        let mut tokens: HashMap<[&Ident; 3], (SourceInstant, String)> = HashMap::new();
        for batch in present.chunks(TOKENS_PER_SELECT) {
            let (at, read) = read_tokens(&self.client, requested_at, batch).await?;
            tokens.extend(batch.iter().copied().zip(read.into_iter().map(|t| (at, t))));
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
                        let held = facts_again
                            .get(&path)
                            .is_some_and(|again| again.version(&token) == facts.version(&token));
                        let confirms = held
                            && standing == Standing::Clean
                            && census.as_ref().is_some_and(|census| {
                                siblings::in_cycle(census, self.sibling_check_every, requested_at)
                                    && siblings::in_cycle(census, self.sibling_check_every, at)
                            });
                        Observation {
                            facts: facts.clone(),
                            token,
                            at,
                            version,
                            confirms,
                        }
                    })
                })
                .collect::<Vec<_>>()
        };
        self.require_case_sensitive_identifiers().await?;
        Ok((requested_at, observed))
    }

    pub(crate) async fn verdict(
        &self,
        table: &TableRef,
        before: &Observation,
        reasons: Vec<Ineligible>,
    ) -> Result<CopyOutcome, SourceError> {
        let (_, observed) = self.observe(std::slice::from_ref(table)).await?;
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
    /// table only within one interval after this check, so it must run on that clock.
    pub async fn check_siblings(&self, tables: &[TableRef]) -> Result<(), SourceError> {
        let paths: Vec<[Ident; 3]> = tables
            .iter()
            .map(|t| self.path(t).map(|p| p.map(Clone::clone)))
            .collect::<Result<_, _>>()?;
        let mut census = self.sibling_census(&paths).await?;
        let mut stored = self.census.lock().expect("census lock");
        siblings::follow(stored.take(), &mut census);
        *stored = Some(census);
        Ok(())
    }

    pub(crate) async fn sibling_census(&self, paths: &[[Ident; 3]]) -> Result<Census, SourceError> {
        let (at, ()) = tokio::try_join!(
            server_now(&self.client),
            self.require_case_sensitive_identifiers()
        )?;
        let census_client = self.census_client.as_ref().unwrap_or(&self.client);
        let listed = account_tables(census_client).await?;
        let wanted = siblings::tokens_to_read(paths, &listed);
        let refs: Vec<[&Ident; 3]> = wanted.iter().map(|p| p.each_ref()).collect();
        let mut tokens = HashMap::new();
        for batch in refs.chunks(TOKENS_PER_SELECT) {
            let (_, read) = read_tokens(census_client, at, batch).await?;
            tokens.extend(batch.iter().map(|p| p.map(Clone::clone)).zip(read));
        }
        self.require_case_sensitive_identifiers().await?;
        Ok(siblings::census(at, paths, &listed, &tokens))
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
            let page = match self.client.query_rows(&show, &[]).await {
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
                    .client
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
        let rows = self
            .client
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
                user: self.client.user().to_string(),
            }),
            other => Err(SourceError::Unexpected(format!(
                "QUOTED_IDENTIFIERS_IGNORE_CASE is {other:?}"
            ))),
        }
    }

    async fn show_columns(&self, sql: &str) -> Result<Rows, SourceError> {
        let result = self.client.query_rows(sql, &[]).await?;
        if result.rows.len() >= SHOW_LIMIT {
            return Err(SourceError::Unexpected(format!(
                "{sql} returned {} rows, the most SHOW returns",
                result.rows.len()
            )));
        }
        Ok(result)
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
    let parse =
        |rows: &Rows| metadata::parse_show_tables_history(rows).map_err(SourceError::Unexpected);
    let all = client
        .query_rows(
            &format!("SHOW TABLES HISTORY IN ACCOUNT LIMIT {SHOW_LIMIT}"),
            &[],
        )
        .await?;
    if all.rows.len() < SHOW_LIMIT {
        return parse(&all);
    }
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
        let (requested_at, observed) = self.observe(tables).await?;
        let mut census = self.census.lock().expect("census lock");
        Ok(tables
            .iter()
            .zip(observed)
            .map(|(table, observation)| {
                let lost_since = census.as_mut().and_then(|census| {
                    let path = self.path(table).expect("observed above").map(Clone::clone);
                    census.lost.remove(&path)
                });
                match observation {
                    Some(o) => Poll {
                        table: table.clone(),
                        requested_at,
                        observed_at: o.at,
                        confirms: o.confirms,
                        observed: Observed::Present {
                            version: o.version,
                            rows: o.facts.table.rows,
                        },
                        lost_since,
                    },
                    None => Poll {
                        table: table.clone(),
                        requested_at,
                        observed_at: requested_at,
                        confirms: false,
                        observed: Observed::Missing,
                        lost_since,
                    },
                }
            })
            .collect())
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        self.copy(table, staging).await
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
        let clock = std::sync::atomic::AtomicI64::new(1_000);
        let ignore_case = std::sync::Mutex::new(account.ignore_case);
        let schema_reads = std::sync::atomic::AtomicUsize::new(0);
        let column_reads = std::sync::atomic::AtomicUsize::new(0);
        let (client, requests) = crate::fake::fake_account(move |sql| {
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
            } else if sql.starts_with("SHOW COLUMNS IN TABLE") {
                let mut columns =
                    recorded(include_str!("../tests/recorded/show_columns_kinds.json"));
                let reads = column_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let added = account.column_added_after_first_read && reads > 0;
                for (table, column) in [("A", "X"), ("B", "X"), ("CASE_T", "a"), ("CASE_T", "A")]
                    .into_iter()
                    .chain(added.then_some(("A", "Y")))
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
                let mut row = vec![read_at.to_string()];
                row.extend(
                    calls
                        .split(", ")
                        .map(|call| (account.token)(call).to_string()),
                );
                let row: Vec<&str> = row.iter().map(String::as_str).collect();
                rows(&["NOW"], &[&row])
            } else if sql.starts_with("ALTER SESSION SET") || sql.starts_with("REMOVE @") {
                rows(&["status"], &[])
            } else if sql.starts_with("COPY INTO") {
                rows(&["FILE_NAME", "FILE_SIZE", "ROW_COUNT"], &[])
            } else {
                panic!("unexpected statement {sql}")
            })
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

    fn table(schema: &str, name: &str) -> TableRef {
        TableRef {
            source: SourceId("s".into()),
            path: ["SUPERHEAVY_TEST", schema, name]
                .map(|p| Ident(p.into()))
                .to_vec(),
        }
    }

    #[tokio::test]
    async fn a_poll_reports_the_server_instant_read_before_its_first_read() {
        let (source, requests) = source(Account::default()).await;
        let polls = source
            .poll(&[table("M2_ADAPTER", "P_KINDS")])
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
        assert_eq!(again.lost_since, None, "reported once: {again:?}");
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
                    source.poll(&[table("M2_ADAPTER", "P_KINDS")]).await,
                    Err(SourceError::IdentifiersIgnoreCase { user }) if user == "U"
                ),
                "{ignore_case:?}"
            );
        }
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
}
