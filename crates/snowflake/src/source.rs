use std::collections::{BTreeMap, BTreeSet, HashMap};

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, ObjectPath, ObjectStore, Observed, Poll, SourceAdapter,
    SourceId, SourceInstant, SourceVersion, StoreError, TableRef,
};

use crate::metadata::{self, ShowColumn, TableFacts};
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
}

/// Mirrors tables of one Snowflake account.
///
/// Polls run only metadata statements, which Snowflake answers without a warehouse. A full
/// copy unloads the table as Parquet to `stage` and moves the files into `store`.
pub struct SnowflakeSource<S> {
    pub(crate) client: Client,
    source: SourceId,
    pub(crate) store: S,
    pub(crate) stage: Stage,
    pub(crate) http: reqwest::Client,
}

/// A table as one read saw it: its facts and its change token.
pub(crate) struct Observation {
    pub facts: TableFacts,
    pub token: String,
}

impl<S> SnowflakeSource<S> {
    /// Reads the tables of `source`, whose paths are database, schema and table names.
    pub fn new(client: Client, source: SourceId, store: S, stage: Stage) -> Self {
        Self {
            client,
            source,
            store,
            stage,
            http: reqwest::Client::new(),
        }
    }

    /// The store full copies land their files in.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Reads every table in `tables`, in order, with a server instant taken before the first
    /// read. `None` is a table that SHOW TABLES does not list.
    pub(crate) async fn observe(
        &self,
        tables: &[TableRef],
    ) -> Result<(SourceInstant, Vec<Option<Observation>>), SourceError> {
        let requested_at = self.server_now().await?;
        self.require_case_sensitive_identifiers().await?;
        let mut schemas: BTreeMap<(&Ident, &Ident), BTreeSet<&Ident>> = BTreeMap::new();
        for table in tables {
            let [database, schema, name] = self.path(table)?;
            schemas.entry((database, schema)).or_default().insert(name);
        }
        let mut facts: HashMap<[&Ident; 3], TableFacts> = HashMap::new();
        for ((database, schema), names) in schemas {
            for table in self.read_schema(database, schema, &names).await? {
                let name = names
                    .get(&table.table.name)
                    .expect("read_schema returns only requested tables");
                facts.insert([database, schema, name], table);
            }
        }
        let present: Vec<[&Ident; 3]> = facts.keys().copied().collect();
        let mut tokens: HashMap<[&Ident; 3], String> = HashMap::new();
        for batch in present.chunks(TOKENS_PER_SELECT) {
            tokens.extend(
                batch
                    .iter()
                    .copied()
                    .zip(self.read_tokens(requested_at, batch).await?),
            );
        }
        let observed = tables
            .iter()
            .map(|table| {
                let path = self.path(table).expect("checked above");
                facts.get(&path).map(|facts| Observation {
                    facts: facts.clone(),
                    token: tokens[&path].clone(),
                })
            })
            .collect();
        self.require_case_sensitive_identifiers().await?;
        Ok((requested_at, observed))
    }

    /// Binds `reasons`, judged at `before`, to that version after reading the version again.
    pub(crate) async fn verdict(
        &self,
        table: &TableRef,
        before: SourceVersion,
        reasons: Vec<Ineligible>,
    ) -> Result<CopyOutcome, SourceError> {
        let (_, observed) = self.observe(std::slice::from_ref(table)).await?;
        let after = observed
            .into_iter()
            .next()
            .flatten()
            .map(|o| o.facts.version(&o.token));
        ineligible_verdict(table, before, after.as_ref(), reasons)
    }

    pub(crate) fn path<'a>(&self, table: &'a TableRef) -> Result<[&'a Ident; 3], SourceError> {
        match table.path.as_slice() {
            [database, schema, name] if table.source == self.source => Ok([database, schema, name]),
            _ => Err(SourceError::Path(table.clone())),
        }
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

    pub(crate) async fn server_now(&self) -> Result<SourceInstant, SourceError> {
        let rows = self
            .client
            .query(&format!("SELECT {SERVER_NOW}"), &[])
            .await?;
        match rows.as_slice() {
            [row] => match row.as_slice() {
                [Some(nanos)] => nanos.parse().map(SourceInstant).ok(),
                _ => None,
            },
            _ => None,
        }
        .ok_or_else(|| SourceError::Unexpected(format!("CURRENT_TIMESTAMP returned {rows:?}")))
    }

    /// With QUOTED_IDENTIFIERS_IGNORE_CASE set for the user or account, Snowflake resolves a
    /// quoted name to any table whose name differs only in case. The SQL API refuses the
    /// parameter per request (error 391917), and setting it in a request of several statements
    /// needs a warehouse, so reads are bracketed by this check instead.
    async fn require_case_sensitive_identifiers(&self) -> Result<(), SourceError> {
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

    async fn read_tokens(
        &self,
        requested_at: SourceInstant,
        tables: &[[&Ident; 3]],
    ) -> Result<Vec<String>, SourceError> {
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
        let rows = self
            .client
            .query(&format!("SELECT {calls}"), &bindings)
            .await?;
        let (read_at, tokens) = match rows.as_slice() {
            [row] if row.len() == names.len() + 1 => (&row[0], &row[1..]),
            _ => {
                return Err(SourceError::Unexpected(format!(
                    "change token SELECT for {} tables returned {rows:?}",
                    names.len()
                )));
            }
        };
        let read_at = read_at
            .as_deref()
            .and_then(|t| t.parse().ok())
            .map(SourceInstant);
        if read_at.is_none_or(|read_at| read_at < requested_at) {
            return Err(SourceError::Unexpected(format!(
                "change tokens read at {read_at:?}, before the instant {requested_at:?} read ahead of them"
            )));
        }
        tokens
            .iter()
            .zip(&names)
            .map(|(token, name)| match token {
                Some(t) if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) => Ok(t.clone()),
                other => Err(SourceError::Unexpected(format!(
                    "change token of {name} is {other:?}"
                ))),
            })
            .collect()
    }
}

impl<S: ObjectStore + Send + Sync> SourceAdapter for SnowflakeSource<S> {
    type Error = SourceError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, SourceError> {
        let (requested_at, observed) = self.observe(tables).await?;
        Ok(tables
            .iter()
            .zip(observed)
            .map(|(table, observation)| Poll {
                table: table.clone(),
                requested_at,
                observed: match observation {
                    Some(o) => Observed::Present {
                        version: o.facts.version(&o.token),
                        rows: o.facts.table.rows,
                    },
                    None => Observed::Missing,
                },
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

/// A verdict judged at `before` holds only when a read after judging still sees `before`. A
/// change away and back between the two reads, such as a swap and a swap back, is not seen, as
/// with every use of the change signal.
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
        ignore_case: Vec<&'static str>,
        token_read_at: i64,
    }

    impl Default for Account {
        fn default() -> Self {
            Self {
                schema_tables: Ok(recorded(include_str!(
                    "../tests/recorded/show_tables_kinds.json"
                ))),
                ignore_case: Vec::new(),
                token_read_at: 1_001,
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
                account.schema_tables.clone()?
            } else if sql.starts_with("SHOW COLUMNS IN TABLE") {
                recorded(include_str!("../tests/recorded/show_columns_kinds.json"))
            } else if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                let mut row = vec![account.token_read_at.to_string()];
                row.extend(calls.split(", ").map(|_| "7".to_string()));
                let row: Vec<&str> = row.iter().map(String::as_str).collect();
                rows(&["NOW"], &[&row])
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
        assert_eq!(requests[..2], [CLOCK, CASE]);
        assert!(requests[2].starts_with("SHOW TABLES"), "{requests:?}");
        assert!(requests[4].starts_with(&format!("{CLOCK}, SYSTEM$LAST_CHANGE_COMMIT_TIME(")));
        assert_eq!(requests[5..], [CASE]);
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
            token_read_at: 999,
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
}
