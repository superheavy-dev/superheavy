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

/// A table as one read saw it: its facts, its change token and the version reported for it.
pub(crate) struct Observation {
    pub facts: TableFacts,
    pub token: String,
    /// The facts' version when no other table shares this table's created_on and change token.
    /// Tables cloned together share both, so the pair no longer tells their data apart and a
    /// one-way SWAP between them would go unseen; such a version folds in a nonce instead, so it
    /// equals no other reading.
    pub version: SourceVersion,
}

impl Observation {
    /// The version of the facts and token alone, for comparing two reads within one operation.
    pub(crate) fn data_version(&self) -> SourceVersion {
        self.facts.version(&self.token)
    }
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
        let (requested_at, ()) =
            tokio::try_join!(self.server_now(), self.require_case_sensitive_identifiers())?;
        let mut schemas: BTreeMap<(&Ident, &Ident), BTreeSet<&Ident>> = BTreeMap::new();
        for table in tables {
            let [database, schema, name] = self.path(table)?;
            schemas.entry((database, schema)).or_default().insert(name);
        }
        let read_schemas = async {
            let mut facts: HashMap<[&Ident; 3], TableFacts> = HashMap::new();
            for ((database, schema), names) in schemas {
                for table in self.read_schema(database, schema, &names).await? {
                    let name = names
                        .get(&table.table.name)
                        .expect("read_schema returns only requested tables");
                    facts.insert([database, schema, name], table);
                }
            }
            Ok::<_, SourceError>(facts)
        };
        let (facts, account) = tokio::join!(read_schemas, self.account_tables());
        let (facts, account) = (facts?, account?);
        let present: Vec<[&Ident; 3]> = facts.keys().copied().collect();
        let created_on: Vec<i64> = present.iter().map(|p| facts[p].table.created_on).collect();
        let siblings = metadata::created_on_siblings(&present, &created_on, &account);
        let mut wanted: Vec<[&Ident; 3]> = present.clone();
        for sibling in siblings.iter().flatten() {
            if !wanted.contains(&sibling.each_ref()) {
                wanted.push(sibling.each_ref());
            }
        }
        let mut tokens: HashMap<[&Ident; 3], String> = HashMap::new();
        for batch in wanted.chunks(TOKENS_PER_SELECT) {
            tokens.extend(
                batch
                    .iter()
                    .copied()
                    .zip(self.read_tokens(requested_at, batch).await?),
            );
        }
        let identifying: HashMap<[&Ident; 3], bool> = present
            .iter()
            .zip(&siblings)
            .map(|(path, siblings)| {
                let shared = siblings
                    .iter()
                    .any(|sibling| tokens[&sibling.each_ref()] == tokens[path]);
                (*path, !shared)
            })
            .collect();
        let observed = tables
            .iter()
            .map(|table| {
                let path = self.path(table).expect("checked above");
                facts.get(&path).map(|facts| {
                    let token = tokens[&path].clone();
                    let version = match identifying[&path] {
                        true => facts.version(&token),
                        false => facts.version(&format!("{token}/{}", uuid::Uuid::new_v4())),
                    };
                    Observation {
                        facts: facts.clone(),
                        token,
                        version,
                    }
                })
            })
            .collect();
        self.require_case_sensitive_identifiers().await?;
        Ok((requested_at, observed))
    }

    /// Binds `reasons`, judged at `before`, to its version after reading the table again.
    pub(crate) async fn verdict(
        &self,
        table: &TableRef,
        before: &Observation,
        reasons: Vec<Ineligible>,
    ) -> Result<CopyOutcome, SourceError> {
        let (_, observed) = self.observe(std::slice::from_ref(table)).await?;
        let after = observed
            .into_iter()
            .next()
            .flatten()
            .map(|o| o.data_version());
        ineligible_verdict(
            table,
            &before.data_version(),
            after.as_ref(),
            before.version.clone(),
            reasons,
        )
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

    /// Every table the role sees in the account, with its created_on. SHOW TABLES IN ACCOUNT
    /// pages only by name across schemas, so when one page cannot hold the account it is read
    /// again schema by schema.
    async fn account_tables(&self) -> Result<Vec<([Ident; 3], i64)>, SourceError> {
        let parse = |rows: &Rows| {
            metadata::parse_show_account_tables(rows).map_err(SourceError::Unexpected)
        };
        let all = self
            .client
            .query_rows(&format!("SHOW TABLES IN ACCOUNT LIMIT {SHOW_LIMIT}"), &[])
            .await?;
        if all.rows.len() < SHOW_LIMIT {
            return parse(&all);
        }
        let schemas = self
            .client
            .query_rows(&format!("SHOW SCHEMAS IN ACCOUNT LIMIT {SHOW_LIMIT}"), &[])
            .await?;
        let schemas = metadata::parse_show_schemas(&schemas).map_err(SourceError::Unexpected)?;
        if schemas.len() >= SHOW_LIMIT {
            return Err(SourceError::Unexpected(format!(
                "SHOW SCHEMAS IN ACCOUNT returned {} rows, the most SHOW returns",
                schemas.len()
            )));
        }
        let mut tables = Vec::new();
        for [database, schema] in schemas {
            let qualified = format!("{}.{}", quote(&database), quote(&schema));
            let mut from = String::new();
            loop {
                let show = format!("SHOW TABLES IN SCHEMA {qualified} LIMIT {SHOW_LIMIT}{from}");
                let page = match self.client.query_rows(&show, &[]).await {
                    Err(crate::Error::Statement { code, .. })
                        if DOES_NOT_EXIST.contains(&code.as_str()) =>
                    {
                        break;
                    }
                    result => parse(&result?)?,
                };
                let full = page.len() >= SHOW_LIMIT;
                if let Some(([_, _, last], _)) = page.last() {
                    from = format!(" FROM {}", literal(&last.0));
                }
                tables.extend(page);
                if !full {
                    break;
                }
            }
        }
        Ok(tables)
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
                        version: o.version,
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

/// A verdict judged at `before` holds only when a read after judging still sees `before`, and is
/// reported under `version`. A change away and back between the two reads, such as a swap and a
/// swap back, is not seen, as with every use of the change signal.
fn ineligible_verdict(
    table: &TableRef,
    before: &SourceVersion,
    after: Option<&SourceVersion>,
    version: SourceVersion,
    reasons: Vec<Ineligible>,
) -> Result<CopyOutcome, SourceError> {
    if after != Some(before) {
        return Err(SourceError::ChangedDuringCopy(table.clone()));
    }
    Ok(CopyOutcome::Ineligible { version, reasons })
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
            ineligible_verdict(&table, &a, Some(&a), a.clone(), reasons.clone()).unwrap(),
            CopyOutcome::Ineligible {
                version: a.clone(),
                reasons: reasons.clone(),
            }
        );
        for after in [Some(&b), None] {
            assert!(matches!(
                ineligible_verdict(&table, &a, after, a.clone(), reasons.clone()),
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
        ignore_case: Vec<&'static str>,
        token_read_at: i64,
        token: fn(&str) -> &'static str,
    }

    impl Default for Account {
        fn default() -> Self {
            Self {
                schema_tables: Ok(recorded(include_str!(
                    "../tests/recorded/show_tables_kinds.json"
                ))),
                account_tables: recorded(include_str!("../tests/recorded/show_tables_kinds.json")),
                ignore_case: Vec::new(),
                token_read_at: 1_001,
                token: |_| "7",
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
            } else if sql == "SHOW TABLES IN ACCOUNT LIMIT 10000" {
                account.account_tables.clone()
            } else if sql == "SHOW SCHEMAS IN ACCOUNT LIMIT 10000" {
                rows(
                    &["database_name", "name"],
                    &[&["SUPERHEAVY_TEST", "M2_ADAPTER"]],
                )
            } else if sql.starts_with("SHOW COLUMNS IN TABLE") {
                let mut columns =
                    recorded(include_str!("../tests/recorded/show_columns_kinds.json"));
                for name in ["A", "B"] {
                    let mut row = columns.rows[0].clone();
                    row[0] = Some(name.into());
                    columns.rows.push(row);
                }
                columns
            } else if let Some(calls) = sql.strip_prefix(&format!("{CLOCK}, ")) {
                let mut row = vec![account.token_read_at.to_string()];
                row.extend(
                    calls
                        .split(", ")
                        .map(|call| (account.token)(call).to_string()),
                );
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
        let mut opening = requests[..2].to_vec();
        opening.sort();
        assert_eq!(opening, [CLOCK, CASE], "{requests:?}");
        assert!(
            requests[2..]
                .iter()
                .any(|r| r.starts_with("SHOW TABLES IN SCHEMA"))
        );
        let tokens = requests.len() - 2;
        assert!(requests[tokens].starts_with(&format!("{CLOCK}, SYSTEM$LAST_CHANGE_COMMIT_TIME(")));
        assert_eq!(requests[tokens + 1..], [CASE]);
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

    fn siblings_account(token: fn(&str) -> &'static str) -> Account {
        let account = recorded(include_str!("../tests/recorded/show_tables_account.json"));
        let schema = account
            .columns
            .iter()
            .position(|c| c == "schema_name")
            .unwrap();
        let mut clones = account.clone();
        clones
            .rows
            .retain(|row| row[schema].as_deref() == Some("M2_ADAPTER_SIBLINGS"));
        Account {
            schema_tables: Ok(clones),
            account_tables: account,
            token,
            ..Account::default()
        }
    }

    async fn two_polls_of_a(account: Account) -> (SourceVersion, SourceVersion) {
        let (source, requests) = source(account).await;
        let a = table("M2_ADAPTER_SIBLINGS", "A");
        let version = |polls: Vec<Poll>| match polls.into_iter().next().unwrap().observed {
            Observed::Present { version, .. } => version,
            other => panic!("{other:?}"),
        };
        let first = version(source.poll(std::slice::from_ref(&a)).await.unwrap());
        let second = version(source.poll(std::slice::from_ref(&a)).await.unwrap());
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.contains("'\"SUPERHEAVY_TEST\".\"M2_ADAPTER_SIBLINGS\".\"B\"'")),
            "the sibling's token is read"
        );
        (first, second)
    }

    #[tokio::test]
    async fn a_table_sharing_created_on_and_token_with_another_is_never_the_same_reading() {
        let (first, second) = two_polls_of_a(siblings_account(|_| "7")).await;
        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn a_table_whose_sibling_has_another_token_keeps_its_version() {
        let (first, second) = two_polls_of_a(siblings_account(|call| {
            if call.contains("\"B\"") { "8" } else { "7" }
        }))
        .await;
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn an_account_too_large_for_one_page_is_read_schema_by_schema() {
        let mut account_tables = recorded(include_str!("../tests/recorded/show_tables_kinds.json"));
        let row = account_tables.rows[0].clone();
        account_tables.rows = vec![row; 10_000];
        let (source, requests) = source(Account {
            account_tables,
            ..Account::default()
        })
        .await;
        let polls = source
            .poll(&[table("M2_ADAPTER", "P_KINDS")])
            .await
            .unwrap();
        assert!(matches!(polls[0].observed, Observed::Present { .. }));
        let requests = requests.lock().unwrap();
        assert!(requests.contains(&"SHOW SCHEMAS IN ACCOUNT LIMIT 10000".to_string()));
        let schema_reads = requests
            .iter()
            .filter(|r| {
                *r == "SHOW TABLES IN SCHEMA \"SUPERHEAVY_TEST\".\"M2_ADAPTER\" LIMIT 10000"
            })
            .count();
        assert_eq!(schema_reads, 2, "one for the poll, one for the account");
    }
}
