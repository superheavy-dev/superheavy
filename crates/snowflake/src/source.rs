use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, ObjectPath, Observed, Poll, SourceAdapter, SourceId,
    SourceInstant, SourceVersion, TableRef,
};

use crate::metadata::{self, ShowColumn, TableFacts};
use crate::{Client, Rows};

const TOKENS_PER_SELECT: usize = 100;
const SHOW_LIMIT: usize = 10_000;
const DOES_NOT_EXIST: [&str; 2] = ["002003", "002043"];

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
}

/// Mirrors tables of one Snowflake account.
///
/// Polls run only metadata statements, which Snowflake answers without a warehouse.
pub struct SnowflakeSource {
    client: Client,
    source: SourceId,
}

/// A table as one read saw it: its facts and its change token.
pub(crate) struct Observation {
    pub facts: TableFacts,
    pub token: String,
}

impl SnowflakeSource {
    /// Reads the tables of `source`, whose paths are database, schema and table names.
    pub fn new(client: Client, source: SourceId) -> Self {
        Self { client, source }
    }

    /// Reads every table in `tables`, in order, with the instant before the first request.
    /// `None` is a table that SHOW TABLES does not list.
    pub(crate) async fn observe(
        &self,
        tables: &[TableRef],
    ) -> Result<(SourceInstant, Vec<Option<Observation>>), SourceError> {
        let requested_at = now();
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
            tokens.extend(batch.iter().copied().zip(self.read_tokens(batch).await?));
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

    fn path<'a>(&self, table: &'a TableRef) -> Result<[&'a Ident; 3], SourceError> {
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

    async fn view_kind(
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

    async fn read_tokens(&self, tables: &[[&Ident; 3]]) -> Result<Vec<String>, SourceError> {
        let names: Vec<String> = tables
            .iter()
            .map(|path| path.map(quote).join("."))
            .collect();
        let calls = vec!["SYSTEM$LAST_CHANGE_COMMIT_TIME(?)"; names.len()].join(", ");
        let bindings: Vec<&str> = names.iter().map(String::as_str).collect();
        let rows = self
            .client
            .query(&format!("SELECT {calls}"), &bindings)
            .await?;
        let tokens = match rows.as_slice() {
            [row] if row.len() == names.len() => row,
            _ => {
                return Err(SourceError::Unexpected(format!(
                    "change token SELECT for {} tables returned {rows:?}",
                    names.len()
                )));
            }
        };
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

impl SourceAdapter for SnowflakeSource {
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
        _staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let (_, observed) = self.observe(std::slice::from_ref(table)).await?;
        let Some(Some(before)) = observed.into_iter().next() else {
            return match self.view_kind(self.path(table)?).await? {
                Some(kind) => Err(SourceError::NotATable {
                    table: table.clone(),
                    kind,
                }),
                None => Err(SourceError::Unexpected(format!("{table:?} does not exist"))),
            };
        };
        match before.facts.mirror_columns() {
            Err(reasons) => {
                self.verdict(table, before.facts.version(&before.token), reasons)
                    .await
            }
            Ok(_) => unimplemented!("staged full copy"),
        }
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

pub(crate) fn now() -> SourceInstant {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the system clock is after 1970");
    SourceInstant(i64::try_from(since_epoch.as_nanos()).expect("before the year 2262"))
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
}
