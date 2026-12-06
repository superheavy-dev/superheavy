use superheavy_core::{MirrorColumn, ObjectPath, ObjectStore, SourceInstant, StagedCopy, TableRef};

use crate::copy::{HeldLanding, named};
use crate::iceberg::Copied;
use crate::metadata::parse_number;
use crate::siblings::{self, Standing};
use crate::source::{
    SnowflakeSource, SourceError, case_stable, literal, quote, server_now_statement,
};

const NANOS_PER_HOUR: i64 = 3_600_000_000_000;

/// What must stay the same about a table for rows read at one instant to extend a copy read at
/// an earlier one: its creation, column list, change tracking setting and policy state.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Lineage(pub String);

/// A statement by its query ID, which Snowflake's `AT(STATEMENT => ...)` and
/// `END(STATEMENT => ...)` clauses accept to read a table as that statement read it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Statement(pub String);

/// What a staged copy or delta must record for a later delta to extend it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anchor {
    /// The table's lineage over the copy.
    pub lineage: Lineage,
    /// The statement that read the table as the copy holds it.
    pub statement: Statement,
}

/// A committed copy of a table that a delta may extend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    /// The source instant the copy reads the table at.
    pub read_at: SourceInstant,
    /// The anchor [`Synced::anchor`] reported for the copy.
    pub anchor: Anchor,
    pub columns: Vec<MirrorColumn>,
    pub rows: u64,
}

/// The rows a table gained between a base copy's instant and a later one, with nothing removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeltaCopy {
    /// Files of the inserted rows only: `rows` and `bytes` count those rows, and `read_at` is
    /// the later instant. The table held the base's rows plus these at `read_at`.
    pub staged: StagedCopy,
    /// The base's instant.
    pub since: SourceInstant,
    /// The statement that read the table at the instant `staged` was read at.
    pub statement: Statement,
}

/// The result of [`SnowflakeSource::sync_copy`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Synced {
    pub copied: Copied,
    /// What a later delta needs to extend the staged copy or delta, when it staged one that a
    /// delta can extend.
    pub anchor: Option<Anchor>,
    /// Why a base was given but the table was copied in full.
    pub full_because: Option<Fallback>,
}

/// Why a table was copied in full instead of extending its base copy.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Fallback {
    #[error("a table it shares a created_on with may have held its data since the base copy")]
    Lost,
    #[error("the table could not be read as an ordinary table")]
    NotOrdinary,
    #[error("another table shares its created_on")]
    SharedCreatedOn,
    #[error("change tracking is off")]
    ChangeTrackingOff,
    #[error("its retention time is 0 days, so CHANGES cannot read it")]
    NoTimeTravel,
    #[error("its policies or columns cannot be mirrored as they stand")]
    NotServable,
    #[error(
        "it was recreated or swapped, or its columns, change tracking or policies changed since \
         the base copy"
    )]
    Lineage,
    #[error("the base copy is older than its retention time allows CHANGES to read")]
    Retention,
    #[error("CHANGES failed with Snowflake error {0}")]
    Changes(String),
    #[error("{0} rows were updated or deleted since the base copy")]
    Removed(u64),
    #[error(
        "the base copy holds {base} rows and {inserted} were inserted, but the table held {then} \
         rows at the base copy's instant and {now} now"
    )]
    Counts {
        base: u64,
        inserted: u64,
        then: u64,
        now: u64,
    },
    #[error("an inserted value has digits below a microsecond")]
    Precision,
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    pub(crate) async fn delta_once(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
        base: &Base,
    ) -> Result<Result<DeltaCopy, Fallback>, SourceError> {
        self.require_containers_listed()?;
        let path = self.path(table)?;
        let owned = path.map(Clone::clone);
        let checked = self.sibling_census(std::slice::from_ref(&owned)).await?;
        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let Some(Some(before)) = observed.into_iter().next() else {
            return Ok(Err(Fallback::NotOrdinary));
        };
        let facts = &before.facts.table;
        if siblings::standing(&checked, &owned, facts.created_on, &before.token) != Standing::Clean
            || siblings::shares_created_on(&checked, &owned)
        {
            return Ok(Err(Fallback::SharedCreatedOn));
        }
        if facts.unsupported_kind.is_some() {
            return Ok(Err(Fallback::NotOrdinary));
        }
        if !facts.change_tracking {
            return Ok(Err(Fallback::ChangeTrackingOff));
        }
        if facts.retention_days == 0 {
            return Ok(Err(Fallback::NoTimeTravel));
        }
        if before.lineage() != base.anchor.lineage {
            return Ok(Err(Fallback::Lineage));
        }
        let copied = match &before.policies {
            None => before.facts.clone(),
            Some(policies) => match policies.copied_facts(&before.facts) {
                Ok(copied) => copied,
                Err(_) => return Ok(Err(Fallback::NotServable)),
            },
        };
        let Ok(columns) = copied.mirror_columns() else {
            return Ok(Err(Fallback::NotServable));
        };
        if columns != base.columns {
            return Ok(Err(Fallback::Lineage));
        }
        let stage = [&self.stage.database, &self.stage.schema, &self.stage.name];
        let check_case = !case_stable(named(&columns).chain(stage).chain(path));
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let (read_at, statement) = server_now_statement(&self.client).await?;
        let retention = i64::from(facts.retention_days) * 24 * NANOS_PER_HOUR;
        if read_at.0 <= base.read_at.0 || read_at.0 - base.read_at.0 > retention - NANOS_PER_HOUR {
            return Ok(Err(Fallback::Retention));
        }
        let name = path.map(quote).join(".");
        match self
            .require_held_at(table, &name, read_at, &statement)
            .await
        {
            Err(SourceError::Snowflake(crate::Error::Statement { code, .. })) => {
                return Ok(Err(Fallback::Changes(code)));
            }
            held => held?,
        }
        let at = |statement: &Statement| format!("STATEMENT => {}", literal(&statement.0));
        let changes = format!(
            "{name} CHANGES(INFORMATION => DEFAULT) AT({}) END({})",
            at(&base.anchor.statement),
            at(&statement)
        );
        let counts = format!(
            "SELECT C.REMOVED, C.INSERTED, T.N, R.N FROM \
             (SELECT COALESCE(COUNT_IF(METADATA$ACTION = 'DELETE'), 0) AS REMOVED, \
             COALESCE(COUNT_IF(METADATA$ACTION = 'INSERT'), 0) AS INSERTED FROM {changes}) C, \
             (SELECT COUNT(*) AS N FROM {name} AT({})) T, \
             (SELECT COUNT(*) AS N FROM {name} AT({})) R",
            at(&base.anchor.statement),
            at(&statement)
        );
        let rows = match self.client.query(&counts, &[]).await {
            Ok(rows) => rows,
            Err(crate::Error::Statement { code, .. }) => return Ok(Err(Fallback::Changes(code))),
            Err(e) => return Err(e.into()),
        };
        let [removed, inserted, then, now] =
            delta_counts(&rows).map_err(SourceError::Unexpected)?;
        if removed > 0 {
            return Ok(Err(Fallback::Removed(removed)));
        }
        if then != base.rows || base.rows + inserted != now {
            return Ok(Err(Fallback::Counts {
                base: base.rows,
                inserted,
                then,
                now,
            }));
        }
        let from = format!("{changes} WHERE METADATA$ACTION = 'INSERT'");
        let (files, bytes) = if inserted == 0 {
            (Vec::new(), 0)
        } else {
            let (precision, _) = self.sub_microsecond(&columns, &from, None).await?;
            if !precision.is_empty() {
                return Ok(Err(Fallback::Precision));
            }
            let prefix = uuid::Uuid::new_v4().to_string();
            let unloaded = self.unload(&columns, &from, &prefix, staging, None).await;
            let located = match &unloaded {
                Ok((files, _)) => {
                    self.stage
                        .locate(&self.client, &self.store, &prefix, files, staging)
                        .await
                }
                Err(_) => Ok((Vec::new(), None)),
            };
            let (landed, landing) = match located {
                Ok((paths, landing)) => (Ok(paths), landing),
                Err(e) => (Err(e), None),
            };
            let cleared = match landing {
                Some(_) => Ok(()),
                None => self.stage.clear(&self.client, &prefix).await,
            };
            let mut held = HeldLanding {
                landings: &self.landings,
                landing,
                keep: false,
            };
            let (unloaded, _) = unloaded?;
            let files = landed?;
            cleared?;
            let rows: u64 = unloaded.iter().map(|f| f.rows).sum();
            if rows != inserted {
                return Err(SourceError::Unexpected(format!(
                    "unloaded {rows} inserted rows of {table:?}, CHANGES counted {inserted}"
                )));
            }
            held.keep = true;
            (files, unloaded.iter().map(|f| f.size).sum())
        };
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let Some(Some(after)) = observed.into_iter().next() else {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        };
        if after.lineage() != base.anchor.lineage || after.policies != before.policies {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        }
        if self.require_unshared(table, &after).await? {
            return Err(SourceError::SharedVersion(table.clone()));
        }
        let (before_version, after_version) = (before.data_version(), after.data_version());
        if before_version == after_version && after.facts.table.rows != now {
            return Err(SourceError::Unexpected(format!(
                "{table:?} held {now} rows at the delta's instant, SHOW TABLES reports {}",
                after.facts.table.rows
            )));
        }
        Ok(Ok(DeltaCopy {
            staged: StagedCopy {
                lost_since: None,
                read_at,
                before: before_version,
                before_at: before.at,
                after: after_version,
                after_at: after.at,
                columns,
                rows: inserted,
                bytes,
                files,
            },
            since: base.read_at,
            statement,
        }))
    }
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    pub(crate) async fn require_held_at(
        &self,
        table: &TableRef,
        name: &str,
        read_at: SourceInstant,
        statement: &Statement,
    ) -> Result<(), SourceError> {
        let instant = format!("TIMESTAMP => TO_TIMESTAMP_LTZ({}, 9)", read_at.0);
        let statement = format!("STATEMENT => {}", literal(&statement.0));
        let changes = |from: &str, to: &str| {
            format!(
                "(SELECT COUNT(*) FROM {name} CHANGES(INFORMATION => DEFAULT) AT({from}) END({to}))"
            )
        };
        let moved = format!(
            "SELECT {} + {} AS MOVED",
            changes(&instant, &statement),
            changes(&statement, &instant)
        );
        let rows = self.client.query(&moved, &[]).await?;
        match rows.as_slice() {
            [row] if row.len() == 1 && row[0].as_deref() == Some("0") => Ok(()),
            [row]
                if row.len() == 1
                    && parse_number::<u64>(row[0].as_deref().unwrap_or("")).is_ok() =>
            {
                Err(SourceError::ClockBehind {
                    table: table.clone(),
                    read_at: read_at.0,
                })
            }
            _ => Err(SourceError::Unexpected(format!(
                "the changes between the copy's instant and its statement returned {rows:?}"
            ))),
        }
    }
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    pub(crate) async fn require_same_at(
        &self,
        table: &TableRef,
        name: &str,
        read_at: SourceInstant,
        statement: &Statement,
    ) -> Result<(), SourceError> {
        let same = format!(
            "SELECT (SELECT HASH_AGG(*) FROM {name} AT(TIMESTAMP => TO_TIMESTAMP_LTZ({}, 9))) \
             IS NOT DISTINCT FROM (SELECT HASH_AGG(*) FROM {name} AT(STATEMENT => {})) AS SAME",
            read_at.0,
            literal(&statement.0)
        );
        let rows = self.client.query(&same, &[]).await?;
        match rows.as_slice() {
            [row] if row.len() == 1 && row[0].as_deref() == Some("true") => Ok(()),
            [row] if row.len() == 1 && row[0].as_deref() == Some("false") => {
                Err(SourceError::ClockBehind {
                    table: table.clone(),
                    read_at: read_at.0,
                })
            }
            _ => Err(SourceError::Unexpected(format!(
                "the comparison of the copy's instant and its statement returned {rows:?}"
            ))),
        }
    }
}

fn delta_counts(rows: &[Vec<Option<String>>]) -> Result<[u64; 4], String> {
    let [row] = rows else {
        return Err(format!("the delta counts returned {rows:?}"));
    };
    let counts: Vec<u64> = row
        .iter()
        .enumerate()
        .map(|(i, cell)| match cell.as_deref() {
            None if i < 2 => Ok(0),
            cell => parse_number(cell.unwrap_or("")),
        })
        .collect::<Result<_, _>>()?;
    counts
        .try_into()
        .map_err(|counts| format!("the delta counts returned {counts:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_exactly_four_whole_counts() {
        let row =
            |cells: &[Option<&str>]| vec![cells.iter().map(|c| c.map(String::from)).collect()];
        assert_eq!(
            delta_counts(&row(&[Some("0"), Some("5"), Some("10"), Some("15")])),
            Ok([0, 5, 10, 15])
        );
        assert_eq!(
            delta_counts(&row(&[None, None, Some("3"), Some("3")])),
            Ok([0, 0, 3, 3])
        );
        for bad in [
            row(&[Some("0"), Some("5"), Some("10")]),
            row(&[Some("0"), Some("5"), Some("10"), None]),
            row(&[Some("0"), Some("5"), None, Some("10")]),
            row(&[Some("0"), Some("-5"), Some("10"), Some("15")]),
            row(&[Some("0"), Some("5"), Some("10"), Some("15"), Some("1")]),
            Vec::new(),
        ] {
            assert!(delta_counts(&bad).is_err(), "{bad:?}");
        }
    }
}
