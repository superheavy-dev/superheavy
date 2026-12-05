use std::sync::Mutex;

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, MirrorColumn, MirrorType, ObjectPath, ObjectStore, StagedCopy,
    TableRef,
};

use crate::classes::{ClassKey, ClassSession};
use crate::siblings::{self, Census, Standing};
use crate::source::{SnowflakeSource, SourceError, case_stable, quote, server_now};
use crate::stage::{Landing, Unloaded, parse_unloaded};

const MAX_FILE_SIZE: u64 = 268_435_456;

/// A copy's hold on its table's loss. A copy that does not stage ends here, when the hold is
/// dropped; a staged copy ends when its controller reports it with `copy_ended`.
struct HeldLoss<'a> {
    census: &'a Mutex<Option<Census>>,
    path: [Ident; 3],
    claimed: bool,
    staged: bool,
}

impl Drop for HeldLoss<'_> {
    fn drop(&mut self) {
        if !self.claimed || self.staged {
            return;
        }
        if let Some(census) = self.census.lock().expect("census lock").as_mut() {
            siblings::settle(census, &self.path, false);
        }
    }
}

/// A copy's files on an internal stage, left for the round's `round_staged`: it downloads those
/// of a copy that staged and only removes the others.
struct HeldLanding<'a> {
    landings: &'a Mutex<Vec<(Landing, bool)>>,
    landing: Option<Landing>,
    keep: bool,
}

impl Drop for HeldLanding<'_> {
    fn drop(&mut self) {
        if let Some(landing) = self.landing.take() {
            self.landings
                .lock()
                .expect("landings lock")
                .push((landing, self.keep));
        }
    }
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    /// Copies `table`. A copy that stages opened after every check before it and carries the
    /// table's loss those checks found in [`StagedCopy::lost_since`].
    pub(crate) async fn copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let path = self.path(table)?.map(Clone::clone);
        let claimed = self
            .census
            .lock()
            .expect("census lock")
            .as_mut()
            .and_then(|census| siblings::claim(census, &path));
        let mut held = HeldLoss {
            census: &self.census,
            path,
            claimed: claimed.is_some(),
            staged: false,
        };
        let mut outcome = self.copy_once(table, None, staging).await.map(|(o, _)| o);
        if let Ok(CopyOutcome::Staged(staged)) = &mut outcome {
            staged.lost_since = claimed.map(|lost| lost.since);
            held.staged = true;
        }
        outcome
    }

    /// Copies `table` as the role `serve_as` alone reads it, and returns the K its probes found.
    /// The copy's versions are the table's.
    pub(crate) async fn class_copy(
        &self,
        table: &TableRef,
        serve_as: &Ident,
        staging: &ObjectPath,
    ) -> Result<(CopyOutcome, Option<ClassKey>), SourceError> {
        self.copy_once(table, Some(serve_as), staging).await
    }

    async fn copy_once(
        &self,
        table: &TableRef,
        serve_as: Option<&Ident>,
        staging: &ObjectPath,
    ) -> Result<(CopyOutcome, Option<ClassKey>), SourceError> {
        self.require_containers_listed()?;
        let path = self.path(table)?;
        let owned = path.map(Clone::clone);
        let checked = self.sibling_census(std::slice::from_ref(&owned)).await?;
        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let Some(Some(before)) = observed.into_iter().next() else {
            return match self.view_kind(path).await? {
                Some(kind) => Err(SourceError::NotATable {
                    table: table.clone(),
                    kind,
                }),
                None => Err(SourceError::Unexpected(format!("{table:?} does not exist"))),
            };
        };
        let standing = siblings::standing(
            &checked,
            &owned,
            before.facts.table.created_on,
            &before.token,
        );
        if standing != Standing::Clean {
            return Err(SourceError::SharedVersion(table.clone()));
        }
        let opening_shared = siblings::shares_created_on(&checked, &owned);
        let shared_policies = |table: &TableRef| SourceError::Policies {
            table: table.clone(),
            reason:
                "another table shares its created_on, so a policy state cannot tell the two apart"
                    .into(),
        };
        if opening_shared && before.policies.is_some() {
            return Err(shared_policies(table));
        }
        let before_version = before.data_version();
        let refused = |reason| SourceError::Policies {
            table: table.clone(),
            reason,
        };
        let (copied, tests) = match (&before.policies, serve_as) {
            (None, None) => (before.facts.clone(), None),
            (None, Some(_)) => return Err(refused("the source reads no policy states".into())),
            (Some(policies), None) => {
                (policies.copied_facts(&before.facts).map_err(refused)?, None)
            }
            (Some(policies), Some(_)) => {
                let (facts, tests) = policies
                    .class_facts(table, &before.facts)
                    .map_err(refused)?;
                (facts, Some(tests))
            }
        };
        let session = serve_as
            .zip(tests.as_ref())
            .map(|(role, tests)| ClassSession {
                role,
                tests,
                database: path[0],
            });
        let columns = match copied.mirror_columns() {
            Ok(columns) => columns,
            Err(reasons) => {
                return self
                    .verdict(table, &before, reasons)
                    .await
                    .map(|o| (o, None));
            }
        };
        let time_travel = before.facts.table.retention_days > 0;
        let stage = [&self.stage.database, &self.stage.schema, &self.stage.name];
        let check_case = !case_stable(named(&columns).chain(stage));
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let read_at = server_now(&self.client).await?;
        let mut from = path.map(quote).join(".");
        if time_travel {
            from.push_str(&format!(
                " AT(TIMESTAMP => TO_TIMESTAMP_LTZ({}, 9))",
                read_at.0
            ));
        }
        if let Some(tests) = &tests {
            self.require_mapping_read(table, tests).await?;
        }
        let (precision, judged_as) = self
            .sub_microsecond(&columns, &from, session.as_ref())
            .await?;
        if !precision.is_empty() {
            return self
                .verdict(table, &before, precision)
                .await
                .map(|o| (o, judged_as));
        }

        let prefix = uuid::Uuid::new_v4().to_string();
        let unloaded = self
            .unload(&columns, &from, &prefix, staging, session.as_ref())
            .await;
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
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let (unloaded, unloaded_as) = unloaded?;
        if judged_as.is_some() && judged_as != unloaded_as {
            return Err(SourceError::ClassChanged(
                serve_as.expect("a class session").clone(),
            ));
        }
        if let Some(tests) = &tests {
            self.require_mapping_read(table, tests).await?;
        }
        let rows = unloaded.iter().map(|f| f.rows).sum();
        let bytes = unloaded.iter().map(|f| f.size).sum();
        let files = landed?;
        cleared?;

        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let Some(Some(after)) = observed.into_iter().next() else {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        };
        let reshaped = after.policies != before.policies
            || after.facts.table.created_on != before.facts.table.created_on
            || after.facts.table.change_tracking != before.facts.table.change_tracking
            || after.facts.columns != before.facts.columns;
        let after_version = after.data_version();
        let unchanged = before_version == after_version;
        if reshaped || (!time_travel && !unchanged) {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        }
        let closing_shared = self.require_unshared(table, &after).await?;
        if closing_shared && after.policies.is_some() {
            return Err(shared_policies(table));
        }
        if (opening_shared || closing_shared) && !unchanged {
            return Err(SourceError::SharedVersion(table.clone()));
        }
        if session.is_none() && unchanged && rows != after.facts.table.rows {
            return Err(SourceError::Unexpected(format!(
                "unloaded {rows} rows of {table:?}, SHOW TABLES reports {}",
                after.facts.table.rows
            )));
        }
        held.keep = true;
        Ok((
            CopyOutcome::Staged(StagedCopy {
                lost_since: None,
                read_at,
                before: before_version,
                before_at: before.at,
                after: after_version,
                after_at: after.at,
                columns,
                rows,
                bytes,
                files,
            }),
            unloaded_as,
        ))
    }

    async fn sub_microsecond(
        &self,
        columns: &[MirrorColumn],
        from: &str,
        session: Option<&ClassSession<'_>>,
    ) -> Result<(Vec<Ineligible>, Option<ClassKey>), SourceError> {
        let temporal: Vec<&Ident> = columns
            .iter()
            .filter(|c| {
                matches!(
                    c.mirror_type,
                    MirrorType::Time | MirrorType::Timestamp | MirrorType::TimestampUtc
                )
            })
            .map(|c| &c.name)
            .collect();
        if temporal.is_empty() {
            return Ok((Vec::new(), None));
        }
        let counts: Vec<String> = temporal
            .iter()
            .map(|c| {
                format!(
                    "COALESCE(COUNT_IF(DATE_PART(NANOSECOND, {}) % 1000 <> 0), 0)",
                    quote(c)
                )
            })
            .collect();
        let select = format!("SELECT {} FROM {from}", counts.join(", "));
        self.require_containers_listed()?;
        let (rows, key) = match session {
            None => (self.client.query(&select, &[]).await?, None),
            Some(session) => {
                let (mut results, key) = session.run(&self.client, &[&select]).await?;
                (results.remove(0).rows, Some(key))
            }
        };
        let reasons = precision_reasons(&temporal, &rows).map_err(SourceError::Unexpected)?;
        Ok((reasons, key))
    }

    async fn unload(
        &self,
        columns: &[MirrorColumn],
        from: &str,
        prefix: &str,
        staging: &ObjectPath,
        session: Option<&ClassSession<'_>>,
    ) -> Result<(Vec<Unloaded>, Option<ClassKey>), SourceError> {
        let select: Vec<String> = columns
            .iter()
            .map(|c| format!("{} AS {}", staged_expression(c), quote(&c.name)))
            .collect();
        let copy = format!(
            "COPY INTO {} FROM (SELECT {} FROM {from}) FILE_FORMAT = (TYPE = PARQUET) \
             HEADER = TRUE MAX_FILE_SIZE = {MAX_FILE_SIZE} DETAILED_OUTPUT = TRUE",
            self.stage.target(prefix, staging)?,
            select.join(", ")
        );
        let statements = [
            "ALTER SESSION SET ENABLE_UNLOAD_PHYSICAL_TYPE_OPTIMIZATION = FALSE",
            copy.as_str(),
        ];
        self.require_containers_listed()?;
        let (results, key) = match session {
            None => (self.client.query_session(&statements).await?, None),
            Some(session) => {
                let (results, key) = session.run(&self.client, &statements).await?;
                (results, Some(key))
            }
        };
        let files = parse_unloaded(&results[1]).map_err(SourceError::Unexpected)?;
        Ok((files, key))
    }
}

fn precision_reasons(
    temporal: &[&Ident],
    rows: &[Vec<Option<String>>],
) -> Result<Vec<Ineligible>, String> {
    let counts = match rows {
        [row] if row.len() == temporal.len() => row,
        _ => return Err(format!("sub-microsecond check returned {rows:?}")),
    };
    let mut reasons = Vec::new();
    for (column, count) in temporal.iter().zip(counts) {
        let count: u64 = match count.as_deref().map(crate::metadata::parse_number) {
            Some(Ok(count)) => count,
            _ => {
                return Err(format!(
                    "sub-microsecond count of {} is {count:?}",
                    column.0
                ));
            }
        };
        if count > 0 {
            reasons.push(Ineligible::Precision {
                column: (*column).clone(),
                detail: format!("{count} values have digits below a microsecond"),
            });
        }
    }
    Ok(reasons)
}

fn named(columns: &[MirrorColumn]) -> impl Iterator<Item = &Ident> {
    columns.iter().flat_map(|c| {
        let of = match &c.mirror_type {
            MirrorType::OffsetMinutes { of } => Some(of),
            _ => None,
        };
        std::iter::once(&c.name).chain(of)
    })
}

fn staged_expression(column: &MirrorColumn) -> String {
    let c = quote(&column.name);
    match &column.mirror_type {
        MirrorType::Time => format!(
            "((DATE_PART(HOUR, {c}) * 3600 + DATE_PART(MINUTE, {c}) * 60 \
             + DATE_PART(SECOND, {c}))::NUMBER(38,0) * 1000000000 \
             + DATE_PART(NANOSECOND, {c}))::NUMBER(38,0)"
        ),
        MirrorType::Timestamp | MirrorType::TimestampUtc => format!(
            "(DATE_PART(EPOCH_SECOND, {c})::NUMBER(38,0) * 1000000000 \
             + DATE_PART(NANOSECOND, {c}))::NUMBER(38,0)"
        ),
        MirrorType::OffsetMinutes { of } => {
            let of = quote(of);
            format!("(DATE_PART(TZH, {of}) * 60 + DATE_PART(TZM, {of}))::NUMBER(38,0)")
        }
        MirrorType::Json => format!("TO_JSON({c})"),
        MirrorType::Decimal { precision, scale } => format!("{c}::NUMBER({precision},{scale})"),
        MirrorType::Boolean
        | MirrorType::Double
        | MirrorType::String
        | MirrorType::Binary
        | MirrorType::Date => c,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_sub_microsecond_counts_and_rejects_anything_else() {
        let (a, b) = (Ident("A".into()), Ident("B".into()));
        let row =
            |cells: &[Option<&str>]| vec![cells.iter().map(|c| c.map(String::from)).collect()];
        assert_eq!(
            precision_reasons(&[&a, &b], &row(&[Some("0"), Some("3")])),
            Ok(vec![Ineligible::Precision {
                column: b.clone(),
                detail: "3 values have digits below a microsecond".into(),
            }])
        );
        assert_eq!(precision_reasons(&[&a], &row(&[Some("0")])), Ok(Vec::new()));
        for bad in [
            row(&[None]),
            row(&[Some("")]),
            row(&[Some("-1")]),
            row(&[Some("0"), Some("0")]),
            Vec::new(),
        ] {
            assert!(precision_reasons(&[&a], &bad).is_err(), "{bad:?}");
        }
    }
}
