use std::sync::Mutex;

use superheavy_core::{
    CopyOutcome, Ident, Ineligible, MirrorColumn, MirrorType, ObjectPath, ObjectStore, StagedCopy,
    TableRef,
};

use crate::classes::{ClassKey, ClassSession};
use crate::delta::{Anchor, Base, Fallback, Synced};
use crate::iceberg::{self, Copied, ICEBERG_KIND, IcebergCopy};
use crate::metadata::TableFacts;
use crate::siblings::{self, Census, Standing};
use crate::source::{
    Observation, SnowflakeSource, SourceError, case_stable, literal, quote, server_now,
    server_now_statement,
};
use crate::stage::{Landing, Unloaded, parse_unloaded};

const MAX_FILE_SIZE: u64 = 268_435_456;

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

pub(crate) struct HeldLanding<'a> {
    pub landings: &'a Mutex<Vec<(Landing, bool)>>,
    pub landing: Option<Landing>,
    pub keep: bool,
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
    pub(crate) async fn copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        match self.copy_held(table, staging, false, None).await?.copied {
            Copied::Outcome(outcome) => Ok(outcome),
            Copied::Iceberg(_) | Copied::Delta(_) => Err(SourceError::Unexpected(
                "a copy read an Iceberg table in place or a delta".into(),
            )),
        }
    }

    /// Copies `table` as [`superheavy_core::SourceAdapter::full_copy`] does, except that a
    /// Snowflake-managed Iceberg table is not unloaded. When it passes every check a copy makes,
    /// SHOW ICEBERG TABLES reports Snowflake manages it without a name mapping, its retention time
    /// is at least a day and no policy hides a column, it returns [`Copied::Iceberg`] with the
    /// metadata file Snowflake wrote for the version its opening and closing reads saw, for the
    /// caller to verify and serve in place; otherwise it is judged ineligible. Each staged copy
    /// carries the table's loss as a copy does and ends when its controller reports it.
    pub async fn copy_in_place(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<Copied, SourceError> {
        self.copy_held(table, staging, true, None)
            .await
            .map(|synced| synced.copied)
    }

    /// Copies `table` as [`SnowflakeSource::copy_in_place`] does when `in_place`, or as a full
    /// copy otherwise, unless the rows added since `base` can extend it. Then it returns
    /// [`Copied::Delta`] with only those rows, read with Snowflake's CHANGES clause between the
    /// base's instant and a new one, which needs change tracking on the table and no object in
    /// the account. A delta is returned only when the table kept the base's lineage, the base is
    /// inside the table's retention time, no row was updated or deleted in between, and the
    /// table's row counts at both instants, the base's rows and the inserted rows agree;
    /// otherwise the table is copied in full and [`Synced::full_because`] says why.
    pub async fn sync_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
        in_place: bool,
        base: Option<&Base>,
    ) -> Result<Synced, SourceError> {
        self.copy_held(table, staging, in_place, base).await
    }

    async fn copy_held(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
        in_place: bool,
        base: Option<&Base>,
    ) -> Result<Synced, SourceError> {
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
        let full_because = match base {
            None => None,
            Some(_) if claimed.is_some() => Some(Fallback::Lost),
            Some(base) => match self.delta_once(table, staging, base).await? {
                Ok(delta) => {
                    held.staged = true;
                    return Ok(Synced {
                        anchor: Some(Anchor {
                            lineage: base.anchor.lineage.clone(),
                            statement: delta.statement.clone(),
                        }),
                        copied: Copied::Delta(delta),
                        full_because: None,
                    });
                }
                Err(fallback) => Some(fallback),
            },
        };
        let mut outcome = self.copy_once(table, None, staging, in_place).await;
        if let Ok((
            Copied::Outcome(CopyOutcome::Staged(staged))
            | Copied::Iceberg(IcebergCopy { staged, .. }),
            _,
            _,
        )) = &mut outcome
        {
            staged.lost_since = claimed.map(|lost| lost.since);
            held.staged = true;
        }
        outcome.map(|(copied, _, anchor)| Synced {
            copied,
            anchor,
            full_because,
        })
    }

    pub(crate) async fn class_copy(
        &self,
        table: &TableRef,
        serve_as: &Ident,
        staging: &ObjectPath,
    ) -> Result<(CopyOutcome, Option<ClassKey>), SourceError> {
        match self
            .copy_once(table, Some(serve_as), staging, false)
            .await
            .map(|(copied, key, _)| (copied, key))?
        {
            (Copied::Outcome(outcome), key) => Ok((outcome, key)),
            (Copied::Iceberg(_) | Copied::Delta(_), _) => Err(SourceError::Unexpected(
                "a class copy read an Iceberg table in place".into(),
            )),
        }
    }

    async fn copy_once(
        &self,
        table: &TableRef,
        serve_as: Option<&Ident>,
        staging: &ObjectPath,
        in_place: bool,
    ) -> Result<(Copied, Option<ClassKey>, Option<Anchor>), SourceError> {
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
        if in_place
            && serve_as.is_none()
            && before.facts.table.unsupported_kind.as_deref() == Some(ICEBERG_KIND)
        {
            return Box::pin(self.read_in_place(table, path, &before, &copied))
                .await
                .map(|copied| (copied, None, None));
        }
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
                    .map(|o| (Copied::Outcome(o), None, None));
            }
        };
        let time_travel = before.facts.table.retention_days > 0;
        let stage = [&self.stage.database, &self.stage.schema, &self.stage.name];
        let check_case = !case_stable(named(&columns).chain(stage));
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let (read_at, statement) = server_now_statement(&self.client).await?;
        let mut from = path.map(quote).join(".");
        let tracked = time_travel
            && before.facts.table.change_tracking
            && match self
                .require_held_at(table, &from, read_at, &statement)
                .await
            {
                Err(SourceError::Snowflake(crate::Error::Statement { .. })) => false,
                held => held.map(|()| true)?,
            };
        if time_travel {
            from.push_str(&format!(" AT(STATEMENT => {})", literal(&statement.0)));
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
                .map(|o| (Copied::Outcome(o), judged_as, None));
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
            Copied::Outcome(CopyOutcome::Staged(StagedCopy {
                withheld: crate::protected::withheld(&before.facts, &copied),
                lost_since: None,
                read_at,
                equal_at_read: tracked,
                before: before_version,
                before_at: before.at,
                after: after_version,
                after_at: after.at,
                columns,
                rows,
                bytes,
                files,
            })),
            unloaded_as,
            tracked.then(|| Anchor {
                lineage: before.lineage(),
                statement,
            }),
        ))
    }

    async fn read_in_place(
        &self,
        table: &TableRef,
        path: [&Ident; 3],
        before: &Observation,
        copied: &TableFacts,
    ) -> Result<Copied, SourceError> {
        let refused = |reason: String| {
            vec![Ineligible::UnsupportedObject {
                kind: format!("{ICEBERG_KIND} that is not served in place: {reason}"),
            }]
        };
        let judged = async |reasons| {
            self.verdict(table, before, reasons)
                .await
                .map(Copied::Outcome)
        };
        if copied.columns != before.facts.columns {
            return judged(refused("a policy hides columns that its files hold".into())).await;
        }
        if before.facts.table.retention_days == 0 {
            return judged(refused(
                "its retention time is 0 days, so Snowflake may delete the files of a replaced \
                 snapshot while the mirror serves it"
                    .into(),
            ))
            .await;
        }
        let mut facts = before.facts.clone();
        facts.table.unsupported_kind = None;
        let columns = match facts.mirror_columns() {
            Ok(columns) => columns,
            Err(reasons) => return judged(reasons).await,
        };
        let check_case = !case_stable(path);
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        if let Err(reason) = iceberg::read_managed(&self.client, path).await? {
            return judged(refused(reason)).await;
        }
        let read_at = server_now(&self.client).await?;
        let metadata = iceberg::read_metadata_location(&self.client, path).await?;
        if check_case {
            self.require_case_sensitive_identifiers().await?;
        }
        let (_, observed) = Box::pin(self.observe_policies(std::slice::from_ref(table))).await?;
        let Some(Some(after)) = observed.into_iter().next() else {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        };
        let version = before.data_version();
        if after.policies != before.policies
            || after.facts != before.facts
            || after.data_version() != version
        {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        }
        if self.require_unshared(table, &after).await? && after.policies.is_some() {
            return Err(SourceError::Policies {
                table: table.clone(),
                reason:
                    "another table shares its created_on, so a policy state cannot tell the two apart"
                        .into(),
            });
        }
        let metadata = match metadata {
            Ok(metadata) => metadata,
            Err(reason) => {
                return Ok(Copied::Outcome(CopyOutcome::Ineligible {
                    version,
                    reasons: refused(reason),
                }));
            }
        };
        Ok(Copied::Iceberg(IcebergCopy {
            staged: StagedCopy {
                withheld: crate::protected::withheld(&before.facts, copied),
                lost_since: None,
                read_at,
                equal_at_read: false,
                before: version.clone(),
                before_at: before.at,
                after: version,
                after_at: after.at,
                columns,
                rows: after.facts.table.rows,
                bytes: 0,
                files: Vec::new(),
            },
            metadata,
        }))
    }

    pub(crate) async fn sub_microsecond(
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

    pub(crate) async fn unload(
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

pub(crate) fn named(columns: &[MirrorColumn]) -> impl Iterator<Item = &Ident> {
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
