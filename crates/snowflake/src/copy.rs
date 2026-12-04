use superheavy_core::{
    CopyOutcome, Ident, Ineligible, MirrorColumn, MirrorType, ObjectPath, ObjectStore,
    SourceInstant, StagedCopy, TableRef,
};

use crate::source::{SnowflakeSource, SourceError, quote};
use crate::stage::{Unloaded, parse_unloaded};

const MAX_FILE_SIZE: u64 = 268_435_456;

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    pub(crate) async fn copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let path = self.path(table)?;
        let (before_requested_at, observed) = self.observe(std::slice::from_ref(table)).await?;
        let Some(Some(before)) = observed.into_iter().next() else {
            return match self.view_kind(path).await? {
                Some(kind) => Err(SourceError::NotATable {
                    table: table.clone(),
                    kind,
                }),
                None => Err(SourceError::Unexpected(format!("{table:?} does not exist"))),
            };
        };
        let before_version = before.facts.version(&before.token);
        let columns = match before.facts.mirror_columns() {
            Ok(columns) => columns,
            Err(reasons) => return self.verdict(table, before_version, reasons).await,
        };
        let time_travel = before.facts.table.retention_days > 0;
        let read_at = if time_travel {
            self.server_now().await?
        } else {
            before_requested_at
        };
        let mut from = path.map(quote).join(".");
        if time_travel {
            from.push_str(&format!(
                " AT(TIMESTAMP => TO_TIMESTAMP_LTZ({}, 9))",
                read_at.0
            ));
        }
        let precision = self.sub_microsecond(&columns, &from).await?;
        if !precision.is_empty() {
            return self.verdict(table, before_version, precision).await;
        }

        let prefix = uuid::Uuid::new_v4().to_string();
        let unloaded = self.unload(&columns, &from, &prefix, staging).await;
        let landed = match &unloaded {
            Ok(files) => {
                self.stage
                    .land(
                        &self.client,
                        &self.http,
                        &self.store,
                        &prefix,
                        files,
                        staging,
                    )
                    .await
            }
            Err(_) => Ok(Vec::new()),
        };
        let cleared = self.stage.clear(&self.client, &prefix).await;
        let unloaded = unloaded?;
        let rows = unloaded.iter().map(|f| f.rows).sum();
        let bytes = unloaded.iter().map(|f| f.size).sum();
        let files = landed?;
        cleared?;

        let (after_requested_at, observed) = self.observe(std::slice::from_ref(table)).await?;
        let Some(Some(after)) = observed.into_iter().next() else {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        };
        let reshaped = after.facts.table.created_on != before.facts.table.created_on
            || after.facts.table.change_tracking != before.facts.table.change_tracking
            || after.facts.columns != before.facts.columns;
        let after_version = after.facts.version(&after.token);
        let unchanged = before_version == after_version;
        if reshaped || (!time_travel && !unchanged) {
            return Err(SourceError::ChangedDuringCopy(table.clone()));
        }
        if unchanged && rows != after.facts.table.rows {
            return Err(SourceError::Unexpected(format!(
                "unloaded {rows} rows of {table:?}, SHOW TABLES reports {}",
                after.facts.table.rows
            )));
        }
        Ok(CopyOutcome::Staged(StagedCopy {
            read_at,
            before: before_version,
            after: after_version,
            after_requested_at,
            columns,
            rows,
            bytes,
            files,
        }))
    }

    async fn server_now(&self) -> Result<SourceInstant, SourceError> {
        let rows = self
            .client
            .query(
                "SELECT DATE_PART(EPOCH_NANOSECOND, CURRENT_TIMESTAMP())",
                &[],
            )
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

    async fn sub_microsecond(
        &self,
        columns: &[MirrorColumn],
        from: &str,
    ) -> Result<Vec<Ineligible>, SourceError> {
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
            return Ok(Vec::new());
        }
        let counts: Vec<String> = temporal
            .iter()
            .map(|c| format!("COUNT_IF(DATE_PART(NANOSECOND, {}) % 1000 <> 0)", quote(c)))
            .collect();
        let rows = self
            .client
            .query(&format!("SELECT {} FROM {from}", counts.join(", ")), &[])
            .await?;
        let counts = match rows.as_slice() {
            [row] if row.len() == temporal.len() => row,
            _ => {
                return Err(SourceError::Unexpected(format!(
                    "sub-microsecond check returned {rows:?}"
                )));
            }
        };
        temporal
            .into_iter()
            .zip(counts)
            .filter_map(|(column, count)| match count.as_deref() {
                Some("0") => None,
                Some(n) if n.bytes().all(|b| b.is_ascii_digit()) => {
                    Some(Ok(Ineligible::Precision {
                        column: column.clone(),
                        detail: format!("{n} values have digits below a microsecond"),
                    }))
                }
                other => Some(Err(SourceError::Unexpected(format!(
                    "sub-microsecond count of {} is {other:?}",
                    column.0
                )))),
            })
            .collect()
    }

    async fn unload(
        &self,
        columns: &[MirrorColumn],
        from: &str,
        prefix: &str,
        staging: &ObjectPath,
    ) -> Result<Vec<Unloaded>, SourceError> {
        let select: Vec<String> = columns
            .iter()
            .map(|c| format!("{} AS {}", staged_expression(c), quote(&c.name)))
            .collect();
        let copy = format!(
            "COPY INTO {} FROM (SELECT {} FROM {from}) FILE_FORMAT = (TYPE = PARQUET) \
             HEADER = TRUE MAX_FILE_SIZE = {MAX_FILE_SIZE} DETAILED_OUTPUT = TRUE{}",
            self.stage.target(prefix, staging)?,
            select.join(", "),
            self.stage.copy_options()
        );
        let results = self
            .client
            .query_session(&[
                "ALTER SESSION SET ENABLE_UNLOAD_PHYSICAL_TYPE_OPTIMIZATION = FALSE",
                &copy,
            ])
            .await?;
        parse_unloaded(&results[1]).map_err(SourceError::Unexpected)
    }
}

/// The expression that stages a column as its mirror type documents.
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
        MirrorType::Boolean
        | MirrorType::Decimal { .. }
        | MirrorType::Double
        | MirrorType::String
        | MirrorType::Binary
        | MirrorType::Date => c,
    }
}
