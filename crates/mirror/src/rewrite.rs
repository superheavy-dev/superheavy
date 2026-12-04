use std::path::PathBuf;

use duckdb::{Config, Connection};
use superheavy_core::{Ident, MirrorColumn, MirrorType, ObjectPath};

use crate::{ColumnStats, Error, Resources, stats};

const ROW_GROUP_ROWS: u64 = 245_760;
const FILE_BYTES: u64 = 256 << 20;
const NANOS_PER_DAY: i128 = 86_400_000_000_000;

pub(crate) struct Job {
    pub columns: Vec<MirrorColumn>,
    pub field_ids: Vec<i32>,
    pub sort_by: Vec<Ident>,
    pub staged: Vec<(ObjectPath, PathBuf)>,
    pub out: PathBuf,
    pub spill: PathBuf,
    pub resources: Resources,
}

pub(crate) struct Written {
    pub local: PathBuf,
    pub rows: u64,
    pub bytes: u64,
    pub columns: Vec<ColumnStats>,
}

impl Job {
    pub fn run(self) -> Result<Vec<Written>, Error> {
        if self.staged.is_empty() {
            return Ok(Vec::new());
        }
        let db = connect(&self.resources, &self.spill, None)?;
        let files = self
            .staged
            .iter()
            .map(|(_, local)| literal(&local.to_string_lossy()))
            .collect::<Vec<_>>()
            .join(", ");
        let mut found = db
            .prepare(&format!(
                "SELECT file_name, list(name ORDER BY column_id) FROM parquet_schema([{files}]) \
                 WHERE num_children IS NULL GROUP BY file_name"
            ))?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, duckdb::types::Value>(1)?,
                ))
            })?
            .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
        for (path, local) in &self.staged {
            let names = match found.remove(local.to_string_lossy().as_ref()) {
                Some(duckdb::types::Value::List(names)) => names
                    .into_iter()
                    .map(|n| match n {
                        duckdb::types::Value::Text(n) => n,
                        other => format!("{other:?}"),
                    })
                    .collect(),
                _ => Vec::new(),
            };
            if !names.iter().eq(self.columns.iter().map(|c| &c.name.0)) {
                return Err(Error::StagedColumns {
                    file: path.clone(),
                    found: names,
                });
            }
        }
        let positional = (1..=self.columns.len())
            .map(|i| format!("#{i} AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let source =
            format!("(SELECT {positional} FROM read_parquet([{files}], union_by_name = true))");
        let staged_types = db
            .prepare(&format!("DESCRIBE SELECT * FROM {source}"))?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        let select = self
            .columns
            .iter()
            .zip(&staged_types)
            .zip(1..)
            .map(|((c, staged), i)| {
                format!(
                    "{} AS {}",
                    cast(c, &format!("c{i}"), staged),
                    ident(&c.name)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let order = if self.sort_by.is_empty() {
            String::new()
        } else {
            format!(
                " ORDER BY {}",
                self.sort_by
                    .iter()
                    .map(|c| format!("{} ASC NULLS FIRST", ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let field_ids = self
            .columns
            .iter()
            .zip(&self.field_ids)
            .map(|(c, id)| format!("{}: {id}", literal(&c.name.0)))
            .collect::<Vec<_>>()
            .join(", ");
        db.execute_batch(&format!(
            "COPY (SELECT {select} FROM {source}{order}) TO {out} (FORMAT parquet, \
             COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_ROWS}, FILE_SIZE_BYTES {FILE_BYTES}, \
             FIELD_IDS {{{field_ids}}}, FILENAME_PATTERN 'part_{{i}}')",
            out = literal(&self.out.to_string_lossy()),
        ))?;
        let mut parts = std::fs::read_dir(&self.out)?
            .map(|entry| {
                let path = entry?.path();
                let index = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.strip_prefix("part_"))
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| std::io::Error::other(format!("unexpected output {path:?}")))?;
                Ok((index, path))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        parts.sort();
        let mut written = Vec::with_capacity(parts.len());
        for (_, local) in parts {
            let (rows, columns) = stats::read(&local, &self.columns, &self.field_ids)?;
            if rows == 0 {
                continue;
            }
            written.push(Written {
                bytes: std::fs::metadata(&local)?.len(),
                local,
                rows,
                columns,
            });
        }
        Ok(written)
    }
}

pub(crate) fn connect(
    resources: &Resources,
    spill: &std::path::Path,
    database: Option<&std::path::Path>,
) -> Result<Connection, Error> {
    let config = Config::default()
        .threads(i64::try_from(resources.threads.max(1)).unwrap_or(i64::MAX))?
        .max_memory(&format!("{}B", resources.memory_limit_bytes))?
        .enable_autoload_extension(false)?
        .with("autoinstall_known_extensions", "false")?
        .with("preserve_insertion_order", "true")?
        .with("temp_directory", spill.to_string_lossy())?;
    let connection = match database {
        Some(path) => Connection::open_with_flags(path, config)?,
        None => Connection::open_in_memory_with_flags(config)?,
    };
    // With ICU linked, DuckDB converts TIMESTAMP to TIMESTAMPTZ in the session zone, which defaults
    // to the host's; without ICU the setting does not exist and the conversion is already UTC.
    let zoned: bool = connection.query_row(
        "SELECT count(*) > 0 FROM duckdb_settings() WHERE name = 'TimeZone'",
        [],
        |row| row.get(0),
    )?;
    if zoned {
        connection.execute_batch("SET TimeZone = 'UTC'")?;
    }
    Ok(connection)
}

fn cast(column: &MirrorColumn, c: &str, staged: &str) -> String {
    let name = literal(&column.name.0);
    let fail = |what: &str| {
        format!(
            "error(concat('column ', {name}, ' holds ', CAST({c} AS VARCHAR), {}))",
            literal(what)
        )
    };
    let nanos = format!("CAST({c} AS HUGEINT)");
    let micros = format!("CAST({nanos} // 1000 AS BIGINT)");
    let whole_micros = |convert: String| {
        format!(
            "CASE WHEN {c} IS NULL THEN NULL WHEN {nanos} % 1000 <> 0 THEN {} ELSE {convert} END",
            fail(" ns, which is not a whole microsecond")
        )
    };
    match &column.mirror_type {
        MirrorType::Boolean => format!("CAST({c} AS BOOLEAN)"),
        MirrorType::Decimal { precision, scale } => {
            let declared = format!("DECIMAL({precision},{scale})");
            format!(
                "CASE WHEN {c} IS NULL OR CAST(CAST({c} AS {declared}) AS {staged}) = {c} \
                 THEN CAST({c} AS {declared}) ELSE {} END",
                fail(&format!(", which {declared} cannot hold exactly"))
            )
        }
        MirrorType::Double => format!("CAST({c} AS DOUBLE)"),
        MirrorType::String | MirrorType::Json => format!("CAST({c} AS VARCHAR)"),
        MirrorType::Binary => format!("CAST({c} AS BLOB)"),
        MirrorType::Date => format!("CAST({c} AS DATE)"),
        MirrorType::Time => whole_micros(format!(
            "CASE WHEN {nanos} < 0 OR {nanos} >= {NANOS_PER_DAY} THEN {} \
             ELSE CAST(make_timestamp({micros}) AS TIME) END",
            fail(" ns, which is not a time of day")
        )),
        MirrorType::Timestamp => whole_micros(format!("make_timestamp({micros})")),
        MirrorType::TimestampUtc => {
            whole_micros(format!("CAST(make_timestamp({micros}) AS TIMESTAMPTZ)"))
        }
        MirrorType::OffsetMinutes { .. } => format!("CAST({c} AS INTEGER)"),
    }
}

pub(crate) fn ident(ident: &Ident) -> String {
    format!("\"{}\"", ident.0.replace('"', "\"\""))
}

pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}
