//! Snowflake to DuckDB translation for Superheavy's router.
//!
//! [translate] parses one Snowflake statement, binds every name against a [Catalog] in the
//! session's context, records every base-table column the statement reads, and builds a DuckDB
//! [Candidate] when it knows a translation for every construct. [Allowlist::admit] turns a
//! candidate into a [Servable] statement only when every construct it uses has been proven
//! against Snowflake; everything else goes to Snowflake with a [Refusal] naming why.

mod allowlist;
mod catalog;
mod translate;
mod types;

pub use allowlist::{Allowlist, Servable};
pub use catalog::{
    Catalog, ColumnDef, Lookup, MemoryCatalog, NullOrdering, Session, TableDef, ViewDef,
};
pub use translate::{
    Candidate, ColumnRef, ColumnSet, Construct, LIMIT_THROUGH_TIES, OutputColumn, Refusal,
    STABLE_TIME_ZONES, TEXT_NOT_ISO, Translation, UNANSWERABLE, text_not_iso, translate,
};
pub use types::{SqlType, TimestampMapping};
