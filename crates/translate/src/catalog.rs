use std::collections::BTreeMap;

use superheavy_core::{Ident, TableRef};

use crate::types::TimestampMapping;

/// What the translator may know about the objects a statement names.
///
/// Paths are fully qualified, `[database, schema, object]`, with identifier case already
/// settled the way Snowflake resolves it.
pub trait Catalog {
    /// The object at `path`.
    ///
    /// [Lookup::Absent] is a promise that Snowflake has no object at `path` the session could
    /// read, so name resolution may move on along the search path. When the catalog cannot make
    /// that promise it answers [Lookup::Unknown].
    fn lookup(&self, path: &[Ident; 3]) -> Lookup;
}

#[derive(Clone, Debug)]
pub enum Lookup {
    Absent,
    Unknown,
    /// The object exists in Snowflake but has no usable copy in the mirror.
    Unmirrored,
    Table(TableDef),
    View(ViewDef),
}

/// A mirrored table.
#[derive(Clone, Debug)]
pub struct TableDef {
    pub table: TableRef,
    /// The relation the engine reads the mirror copy under.
    pub engine_relation: String,
    pub columns: Vec<ColumnDef>,
}

#[derive(Clone, Debug)]
pub struct ColumnDef {
    pub name: Ident,
    /// Snowflake's type name, as `SHOW COLUMNS` or `INFORMATION_SCHEMA` reports it.
    pub source_type: String,
    /// The column's effective collation after account, database, schema and table defaults,
    /// or `None` for Snowflake's default binary comparison.
    pub collation: Option<String>,
    /// A masking or projection policy applies to the column, so a statement that reads it
    /// in any clause must not be answered from the mirror.
    pub protected: bool,
}

/// A view whose definition is mirrored.
#[derive(Clone, Debug)]
pub struct ViewDef {
    pub table: TableRef,
    /// The view's SELECT, without the CREATE VIEW prefix.
    pub query: String,
    /// The column list of `CREATE VIEW v (a, b) AS ...`, if any.
    pub columns: Option<Vec<Ident>>,
    pub secure: bool,
}

/// How Snowflake orders NULLs when ORDER BY does not say: the DEFAULT_NULL_ORDERING
/// parameter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NullOrdering {
    /// NULLs sort above every value: last ascending, first descending.
    #[default]
    Last,
    /// NULLs sort below every value: first ascending, last descending.
    First,
}

/// The session state Snowflake reported, as far as translation depends on it.
#[derive(Clone, Debug)]
pub struct Session {
    pub database: Option<Ident>,
    pub schema: Option<Ident>,
    /// Schemas searched, in order, for an unqualified object name: by default the current
    /// schema and then PUBLIC in the current database.
    pub search_path: Vec<[Ident; 2]>,
    pub null_ordering: NullOrdering,
    pub quoted_identifiers_ignore_case: bool,
    pub timestamp_mapping: TimestampMapping,
    /// WEEK_START: 0 (Snowflake's default) and 1 start weeks on Monday, 2 to 7 on Tuesday to
    /// Sunday.
    pub week_start: u8,
    /// The session's wall clock now in its TIMEZONE, `YYYY-MM-DD HH:MM:SS`, when it is known to
    /// be on the same day as the instant Snowflake would evaluate CURRENT_DATE at. CURRENT_DATE
    /// and day-or-coarser DATE_TRUNC buckets of CURRENT_TIMESTAMP are translated only while it
    /// is set.
    pub now: Option<String>,
}

impl Session {
    /// A session with Snowflake's default parameters and SEARCH_PATH `$current, $public`.
    pub fn new(database: Option<Ident>, schema: Option<Ident>) -> Self {
        let mut search_path = Vec::new();
        if let Some(db) = &database {
            if let Some(schema) = &schema {
                search_path.push([db.clone(), schema.clone()]);
            }
            let public = Ident("PUBLIC".into());
            if schema.as_ref() != Some(&public) {
                search_path.push([db.clone(), public]);
            }
        }
        Session {
            database,
            schema,
            search_path,
            null_ordering: NullOrdering::Last,
            quoted_identifiers_ignore_case: false,
            timestamp_mapping: TimestampMapping::Ntz,
            week_start: 0,
            now: None,
        }
    }
}

/// A catalog held in memory. Every path it was not given is [Lookup::Absent].
#[derive(Clone, Debug, Default)]
pub struct MemoryCatalog {
    objects: BTreeMap<[Ident; 3], Lookup>,
}

impl MemoryCatalog {
    pub fn insert(&mut self, path: [&str; 3], object: Lookup) {
        self.objects
            .insert(path.map(|p| Ident(p.to_string())), object);
    }
}

impl Catalog for MemoryCatalog {
    fn lookup(&self, path: &[Ident; 3]) -> Lookup {
        self.objects.get(path).cloned().unwrap_or(Lookup::Absent)
    }
}
