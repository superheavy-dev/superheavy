/// Names one configured source, such as one Snowflake account.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceId(pub String);

/// An identifier exactly as the source resolves it, with its case already settled.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Ident(pub String);

/// A table in a source. The core compares paths but never interprets them.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableRef {
    pub source: SourceId,
    pub path: Vec<Ident>,
}

/// An Iceberg snapshot id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnapshotId(pub i64);

/// The root URI of an Iceberg table, such as `s3://bucket/prefix/table`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IcebergLocation(pub String);

/// A mirrored copy of a source table, pinned to one Iceberg snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MirrorTable {
    pub table: TableRef,
    pub iceberg: IcebergLocation,
    pub snapshot: SnapshotId,
}

/// A point in time on the source's clock, in nanoseconds since the Unix epoch, UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceInstant(pub i64);

/// A source-defined token for a table's content and shape.
///
/// Two equal versions mean the source reports no change to the table between the two reads.
/// The core only compares versions for equality; it never orders them or reads time from them.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SourceVersion(Vec<u8>);

impl SourceVersion {
    pub fn new(token: Vec<u8>) -> Self {
        Self(token)
    }
}

impl std::fmt::Debug for SourceVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SourceVersion(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_hides_the_source_version_token() {
        let version = SourceVersion::new(vec![7, 42]);
        assert_eq!(format!("{version:?}"), "SourceVersion(..)");
        let watermark = Watermark::Covered {
            source_version: version,
            from: SourceInstant(1),
            to: SourceInstant(2),
        };
        assert!(!format!("{watermark:?}").contains("42"));
    }
}

/// What the mirror knows about a table's equality with its source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Watermark {
    /// The mirror equals the source at every instant in `[from, to]`, during which the source
    /// reported `source_version`.
    Covered {
        source_version: SourceVersion,
        from: SourceInstant,
        to: SourceInstant,
    },
    /// Equality is not established. Never treated as current.
    Unknown { since: SourceInstant },
}

/// A source's own name for a column type, such as `NUMBER(38,0)`, carried so results can be
/// encoded exactly as the source would encode them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SourceType(pub String);

/// One column of a source table or result.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnSpec {
    pub name: Ident,
    pub source_type: SourceType,
    pub nullable: bool,
}
