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

impl TableRef {
    /// A stable object-store key for the table: the source and each identifier joined with
    /// `/`, with every byte other than a lowercase letter, digit or `-` written as `_` and two
    /// lowercase hex digits. Identifiers that differ only in case get different keys on
    /// case-insensitive file systems, and every key is a valid S3 and object_store path.
    pub fn key(&self) -> String {
        std::iter::once(self.source.0.as_str())
            .chain(self.path.iter().map(|ident| ident.0.as_str()))
            .map(percent_encode)
            .collect::<Vec<_>>()
            .join("/")
    }
}

fn percent_encode(part: &str) -> String {
    let mut out = String::with_capacity(part.len());
    for byte in part.bytes() {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("_{byte:02x}"));
        }
    }
    out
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
/// A source's change signal can miss a change that is undone between two reads, such as a
/// table swapped with another and swapped back; coverage built from versions is only as
/// strong as that signal.
/// The core only compares versions for equality; it never orders them or reads time from them.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct SourceVersion(Vec<u8>);

impl SourceVersion {
    pub fn new(token: Vec<u8>) -> Self {
        Self(token)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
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
    fn table_keys_are_unambiguous_path_segments() {
        let table = |parts: &[&str]| TableRef {
            source: SourceId("acct".into()),
            path: parts.iter().map(|p| Ident((*p).into())).collect(),
        };
        assert_eq!(table(&["db", "s", "t-1"]).key(), "acct/db/s/t-1");
        assert_eq!(table(&["DB", "T_1"]).key(), "acct/_44_42/_54_5f1");
        assert_ne!(table(&["ORDERS"]).key(), table(&["orders"]).key());
        assert_eq!(table(&["a/b", "c"]).key(), "acct/a_2fb/c");
        assert_ne!(table(&["a/b", "c"]).key(), table(&["a", "b", "c"]).key());
        assert_eq!(table(&["..", "x y"]).key(), "acct/_2e_2e/x_20y");
    }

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

/// The type a column has in the mirror, and how the source stages its values.
///
/// Temporal values are staged as exact integers, because the source's own file export may
/// round them; the mirror stores microseconds, so a staged value below a microsecond is never
/// mirrored.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MirrorType {
    Boolean,
    /// A decimal with exactly this precision and scale. Staged as any exact integer or decimal.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Double,
    String,
    Binary,
    Date,
    /// A time of day. Staged as nanoseconds since midnight.
    Time,
    /// A wall-clock date and time with no zone. Staged as nanoseconds since the Unix epoch.
    Timestamp,
    /// An instant. Staged as nanoseconds since the Unix epoch, UTC.
    TimestampUtc,
    /// The per-value offset from UTC in minutes of the instant in column `of`, kept so the
    /// source's wall-clock value can be rebuilt. Staged as an integer.
    OffsetMinutes {
        of: Ident,
    },
    /// Semi-structured data as JSON text.
    Json,
}

/// One column of a staged copy and of the mirror table built from it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MirrorColumn {
    /// The column as the staged files and the mirror name it.
    pub name: Ident,
    pub mirror_type: MirrorType,
    /// The source column this one carries, `None` for a column the mirror adds, such as an
    /// offset.
    pub source: Option<ColumnSpec>,
}

/// One column of a source table or result.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnSpec {
    pub name: Ident,
    pub source_type: SourceType,
    pub nullable: bool,
}
