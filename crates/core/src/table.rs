use std::collections::BTreeSet;

use sha2::{Digest, Sha256};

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
    /// A stable object-store key for the table: 32 lowercase hex digits of the SHA-256 of the
    /// source and each identifier, each framed by its length. Keys never collide for tables
    /// that differ only in case, fit any file-name limit, and are valid S3 and object_store
    /// paths. Whoever reads an object by key checks the table recorded inside it.
    pub fn key(&self) -> String {
        let mut hasher = Sha256::new();
        for part in std::iter::once(&self.source.0).chain(self.path.iter().map(|i| &i.0)) {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        hasher.finalize()[..16]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }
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
///
/// A read's instant is taken inside the statement that reads, and a copy's read time so it is
/// not later than the source evaluated it; a write fence is taken so it is not earlier than the
/// write committed. Every instant comes from the source's own clock; a host clock only
/// schedules work and is never compared with a source instant.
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
        let key = table(&["DB", "S", "T"]).key();
        assert_eq!(key.len(), 32);
        assert!(
            key.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(key, table(&["DB", "S", "T"]).key());
        assert_ne!(table(&["ORDERS"]).key(), table(&["orders"]).key());
        assert_ne!(table(&["a/b", "c"]).key(), table(&["a", "b", "c"]).key());
        assert_ne!(table(&["ab", "c"]).key(), table(&["a", "bc"]).key());
        assert_eq!(table(&[&"X".repeat(255)]).key().len(), 32);
    }

    #[test]
    fn debug_output_hides_the_source_version_token() {
        let version = SourceVersion::new(vec![7, 42]);
        assert_eq!(format!("{version:?}"), "SourceVersion(..)");
        let watermark = Watermark::Copied {
            source_version: Some(version),
            equal_at: BTreeSet::from([SourceInstant(1)]),
        };
        assert!(!format!("{watermark:?}").contains("42"));
    }
}

/// What the mirror knows about a table's equality with its source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Watermark {
    Copied {
        /// The version the source reported before and after the copy's read, if they agreed.
        source_version: Option<SourceVersion>,
        /// The source instants at which the mirror equals the source: the copy's read, and the
        /// instant of each confirming read that saw `source_version` with no read between the
        /// copy's opening read and it, whichever order the reads arrived in, seeing another
        /// version. Nothing is claimed between these instants.
        /// A claim can still be wrong after a round trip to another version and back that no
        /// read saw, or a change inside the reading statement between its instant and its read
        /// of the version, or a sibling table with the same version swapped in between a
        /// confirming read and the sibling check that let it confirm.
        equal_at: BTreeSet<SourceInstant>,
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
    /// A decimal with exactly this precision and scale. Staged as a decimal of exactly this
    /// precision and scale.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Double,
    String,
    Binary,
    Date,
    /// A time of day. Staged as nanoseconds since midnight in a DECIMAL(38,0).
    Time,
    /// A wall-clock date and time with no zone. Staged as nanoseconds since the Unix epoch in a
    /// DECIMAL(38,0).
    Timestamp,
    /// An instant. Staged as nanoseconds since the Unix epoch, UTC, in a DECIMAL(38,0).
    TimestampUtc,
    /// The per-value offset from UTC in minutes of the instant in column `of`, kept so the
    /// source's wall-clock value can be rebuilt. Staged as a DECIMAL(38,0).
    OffsetMinutes {
        of: Ident,
    },
    /// Semi-structured data as JSON text. Beyond strict JSON, the text can hold `undefined` for a
    /// missing array element, as in `[1,undefined,3]`, and `NaN`, `Infinity` and `-Infinity` for
    /// floats that are not finite, at any depth.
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
