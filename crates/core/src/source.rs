use std::future::Future;

use crate::{ColumnSpec, ObjectPath, SourceInstant, SourceVersion, TableRef};

/// One table's version as read by a poll.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Poll {
    pub table: TableRef,
    /// Taken before the request was sent, so coverage never extends past what the source saw.
    pub requested_at: SourceInstant,
    pub version: SourceVersion,
}

/// A full copy of one table, staged as files in object storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedCopy {
    /// The fixed source instant the copy reads.
    pub read_at: SourceInstant,
    /// The table's version read before the copy started.
    pub before: SourceVersion,
    /// The table's version read after the copy finished.
    pub after: SourceVersion,
    /// Taken before the request for `after` was sent. When `before` equals `after`, the copy
    /// equals the source from `read_at` through this instant.
    pub after_requested_at: SourceInstant,
    pub columns: Vec<ColumnSpec>,
    pub files: Vec<ObjectPath>,
}

/// The interface between the core and one kind of source.
pub trait SourceAdapter {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Reads the current version of every table in `tables`.
    ///
    /// Returns one [`Poll`] per requested table, in request order, or an error. A failed,
    /// partial, paginated or unexpected response is an error, so a poll never renews coverage
    /// for a table it did not fully read.
    fn poll(
        &self,
        tables: &[TableRef],
    ) -> impl Future<Output = Result<Vec<Poll>, Self::Error>> + Send;

    /// Copies `table` at one fixed source instant into files under `staging`.
    fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> impl Future<Output = Result<StagedCopy, Self::Error>> + Send;
}
