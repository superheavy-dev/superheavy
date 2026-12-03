use std::future::Future;

use crate::{MirrorTable, ObjectPath, StoreError, TableRef};

/// The current Iceberg metadata of one mirrored table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogEntry {
    pub mirror: MirrorTable,
    pub metadata: ObjectPath,
}

/// Identifies the catalog state a commit builds on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitToken(pub String);

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("another commit changed {0:?} first")]
    Conflict(TableRef),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Where each mirrored table's current snapshot is recorded.
pub trait Catalog {
    /// Returns the table's current entry and the token to commit against, or `None` if the
    /// table has never been committed.
    fn load(
        &self,
        table: &TableRef,
    ) -> impl Future<Output = Result<Option<(CatalogEntry, CommitToken)>, CatalogError>> + Send;

    /// Makes `entry` current if the table's state still matches `expected` (`None`: the
    /// table has no entry yet). Otherwise returns [`CatalogError::Conflict`] and changes nothing.
    fn commit(
        &self,
        entry: CatalogEntry,
        expected: Option<&CommitToken>,
    ) -> impl Future<Output = Result<CommitToken, CatalogError>> + Send;
}
