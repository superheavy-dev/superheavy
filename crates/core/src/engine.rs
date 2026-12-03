use std::future::Future;

use arrow_array::RecordBatch;

use crate::MirrorTable;

/// A query engine that reads mirrored tables.
pub trait Engine {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Runs `sql`, written in the engine's own dialect, reading each table in `pins` at its
    /// pinned snapshot and no other.
    ///
    /// Returns the complete result. Nothing reaches a client until the whole result exists, so a
    /// failure can still be answered from the source.
    fn execute(
        &self,
        sql: &str,
        pins: &[MirrorTable],
    ) -> impl Future<Output = Result<Vec<RecordBatch>, Self::Error>> + Send;
}
