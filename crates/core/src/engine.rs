use std::future::Future;

use arrow_array::RecordBatch;
use futures_core::Stream;

use crate::MirrorTable;

/// A query engine that reads mirrored tables.
pub trait Engine {
    type Error: std::error::Error + Send + Sync + 'static;
    type Batches: Stream<Item = Result<RecordBatch, Self::Error>> + Send;

    /// Runs `sql`, written in the engine's own dialect, reading each table in `pins` at its
    /// pinned snapshot and no other.
    ///
    /// The caller consumes the whole stream before any byte reaches a client, so a failure at
    /// any batch can still be answered from the source.
    fn execute(
        &self,
        sql: &str,
        pins: &[MirrorTable],
    ) -> impl Future<Output = Result<Self::Batches, Self::Error>> + Send;
}
