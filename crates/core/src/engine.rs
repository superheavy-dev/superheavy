use std::future::Future;

use arrow_array::RecordBatch;
use futures_core::Stream;

use crate::MirrorTable;

pub trait Engine {
    type Error: std::error::Error + Send + Sync + 'static;
    type Batches: Stream<Item = Result<RecordBatch, Self::Error>> + Send;

    /// Runs `sql`, written in the engine's own dialect, reading each table in `pins` at its
    /// pinned snapshot and no other.
    fn execute(
        &self,
        sql: &str,
        pins: &[MirrorTable],
    ) -> impl Future<Output = Result<Self::Batches, Self::Error>> + Send;
}
