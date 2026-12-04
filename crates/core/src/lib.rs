//! The source-agnostic core of Superheavy.
//!
//! The core never sees a source's type names, SQL dialect or credentials. A source adapter
//! implements [`SourceAdapter`]; mirrored data lives behind [`ObjectStore`] and [`Catalog`];
//! each table's [`TableState`] records which snapshot equals the source over which interval;
//! queries run through an [`Engine`].

mod catalog;
mod engine;
pub mod selection;
mod source;
mod state;
mod store;
mod table;

pub use catalog::{Catalog, CatalogError, CommitToken, FileCatalog};
pub use engine::Engine;
pub use source::{CopyOutcome, Ineligible, Observed, Poll, SourceAdapter, StagedCopy};
pub use state::{
    CommitRefused, CommittedCopy, CopyInProgress, Observation, PollRecord, Reading, Sighting,
    TableState,
};
pub use store::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
pub use table::{
    ColumnSpec, IcebergLocation, Ident, MirrorColumn, MirrorTable, MirrorType, SnapshotId,
    SourceId, SourceInstant, SourceType, SourceVersion, TableRef, Watermark,
};
