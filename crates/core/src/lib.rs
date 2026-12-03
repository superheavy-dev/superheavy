//! The source-agnostic core of Superheavy.
//!
//! The core never sees a source's type names, SQL dialect or credentials. A source adapter
//! implements [`SourceAdapter`]; mirrored data lives behind [`ObjectStore`] and [`Catalog`];
//! queries run through an [`Engine`].

mod catalog;
mod engine;
mod source;
mod store;
mod table;

pub use catalog::{Catalog, CatalogEntry, CatalogError, CommitToken};
pub use engine::Engine;
pub use source::{Poll, SourceAdapter, StagedCopy};
pub use store::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
pub use table::{
    ColumnSpec, IcebergLocation, Ident, MirrorTable, SnapshotId, SourceId, SourceInstant,
    SourceType, SourceVersion, TableRef, Watermark,
};
