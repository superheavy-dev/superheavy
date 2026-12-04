//! Object stores behind [`superheavy_core::ObjectStore`].

mod local;
mod s3;

pub use local::{DirectoryStore, MemoryStore};
pub use s3::S3Store;
