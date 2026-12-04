//! Object stores behind [`superheavy_core::ObjectStore`].

mod local;
mod s3;

pub use local::LocalStore;
pub use s3::S3Store;
