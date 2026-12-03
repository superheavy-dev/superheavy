//! Deterministic test tables and their canonical hashes.
//!
//! [`generate`] builds the same tables for the same seed on every platform and every run. Each
//! table's [`Digest`] is computed from a canonical text form of every value
//! ([`Value::canonical_text`]), so any engine that can render a value in that form can
//! recompute the digest from its own copy of the data.

mod digest;
mod generate;
mod json;
pub mod snowflake;
mod value;

pub use digest::{Digest, digest};
pub use generate::{SEED, generate};
pub use json::{Json, JsonNumber, NotPlainDecimal};
pub use value::{Column, ColumnType, Date, DateTime, Table, Time, Value};
