//! Snowflake source adapter.

mod access_log;
mod predicates;
mod sql_api;

pub use access_log::{
    ListedTable, Policies, UsageLog, Window, connected_account, list_tables, live_policies,
    missing_policy_privileges, parse_table_name, read_policies, read_usage, table_name,
    warehouse_credits_per_hour,
};
pub use predicates::{BaseColumns, predicate_columns};
pub use sql_api::{Client, Connection, Error, KeyPair};
