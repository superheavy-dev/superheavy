use std::time::Duration;

use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyStates, TablePolicies};
use superheavy_core::{ObjectStore, TableRef};
use superheavy_snowflake::PolicyPoller;

pub(crate) const POLICY_EVERY: Duration = Duration::from_secs(60);

pub(crate) const POLICY_MAX_AGE: Duration = Duration::from_secs(150);

pub(crate) async fn poll<S: ObjectStore + Sync>(
    poller: &PolicyPoller,
    states: &PolicyStates<'_, S>,
    tables: &[TableRef],
) -> Json {
    let read = match poller.cycle(tables).await {
        Ok(read) => read,
        Err(e) => return json!({ "event": "policies", "error": e }),
    };
    let unknown = read
        .iter()
        .filter(|s| matches!(s.policies, TablePolicies::Unknown { .. }))
        .count();
    let mut failed = None;
    for state in &read {
        if let Err(e) = states.write(state).await {
            failed.get_or_insert(e.to_string());
        }
    }
    json!({
        "event": "policies",
        "tables": read.len(),
        "unknown": unknown,
        "error": failed,
    })
}
