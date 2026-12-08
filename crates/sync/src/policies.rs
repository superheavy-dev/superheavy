use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyStates, TablePolicies};
use superheavy_core::{ObjectStore, TableRef};
use superheavy_snowflake::PolicyPoller;

/// Reads and stores the policies of `tables`, and reports whether the read may have resumed
/// the warehouse.
pub(crate) async fn poll<S: ObjectStore + Sync>(
    poller: &PolicyPoller,
    states: &PolicyStates<'_, S>,
    tables: &[TableRef],
) -> (Json, bool) {
    let (read, used_warehouse) = match poller.cycle(tables).await {
        Ok(cycle) => (cycle.states, cycle.used_warehouse),
        Err(e) => return (json!({ "event": "policies", "error": e }), true),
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
    (
        json!({
            "event": "policies",
            "tables": read.len(),
            "unknown": unknown,
            "warehouse": used_warehouse,
            "error": failed,
        }),
        used_warehouse,
    )
}
