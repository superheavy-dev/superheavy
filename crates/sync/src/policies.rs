use serde_json::{Value as Json, json};
use superheavy_core::policy::{PolicyStates, TablePolicies};
use superheavy_core::{ObjectStore, TableRef};
use superheavy_snowflake::PolicyPoller;

pub(crate) struct Poll {
    pub line: Json,
    pub used_warehouse: bool,
    pub published: bool,
}

pub(crate) async fn poll<S: ObjectStore + Sync>(
    poller: &PolicyPoller,
    states: &PolicyStates<'_, S>,
    tables: &[TableRef],
) -> Poll {
    let (read, used_warehouse) = match poller.cycle(tables).await {
        Ok(cycle) => (cycle.states, cycle.used_warehouse),
        Err(e) => {
            return Poll {
                line: json!({ "event": "policies", "error": e }),
                used_warehouse: true,
                published: false,
            };
        }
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
    Poll {
        published: failed.is_none(),
        line: json!({
            "event": "policies",
            "tables": read.len(),
            "unknown": unknown,
            "warehouse": used_warehouse,
            "error": failed,
        }),
        used_warehouse,
    }
}
