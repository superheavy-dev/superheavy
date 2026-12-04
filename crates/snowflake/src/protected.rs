use std::time::Duration;

use sha2::{Digest, Sha256};
use superheavy_core::policy::{PolicyState, PolicyStates, ReadPolicies};
use superheavy_core::{ObjectStore, SourceInstant, SourceVersion, TableRef};

use crate::metadata::TableFacts;
use crate::source::{Observation, SnowflakeSource, SourceError};

/// A table's policies as one read of the policy poller's state found them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policies {
    /// Equal for two reads only when both found the same policies, or neither found any.
    tag: String,
    read: Result<ReadPolicies, String>,
}

impl Policies {
    fn read(
        state: Option<&PolicyState>,
        at: SourceInstant,
        created_on: i64,
        max_age: Duration,
    ) -> Self {
        let read = match state {
            None => Err("the policy poller has not read the table's policies".to_string()),
            Some(state) => match state.current(at, max_age) {
                Ok(_) if state.read_from.0 <= created_on => Err(
                    "the policies were read before the table was created; the next policy cycle reads them"
                        .to_string(),
                ),
                read => read.cloned(),
            },
        };
        let tag = match &read {
            Ok(read) => {
                let held = serde_json::to_vec(&(&read.excluded, &read.live, &read.row_access))
                    .expect("policies always serialize");
                format!("read:{}", hex(&Sha256::digest(held)))
            }
            Err(_) => "unknown".to_string(),
        };
        Self { tag, read }
    }

    /// The table as a copy may unload it: without the columns a masking or projection policy
    /// reaches. Fails while the policies are unknown, were read for other columns than the
    /// table has now, keep the table live, or include a row access policy.
    pub(crate) fn copied_facts(&self, facts: &TableFacts) -> Result<TableFacts, String> {
        let read = self.read.as_ref().map_err(Clone::clone)?;
        if !read.live.is_empty() {
            return Err(format!(
                "{} keeps every query on the table live",
                read.live.iter().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
        if let Some(row_access) = &read.row_access {
            return Err(format!(
                "row access policy {} filters the rows each role reads",
                row_access
                    .policy
                    .path
                    .iter()
                    .map(|p| p.0.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
            ));
        }
        if !facts
            .columns
            .iter()
            .map(|c| (&c.name, &c.data_type))
            .eq(read.columns.iter().map(|(name, ty)| (name, ty)))
        {
            return Err(
                "the policies were read for other columns than the table has now; the next policy cycle reads them again"
                    .into(),
            );
        }
        if let Some(missing) = read
            .excluded
            .iter()
            .find(|name| !facts.columns.iter().any(|c| c.name == **name))
        {
            return Err(format!(
                "the policies exclude {}, which the table does not have; the next policy cycle reads them again",
                missing.0
            ));
        }
        let columns: Vec<_> = facts
            .columns
            .iter()
            .filter(|c| !read.excluded.contains(&c.name))
            .cloned()
            .collect();
        if columns.is_empty() {
            return Err("a masking or projection policy reaches every column".into());
        }
        Ok(TableFacts {
            table: facts.table.clone(),
            columns,
        })
    }
}

/// VERSION, made to differ whenever the policies differ, so a policy change reads as a change
/// to the table.
pub(crate) fn with_policies(version: SourceVersion, policies: Option<&Policies>) -> SourceVersion {
    let Some(policies) = policies else {
        return version;
    };
    let mut hash = Sha256::new();
    for part in [version.as_bytes(), policies.tag.as_bytes()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    SourceVersion::new(hash.finalize().to_vec())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    /// Observes `tables` and, when the source reads policy states, each one's policies at the
    /// instant its version was read.
    pub(crate) async fn observe_policies(
        &self,
        tables: &[TableRef],
    ) -> Result<(SourceInstant, Vec<Option<Observation>>), SourceError> {
        let (at, mut observed) = self.observe(tables).await?;
        let Some(max_age) = self.policy_states else {
            return Ok((at, observed));
        };
        let states = PolicyStates::new(&self.store);
        for (table, observation) in tables.iter().zip(&mut observed) {
            let Some(observation) = observation else {
                continue;
            };
            let policies = match states.read(table).await {
                Ok(state) => Policies::read(
                    state.as_ref(),
                    observation.at,
                    observation.facts.table.created_on,
                    max_age,
                ),
                Err(e) => Policies {
                    tag: "unknown".to_string(),
                    read: Err(e.to_string()),
                },
            };
            observation.version = with_policies(observation.version.clone(), Some(&policies));
            observation.policies = Some(policies);
        }
        Ok((at, observed))
    }
}
