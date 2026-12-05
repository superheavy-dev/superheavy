use std::collections::BTreeSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{Ident, ObjectPath, ObjectStore, PutMode, SourceInstant, StoreError, TableRef};

const POLICIES: &str = "_superheavy/policies/";

/// The policies on one mirrored table as one cycle of the policy poller read them. The router
/// and the sync controller decide what to copy and serve from this state alone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyState {
    pub table: TableRef,
    /// A source instant taken before the cycle's first read.
    pub read_from: SourceInstant,
    /// A source instant taken after the cycle's last read.
    pub read_until: SourceInstant,
    pub policies: TablePolicies,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TablePolicies {
    /// The cycle could not prove which policies apply. Every query on the table goes live and
    /// the table is not copied.
    Unknown {
        reason: String,
    },
    Read(Box<ReadPolicies>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadPolicies {
    /// The created_on of the table object the cycle read, in nanoseconds since the Unix epoch,
    /// listed the same before and after the cycle's reads. Another object under the table's
    /// name, such as a replacement or a swapped-in table, needs another cycle.
    pub created_on: i64,
    /// The table's columns and their source types, in table order, read before the
    /// attachments. The attachments describe these columns; a table whose columns differ now
    /// needs another cycle.
    pub columns: Vec<(Ident, String)>,
    /// Columns that a masking or projection policy reaches, directly or through a tag. They
    /// are never copied and never served.
    pub excluded: BTreeSet<Ident>,
    /// Policies that keep every query on the table live and the table out of the mirror, such
    /// as aggregation and join policies, an inactive row access policy and kinds the poller
    /// does not know.
    pub live: BTreeSet<String>,
    pub row_access: Option<RowAccess>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowAccess {
    /// The policy's database, schema and name.
    pub policy: TableRef,
    /// SHA-256 of the policy's signature, return type and body, so a body changed in place is
    /// a different hash.
    pub body_hash: String,
    pub classification: Classification,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Classification {
    /// The body depends only on role context and the mapping tables it reads, so one copy per
    /// class of sessions with equal role tests holds every row such a session may read.
    RoleOnly {
        /// Roles(P): every role name the body can test.
        roles: BTreeSet<String>,
        /// The database roles in Roles(P), which Snowflake resolves against the protected
        /// table's database.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        database_roles: BTreeSet<String>,
        /// Whether the body calls CURRENT_ROLE(), so a session's class key includes its
        /// current role.
        tests_current_role: bool,
        /// Every table the body reads, with the version the role names were read at.
        mapping_tables: Vec<MappingTable>,
    },
    /// The table stays live.
    Unclassifiable { reason: String },
}

impl RowAccess {
    /// Whether every database role the policy tests is known to resolve in `table`'s
    /// database: true when it tests none, or when the policy and every table its body reads
    /// are in `table`'s database. Otherwise the table is served live.
    pub fn database_roles_resolve_in(&self, table: &TableRef) -> bool {
        let Classification::RoleOnly {
            database_roles,
            mapping_tables,
            ..
        } = &self.classification
        else {
            return true;
        };
        let database = table.path.first();
        database_roles.is_empty()
            || (self.policy.path.first() == database
                && mapping_tables
                    .iter()
                    .all(|m| m.table.path.first() == database))
    }
}

/// A table a row access policy body reads, and its version when the poller read its role
/// names: a change to either value changes the rows of every class.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MappingTable {
    pub table: TableRef,
    /// Nanoseconds since the Unix epoch.
    pub created_on: i64,
    pub change_token: String,
}

impl PolicyState {
    /// The policies this state read, when it read them and its cycle began no more than
    /// `max_age` before `at`, a source instant; otherwise why the table's policies are unknown at
    /// `at`.
    pub fn current(&self, at: SourceInstant, max_age: Duration) -> Result<&ReadPolicies, String> {
        let policies = match &self.policies {
            TablePolicies::Unknown { reason } => return Err(reason.clone()),
            TablePolicies::Read(policies) => policies,
        };
        let age = at.0.saturating_sub(self.read_from.0);
        if u128::try_from(age).unwrap_or(0) > max_age.as_nanos() {
            return Err(format!(
                "the policies were last read {}s before, longer than {}s",
                age / 1_000_000_000,
                max_age.as_secs()
            ));
        }
        Ok(policies)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PolicyStoreError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("policy state at {path:?} is unreadable: {message}")]
    Corrupt { path: ObjectPath, message: String },
}

/// Where the policy poller keeps one [`PolicyState`] per table, at
/// `_superheavy/policies/<table key>.json`.
pub struct PolicyStates<'a, S> {
    store: &'a S,
}

impl<'a, S: ObjectStore + Sync> PolicyStates<'a, S> {
    pub fn new(store: &'a S) -> Self {
        Self { store }
    }

    fn path(table: &TableRef) -> ObjectPath {
        ObjectPath(format!("{POLICIES}{}.json", table.key()))
    }

    /// Replaces the table's state with `state`.
    pub async fn write(&self, state: &PolicyState) -> Result<(), PolicyStoreError> {
        let bytes = serde_json::to_vec_pretty(state).expect("policy states always serialize");
        self.store
            .put(&Self::path(&state.table), bytes, PutMode::Overwrite)
            .await?;
        Ok(())
    }

    /// The table's last written state, or `None` when none was written.
    pub async fn read(&self, table: &TableRef) -> Result<Option<PolicyState>, PolicyStoreError> {
        let path = Self::path(table);
        let object = match self.store.get(&path).await {
            Ok(object) => object,
            Err(StoreError::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let corrupt = |message: String| PolicyStoreError::Corrupt {
            path: path.clone(),
            message,
        };
        let state: PolicyState =
            serde_json::from_slice(&object.bytes).map_err(|e| corrupt(e.to_string()))?;
        if state.table != *table {
            return Err(corrupt(format!("it holds the state of {:?}", state.table)));
        }
        Ok(Some(state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SourceId;

    fn table() -> TableRef {
        TableRef {
            source: SourceId("ACME-PROD".into()),
            path: ["SALES", "PUBLIC", "ORDERS"]
                .map(|p| Ident(p.into()))
                .to_vec(),
        }
    }

    fn read(at: i64) -> PolicyState {
        PolicyState {
            table: table(),
            read_from: SourceInstant(at),
            read_until: SourceInstant(at + 1),
            policies: TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 0,
                columns: vec![(Ident("ID".into()), "NUMBER(38,0)".into())],
                excluded: BTreeSet::new(),
                live: BTreeSet::new(),
                row_access: None,
            })),
        }
    }

    #[test]
    fn a_state_is_current_only_within_its_age_and_never_when_unknown() {
        const SECOND: i64 = 1_000_000_000;
        let state = read(100 * SECOND);
        let minute = Duration::from_secs(60);
        assert!(state.current(SourceInstant(160 * SECOND), minute).is_ok());
        assert!(state.current(SourceInstant(50 * SECOND), minute).is_ok());
        assert!(
            state
                .current(SourceInstant(160 * SECOND + 1), minute)
                .is_err()
        );
        let unknown = PolicyState {
            policies: TablePolicies::Unknown {
                reason: "no privilege".into(),
            },
            ..state
        };
        assert_eq!(
            unknown.current(SourceInstant(100 * SECOND), minute),
            Err("no privilege".to_string())
        );
    }
}
