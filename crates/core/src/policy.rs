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
    /// How many seconds after `read_from` the state may still be used. The poller sets it from
    /// how often it reads, so a table whose poller stopped goes live once its state is older.
    #[serde(default = "sixty_second_cycle_max_age")]
    pub max_age_seconds: u64,
    pub policies: TablePolicies,
}

/// The longest interval a policy poller may read at.
pub const LONGEST_POLL: Duration = Duration::from_secs(3600);

/// The longest a policy state may serve: [`PolicyState::max_age_for`] the longest interval.
pub const MAX_AGE_CEILING: Duration = Duration::from_secs(2 * 3600 + 30);

fn sixty_second_cycle_max_age() -> u64 {
    PolicyState::max_age_for(Duration::from_secs(60)).as_secs()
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

impl ReadPolicies {
    /// Whether the mirror can copy `table` under these policies: no policy keeps it live, every
    /// excluded column is one of the table's columns, a masking or projection policy leaves at
    /// least one column, and a row access policy depends
    /// only on role context, resolves its database roles in `table`'s database and has
    /// `serve_as` roles to copy its classes under. Otherwise why every query on it stays live.
    pub fn mirrorable(&self, table: &TableRef, serve_as: &[Ident]) -> Result<(), String> {
        if !self.live.is_empty() {
            return Err(format!(
                "{} keeps every query on the table live",
                self.live.iter().cloned().collect::<Vec<_>>().join(", ")
            ));
        }
        if let Some(missing) = self
            .excluded
            .iter()
            .find(|name| !self.columns.iter().any(|(column, _)| column == *name))
        {
            return Err(format!(
                "the policies exclude {}, which the table does not have",
                missing.0
            ));
        }
        if self
            .columns
            .iter()
            .all(|(name, _)| self.excluded.contains(name))
        {
            return Err("a masking or projection policy reaches every column".into());
        }
        let Some(row_access) = &self.row_access else {
            return Ok(());
        };
        let policy = row_access
            .policy
            .path
            .iter()
            .map(|p| p.0.as_str())
            .collect::<Vec<_>>()
            .join(".");
        if let Classification::Unclassifiable { reason } = &row_access.classification {
            return Err(format!(
                "row access policy {policy} may depend on more than role context: {reason}"
            ));
        }
        if !row_access.database_roles_resolve_in(table) {
            return Err(format!(
                "row access policy {policy} tests database roles but it or a table its body reads is outside the table's database"
            ));
        }
        if serve_as.is_empty() {
            return Err(format!(
                "row access policy {policy} filters the rows each role reads and no serve-as role is set"
            ));
        }
        Ok(())
    }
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
    /// The age up to which a poller that starts a cycle every `every` lets its states serve:
    /// two intervals and 30 seconds, so one failed or slow cycle does not send tables live.
    pub fn max_age_for(every: Duration) -> Duration {
        every
            .saturating_mul(2)
            .saturating_add(Duration::from_secs(30))
    }

    /// The policies this state read, when it read them and its cycle began no more than
    /// `max_age_seconds` before `at`, an upper bound on the source's clock; otherwise why the
    /// table's policies are unknown at `at`. A cycle that began after `at` has no age that can
    /// be checked, and a stamp above [`MAX_AGE_CEILING`] was not written by a poller, so both
    /// are unknown too.
    pub fn current(&self, at: SourceInstant) -> Result<&ReadPolicies, String> {
        if self.read_from > at {
            return Err(
                "the policies were read after the source instant they are checked at".into(),
            );
        }
        self.current_from(at)
    }

    /// Like [`PolicyState::current`], except that a cycle that began after `at` counts as
    /// current: for a reader whose `at` is when it observed the table, before the state was
    /// read, rather than the source's clock now.
    pub fn current_from(&self, at: SourceInstant) -> Result<&ReadPolicies, String> {
        let policies = match &self.policies {
            TablePolicies::Unknown { reason } => return Err(reason.clone()),
            TablePolicies::Read(policies) => policies,
        };
        if self.max_age_seconds > MAX_AGE_CEILING.as_secs() {
            return Err(format!(
                "the policies claim to serve for {}s, longer than any poller allows",
                self.max_age_seconds
            ));
        }
        let age = i128::from(at.0) - i128::from(self.read_from.0);
        if age > i128::from(self.max_age_seconds) * 1_000_000_000 {
            return Err(format!(
                "the policies were last read {}s before, longer than {}s",
                age / 1_000_000_000,
                self.max_age_seconds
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
            max_age_seconds: 60,
            policies: TablePolicies::Read(Box::new(ReadPolicies {
                created_on: 0,
                columns: vec![(Ident("ID".into()), "NUMBER(38,0)".into())],
                excluded: BTreeSet::new(),
                live: BTreeSet::new(),
                row_access: None,
            })),
        }
    }

    fn ident(name: &str) -> Ident {
        Ident(name.into())
    }

    fn masked_and_filtered(classification: Classification, policy_db: &str) -> ReadPolicies {
        ReadPolicies {
            created_on: 0,
            columns: vec![
                (ident("ID"), "NUMBER(38,0)".into()),
                (ident("SSN"), "VARCHAR(11)".into()),
            ],
            excluded: [ident("SSN")].into(),
            live: BTreeSet::new(),
            row_access: Some(RowAccess {
                policy: TableRef {
                    source: SourceId("ACME-PROD".into()),
                    path: [policy_db, "GOV", "BY_REGION"].map(ident).to_vec(),
                },
                body_hash: "00".into(),
                classification,
            }),
        }
    }

    fn role_only(database_roles: &[&str]) -> Classification {
        Classification::RoleOnly {
            roles: ["ANALYST".to_string()].into(),
            database_roles: database_roles.iter().map(|r| r.to_string()).collect(),
            tests_current_role: true,
            mapping_tables: Vec::new(),
        }
    }

    #[test]
    fn excluded_columns_and_role_only_row_access_with_serve_as_roles_are_mirrorable() {
        let serve_as = [ident("BI_READER")];
        let mut masked = masked_and_filtered(role_only(&[]), "SALES");
        masked.row_access = None;
        assert_eq!(masked.mirrorable(&table(), &[]), Ok(()));
        let filtered = masked_and_filtered(role_only(&["SALES_READER"]), "SALES");
        assert_eq!(filtered.mirrorable(&table(), &serve_as), Ok(()));
    }

    #[test]
    fn every_other_protected_table_stays_live_with_the_reason() {
        let serve_as = [ident("BI_READER")];
        let refused = |read: ReadPolicies, serve_as: &[Ident]| {
            read.mirrorable(&table(), serve_as).unwrap_err()
        };
        assert_eq!(
            refused(masked_and_filtered(role_only(&[]), "SALES"), &[]),
            "row access policy SALES.GOV.BY_REGION filters the rows each role reads and no serve-as role is set"
        );
        assert!(
            refused(
                masked_and_filtered(
                    Classification::Unclassifiable {
                        reason: "it calls CURRENT_USER()".into()
                    },
                    "SALES"
                ),
                &serve_as
            )
            .contains("may depend on more than role context: it calls CURRENT_USER()")
        );
        assert!(
            refused(
                masked_and_filtered(role_only(&["SALES_READER"]), "GOVERNANCE"),
                &serve_as
            )
            .contains("tests database roles")
        );
        let mut live = masked_and_filtered(role_only(&[]), "SALES");
        live.live.insert("aggregation policy SALES.GOV.AGG".into());
        assert_eq!(
            refused(live, &serve_as),
            "aggregation policy SALES.GOV.AGG keeps every query on the table live"
        );
        let mut dropped = masked_and_filtered(role_only(&[]), "SALES");
        dropped.columns.retain(|(name, _)| name.0 != "SSN");
        assert_eq!(
            refused(dropped, &serve_as),
            "the policies exclude SSN, which the table does not have"
        );
        let mut all_masked = masked_and_filtered(role_only(&[]), "SALES");
        all_masked.excluded.insert(ident("ID"));
        assert_eq!(
            refused(all_masked, &serve_as),
            "a masking or projection policy reaches every column"
        );
    }

    #[test]
    fn a_state_is_current_only_within_its_age_and_never_when_unknown() {
        const SECOND: i64 = 1_000_000_000;
        let state = read(100 * SECOND);
        assert!(state.current(SourceInstant(160 * SECOND)).is_ok());
        assert!(state.current(SourceInstant(100 * SECOND)).is_ok());
        assert!(state.current(SourceInstant(100 * SECOND - 1)).is_err());
        assert!(state.current(SourceInstant(50 * SECOND)).is_err());
        assert!(state.current_from(SourceInstant(50 * SECOND)).is_ok());
        assert!(state.current(SourceInstant(160 * SECOND + 1)).is_err());
        assert!(state.current_from(SourceInstant(160 * SECOND + 1)).is_err());
        let unknown = PolicyState {
            policies: TablePolicies::Unknown {
                reason: "no privilege".into(),
            },
            ..state
        };
        assert_eq!(
            unknown.current(SourceInstant(100 * SECOND)),
            Err("no privilege".to_string())
        );
    }

    #[test]
    fn a_poller_reading_every_interval_keeps_states_for_two_intervals_and_thirty_seconds() {
        assert_eq!(
            PolicyState::max_age_for(Duration::from_secs(60)),
            Duration::from_secs(150)
        );
        assert_eq!(
            PolicyState::max_age_for(Duration::from_secs(300)),
            Duration::from_secs(630)
        );
    }

    #[test]
    fn a_stamp_above_the_longest_interval_window_is_unknown() {
        const SECOND: i64 = 1_000_000_000;
        assert_eq!(MAX_AGE_CEILING, PolicyState::max_age_for(LONGEST_POLL));
        let mut state = read(0);
        state.max_age_seconds = 7230;
        assert!(state.current(SourceInstant(7230 * SECOND)).is_ok());
        assert!(state.current(SourceInstant(7230 * SECOND + 1)).is_err());
        state.max_age_seconds = 7231;
        assert!(state.current(SourceInstant(SECOND)).is_err());
        assert!(state.current_from(SourceInstant(SECOND)).is_err());
        state.max_age_seconds = u64::MAX;
        assert!(state.current(SourceInstant(SECOND)).is_err());
    }

    #[test]
    fn a_state_written_without_its_max_age_keeps_the_sixty_second_cycle_window() {
        let mut json = serde_json::to_value(read(0)).unwrap();
        json.as_object_mut().unwrap().remove("max_age_seconds");
        let state: PolicyState = serde_json::from_value(json).unwrap();
        assert_eq!(state.max_age_seconds, 150);
    }
}
