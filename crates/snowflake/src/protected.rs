use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use superheavy_core::policy::{
    Classification, MappingTable, PolicyState, PolicyStates, ReadPolicies,
};
use superheavy_core::{Ident, ObjectStore, SourceInstant, SourceVersion, TableRef};

use crate::metadata::{self, TableFacts};
use crate::source::{Observation, SnowflakeSource, SourceError, server_now};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policies {
    tag: String,
    read: Result<ReadPolicies, String>,
}

impl Policies {
    pub(crate) fn tag(&self) -> &str {
        &self.tag
    }

    fn read(state: Option<&PolicyState>, at: SourceInstant) -> Self {
        let read = match state {
            None => Err("the policy poller has not read the table's policies".to_string()),
            Some(state) => state.current_from(at).cloned(),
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

    pub(crate) fn copied_facts(&self, facts: &TableFacts) -> Result<TableFacts, String> {
        let read = self.read.as_ref().map_err(Clone::clone)?;
        if let Some(row_access) = &read.row_access {
            return Err(format!(
                "row access policy {} filters the rows each role reads",
                dotted(&row_access.policy)
            ));
        }
        servable(read, facts)
    }

    pub(crate) fn class_facts(
        &self,
        table: &TableRef,
        facts: &TableFacts,
    ) -> Result<(TableFacts, RoleTests), String> {
        let read = self.read.as_ref().map_err(Clone::clone)?;
        let Some(row_access) = &read.row_access else {
            return Err("the table has no row access policy".into());
        };
        if !row_access.database_roles_resolve_in(table) {
            return Err(format!(
                "row access policy {} tests database roles but it or a table its body reads is outside the table's database",
                dotted(&row_access.policy)
            ));
        }
        let tests = match &row_access.classification {
            Classification::RoleOnly {
                roles,
                database_roles,
                tests_current_role,
                mapping_tables,
            } => RoleTests {
                roles: roles.clone(),
                database_roles: database_roles.clone(),
                tests_current_role: *tests_current_role,
                mapping_tables: mapping_tables.clone(),
            },
            Classification::Unclassifiable { reason } => {
                return Err(format!(
                    "row access policy {} may depend on more than role context: {reason}",
                    dotted(&row_access.policy)
                ));
            }
        };
        Ok((servable(read, facts)?, tests))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RoleTests {
    /// Roles(P).
    pub roles: BTreeSet<String>,
    /// The database roles in Roles(P).
    pub database_roles: BTreeSet<String>,
    pub tests_current_role: bool,
    /// The tables the body reads, at the versions Roles(P) was read from.
    pub mapping_tables: Vec<MappingTable>,
}

fn dotted(table: &TableRef) -> String {
    table
        .path
        .iter()
        .map(|p| p.0.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn withheld(facts: &TableFacts, copied: &TableFacts) -> BTreeSet<Ident> {
    facts
        .columns
        .iter()
        .filter(|c| !copied.columns.iter().any(|kept| kept.name == c.name))
        .map(|c| c.name.clone())
        .collect()
}

fn servable(read: &ReadPolicies, facts: &TableFacts) -> Result<TableFacts, String> {
    if !read.live.is_empty() {
        return Err(format!(
            "{} keeps every query on the table live",
            read.live.iter().cloned().collect::<Vec<_>>().join(", ")
        ));
    }
    if read.created_on != facts.table.created_on {
        return Err(
            "the policies were read for another table under this name; the next policy cycle reads them"
                .into(),
        );
    }
    if !facts
        .columns
        .iter()
        .map(|c| (&c.name, metadata::policy_type(&c.ty)))
        .eq(read.columns.iter().map(|(name, ty)| (name, ty.clone())))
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
    pub(crate) async fn observe_policies(
        &self,
        tables: &[TableRef],
    ) -> Result<(SourceInstant, Vec<Option<Observation>>), SourceError> {
        let (at, mut observed) = self.observe(tables).await?;
        if !self.policy_states {
            return Ok((at, observed));
        }
        let states = PolicyStates::new(&self.store);
        let mut fetched_by = None;
        for (table, observation) in tables.iter().zip(&mut observed) {
            let Some(observation) = observation else {
                continue;
            };
            let policies = match states.read(table).await {
                Ok(Some(state)) if state.read_from > observation.at => {
                    let clock = match fetched_by {
                        Some(clock) => clock,
                        None => *fetched_by.insert(server_now(&self.poll_client).await?),
                    };
                    if state.read_from > clock {
                        Policies {
                            tag: "unknown".to_string(),
                            read: Err("the policies were read after the source clock".into()),
                        }
                    } else {
                        Policies::read(Some(&state), observation.at)
                    }
                }
                Ok(state) => Policies::read(state.as_ref(), observation.at),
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

#[cfg(test)]
mod plan_matches_run {
    use super::*;
    use crate::metadata::{ColumnType, ShowColumn, ShowTable};
    use superheavy_core::policy::{MappingTable, RowAccess};
    use superheavy_core::{Ident, SourceId};

    fn t(path: &str) -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: path.split('.').map(|p| Ident(p.into())).collect(),
        }
    }

    fn subsets(items: &[&'static str]) -> Vec<Vec<&'static str>> {
        (0..1u32 << items.len())
            .map(|mask| {
                items
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, s)| *s)
                    .collect()
            })
            .collect()
    }

    #[test]
    fn mirrorable_matches_what_run_copies() {
        let table = t("DB.S.T");
        let role_only = |database_roles: &[&str], mapping: &[&str]| Classification::RoleOnly {
            roles: ["ANALYST".to_string()].into(),
            database_roles: database_roles.iter().map(|r| r.to_string()).collect(),
            tests_current_role: true,
            mapping_tables: mapping
                .iter()
                .map(|m| MappingTable {
                    table: t(m),
                    created_on: 0,
                    change_token: "c".into(),
                })
                .collect(),
        };
        let row_accesses: Vec<Option<(Classification, &str)>> = vec![
            None,
            Some((role_only(&[], &[]), "DB.GOV.R")),
            Some((role_only(&[], &["OTHER.M.T"]), "OTHER.GOV.R")),
            Some((role_only(&["DR"], &[]), "DB.GOV.R")),
            Some((role_only(&["DR"], &[]), "OTHER.GOV.R")),
            Some((role_only(&["DR"], &["DB.M.T"]), "DB.GOV.R")),
            Some((role_only(&["DR"], &["OTHER.M.T"]), "DB.GOV.R")),
            Some((
                Classification::Unclassifiable {
                    reason: "CURRENT_USER".into(),
                },
                "DB.GOV.R",
            )),
        ];
        let mut agree = 0;
        let mut drift = Vec::new();
        for live in [vec![], vec!["aggregation policy DB.GOV.A".to_string()]] {
            for columns in [vec![], vec!["A"], vec!["A", "B"]] {
                for excluded in subsets(&["A", "B", "Z"]) {
                    for row_access in &row_accesses {
                        for serve_as in [vec![], vec![Ident("BI".into())]] {
                            let read = ReadPolicies {
                                created_on: 7,
                                columns: columns
                                    .iter()
                                    .map(|c| (Ident((*c).into()), "BOOLEAN".into()))
                                    .collect(),
                                excluded: excluded.iter().map(|c| Ident((*c).into())).collect(),
                                live: live.iter().cloned().collect(),
                                row_access: row_access.as_ref().map(|(c, p)| RowAccess {
                                    policy: t(p),
                                    body_hash: "00".into(),
                                    classification: c.clone(),
                                }),
                            };
                            let facts = TableFacts {
                                table: ShowTable {
                                    name: Ident("T".into()),
                                    created_on: 7,
                                    rows: 1,
                                    retention_days: 1,
                                    change_tracking: true,
                                    unsupported_kind: None,
                                },
                                columns: columns
                                    .iter()
                                    .map(|c| ShowColumn {
                                        table: Ident("T".into()),
                                        name: Ident((*c).into()),
                                        data_type: r#"{"type":"BOOLEAN","nullable":true}"#.into(),
                                        ty: ColumnType::Boolean,
                                        nullable: true,
                                    })
                                    .collect(),
                            };
                            let policies = Policies {
                                tag: "t".into(),
                                read: Ok(read.clone()),
                            };
                            let run = if read.row_access.is_some() {
                                !serve_as.is_empty() && policies.class_facts(&table, &facts).is_ok()
                            } else {
                                policies.copied_facts(&facts).is_ok()
                            };
                            let plan = read.mirrorable(&table, &serve_as).is_ok();
                            if plan == run {
                                agree += 1;
                            } else {
                                drift.push(format!(
                                    "plan={plan} run={run} live={live:?} columns={columns:?} excluded={excluded:?} ra={:?} serve_as={}",
                                    row_access.as_ref().map(|r| (r.1, matches!(r.0, Classification::RoleOnly { .. }))),
                                    serve_as.len()
                                ));
                            }
                        }
                    }
                }
            }
        }
        println!("agree={agree} drift={}", drift.len());
        for d in &drift {
            println!("DRIFT {d}");
        }
        assert!(drift.is_empty(), "drift");
    }
}
