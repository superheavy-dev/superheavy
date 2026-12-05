use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use superheavy_core::policy::{MappingTable, RowAccess};
use superheavy_core::{
    CopyOutcome, Ident, ObjectPath, ObjectStore, SourceInstant, SourceVersion, TableRef,
};

use crate::Rows;
use crate::protected::RoleTests;
use crate::source::{
    DOES_NOT_EXIST, SnowflakeSource, SourceError, TOKENS_PER_SELECT, literal, quote, read_tokens,
    server_now,
};

/// K: everything a row access policy whose body depends only on role context can learn about a
/// session. Sessions with equal K read equal rows.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClassKey {
    /// IS_ROLE_IN_SESSION for every role in Roles(P).
    pub in_session: BTreeMap<String, bool>,
    pub current_role: CurrentRole,
    /// IS_DATABASE_ROLE_IN_SESSION for every database role in Roles(P), probed while the
    /// protected table's database is the session's current database.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub database_roles_in_session: BTreeMap<String, bool>,
}

/// CURRENT_ROLE() as far as the body can tell it apart.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "role", rename_all = "snake_case")]
pub enum CurrentRole {
    /// The body never calls CURRENT_ROLE().
    Untested,
    /// A role in Roles(P).
    Named(String),
    /// Any role outside Roles(P); the body cannot tell them apart.
    Other,
}

/// A copy of a row access table's rows as sessions of class `key` read them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClassCopy {
    pub key: ClassKey,
    /// Its versions are [`class_version`]s of the table's versions under `key`.
    pub outcome: CopyOutcome,
}

/// The serve-as roles of one class and the copy taken under the first of them.
#[derive(Debug)]
pub struct ClassCopies {
    pub key: ClassKey,
    pub roles: Vec<Ident>,
    pub copy: Result<ClassCopy, SourceError>,
}

/// The last path part of every class copy's table, before the digest that names its class.
pub const CLASS_PART: &str = "class:";

/// Where the mirror keeps the copy of `table` for sessions of class `key` under the row access
/// policy `access`: the table's path with one more part that a Snowflake name never has. The
/// part digests the policy, its body hash, its classification with the mapping tables'
/// versions, and `key`, so a copy taken under another body, mapping table version or class is
/// never found under this name.
pub fn class_table(table: &TableRef, access: &RowAccess, key: &ClassKey) -> TableRef {
    let parts = serde_json::to_vec(&(access, key)).expect("class keys always serialize");
    let digest: String = Sha256::digest(parts)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let mut path = table.path.clone();
    path.push(Ident(format!("{CLASS_PART}{digest}")));
    TableRef {
        source: table.source.clone(),
        path,
    }
}

/// A class copy's version: `version`, a version of its table that already holds the policy
/// body hash and the mapping tables' versions, made to differ for every other K.
pub fn class_version(version: &SourceVersion, key: &ClassKey) -> SourceVersion {
    let key = serde_json::to_vec(key).expect("class keys always serialize");
    let mut hash = Sha256::new();
    for part in [version.as_bytes(), b"class".as_slice(), &key] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    SourceVersion::new(hash.finalize().to_vec())
}

fn under_class(outcome: CopyOutcome, key: &ClassKey) -> CopyOutcome {
    match outcome {
        CopyOutcome::Staged(mut staged) => {
            staged.before = class_version(&staged.before, key);
            staged.after = class_version(&staged.after, key);
            CopyOutcome::Staged(staged)
        }
        CopyOutcome::Ineligible { version, reasons } => CopyOutcome::Ineligible {
            version: class_version(&version, key),
            reasons,
        },
    }
}

/// A session of one serve-as role with no secondary roles, probed for its K before and after
/// its statements. When the body tests database roles, the protected table's database is the
/// session's current database.
pub(crate) struct ClassSession<'a> {
    pub role: &'a Ident,
    pub tests: &'a RoleTests,
    pub database: &'a Ident,
}

impl ClassSession<'_> {
    fn probe(&self) -> String {
        let roles = self
            .tests
            .roles
            .iter()
            .map(|r| format!("IS_ROLE_IN_SESSION({})", literal(r)));
        let database_roles = self
            .tests
            .database_roles
            .iter()
            .map(|r| format!("IS_DATABASE_ROLE_IN_SESSION({})", literal(r)));
        let database =
            (!self.tests.database_roles.is_empty()).then(|| "CURRENT_DATABASE()".to_string());
        std::iter::once("CURRENT_ROLE()".to_string())
            .chain(roles)
            .chain(database)
            .chain(database_roles)
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn key(&self, rows: &Rows) -> Result<ClassKey, SourceError> {
        let unexpected = || {
            SourceError::Unexpected(format!(
                "role probe for {} roles and {} database roles returned {:?}",
                self.tests.roles.len(),
                self.tests.database_roles.len(),
                rows.rows
            ))
        };
        let [row] = rows.rows.as_slice() else {
            return Err(unexpected());
        };
        let Some((Some(current), rest)) = row.split_first() else {
            return Err(unexpected());
        };
        if rest.len() < self.tests.roles.len() {
            return Err(unexpected());
        }
        let (held, rest) = rest.split_at(self.tests.roles.len());
        let database_held = match rest {
            [] if self.tests.database_roles.is_empty() => &[][..],
            [database, held @ ..]
                if !self.tests.database_roles.is_empty()
                    && held.len() == self.tests.database_roles.len() =>
            {
                if database.as_deref() != Some(self.database.0.as_str()) {
                    return Err(SourceError::Unexpected(format!(
                        "the session for serve-as role {:?} has current database {database:?}, not {:?}",
                        self.role.0, self.database.0
                    )));
                }
                held
            }
            _ => return Err(unexpected()),
        };
        if *current != self.role.0 {
            return Err(SourceError::Unexpected(format!(
                "the session for serve-as role {:?} runs as {current:?}",
                self.role.0
            )));
        }
        let tested = |roles: &BTreeSet<String>, held: &[Option<String>]| {
            roles
                .iter()
                .zip(held)
                .map(|(role, held)| match held.as_deref() {
                    Some("true") => Ok((role.clone(), true)),
                    Some("false") => Ok((role.clone(), false)),
                    _ => Err(unexpected()),
                })
                .collect::<Result<BTreeMap<_, _>, _>>()
        };
        let in_session = tested(&self.tests.roles, held)?;
        let database_roles_in_session = tested(&self.tests.database_roles, database_held)?;
        let current_role = match (
            self.tests.tests_current_role,
            self.tests.roles.contains(current),
        ) {
            (false, _) => CurrentRole::Untested,
            (true, true) => CurrentRole::Named(current.clone()),
            (true, false) => CurrentRole::Other,
        };
        Ok(ClassKey {
            in_session,
            current_role,
            database_roles_in_session,
        })
    }

    /// Runs `statements` in this session and returns their results and the session's K, which
    /// must be the same before and after them.
    pub(crate) async fn run(
        &self,
        client: &crate::Client,
        statements: &[&str],
    ) -> Result<(Vec<Rows>, ClassKey), SourceError> {
        let use_role = format!("USE ROLE {}", quote(self.role));
        let use_database = format!("USE DATABASE {}", quote(self.database));
        let probe = format!("SELECT {}", self.probe());
        let mut all = vec![use_role.as_str(), "USE SECONDARY ROLES NONE"];
        if !self.tests.database_roles.is_empty() {
            all.push(&use_database);
        }
        all.push(&probe);
        let probed = all.len() - 1;
        all.extend_from_slice(statements);
        all.push(&probe);
        let mut results = client.query_session(&all).await?;
        let after = self.key(&results.pop().expect("one result per statement"))?;
        let before = self.key(&results[probed])?;
        if before != after {
            return Err(SourceError::ClassChanged(self.role.clone()));
        }
        Ok((results.split_off(probed + 1), before))
    }
}

/// A loss the sibling census holds for a table: from `since` the table may have been other data
/// without its version changing, until a copy that began after the census raised the loss
/// commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loss {
    pub since: SourceInstant,
    raised: u64,
}

impl<S: ObjectStore + Sync> SnowflakeSource<S> {
    /// The loss the census holds for `table`, whether or not a copy claimed it.
    pub fn loss(&self, table: &TableRef) -> Option<Loss> {
        let path = self.path(table).ok()?.map(Clone::clone);
        let census = self.census.lock().expect("census lock");
        census.as_ref()?.lost.get(&path).map(|lost| Loss {
            since: lost.since,
            raised: lost.raised,
        })
    }

    /// Whether each of `mappings` still holds the change token the policy cycle recorded, read
    /// after `after`. A mapping table that no longer exists has changed.
    pub async fn mappings_unchanged(
        &self,
        mappings: &[MappingTable],
        after: SourceInstant,
    ) -> Result<Vec<bool>, SourceError> {
        let paths = mappings
            .iter()
            .map(|m| self.path(&m.table))
            .collect::<Result<Vec<_>, _>>()?;
        let mut unchanged = Vec::with_capacity(mappings.len());
        for (batch, paths) in mappings
            .chunks(TOKENS_PER_SELECT)
            .zip(paths.chunks(TOKENS_PER_SELECT))
        {
            let tokens = match read_tokens(&self.poll_client, after, paths).await {
                Ok((_, tokens)) => tokens.into_iter().map(Some).collect(),
                Err(SourceError::Snowflake(crate::Error::Statement { code, .. }))
                    if DOES_NOT_EXIST.contains(&code.as_str()) =>
                {
                    let mut tokens = Vec::with_capacity(paths.len());
                    for path in paths {
                        tokens.push(
                            match read_tokens(&self.poll_client, after, std::slice::from_ref(path))
                                .await
                            {
                                Ok((_, mut token)) => token.pop(),
                                Err(SourceError::Snowflake(crate::Error::Statement {
                                    code,
                                    ..
                                })) if DOES_NOT_EXIST.contains(&code.as_str()) => None,
                                Err(e) => return Err(e),
                            },
                        );
                    }
                    tokens
                }
                Err(e) => return Err(e),
            };
            unchanged.extend(
                batch
                    .iter()
                    .zip(tokens)
                    .map(|(m, token)| token.as_ref() == Some(&m.change_token)),
            );
        }
        Ok(unchanged)
    }

    /// Copies `table`, which carries a row access policy whose body depends only on role
    /// context, once per class of `serve_as`: each role's K is probed in a session of that
    /// role alone, roles with equal K share one copy taken under the first of them into
    /// `staging(K)`, and that copy's own probes must find the same K. The sync user needs each
    /// serve-as role granted, and each role needs to write to the stage, because the unload
    /// runs with it as the only role.
    pub async fn class_copies(
        &self,
        table: &TableRef,
        serve_as: &[Ident],
        staging: impl Fn(&ClassKey) -> ObjectPath,
    ) -> Result<Vec<ClassCopies>, SourceError> {
        let classes = self.class_keys(table, serve_as).await?;
        let mut copies = Vec::new();
        for (key, roles) in classes {
            let copy = match self.class_copy(table, &roles[0], &staging(&key)).await {
                Ok((outcome, Some(copied))) if copied == key => Ok(ClassCopy {
                    outcome: under_class(outcome, &key),
                    key: copied,
                }),
                Ok((outcome @ CopyOutcome::Ineligible { .. }, None)) => Ok(ClassCopy {
                    outcome: under_class(outcome, &key),
                    key: key.clone(),
                }),
                Ok(_) => Err(SourceError::ClassChanged(roles[0].clone())),
                Err(e) => Err(e),
            };
            copies.push(ClassCopies { key, roles, copy });
        }
        Ok(copies)
    }

    /// The classes of `serve_as` for `table`, which carries a row access policy whose body
    /// depends only on role context: each role's K, probed in a session of that role alone, with
    /// the roles that share it in `serve_as` order.
    pub async fn class_keys(
        &self,
        table: &TableRef,
        serve_as: &[Ident],
    ) -> Result<BTreeMap<ClassKey, Vec<Ident>>, SourceError> {
        let [database, ..] = self.path(table)?;
        let tests = self.role_tests(table).await?;
        let mut classes: BTreeMap<ClassKey, Vec<Ident>> = BTreeMap::new();
        for role in serve_as {
            let session = ClassSession {
                role,
                tests: &tests,
                database,
            };
            let (_, key) = session.run(&self.client, &[]).await?;
            classes.entry(key).or_default().push(role.clone());
        }
        Ok(classes)
    }

    /// Fails unless every table the body reads is still the object, at the change token, the
    /// policy cycle read Roles(P) from: a mapping row added since can admit a role the class keys
    /// do not test.
    pub(crate) async fn require_mapping_read(
        &self,
        table: &TableRef,
        tests: &RoleTests,
    ) -> Result<(), SourceError> {
        let refused = |reason: String| SourceError::Policies {
            table: table.clone(),
            reason,
        };
        let mut paths = Vec::new();
        for mapping in &tests.mapping_tables {
            match mapping.table.path.as_slice() {
                [d, s, n] if mapping.table.source == table.source => paths.push([d, s, n]),
                _ => {
                    return Err(refused(format!(
                        "{:?} is not a table of this source",
                        mapping.table
                    )));
                }
            }
        }
        if paths.is_empty() {
            return Ok(());
        }
        for (mapping, [database, schema, name]) in tests.mapping_tables.iter().zip(&paths) {
            let sql = format!(
                "SHOW TABLES IN SCHEMA {}.{}",
                quote(database),
                quote(schema)
            );
            let listed = self.client.query_rows(&sql, &[]).await?;
            let listed =
                crate::metadata::parse_show_tables(&listed).map_err(SourceError::Unexpected)?;
            match listed
                .iter()
                .filter(|t| t.name == **name)
                .collect::<Vec<_>>()
                .as_slice()
            {
                [t] if t.created_on == mapping.created_on => {}
                _ => {
                    return Err(refused(format!(
                        "mapping table {:?} is not the table the policy cycle read",
                        mapping.table
                    )));
                }
            }
        }
        let owned: Vec<[Ident; 3]> = paths.iter().map(|p| p.map(Clone::clone)).collect();
        let census = self.sibling_census(&owned).await?;
        for (mapping, path) in tests.mapping_tables.iter().zip(&owned) {
            let standing =
                crate::siblings::standing(&census, path, mapping.created_on, &mapping.change_token);
            if standing != crate::siblings::Standing::Clean
                || crate::siblings::shares_created_on(&census, path)
            {
                return Err(refused(format!(
                    "mapping table {:?} is not listed once, unshared, at the recorded created_on, so its version cannot be told apart",
                    mapping.table
                )));
            }
        }
        let at = server_now(&self.client).await?;
        let (_, tokens) = read_tokens(&self.client, at, &paths).await?;
        for (mapping, token) in tests.mapping_tables.iter().zip(tokens) {
            if token != mapping.change_token {
                return Err(refused(format!(
                    "mapping table {:?} changed since the policy cycle read its role names",
                    mapping.table
                )));
            }
        }
        Ok(())
    }

    async fn role_tests(&self, table: &TableRef) -> Result<RoleTests, SourceError> {
        let (_, observed) = self.observe_policies(std::slice::from_ref(table)).await?;
        let Some(Some(observed)) = observed.into_iter().next() else {
            return Err(SourceError::Unexpected(format!("{table:?} does not exist")));
        };
        let refused = |reason| SourceError::Policies {
            table: table.clone(),
            reason,
        };
        let policies = observed
            .policies
            .ok_or_else(|| refused("the source reads no policy states".into()))?;
        let (_, tests) = policies
            .class_facts(table, &observed.facts)
            .map_err(refused)?;
        Ok(tests)
    }
}
