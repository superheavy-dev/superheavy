use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Value as Json, json};
use superheavy_core::policy::{
    Classification, MappingTable, PolicyStates, RowAccess, TablePolicies,
};
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, Ident, ObjectPath, ObjectStore, Observed, Poll,
    SourceAdapter, SourceInstant, SourceVersion, TableRef,
};
use superheavy_snowflake::{
    CLASS_PART, ClassKey, Client, Loss, PolicyPoller, SnowflakeSource, SourceError, class_table,
    class_version,
};

/// What the daemon serves beyond the approved tables themselves.
#[derive(Default)]
pub(crate) struct Serving {
    /// Reads the policies of every approved table and stores them beside the mirror.
    pub policies: Option<PolicyPoller>,
    /// The roles whose sessions read row access tables from class copies.
    pub serve_as: Vec<Ident>,
    /// The warehouse copies run on, suspended once a copy round staged its copies.
    pub warehouse: Option<Warehouse>,
}

/// The daemon's source: Snowflake, where each approved table under a row access policy whose
/// body depends only on role context also stands for one table per class of the serve-as
/// roles, named by [`class_table`]. A class table's version is the [`class_version`] of its
/// table's, so a poll confirms its copy only while the table, the policy body and the class are
/// unchanged; every poll also reads the change tokens of the mapping tables the policy reads, and
/// a token the policy cycle did not record makes the class table changed.
pub(crate) struct DaemonSource<S> {
    source: SnowflakeSource<S>,
    store: S,
    serve_as: Vec<Ident>,
    warehouse: Option<Warehouse>,
    known: Mutex<BTreeMap<TableRef, Class>>,
    losses: Mutex<Losses>,
    report: Box<dyn Fn(Json) + Send + Sync>,
}

/// Each class table's hold on its table's census loss: a class copy claims the loss when it
/// begins and settles it for its class alone when it commits.
#[derive(Default)]
struct Losses {
    claimed: BTreeMap<TableRef, Loss>,
    settled: BTreeMap<TableRef, Loss>,
}

#[derive(Clone, Debug)]
struct Class {
    table: TableRef,
    access: RowAccess,
    key: ClassKey,
    role: Ident,
}

/// The class tables one refresh found.
pub(crate) struct Refresh {
    /// Each class table to poll and copy, with its table.
    pub derived: BTreeMap<TableRef, TableRef>,
    /// Stored class tables of approved tables that no current class names.
    pub retired: Vec<TableRef>,
}

impl<S: ObjectStore + Clone + Send + Sync> DaemonSource<S> {
    pub(crate) fn new(
        source: SnowflakeSource<S>,
        store: S,
        serve_as: Vec<Ident>,
        warehouse: Option<Warehouse>,
        report: impl Fn(Json) + Send + Sync + 'static,
    ) -> Self {
        Self {
            source,
            store,
            serve_as,
            warehouse,
            known: Mutex::default(),
            losses: Mutex::default(),
            report: Box::new(report),
        }
    }

    pub(crate) fn snowflake(&self) -> &SnowflakeSource<S> {
        &self.source
    }

    /// Reads the classes of every approved table under a role-only row access policy. A table
    /// whose policies or classes cannot be read has no class table polled or copied until they
    /// can, so no poll confirms a class it could not check, and none is retired; a stored class
    /// table of an approved table is retired once its table's policies and classes are read and
    /// no current class names it.
    pub(crate) async fn refresh(&self, approved: &[TableRef]) -> Refresh {
        let stored: Vec<TableRef> = match FileCatalog::new(self.store.clone()).tables().await {
            Ok(tables) => tables.into_iter().filter_map(|(_, t)| t.ok()).collect(),
            Err(e) => {
                self.error(None, &e.to_string());
                Vec::new()
            }
        };
        let mut refresh = Refresh {
            derived: BTreeMap::new(),
            retired: Vec::new(),
        };
        for table in approved {
            let wanted = match self.classes(table).await {
                Ok(wanted) => wanted,
                Err(e) => {
                    if let Some(e) = e {
                        self.error(Some(table), &e);
                    }
                    continue;
                }
            };
            refresh.retired.extend(
                stored
                    .iter()
                    .filter(|t| class_of(t, table) && !wanted.contains_key(*t))
                    .cloned(),
            );
            for class in wanted.keys() {
                refresh.derived.insert(class.clone(), table.clone());
            }
            self.known.lock().expect("lock poisoned").extend(wanted);
        }
        refresh
    }

    /// The class tables `table` has now, or why they cannot be known: `Err(None)` while its
    /// policies are unknown.
    async fn classes(&self, table: &TableRef) -> Result<BTreeMap<TableRef, Class>, Option<String>> {
        if self.serve_as.is_empty() {
            return Ok(BTreeMap::new());
        }
        let access = match self.row_access(table).await {
            Some(Some(access)) => access,
            Some(None) => return Ok(BTreeMap::new()),
            None => return Err(None),
        };
        if !matches!(access.classification, Classification::RoleOnly { .. }) {
            return Ok(BTreeMap::new());
        }
        let keys = self
            .source
            .class_keys(table, &self.serve_as)
            .await
            .map_err(|e| Some(e.to_string()))?;
        Ok(keys
            .into_iter()
            .map(|(key, roles)| {
                let class = Class {
                    table: table.clone(),
                    access: access.clone(),
                    role: roles[0].clone(),
                    key,
                };
                (class_table(table, &access, &class.key), class)
            })
            .collect())
    }

    /// The row access policy the policy poller last read on `table`, or `None` while its
    /// policies are unknown.
    async fn row_access(&self, table: &TableRef) -> Option<Option<RowAccess>> {
        match PolicyStates::new(&self.store).read(table).await {
            Ok(Some(state)) => match state.policies {
                TablePolicies::Read(read) => Some(read.row_access),
                TablePolicies::Unknown { .. } => None,
            },
            _ => None,
        }
    }

    fn error(&self, table: Option<&TableRef>, error: &str) {
        (self.report)(json!({
            "event": "error",
            "during": "classes",
            "table": table.map(names),
            "error": error,
        }));
    }

    fn class(&self, table: &TableRef) -> Option<Class> {
        self.known
            .lock()
            .expect("lock poisoned")
            .get(table)
            .cloned()
    }
}

impl<S: ObjectStore + Clone + Send + Sync> SourceAdapter for DaemonSource<S> {
    type Error = SourceError;

    async fn poll(&self, tables: &[TableRef]) -> Result<Vec<Poll>, SourceError> {
        let classes: Vec<Option<Class>> = tables.iter().map(|t| self.class(t)).collect();
        let mut read = BTreeSet::new();
        let bases: Vec<TableRef> = tables
            .iter()
            .zip(&classes)
            .map(|(t, class)| class.as_ref().map_or(t, |c| &c.table))
            .filter(|t| read.insert((*t).clone()))
            .cloned()
            .collect();
        let polls: BTreeMap<TableRef, Poll> = self
            .source
            .poll(&bases)
            .await?
            .into_iter()
            .map(|p| (p.table.clone(), p))
            .collect();
        let mappings: Vec<MappingTable> = classes
            .iter()
            .flatten()
            .flat_map(|c| mapping_tables(&c.access))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let after = polls.values().map(|p| p.observed_at).max();
        let unchanged: Option<BTreeMap<MappingTable, bool>> = match after {
            Some(after) if !mappings.is_empty() => {
                match self.source.mappings_unchanged(&mappings, after).await {
                    Ok(unchanged) => Some(mappings.into_iter().zip(unchanged).collect()),
                    Err(e) => {
                        self.error(None, &e.to_string());
                        None
                    }
                }
            }
            _ => Some(BTreeMap::new()),
        };
        tables
            .iter()
            .zip(classes)
            .map(|(table, class)| {
                let base = class.as_ref().map_or(table, |c| &c.table);
                let poll = polls.get(base).ok_or_else(|| {
                    SourceError::Unexpected(format!("the poll did not answer for {base:?}"))
                })?;
                let Some(class) = class else {
                    return Ok(poll.clone());
                };
                let moved = unchanged.as_ref().map(|unchanged| {
                    mapping_tables(&class.access)
                        .iter()
                        .any(|m| unchanged.get(m) != Some(&true))
                });
                Ok(Poll {
                    table: table.clone(),
                    confirms: poll.confirms && moved == Some(false),
                    observed: match &poll.observed {
                        Observed::Present { version, .. } => {
                            let version = class_version(version, &class.key);
                            Observed::Present {
                                version: match moved {
                                    Some(true) => SourceVersion::new(
                                        [version.as_bytes(), MAPPING_MOVED].concat(),
                                    ),
                                    _ => version,
                                },
                                rows: None,
                            }
                        }
                        Observed::Missing => Observed::Missing,
                    },
                    lost_since: self.lost_since(table, &class),
                    ..poll.clone()
                })
            })
            .collect()
    }

    fn poll_statement_limit(&self) -> Option<std::time::Duration> {
        self.source.poll_statement_limit()
    }

    async fn full_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let Some(class) = self.class(table) else {
            return self.source.full_copy(table, staging).await;
        };
        if self.row_access(&class.table).await != Some(Some(class.access.clone())) {
            return Err(SourceError::Policies {
                table: class.table,
                reason: "the row access policy changed since its classes were read".into(),
            });
        }
        let claimed = self.source.loss(&class.table);
        if let Some(loss) = claimed {
            self.losses
                .lock()
                .expect("lock poisoned")
                .claimed
                .insert(table.clone(), loss);
        }
        let mut outcome = self.class_copy(&class, staging).await;
        match &mut outcome {
            Ok(CopyOutcome::Staged(staged)) => staged.lost_since = claimed.map(|l| l.since),
            _ => {
                self.losses
                    .lock()
                    .expect("lock poisoned")
                    .claimed
                    .remove(table);
            }
        }
        outcome
    }

    fn copy_ended(&self, table: &TableRef, committed: bool) {
        if self.class(table).is_none() {
            self.source.copy_ended(table, committed);
            return;
        }
        let mut losses = self.losses.lock().expect("lock poisoned");
        if let Some(loss) = losses.claimed.remove(table)
            && committed
        {
            losses.settled.insert(table.clone(), loss);
        }
    }

    async fn round_staged(&self) {
        if let Some(warehouse) = &self.warehouse
            && let Some(event) = warehouse.suspend().await
        {
            (self.report)(event);
        }
        self.source.round_staged().await;
    }
}

impl<S: ObjectStore + Clone + Send + Sync> DaemonSource<S> {
    async fn class_copy(
        &self,
        class: &Class,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let copied = self
            .source
            .class_copies(&class.table, std::slice::from_ref(&class.role), |_| {
                staging.clone()
            })
            .await?
            .pop()
            .ok_or_else(|| SourceError::Unexpected("a class copy returned no class".into()))?;
        if copied.key != class.key {
            return Err(SourceError::ClassChanged(class.role.clone()));
        }
        Ok(copied.copy?.outcome)
    }

    /// The loss of `class`'s table, until a copy of `table` that began after the census raised
    /// it commits, except while such a copy runs.
    fn lost_since(&self, table: &TableRef, class: &Class) -> Option<SourceInstant> {
        let loss = self.source.loss(&class.table)?;
        let losses = self.losses.lock().expect("lock poisoned");
        (losses.claimed.get(table) != Some(&loss) && losses.settled.get(table) != Some(&loss))
            .then_some(loss.since)
    }
}

/// Appended to a class version while a mapping table its policy reads holds another change token
/// than the policy cycle recorded, so the class copy counts as changed.
const MAPPING_MOVED: &[u8] = b"/mapping-moved";

fn mapping_tables(access: &RowAccess) -> &[MappingTable] {
    match &access.classification {
        Classification::RoleOnly { mapping_tables, .. } => mapping_tables,
        Classification::Unclassifiable { .. } => &[],
    }
}

/// Whether `table` is a class table of `of`.
fn class_of(table: &TableRef, of: &TableRef) -> bool {
    table.source == of.source
        && table.path.len() == of.path.len() + 1
        && table.path.starts_with(&of.path)
        && table
            .path
            .last()
            .is_some_and(|p| p.0.starts_with(CLASS_PART))
}

fn names(table: &TableRef) -> Vec<String> {
    table.path.iter().map(|i| i.0.clone()).collect()
}

/// The warehouse a copy round's statements run on. Suspending it as soon as the round's
/// Snowflake work is done stops the credits it would bill idling until its AUTO_SUSPEND.
pub(crate) struct Warehouse {
    client: Client,
    name: String,
    refused: AtomicBool,
}

impl Warehouse {
    pub(crate) fn new(client: Client, name: String) -> Self {
        Self {
            client,
            name,
            refused: AtomicBool::new(false),
        }
    }

    /// Suspends the warehouse when it runs and queues no statement, and returns the event that
    /// reports it. A role without OPERATE on the warehouse is told so once; the warehouse is
    /// then left to its AUTO_SUSPEND.
    async fn suspend(&self) -> Option<Json> {
        if self.refused.load(Ordering::SeqCst) {
            return None;
        }
        let report = |fields: Json| {
            let mut event = json!({ "event": "warehouse_suspend", "warehouse": self.name });
            if let (Some(event), Json::Object(fields)) = (event.as_object_mut(), fields) {
                event.extend(fields);
            }
            Some(event)
        };
        let pattern = self.name.replace('\\', "\\\\").replace('\'', "\\'");
        let shown = match self
            .client
            .query_rows(&format!("SHOW WAREHOUSES LIKE '{pattern}'"), &[])
            .await
        {
            Ok(shown) => shown,
            Err(e) => return report(json!({ "suspended": false, "error": e.to_string() })),
        };
        let column = |name: &str| shown.columns.iter().position(|c| c == name);
        let (Some(name), Some(state), Some(running), Some(queued)) = (
            column("name"),
            column("state"),
            column("running"),
            column("queued"),
        ) else {
            return report(
                json!({ "suspended": false, "error": "SHOW WAREHOUSES lacks a column" }),
            );
        };
        let named = |exact: bool| {
            let named: Vec<&Vec<Option<String>>> = shown
                .rows
                .iter()
                .filter(|row| {
                    row.get(name).cloned().flatten().is_some_and(|n| {
                        if exact {
                            n == self.name
                        } else {
                            n.eq_ignore_ascii_case(&self.name)
                        }
                    })
                })
                .collect();
            match named.as_slice() {
                [row] => Some(*row),
                _ => None,
            }
        };
        let Some(row) = named(true).or_else(|| named(false)) else {
            return report(
                json!({ "suspended": false, "error": "SHOW WAREHOUSES does not list it" }),
            );
        };
        let field = |at: usize| row.get(at).cloned().flatten();
        let (state, running, queued) = (field(state), field(running), field(queued));
        if state.as_deref() != Some("STARTED")
            || running.as_deref() != Some("0")
            || queued.as_deref() != Some("0")
        {
            return report(json!({
                "suspended": false,
                "state": state,
                "running": running,
                "queued": queued,
            }));
        }
        let exact = field(name).expect("the row is named");
        let suspend = format!("ALTER WAREHOUSE \"{}\" SUSPEND", exact.replace('"', "\"\""));
        match self.client.query(&suspend, &[]).await {
            Ok(_) => report(json!({ "suspended": true })),
            Err(e) => {
                let refused = matches!(
                    &e,
                    superheavy_snowflake::Error::Statement { code, .. } if code == INSUFFICIENT_PRIVILEGES
                );
                if refused {
                    self.refused.store(true, Ordering::SeqCst);
                }
                report(json!({
                    "suspended": false,
                    "error": e.to_string(),
                    "until_restart": refused,
                }))
            }
        }
    }
}

/// Snowflake's error code for a statement the role lacks a privilege for, such as ALTER
/// WAREHOUSE ... SUSPEND without OPERATE.
const INSUFFICIENT_PRIVILEGES: &str = "003001";
