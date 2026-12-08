use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::changes::{Changes, Pending};
use serde_json::{Value as Json, json};
use superheavy_core::policy::{
    Classification, MappingTable, PolicyStates, RowAccess, TablePolicies,
};
use superheavy_core::{
    Catalog, CopyOutcome, FileCatalog, Ident, Ineligible, ObjectPath, ObjectStore, Observed, Poll,
    SourceAdapter, SourceInstant, SourceVersion, StoreError, TableRef,
};
use superheavy_mirror::{AdoptError, Adopted, Verified, adopt};
use superheavy_snowflake::{
    CLASS_PART, ClassKey, Client, Copied, IcebergCopy, Loss, PolicyPoller, SnowflakeSource,
    SourceError, class_table, class_version,
};

pub(crate) type Adoptions = Arc<Mutex<BTreeMap<(TableRef, SourceInstant), Adopted>>>;

const MIRROR_PREFIXES: [&str; 2] = ["mirror/", "_superheavy/"];

struct InPlace {
    url: String,
    adopted: Adoptions,
    verified: Verified,
}

#[derive(Default)]
pub(crate) struct Serving {
    pub policies: Option<PolicyPoller>,
    pub serve_as: Vec<Ident>,
    pub warehouse: Option<Warehouse>,
}

pub(crate) struct DaemonSource<S> {
    source: SnowflakeSource<S>,
    store: S,
    serve_as: Vec<Ident>,
    warehouse: Option<Warehouse>,
    copying: AtomicBool,
    round_gate: tokio::sync::Mutex<()>,
    known: Mutex<BTreeMap<TableRef, Class>>,
    losses: Mutex<Losses>,
    report: Box<dyn Fn(Json) + Send + Sync>,
    in_place: Option<InPlace>,
    changes: Option<Changes>,
    policy_reads: Option<PolicyReadRequests>,
}

/// Asks the policy loop to read policies while a copy round holds the warehouse, and receives
/// the answer once the loop has read them or found them read recently enough.
pub(crate) type PolicyReadRequests = tokio::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>;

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

pub(crate) struct Refresh {
    pub derived: BTreeMap<TableRef, TableRef>,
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
            copying: AtomicBool::new(false),
            round_gate: tokio::sync::Mutex::new(()),
            known: Mutex::default(),
            losses: Mutex::default(),
            report: Box::new(report),
            in_place: None,
            changes: None,
            policy_reads: None,
        }
    }

    pub(crate) fn reading_policies_in_copy_rounds(mut self, requests: PolicyReadRequests) -> Self {
        self.policy_reads = Some(requests);
        self
    }

    async fn read_policies_before_suspending(&self) {
        let Some(requests) = &self.policy_reads else {
            return;
        };
        let (done, read) = tokio::sync::oneshot::channel();
        if requests.send(done).await.is_ok() {
            let _ = read.await;
        }
    }

    pub(crate) async fn copy_round_starts(&self) {
        let _gate = self.round_gate.lock().await;
        self.copying.store(true, Ordering::SeqCst);
    }

    pub(crate) fn copy_round_ended(&self) {
        self.copying.store(false, Ordering::SeqCst);
    }

    pub(crate) async fn policies_read(&self) {
        let Some(warehouse) = &self.warehouse else {
            return;
        };
        let _gate = self.round_gate.lock().await;
        let event = if self.copying.load(Ordering::SeqCst) {
            Some(json!({
                "event": "warehouse_suspend",
                "after": "policies",
                "warehouse": warehouse.name,
                "suspended": false,
                "copying": true,
            }))
        } else {
            warehouse.suspend("policies").await
        };
        if let Some(event) = event {
            (self.report)(event);
        }
    }

    pub(crate) fn syncing_changes(mut self, pending: Pending) -> Self {
        self.changes = Some(Changes::new(pending));
        self
    }

    pub(crate) fn serving_in_place(mut self, url: String, adopted: Adoptions) -> Self {
        self.in_place = Some(InPlace {
            url,
            adopted,
            verified: Verified::default(),
        });
        self
    }

    pub(crate) fn snowflake(&self) -> &SnowflakeSource<S> {
        &self.source
    }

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
            return self.plain_copy(table, staging).await;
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
            if let Some(changes) = &self.changes {
                changes.ended(table, committed);
            }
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
        self.read_policies_before_suspending().await;
        if let Some(warehouse) = &self.warehouse
            && let Some(event) = warehouse.suspend("copy_round").await
        {
            (self.report)(event);
        }
        self.source.round_staged().await;
    }

    async fn tidy(&self) {
        self.source.tidy().await;
    }
}

impl<S: ObjectStore + Clone + Send + Sync> DaemonSource<S> {
    async fn plain_copy(
        &self,
        table: &TableRef,
        staging: &ObjectPath,
    ) -> Result<CopyOutcome, SourceError> {
        let (based, mut because) = match &self.changes {
            Some(changes) => changes.base(&self.store, table).await?,
            None => (None, None),
        };
        let synced = self
            .source
            .sync_copy(
                table,
                staging,
                self.in_place.is_some(),
                based.as_ref().map(|b| &b.base),
            )
            .await?;
        if let Some(fallback) = synced.full_because {
            because = Some(fallback.to_string());
        }
        let names: Vec<&str> = table.path.iter().map(|i| i.0.as_str()).collect();
        let (iceberg, in_place) = match (synced.copied, &self.in_place, &self.changes) {
            (Copied::Delta(delta), _, Some(changes)) => {
                let based = based.expect("a delta extends a base");
                (self.report)(json!({
                    "event": "delta",
                    "table": names,
                    "since": delta.since.0,
                    "read_at": delta.staged.read_at.0,
                    "rows": delta.staged.rows,
                }));
                return Ok(CopyOutcome::Staged(
                    changes.staged_delta(table, based, delta),
                ));
            }
            (Copied::Iceberg(iceberg), Some(in_place), _) => (iceberg, in_place),
            (Copied::Outcome(outcome), _, changes) => {
                if let Some(because) = because {
                    (self.report)(json!({
                        "event": "full_copy",
                        "table": names,
                        "because": because,
                    }));
                }
                if let (CopyOutcome::Staged(staged), Some(changes), Some(anchor)) =
                    (&outcome, changes, synced.anchor)
                {
                    changes.staged_full(table, staged.read_at, anchor);
                }
                return Ok(outcome);
            }
            (Copied::Delta(_) | Copied::Iceberg(_), _, _) => {
                return Err(SourceError::Unexpected(
                    "a copy returned a kind it was not asked for".into(),
                ));
            }
        };
        let IcebergCopy { staged, metadata } = iceberg;
        let adopted = adopt(
            &self.store,
            &in_place.url,
            table,
            &metadata,
            &staged.columns,
            staged.rows,
            &in_place.verified,
        )
        .await;
        let refused = match adopted {
            Ok(adopted)
                if MIRROR_PREFIXES
                    .iter()
                    .any(|prefix| adopted.metadata.0.starts_with(prefix)) =>
            {
                "its files are under keys the copy writes".to_owned()
            }
            Ok(adopted) => {
                (self.report)(json!({
                    "event": "in_place",
                    "table": names,
                    "metadata": metadata,
                    "snapshot": adopted.mirror.snapshot.0,
                }));
                in_place
                    .adopted
                    .lock()
                    .expect("lock poisoned")
                    .insert((table.clone(), staged.read_at), adopted);
                return Ok(CopyOutcome::Staged(staged));
            }
            Err(AdoptError::Unreadable {
                source: source @ StoreError::Other(_),
                ..
            }) => return Err(SourceError::Store(source)),
            Err(e) => e.to_string(),
        };
        (self.report)(json!({
            "event": "in_place",
            "table": names,
            "metadata": metadata,
            "refused": refused,
        }));
        Ok(CopyOutcome::Ineligible {
            version: staged.before,
            reasons: vec![Ineligible::UnsupportedObject {
                kind: format!("ICEBERG TABLE that is not served in place: {refused}"),
            }],
        })
    }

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

    fn lost_since(&self, table: &TableRef, class: &Class) -> Option<SourceInstant> {
        let loss = self.source.loss(&class.table)?;
        let losses = self.losses.lock().expect("lock poisoned");
        (losses.claimed.get(table) != Some(&loss) && losses.settled.get(table) != Some(&loss))
            .then_some(loss.since)
    }
}

const MAPPING_MOVED: &[u8] = b"/mapping-moved";

fn mapping_tables(access: &RowAccess) -> &[MappingTable] {
    match &access.classification {
        Classification::RoleOnly { mapping_tables, .. } => mapping_tables,
        Classification::Unclassifiable { .. } => &[],
    }
}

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

    async fn suspend(&self, after: &str) -> Option<Json> {
        if self.refused.load(Ordering::SeqCst) {
            return None;
        }
        let report = |fields: Json| {
            let mut event = json!({
                "event": "warehouse_suspend",
                "after": after,
                "warehouse": self.name,
            });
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
        let (Some(name), Some(state), Some(running), Some(queued), Some(auto_resume)) = (
            column("name"),
            column("state"),
            column("running"),
            column("queued"),
            column("auto_resume"),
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
        if !field(auto_resume).is_some_and(|on| on.eq_ignore_ascii_case("true")) {
            return report(json!({ "suspended": false, "auto_resume": false }));
        }
        let exact = field(name).expect("the row is named");
        let suspend = format!("ALTER WAREHOUSE \"{}\" SUSPEND", exact.replace('"', "\"\""));
        match self.client.query(&suspend, &[]).await {
            Ok(_) => report(json!({ "suspended": true })),
            Err(superheavy_snowflake::Error::Statement { code, .. })
                if code == ALREADY_SUSPENDED =>
            {
                report(json!({ "suspended": false, "state": "SUSPENDED" }))
            }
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

// Snowflake: 003001 is the error code for a statement the role lacks a privilege for, such as
// ALTER WAREHOUSE ... SUSPEND without OPERATE.
const INSUFFICIENT_PRIVILEGES: &str = "003001";

// Snowflake: 090064 is the error code for suspending a warehouse that is already suspended,
// such as one AUTO_SUSPEND stopped after SHOW WAREHOUSES listed it as started.
const ALREADY_SUSPENDED: &str = "090064";
