use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use superheavy_core::policy::{PolicyStates, ReadPolicies, TablePolicies};
use superheavy_core::{
    Catalog as MirrorCatalog, FileCatalog, Ident, MirrorColumn, ObjectStore, SnapshotId, SourceId,
    TableRef,
};
use superheavy_snowflake::CLASS_PART;
use superheavy_translate::{Catalog, ColumnDef, Lookup, TableDef};

/// What the mirror held at the last refresh: every table of the source with a committed copy
/// or a class copy, and the policies last read for it. Only name resolution uses it; a
/// statement is served from the policy and copy states the router reads for it.
#[derive(Default)]
pub(crate) struct View {
    pub tables: HashMap<[Ident; 3], Entry>,
    /// What the translator sees of each table, read under its own relation.
    pub names: Arc<Definitions>,
}

pub(crate) type Definitions = HashMap<[Ident; 3], Option<TableDef>>;

pub(crate) struct Entry {
    pub table: TableRef,
    pub policies: Option<TablePolicies>,
    pub copy: Option<(SnapshotId, Vec<MirrorColumn>)>,
    pub classes: BTreeSet<TableRef>,
}

impl View {
    pub(crate) async fn load<S: ObjectStore + Sync>(
        catalog: &FileCatalog<S>,
        source: &SourceId,
        relation: &(dyn Fn(&TableRef) -> String + Sync),
    ) -> Result<Self, String> {
        let mut view = View::default();
        let listed = catalog.tables().await.map_err(|e| e.to_string())?;
        for (_, table) in listed {
            let Ok(table) = table else { continue };
            if table.source != *source {
                continue;
            }
            let (base, class) = match table.path.as_slice() {
                [d, s, t] => ([d.clone(), s.clone(), t.clone()], false),
                [d, s, t, c] if c.0.starts_with(CLASS_PART) => {
                    ([d.clone(), s.clone(), t.clone()], true)
                }
                _ => continue,
            };
            let entry = view.tables.entry(base.clone()).or_insert_with(|| Entry {
                table: TableRef {
                    source: source.clone(),
                    path: base.to_vec(),
                },
                policies: None,
                copy: None,
                classes: BTreeSet::new(),
            });
            if class {
                entry.classes.insert(table);
            } else if let Some((state, _)) =
                catalog.load(&table).await.map_err(|e| e.to_string())?
            {
                entry.copy = state.copy.map(|c| (c.mirror.snapshot, c.columns));
            }
        }
        let states = PolicyStates::new(catalog.store());
        for entry in view.tables.values_mut() {
            entry.policies = states
                .read(&entry.table)
                .await
                .map_err(|e| e.to_string())?
                .map(|s| s.policies);
        }
        let mut names = Definitions::new();
        for entry in view.tables.values() {
            let policies = match &entry.policies {
                Some(TablePolicies::Read(p)) => Some(&**p),
                _ => None,
            };
            let copy = entry.copy.as_ref().map(|(_, c)| c.as_slice());
            define(
                &mut names,
                &entry.table,
                relation(&entry.table),
                columns(policies, copy),
            );
        }
        view.names = Arc::new(names);
        Ok(view)
    }

    /// Each table's identity for change detection: what its copies and policies are.
    pub(crate) fn fingerprints(&self) -> HashMap<TableRef, String> {
        self.tables
            .values()
            .map(|e| {
                let fingerprint = serde_json::to_string(&(
                    e.copy.as_ref().map(|(s, _)| s.0),
                    &e.policies,
                    &e.classes.iter().map(TableRef::key).collect::<Vec<_>>(),
                ))
                .expect("fingerprints always serialize");
                (e.table.clone(), fingerprint)
            })
            .collect()
    }
}

/// The columns the translator sees for a table: every column the policies list, those a
/// masking or projection policy reaches marked protected, or the copy's columns when no
/// policies were read.
pub(crate) fn columns(
    policies: Option<&ReadPolicies>,
    copy: Option<&[MirrorColumn]>,
) -> Option<Vec<ColumnDef>> {
    if let Some(policies) = policies {
        return Some(
            policies
                .columns
                .iter()
                .map(|(name, source_type)| ColumnDef {
                    name: name.clone(),
                    source_type: source_type.clone(),
                    collation: None,
                    protected: policies.excluded.contains(name),
                })
                .collect(),
        );
    }
    copy?
        .iter()
        .map(|c| {
            let source = c.source.as_ref()?;
            Some(ColumnDef {
                name: source.name.clone(),
                source_type: source.source_type.0.clone(),
                collation: None,
                protected: false,
            })
        })
        .collect()
}

/// Whether a copy holds exactly the columns `policies` leave servable, by name and source
/// type, in table order.
pub(crate) fn holds_servable(policies: &ReadPolicies, copy: &[MirrorColumn]) -> bool {
    let servable = policies
        .columns
        .iter()
        .filter(|(name, _)| !policies.excluded.contains(name));
    let held = copy
        .iter()
        .map(|c| c.source.as_ref().map(|s| (&s.name, &s.source_type.0)));
    servable.clone().count() == copy.len()
        && servable
            .zip(held)
            .all(|((name, ty), held)| held == Some((name, ty)))
}

/// Adds `table` to `definitions` under its path, read as `relation` with `columns`, or as
/// unmirrored.
pub(crate) fn define(
    definitions: &mut Definitions,
    table: &TableRef,
    relation: String,
    columns: Option<Vec<ColumnDef>>,
) {
    let [d, s, t] = table.path.as_slice() else {
        return;
    };
    definitions.insert(
        [d.clone(), s.clone(), t.clone()],
        columns.map(|columns| TableDef {
            table: table.clone(),
            engine_relation: relation,
            columns,
        }),
    );
}

/// A translator catalog over fixed definitions, recording every mirrored table the translator
/// resolves a name to. Every other name is unknown, so the statement goes live.
pub(crate) struct Names {
    tables: Arc<Definitions>,
    resolved: Mutex<BTreeSet<TableRef>>,
}

impl Names {
    pub(crate) fn new(tables: Arc<Definitions>) -> Self {
        Self {
            tables,
            resolved: Mutex::new(BTreeSet::new()),
        }
    }

    pub(crate) fn resolved(&self) -> BTreeSet<TableRef> {
        self.resolved.lock().expect("not poisoned").clone()
    }
}

impl Catalog for Names {
    fn lookup(&self, path: &[Ident; 3]) -> Lookup {
        match self.tables.get(path) {
            None => Lookup::Unknown,
            Some(None) => Lookup::Unmirrored,
            Some(Some(def)) => {
                self.resolved
                    .lock()
                    .expect("not poisoned")
                    .insert(def.table.clone());
                Lookup::Table(def.clone())
            }
        }
    }
}
