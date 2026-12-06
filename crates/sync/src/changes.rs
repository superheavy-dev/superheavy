use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::json;
use superheavy_core::{
    Catalog, FileCatalog, ObjectPath, ObjectStore, PutMode, SnapshotId, SourceInstant, StagedCopy,
    StoreError, TableRef,
};
use superheavy_snowflake::{Anchor, Base, DeltaCopy, Lineage, Statement};

const MAX_APPENDED_FILES: u64 = 64;

pub(crate) type Pending = Arc<Mutex<BTreeMap<(TableRef, SourceInstant), Staged>>>;

pub(crate) struct Staged {
    pub anchor: Anchor,
    pub delta: Option<Delta>,
}

pub(crate) struct Delta {
    pub metadata: ObjectPath,
    pub snapshot: SnapshotId,
    pub base_rows: u64,
    pub staged: StagedCopy,
}

pub(crate) struct Based {
    pub base: Base,
    metadata: ObjectPath,
    snapshot: SnapshotId,
}

pub(crate) struct Changes {
    pending: Pending,
    handed: Mutex<BTreeSet<TableRef>>,
    full_next: Mutex<BTreeSet<TableRef>>,
}

impl Changes {
    pub(crate) fn new(pending: Pending) -> Self {
        Self {
            pending,
            handed: Mutex::default(),
            full_next: Mutex::default(),
        }
    }

    pub(crate) async fn base<S: ObjectStore + Clone + Sync>(
        &self,
        store: &S,
        table: &TableRef,
    ) -> Result<(Option<Based>, Option<String>), StoreError> {
        let Some(copy) = FileCatalog::new(store.clone())
            .load(table)
            .await
            .map_err(|e| StoreError::Other(e.to_string().into()))?
            .and_then(|(state, _)| state.copy)
        else {
            return Ok((None, None));
        };
        let full = |why: &str| Ok((None, Some(why.to_owned())));
        if !copy
            .metadata
            .0
            .starts_with(&format!("mirror/{}/", table.key()))
        {
            return Ok((None, None));
        }
        if self
            .full_next
            .lock()
            .expect("lock poisoned")
            .contains(table)
        {
            return full("the last delta of the table did not commit");
        }
        let recorded = match store
            .get(&lineage_path(&copy.metadata, copy.mirror.snapshot))
            .await
        {
            Ok(object) => serde_json::from_slice::<serde_json::Value>(&object.bytes).ok(),
            Err(StoreError::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        let text = |key: &str| {
            recorded
                .as_ref()
                .and_then(|v| v[key].as_str())
                .map(str::to_owned)
        };
        let Some(lineage) = text("lineage").map(Lineage) else {
            return full("the committed copy records no lineage");
        };
        let Some(statement) = text("statement").map(Statement) else {
            return full("the committed copy records no statement that read it");
        };
        let appended = superheavy_mirror::appended(&store.get(&copy.metadata).await?.bytes)
            .map_err(|e| StoreError::Other(e.to_string().into()))?;
        if appended.files >= MAX_APPENDED_FILES || appended.rows.saturating_mul(2) > copy.rows {
            return full("appends since the last full copy grew past what one rewrite costs");
        }
        Ok((
            Some(Based {
                base: Base {
                    read_at: copy.read_at,
                    anchor: Anchor { lineage, statement },
                    columns: copy.columns,
                    rows: copy.rows,
                },
                metadata: copy.metadata,
                snapshot: copy.mirror.snapshot,
            }),
            None,
        ))
    }

    pub(crate) fn staged_delta(
        &self,
        table: &TableRef,
        based: Based,
        delta: DeltaCopy,
    ) -> StagedCopy {
        let mut total = delta.staged.clone();
        total.rows = based.base.rows + delta.staged.rows;
        self.handed
            .lock()
            .expect("lock poisoned")
            .insert(table.clone());
        self.pending.lock().expect("lock poisoned").insert(
            (table.clone(), total.read_at),
            Staged {
                anchor: Anchor {
                    lineage: based.base.anchor.lineage,
                    statement: delta.statement,
                },
                delta: Some(Delta {
                    metadata: based.metadata,
                    snapshot: based.snapshot,
                    base_rows: based.base.rows,
                    staged: delta.staged,
                }),
            },
        );
        total
    }

    pub(crate) fn staged_full(&self, table: &TableRef, read_at: SourceInstant, anchor: Anchor) {
        self.full_next.lock().expect("lock poisoned").remove(table);
        self.pending.lock().expect("lock poisoned").insert(
            (table.clone(), read_at),
            Staged {
                anchor,
                delta: None,
            },
        );
    }

    pub(crate) fn ended(&self, table: &TableRef, committed: bool) {
        if self.handed.lock().expect("lock poisoned").remove(table) && !committed {
            self.full_next
                .lock()
                .expect("lock poisoned")
                .insert(table.clone());
        }
        self.pending
            .lock()
            .expect("lock poisoned")
            .retain(|(t, _), _| t != table);
    }
}

pub(crate) fn lineage_path(metadata: &ObjectPath, snapshot: SnapshotId) -> ObjectPath {
    ObjectPath(format!(
        "{}/superheavy/lineage-{}.json",
        crate::run::history(metadata).0,
        snapshot.0
    ))
}

pub(crate) async fn record_lineage<S: ObjectStore + Sync>(
    store: &S,
    metadata: &ObjectPath,
    snapshot: SnapshotId,
    anchor: &Anchor,
) -> Result<(), StoreError> {
    store
        .put(
            &lineage_path(metadata, snapshot),
            serde_json::to_vec(&json!({
                "lineage": anchor.lineage.0,
                "statement": anchor.statement.0,
            }))
            .expect("JSON values serialize"),
            PutMode::Create,
        )
        .await
        .map(|_| ())
}
