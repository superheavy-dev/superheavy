//! Fixed source histories with polls whose send, read and arrival are apart, readers pairing
//! older poll records with newer table states, and a catalog that advances between a reading's
//! two loads. Expected equality comes from the history, never from the watermark.

use std::collections::BTreeMap;
use std::sync::Mutex;

use superheavy_core::{
    Catalog, ETag, FileCatalog, IcebergLocation, Ident, MirrorTable, Object, ObjectPath,
    ObjectStore, Observed, Poll, PollRecord, PutMode, Reading, Sighting, SnapshotId, SourceId,
    SourceInstant, SourceVersion, StagedCopy, StoreError, TableRef, TableState, Watermark,
};
use superheavy_store::MemoryStore;

type History = &'static [(i64, u8)];

fn actual(history: History, at: i64) -> u8 {
    history.iter().rev().find(|(t, _)| *t <= at).unwrap().1
}

fn version(v: u8) -> SourceVersion {
    SourceVersion::new(vec![v])
}

fn state() -> TableState {
    TableState::new(
        TableRef {
            source: SourceId("sim".into()),
            path: vec![Ident("T".into())],
        },
        SourceInstant(0),
    )
}

fn begin(s: &mut TableState, h: History, before: i64) {
    s.begin_copy();
    s.open_copy(Sighting {
        at: SourceInstant(before),
        version: Some(version(actual(h, before))),
        confirms: false,
    })
    .unwrap();
}

fn commit(s: &mut TableState, h: History, before: i64, read: i64, after: i64) {
    let mirror = MirrorTable {
        table: s.table.clone(),
        iceberg: IcebergLocation("sim".into()),
        snapshot: SnapshotId(read),
    };
    s.commit(
        &StagedCopy {
            read_at: SourceInstant(read),
            before: version(actual(h, before)),
            before_at: SourceInstant(before),
            after: version(actual(h, after)),
            after_at: SourceInstant(after),
            columns: Vec::new(),
            rows: 0,
            bytes: 0,
            files: Vec::new(),
        },
        mirror,
        ObjectPath("sim".into()),
    )
    .unwrap();
}

fn copy(s: &mut TableState, h: History, before: i64, read: i64, after: i64) {
    begin(s, h, before);
    commit(s, h, before, read, after);
}

fn poll(
    s: &mut TableState,
    h: History,
    send: i64,
    read: i64,
    latest: Option<&PollRecord>,
) -> PollRecord {
    assert!(send <= read);
    let v = version(actual(h, read));
    s.observe(
        &Poll {
            table: s.table.clone(),
            requested_at: SourceInstant(send),
            observed_at: SourceInstant(read),
            confirms: true,
            observed: Observed::Present {
                version: v.clone(),
                rows: 0,
            },
        },
        latest,
    );
    PollRecord {
        source: s.table.source.clone(),
        requested_at: SourceInstant(send),
        tables: BTreeMap::from([(
            s.table.clone(),
            Sighting {
                at: SourceInstant(read),
                version: Some(v),
                confirms: true,
            },
        )]),
    }
}

async fn reading(s: &TableState, latest: Option<&PollRecord>) -> Reading {
    let catalog = FileCatalog::new(MemoryStore::default());
    catalog.commit(s, None).await.unwrap();
    if let Some(record) = latest {
        catalog.publish_poll(record, None).await.unwrap();
    }
    catalog.reading(&s.table).await.unwrap().unwrap()
}

fn equal_at(reading: &Reading) -> Vec<i64> {
    let Watermark::Copied { equal_at, .. } = reading.watermark() else {
        panic!("copy missing");
    };
    equal_at.into_iter().map(|t| t.0).collect()
}

async fn claims(s: &TableState, latest: Option<&PollRecord>) -> Vec<i64> {
    equal_at(&reading(s, latest).await)
}

async fn assert_truth(s: &TableState, latest: &PollRecord, h: History, copy_read: i64) {
    for t in claims(s, Some(latest)).await {
        assert_eq!(
            actual(h, t),
            actual(h, copy_read),
            "claimed equality at {t} for a copy read at {copy_read}"
        );
    }
}

#[tokio::test]
async fn a_poll_sent_before_the_copy_read_can_see_a_change_after_the_copy_commits() {
    let h = &[(0, 1), (27, 2), (31, 1)];
    let mut s = state();
    begin(&mut s, h, 15);
    commit(&mut s, h, 15, 20, 25);
    let p1 = poll(&mut s, h, 10, 28, None);
    assert_eq!(claims(&s, Some(&p1)).await, [20]);
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    assert_truth(&s, &p2, h, 20).await;
    assert_eq!(claims(&s, Some(&p2)).await, [20]);
}

#[tokio::test]
async fn state_loaded_before_the_change_cannot_use_the_record_after_the_swap_back() {
    let h = &[(0, 1), (27, 2), (31, 1)];
    let mut s = state();
    copy(&mut s, h, 5, 10, 15);
    let p0 = poll(&mut s, h, 20, 21, None);
    let stale = s.clone();
    let p1 = poll(&mut s, h, 26, 28, Some(&p0));
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    assert_truth(&s, &p2, h, 10).await;
    assert_truth(&stale, &p2, h, 10).await;
}

#[tokio::test]
async fn a_stable_copy_is_confirmed_at_each_read_after_its_own() {
    let h = &[(0, 1)];
    let mut s = state();
    copy(&mut s, h, 12, 20, 25);
    let early = poll(&mut s, h, 10, 28, None);
    assert_eq!(claims(&s, Some(&early)).await, [20, 28]);
    let equal = poll(&mut s, h, 20, 29, Some(&early));
    assert_eq!(claims(&s, Some(&equal)).await, [20, 29]);
    let before = poll(&mut s, h, 5, 19, Some(&equal));
    assert_eq!(claims(&s, Some(&before)).await, [20]);
    assert!(!s.needs_copy());
}

#[tokio::test]
async fn a_known_record_before_the_change_is_kept_and_a_new_copy_confirms_again() {
    let h = &[(0, 1), (27, 2), (31, 1)];
    let mut s = state();
    copy(&mut s, h, 5, 10, 15);
    let p0 = poll(&mut s, h, 20, 21, None);
    let p1 = poll(&mut s, h, 26, 28, Some(&p0));
    assert_eq!(claims(&s, Some(&p0)).await, [10, 21]);
    assert_eq!(claims(&s, Some(&p1)).await, [10, 21]);
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    assert_eq!(claims(&s, Some(&p2)).await, [10, 21]);
    assert!(s.needs_copy());
    copy(&mut s, h, 33, 34, 35);
    assert!(!s.needs_copy());
    let p3 = poll(&mut s, h, 36, 38, Some(&p2));
    assert_eq!(claims(&s, Some(&p3)).await, [34, 38]);
}

#[tokio::test]
async fn a_record_sent_with_the_mismatching_poll_s_send_time_adds_nothing() {
    let h = &[(0, 1), (26, 2), (31, 1)];
    let mut s = state();
    copy(&mut s, h, 5, 10, 15);
    let p1 = poll(&mut s, h, 26, 28, None);
    let p2 = poll(&mut s, h, 26, 32, Some(&p1));
    assert_eq!(claims(&s, Some(&p2)).await, [10]);
}

#[tokio::test]
async fn a_reader_may_keep_an_old_pair_or_load_a_newer_state() {
    let h = &[(0, 1), (27, 2), (31, 1)];
    let mut s = state();
    copy(&mut s, h, 5, 10, 15);
    let p0 = poll(&mut s, h, 20, 21, None);
    let cached_record = p0.clone();
    let cached_state = s.clone();
    let p1 = poll(&mut s, h, 26, 28, Some(&p0));
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    for (record, state) in [(&cached_record, &cached_state), (&p2, &s), (&p0, &s)] {
        assert_truth(state, record, h, 10).await;
        assert_eq!(claims(state, Some(record)).await, [10, 21]);
    }
}

#[tokio::test]
async fn a_late_answer_that_read_before_the_copy_s_opening_read_costs_nothing() {
    let h = &[(0, 2), (17, 1)];
    let mut s = state();
    copy(&mut s, h, 18, 20, 25);
    let p1 = poll(&mut s, h, 10, 12, None);
    assert!(!s.needs_copy());
    assert_eq!(claims(&s, Some(&p1)).await, [20]);
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    assert_eq!(claims(&s, Some(&p2)).await, [20, 32]);
}

#[tokio::test]
async fn a_late_answer_that_read_between_the_opening_read_and_the_data_read_stops_confirmation() {
    let h = &[(0, 1), (17, 2), (19, 1)];
    let mut s = state();
    copy(&mut s, h, 16, 20, 25);
    let p1 = poll(&mut s, h, 10, 18, None);
    assert!(s.needs_copy());
    let p2 = poll(&mut s, h, 30, 32, Some(&p1));
    assert_eq!(claims(&s, Some(&p2)).await, [20]);
}

struct AdvanceAfterFirstGet {
    old: FileCatalog<MemoryStore>,
    new: FileCatalog<MemoryStore>,
    reads: Mutex<Vec<String>>,
}

impl ObjectStore for AdvanceAfterFirstGet {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        let first = {
            let mut reads = self.reads.lock().unwrap();
            reads.push(path.0.clone());
            reads.len() == 1
        };
        if first {
            self.old.store().get(path).await
        } else {
            self.new.store().get(path).await
        }
    }

    async fn put(&self, _: &ObjectPath, _: Vec<u8>, _: PutMode) -> Result<ETag, StoreError> {
        unreachable!("reading is read-only");
    }

    async fn list(&self, _: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        unreachable!("reading names exact paths");
    }

    async fn delete(&self, _: &ObjectPath) -> Result<(), StoreError> {
        unreachable!("reading is read-only");
    }
}

#[tokio::test]
async fn a_reading_loads_the_record_first_when_the_catalog_advances_between_its_loads() {
    let history = &[(0, 1), (27, 2), (31, 1)];
    let mut state = state();
    copy(&mut state, history, 5, 10, 15);
    let p0 = poll(&mut state, history, 20, 21, None);
    let old = FileCatalog::new(MemoryStore::default());
    old.commit(&state, None).await.unwrap();
    old.publish_poll(&p0, None).await.unwrap();
    let cached = old.reading(&state.table).await.unwrap().unwrap();

    let p1 = poll(&mut state, history, 26, 28, Some(&p0));
    let p2 = poll(&mut state, history, 30, 32, Some(&p1));
    let new = FileCatalog::new(MemoryStore::default());
    new.commit(&state, None).await.unwrap();
    new.publish_poll(&p2, None).await.unwrap();

    let catalog = FileCatalog::new(AdvanceAfterFirstGet {
        old,
        new,
        reads: Mutex::default(),
    });
    let crossed = catalog.reading(&state.table).await.unwrap().unwrap();
    assert_eq!(crossed.latest().unwrap().requested_at, SourceInstant(20));
    assert_eq!(crossed.state().changed_at, Some(SourceInstant(28)));
    let fresh = catalog.reading(&state.table).await.unwrap().unwrap();
    assert_eq!(fresh.latest().unwrap().requested_at, SourceInstant(30));
    assert_eq!(fresh.state().changed_at, Some(SourceInstant(28)));
    assert_eq!(cached.state().changed_at, None);
    for reading in [&cached, &crossed, &fresh] {
        assert_eq!(equal_at(reading), [10, 21]);
        for instant in equal_at(reading) {
            assert_eq!(actual(history, instant), actual(history, 10));
        }
    }
    let reads = catalog.store().reads.lock().unwrap();
    assert!(reads[0].starts_with("_superheavy/polls/"));
    assert!(reads[1].starts_with("_superheavy/tables/"));
}
