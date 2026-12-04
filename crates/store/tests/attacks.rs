//! Interleavings of a poller and a copier over a real FileCatalog, with a hand-written source
//! timeline as the oracle: every instant a watermark names must hold the copy's content.
//! In each schedule the table is swapped out at 35 (version 2) and swapped back at 45
//! (version 1), which restores both its content and its version.

use std::collections::BTreeMap;

use superheavy_core::{
    Catalog, CatalogError, FileCatalog, IcebergLocation, Ident, MirrorTable, ObjectPath,
    Observation, Observed, Poll, PollRecord, Reading, Sighting, SnapshotId, SourceId,
    SourceInstant, SourceVersion, StagedCopy, TableRef, TableState, Watermark,
};
use superheavy_store::MemoryStore;

const SWAPPED_OUT: i64 = 35;
const SWAPPED_BACK: i64 = 45;

fn content_at(t: i64) -> u32 {
    if (SWAPPED_OUT..SWAPPED_BACK).contains(&t) {
        2
    } else {
        1
    }
}

fn table() -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident("T".into())],
    }
}

fn v(n: u8) -> SourceVersion {
    SourceVersion::new(vec![n])
}

fn staged(read_at: i64, before: u8, after: u8, after_at: i64) -> StagedCopy {
    StagedCopy {
        read_at: SourceInstant(read_at),
        before: v(before),
        before_at: SourceInstant(read_at - 1),
        after: v(after),
        after_at: SourceInstant(after_at),
        columns: Vec::new(),
        rows: 0,
        bytes: 0,
        files: Vec::new(),
    }
}

fn opened(at: i64, version: u8) -> Sighting {
    Sighting {
        at: SourceInstant(at),
        version: Some(v(version)),
        confirms: false,
    }
}

fn mirror(snapshot: i64) -> MirrorTable {
    MirrorTable {
        table: table(),
        iceberg: IcebergLocation("s3://b/t".into()),
        snapshot: SnapshotId(snapshot),
    }
}

fn poll(at: i64, version: u8) -> Poll {
    Poll {
        table: table(),
        requested_at: SourceInstant(at),
        observed_at: SourceInstant(at),
        confirms: true,
        observed: Observed::Present {
            version: v(version),
            rows: 0,
        },
    }
}

fn record(at: i64, version: u8) -> PollRecord {
    PollRecord::new(
        table().source,
        SourceInstant(at),
        None,
        BTreeMap::from([(
            table(),
            Sighting {
                at: SourceInstant(at),
                version: Some(v(version)),
                confirms: true,
            },
        )]),
        None,
    )
}

/// Every instant the watermark names holds the content the copy read at `read_at`.
fn assert_claims_hold(reading: &Reading) {
    let Watermark::Copied { equal_at, .. } = reading.watermark() else {
        panic!("not copied");
    };
    let read_at = reading.state().copy.as_ref().unwrap().read_at.0;
    for t in equal_at {
        assert_eq!(
            content_at(t.0),
            content_at(read_at),
            "claimed equality at {} for a copy read at {read_at}",
            t.0
        );
    }
}

async fn seeded(catalog: &FileCatalog<MemoryStore>) {
    let mut s = TableState::new(table(), SourceInstant(0));
    s.begin_copy(SourceInstant(9));
    s.open_copy(opened(9, 1)).unwrap();
    s.commit(&staged(10, 1, 1, 20), mirror(1), ObjectPath("m1".into()))
        .unwrap();
    catalog.commit(&s, None).await.unwrap();
    catalog.publish_poll(&record(30, 1), None).await.unwrap();
}

async fn latest(catalog: &FileCatalog<MemoryStore>) -> PollRecord {
    catalog
        .latest_poll(&table().source)
        .await
        .unwrap()
        .unwrap()
        .0
}

/// The poller stores the state for its poll at 40 (which saw the swap), then dies before
/// publishing. A copy begun on that state commits its own instant only and keeps the change
/// the poll recorded, so the poll at 50 cannot vouch for a copy across the excursion.
#[tokio::test]
async fn a_poller_crash_between_its_state_write_and_its_publish() {
    let catalog = FileCatalog::new(MemoryStore::default());
    seeded(&catalog).await;
    let (_, record_token) = catalog.latest_poll(&table().source).await.unwrap().unwrap();

    let (mut s, t) = catalog.load(&table()).await.unwrap().unwrap();
    let last = latest(&catalog).await;
    assert_eq!(s.observe(&poll(40, 2), Some(&last)), Observation::Changed);
    catalog.commit(&s, Some(&t)).await.unwrap();

    let (mut c, ct) = catalog.load(&table()).await.unwrap().unwrap();
    c.begin_copy(SourceInstant(30));
    c.open_copy(opened(30, 1)).unwrap();
    let ct = catalog.commit(&c, Some(&ct)).await.unwrap();
    c.commit(&staged(31, 1, 1, 32), mirror(2), ObjectPath("m2".into()))
        .unwrap();
    catalog.commit(&c, Some(&ct)).await.unwrap();

    let (mut s, t) = catalog.load(&table()).await.unwrap().unwrap();
    assert!(s.needs_copy());
    let last = latest(&catalog).await;
    s.observe(&poll(50, 1), Some(&last));
    catalog.commit(&s, Some(&t)).await.ok();
    catalog
        .publish_poll(&record(50, 1), Some(&record_token))
        .await
        .unwrap();

    assert_claims_hold(&catalog.reading(&table()).await.unwrap().unwrap());
}

/// The copier loads state and begins its copy inside the window between the poller's state
/// write and its publish.
#[tokio::test]
async fn a_copy_begun_inside_the_state_first_window() {
    let catalog = FileCatalog::new(MemoryStore::default());
    seeded(&catalog).await;
    let (_, mut record_token) = catalog.latest_poll(&table().source).await.unwrap().unwrap();

    let (mut p, pt) = catalog.load(&table()).await.unwrap().unwrap();
    let last = latest(&catalog).await;
    assert_eq!(p.observe(&poll(40, 2), Some(&last)), Observation::Changed);
    catalog.commit(&p, Some(&pt)).await.unwrap();

    let (mut c, ct) = catalog.load(&table()).await.unwrap().unwrap();
    c.begin_copy(SourceInstant(30));
    c.open_copy(opened(30, 1)).unwrap();
    let ct = catalog.commit(&c, Some(&ct)).await.unwrap();

    record_token = catalog
        .publish_poll(&record(40, 2), Some(&record_token))
        .await
        .unwrap();

    c.commit(&staged(31, 1, 1, 32), mirror(2), ObjectPath("m2".into()))
        .unwrap();
    catalog.commit(&c, Some(&ct)).await.unwrap();

    let (mut s, t) = catalog.load(&table()).await.unwrap().unwrap();
    let last = latest(&catalog).await;
    s.observe(&poll(50, 1), Some(&last));
    catalog.commit(&s, Some(&t)).await.ok();
    catalog
        .publish_poll(&record(50, 1), Some(&record_token))
        .await
        .unwrap();

    assert_claims_hold(&catalog.reading(&table()).await.unwrap().unwrap());
}

/// A poll that sees another version while a copy is in progress changes the stored state,
/// so the copy's conditional commit fails instead of landing on top of it.
#[tokio::test]
async fn a_poll_between_a_copy_s_check_and_its_commit_fails_the_commit() {
    let catalog = FileCatalog::new(MemoryStore::default());
    seeded(&catalog).await;

    let (mut c, ct) = catalog.load(&table()).await.unwrap().unwrap();
    c.begin_copy(SourceInstant(30));
    c.open_copy(opened(30, 1)).unwrap();
    let ct = catalog.commit(&c, Some(&ct)).await.unwrap();

    let (mut p, pt) = catalog.load(&table()).await.unwrap().unwrap();
    let last = latest(&catalog).await;
    assert_eq!(p.observe(&poll(40, 2), Some(&last)), Observation::Changed);
    catalog.commit(&p, Some(&pt)).await.unwrap();

    c.commit(&staged(31, 1, 1, 32), mirror(2), ObjectPath("m2".into()))
        .unwrap();
    assert!(matches!(
        catalog.commit(&c, Some(&ct)).await,
        Err(CatalogError::Conflict(_))
    ));
    let (s, _) = catalog.load(&table()).await.unwrap().unwrap();
    assert_eq!(s.copy.unwrap().mirror.snapshot, SnapshotId(1));
}

/// Two pollers on one source: the one holding a superseded record token cannot publish.
#[tokio::test]
async fn a_second_poller_cannot_publish_over_the_first() {
    let catalog = FileCatalog::new(MemoryStore::default());
    seeded(&catalog).await;
    let reader = catalog.reading(&table()).await.unwrap().unwrap();
    let (_, a_token) = catalog.latest_poll(&table().source).await.unwrap().unwrap();
    let (_, b_token) = catalog.latest_poll(&table().source).await.unwrap().unwrap();

    let (mut b, bt) = catalog.load(&table()).await.unwrap().unwrap();
    let last = latest(&catalog).await;
    b.observe(&poll(40, 2), Some(&last));
    catalog.commit(&b, Some(&bt)).await.unwrap();
    catalog
        .publish_poll(&record(40, 2), Some(&b_token))
        .await
        .unwrap();

    assert!(matches!(
        catalog.publish_poll(&record(50, 1), Some(&a_token)).await,
        Err(CatalogError::Conflict(_))
    ));
    assert_claims_hold(&reader);
    assert_claims_hold(&catalog.reading(&table()).await.unwrap().unwrap());
}
