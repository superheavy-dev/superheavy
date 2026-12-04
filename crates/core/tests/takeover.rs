//! A late answer around a takeover.
//! T holds v1 (content 1); it is swapped with U (v2, content 2) at 100 and back at 120. A copy
//! begins at 85, opens at 90 (v1), reads data at 110 (U's content) and closes at 130 (v1). A poll
//! sent at 105 reads v2 at 105. Polls at 140 and 160 read v1.

use std::collections::BTreeMap;
use std::future::Future;

use superheavy_core::{
    Catalog, CatalogError, CommitToken, ETag, IcebergLocation, Ident, MirrorTable, ObjectPath,
    Observed, Poll, PollRecord, Reading, Sighting, SnapshotId, SourceId, SourceInstant,
    SourceVersion, StagedCopy, TableRef, TableState, Watermark,
};

struct View(Option<PollRecord>, TableState);

impl Catalog for View {
    async fn load(&self, _: &TableRef) -> Result<Option<(TableState, CommitToken)>, CatalogError> {
        Ok(Some((self.1.clone(), CommitToken(ETag(String::new())))))
    }
    async fn commit(
        &self,
        _: &TableState,
        _: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        unreachable!()
    }
    async fn tables(&self) -> Result<Vec<TableRef>, CatalogError> {
        unreachable!()
    }
    async fn latest_poll(
        &self,
        _: &SourceId,
    ) -> Result<Option<(PollRecord, CommitToken)>, CatalogError> {
        Ok(self
            .0
            .clone()
            .map(|r| (r, CommitToken(ETag(String::new())))))
    }
    async fn publish_poll(
        &self,
        _: &PollRecord,
        _: Option<&CommitToken>,
    ) -> Result<CommitToken, CatalogError> {
        unreachable!()
    }
}

fn reading(state: &TableState, record: Option<&PollRecord>) -> Reading {
    let view = View(record.cloned(), state.clone());
    let table = table();
    let mut fut = std::pin::pin!(view.reading(&table));
    match fut
        .as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    {
        std::task::Poll::Ready(r) => r.unwrap().unwrap(),
        std::task::Poll::Pending => unreachable!(),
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

fn content_at(t: i64) -> u8 {
    if (100..120).contains(&t) { 2 } else { 1 }
}

fn sighting(at: i64, version: u8) -> Sighting {
    Sighting {
        at: SourceInstant(at),
        version: Some(v(version)),
        confirms: true,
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
            rows: 1,
        },
    }
}

fn record(
    at: i64,
    version: u8,
    in_flight_since: Option<i64>,
    previous: Option<&PollRecord>,
) -> PollRecord {
    PollRecord::new(
        table().source,
        SourceInstant(at),
        in_flight_since.map(SourceInstant),
        BTreeMap::from([(table(), sighting(at, version))]),
        previous,
    )
}

fn copied(first: &PollRecord) -> TableState {
    let mut s = TableState::new(table(), SourceInstant(0));
    s.observe(&poll(50, 1), None);
    s.begin_copy(SourceInstant(85));
    s.open_copy(Sighting {
        at: SourceInstant(90),
        version: Some(v(1)),
        confirms: false,
    })
    .unwrap();
    s.observe(&poll(95, 1), Some(first));
    s.commit(
        &StagedCopy {
            read_at: SourceInstant(110),
            before: v(1),
            before_at: SourceInstant(90),
            after: v(1),
            after_at: SourceInstant(130),
            columns: Vec::new(),
            rows: 1,
            bytes: 0,
            files: Vec::new(),
        },
        MirrorTable {
            table: table(),
            iceberg: IcebergLocation("s3://b/t".into()),
            snapshot: SnapshotId(1),
        },
        ObjectPath("m".into()),
    )
    .unwrap();
    s
}

fn false_claims(state: &TableState, record: &PollRecord) -> Vec<i64> {
    let Watermark::Copied { equal_at, .. } = reading(state, Some(record)).watermark() else {
        panic!("not copied")
    };
    equal_at
        .iter()
        .map(|t| t.0)
        .filter(|t| content_at(*t) != content_at(110))
        .collect()
}

/// Takeover: the earlier poller's poll sent at 100 read v2 at 105 inside the copy window and its
/// answer never arrives. The successor holds the inherited mark (100); once the earlier polls
/// have timed out, it publishes without the mark.
#[test]
fn takeover_hold_ends_without_giving_up_the_earlier_polls() {
    let r50 = record(50, 1, None, None);
    let s = copied(&r50);
    let held = record(140, 1, Some(100), Some(&r50));
    assert_eq!(false_claims(&s, &held), Vec::<i64>::new());
    let released = record(160, 1, None, Some(&held));
    assert_eq!(
        false_claims(&s, &released),
        vec![160],
        "the hold dropped without giving up"
    );
    let mut given_up = s.clone();
    given_up.lose(SourceInstant(100), Some(&held));
    assert_eq!(false_claims(&given_up, &released), Vec::<i64>::new());
    assert!(given_up.needs_copy());
}
