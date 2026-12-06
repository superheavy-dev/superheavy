use std::collections::BTreeMap;

use superheavy_core::{
    Catalog, CatalogError, CommitToken, FileCatalog, IcebergLocation, Ident, MirrorTable,
    ObjectPath, Observation, Observed, Poll, PollRecord, Sighting, SnapshotId, SourceId,
    SourceInstant, SourceVersion, StagedCopy, TableRef, TableState, Watermark,
};
use superheavy_store::MemoryStore;

const TOLERANCE: i64 = 300;
const POLL_EVERY: i64 = 20;
const RUN: i64 = 3_600;

fn table() -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: vec![Ident("T".into())],
    }
}

fn version_at(t: i64, write_every: i64) -> SourceVersion {
    let n = if t < 30 {
        0
    } else {
        (t - 30) / write_every + 1
    };
    SourceVersion::new(n.to_be_bytes().to_vec())
}

struct Outcome {
    begun: u32,
    committed: u32,
    claimed_versions: u32,
    servable_seconds: i64,
}

async fn run(write_every: i64, copy_takes: i64) -> Outcome {
    let catalog = FileCatalog::new(MemoryStore::default());
    let source = table().source;
    catalog
        .commit(&TableState::new(table(), SourceInstant(0)), None)
        .await
        .unwrap();
    let mut poll_token = None;
    let mut copy: Option<(i64, TableState, CommitToken)> = None;
    let mut out = Outcome {
        begun: 0,
        committed: 0,
        claimed_versions: 0,
        servable_seconds: 0,
    };
    for now in 1..=RUN {
        if now % POLL_EVERY == 0 {
            let latest = catalog.latest_poll(&source).await.unwrap();
            loop {
                let (mut s, t) = catalog.load(&table()).await.unwrap().unwrap();
                let poll = Poll {
                    lost_since: None,
                    table: table(),
                    requested_at: SourceInstant(now),
                    observed_at: SourceInstant(now),
                    confirms: true,
                    observed: Observed::Present {
                        version: version_at(now, write_every),
                        rows: Some(0),
                    },
                };
                if s.observe(&poll, latest.as_ref().map(|(r, _)| r)) == Observation::Unchanged {
                    break;
                }
                match catalog.commit(&s, Some(&t)).await {
                    Ok(_) => break,
                    Err(CatalogError::Conflict(_)) => continue,
                    Err(e) => panic!("{e}"),
                }
            }
            let record = PollRecord::new(
                source.clone(),
                SourceInstant(now),
                None,
                BTreeMap::from([(
                    table(),
                    Sighting {
                        at: SourceInstant(now),
                        version: Some(version_at(now, write_every)),
                        confirms: true,
                    },
                )]),
                latest.as_ref().map(|(r, _)| r),
            );
            poll_token = Some(
                catalog
                    .publish_poll(&record, poll_token.as_ref())
                    .await
                    .unwrap(),
            );
        }
        if copy.is_none() {
            let (mut s, t) = catalog.load(&table()).await.unwrap().unwrap();
            if s.needs_copy() {
                s.begin_copy(SourceInstant(now));
                s.open_copy(Sighting {
                    at: SourceInstant(now + 1),
                    version: Some(version_at(now + 1, write_every)),
                    confirms: false,
                })
                .unwrap();
                if let Ok(token) = catalog.commit(&s, Some(&t)).await {
                    out.begun += 1;
                    copy = Some((now, s, token));
                }
            }
        } else if let Some((start, _, _)) = &copy
            && now == start + copy_takes
        {
            let (start, mut s, mut token) = copy.take().unwrap();
            let staged = StagedCopy {
                equal_at_read: true,
                withheld: Default::default(),
                lost_since: None,
                read_at: SourceInstant(start + 2),
                before: version_at(start + 1, write_every),
                before_at: SourceInstant(start + 1),
                after: version_at(start + 40, write_every),
                after_at: SourceInstant(start + 40),
                columns: Vec::new(),
                rows: 0,
                bytes: 0,
                files: Vec::new(),
            };
            let mirror = MirrorTable {
                table: table(),
                iceberg: IcebergLocation("s3://b/t".into()),
                snapshot: SnapshotId(start),
            };
            loop {
                s.commit(&staged, mirror.clone(), ObjectPath("m".into()))
                    .unwrap();
                match catalog.commit(&s, Some(&token)).await {
                    Ok(_) => break,
                    Err(CatalogError::Conflict(_)) => {
                        (s, token) = catalog.load(&table()).await.unwrap().unwrap();
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            out.committed += 1;
            let committed = s.copy.as_ref().unwrap();
            if let Some(claimed) = &committed.source_version {
                out.claimed_versions += 1;
                for t in start + 1..=start + 40 {
                    assert_eq!(
                        *claimed,
                        version_at(t, write_every),
                        "a copy claimed a version the source left at {t}"
                    );
                }
            }
        }
        let reading = catalog.reading(&table()).await.unwrap().unwrap();
        if let Watermark::Copied { equal_at, .. } = reading.watermark() {
            for at in &equal_at {
                assert!(at.0 <= now);
            }
            if now - equal_at.last().unwrap().0 <= TOLERANCE {
                out.servable_seconds += 1;
            }
        }
    }
    eprintln!(
        "write every {write_every} s, copy {copy_takes} s: begun {}, committed {}, with a confirmable version {}, servable at {TOLERANCE} s for {} of {RUN} s",
        out.begun, out.committed, out.claimed_versions, out.servable_seconds
    );
    out
}

#[tokio::test]
async fn a_table_written_every_minute_commits_copies_and_stays_servable() {
    let o = run(60, 150).await;
    assert!(o.committed + 1 >= o.begun);
    assert!(o.committed >= 10);
    let unservable = RUN - o.servable_seconds;
    assert!(
        unservable <= TOLERANCE + 150,
        "unservable for {unservable} s"
    );
}

#[tokio::test]
async fn tables_written_less_often_than_a_copy_takes_are_confirmed_by_polls() {
    for (write_every, copy_takes) in [(300, 150), (600, 150), (300, 60)] {
        let o = run(write_every, copy_takes).await;
        assert!(o.committed + 1 >= o.begun);
        assert!(o.claimed_versions > 0);
        assert!(RUN - o.servable_seconds <= TOLERANCE + copy_takes);
    }
}
