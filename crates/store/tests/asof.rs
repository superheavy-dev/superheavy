//! Simulated source with a ground-truth commit log, driven through random schedules of writes,
//! swaps and swaps back, up to three overlapping polls whose send, read and answer are separate
//! events (answers arrive in any order and some never arrive), copies whose opening read, data
//! read and closing read span other events and that some copiers abandon, and readers holding
//! stale readings taken from a catalog. Every instant a watermark names must be one at which the
//! source's content equalled the copy's content.

use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::{
    Catalog, CommitToken, FileCatalog, IcebergLocation, Ident, MirrorTable, ObjectPath,
    Observation, Observed, Poll, PollRecord, Reading, Sighting, SnapshotId, SourceId,
    SourceInstant, SourceVersion, StagedCopy, TableRef, TableState, Watermark,
};
use superheavy_store::MemoryStore;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The source's history: at each change time, the content id and the version token. A write
/// that changes nothing still moves the version, as Snowflake's token does. A swap back (SWAP
/// WITH twice) returns both the content and the version to an earlier pair, at any time, copies
/// included, but only once some statement read the change it undoes while that change was
/// current, whether or not its answer has arrived or ever will: a round trip no statement saw is
/// the one limit the model keeps. Records hold back confirmations from the oldest unanswered
/// poll's send, and a poll that never answers is given up on with `TableState::lose`.
struct Source {
    changes: Vec<(i64, u64, u64)>,
}

impl Source {
    fn index_at(&self, t: i64) -> usize {
        self.changes
            .iter()
            .rposition(|(at, _, _)| *at <= t)
            .expect("history starts at 0")
    }

    fn at(&self, t: i64) -> (u64, u64) {
        let (_, content, version) = self.changes[self.index_at(t)];
        (content, version)
    }
}

fn table() -> TableRef {
    TableRef {
        source: SourceId("sim".into()),
        path: vec![Ident("T".into())],
    }
}

fn version(n: u64) -> SourceVersion {
    SourceVersion::new(n.to_be_bytes().to_vec())
}

/// The catalog readers go through: the simulation's current state and poll record are written
/// to it, and every reader takes a `Reading` from it.
struct Published {
    catalog: FileCatalog<MemoryStore>,
    state: Option<CommitToken>,
    poll: Option<CommitToken>,
    record: u64,
}

impl Published {
    async fn read(&mut self, stored: &TableState, latest: &Option<(u64, PollRecord)>) -> Reading {
        if let Some((generation, record)) = latest
            && self.record != *generation
        {
            self.poll = Some(
                self.catalog
                    .publish_poll(record, self.poll.as_ref())
                    .await
                    .unwrap(),
            );
            self.record = *generation;
        }
        self.state = Some(
            self.catalog
                .commit(stored, self.state.as_ref())
                .await
                .unwrap(),
        );
        self.catalog.reading(&table()).await.unwrap().unwrap()
    }
}

struct Flight {
    requested_at: i64,
    read: Option<(i64, u64)>,
    lost: bool,
}

struct Copy {
    before_at: i64,
    before: u64,
    read_at: i64,
    after_at: i64,
}

async fn run(seed: u64) -> usize {
    let mut rng = Rng(seed | 1);
    let mut source = Source {
        changes: vec![(0, 0, 0)],
    };
    let (mut next_content, mut next_version) = (1, 1);
    let mut stored = TableState::new(table(), SourceInstant(0));
    let mut latest: Option<(u64, PollRecord)> = None;
    let mut generation = 0;
    let mut contents: BTreeMap<i64, u64> = BTreeMap::new();
    let mut copy: Option<Copy> = None;
    let mut seen: BTreeSet<usize> = BTreeSet::new();
    let mut flights: Vec<Flight> = Vec::new();
    let mut published = Published {
        catalog: FileCatalog::new(MemoryStore::default()),
        state: None,
        poll: None,
        record: 0,
    };
    let mut stale_view: Option<Reading> = None;
    let mut checks = 0;
    let mut now = 0i64;
    while now < 3_000 {
        now += 1 + rng.below(4) as i64;
        match rng.below(16) {
            0 if source.changes.len() >= 2 && seen.contains(&(source.changes.len() - 1)) => {
                let (_, content, v) = source.changes[source.changes.len() - 2];
                source.changes.push((now, content, v));
            }
            0..=2 => {
                let content = if rng.below(3) == 0 {
                    source.at(now).0
                } else {
                    next_content += 1;
                    next_content
                };
                next_version += 1;
                source.changes.push((now, content, next_version));
            }
            3 if flights.len() < 3 => flights.push(Flight {
                requested_at: now,
                read: None,
                lost: rng.below(6) == 0,
            }),
            4 => {
                let unread: Vec<usize> = (0..flights.len())
                    .filter(|i| flights[*i].read.is_none())
                    .collect();
                if !unread.is_empty() {
                    let i = unread[rng.below(unread.len() as u64) as usize];
                    flights[i].read = Some((now, source.at(now).1));
                    seen.insert(source.index_at(now));
                }
            }
            5 | 6 => {
                let answered: Vec<usize> = (0..flights.len())
                    .filter(|i| flights[*i].read.is_some() || flights[*i].lost)
                    .collect();
                if answered.is_empty() {
                    continue;
                }
                let flight = flights.remove(answered[rng.below(answered.len() as u64) as usize]);
                if flight.lost {
                    let mut next = stored.clone();
                    if next.lose(
                        SourceInstant(flight.requested_at),
                        latest.as_ref().map(|(_, r)| r),
                    ) == Observation::Changed
                    {
                        stored = next;
                    }
                    continue;
                }
                let (observed_at, v) = flight.read.unwrap();
                let confirms = rng.below(4) != 0;
                let poll = Poll {
                    table: table(),
                    requested_at: SourceInstant(flight.requested_at),
                    observed_at: SourceInstant(observed_at),
                    confirms,
                    observed: Observed::Present {
                        version: version(v),
                        rows: 0,
                    },
                };
                let mut next = stored.clone();
                if next.observe(&poll, latest.as_ref().map(|(_, r)| r)) == Observation::Changed {
                    stored = next;
                }
                generation += 1;
                latest = Some((
                    generation,
                    PollRecord::new(
                        SourceId("sim".into()),
                        SourceInstant(flight.requested_at),
                        flights.iter().map(|f| SourceInstant(f.requested_at)).min(),
                        BTreeMap::from([(
                            table(),
                            Sighting {
                                at: SourceInstant(observed_at),
                                version: Some(version(v)),
                                confirms,
                            },
                        )]),
                        latest.as_ref().map(|(_, r)| r),
                    ),
                ));
            }
            7 if copy.is_none() => {
                stored.begin_copy(SourceInstant(now));
                let before = source.at(now).1;
                stored
                    .open_copy(Sighting {
                        at: SourceInstant(now),
                        version: Some(version(before)),
                        confirms: false,
                    })
                    .unwrap();
                seen.insert(source.index_at(now));
                let read_at = now + 1 + rng.below(3) as i64;
                copy = Some(Copy {
                    before_at: now,
                    before,
                    read_at,
                    after_at: read_at + 1 + rng.below(10) as i64,
                });
            }
            8 if copy.as_ref().is_some_and(|c| c.after_at < now) => {
                let c = copy.take().unwrap();
                if rng.below(8) == 0 {
                    continue;
                }
                let staged = StagedCopy {
                    read_at: SourceInstant(c.read_at),
                    before: version(c.before),
                    before_at: SourceInstant(c.before_at),
                    after: version(source.at(c.after_at).1),
                    after_at: SourceInstant(c.after_at),
                    columns: Vec::new(),
                    rows: 0,
                    bytes: 0,
                    files: Vec::new(),
                };
                stored
                    .commit(
                        &staged,
                        MirrorTable {
                            table: table(),
                            iceberg: IcebergLocation("sim".into()),
                            snapshot: SnapshotId(now),
                        },
                        ObjectPath("sim".into()),
                    )
                    .unwrap();
                contents.insert(now, source.at(c.read_at).0);
            }
            9 => stale_view = Some(published.read(&stored, &latest).await),
            _ => {
                let view = match stale_view.take() {
                    Some(stale) if rng.below(2) == 0 => stale,
                    _ => published.read(&stored, &latest).await,
                };
                let Watermark::Copied { equal_at, .. } = view.watermark() else {
                    continue;
                };
                let snapshot = view.state().copy.as_ref().unwrap().mirror.snapshot.0;
                for instant in equal_at {
                    assert!(
                        instant.0 <= now,
                        "seed {seed}: {instant:?} is in the future"
                    );
                    assert_eq!(
                        source.at(instant.0).0,
                        contents[&snapshot],
                        "seed {seed}: claimed equality at {} but the source held other content",
                        instant.0
                    );
                    checks += 1;
                }
            }
        }
    }
    checks
}

#[tokio::test]
async fn every_claimed_instant_holds_the_copy_s_content() {
    let mut checks = 0;
    for seed in 1..=2_000 {
        checks += run(seed).await;
    }
    assert!(checks > 10_000, "only {checks} checks");
}
