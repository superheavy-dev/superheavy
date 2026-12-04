//! Simulated source with a ground-truth commit log, driven through random schedules of
//! writes, swaps and swaps back, polls whose send and answer are separate events (some failing,
//! with writes and swaps landing while they are in flight), copies that span several polls, and
//! readers holding stale readings taken from a catalog. Every instant a watermark names must be
//! one at which the source's content equalled the copy's content.

use std::collections::BTreeMap;

use superheavy_core::{
    Catalog, CommitToken, FileCatalog, IcebergLocation, Ident, MirrorTable, ObjectPath,
    Observation, Observed, Poll, PollRecord, Reading, SnapshotId, SourceId, SourceInstant,
    SourceVersion, StagedCopy, TableRef, TableState, Watermark,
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
/// WITH twice) returns both the content and the version to an earlier pair. It happens only
/// after a poll read the version it undoes, and never between a copy's opening and closing
/// reads, so consecutive polls, and a copy's two reads, always disagree across it: a round trip
/// those reads cannot see is the one limit the model keeps.
struct Source {
    changes: Vec<(i64, u64, u64)>,
}

impl Source {
    fn at(&self, t: i64) -> (u64, u64) {
        let (_, content, version) = self
            .changes
            .iter()
            .rev()
            .find(|(at, _, _)| *at <= t)
            .expect("history starts at 0");
        (*content, *version)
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

/// The catalog readers go through: the simulation's current state and poll record are
/// written to it, and every reader takes a `Reading` from it.
struct Published {
    catalog: FileCatalog<MemoryStore>,
    state: Option<CommitToken>,
    poll: Option<CommitToken>,
    record: Option<SourceInstant>,
}

impl Published {
    async fn read(&mut self, stored: &TableState, latest: Option<&PollRecord>) -> Reading {
        if let Some(record) = latest
            && self.record != Some(record.requested_at)
        {
            self.poll = Some(
                self.catalog
                    .publish_poll(record, self.poll.as_ref())
                    .await
                    .unwrap(),
            );
            self.record = Some(record.requested_at);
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

struct Copy {
    revision: u64,
    staged: StagedCopy,
    content: u64,
}

async fn run(seed: u64) -> usize {
    let mut rng = Rng(seed | 1);
    let mut source = Source {
        changes: vec![(0, 0, 0)],
    };
    let (mut next_content, mut next_version) = (1, 1);
    let mut stored = TableState::new(table(), SourceInstant(0));
    let mut latest: Option<PollRecord> = None;
    let mut contents: BTreeMap<i64, u64> = BTreeMap::new();
    let mut copy: Option<Copy> = None;
    let mut bracket_until = i64::MIN;
    let mut published = Published {
        catalog: FileCatalog::new(MemoryStore::default()),
        state: None,
        poll: None,
        record: None,
    };
    let mut stale_view: Option<Reading> = None;
    let mut in_flight: Option<i64> = None;
    let mut last_read = i64::MIN;
    let mut checks = 0;
    let mut now = 0i64;
    while now < 3_000 {
        now += 1 + rng.below(5) as i64;
        let in_bracket = now <= bracket_until;
        match rng.below(12) {
            0 if !in_bracket
                && source.changes.len() >= 2
                && last_read >= source.changes[source.changes.len() - 1].0 =>
            {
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
            3..=5 if in_flight.is_none() => in_flight = Some(now),
            3..=5 => {
                let requested_at = in_flight.take().unwrap();
                if rng.below(6) == 0 {
                    continue;
                }
                let (_, v) = source.at(now);
                last_read = now;
                let poll = Poll {
                    table: table(),
                    requested_at: SourceInstant(requested_at),
                    observed: Observed::Present {
                        version: version(v),
                        rows: 0,
                    },
                };
                let mut next = stored.clone();
                if next.observe(&poll, latest.as_ref()) == Observation::Changed {
                    stored = next;
                }
                latest = Some(PollRecord {
                    source: SourceId("sim".into()),
                    requested_at: SourceInstant(requested_at),
                    tables: BTreeMap::from([(table(), Some(version(v)))]),
                });
            }
            6 if copy.is_none() => {
                let expected = latest
                    .as_ref()
                    .and_then(|r| r.tables.get(&table()).cloned().flatten());
                stored.begin_copy(expected);
                let before_at = now;
                let read_at = before_at + 1 + rng.below(3) as i64;
                let after_requested_at = read_at + 1 + rng.below(10) as i64;
                let after_read = after_requested_at + rng.below(4) as i64;
                bracket_until = after_read;
                copy = Some(Copy {
                    revision: stored.revision,
                    staged: StagedCopy {
                        read_at: SourceInstant(read_at),
                        before: version(source.at(before_at).1),
                        after: version(0),
                        after_requested_at: SourceInstant(after_requested_at),
                        columns: Vec::new(),
                        rows: 0,
                        bytes: 0,
                        files: Vec::new(),
                    },
                    content: 0,
                });
            }
            7 if copy.is_some() && !in_bracket => {
                let mut c = copy.take().unwrap();
                c.staged.after = version(source.at(bracket_until).1);
                c.content = source.at(c.staged.read_at.0).0;
                if stored.revision != c.revision {
                    continue;
                }
                let mut next = stored.clone();
                let snapshot = now;
                if next
                    .commit(
                        &c.staged,
                        MirrorTable {
                            table: table(),
                            iceberg: IcebergLocation("sim".into()),
                            snapshot: SnapshotId(snapshot),
                        },
                        ObjectPath("sim".into()),
                    )
                    .is_ok()
                {
                    contents.insert(snapshot, c.content);
                    stored = next;
                }
            }
            8 => stale_view = Some(published.read(&stored, latest.as_ref()).await),
            _ => {
                let view = match stale_view.take() {
                    Some(stale) if rng.below(2) == 0 => stale,
                    _ => published.read(&stored, latest.as_ref()).await,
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
