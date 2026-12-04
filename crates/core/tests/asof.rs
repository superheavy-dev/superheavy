//! Simulated source with a ground-truth commit log, driven through random schedules of
//! writes, polls (some failing, some slow), copies and reads. Every watermark a reader can
//! compute must name an interval over which the source's content equalled the copy's content.

use std::collections::BTreeMap;

use superheavy_core::{
    CommitToken, ETag, IcebergLocation, Ident, MirrorTable, ObjectPath, Observation, Observed,
    Poll, PollRecord, PolledTable, SnapshotId, SourceId, SourceInstant, SourceVersion, StagedCopy,
    TableRef, TableState, Watermark,
};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The source's history: at each change time, the content id and the version token.
/// A write that changes nothing still moves the version, as Snowflake's token does. A swap
/// back (SWAP WITH twice) returns both the content and the version to an earlier pair; the
/// simulation only swaps back after a completed poll has seen the swapped-in version, since a
/// round trip between two polls cannot be seen by polling at all.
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

    fn content_constant(&self, from: i64, to: i64, content: u64) -> bool {
        self.at(from).0 == content
            && self
                .changes
                .iter()
                .filter(|(at, _, _)| *at > from && *at <= to)
                .all(|(_, c, _)| *c == content)
    }
}

fn view_content(view: &TableState, copies: &BTreeMap<i64, u64>) -> u64 {
    copies[&view.copy.as_ref().expect("covered").mirror.snapshot.0]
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

fn run(seed: u64) {
    let mut rng = Rng(seed | 1);
    let mut source = Source {
        changes: vec![(0, 0, 0)],
    };
    let (mut next_content, mut next_version) = (1, 1);
    let mut state = TableState::new(table(), SourceInstant(0));
    let mut copies: BTreeMap<i64, u64> = BTreeMap::new();
    let mut latest: Option<PollRecord> = None;
    let mut checks = 0;
    let mut writes = 0u64;
    let stored = |writes: u64| CommitToken(ETag(writes.to_string()));
    let mut reader_view: Option<(TableState, CommitToken)> = None;
    let mut seen_since_change = false;
    let mut now = 0i64;
    while now < 3_000 {
        now += 1 + rng.below(5) as i64;
        match rng.below(10) {
            0 if seen_since_change && source.changes.len() >= 2 => {
                let (_, content, v) = source.changes[source.changes.len() - 2];
                source.changes.push((now, content, v));
                seen_since_change = false;
            }
            0..=2 => {
                seen_since_change = false;
                let content = if rng.below(3) == 0 {
                    source.at(now).0
                } else {
                    next_content += 1;
                    next_content
                };
                next_version += 1;
                source.changes.push((now, content, next_version));
            }
            3..=5 => {
                let requested_at = now;
                let read_at = now + rng.below(4) as i64;
                if rng.below(6) == 0 {
                    continue;
                }
                let (_, v) = source.at(read_at);
                if read_at >= source.changes.last().unwrap().0 {
                    seen_since_change = true;
                }
                let poll = Poll {
                    table: table(),
                    requested_at: SourceInstant(requested_at),
                    observed: Observed::Present {
                        version: version(v),
                        rows: 0,
                    },
                };
                let outcome = state.observe(&poll, &stored(writes), latest.as_ref());
                if outcome == Observation::FellBehind {
                    writes += 1;
                }
                assert!(matches!(
                    outcome,
                    Observation::Unchanged | Observation::FellBehind | Observation::NotCopied
                ));
                latest = Some(PollRecord {
                    source: SourceId("sim".into()),
                    requested_at: SourceInstant(requested_at),
                    tables: BTreeMap::from([(
                        table(),
                        PolledTable {
                            version: Some(version(v)),
                            state: Some(stored(writes)),
                        },
                    )]),
                });
            }
            6..=7 => {
                let before_at = now;
                let read_at = before_at + 1 + rng.below(3) as i64;
                let after_requested_at = read_at + 1 + rng.below(20) as i64;
                let after_read = after_requested_at + rng.below(4) as i64;
                let maybe_write = rng.below(3) == 0;
                if maybe_write {
                    let at = before_at + rng.below((after_read - before_at + 1) as u64) as i64;
                    if at > source.changes.last().unwrap().0 {
                        seen_since_change = false;
                        next_content += 1;
                        next_version += 1;
                        source.changes.push((at, next_content, next_version));
                    }
                }
                let staged = StagedCopy {
                    read_at: SourceInstant(read_at),
                    before: version(source.at(before_at).1),
                    after: version(source.at(after_read).1),
                    after_requested_at: SourceInstant(after_requested_at),
                    columns: Vec::new(),
                    rows: 0,
                    files: Vec::new(),
                };
                state.commit(
                    &staged,
                    MirrorTable {
                        table: table(),
                        iceberg: IcebergLocation("sim".into()),
                        snapshot: SnapshotId(now),
                    },
                    ObjectPath("sim".into()),
                    latest.as_ref(),
                );
                writes += 1;
                copies.insert(now, source.at(read_at).0);
                now = after_read;
            }
            8 => reader_view = Some((state.clone(), stored(writes))),
            _ => {
                let (view, token) = match reader_view.take() {
                    Some(stale) if rng.below(2) == 0 => stale,
                    _ => (state.clone(), stored(writes)),
                };
                let Watermark::Covered { from, to, .. } = view.watermark(&token, latest.as_ref())
                else {
                    continue;
                };
                assert!(
                    to.0 <= now,
                    "seed {seed}: coverage {to:?} is in the future at {now}"
                );
                assert!(
                    source.content_constant(from.0, to.0, view_content(&view, &copies)),
                    "seed {seed}: claimed [{}, {}] but the source changed",
                    from.0,
                    to.0
                );
                checks += 1;
            }
        }
    }
    assert!(checks > 0);
}

#[test]
fn every_watermark_names_an_interval_where_the_copy_equals_the_source() {
    for seed in 1..=2_000 {
        run(seed);
    }
}
