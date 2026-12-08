use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use superheavy_controller::Layout;
use superheavy_core::selection::{Decision, Ratio, Selection};
use superheavy_core::{
    ETag, Ident, ObjectPath, ObjectStore, PutMode, SourceId, StoreError, TableRef,
};
use superheavy_snowflake::{parse_table_name, table_name};

pub(crate) const KEEP_RATIO: f64 = 1.0;
pub(crate) const DISK_MARGIN: f64 = 0.8;
pub(crate) const STATE: &str = "state/copied.json";
const UNLISTED: &str =
    "not listed by SHOW TABLES for this role: dropped, renamed or no longer a table";

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Numbers {
    pub removed_credits_per_day: f64,
    pub sync_credits_per_day: f64,
    pub ratio: Option<f64>,
    pub bytes: u64,
}

impl Numbers {
    fn json(&self, credit_price_usd: f64) -> Json {
        json!({
            "removed_usd_per_day": self.removed_credits_per_day * credit_price_usd,
            "sync_usd_per_day": self.sync_credits_per_day * credit_price_usd,
            "ratio": self.ratio.map(|r| if r.is_finite() { json!(r) } else { json!("no added cost") }),
            "bytes": self.bytes,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Proposal {
    pub window: (String, String),
    pub credit_price_usd: f64,
    pub max_usd_per_day: f64,
    pub add: BTreeMap<TableRef, Layout>,
    pub keep: BTreeSet<TableRef>,
    pub blocked: BTreeMap<TableRef, Vec<String>>,
    pub unread: BTreeSet<TableRef>,
    pub pins: BTreeSet<TableRef>,
    pub numbers: BTreeMap<TableRef, Numbers>,
}

fn ratio_value(ratio: Option<Ratio>) -> Option<f64> {
    ratio.map(|r| match r {
        Ratio::Finite(r) => r,
        Ratio::NoAddedCost => f64::INFINITY,
    })
}

fn selected(selection: &Selection) -> impl Iterator<Item = &TableRef> {
    selection
        .tables
        .iter()
        .filter(|(_, c)| matches!(c.decision, Decision::Selected(_)))
        .map(|(t, _)| t)
}

impl Proposal {
    #[allow(
        clippy::too_many_arguments,
        reason = "each argument is one input of the selection the proposal reports"
    )]
    pub fn from_selections(
        window: (String, String),
        credit_price_usd: f64,
        max_usd_per_day: f64,
        add: &Selection,
        keep: &Selection,
        pins: &BTreeSet<TableRef>,
        copied: &BTreeSet<TableRef>,
        unread: &BTreeSet<TableRef>,
        bytes: &BTreeMap<TableRef, u64>,
        describe: impl Fn(&superheavy_core::selection::Block) -> Vec<String>,
    ) -> Self {
        let unread: BTreeSet<TableRef> = copied.intersection(unread).cloned().collect();
        let blocked = keep
            .tables
            .iter()
            .filter(|(t, _)| !unread.contains(*t))
            .filter_map(|(t, c)| match &c.decision {
                Decision::Blocked(blocks) => {
                    Some((t.clone(), blocks.iter().flat_map(&describe).collect()))
                }
                _ => None,
            })
            .chain(
                copied
                    .iter()
                    .filter(|t| !keep.tables.contains_key(*t) && !unread.contains(*t))
                    .map(|t| (t.clone(), vec![UNLISTED.to_string()])),
            )
            .collect();
        let numbers = keep
            .tables
            .iter()
            .map(|(t, c)| {
                (
                    t.clone(),
                    Numbers {
                        removed_credits_per_day: c.removed_credits_per_day,
                        sync_credits_per_day: c.sync.map_or(0.0, |s| s.credits_per_day),
                        ratio: ratio_value(c.ratio),
                        bytes: bytes.get(t).copied().unwrap_or(0),
                    },
                )
            })
            .collect();
        Self {
            window,
            credit_price_usd,
            max_usd_per_day,
            add: selected(add)
                .map(|t| {
                    let layout = &add.tables[t].layout;
                    (
                        t.clone(),
                        Layout {
                            sort: layout.sort_by.clone(),
                            index: layout.index_on.clone(),
                        },
                    )
                })
                .collect(),
            keep: selected(keep).cloned().collect(),
            blocked,
            unread,
            pins: pins.clone(),
            numbers,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Change {
    Add {
        table: TableRef,
        layout: Layout,
        reason: &'static str,
    },
    Evict {
        table: TableRef,
        reason: String,
    },
    Skip {
        table: TableRef,
        reason: String,
    },
}

impl Change {
    pub fn event(&self, proposal: &Proposal) -> Json {
        let (event, table, reason) = match self {
            Change::Add { table, reason, .. } => ("copy_add", table, (*reason).to_string()),
            Change::Evict { table, reason } => ("copy_evict", table, reason.clone()),
            Change::Skip { table, reason } => ("copy_add_skipped", table, reason.clone()),
        };
        json!({
            "event": event,
            "table": table_name(table),
            "reason": reason,
            "numbers": proposal.numbers.get(table).map(|n| n.json(proposal.credit_price_usd)),
            "window": { "from": proposal.window.0, "to": proposal.window.1 },
        })
    }
}

pub(crate) fn decide(
    cached: &BTreeMap<TableRef, SystemTime>,
    proposal: &Proposal,
    now: SystemTime,
    dwell: Duration,
    free_bytes: Option<u64>,
) -> Vec<Change> {
    let mut changes = Vec::new();
    let mut next: BTreeSet<TableRef> = BTreeSet::new();
    for (table, added_at) in cached {
        if proposal.unread.contains(table) {
            next.insert(table.clone());
        } else if let Some(reasons) = proposal.blocked.get(table) {
            changes.push(Change::Evict {
                table: table.clone(),
                reason: format!("blocked: {}", reasons.join("; ")),
            });
        } else if proposal.keep.contains(table) || proposal.pins.contains(table) {
            next.insert(table.clone());
        } else if now.duration_since(*added_at).unwrap_or_default() >= dwell {
            changes.push(Change::Evict {
                table: table.clone(),
                reason: format!("its reads no longer pay {KEEP_RATIO} times its copies"),
            });
        } else {
            next.insert(table.clone());
        }
    }
    let ratio = |t: &TableRef| proposal.numbers.get(t).and_then(|n| n.ratio).unwrap_or(0.0);
    let mut adds: Vec<(&TableRef, &Layout)> = proposal
        .add
        .iter()
        .filter(|(t, _)| !cached.contains_key(*t))
        .collect();
    adds.sort_by(|(a, _), (b, _)| ratio(b).total_cmp(&ratio(a)).then(a.cmp(b)));
    let unpriced: Vec<String> = next
        .iter()
        .filter(|t| !proposal.numbers.contains_key(*t))
        .map(table_name)
        .collect();
    let mut room = free_bytes.map(|free| (free as f64 * DISK_MARGIN) as u64);
    let mut added: Vec<(TableRef, Layout)> = Vec::new();
    for (table, layout) in adds {
        if !unpriced.is_empty() && !proposal.pins.contains(table) {
            changes.push(Change::Skip {
                table: table.clone(),
                reason: format!(
                    "the sync cost of copied tables {} is unknown, so the daily cap cannot be checked",
                    unpriced.join(", ")
                ),
            });
            continue;
        }
        let bytes = proposal.numbers.get(table).map_or(0, |n| n.bytes);
        match &mut room {
            Some(room) if bytes > *room => changes.push(Change::Skip {
                table: table.clone(),
                reason: format!(
                    "its copy of about {bytes} bytes would not fit the free disk under the root with a margin"
                ),
            }),
            room => {
                if let Some(room) = room {
                    *room -= bytes;
                }
                added.push((table.clone(), layout.clone()));
            }
        }
    }
    let usd = |t: &TableRef| {
        proposal
            .numbers
            .get(t)
            .map_or(0.0, |n| n.sync_credits_per_day * proposal.credit_price_usd)
    };
    let mut total: f64 = next
        .iter()
        .chain(added.iter().map(|(t, _)| t))
        .map(usd)
        .sum();
    while total > proposal.max_usd_per_day {
        if let Some(index) = (0..added.len())
            .filter(|&i| !proposal.pins.contains(&added[i].0))
            .min_by(|&a, &b| ratio(&added[a].0).total_cmp(&ratio(&added[b].0)))
        {
            let (table, _) = added.remove(index);
            total -= usd(&table);
            changes.push(Change::Skip {
                table,
                reason: "it would pass the daily sync-cost cap".into(),
            });
            continue;
        }
        let Some(table) = next
            .iter()
            .filter(|t| !proposal.pins.contains(*t) && usd(t) > 0.0)
            .min_by(|a, b| ratio(a).total_cmp(&ratio(b)).then(a.cmp(b)))
            .cloned()
        else {
            break;
        };
        next.remove(&table);
        total -= usd(&table);
        changes.push(Change::Evict {
            table,
            reason: "the copied tables' sync cost passed the daily cap".into(),
        });
    }
    changes.extend(added.into_iter().map(|(table, layout)| Change::Add {
        reason: if proposal.pins.contains(&table) {
            "pinned by include in [sync]"
        } else {
            "its reads pay at least twice its copies"
        },
        table,
        layout,
    }));
    changes
}

pub(crate) fn preview(
    source: &SourceId,
    state: &CacheState,
    proposal: &Proposal,
    dwell: Duration,
) -> Result<String, String> {
    use std::fmt::Write as _;
    let copied = state.tables(source)?;
    let mut out = String::new();
    let _ = writeln!(out, "Copied tables ({}):", copied.len());
    for (table, cached) in &state.tables {
        let _ = writeln!(
            out,
            "  {table}  since {}{}",
            cached.added_at,
            if cached.evicting {
                "  (being removed)"
            } else {
                ""
            }
        );
    }
    let since: BTreeMap<TableRef, SystemTime> = copied
        .iter()
        .filter(|(t, _)| !state.tables[&table_name(t)].evicting)
        .map(|(t, (at, _))| (t.clone(), *at))
        .collect();
    let changes = decide(&since, proposal, SystemTime::now(), dwell, None);
    let _ = writeln!(
        out,
        "Changes from the reads between {} and {}:",
        proposal.window.0, proposal.window.1
    );
    if changes.is_empty() {
        let _ = writeln!(out, "  no change");
    }
    let mut after: BTreeSet<TableRef> = since.into_keys().collect();
    for change in &changes {
        let (verb, table, reason) = match change {
            Change::Add { table, reason, .. } => {
                after.insert(table.clone());
                ("copy", table, (*reason).to_string())
            }
            Change::Evict { table, reason } => {
                after.remove(table);
                ("stop copying", table, reason.clone())
            }
            Change::Skip { table, reason } => ("not copy", table, reason.clone()),
        };
        let _ = writeln!(out, "  {verb} {}: {reason}", table_name(table));
    }
    let usd = after
        .iter()
        .filter_map(|t| proposal.numbers.get(t))
        .map(|n| n.sync_credits_per_day * proposal.credit_price_usd)
        .fold(0.0, |total, usd| total + usd);
    let _ = writeln!(
        out,
        "Estimated sync cost: USD {usd:.2}/day for {} copied tables, within the cap of USD {:.2}/day unless pinned tables pass it",
        after.len(),
        proposal.max_usd_per_day
    );
    Ok(out)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct CacheState {
    pub tables: BTreeMap<String, CachedTable>,
    #[serde(default)]
    pub deleting: Vec<Deleting>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct CachedTable {
    pub added_at: String,
    pub sort_by: Vec<String>,
    pub index_on: Vec<String>,
    #[serde(default)]
    pub evicting: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Deleting {
    pub table: String,
    pub prefix: String,
    pub after: String,
}

fn state_path() -> ObjectPath {
    ObjectPath(STATE.into())
}

impl CacheState {
    pub async fn load<S: ObjectStore + Sync>(
        store: &S,
        source: &SourceId,
    ) -> Result<(Self, Option<ETag>), String> {
        let object = match store.get(&state_path()).await {
            Ok(object) => object,
            Err(StoreError::NotFound(_)) => return Ok((Self::default(), None)),
            Err(e) => return Err(format!("reading {STATE} from the copy's store: {e}")),
        };
        let state: Self = serde_json::from_slice(&object.bytes)
            .map_err(|e| format!("{STATE} in the copy's store is unreadable: {e}"))?;
        state
            .tables(source)
            .map_err(|e| format!("{STATE} in the copy's store is unreadable: {e}"))?;
        Ok((state, Some(object.etag)))
    }

    pub async fn unchanged<S: ObjectStore + Sync>(
        store: &S,
        etag: &Option<ETag>,
    ) -> Result<(), String> {
        let current = match store.get(&state_path()).await {
            Ok(object) => Some(object.etag),
            Err(StoreError::NotFound(_)) => None,
            Err(e) => return Err(format!("reading {STATE} from the copy's store: {e}")),
        };
        if current == *etag {
            return Ok(());
        }
        Err(format!(
            "{STATE} changed in the copy's store since this sync daemon read it: run one sync daemon per store"
        ))
    }

    pub async fn save<S: ObjectStore + Sync>(
        &self,
        store: &S,
        etag: &mut Option<ETag>,
    ) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(self).expect("cache states always serialize");
        let mode = match etag {
            Some(etag) => PutMode::Update(etag.clone()),
            None => PutMode::Create,
        };
        match store.put(&state_path(), bytes, mode).await {
            Ok(written) => {
                *etag = Some(written);
                Ok(())
            }
            Err(StoreError::PreconditionFailed(_)) => Err(format!(
                "{STATE} changed in the copy's store since this sync daemon read it: run one sync daemon per store"
            )),
            Err(e) => Err(format!("writing {STATE} to the copy's store: {e}")),
        }
    }

    pub fn tables(
        &self,
        source: &SourceId,
    ) -> Result<BTreeMap<TableRef, (SystemTime, Layout)>, String> {
        let idents = |names: &[String]| names.iter().map(|n| Ident(n.clone())).collect();
        self.tables
            .iter()
            .map(|(name, cached)| {
                let table = parse_table_name(source, name).map_err(|e| format!("{name}: {e}"))?;
                let at = humantime::parse_rfc3339(&cached.added_at)
                    .map_err(|e| format!("{name}: {e}"))?;
                Ok((
                    table,
                    (
                        at,
                        Layout {
                            sort: idents(&cached.sort_by),
                            index: idents(&cached.index_on),
                        },
                    ),
                ))
            })
            .collect()
    }

    pub fn add(&mut self, table: &TableRef, layout: &Layout, at: SystemTime) {
        let names = |idents: &[Ident]| idents.iter().map(|i| i.0.clone()).collect();
        self.deleting.retain(|d| {
            d.prefix != format!("mirror/{}/", table.key())
                && !parse_table_name(&table.source, &d.table)
                    .is_ok_and(|t| t.path.starts_with(&table.path))
        });
        self.tables.insert(
            table_name(table),
            CachedTable {
                added_at: humantime::format_rfc3339_seconds(at).to_string(),
                sort_by: names(&layout.sort),
                index_on: names(&layout.index),
                evicting: false,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3_600);

    fn t(name: &str) -> TableRef {
        parse_table_name(&SourceId("acct".into()), &format!("DB.S.{name}")).unwrap()
    }

    fn numbers(sync_usd: f64, ratio: f64, bytes: u64) -> Numbers {
        Numbers {
            removed_credits_per_day: 0.0,
            sync_credits_per_day: sync_usd / 4.0,
            ratio: Some(ratio),
            bytes,
        }
    }

    struct P(Proposal);

    impl P {
        fn new(cap: f64) -> Self {
            P(Proposal {
                window: ("f".into(), "t".into()),
                credit_price_usd: 4.0,
                max_usd_per_day: cap,
                add: BTreeMap::new(),
                keep: BTreeSet::new(),
                blocked: BTreeMap::new(),
                unread: BTreeSet::new(),
                pins: BTreeSet::new(),
                numbers: BTreeMap::new(),
            })
        }
        fn hot(mut self, name: &str, sync_usd: f64, ratio: f64) -> Self {
            self.0.add.insert(t(name), Layout::default());
            self.warm(name, sync_usd, ratio)
        }
        fn warm(mut self, name: &str, sync_usd: f64, ratio: f64) -> Self {
            self.0.keep.insert(t(name));
            self.cold(name, sync_usd, ratio)
        }
        fn cold(mut self, name: &str, sync_usd: f64, ratio: f64) -> Self {
            self.0
                .numbers
                .insert(t(name), numbers(sync_usd, ratio, 1_000));
            self
        }
        fn pin(mut self, name: &str) -> Self {
            self.0.pins.insert(t(name));
            self
        }
        fn blocked(mut self, name: &str) -> Self {
            self.0
                .blocked
                .insert(t(name), vec!["protected by P".into()]);
            self
        }
    }

    fn at(hours: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + HOUR * hours as u32
    }

    fn cached(tables: &[(&str, u64)]) -> BTreeMap<TableRef, SystemTime> {
        tables.iter().map(|(n, h)| (t(n), at(*h))).collect()
    }

    fn summary(changes: &[Change]) -> Vec<String> {
        changes
            .iter()
            .map(|c| match c {
                Change::Add { table, .. } => format!("+{}", table.path[2].0),
                Change::Evict { table, .. } => format!("-{}", table.path[2].0),
                Change::Skip { table, .. } => format!("~{}", table.path[2].0),
            })
            .collect()
    }

    fn run(cached_: &[(&str, u64)], p: P, now: u64) -> Vec<String> {
        summary(&decide(&cached(cached_), &p.0, at(now), 24 * HOUR, None))
    }

    #[test]
    fn a_hot_table_is_added_and_a_cached_one_that_still_pays_its_copies_stays() {
        let p = P::new(10.0).hot("A", 1.0, 3.0).warm("B", 1.0, 1.5);
        assert_eq!(run(&[("B", 0)], p, 100), ["+A"]);
    }

    #[test]
    fn a_cold_table_leaves_only_after_its_dwell() {
        let p = || P::new(10.0).cold("A", 1.0, 0.5);
        assert!(run(&[("A", 10)], p(), 33).is_empty());
        assert_eq!(run(&[("A", 10)], p(), 34), ["-A"]);
        assert_eq!(run(&[("A", 10)], P::new(10.0), 34), ["-A"]);
    }

    #[test]
    fn a_blocked_table_leaves_at_once_and_a_pinned_one_never_leaves_for_its_reads_or_the_cap() {
        let p = P::new(0.5).blocked("A").cold("B", 1.0, 0.0).pin("B");
        assert_eq!(run(&[("A", 99), ("B", 0)], p, 100), ["-A"]);
    }

    #[test]
    fn past_the_cap_the_lowest_ratio_adds_are_skipped_first_then_the_lowest_ratio_cached_tables_go()
    {
        let p = P::new(2.5)
            .warm("K", 1.0, 1.2)
            .hot("A", 1.0, 9.0)
            .hot("B", 1.0, 2.5);
        assert_eq!(run(&[("K", 99)], p, 100), ["~B", "+A"]);

        let p = P::new(1.5)
            .warm("K1", 1.0, 1.2)
            .warm("K2", 1.0, 5.0)
            .hot("A", 1.0, 9.0);
        assert_eq!(run(&[("K1", 99), ("K2", 99)], p, 100), ["~A", "-K1"]);
    }

    #[test]
    fn an_add_that_would_not_fit_the_free_disk_with_its_margin_is_skipped() {
        let mut p = P::new(10.0).hot("A", 0.0, 9.0).hot("B", 0.0, 3.0);
        p.0.numbers.get_mut(&t("A")).unwrap().bytes = 700;
        p.0.numbers.get_mut(&t("B")).unwrap().bytes = 200;
        let changes = decide(&BTreeMap::new(), &p.0, at(0), HOUR, Some(1_000));
        assert_eq!(summary(&changes), ["~B", "+A"]);
        let changes = decide(&BTreeMap::new(), &p.0, at(0), HOUR, Some(1_200));
        assert_eq!(summary(&changes), ["+A", "+B"]);
    }

    fn acct() -> SourceId {
        SourceId("acct".into())
    }

    #[tokio::test]
    async fn the_state_round_trips_through_the_store_and_refuses_a_second_writer() {
        let store = superheavy_store::MemoryStore::default();
        let (empty, tag) = CacheState::load(&store, &acct()).await.unwrap();
        assert_eq!((empty, tag), (CacheState::default(), None));
        let mut state = CacheState::default();
        let layout = Layout {
            sort: vec![Ident("ID".into())],
            index: vec![],
        };
        state.add(&t("A"), &layout, at(5));
        let mut ours = None;
        state.save(&store, &mut ours).await.unwrap();
        let (read, mut theirs) = CacheState::load(&store, &acct()).await.unwrap();
        assert_eq!(read, state);
        assert_eq!(theirs, ours);
        assert_eq!(
            read.tables(&acct()).unwrap(),
            BTreeMap::from([(t("A"), (at(5), layout))])
        );
        assert!(store.get(&ObjectPath(STATE.into())).await.is_ok());

        state.tables.clear();
        state.save(&store, &mut theirs).await.unwrap();
        let refused = state.save(&store, &mut ours).await.unwrap_err();
        assert!(refused.contains("one sync daemon per store"), "{refused}");
        let mut fresh = None;
        let refused = state.save(&store, &mut fresh).await.unwrap_err();
        assert!(refused.contains("one sync daemon per store"), "{refused}");
    }

    #[tokio::test]
    async fn an_unreadable_state_fails_naming_it() {
        let store = superheavy_store::MemoryStore::default();
        for bytes in [
            &b"{not json"[..],
            br#"{"tables":{"DB.S.A":{"added_at":"yesterday","sort_by":[],"index_on":[]}}}"#,
        ] {
            store
                .put(
                    &ObjectPath(STATE.into()),
                    bytes.to_vec(),
                    PutMode::Overwrite,
                )
                .await
                .unwrap();
            let error = CacheState::load(&store, &acct()).await.unwrap_err();
            assert!(
                error.starts_with("state/copied.json in the copy's store is unreadable"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_copied_table_snowflake_no_longer_lists_is_evicted_and_does_not_hold_back_adds() {
        let empty = Selection {
            tables: BTreeMap::new(),
            families: Vec::new(),
        };
        let mut p = P::new(10.0).hot("A", 1.0, 3.0);
        let listed = Proposal::from_selections(
            ("f".into(), "t".into()),
            4.0,
            10.0,
            &empty,
            &empty,
            &BTreeSet::from([t("GONE")]),
            &BTreeSet::from([t("GONE"), t("VIEW")]),
            &BTreeSet::new(),
            &BTreeMap::new(),
            |_| Vec::new(),
        );
        assert_eq!(listed.blocked.len(), 2, "{listed:?}");
        p.0.blocked = listed.blocked;
        p.0.pins = listed.pins;
        assert_eq!(
            run(&[("GONE", 99), ("VIEW", 99)], p, 100),
            ["-GONE", "-VIEW", "+A"]
        );
    }

    #[test]
    fn a_cached_table_the_window_did_not_read_still_counts_against_the_cap() {
        let p = P::new(1.0).hot("A", 1.0, 9.0);
        let changes = run(&[("K", 99)], p, 100);
        assert!(
            !changes.contains(&"+A".to_string()),
            "A is added at the full cap while K is still copied: {changes:?}"
        );
    }
}
