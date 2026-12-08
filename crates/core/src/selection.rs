use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::{Ident, Ineligible, TableRef};
use serde::{Deserialize, Serialize};

const SECONDS_PER_DAY: f64 = 86_400.0;
const SECONDS_PER_HOUR: f64 = 3_600.0;
const LAYOUT_COLUMNS: usize = 3;

/// A family is picked only while the savings it unlocks are at least this many times the sync
/// cost of the tables it still needs.
pub const STOP_RATIO: f64 = 2.0;

/// Reads with one parameterised shape over one set of tables. A family moves off the source
/// only when every one of its tables is mirrored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Family {
    /// The source's key for the family, unique within one selection.
    pub id: String,
    pub tables: BTreeSet<TableRef>,
    /// Successful reads in the window.
    pub queries: u64,
    /// Credits the source billed for the family's reads over the window. Moving the family
    /// removes at most this much.
    pub credits: f64,
    pub predicates: Vec<PredicateColumn>,
    /// Why the family cannot move off the source whatever is mirrored, such as reads through
    /// a view or lineage the source did not record. An unsupported family is never scored.
    pub unsupported: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PredicateColumn {
    pub table: TableRef,
    pub column: Ident,
    /// The column is compared for equality with a constant.
    pub point_lookup: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableFacts {
    pub table: TableRef,
    pub bytes: u64,
    /// Writes the source logged on the table over the window.
    pub writes: u64,
    pub policy: Policy,
    pub ineligible: Vec<Ineligible>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Policy {
    None,
    /// Row or column policies apply to the table; each entry names one.
    Protected(Vec<String>),
    /// Row or column policies apply to the table, each entry naming one, and the latest read of
    /// them shows the mirror can hold copies that keep them: without the columns a masking or
    /// projection policy reaches and, under a row access policy, one copy per class of serve-as
    /// roles.
    Enforced(Vec<String>),
    /// The policies on the table could not be read, so it is treated as protected.
    Unreadable(String),
}

/// Tables the customer always or never mirrors. Both override the cost model; neither
/// overrides a policy or an ineligibility, and exclusion overrides inclusion.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lists {
    pub include: BTreeSet<TableRef>,
    pub exclude: BTreeSet<TableRef>,
}

/// Bounds the owner sets on a selection beyond the lists.
#[derive(Clone, Debug, PartialEq)]
pub struct Limits {
    /// A family is picked only while its ratio reaches this.
    pub stop_ratio: f64,
    /// Families are picked only while the sync credits per day of every selected table stay
    /// within this. Included tables count first, even past it.
    pub sync_credits_per_day: Option<f64>,
    /// Tables outside the configured scope. They are never selected, like excluded ones.
    pub outside: BTreeSet<TableRef>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            stop_ratio: STOP_RATIO,
            sync_credits_per_day: None,
            outside: BTreeSet::new(),
        }
    }
}

/// What one copy of a table costs. Copies keep a sync warehouse up; those that arrive while it is
/// still up share the resume it already billed.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CostModel {
    pub credit_price_usd: f64,
    pub credits_per_hour: f64,
    pub unload_bytes_per_second: f64,
    /// The least each copy bills, whatever it unloads: a resume's fixed cost shared across the
    /// copies it carries.
    pub resume_minimum_seconds: f64,
    /// How often the source is polled for changes; at most one copy starts per poll.
    pub poll_interval_seconds: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SyncEstimate {
    /// Logged writes per day, capped by how often a copy can start and finish.
    pub copies_per_day: f64,
    /// Billed seconds for one copy: the unload time, or the resume minimum if longer.
    pub billed_seconds_per_copy: f64,
    pub credits_per_copy: f64,
    pub credits_per_day: f64,
}

impl CostModel {
    pub fn sync_estimate(&self, bytes: u64, writes_per_day: f64) -> SyncEstimate {
        let unload_seconds = bytes as f64 / self.unload_bytes_per_second;
        let billed_seconds_per_copy = unload_seconds.max(self.resume_minimum_seconds);
        let copies_per_day =
            writes_per_day.min(SECONDS_PER_DAY / unload_seconds.max(self.poll_interval_seconds));
        let credits_per_copy = billed_seconds_per_copy * self.credits_per_hour / SECONDS_PER_HOUR;
        SyncEstimate {
            copies_per_day,
            billed_seconds_per_copy,
            credits_per_copy,
            credits_per_day: copies_per_day * credits_per_copy,
        }
    }
}

/// Savings over sync cost, both in dollars per day.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Ratio {
    Finite(f64),
    /// There are savings and nothing more to sync for them.
    NoAddedCost,
}

impl Ratio {
    fn of(savings_usd: f64, cost_usd: f64) -> Self {
        if savings_usd <= 0.0 {
            Ratio::Finite(0.0)
        } else if cost_usd <= 0.0 {
            Ratio::NoAddedCost
        } else {
            Ratio::Finite(savings_usd / cost_usd)
        }
    }

    fn pays(self, stop_ratio: f64) -> bool {
        match self {
            Ratio::NoAddedCost => true,
            Ratio::Finite(ratio) => ratio >= stop_ratio,
        }
    }

    fn rank(self, other: Self) -> Ordering {
        match (self, other) {
            (Ratio::NoAddedCost, Ratio::NoAddedCost) => Ordering::Equal,
            (Ratio::NoAddedCost, Ratio::Finite(_)) => Ordering::Greater,
            (Ratio::Finite(_), Ratio::NoAddedCost) => Ordering::Less,
            (Ratio::Finite(a), Ratio::Finite(b)) => a.total_cmp(&b),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Block {
    Excluded,
    OutsideScope,
    Policy(Policy),
    Ineligible(Vec<Ineligible>),
    /// A family reads the table but the source did not list it.
    Unlisted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selected {
    Included,
    /// Selected for the family with this id.
    ForFamily(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    Selected(Selected),
    NotSelected,
    Blocked(Vec<Block>),
}

/// The physical layout a mirrored table gets, chosen from the predicates of the families that
/// read it, weighted by their credits and then by their query counts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Layout {
    pub sort_by: Vec<Ident>,
    pub index_on: Vec<Ident>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableChoice {
    pub decision: Decision,
    /// Ids of the families that read the table.
    pub families: Vec<String>,
    /// The table's even share of the credits of each family that reads it and is not blocked.
    pub removed_credits_per_day: f64,
    /// `None` for a table the source did not list.
    pub sync: Option<SyncEstimate>,
    /// `removed_credits_per_day` over the table's own sync cost.
    pub ratio: Option<Ratio>,
    pub layout: Layout,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FamilyDecision {
    /// Picked as the `order`-th family; picking it added this much sync cost.
    Picked {
        order: usize,
        ratio: Ratio,
        added_sync_credits_per_day: f64,
    },
    /// Not worth the tables it still needs, judged against the final selection.
    BelowRatio {
        ratio: Ratio,
        remaining_sync_credits_per_day: f64,
    },
    /// Worth the tables it still needs, but syncing them would pass the sync budget.
    OverBudget {
        ratio: Ratio,
        remaining_sync_credits_per_day: f64,
    },
    /// These tables can never be selected.
    Blocked { tables: Vec<TableRef> },
    /// The family cannot move off the source, for these reasons.
    Unsupported { reasons: Vec<String> },
}

#[derive(Clone, Debug, PartialEq)]
pub struct FamilyChoice {
    pub id: String,
    pub tables: BTreeSet<TableRef>,
    pub queries: u64,
    pub credits_per_day: f64,
    pub decision: FamilyDecision,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Selection {
    pub tables: BTreeMap<TableRef, TableChoice>,
    pub families: Vec<FamilyChoice>,
}

/// Picks the tables to mirror from the families observed over `window_days`.
///
/// Families are picked greedily by the dollars of credits they remove per day over the dollars
/// per day of syncing the tables they still need, and picking stops when no family reaches
/// [`STOP_RATIO`]. A family is picked whole, with all its tables. Included tables are
/// selected first. Blocked tables are never selected, and neither is any family that reads one.
pub fn select(
    families: &[Family],
    facts: &[TableFacts],
    lists: &Lists,
    model: &CostModel,
    window_days: f64,
) -> Selection {
    select_within(
        families,
        facts,
        lists,
        model,
        window_days,
        &Limits::default(),
    )
}

/// As [`select`], stopping at `limits.stop_ratio` instead of [`STOP_RATIO`], skipping a family
/// whose remaining sync cost would pass `limits.sync_credits_per_day` for the next best one, and
/// blocking the tables in `limits.outside`.
pub fn select_within(
    families: &[Family],
    facts: &[TableFacts],
    lists: &Lists,
    model: &CostModel,
    window_days: f64,
    limits: &Limits,
) -> Selection {
    let facts: BTreeMap<&TableRef, &TableFacts> = facts.iter().map(|f| (&f.table, f)).collect();
    let tables: BTreeSet<&TableRef> = families
        .iter()
        .flat_map(|f| &f.tables)
        .chain(facts.keys().copied())
        .chain(&lists.include)
        .collect();
    let blocks: BTreeMap<&TableRef, Vec<Block>> = tables
        .iter()
        .map(|&table| {
            (
                table,
                blocks(table, facts.get(table).copied(), lists, limits),
            )
        })
        .collect();
    let is_blocked = |table: &TableRef| !blocks[table].is_empty();
    let sync: BTreeMap<&TableRef, SyncEstimate> = facts
        .iter()
        .map(|(&table, f)| {
            (
                table,
                model.sync_estimate(f.bytes, f.writes as f64 / window_days),
            )
        })
        .collect();
    let sync_credits = |table: &TableRef| sync.get(table).map_or(0.0, |s| s.credits_per_day);
    let credits_per_day = |family: &Family| family.credits / window_days;
    let remaining_cost = |family: &Family, selected: &BTreeMap<&TableRef, Selected>| {
        family
            .tables
            .iter()
            .filter(|table| !selected.contains_key(table))
            .map(sync_credits)
            .fold(0.0, |total, x| total + x)
    };
    let ratio_of = |family: &Family, selected: &BTreeMap<&TableRef, Selected>| {
        Ratio::of(
            credits_per_day(family) * model.credit_price_usd,
            remaining_cost(family, selected) * model.credit_price_usd,
        )
    };

    let mut selected: BTreeMap<&TableRef, Selected> = lists
        .include
        .iter()
        .filter(|table| !is_blocked(table))
        .map(|table| (table, Selected::Included))
        .collect();
    let is_open = |f: &Family| f.unsupported.is_empty() && !f.tables.iter().any(is_blocked);
    let open: Vec<&Family> = families.iter().filter(|f| is_open(f)).collect();
    let mut picked: BTreeMap<&str, (usize, Ratio, f64)> = BTreeMap::new();
    let mut over_budget: BTreeSet<&str> = BTreeSet::new();
    let mut spent: f64 = selected
        .keys()
        .map(|table| sync_credits(table))
        .fold(0.0, |total, x| total + x);
    loop {
        let best = open
            .iter()
            .filter(|f| !picked.contains_key(f.id.as_str()) && !over_budget.contains(f.id.as_str()))
            .map(|&f| (f, ratio_of(f, &selected)))
            .max_by(|(a, ra), (b, rb)| {
                ra.rank(*rb)
                    .then(credits_per_day(a).total_cmp(&credits_per_day(b)))
                    .then(b.id.cmp(&a.id))
            });
        let Some((family, ratio)) = best.filter(|(_, ratio)| ratio.pays(limits.stop_ratio)) else {
            break;
        };
        let added = remaining_cost(family, &selected);
        if limits
            .sync_credits_per_day
            .is_some_and(|budget| added > 0.0 && spent + added > budget)
        {
            over_budget.insert(&family.id);
            continue;
        }
        spent += added;
        over_budget.clear();
        for table in &family.tables {
            selected
                .entry(table)
                .or_insert_with(|| Selected::ForFamily(family.id.clone()));
        }
        picked.insert(&family.id, (picked.len() + 1, ratio, added));
    }

    let family_choices = families
        .iter()
        .map(|family| {
            let decision = if let Some(&(order, ratio, added)) = picked.get(family.id.as_str()) {
                FamilyDecision::Picked {
                    order,
                    ratio,
                    added_sync_credits_per_day: added,
                }
            } else if over_budget.contains(family.id.as_str())
                && ratio_of(family, &selected).pays(limits.stop_ratio)
            {
                FamilyDecision::OverBudget {
                    ratio: ratio_of(family, &selected),
                    remaining_sync_credits_per_day: remaining_cost(family, &selected),
                }
            } else if !family.unsupported.is_empty() {
                FamilyDecision::Unsupported {
                    reasons: family.unsupported.clone(),
                }
            } else if family.tables.iter().any(is_blocked) {
                FamilyDecision::Blocked {
                    tables: family
                        .tables
                        .iter()
                        .filter(|t| is_blocked(t))
                        .cloned()
                        .collect(),
                }
            } else {
                FamilyDecision::BelowRatio {
                    ratio: ratio_of(family, &selected),
                    remaining_sync_credits_per_day: remaining_cost(family, &selected),
                }
            };
            FamilyChoice {
                id: family.id.clone(),
                tables: family.tables.clone(),
                queries: family.queries,
                credits_per_day: credits_per_day(family),
                decision,
            }
        })
        .collect();

    let table_choices = tables
        .iter()
        .map(|&table| {
            let reading: Vec<&Family> = families
                .iter()
                .filter(|f| f.tables.contains(table))
                .collect();
            let removed_credits_per_day = reading
                .iter()
                .filter(|f| is_open(f))
                .map(|f| credits_per_day(f) / f.tables.len() as f64)
                .fold(0.0, |total, x| total + x);
            let estimate = sync.get(table).copied();
            let decision = if is_blocked(table) {
                Decision::Blocked(blocks[table].clone())
            } else if let Some(reason) = selected.get(table) {
                Decision::Selected(reason.clone())
            } else {
                Decision::NotSelected
            };
            let choice = TableChoice {
                decision,
                families: reading.iter().map(|f| f.id.clone()).collect(),
                removed_credits_per_day,
                sync: estimate,
                ratio: estimate.map(|s| {
                    Ratio::of(
                        removed_credits_per_day * model.credit_price_usd,
                        s.credits_per_day * model.credit_price_usd,
                    )
                }),
                layout: layout(table, &reading, window_days),
            };
            (table.clone(), choice)
        })
        .collect();

    Selection {
        tables: table_choices,
        families: family_choices,
    }
}

fn blocks(
    table: &TableRef,
    facts: Option<&TableFacts>,
    lists: &Lists,
    limits: &Limits,
) -> Vec<Block> {
    if limits.outside.contains(table) {
        return vec![Block::OutsideScope];
    }
    let mut blocks = Vec::new();
    if lists.exclude.contains(table) {
        blocks.push(Block::Excluded);
    }
    let Some(facts) = facts else {
        blocks.push(Block::Unlisted);
        return blocks;
    };
    if !matches!(facts.policy, Policy::None | Policy::Enforced(_)) {
        blocks.push(Block::Policy(facts.policy.clone()));
    }
    if !facts.ineligible.is_empty() {
        blocks.push(Block::Ineligible(facts.ineligible.clone()));
    }
    blocks
}

fn layout(table: &TableRef, families: &[&Family], window_days: f64) -> Layout {
    let mut filters: BTreeMap<&Ident, (f64, u64)> = BTreeMap::new();
    let mut lookups: BTreeMap<&Ident, (f64, u64)> = BTreeMap::new();
    for family in families {
        let weight = (family.credits / window_days, family.queries);
        let columns: BTreeSet<(&Ident, bool)> = family
            .predicates
            .iter()
            .filter(|p| &p.table == table)
            .map(|p| (&p.column, p.point_lookup))
            .collect();
        let filtered: BTreeSet<&Ident> = columns.iter().map(|(c, _)| *c).collect();
        for column in filtered {
            add(filters.entry(column).or_default(), weight);
        }
        for (column, point_lookup) in columns {
            if point_lookup {
                add(lookups.entry(column).or_default(), weight);
            }
        }
    }
    Layout {
        sort_by: top(filters),
        index_on: top(lookups),
    }
}

fn add(total: &mut (f64, u64), weight: (f64, u64)) {
    total.0 += weight.0;
    total.1 += weight.1;
}

fn top(weights: BTreeMap<&Ident, (f64, u64)>) -> Vec<Ident> {
    let mut ranked: Vec<_> = weights.into_iter().collect();
    ranked.sort_by(|(a, (ca, qa)), (b, (cb, qb))| cb.total_cmp(ca).then(qb.cmp(qa)).then(a.cmp(b)));
    ranked
        .into_iter()
        .take(LAYOUT_COLUMNS)
        .map(|(column, _)| column.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SourceId;

    const GB: u64 = 1_000_000_000;

    fn t(name: &str) -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: vec![Ident("DB".into()), Ident("S".into()), Ident(name.into())],
        }
    }

    fn family(id: &str, tables: &[&str], credits: f64) -> Family {
        Family {
            id: id.into(),
            tables: tables.iter().map(|n| t(n)).collect(),
            queries: 10,
            credits,
            predicates: Vec::new(),
            unsupported: Vec::new(),
        }
    }

    fn facts(name: &str, bytes: u64, writes: u64) -> TableFacts {
        TableFacts {
            table: t(name),
            bytes,
            writes,
            policy: Policy::None,
            ineligible: Vec::new(),
        }
    }

    fn model() -> CostModel {
        CostModel {
            credit_price_usd: 3.0,
            credits_per_hour: 1.0,
            unload_bytes_per_second: 22e9 / 60.0,
            resume_minimum_seconds: 60.0,
            poll_interval_seconds: 20.0,
        }
    }

    fn decision<'a>(selection: &'a Selection, id: &str) -> &'a FamilyDecision {
        &selection
            .families
            .iter()
            .find(|f| f.id == id)
            .expect("family")
            .decision
    }

    fn approx(a: f64, b: f64) {
        assert!((a - b).abs() < 1e-9, "{a} != {b}");
    }

    fn finite(ratio: &Ratio) -> f64 {
        match ratio {
            Ratio::Finite(r) => *r,
            Ratio::NoAddedCost => panic!("no added cost"),
        }
    }

    #[test]
    fn a_copy_shorter_than_the_resume_minimum_bills_the_minimum() {
        let estimate = model().sync_estimate(GB, 24.0);
        approx(estimate.billed_seconds_per_copy, 60.0);
        approx(estimate.copies_per_day, 24.0);
        approx(estimate.credits_per_copy, 60.0 / 3600.0);
        approx(estimate.credits_per_day, 0.4);
    }

    #[test]
    fn a_long_copy_bills_its_unload_time() {
        let estimate = model().sync_estimate(110 * GB, 1.0);
        approx(estimate.billed_seconds_per_copy, 300.0);
        approx(estimate.credits_per_day, 300.0 / 3600.0);
    }

    #[test]
    fn copies_never_outrun_the_poll_interval_or_the_copy_itself() {
        approx(model().sync_estimate(GB, 100_000.0).copies_per_day, 4_320.0);
        let long = model().sync_estimate(110 * GB, 1_000.0);
        approx(long.copies_per_day, 288.0);
        approx(long.credits_per_day, 24.0);
    }

    #[test]
    fn a_table_nobody_writes_costs_nothing_to_keep() {
        approx(model().sync_estimate(500 * GB, 0.0).credits_per_day, 0.0);
    }

    #[test]
    fn a_join_is_picked_with_its_whole_table_bundle() {
        let families = [family("join", &["A", "B"], 7.0 * 2.0)];
        let tables = [facts("A", GB, 24 * 7), facts("B", GB, 24 * 7)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        let FamilyDecision::Picked {
            order,
            ratio,
            added_sync_credits_per_day,
        } = decision(&selection, "join")
        else {
            panic!("{selection:#?}");
        };
        assert_eq!(*order, 1);
        approx(*added_sync_credits_per_day, 0.8);
        approx(finite(ratio), 2.5);
        for name in ["A", "B"] {
            let table = &selection.tables[&t(name)];
            assert_eq!(
                table.decision,
                Decision::Selected(Selected::ForFamily("join".into()))
            );
            approx(table.removed_credits_per_day, 1.0);
        }
    }

    #[test]
    fn picking_stops_below_a_ratio_of_two() {
        let families = [
            family("pays", &["A"], 7.0 * 0.8),
            family("short", &["B"], 7.0 * 0.79),
        ];
        let tables = [facts("A", GB, 24 * 7), facts("B", GB, 24 * 7)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        let FamilyDecision::Picked { ratio, .. } = decision(&selection, "pays") else {
            panic!("{selection:#?}");
        };
        approx(finite(ratio), 2.0);
        let FamilyDecision::BelowRatio {
            ratio,
            remaining_sync_credits_per_day,
        } = decision(&selection, "short")
        else {
            panic!("{selection:#?}");
        };
        approx(finite(ratio), 1.975);
        approx(*remaining_sync_credits_per_day, 0.4);
        assert_eq!(selection.tables[&t("B")].decision, Decision::NotSelected);
    }

    #[test]
    fn a_lower_stop_ratio_keeps_families_the_default_drops() {
        let families = [
            family("pays", &["A"], 7.0 * 0.8),
            family("short", &["B"], 7.0 * 0.79),
            family("idle", &["C"], 7.0 * 0.39),
        ];
        let tables = [
            facts("A", GB, 24 * 7),
            facts("B", GB, 24 * 7),
            facts("C", GB, 24 * 7),
        ];
        let limits = Limits {
            stop_ratio: 1.0,
            ..Limits::default()
        };
        let selection = select_within(
            &families,
            &tables,
            &Lists::default(),
            &model(),
            7.0,
            &limits,
        );
        assert!(matches!(
            decision(&selection, "short"),
            FamilyDecision::Picked { order: 2, .. }
        ));
        assert!(matches!(
            decision(&selection, "idle"),
            FamilyDecision::BelowRatio { .. }
        ));
        assert_eq!(selection.tables[&t("C")].decision, Decision::NotSelected);
    }

    #[test]
    fn families_past_the_budget_are_skipped_for_cheaper_ones_and_included_tables_count_first() {
        let families = [
            family("best", &["A"], 7.0 * 2.0),
            family("next", &["B"], 7.0 * 1.6),
            family("third", &["C"], 7.0 * 1.0),
            family("big", &["L"], 7.0 * 100.0),
        ];
        let tables = [
            facts("A", GB, 24 * 7),
            facts("B", GB, 24 * 7),
            facts("C", GB, 24 * 7),
            facts("D", GB, 24 * 7),
            facts("L", 110 * GB, 1_000 * 7),
        ];
        let limits = Limits {
            sync_credits_per_day: Some(0.8),
            ..Limits::default()
        };
        let selection = select_within(
            &families,
            &tables,
            &Lists::default(),
            &model(),
            7.0,
            &limits,
        );
        assert!(matches!(
            decision(&selection, "best"),
            FamilyDecision::Picked { order: 1, .. }
        ));
        assert!(matches!(
            decision(&selection, "next"),
            FamilyDecision::Picked { order: 2, .. }
        ));
        let FamilyDecision::OverBudget {
            remaining_sync_credits_per_day,
            ..
        } = decision(&selection, "third")
        else {
            panic!("{selection:#?}");
        };
        approx(*remaining_sync_credits_per_day, 0.4);
        assert!(matches!(
            decision(&selection, "big"),
            FamilyDecision::OverBudget { .. }
        ));
        assert_eq!(selection.tables[&t("C")].decision, Decision::NotSelected);
        assert_eq!(selection.tables[&t("L")].decision, Decision::NotSelected);

        let lists = Lists {
            include: [t("D")].into(),
            exclude: BTreeSet::new(),
        };
        let selection = select_within(&families, &tables, &lists, &model(), 7.0, &limits);
        assert!(matches!(
            decision(&selection, "best"),
            FamilyDecision::Picked { order: 1, .. }
        ));
        assert!(matches!(
            decision(&selection, "next"),
            FamilyDecision::OverBudget { .. }
        ));
    }

    #[test]
    fn tables_outside_the_scope_block_their_families() {
        let families = [family("reads_a", &["A"], 7.0 * 100.0)];
        let tables = [facts("A", GB, 24 * 7)];
        let limits = Limits {
            outside: [t("A")].into(),
            ..Limits::default()
        };
        let lists = Lists {
            include: [t("A")].into(),
            exclude: BTreeSet::new(),
        };
        let selection = select_within(&families, &tables, &lists, &model(), 7.0, &limits);
        assert_eq!(
            selection.tables[&t("A")].decision,
            Decision::Blocked(vec![Block::OutsideScope])
        );
        assert!(matches!(
            decision(&selection, "reads_a"),
            FamilyDecision::Blocked { .. }
        ));
    }

    #[test]
    fn a_family_whose_tables_are_already_selected_comes_free() {
        let families = [
            family("big", &["A", "B"], 7.0 * 2.0),
            family("small", &["B"], 7.0 * 0.01),
            family("worthless", &["A"], 0.0),
        ];
        let tables = [facts("A", GB, 24 * 7), facts("B", GB, 24 * 7)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        assert!(matches!(
            decision(&selection, "big"),
            FamilyDecision::Picked { order: 1, .. }
        ));
        assert_eq!(
            *decision(&selection, "small"),
            FamilyDecision::Picked {
                order: 2,
                ratio: Ratio::NoAddedCost,
                added_sync_credits_per_day: 0.0,
            }
        );
        assert_eq!(
            *decision(&selection, "worthless"),
            FamilyDecision::BelowRatio {
                ratio: Ratio::Finite(0.0),
                remaining_sync_credits_per_day: 0.0,
            }
        );
    }

    #[test]
    fn the_greedy_order_follows_the_ratio_not_the_savings() {
        let families = [
            family("dear", &["L"], 7.0 * 50.0),
            family("cheap", &["S"], 7.0 * 0.9),
        ];
        let tables = [facts("S", GB, 24 * 7), facts("L", 110 * GB, 1_000 * 7)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        let FamilyDecision::Picked { order, ratio, .. } = decision(&selection, "cheap") else {
            panic!("{selection:#?}");
        };
        assert_eq!(*order, 1);
        approx(finite(ratio), 2.25);
        let FamilyDecision::Picked { order, ratio, .. } = decision(&selection, "dear") else {
            panic!("{selection:#?}");
        };
        assert_eq!(*order, 2);
        approx(finite(ratio), 50.0 / 24.0);
    }

    #[test]
    fn lists_win_over_the_cost_model_and_exclusion_wins_over_inclusion() {
        let families = [
            family("valuable", &["A"], 7.0 * 100.0),
            family("idle", &["B"], 0.0),
        ];
        let tables = [
            facts("A", GB, 24 * 7),
            facts("B", GB, 24 * 7),
            facts("C", GB, 0),
        ];
        let lists = Lists {
            include: [t("B"), t("C")].into(),
            exclude: [t("A"), t("C")].into(),
        };
        let selection = select(&families, &tables, &lists, &model(), 7.0);
        assert_eq!(
            selection.tables[&t("A")].decision,
            Decision::Blocked(vec![Block::Excluded])
        );
        assert_eq!(
            *decision(&selection, "valuable"),
            FamilyDecision::Blocked {
                tables: vec![t("A")]
            }
        );
        assert_eq!(
            selection.tables[&t("B")].decision,
            Decision::Selected(Selected::Included)
        );
        assert_eq!(
            selection.tables[&t("C")].decision,
            Decision::Blocked(vec![Block::Excluded])
        );
    }

    #[test]
    fn protected_unreadable_ineligible_and_unlisted_tables_are_never_selected() {
        let families = [
            family("masked", &["P"], 700.0),
            family("unknown", &["U"], 700.0),
            family("hybrid", &["I"], 700.0),
            family("dropped", &["D"], 700.0),
        ];
        let ineligible = vec![Ineligible::UnsupportedObject {
            kind: "hybrid table".into(),
        }];
        let tables = [
            TableFacts {
                policy: Policy::Protected(vec!["masking policy MP".into()]),
                ..facts("P", GB, 0)
            },
            TableFacts {
                policy: Policy::Unreadable("not authorized".into()),
                ..facts("U", GB, 0)
            },
            TableFacts {
                ineligible: ineligible.clone(),
                ..facts("I", GB, 0)
            },
        ];
        let lists = Lists {
            include: [t("P"), t("U"), t("I"), t("D")].into(),
            exclude: BTreeSet::new(),
        };
        let selection = select(&families, &tables, &lists, &model(), 7.0);
        for (name, block) in [
            (
                "P",
                Block::Policy(Policy::Protected(vec!["masking policy MP".into()])),
            ),
            (
                "U",
                Block::Policy(Policy::Unreadable("not authorized".into())),
            ),
            ("I", Block::Ineligible(ineligible)),
            ("D", Block::Unlisted),
        ] {
            assert_eq!(
                selection.tables[&t(name)].decision,
                Decision::Blocked(vec![block]),
                "{name}"
            );
        }
        assert!(
            selection
                .families
                .iter()
                .all(|f| matches!(f.decision, FamilyDecision::Blocked { .. }))
        );
        assert_eq!(selection.tables[&t("D")].sync, None);
        assert_eq!(
            selection.tables[&t("P")].removed_credits_per_day.to_bits(),
            0.0f64.to_bits()
        );
    }

    #[test]
    fn a_table_whose_policies_the_mirror_enforces_is_selected_like_an_unprotected_one() {
        let families = [
            family("masked", &["E"], 700.0),
            family("plain", &["N"], 700.0),
        ];
        let tables = [
            TableFacts {
                policy: Policy::Enforced(vec![
                    "masking policy MP".into(),
                    "row access policy RAP".into(),
                ]),
                ..facts("E", GB, 0)
            },
            facts("N", GB, 0),
        ];
        let lists = Lists {
            include: [t("E")].into(),
            exclude: BTreeSet::new(),
        };
        let selection = select(&families, &tables, &lists, &model(), 7.0);
        assert_eq!(
            selection.tables[&t("E")].decision,
            Decision::Selected(Selected::Included)
        );
        assert_eq!(
            selection.tables[&t("E")].removed_credits_per_day.to_bits(),
            selection.tables[&t("N")].removed_credits_per_day.to_bits()
        );
    }

    #[test]
    fn an_unsupported_family_is_never_scored_and_saves_nothing() {
        let families = [
            Family {
                unsupported: vec!["reads View DB.S.V directly".into()],
                ..family("through a view", &["A"], 7.0 * 100.0)
            },
            family("direct", &["A"], 7.0 * 0.1),
        ];
        let tables = [facts("A", GB, 24 * 7)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        assert_eq!(
            *decision(&selection, "through a view"),
            FamilyDecision::Unsupported {
                reasons: vec!["reads View DB.S.V directly".into()]
            }
        );
        let a = &selection.tables[&t("A")];
        assert_eq!(a.decision, Decision::NotSelected);
        approx(a.removed_credits_per_day, 0.1);
        approx(finite(a.ratio.as_ref().expect("ratio")), 0.25);
    }

    #[test]
    fn a_table_ratio_reads_its_share_of_every_open_family() {
        let families = [
            family("one", &["A"], 7.0 * 0.6),
            family("two", &["A", "B"], 7.0 * 0.4),
        ];
        let tables = [facts("A", GB, 24 * 7), facts("B", GB, 0)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 7.0);
        let a = &selection.tables[&t("A")];
        approx(a.removed_credits_per_day, 0.8);
        approx(finite(a.ratio.as_ref().expect("ratio")), 2.0);
        assert_eq!(a.families, ["one", "two"]);
        assert_eq!(selection.tables[&t("B")].ratio, Some(Ratio::NoAddedCost));
    }

    #[test]
    fn layout_ranks_columns_by_the_credits_of_the_families_that_filter_on_them() {
        let p = |table: &str, column: &str, point_lookup: bool| PredicateColumn {
            table: t(table),
            column: Ident(column.into()),
            point_lookup,
        };
        let families = [
            Family {
                predicates: vec![
                    p("A", "DAY", false),
                    p("A", "REGION", true),
                    p("B", "ID", true),
                ],
                ..family("ranges", &["A", "B"], 5.0)
            },
            Family {
                predicates: vec![p("A", "ID", true), p("A", "REGION", true)],
                ..family("lookups", &["A"], 3.0)
            },
            Family {
                queries: 50,
                predicates: vec![
                    p("A", "STATUS", false),
                    p("A", "SKU", true),
                    p("A", "ID", false),
                ],
                ..family("free", &["A"], 0.0)
            },
        ];
        let tables = [facts("A", GB, 0), facts("B", GB, 0)];
        let selection = select(&families, &tables, &Lists::default(), &model(), 1.0);
        let names = |v: &[Ident]| v.iter().map(|i| i.0.clone()).collect::<Vec<_>>();
        let a = &selection.tables[&t("A")].layout;
        assert_eq!(names(&a.sort_by), ["REGION", "DAY", "ID"]);
        assert_eq!(names(&a.index_on), ["REGION", "ID", "SKU"]);
        assert_eq!(names(&selection.tables[&t("B")].layout.index_on), ["ID"]);
    }
}
