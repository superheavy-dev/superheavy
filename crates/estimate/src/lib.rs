//! The savings estimate: what Superheavy would take off a Snowflake bill, priced from the
//! account's own usage logs.
//!
//! Everything here is a pure function of what the logs report; the binary reads them and
//! prints the result.

use std::collections::{BTreeMap, BTreeSet};

use jiff::Timestamp;
use jiff::tz::TimeZone;
use superheavy_core::TableRef;
use superheavy_core::rightsizing::{self, Assessment};
use superheavy_core::selection::{
    CostModel, FamilyChoice, FamilyDecision, Policy, STOP_RATIO, Selection, TableFacts, select,
};
use superheavy_snowflake::account_usage::{
    DayCredits, Exclusion, Lookback, Metering, ReadFamily, Workload,
};

pub mod cli;
pub mod connection;
pub mod html;
pub mod report;
pub mod telemetry;

pub const DAYS_PER_MONTH: f64 = 365.25 / 12.0;
pub const HOURS_PER_MONTH: f64 = 730.0;

/// The on-demand Enterprise credit price in AWS us-east-1
/// (https://www.snowflake.com/en/pricing-options/, accessed 2026-12-03).
pub const LIST_CREDIT_PRICE_USD: f64 = 3.0;

/// Sync runs full copies on a dedicated X-Small warehouse, which bills one credit an hour.
pub const SYNC_CREDITS_PER_HOUR: f64 = 1.0;
/// Unload throughput of one copy in table bytes a minute, measured on TPCH SF10 through a
/// storage integration on an X-Small warehouse: 11.1 and 11.9 GB/min on LINEITEM, 9.1 and 10.3
/// on ORDERS. The same copies wrote 1.4 times as many bytes a minute as they read, so a rate
/// taken from the Parquet they produce would understate the copy.
pub const UNLOAD_BYTES_PER_MINUTE: f64 = 11e9;
/// How long the sync warehouse stays up after its last statement. Snowflake checks for
/// suspension about every 30 seconds, so a resume bills this tail whether or not more work is
/// waiting, and work that arrives inside it costs no second resume.
pub const AUTO_SUSPEND_SECONDS: f64 = 60.0;
/// The daemon's own work a copy brings while the warehouse waits: writing Parquet locally,
/// verifying the objects and reading the copy's metadata. Fitted at 10.4 s a copy over the 25
/// resume cycles of a measured churn run.
pub const COPY_IDLE_SECONDS: f64 = 10.4;
/// Copies that share one resume when a job writes the mirrored tables together: the mean
/// occupancy of a resume in the same measured run (7.8 copies over 11 churning tables, one resume
/// carrying eleven). A cap on what the estimate will assume, not a limit of the warehouse.
pub const COPIES_PER_CYCLE: usize = 8;
/// How often Superheavy polls a mirrored table for changes.
pub const POLL_INTERVAL_SECONDS: f64 = 60.0;
/// How often the sync daemon lists the account's tables to find renamed or replaced ones.
pub const CENSUS_INTERVAL_SECONDS: f64 = 600.0;

/// Cloud-services credits per statement the sync daemon runs, estimated from the query history
/// of one 26-minute daemon run on an Enterprise trial account. Snowflake bills cloud services
/// per statement by the metadata it reads, so these vary with account size.
///
/// One poll of the first schema: its SHOW statements and the batched change-token read.
pub const POLL_CREDITS: f64 = 9.1e-5;
/// Each further schema a poll lists: four SHOW statements.
pub const POLL_CREDITS_PER_EXTRA_SCHEMA: f64 = 6.4e-5;
/// Each mirrored table's change token in a poll.
pub const POLL_CREDITS_PER_TABLE: f64 = 5.4e-7;
/// One census: the account's table, schema and database history listings.
pub const CENSUS_CREDITS: f64 = 4.3e-4;
/// The metadata reads around one copy: two sibling censuses and two reads that bracket it.
pub const COPY_METADATA_CREDITS: f64 = 7.4e-4;
/// Snowflake bills cloud services only above this share of the day's warehouse compute.
pub const CLOUD_SERVICES_ALLOWANCE: f64 = 0.10;

/// The largest mirror hot set the priced sizing tiers cover.
pub const MAX_HOT_SET_BYTES: u64 = 500_000_000_000;

const SECONDS_PER_DAY: f64 = 86_400.0;

/// AWS us-east-1 on-demand list prices (AWS Price List, read 2026-12-03).
pub const NLB_USD_PER_HOUR: f64 = 0.0225;
pub const S3_USD_PER_GB_MONTH: f64 = 0.023;

/// A worker sizing tier: two instances for availability behind a load balancer.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Tier {
    pub name: &'static str,
    pub instance: &'static str,
    pub instance_usd_per_hour: f64,
    pub max_hot_set_bytes: u64,
}

pub const TIERS: [Tier; 2] = [
    Tier {
        name: "up to 100 GB",
        instance: "c8gd.xlarge",
        instance_usd_per_hour: 0.196,
        max_hot_set_bytes: 100_000_000_000,
    },
    Tier {
        name: "100 to 500 GB",
        instance: "m7gd.2xlarge",
        instance_usd_per_hour: 0.427,
        max_hot_set_bytes: MAX_HOT_SET_BYTES,
    },
];

impl Tier {
    pub fn usd_per_month(&self, hot_set_bytes: u64) -> f64 {
        (2.0 * self.instance_usd_per_hour + NLB_USD_PER_HOUR) * HOURS_PER_MONTH
            + hot_set_bytes as f64 / 1e9 * S3_USD_PER_GB_MONTH
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CreditPrice {
    pub usd: f64,
    /// The list price was assumed because none was given.
    pub assumed: bool,
}

/// A prepaid capacity commitment.
#[derive(Clone, Debug, PartialEq)]
pub struct Commitment {
    pub annual_usd: f64,
    pub end: String,
    pub months_left: f64,
}

/// Why a read's spend is or is not counted as servable, in the order the rules apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Share {
    /// It touches a table or data under a row or column policy.
    Policy,
    /// It reads a view or another object that is not a base table, or has no lineage.
    NotBaseTable,
    /// It uses a construct outside the conservative allowlist.
    Construct,
    /// It reads a table the storage metrics do not list: one in a shared database, or one
    /// dropped since.
    Unlisted,
    /// Eligible, but its tables would push the mirror past the largest priced tier.
    TooLarge,
    /// Eligible, but it removes less than twice what syncing its tables costs.
    BelowRatio,
    /// Eligible and recommended.
    Served,
}

impl Share {
    pub fn eligible(self) -> bool {
        self >= Share::TooLarge
    }
}

/// Everything the estimate reads from the account.
pub struct Inputs {
    pub lookback: Lookback,
    pub region: String,
    pub price: CreditPrice,
    pub metering: Metering,
    pub workload: Workload,
    pub families: Vec<ReadFamily>,
    pub table_bytes: BTreeMap<TableRef, u64>,
    pub table_writes: BTreeMap<TableRef, u64>,
    pub policies: BTreeMap<TableRef, Policy>,
    pub commitment: Option<Commitment>,
}

/// Which reads Superheavy would serve and what mirroring their tables costs.
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    /// Attributed compute credits of the reads in each share over the lookback.
    pub shares: BTreeMap<Share, f64>,
    /// Successful reads in each share over the lookback.
    pub queries: BTreeMap<Share, u64>,
    /// Attributed compute credits of the reads using each construct outside the allowlist.
    pub constructs: BTreeMap<String, f64>,
    /// Parameterised hashes whose every family is served.
    pub served_hashes: BTreeSet<String>,
    pub served_cloud_services: f64,
    pub tables: BTreeSet<TableRef>,
    pub hot_set_bytes: u64,
    pub tier: Option<Tier>,
    /// Credits a day to keep the mirror current: each copy bills its unload time or, if longer,
    /// its share of the resume it moved in.
    pub sync_credits_per_day: f64,
    /// Cloud-services credits a day the sync daemon spends polling, taking the census and
    /// reading metadata around copies.
    pub daemon_cloud_services_per_day: f64,
}

/// The least a copy bills beyond its own unload time: its own stretch of the daemon's work, plus
/// its share of the warehouse's auto-suspend tail across the copies that share the resume. A copy
/// bills its unload time or this floor, whichever is longer, so the smaller of the two durations
/// is the one the estimate leaves out. Eight is the model's cap on the copies a resume carries,
/// from the mean occupancy of a measured resume, not a limit of the warehouse; one resume was
/// seen carrying eleven. Zero tables share one copy.
pub fn copy_overhead_seconds(tables: usize) -> f64 {
    let sharing = tables.clamp(1, COPIES_PER_CYCLE) as f64;
    COPY_IDLE_SECONDS + AUTO_SUSPEND_SECONDS / sharing
}

/// The sync cost model for a mirror of TABLES tables, the ones the estimate would copy. A copy
/// bills its own unload time or, if longer, its share of the resume it moved in.
pub fn cost_model(price: CreditPrice, tables: usize) -> CostModel {
    CostModel {
        credit_price_usd: price.usd,
        credits_per_hour: SYNC_CREDITS_PER_HOUR,
        unload_bytes_per_second: UNLOAD_BYTES_PER_MINUTE / 60.0,
        resume_minimum_seconds: copy_overhead_seconds(tables),
        poll_interval_seconds: POLL_INTERVAL_SECONDS,
    }
}

/// What the net range's low end charges the sync cost at: every copy on its own, paying a whole
/// resume instead of sharing one. That is the most the sharing assumption can be wrong by, so the
/// low end covers a mirror whose tables are copied one at a time.
pub fn solo_resume_factor() -> f64 {
    copy_overhead_seconds(1) / copy_overhead_seconds(COPIES_PER_CYCLE)
}

/// Picks the reads to serve: families with no exclusion whose tables are listed and carry no
/// policy, picked by the table selection while they remove at least twice their sync cost,
/// until the mirror would outgrow the largest priced tier.
///
/// The copies that share a resume are the tables the plan would mirror, so the selection runs
/// again with the share its own picks imply until the mirror it prices is the mirror it picks.
/// Tables a policy blocks never enter that count. A mirror that a tier limit keeps shifting has
/// no such size, and the plan then takes the candidate with the highest net savings and prices
/// the tables it keeps at their own size.
pub fn plan(inputs: &Inputs) -> Plan {
    let tables: BTreeSet<&TableRef> = inputs
        .families
        .iter()
        .flat_map(|f| &f.family.tables)
        .collect();
    let facts: Vec<TableFacts> = tables
        .iter()
        .filter_map(|&table| {
            Some(TableFacts {
                table: table.clone(),
                bytes: *inputs.table_bytes.get(table)?,
                writes: inputs.table_writes.get(table).copied().unwrap_or(0),
                policy: inputs.policies.get(table).cloned().unwrap_or(Policy::None),
                ineligible: Vec::new(),
            })
        })
        .collect();
    let families: Vec<_> = inputs
        .families
        .iter()
        .map(|f| {
            let mut family = f.family.clone();
            family.unsupported = f.exclusions.iter().map(|e| format!("{e:?}")).collect();
            family
        })
        .collect();
    let lists = Default::default();
    let eligible = facts.iter().filter(|f| f.policy == Policy::None).count();
    let mut mirrored = eligible;
    let mut candidates: Vec<(usize, Selection)> = Vec::new();
    let mut converged = false;
    for _ in 0..=eligible {
        let model = cost_model(inputs.price, mirrored);
        let selection = select(&families, &facts, &lists, &model, inputs.lookback.days);
        let (kept, _) = fit(&selection, &inputs.table_bytes);
        let tables = mirrored_tables(&selection, &kept);
        let repeated = candidates.iter().any(|(_, s)| {
            let (earlier, _) = fit(s, &inputs.table_bytes);
            mirrored_tables(s, &earlier) == tables
        });
        converged = tables.len() == mirrored;
        candidates.push((mirrored, selection));
        mirrored = tables.len();
        if converged || repeated {
            break;
        }
    }
    let clearing = || {
        candidates
            .iter()
            .filter(|(_, s)| keeps_gate(s, inputs))
            .max_by(|a, b| net_savings(&a.1, inputs).total_cmp(&net_savings(&b.1, inputs)))
            .map(|(_, s)| s.clone())
    };
    let (selection, priced) =
        if converged && keeps_gate(&candidates[candidates.len() - 1].1, inputs) {
            (candidates.pop().map(|(_, s)| s).expect("a candidate"), true)
        } else if let Some(selection) = clearing() {
            (selection, true)
        } else {
            (
                candidates
                    .into_iter()
                    .max_by(|a, b| net_savings(&a.1, inputs).total_cmp(&net_savings(&b.1, inputs)))
                    .map(|(_, s)| s)
                    .expect("a candidate"),
                false,
            )
        };
    let (kept, too_large) = if priced {
        fit(&selection, &inputs.table_bytes)
    } else {
        (BTreeSet::new(), BTreeSet::new())
    };

    let mut shares: BTreeMap<Share, f64> = BTreeMap::new();
    let mut queries: BTreeMap<Share, u64> = BTreeMap::new();
    let mut constructs: BTreeMap<String, f64> = BTreeMap::new();
    let mut hash_served: BTreeMap<&str, bool> = BTreeMap::new();
    let mut served_cloud_services = 0.0;
    for (read, choice) in inputs.families.iter().zip(&selection.families) {
        let share = share(read, &choice.decision, &kept, &too_large, &selection);
        *shares.entry(share).or_default() += read.family.credits;
        *queries.entry(share).or_default() += read.family.queries;
        for exclusion in &read.exclusions {
            if let Exclusion::Construct(name) = exclusion {
                *constructs.entry(name.clone()).or_default() += read.family.credits;
            }
        }
        let hash = read.family.id.split('-').next().unwrap_or_default();
        let served = share == Share::Served;
        *hash_served.entry(hash).or_insert(true) &= served;
        if served {
            served_cloud_services += read.cloud_services;
        }
    }
    let tables = mirrored_tables(&selection, &kept);
    let hot_set_bytes = tables
        .iter()
        .map(|t| inputs.table_bytes.get(t).copied().unwrap_or(0))
        .sum();
    let sync_credits_per_day = sync_credits_per_day(&tables, inputs);
    let copies_per_day = tables
        .iter()
        .filter_map(|t| selection.tables.get(t)?.sync)
        .map(|s| s.copies_per_day)
        .sum::<f64>();
    let schemas = tables
        .iter()
        .map(|t| (&t.source, t.path.split_last().map(|(_, schema)| schema)))
        .collect::<BTreeSet<_>>()
        .len();
    Plan {
        daemon_cloud_services_per_day: daemon_cloud_services_per_day(
            tables.len(),
            schemas,
            copies_per_day,
        ),
        shares,
        queries,
        constructs,
        served_hashes: hash_served
            .into_iter()
            .filter(|(_, served)| *served)
            .map(|(hash, _)| hash.to_string())
            .collect(),
        served_cloud_services,
        tier: if tables.is_empty() {
            None
        } else {
            TIERS
                .iter()
                .find(|t| hot_set_bytes <= t.max_hot_set_bytes)
                .copied()
        },
        tables,
        hot_set_bytes,
        sync_credits_per_day,
    }
}

/// The tables the plan would mirror: every table of a picked family that fits in the priced tier.
fn mirrored_tables(selection: &Selection, kept: &BTreeSet<&str>) -> BTreeSet<TableRef> {
    selection
        .families
        .iter()
        .filter(|f| kept.contains(f.id.as_str()))
        .flat_map(|f| f.tables.iter().cloned())
        .collect()
}

/// Credits a day to keep TABLES current: each copy billed the least of its unload time or its
/// share of one resume across those tables.
fn sync_credits_per_day(tables: &BTreeSet<TableRef>, inputs: &Inputs) -> f64 {
    let model = cost_model(inputs.price, tables.len());
    tables
        .iter()
        .filter_map(|table| {
            let bytes = *inputs.table_bytes.get(table)?;
            let writes = inputs.table_writes.get(table).copied().unwrap_or(0) as f64;
            Some(
                model
                    .sync_estimate(bytes, writes / inputs.lookback.days)
                    .credits_per_day,
            )
        })
        .sum()
}

/// What the families a selection keeps save over the tables it keeps, in credits a day, and what
/// keeping those tables costs.
fn saved_and_paid(selection: &Selection, inputs: &Inputs) -> (f64, f64) {
    let (kept, _) = fit(selection, &inputs.table_bytes);
    let tables = mirrored_tables(selection, &kept);
    let saved: f64 = selection
        .families
        .iter()
        .filter(|f| kept.contains(f.id.as_str()))
        .map(|f| f.credits_per_day)
        .sum();
    (saved, sync_credits_per_day(&tables, inputs))
}

/// The dollars a day a selection saves net of keeping its mirror current, used to choose among
/// candidates when no mirror size prices its own picks.
fn net_savings(selection: &Selection, inputs: &Inputs) -> f64 {
    let (saved, paid) = saved_and_paid(selection, inputs);
    (saved - paid) * inputs.price.usd
}

/// Whether every family a selection keeps still saves at least twice what its own tables cost,
/// priced at the size of the mirror it keeps. `select` judged each family at the size it was
/// pricing for, so a mirror chosen at another size has to clear the same gate again, family by
/// family: a family that pays off only because another one pays better is not worth serving.
fn keeps_gate(selection: &Selection, inputs: &Inputs) -> bool {
    let (kept, _) = fit(selection, &inputs.table_bytes);
    let model = cost_model(inputs.price, mirrored_tables(selection, &kept).len());
    let mut picked: Vec<(usize, &FamilyChoice)> = selection
        .families
        .iter()
        .filter(|f| kept.contains(f.id.as_str()))
        .filter_map(|f| match f.decision {
            FamilyDecision::Picked { order, .. } => Some((order, f)),
            _ => None,
        })
        .collect();
    picked.sort_by_key(|(order, _)| *order);
    let mut priced: BTreeSet<TableRef> = BTreeSet::new();
    for (_, family) in picked {
        let cost: f64 = family
            .tables
            .iter()
            .filter(|table| !priced.contains(*table))
            .filter_map(|table| {
                let bytes = *inputs.table_bytes.get(table)?;
                let writes = inputs.table_writes.get(table).copied().unwrap_or(0) as f64;
                Some(
                    model
                        .sync_estimate(bytes, writes / inputs.lookback.days)
                        .credits_per_day,
                )
            })
            .sum();
        if cost > 0.0 && family.credits_per_day / cost < STOP_RATIO {
            return false;
        }
        priced.extend(family.tables.iter().cloned());
    }
    true
}

/// Cloud-services credits a day the sync daemon spends mirroring TABLES in SCHEMAS with
/// COPIES a day between them: a poll every [POLL_INTERVAL_SECONDS], a census every
/// [CENSUS_INTERVAL_SECONDS], and the metadata reads around each copy. Nothing when nothing
/// is mirrored.
pub fn daemon_cloud_services_per_day(tables: usize, schemas: usize, copies: f64) -> f64 {
    if tables == 0 {
        return 0.0;
    }
    let poll = POLL_CREDITS
        + schemas.saturating_sub(1) as f64 * POLL_CREDITS_PER_EXTRA_SCHEMA
        + tables as f64 * POLL_CREDITS_PER_TABLE;
    poll * SECONDS_PER_DAY / POLL_INTERVAL_SECONDS
        + CENSUS_CREDITS * SECONDS_PER_DAY / CENSUS_INTERVAL_SECONDS
        + copies * COPY_METADATA_CREDITS
}

/// The picked families that fit in [MAX_HOT_SET_BYTES], taken in the order they were picked,
/// and the picked families that do not.
fn fit<'a>(
    selection: &'a Selection,
    bytes: &BTreeMap<TableRef, u64>,
) -> (BTreeSet<&'a str>, BTreeSet<&'a str>) {
    let mut picked: Vec<(usize, &str, &BTreeSet<TableRef>)> = selection
        .families
        .iter()
        .filter_map(|f| match f.decision {
            FamilyDecision::Picked { order, .. } => Some((order, f.id.as_str(), &f.tables)),
            _ => None,
        })
        .collect();
    picked.sort();
    let mut mirrored: BTreeSet<&TableRef> = BTreeSet::new();
    let mut total = 0u64;
    let (mut kept, mut too_large) = (BTreeSet::new(), BTreeSet::new());
    for (_, id, tables) in picked {
        let added: u64 = tables
            .iter()
            .filter(|t| !mirrored.contains(t))
            .map(|t| bytes.get(t).copied().unwrap_or(0))
            .sum();
        if total + added > MAX_HOT_SET_BYTES {
            too_large.insert(id);
            continue;
        }
        total += added;
        mirrored.extend(tables);
        kept.insert(id);
    }
    (kept, too_large)
}

fn share(
    read: &ReadFamily,
    decision: &FamilyDecision,
    kept: &BTreeSet<&str>,
    too_large: &BTreeSet<&str>,
    selection: &Selection,
) -> Share {
    let id = read.family.id.as_str();
    let table_blocked = |wanted: fn(&superheavy_core::selection::Block) -> bool| {
        read.family.tables.iter().any(|t| {
            matches!(
                selection.tables.get(t).map(|c| &c.decision),
                Some(superheavy_core::selection::Decision::Blocked(blocks)) if blocks.iter().any(wanted)
            )
        })
    };
    let has = |wanted: fn(&Exclusion) -> bool| read.exclusions.iter().any(wanted);
    if has(|e| matches!(e, Exclusion::Policy))
        || table_blocked(|b| matches!(b, superheavy_core::selection::Block::Policy(_)))
    {
        Share::Policy
    } else if has(|e| matches!(e, Exclusion::NotBaseTable(_) | Exclusion::NoLineage(_))) {
        Share::NotBaseTable
    } else if has(|e| matches!(e, Exclusion::Construct(_))) {
        Share::Construct
    } else if matches!(decision, FamilyDecision::Blocked { .. }) {
        Share::Unlisted
    } else if kept.contains(id) {
        Share::Served
    } else if too_large.contains(id) {
        Share::TooLarge
    } else {
        Share::BelowRatio
    }
}

/// The current bill over the lookback, in credits, split so that the parts add up to the
/// total billed.
#[derive(Clone, Debug, PartialEq)]
pub struct Spend {
    /// Warehouse compute attributed to successful SELECTs: the dashboard and agent reads.
    pub reads: f64,
    /// Warehouse compute attributed to every other query.
    pub other_queries: f64,
    /// The difference between the attribution warehouse metering reports and the per-query
    /// attribution history: queries that straddle the window's edges, and lag between the two
    /// views. Either sign.
    pub reconciliation: f64,
    /// Compute of warehouses whose metering reports no attribution (such as adaptive
    /// warehouses), less their queries' attributed compute: not split into idle and work.
    pub not_split: f64,
    /// Warehouse compute with no query running, by Snowflake's formula: metered compute minus
    /// compute attributed to queries.
    pub idle: f64,
    /// Cloud services above the daily allowance, on UTC days the lookback covers in full.
    pub cloud_services: f64,
    /// The same on the last UTC day when the lookback covers it only in part, so its allowance
    /// is provisional.
    pub cloud_services_provisional: f64,
    /// Compute of every other service.
    pub other_services: f64,
}

impl Spend {
    pub fn total(&self) -> f64 {
        self.reads
            + self.other_queries
            + self.reconciliation
            + self.not_split
            + self.idle
            + self.cloud_services
            + self.cloud_services_provisional
            + self.other_services
    }
}

/// The last UTC day of LOOKBACK when the lookback ends during it.
pub fn partial_day(lookback: &Lookback) -> Option<&str> {
    let day = lookback.to.get(..10)?;
    let time = lookback.to.get(11..19)?;
    (time != "00:00:00").then_some(day)
}

/// One row for every UTC day LOOKBACK touches, holding the METERED credits of that day and zero
/// where Snowflake metered nothing: the sync daemon polls on those days too. METERED as given
/// when the lookback's bounds do not parse.
fn lookback_days(lookback: &Lookback, metered: &[DayCredits]) -> Vec<DayCredits> {
    let (Ok(from), Ok(to)) = (
        lookback.from.parse::<Timestamp>(),
        lookback.to.parse::<Timestamp>(),
    ) else {
        return metered.to_vec();
    };
    let mut days = Vec::new();
    let mut day = from.to_zoned_datetime(TimeZone::UTC).date();
    while let Ok(start) = day.to_zoned_datetime(TimeZone::UTC)
        && start.timestamp() < to
    {
        let name = day.to_string();
        let rows = || metered.iter().filter(|d| d.day == name);
        days.push(DayCredits {
            warehouse_compute: rows().map(|d| d.warehouse_compute).sum(),
            other_compute: rows().map(|d| d.other_compute).sum(),
            cloud_services: rows().map(|d| d.cloud_services).sum(),
            day: name.clone(),
        });
        let Ok(next) = day.tomorrow() else { break };
        day = next;
    }
    days
}

/// The most the billed cloud services of DAYS can rise when up to AVOIDED compute comes off the
/// warehouses, counted before any compute added on other days, and POLLS cloud services are
/// added each day, keeping every cloud service the served reads used. The daily allowance is 10% of each day's compute, so where the avoided
/// compute falls matters. Each day is bounded on its own, as if it alone lost min(AVOIDED, its
/// compute), and the days are summed: compute added on one day never offsets a rise on another.
pub fn cloud_services_increase_bound(days: &[DayCredits], polls: f64, avoided: f64) -> f64 {
    let avoided = avoided.max(0.0);
    days.iter()
        .map(|d| {
            billed_cloud_services(
                d.cloud_services + polls,
                d.warehouse_compute - avoided.min(d.warehouse_compute),
            ) - billed_cloud_services(d.cloud_services, d.warehouse_compute)
        })
        .sum()
}

/// Lookbacks shorter than this get a note that their monthly figures are scaled from little
/// history.
pub const SHORT_LOOKBACK_DAYS: f64 = 7.0;

/// Cloud services billed on one day: usage above [CLOUD_SERVICES_ALLOWANCE] of the day's
/// warehouse compute.
pub fn billed_cloud_services(cloud_services: f64, warehouse_compute: f64) -> f64 {
    (cloud_services - CLOUD_SERVICES_ALLOWANCE * warehouse_compute).max(0.0)
}

/// What the commitment does with the low end of the savings.
#[derive(Clone, Debug, PartialEq)]
pub struct CommitmentEffect {
    pub monthly_capacity_usd: f64,
    /// Capacity left unused each month at today's Snowflake spend and after cutover.
    pub unused_now_usd_per_month: f64,
    pub unused_after_usd_per_month: f64,
    /// Spend above the commitment each month at today's spend and after cutover.
    pub overage_now_usd_per_month: f64,
    pub overage_after_usd_per_month: f64,
    /// Until the end date: capacity freed but still paid for, and the change in cash.
    pub freed_capacity_until_end_usd: f64,
    pub cash_until_end_usd: f64,
    /// The annual capacity that covers Snowflake spend after cutover.
    pub renewal_usd: f64,
    /// Cash a year at renewal: the larger of today's commitment and spend, minus the renewal,
    /// minus a year of infrastructure.
    pub cash_per_year_at_renewal_usd: f64,
}

/// A conservative band: the low end assumes everything uncertain goes against the saving.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Range {
    pub low: f64,
    pub high: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Estimate {
    pub months_per_window: f64,
    pub spend: Spend,
    pub warehouses: Vec<Assessment>,
    /// Compute the served reads would stop billing over the lookback, at the expected suspend
    /// delay and over the range of delays.
    pub avoided_compute: f64,
    pub avoided_compute_range: Range,
    /// Billed cloud services saved over the lookback; negative when the shrinking allowance
    /// and polling cost more than the served reads saved.
    pub cloud_services_saved: f64,
    /// The most billed cloud services can rise over the lookback when the compute the served
    /// reads' removal takes off (before any it adds on other days) is placed across the days in
    /// the most adverse way: what the low end counts.
    pub cloud_services_increase_bound: f64,
    pub sync_credits_per_month: f64,
    pub infrastructure_usd_per_month: f64,
    pub commitment: Option<CommitmentEffect>,
}

impl Estimate {
    pub fn per_month(&self, credits_over_window: f64) -> f64 {
        credits_over_window * self.months_per_window
    }

    /// Snowflake credits saved a month. The low end takes the least avoided compute, counts no
    /// cloud-services saving but every cloud-services increase, and charges the sync cost as if
    /// every copy paid a resume of its own ([solo_resume_factor]). The high end takes the most
    /// avoided compute and the modelled cloud services and sync.
    pub fn snowflake_saved_credits_per_month(&self) -> Range {
        Range {
            low: self
                .per_month(self.avoided_compute_range.low - self.cloud_services_increase_bound)
                - solo_resume_factor() * self.sync_credits_per_month,
            high: self.per_month(self.avoided_compute_range.high + self.cloud_services_saved)
                - self.sync_credits_per_month,
        }
    }

    pub fn net_usd_per_month(&self, price: f64) -> Range {
        let saved = self.snowflake_saved_credits_per_month();
        Range {
            low: saved.low * price - self.infrastructure_usd_per_month,
            high: saved.high * price - self.infrastructure_usd_per_month,
        }
    }
}

/// Prices PLAN against the account's bill, with the warehouses replayed with and without the
/// served reads.
pub fn estimate(inputs: &Inputs, plan: &Plan, warehouses: &[rightsizing::Warehouse]) -> Estimate {
    let months_per_window = if inputs.lookback.days > 0.0 {
        DAYS_PER_MONTH / inputs.lookback.days
    } else {
        0.0
    };
    let warehouses: Vec<Assessment> = warehouses.iter().map(rightsizing::assess).collect();
    let by_query = &inputs.workload.attributed_by_warehouse;
    let attributed: f64 = by_query.values().sum();
    let (mut idle, mut reconciliation, mut not_split) = (0.0, 0.0, 0.0);
    for w in &inputs.metering.warehouses {
        let queries = by_query.get(&w.warehouse).copied().unwrap_or(0.0);
        match w.attributed_compute {
            Some(metered_attribution) => {
                idle += w.compute - metered_attribution;
                reconciliation += metered_attribution - queries;
            }
            None => not_split += w.compute - queries,
        }
    }
    reconciliation -= by_query
        .iter()
        .filter(|(name, _)| {
            !inputs
                .metering
                .warehouses
                .iter()
                .any(|w| &w.warehouse == *name)
        })
        .map(|(_, credits)| credits)
        .sum::<f64>();
    let reads: f64 = inputs
        .workload
        .groups
        .iter()
        .filter(|g| g.read)
        .map(|g| g.compute)
        .sum();
    let metered = &inputs.metering.days;
    let partial = partial_day(&inputs.lookback);
    let billed_on = |provisional: bool| -> f64 {
        metered
            .iter()
            .filter(|d| (partial == Some(d.day.as_str())) == provisional)
            .map(|d| billed_cloud_services(d.cloud_services, d.warehouse_compute))
            .sum()
    };
    let spend = Spend {
        reads,
        other_queries: attributed - reads,
        reconciliation,
        not_split,
        idle,
        cloud_services: billed_on(false),
        cloud_services_provisional: billed_on(true),
        other_services: metered.iter().map(|d| d.other_compute).sum(),
    };

    let days = &lookback_days(&inputs.lookback, metered);
    let cloud_services_billed: f64 = days
        .iter()
        .map(|d| billed_cloud_services(d.cloud_services, d.warehouse_compute))
        .sum();

    let avoided_compute: f64 = warehouses.iter().map(|w| w.avoided_compute).sum();
    let removed_compute_bound: f64 = warehouses.iter().map(|w| w.removed_compute_bound).sum();
    let avoided_compute_range = Range {
        low: warehouses.iter().map(|w| w.avoided_compute_low).sum(),
        high: warehouses.iter().map(|w| w.avoided_compute_high).sum(),
    };
    let warehouse_compute: f64 = days.iter().map(|d| d.warehouse_compute).sum();
    let cloud_services: f64 = days.iter().map(|d| d.cloud_services).sum();
    let compute_left = if warehouse_compute > 0.0 {
        1.0 - avoided_compute / warehouse_compute
    } else {
        1.0
    };
    let cloud_left = if cloud_services > 0.0 {
        1.0 - plan.served_cloud_services / cloud_services
    } else {
        1.0
    };
    let spread = |per_day: f64| per_day * inputs.lookback.days / days.len().max(1) as f64;
    let polls = spread(plan.daemon_cloud_services_per_day);
    let sync = spread(plan.sync_credits_per_day);
    let after: f64 = days
        .iter()
        .map(|d| {
            billed_cloud_services(
                d.cloud_services * cloud_left + polls,
                d.warehouse_compute * compute_left + sync,
            )
        })
        .sum();
    let sync_credits_per_month = plan.sync_credits_per_day * DAYS_PER_MONTH;
    let infrastructure_usd_per_month = plan
        .tier
        .map_or(0.0, |t| t.usd_per_month(plan.hot_set_bytes));
    let mut estimate = Estimate {
        months_per_window,
        spend,
        warehouses,
        avoided_compute,
        avoided_compute_range,
        cloud_services_saved: cloud_services_billed - after,
        cloud_services_increase_bound: cloud_services_increase_bound(
            days,
            polls,
            removed_compute_bound,
        ),
        sync_credits_per_month,
        infrastructure_usd_per_month,
        commitment: None,
    };
    estimate.commitment = inputs.commitment.as_ref().map(|c| {
        let price = inputs.price.usd;
        let now = estimate.per_month(estimate.spend.total()) * price;
        let after = now - estimate.snowflake_saved_credits_per_month().low * price;
        let capacity = c.annual_usd / 12.0;
        let infra = estimate.infrastructure_usd_per_month;
        let overage = |spend: f64| (spend - capacity).max(0.0);
        let unused = |spend: f64| (capacity - spend).max(0.0);
        CommitmentEffect {
            monthly_capacity_usd: capacity,
            unused_now_usd_per_month: unused(now),
            unused_after_usd_per_month: unused(after),
            overage_now_usd_per_month: overage(now),
            overage_after_usd_per_month: overage(after),
            freed_capacity_until_end_usd: (unused(after) - unused(now)) * c.months_left,
            cash_until_end_usd: (overage(now) - overage(after) - infra) * c.months_left,
            renewal_usd: after * 12.0,
            cash_per_year_at_renewal_usd: c.annual_usd.max(now * 12.0)
                - after * 12.0
                - infra * 12.0,
        }
    });
    estimate
}
