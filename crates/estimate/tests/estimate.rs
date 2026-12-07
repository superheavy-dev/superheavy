use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::rightsizing::{AutoSuspend, Billing, Stretch, Verdict, Warehouse};
use superheavy_core::selection::{Family, Policy};
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_estimate::pdf::{markdown, project};
use superheavy_estimate::report::{csv, fixed, json, rows, statements, text, usd};
use superheavy_estimate::{
    Commitment, CreditPrice, Inputs, Share, estimate, plan, solo_resume_factor,
};
use superheavy_snowflake::account_usage::{
    DayCredits, Exclusion, Lookback, Metering, QueryGroup, ReadFamily, WarehouseCredits, Workload,
};
use superheavy_snowflake::unsupported_constructs;

const SECRET: &str = "4111-1111-1111-1111";
const MONTHS: f64 = 30.4375 / 2.0;

fn t(name: &str) -> TableRef {
    TableRef {
        source: SourceId("ORG-ACCT".into()),
        path: ["DB", "S", name].map(|p| Ident(p.into())).to_vec(),
    }
}

fn family(
    id: &str,
    table: &str,
    credits: f64,
    cloud: f64,
    exclusions: Vec<Exclusion>,
) -> ReadFamily {
    ReadFamily {
        family: Family {
            id: id.into(),
            tables: BTreeSet::from([t(table)]),
            queries: 10,
            credits,
            predicates: Vec::new(),
            unsupported: Vec::new(),
        },
        cloud_services: cloud,
        exclusions,
    }
}

fn group(role: &str, read: bool, compute: f64) -> QueryGroup {
    QueryGroup {
        role: role.into(),
        user: "u".into(),
        tool: None,
        read,
        queries: 100,
        compute,
        cloud_services: 0.0,
    }
}

fn inputs(commitment: Option<Commitment>) -> Inputs {
    let secret_constructs = unsupported_constructs(&format!(
        "select rank() over (order by x) from orders where card = '{SECRET}'"
    ));
    Inputs {
        lookback: Lookback {
            from: "2026-11-01T00:00:00.000Z".into(),
            to: "2026-11-03T00:00:00.000Z".into(),
            days: 2.0,
        },
        region: "AWS_US_EAST_1".into(),
        price: CreditPrice {
            usd: 3.0,
            assumed: false,
        },
        metering: Metering {
            warehouses: vec![
                WarehouseCredits {
                    warehouse: "BI_WH".into(),
                    compute: 4.0,
                    attributed_compute: Some(2.6),
                    cloud_services: 0.3,
                },
                WarehouseCredits {
                    warehouse: "ETL_WH".into(),
                    compute: 6.0,
                    attributed_compute: Some(3.5),
                    cloud_services: 0.1,
                },
            ],
            days: vec![
                DayCredits {
                    day: "2026-11-01".into(),
                    warehouse_compute: 5.0,
                    other_compute: 0.5,
                    cloud_services: 1.0,
                },
                DayCredits {
                    day: "2026-11-02".into(),
                    warehouse_compute: 5.0,
                    other_compute: 0.5,
                    cloud_services: 0.2,
                },
            ],
        },
        workload: Workload {
            groups: vec![group("ANALYST", true, 2.0), group("ETL", false, 4.0)],
            attributed_by_warehouse: BTreeMap::from([
                ("BI_WH".into(), 2.5),
                ("ETL_WH".into(), 3.5),
            ]),
            warehouse_free_reads: 7,
            tools_visible: false,
        },
        families: vec![
            family("aaa", "ORDERS", 1.5, 0.15, Vec::new()),
            family(
                "bbb",
                "V_ORDERS",
                0.3,
                0.0,
                vec![Exclusion::NotBaseTable("view".into())],
            ),
            family(
                "ccc",
                "ORDERS",
                0.2,
                0.0,
                secret_constructs
                    .into_iter()
                    .map(Exclusion::Construct)
                    .collect(),
            ),
            family("ddd", "PII", 0.1, 0.0, Vec::new()),
        ],
        table_bytes: BTreeMap::from([(t("ORDERS"), 10_000_000_000), (t("PII"), 1_000_000_000)]),
        table_writes: BTreeMap::from([(t("ORDERS"), 2)]),
        policies: BTreeMap::from([(
            t("PII"),
            Policy::Protected(vec!["masking policy DB.S.MASK".into()]),
        )]),
        commitment,
    }
}

fn s(start: i64, end: i64, served: bool) -> Stretch {
    Stretch {
        cluster: 1,
        served,
        start_ms: start * 1000,
        end_ms: end * 1000,
        credits_per_hour: BI_RATE,
    }
}

/// The rate at which BI_WH's replay with every query bills exactly its 4 metered credits.
const BI_RATE: f64 = 4.0 * 3600.0 / 435.0;

fn warehouses() -> Vec<Warehouse> {
    vec![
        Warehouse {
            name: "BI_WH".into(),
            metered_compute: 4.0,
            attributed_compute: Some(2.5),
            auto_suspend: AutoSuspend::Seconds(60),
            billing: Billing::Uptime,
            stretches: vec![s(0, 100, false), s(1000, 1010, true), s(2000, 2100, false)],
        },
        Warehouse {
            name: "ETL_WH".into(),
            metered_compute: 6.0,
            attributed_compute: Some(3.5),
            auto_suspend: AutoSuspend::Seconds(60),
            billing: Billing::Uptime,
            stretches: vec![s(0, 3600, false)],
        },
    ]
}

fn approx(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-6, "{a} != {b}");
}

#[test]
fn reads_are_split_by_the_first_rule_that_excludes_them() {
    let plan = plan(&inputs(None));
    assert_eq!(
        plan.shares,
        BTreeMap::from([
            (Share::Policy, 0.1),
            (Share::NotBaseTable, 0.3),
            (Share::Construct, 0.2),
            (Share::Served, 1.5),
        ])
    );
    assert_eq!(plan.served_hashes, BTreeSet::from(["aaa".to_string()]));
    assert_eq!(plan.tables, BTreeSet::from([t("ORDERS")]));
    assert_eq!(plan.tier.expect("tier").instance, "c8gd.xlarge");
    let solo_resume_seconds = 60.0 + 10.4;
    approx(plan.sync_credits_per_day, solo_resume_seconds / 3600.0);
}

#[test]
fn the_price_shares_a_resume_only_across_the_tables_the_plan_mirrors() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    assert_eq!(plan.tables, BTreeSet::from([t("ORDERS")]));
    let row = rows(&inputs, &plan, &e)
        .into_iter()
        .find(|r| r.item == "sync_credits_per_day")
        .expect("sync row");
    assert!(row.formula.contains("min(tables, 8)"), "{}", row.formula);
    assert!(row.formula.contains("11 GB/min"), "{}", row.formula);
    approx(plan.sync_credits_per_day, (60.0 + 10.4) / 3600.0);
}

/// The low end of the net range has to reach a mirror whose tables are copied one at a time: eight
/// tiny tables changing hours apart pay a whole resume each, and the low end charges that much.
#[test]
fn the_low_end_covers_tables_copied_one_at_a_time() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    for n in 1..=8 {
        let name = format!("T{n}");
        inputs
            .families
            .push(family(&format!("f{n}"), &name, 1.0, 0.0, Vec::new()));
        inputs.table_bytes.insert(t(&name), 100_000_000);
        inputs.table_writes.insert(t(&name), 2);
    }
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    assert_eq!(plan.tables.len(), 8);
    let solo = 8.0 * 70.4 / 3600.0 * 30.4375;
    let low_end = solo_resume_factor() * e.sync_credits_per_month;
    assert!(low_end >= solo, "{low_end} < {solo}");
}

/// A mirror that a tier limit keeps shifting has no size that prices its own picks. The plan takes
/// the candidate with the highest net savings and prices the tables it keeps at their own size.
#[test]
fn a_tier_limit_that_shifts_the_mirror_still_prices_the_kept_tables() {
    let cycle = |blocked: bool| {
        let mut inputs = inputs(None);
        inputs.families.clear();
        inputs.table_bytes.clear();
        inputs.policies.clear();
        inputs.table_writes.clear();
        inputs.families.push(family(
            "a",
            "TINY",
            2.5 * 70.4 / 3600.0 * 2.0,
            0.0,
            Vec::new(),
        ));
        let mut large = family(
            "b",
            "LARGE",
            3.0 * (499.9 / 11.0 * 60.0) / 3600.0 * 2.0,
            0.0,
            Vec::new(),
        );
        large.family.tables.insert(t("STATIC"));
        inputs.families.push(large);
        inputs.table_bytes.extend([
            (t("TINY"), 100_000_000),
            (t("LARGE"), 499_900_000_000),
            (t("STATIC"), 100_000_000),
        ]);
        inputs
            .table_writes
            .extend([(t("TINY"), 2), (t("LARGE"), 2)]);
        if blocked {
            inputs
                .families
                .push(family("c", "BLOCKED", 0.0, 0.0, Vec::new()));
            inputs.table_bytes.insert(t("BLOCKED"), 100_000_000);
            inputs.policies.insert(
                t("BLOCKED"),
                Policy::Protected(vec!["masking policy".into()]),
            );
        }
        inputs
    };
    let shifted = plan(&cycle(false));
    assert_eq!(shifted.tables, BTreeSet::from([t("LARGE"), t("STATIC")]));
    let large_unload = 499.9 / 11.0 * 60.0;
    approx(shifted.sync_credits_per_day, large_unload / 3600.0);

    let with_blocked = plan(&cycle(true));
    assert_eq!(shifted.tables, with_blocked.tables);
    approx(
        shifted.sync_credits_per_day,
        with_blocked.sync_credits_per_day,
    );
}

/// Every row of the CSV has to be recomputable from the other rows and its formula.
#[test]
fn the_csv_low_end_recalculates_from_its_formula() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let rows = rows(&inputs, &plan, &e);
    let value = |name: &str| {
        rows.iter()
            .find(|r| r.item == name)
            .unwrap_or_else(|| panic!("{name}"))
    };
    let low = value("snowflake_saved_low_credits_per_month");
    let factor: f64 = low
        .formula
        .rsplit(" - ")
        .next()
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|first| first.parse().ok())
        .unwrap_or_else(|| panic!("{}", low.formula));
    let implied = value("avoided_compute_low_credits_per_month").value
        - value("cloud_services_increase_bound_credits_per_month").value
        - factor * value("sync_credits_per_month").value;
    assert!(
        (implied - low.value).abs() < 1e-12,
        "{implied} vs {}: {}",
        low.value,
        low.formula
    );
}

/// The 2× gate survives a fallback: a candidate chosen after its own picks failed to price it is
/// only kept if it still saves at least twice what those tables cost at the size of the mirror.
#[test]
fn a_mirror_chosen_after_a_shifting_tier_limit_still_clears_the_two_x_gate() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    inputs.families.push(family(
        "a",
        "TINY",
        1.5 * 70.4 / 3600.0 * 200.0,
        0.0,
        Vec::new(),
    ));
    let mut large = family(
        "b",
        "LARGE",
        2.2 * (499.9 / 11.0 * 60.0) / 3600.0,
        0.0,
        Vec::new(),
    );
    large.family.tables.insert(t("STATIC"));
    inputs.families.push(large);
    inputs.table_bytes.extend([
        (t("TINY"), 100_000_000),
        (t("LARGE"), 499_900_000_000),
        (t("STATIC"), 100_000_000),
    ]);
    inputs
        .table_writes
        .extend([(t("TINY"), 200), (t("LARGE"), 1)]);

    let plan = plan(&inputs);
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0) / inputs.lookback.days;
    assert!(
        served >= 2.0 * plan.sync_credits_per_day,
        "{:?} serves {served} credits/day against {} of sync",
        plan.tables,
        plan.sync_credits_per_day
    );
}

/// The gate is per family. A family that pays off only because another pays better is not served,
/// even when the mirror as a whole clears twice its cost.
#[test]
fn the_two_x_gate_is_per_family_not_per_mirror() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    let mut weak = family(
        "weak",
        "TINY",
        1.95 * 40.4 / 3600.0 * 100.0,
        0.0,
        Vec::new(),
    );
    weak.family.credits = 1.95 * 40.4 / 3600.0 * 100.0;
    inputs.families.push(weak);
    let mut wide = family(
        "wide",
        "LARGE",
        2.10 * (499.8 / 11.0 * 60.0) / 3600.0,
        0.0,
        Vec::new(),
    );
    wide.family.tables.insert(t("STATIC"));
    wide.family.tables.insert(t("STATIC2"));
    inputs.families.push(wide);
    inputs.families.push(family(
        "strong",
        "BONUS",
        2.08 * 40.4 / 3600.0 * 200.0,
        0.0,
        Vec::new(),
    ));
    inputs.table_bytes.extend([
        (t("TINY"), 100_000_000),
        (t("LARGE"), 499_800_000_000),
        (t("STATIC"), 100_000_000),
        (t("STATIC2"), 100_000_000),
        (t("BONUS"), 100_000_000),
    ]);
    inputs
        .table_writes
        .extend([(t("TINY"), 100), (t("LARGE"), 1), (t("BONUS"), 200)]);

    let plan = plan(&inputs);
    assert!(
        !plan.served_hashes.contains("weak"),
        "{:?} serves {:?}",
        plan.tables,
        plan.served_hashes
    );
}

/// A tier prune can take away the family that paid for a shared table, leaving no candidate that
/// clears the gate. The plan then serves nothing rather than the best of the unchecked ones.
#[test]
fn a_fallback_that_cannot_clear_the_gate_serves_nothing() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    inputs.families.push(family(
        "weak",
        "TINY",
        1.95 * 40.4 / 3600.0 * 100.0,
        0.0,
        Vec::new(),
    ));
    let mut wide = family(
        "wide",
        "LARGE",
        2.10 * (249.9 / 11.0 * 60.0) / 3600.0,
        0.0,
        Vec::new(),
    );
    wide.family.tables.insert(t("STATIC"));
    wide.family.tables.insert(t("LARGE2"));
    inputs.families.push(wide);
    inputs.families.push(family(
        "strong",
        "BONUS",
        2.08 * 40.4 / 3600.0 * 200.0,
        0.0,
        Vec::new(),
    ));
    let mut oversize = family("oversize", "LARGE2", 100.0, 0.0, Vec::new());
    oversize.family.tables.insert(t("OVERSIZE"));
    inputs.families.push(oversize);
    inputs.table_bytes.extend([
        (t("LARGE"), 249_900_000_000),
        (t("LARGE2"), 250_000_000_000),
        (t("OVERSIZE"), 500_000_000_000),
        (t("BONUS"), 100_000_000),
        (t("TINY"), 100_000_000),
    ]);
    inputs.table_writes.extend([
        (t("TINY"), 100),
        (t("LARGE"), 1),
        (t("LARGE2"), 1),
        (t("BONUS"), 200),
    ]);

    let plan = plan(&inputs);
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0) / inputs.lookback.days;
    assert!(
        served >= 2.0 * plan.sync_credits_per_day,
        "{:?} serves {served} credits/day against {} of sync",
        plan.tables,
        plan.sync_credits_per_day
    );
}

/// A selection that settles on a size it prices itself has converged, not passed the gate. It
/// still has to clear twice its own sync cost.
#[test]
fn a_converged_plan_still_clears_the_gate() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    let mut wide = family(
        "wide",
        "LARGE",
        2.10 * (249.9 / 11.0 * 60.0) / 3600.0,
        0.0,
        Vec::new(),
    );
    wide.family.tables.insert(t("LARGE2"));
    inputs.families.push(wide);
    let mut oversize = family("oversize", "LARGE2", 100.0, 0.0, Vec::new());
    oversize.family.tables.extend([t("LARGE"), t("OVERSIZE")]);
    inputs.families.push(oversize);
    inputs.table_bytes.extend([
        (t("LARGE"), 249_900_000_000),
        (t("LARGE2"), 250_000_000_000),
        (t("OVERSIZE"), 500_000_000_000),
    ]);
    inputs
        .table_writes
        .extend([(t("LARGE"), 1), (t("LARGE2"), 1)]);

    let plan = plan(&inputs);
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0) / inputs.lookback.days;
    assert!(
        served >= 2.0 * plan.sync_credits_per_day,
        "{:?} serves {served} credits/day against {} of sync",
        plan.tables,
        plan.sync_credits_per_day
    );
}

/// A family with credits to spare must not buy the plan a fake sync price that keeps a dependent
/// family served. With no candidate clearing the gate, the mirror is empty and every family is
/// classified as below the ratio.
#[test]
fn a_rich_family_does_not_price_past_the_gate() {
    let mut inputs = inputs(None);
    inputs.families.clear();
    inputs.table_bytes.clear();
    inputs.policies.clear();
    inputs.table_writes.clear();
    inputs.families.push(family(
        "weak",
        "TINY",
        1.95 * 40.4 / 3600.0 * 100.0,
        0.0,
        Vec::new(),
    ));
    let mut wide = family(
        "wide",
        "LARGE",
        2.10 * (249.9 / 11.0 * 60.0) / 3600.0,
        0.0,
        Vec::new(),
    );
    wide.family.tables.insert(t("LARGE2"));
    inputs.families.push(wide);
    inputs.families.push(family(
        "strong",
        "BONUS",
        120.0 * 40.4 / 3600.0 * 2.0,
        0.0,
        Vec::new(),
    ));
    let mut oversize = family("oversize", "LARGE2", 100.0, 0.0, Vec::new());
    oversize.family.tables.extend([t("LARGE"), t("OVERSIZE")]);
    inputs.families.push(oversize);
    inputs.table_bytes.extend([
        (t("LARGE"), 249_900_000_000),
        (t("LARGE2"), 250_000_000_000),
        (t("OVERSIZE"), 500_000_000_000),
        (t("BONUS"), 100_000_000),
        (t("TINY"), 100_000_000),
    ]);
    inputs.table_writes.extend([
        (t("TINY"), 100),
        (t("LARGE"), 1),
        (t("LARGE2"), 1),
        (t("BONUS"), 2),
    ]);

    let plan = plan(&inputs);
    let served = plan.shares.get(&Share::Served).copied().unwrap_or(0.0) / inputs.lookback.days;
    assert!(
        served >= 2.0 * plan.sync_credits_per_day,
        "{:?} serves {served} credits/day against {} of sync",
        plan.tables,
        plan.sync_credits_per_day
    );
}

#[test]
fn a_table_the_plan_does_not_mirror_does_not_share_a_resume() {
    let fixture = || {
        let mut inputs = inputs(None);
        inputs.families.truncate(1);
        inputs.families[0].family.credits = 0.025;
        inputs.table_bytes.insert(t("ORDERS"), 100_000_000);
        inputs
    };
    let without = fixture();
    let mut with = fixture();
    for n in 1..=7 {
        let name = format!("T{n}");
        with.families
            .push(family(&format!("f{n}"), &name, 0.0, 0.0, Vec::new()));
        with.table_bytes.insert(t(&name), 100_000_000);
        with.policies.insert(
            t(&name),
            Policy::Protected(vec!["masking policy DB.S.MASK".into()]),
        );
    }
    let a = plan(&without);
    let b = plan(&with);
    assert_eq!(a.tables, b.tables);
    assert_eq!(a.sync_credits_per_day, b.sync_credits_per_day);
}

#[test]
fn net_savings_follow_the_documented_formula() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());

    approx(e.spend.reads, 2.0);
    approx(e.spend.other_queries, 4.0);
    approx(e.spend.reconciliation, 0.1);
    approx(e.spend.not_split, 0.0);
    approx(e.spend.cloud_services_provisional, 0.0);
    approx(e.spend.idle, 10.0 - 6.1);
    approx(e.spend.cloud_services, 0.5);
    approx(e.spend.other_services, 1.0);

    let avoided = 4.0 * (1.0 - (175.0 + 175.0) / (175.0 + 85.0 + 175.0));
    approx(e.avoided_compute, avoided);
    assert_eq!(e.warehouses[0].verdict, Verdict::RunsLess);
    assert_eq!(e.warehouses[1].verdict, Verdict::Unchanged);

    let compute_left = 1.0 - avoided / 10.0;
    let sync_per_day = (60.0 + 10.4) / 3600.0;
    let polls = 1440.0 * (9.1e-5 + 5.4e-7) + 144.0 * 4.3e-4 + 7.4e-4;
    approx(plan.daemon_cloud_services_per_day, polls);
    let day_one = (1.0 * (1.0 - 0.15 / 1.2) + polls) - 0.1 * (5.0 * compute_left + sync_per_day);
    approx(e.cloud_services_saved, 0.5 - day_one);

    let sync_per_month = sync_per_day * 30.4375;
    approx(e.sync_credits_per_month, sync_per_month);
    let infrastructure = 0.196 * 730.0 + 10.0 * 0.023;
    approx(e.infrastructure_usd_per_month, infrastructure);
    approx(
        e.high_availability_usd_per_month,
        (2.0 * 0.196 + 0.0225) * 730.0 + 10.0 * 0.023,
    );
    let low = 70.0 * BI_RATE / 3600.0;
    let high = 100.0 * BI_RATE / 3600.0;
    approx(e.avoided_compute_range.low, low);
    approx(e.avoided_compute_range.high, high);
    let removed: f64 = 4.0;
    let worst_day_one = (1.0 + polls - 0.1 * (5.0 - removed)).max(0.0) - 0.5;
    let worst_day_two = (0.2 + polls - 0.1 * (5.0 - removed)).max(0.0);
    let bound = worst_day_one + worst_day_two;
    approx(e.cloud_services_increase_bound, bound);
    let net = e.net_usd_per_month(3.0);
    approx(
        net.low,
        ((low - bound) * MONTHS - solo_resume_factor() * sync_per_month) * 3.0 - infrastructure,
    );
    approx(
        net.high,
        ((high + 0.5 - day_one) * MONTHS - sync_per_month) * 3.0 - infrastructure,
    );
    assert!(net.low < 0.0 && net.low < net.high);
}

#[test]
fn the_daemon_pays_each_poll_census_and_copy_once_and_each_further_schema_again() {
    let f = superheavy_estimate::daemon_cloud_services_per_day;
    approx(f(0, 0, 0.0), 0.0);
    approx(
        f(100, 1, 0.0),
        1440.0 * (9.1e-5 + 100.0 * 5.4e-7) + 144.0 * 4.3e-4,
    );

    let mut inputs = inputs(None);
    let mirrored = |inputs: &mut Inputs, table: TableRef| {
        let mut read = family("x", "ORDERS", 1.5, 0.0, Vec::new());
        read.family.id = format!("{}-0", table.path[2].0);
        read.family.tables = BTreeSet::from([table.clone()]);
        inputs.families.push(read);
        inputs.table_bytes.insert(table.clone(), 10_000_000_000);
        inputs.table_writes.insert(table, 2);
        plan(inputs)
    };
    let in_schema = |schema: &str, name: &str| TableRef {
        source: SourceId("ORG-ACCT".into()),
        path: ["DB", schema, name].map(|p| Ident(p.into())).to_vec(),
    };
    let one = plan(&inputs);
    let same_schema = mirrored(&mut inputs, in_schema("S", "ITEMS"));
    let other_schema = mirrored(&mut inputs, in_schema("S2", "SALES"));
    assert_eq!((one.tables.len(), other_schema.tables.len()), (1, 3));
    let copy = 7.4e-4;
    approx(
        same_schema.daemon_cloud_services_per_day - one.daemon_cloud_services_per_day,
        1440.0 * 5.4e-7 + copy,
    );
    approx(
        other_schema.daemon_cloud_services_per_day - same_schema.daemon_cloud_services_per_day,
        1440.0 * (6.4e-5 + 5.4e-7) + copy,
    );
}

#[test]
fn a_commitment_turns_savings_into_freed_capacity_until_renewal() {
    let commitment = Commitment {
        annual_usd: 120_000.0,
        end: "2027-05-01".into(),
        months_left: 6.0,
    };
    let inputs = inputs(Some(commitment));
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let c = e.commitment.clone().expect("commitment");
    let now = 11.5 * MONTHS * 3.0;
    let saved = e.snowflake_saved_credits_per_month().low * 3.0;
    approx(c.monthly_capacity_usd, 10_000.0);
    approx(c.unused_now_usd_per_month, 10_000.0 - now);
    approx(c.freed_capacity_until_end_usd, saved * 6.0);
    approx(c.cash_until_end_usd, -e.infrastructure_usd_per_month * 6.0);
    approx(c.renewal_usd, (now - saved) * 12.0);
    approx(
        c.cash_per_year_at_renewal_usd,
        120_000.0 - (now - saved) * 12.0 - e.infrastructure_usd_per_month * 12.0,
    );
}

#[test]
fn outputs_hold_no_sql_text_or_literals() {
    let inputs = inputs(Some(Commitment {
        annual_usd: 1.0,
        end: "2027-01-01".into(),
        months_left: 1.0,
    }));
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let outputs = [text(&inputs, &plan, &e), csv(&rows(&inputs, &plan, &e))];
    for output in outputs {
        assert!(!output.contains("4111"), "{output}");
        assert!(!output.to_lowercase().contains("from orders"), "{output}");
        assert!(!output.to_lowercase().contains("rank("), "{output}");
    }
}

#[test]
fn high_availability_is_shown_for_comparison_and_left_out_of_net() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let ha = e.high_availability_usd_per_month;
    assert!(ha > e.infrastructure_usd_per_month);

    let report = text(&inputs, &plan, &e);
    let line = report
        .lines()
        .find(|l| l.contains("High availability (2 x c8gd.xlarge + load balancer), not in net"))
        .unwrap_or_else(|| panic!("{report}"));
    assert!(line.ends_with(&format!("{}/month", usd(ha))), "{line}");
    assert!(
        report.contains("Minus infrastructure (1 x c8gd.xlarge,"),
        "{report}"
    );

    let rows = rows(&inputs, &plan, &e);
    let row = rows
        .iter()
        .find(|r| r.item == "high_availability_usd_per_month")
        .expect("high availability row");
    approx(row.value, ha);
    assert!(row.formula.ends_with("not in net"));

    let files: BTreeMap<String, String> = project(&inputs, &plan, &e, None).into_iter().collect();
    assert!(files["reports/estimate.md"].contains(
        "With high availability, two c8gd.xlarge servers behind a load balancer, the servers would cost {{high_availability}} a month instead.\n"
    ));
    let facts = csv_rows(&files["data/facts.csv"]);
    assert!(facts[0].iter().any(|v| (number(v) - ha).abs() < 1e-9));
    let savings = csv_rows(&files["data/savings.csv"]);
    let total: f64 = savings.iter().map(|r| number(&r[1])).sum();
    approx(total, e.net_usd_per_month(inputs.price.usd).low);
}

#[test]
fn the_csv_sums_back_to_its_total_and_quotes_its_fields() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let rows = rows(&inputs, &plan, &e);
    let value = |item: &str| {
        rows.iter()
            .find(|r| r.item == item)
            .map(|r| r.value)
            .expect(item)
    };
    let parts: f64 = [
        "reads",
        "other_queries",
        "reconciliation",
        "not_split",
        "idle",
        "cloud_services",
        "cloud_services_provisional",
        "other_services",
    ]
    .iter()
    .map(|p| value(&format!("{p}_usd_per_month")))
    .sum();
    approx(parts, value("total_usd_per_month"));
    for end in ["low", "high"] {
        approx(
            value(&format!("net_{end}_usd_per_month")),
            value(&format!("snowflake_saved_{end}_credits_per_month")) * value("credit_price")
                - value("infrastructure_usd_per_month"),
        );
    }
    let out = csv(&rows);
    assert!(out.starts_with("section,item,value,unit,formula\n"));
    assert!(out.contains("\"reads a view or other non-table object, or has no lineage\""));
}

#[test]
fn a_partly_covered_last_day_is_provisional_not_billed() {
    let mut inputs = inputs(None);
    inputs.lookback = Lookback {
        from: "2026-12-03T00:00:00.000Z".into(),
        to: "2026-12-03T16:00:00.000Z".into(),
        days: 16.0 / 24.0,
    };
    inputs.metering.days = vec![DayCredits {
        day: "2026-12-03".into(),
        warehouse_compute: 0.0,
        other_compute: 0.0,
        cloud_services: 1.0,
    }];
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &[]);
    approx(e.spend.cloud_services, 0.0);
    approx(e.spend.cloud_services_provisional, 1.0);
    let report = text(&inputs, &plan, &e);
    assert!(report.contains("partly covered last day"), "{report}");
    assert!(
        report.contains("partly covered; allowance provisional"),
        "{report}"
    );
    assert!(
        report.contains("Warning: only 0.7 days of history"),
        "{report}"
    );
}

#[test]
fn a_warehouse_without_attribution_is_not_counted_as_idle() {
    let mut inputs = inputs(None);
    inputs.metering.warehouses = vec![WarehouseCredits {
        warehouse: "ADAPTIVE_WH".into(),
        compute: 4.0,
        attributed_compute: None,
        cloud_services: 0.0,
    }];
    inputs.workload.attributed_by_warehouse = BTreeMap::from([("ADAPTIVE_WH".into(), 1.0)]);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &[]);
    approx(e.spend.idle, 0.0);
    approx(e.spend.not_split, 3.0);
    approx(e.spend.reconciliation, 0.0);
    let rows = rows(&inputs, &plan, &e);
    assert!(!rows.iter().any(|r| r.item == "ADAPTIVE_WH.idle_credits"));
}

#[test]
fn attribution_that_straddles_the_window_is_reconciliation_not_spend_on_no_query() {
    let mut inputs = inputs(None);
    inputs.metering.warehouses = vec![WarehouseCredits {
        warehouse: "STANDARD_WH".into(),
        compute: 4.0,
        attributed_compute: Some(4.0),
        cloud_services: 0.0,
    }];
    inputs.workload.attributed_by_warehouse = BTreeMap::from([("STANDARD_WH".into(), 6.0)]);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &[]);
    approx(e.spend.reconciliation, -2.0);
    let report = text(&inputs, &plan, &e);
    assert!(!report.contains("to no query"), "{report}");
    assert!(
        report.contains("Metering vs per-query attribution"),
        "{report}"
    );
}

#[test]
fn no_cluster_count_change_is_ever_proposed() {
    let fewer = superheavy_core::rightsizing::assess(&Warehouse {
        name: "BI_WH".into(),
        metered_compute: 1.0,
        attributed_compute: Some(1.0),
        auto_suspend: AutoSuspend::Seconds(60),
        billing: Billing::Uptime,
        stretches: vec![
            Stretch {
                cluster: 1,
                ..s(0, 600, false)
            },
            Stretch {
                cluster: 2,
                ..s(0, 600, true)
            },
        ],
    });
    assert!(matches!(fewer.verdict, Verdict::FewerClusters { .. }));
    assert!(statements(&fewer).iter().all(|s| !s.contains("CLUSTER")));
}

#[test]
fn the_low_end_takes_the_most_adverse_day_for_the_cloud_services_allowance() {
    let days = [
        DayCredits {
            day: "2026-11-01".into(),
            warehouse_compute: 10.0,
            other_compute: 0.0,
            cloud_services: 0.0,
        },
        DayCredits {
            day: "2026-11-02".into(),
            warehouse_compute: 10.0,
            other_compute: 0.0,
            cloud_services: 2.0,
        },
    ];
    let polls = 0.0023;
    let bound = superheavy_estimate::cloud_services_increase_bound(&days, polls, 5.0);
    let all_on_day_two = ((2.0 + polls) - 0.1 * (10.0 - 5.0)) - (2.0 - 0.1 * 10.0);
    approx(all_on_day_two, 0.5023);
    assert!(bound >= all_on_day_two - 1e-12, "{bound}");
    approx(bound, all_on_day_two);
    let spread_evenly = ((2.0 + polls) - 0.1 * (10.0 - 2.5)) - 1.0;
    assert!(bound > spread_evenly);
}

#[test]
fn compute_added_on_one_day_never_offsets_a_cloud_services_rise_on_another() {
    let table = t("T");
    let inputs = Inputs {
        lookback: Lookback {
            from: "2026-12-01T00:00:00+00:00".into(),
            to: "2026-12-03T00:00:00+00:00".into(),
            days: 2.0,
        },
        region: "AWS_US_EAST_1".into(),
        price: CreditPrice {
            usd: 3.0,
            assumed: false,
        },
        commitment: None,
        metering: Metering {
            warehouses: vec![
                WarehouseCredits {
                    warehouse: "BI_WH".into(),
                    compute: 10.0,
                    attributed_compute: Some(15.0),
                    cloud_services: 2.0,
                },
                WarehouseCredits {
                    warehouse: "BRIDGE_WH".into(),
                    compute: 30.0,
                    attributed_compute: Some(27.0),
                    cloud_services: 0.0,
                },
            ],
            days: vec![
                DayCredits {
                    day: "2026-12-01".into(),
                    warehouse_compute: 30.0,
                    other_compute: 0.0,
                    cloud_services: 0.0,
                },
                DayCredits {
                    day: "2026-12-02".into(),
                    warehouse_compute: 10.0,
                    other_compute: 0.0,
                    cloud_services: 2.0,
                },
            ],
        },
        workload: Workload {
            groups: vec![],
            attributed_by_warehouse: BTreeMap::new(),
            warehouse_free_reads: 0,
            tools_visible: false,
        },
        families: vec![ReadFamily {
            family: Family {
                id: "abc".into(),
                tables: BTreeSet::from([table.clone()]),
                queries: 1,
                credits: 4.5,
                predicates: vec![],
                unsupported: vec![],
            },
            cloud_services: 0.0,
            exclusions: vec![],
        }],
        table_bytes: BTreeMap::from([(table, 10_000)]),
        table_writes: BTreeMap::new(),
        policies: BTreeMap::new(),
    };
    let bi = Warehouse {
        name: "BI_WH".into(),
        metered_compute: 10.0,
        attributed_compute: Some(8.0),
        auto_suspend: AutoSuspend::Seconds(60),
        billing: Billing::Uptime,
        stretches: vec![Stretch {
            cluster: 1,
            served: true,
            start_ms: 86_400_000,
            end_ms: 86_400_000 + (5 * 3600 - 75) * 1000,
            credits_per_hour: 1.0,
        }],
    };
    let mut stretches = vec![];
    for i in 0..60 {
        let t = i * 52;
        let q = |served, s: i64, e: i64| Stretch {
            cluster: 1,
            served,
            start_ms: 1000 * s,
            end_ms: 1000 * e,
            credits_per_hour: 32.0,
        };
        stretches.push(q(false, t, t + 5));
        stretches.push(q(true, t + 10, t + 42));
    }
    let bridge = Warehouse {
        name: "BRIDGE_WH".into(),
        metered_compute: 30.0,
        attributed_compute: Some(27.0),
        auto_suspend: AutoSuspend::Seconds(10),
        billing: Billing::Uptime,
        stretches,
    };
    let p = plan(&inputs);
    assert!(p.served_hashes.contains("abc"));
    let result = estimate(&inputs, &p, &[bi, bridge]);
    let sync = p.sync_credits_per_day;
    let poll = p.daemon_cloud_services_per_day;
    let day_a = (3120.0 - 3600.0) * 32.0 / 3600.0;
    let day_b = (5.0 * 3600.0 - 15.0) / 3600.0;
    let net = day_a + day_b;
    approx(result.avoided_compute_range.low, net);
    let actual_increase = (2.0 + poll - 0.1 * (10.0 - day_b + sync)) - 1.0;
    let oracle_low = result.per_month(net - actual_increase)
        - solo_resume_factor() * result.sync_credits_per_month;
    assert!(
        result.cloud_services_increase_bound >= actual_increase,
        "{} < {actual_increase}",
        result.cloud_services_increase_bound
    );
    assert!(result.snowflake_saved_credits_per_month().low <= oracle_low + 1e-9);
}

#[test]
fn separately_billed_resume_minimums_bound_the_cloud_services_rise() {
    let table = t("T");
    let inputs = Inputs {
        lookback: Lookback {
            from: "2026-12-01T00:00:00+00:00".into(),
            to: "2026-12-02T00:00:00+00:00".into(),
            days: 1.0,
        },
        region: "AWS_US_EAST_1".into(),
        price: CreditPrice {
            usd: 3.0,
            assumed: false,
        },
        commitment: None,
        metering: Metering {
            warehouses: vec![WarehouseCredits {
                warehouse: "BI_WH".into(),
                compute: 10.0,
                attributed_compute: Some(4.0),
                cloud_services: 2.0,
            }],
            days: vec![DayCredits {
                day: "2026-12-01".into(),
                warehouse_compute: 10.0,
                other_compute: 0.0,
                cloud_services: 2.0,
            }],
        },
        workload: Workload {
            groups: vec![],
            attributed_by_warehouse: BTreeMap::new(),
            warehouse_free_reads: 0,
            tools_visible: false,
        },
        families: vec![ReadFamily {
            family: Family {
                id: "abc".into(),
                tables: BTreeSet::from([table.clone()]),
                queries: 1,
                credits: 4.5,
                predicates: vec![],
                unsupported: vec![],
            },
            cloud_services: 0.0,
            exclusions: vec![],
        }],
        table_bytes: BTreeMap::from([(table, 10_000)]),
        table_writes: BTreeMap::new(),
        policies: BTreeMap::new(),
    };
    let stretches = (0..100)
        .flat_map(|pair| {
            [0, 45].map(|offset| {
                let s = (pair * 120 + offset) * 1000;
                Stretch {
                    cluster: 1,
                    served: true,
                    start_ms: s,
                    end_ms: s + 1000,
                    credits_per_hour: 1.0,
                }
            })
        })
        .collect();
    let warehouse = Warehouse {
        name: "BI_WH".into(),
        metered_compute: 10.0,
        attributed_compute: Some(4.0),
        auto_suspend: AutoSuspend::Seconds(10),
        billing: Billing::Uptime,
        stretches,
    };
    let p = plan(&inputs);
    assert!(p.served_hashes.contains("abc"));
    let result = estimate(&inputs, &p, &[warehouse]);
    let removed = 200.0 * 60.0 / 3600.0;
    approx(result.avoided_compute_range.low, removed);
    approx(result.avoided_compute_range.high, removed);
    let sync = p.sync_credits_per_day;
    let poll = p.daemon_cloud_services_per_day;
    let feasible_cloud_increase = (2.0 + poll - 0.1 * (10.0 - removed + sync)) - 1.0;
    let feasible_low = result.per_month(removed - feasible_cloud_increase)
        - solo_resume_factor() * result.sync_credits_per_month;
    assert!(result.warehouses[0].removed_compute_bound >= removed);
    assert!(result.cloud_services_increase_bound >= feasible_cloud_increase - 1e-12);
    assert!(result.snowflake_saved_credits_per_month().low <= feasible_low + 1e-12);
}

#[test]
fn a_warehouse_the_replay_cannot_model_still_bounds_the_cloud_services_rise() {
    let table = t("T");
    let inputs = Inputs {
        lookback: Lookback {
            from: "2026-12-01T00:00:00+00:00".into(),
            to: "2026-12-02T00:00:00+00:00".into(),
            days: 1.0,
        },
        region: "AWS_US_EAST_1".into(),
        price: CreditPrice {
            usd: 3.0,
            assumed: false,
        },
        commitment: None,
        metering: Metering {
            warehouses: vec![WarehouseCredits {
                warehouse: "BI_WH".into(),
                compute: 10.0,
                attributed_compute: Some(4.0),
                cloud_services: 2.0,
            }],
            days: vec![DayCredits {
                day: "2026-12-01".into(),
                warehouse_compute: 10.0,
                other_compute: 0.0,
                cloud_services: 2.0,
            }],
        },
        workload: Workload {
            groups: vec![],
            attributed_by_warehouse: BTreeMap::new(),
            warehouse_free_reads: 0,
            tools_visible: false,
        },
        families: vec![ReadFamily {
            family: Family {
                id: "abc".into(),
                tables: BTreeSet::from([table.clone()]),
                queries: 1,
                credits: 4.5,
                predicates: vec![],
                unsupported: vec![],
            },
            cloud_services: 0.0,
            exclusions: vec![],
        }],
        table_bytes: BTreeMap::from([(table, 10_000)]),
        table_writes: BTreeMap::new(),
        policies: BTreeMap::new(),
    };
    let p = plan(&inputs);
    assert!(p.served_hashes.contains("abc"));
    let poll = p.daemon_cloud_services_per_day;
    for (billing, verdict) in [
        (Billing::Resized, "resized during the window"),
        (
            Billing::Other("INTERACTIVE".into()),
            "interactive warehouse",
        ),
    ] {
        let warehouse = |served: bool| Warehouse {
            name: "BI_WH".into(),
            metered_compute: 10.0,
            attributed_compute: Some(4.0),
            auto_suspend: AutoSuspend::Seconds(60),
            billing: billing.clone(),
            stretches: vec![
                at(1, 0, 600, false),
                at(1, 1000, 1100, served),
                at(2, 2000, 2100, false),
            ],
        };

        let result = estimate(&inputs, &p, &[warehouse(true)]);
        assert_eq!(
            result.warehouses[0].verdict,
            Verdict::NotModelled(verdict.into())
        );
        approx(result.avoided_compute_range.low, 0.0);
        approx(result.warehouses[0].removed_compute_bound, 10.0);
        let billed_before = 2.0 - 0.1 * 10.0;
        let billed_without_the_compute = 2.0 + poll;
        let rise = billed_without_the_compute - billed_before;
        approx(result.cloud_services_increase_bound, rise);
        let months = 30.4375;
        approx(
            result.snowflake_saved_credits_per_month().low,
            -rise * months - solo_resume_factor() * p.sync_credits_per_day * months,
        );

        let result = estimate(&inputs, &p, &[warehouse(false)]);
        approx(result.warehouses[0].removed_compute_bound, 0.0);
        approx(result.cloud_services_increase_bound, poll);
    }
}

#[test]
fn a_utc_day_with_no_metering_still_pays_the_daemon_polls() {
    let table = t("T");
    let day = |day: &str, warehouse_compute: f64| DayCredits {
        day: day.into(),
        warehouse_compute,
        other_compute: 0.0,
        cloud_services: 0.0,
    };
    let mut inputs = Inputs {
        lookback: Lookback {
            from: "2026-12-01T00:00:00+00:00".into(),
            to: "2026-12-03T00:00:00+00:00".into(),
            days: 2.0,
        },
        region: "AWS_US_EAST_1".into(),
        price: CreditPrice {
            usd: 3.0,
            assumed: false,
        },
        commitment: None,
        metering: Metering {
            warehouses: vec![WarehouseCredits {
                warehouse: "BI_WH".into(),
                compute: 24.0,
                attributed_compute: Some(20.0),
                cloud_services: 0.0,
            }],
            days: vec![day("2026-12-01", 24.0)],
        },
        workload: Workload {
            groups: vec![],
            attributed_by_warehouse: BTreeMap::new(),
            warehouse_free_reads: 0,
            tools_visible: false,
        },
        families: vec![ReadFamily {
            family: Family {
                id: "abc".into(),
                tables: BTreeSet::from([table.clone()]),
                queries: 1,
                credits: 4.5,
                predicates: vec![],
                unsupported: vec![],
            },
            cloud_services: 0.0,
            exclusions: vec![],
        }],
        table_bytes: BTreeMap::from([(table, 10_000)]),
        table_writes: BTreeMap::new(),
        policies: BTreeMap::new(),
    };
    let p = plan(&inputs);
    assert!(p.served_hashes.contains("abc"));
    let poll = p.daemon_cloud_services_per_day;
    let sync = p.sync_credits_per_day;
    assert!(poll > 0.0 && 2.0 * poll < 0.1 * 24.0, "{poll}");
    assert!(poll > 0.1 * sync, "{poll} {sync}");

    let sparse = estimate(&inputs, &p, &[]);
    approx(sparse.cloud_services_increase_bound, poll);
    approx(sparse.cloud_services_saved, -(poll - 0.1 * sync));

    inputs.metering.days.push(day("2026-12-02", 0.0));
    let dense = estimate(&inputs, &p, &[]);
    approx(dense.cloud_services_increase_bound, poll);
    approx(dense.cloud_services_saved, -(poll - 0.1 * sync));
}

#[test]
fn current_spend_counts_every_metering_row_even_when_two_share_a_day() {
    let mut inputs = inputs(None);
    let mut a = inputs.metering.days[0].clone();
    a.other_compute = 3.0;
    let mut b = a.clone();
    b.other_compute = 7.0;
    inputs.metering.days = vec![a, b];
    approx(
        estimate(&inputs, &plan(&inputs), &[]).spend.other_services,
        10.0,
    );
}

#[test]
fn a_metering_row_past_the_lookback_does_not_absorb_the_daemon_polls() {
    let mut inputs = inputs(None);
    let mut covered = inputs.metering.days[0].clone();
    covered.warehouse_compute = 100.0;
    covered.cloud_services = 0.0;
    let mut past_the_end = covered.clone();
    past_the_end.day = "2026-11-03".into();
    inputs.metering.days = vec![covered, past_the_end];
    let mut p = plan(&inputs);
    p.daemon_cloud_services_per_day = 2.0;
    p.sync_credits_per_day = 5.0;
    p.served_cloud_services = 0.0;
    approx(
        estimate(&inputs, &p, &[]).cloud_services_increase_bound,
        2.0,
    );
}

#[test]
fn the_telemetry_event_holds_the_exact_savings_and_no_names() {
    let mut inputs = inputs(None);
    inputs.families.push(family(
        "eee",
        "ORDERS",
        0.05,
        0.0,
        vec![Exclusion::Construct("function ACME_SECRET_UDF".into())],
    ));
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let event = superheavy_estimate::telemetry::event(
        &inputs,
        &plan,
        &e,
        "key_pair",
        BTreeMap::from([("connect", 12)]),
    );
    let rows = rows(&inputs, &plan, &e);
    let value = |section: &str, item: &str| {
        rows.iter()
            .find(|r| r.section == section && r.item == item)
            .map(|r| r.value)
            .unwrap_or_else(|| panic!("{section}.{item}"))
    };
    let spend = value("spend", "total_usd_per_month");
    let (low, high) = (
        value("savings", "net_low_usd_per_month"),
        value("savings", "net_high_usd_per_month"),
    );
    approx(event.spend_usd_per_month, spend);
    approx(event.net_low_usd_per_month, low);
    approx(event.net_high_usd_per_month, high);
    approx(event.savings_low_pct, low / spend * 100.0);
    approx(event.savings_high_pct, high / spend * 100.0);
    approx(event.share_pct.values().sum::<f64>(), 100.0);
    assert_eq!(event.read_families, 5);
    assert_eq!(event.queries, 50);
    assert_eq!(event.tables, 3);
    assert_eq!(event.warehouses, 2);
    assert_eq!(event.snowflake_cloud, "aws");
    assert_eq!(event.snowflake_region, "aws_us_east_1");
    assert_eq!(event.constructs.get("function other"), Some(&1));
    assert_eq!(event.constructs.get("window function"), Some(&1));

    let event = superheavy_telemetry::Event::Estimate(event);
    assert!(superheavy_telemetry::matches_schema(&event));
    let sent = serde_json::to_string(&event).expect("json");
    for name in [
        SECRET,
        "4111",
        "ORDERS",
        "V_ORDERS",
        "PII",
        "ORG-ACCT",
        "BI_WH",
        "ETL_WH",
        "ANALYST",
        "ACME_SECRET_UDF",
        "MASK",
        "rank(",
    ] {
        assert!(!sent.contains(name), "{name} was sent: {sent}");
    }
}

fn warehouse(name: &str, metered_compute: f64, stretches: Vec<Stretch>) -> Warehouse {
    Warehouse {
        name: name.into(),
        metered_compute,
        attributed_compute: Some(metered_compute / 2.0),
        auto_suspend: AutoSuspend::Seconds(60),
        billing: Billing::Uptime,
        stretches,
    }
}

fn at(cluster: u32, start: i64, end: i64, served: bool) -> Stretch {
    Stretch {
        cluster,
        credits_per_hour: 1.0,
        ..s(start, end, served)
    }
}

fn mixed_account() -> Vec<Warehouse> {
    let mut account = warehouses();
    account.extend([
        warehouse(
            "DASH_WH",
            1.0,
            vec![at(1, 0, 10, true), at(1, 1000, 1010, true)],
        ),
        warehouse(
            "POOL_WH",
            10.0,
            vec![at(1, 0, 600, false), at(2, 0, 600, true)],
        ),
        warehouse(
            "LOAD_WH",
            2.0,
            vec![
                at(1, 0, 3600, false),
                at(1, 100, 200, true),
                at(1, 3000, 3100, true),
            ],
        ),
    ]);
    account
}

fn rightsizing_section(report: &str) -> &str {
    report
        .split("\n6. Warehouse right-sizing once the served reads move\n")
        .nth(1)
        .expect("right-sizing section")
        .split("\n\n")
        .next()
        .expect("section body")
        .trim_end()
}

#[test]
fn the_report_names_each_warehouse_that_suspends_shrinks_or_splits() {
    let inputs = inputs(Some(Commitment {
        annual_usd: 1.0,
        end: "2027-01-01".into(),
        months_left: 1.0,
    }));
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &mixed_account());
    let report = text(&inputs, &plan, &e);
    let section = rightsizing_section(&report);
    let lines: Vec<&str> = section.lines().collect();
    assert_eq!(
        lines[0],
        "   Warehouse                       credits a month              saved  Action"
    );
    assert_eq!(
        &lines[1..4],
        [
            "   BI_WH                             9.80 to 13.99         $29 to $42  split: served reads leave, it runs for the rest",
            "   POOL_WH                            2.79 to 2.92           $8 to $9  shrink: peak clusters 2 to 1",
            "   DASH_WH                            0.59 to 0.85           $2 to $3  suspend: every query on it moves off",
        ]
    );
    assert!(lines[4..].iter().all(|l| !l.contains("_WH")), "{section}");
    assert!(!section.contains("ETL_WH") && !section.contains("LOAD_WH"));
    assert!(report.contains("\n7. Capacity commitment"), "{report}");
}

#[test]
fn right_sizing_rows_carry_credits_and_dollars_a_month() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &mixed_account());
    let rows = rows(&inputs, &plan, &e);
    let got: Vec<(&str, f64, &str)> = rows
        .iter()
        .filter(|r| r.section == "rightsizing")
        .map(|r| (r.item.as_str(), r.value, r.unit))
        .collect();
    let bi = 4.0 / 435.0 * MONTHS;
    let hour = MONTHS / 3600.0;
    let expected = [
        (
            "BI_WH.split_saves_low_credits_per_month",
            70.0 * bi,
            "credits/month",
        ),
        (
            "BI_WH.split_saves_low_usd_per_month",
            70.0 * bi * 3.0,
            "USD/month",
        ),
        (
            "BI_WH.split_saves_high_credits_per_month",
            100.0 * bi,
            "credits/month",
        ),
        (
            "BI_WH.split_saves_high_usd_per_month",
            100.0 * bi * 3.0,
            "USD/month",
        ),
        ("POOL_WH.shrink_peak_clusters_before", 2.0, "clusters"),
        ("POOL_WH.shrink_peak_clusters_after", 1.0, "clusters"),
        (
            "POOL_WH.shrink_saves_low_credits_per_month",
            660.0 * hour,
            "credits/month",
        ),
        (
            "POOL_WH.shrink_saves_low_usd_per_month",
            660.0 * hour * 3.0,
            "USD/month",
        ),
        (
            "POOL_WH.shrink_saves_high_credits_per_month",
            690.0 * hour,
            "credits/month",
        ),
        (
            "POOL_WH.shrink_saves_high_usd_per_month",
            690.0 * hour * 3.0,
            "USD/month",
        ),
        (
            "DASH_WH.suspend_saves_low_credits_per_month",
            140.0 * hour,
            "credits/month",
        ),
        (
            "DASH_WH.suspend_saves_low_usd_per_month",
            140.0 * hour * 3.0,
            "USD/month",
        ),
        (
            "DASH_WH.suspend_saves_high_credits_per_month",
            200.0 * hour,
            "credits/month",
        ),
        (
            "DASH_WH.suspend_saves_high_usd_per_month",
            200.0 * hour * 3.0,
            "USD/month",
        ),
    ];
    assert_eq!(got.len(), expected.len(), "{got:?}");
    for ((item, value, unit), (want_item, want_value, want_unit)) in got.iter().zip(expected) {
        assert_eq!((*item, *unit), (want_item, want_unit));
        approx(*value, want_value);
    }

    let document: serde_json::Value = serde_json::from_str(&json(&rows)).expect("json");
    let figures = document["figures"].as_array().expect("figures");
    assert_eq!(figures.len(), rows.len());
    let suspend = figures
        .iter()
        .find(|f| f["item"] == "DASH_WH.suspend_saves_high_usd_per_month")
        .expect("suspend figure");
    assert_eq!(suspend["section"], "rightsizing");
    assert_eq!(suspend["unit"], "USD/month");
    assert_eq!(
        suspend["formula"],
        "DASH_WH.suspend_saves_high_credits_per_month x credit_price"
    );
    approx(
        suspend["value"].as_f64().expect("value"),
        200.0 * hour * 3.0,
    );
    assert!(csv(&rows).contains(
        "rightsizing,POOL_WH.shrink_peak_clusters_before,2,clusters,most clusters running at once in the uptime replay with every query\n"
    ));
}

#[test]
fn an_account_where_no_warehouse_saves_gets_no_right_sizing() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let mut account = warehouses();
    account[0]
        .stretches
        .iter_mut()
        .for_each(|s| s.served = false);
    account.push(warehouse(
        "LOAD_WH",
        2.0,
        vec![at(1, 0, 3600, false), at(1, 100, 200, true)],
    ));
    let e = estimate(&inputs, &plan, &account);
    let report = text(&inputs, &plan, &e);
    assert_eq!(
        rightsizing_section(&report),
        "   None: no warehouse suspends, shrinks or splits without the served reads."
    );
    assert!(
        !rows(&inputs, &plan, &e)
            .iter()
            .any(|r| r.section == "rightsizing")
    );
}

#[test]
fn right_sizing_is_an_estimate_and_never_calls_a_costlier_warehouse_unchanged() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let mut bridged = Vec::new();
    for cycle in 0..60 {
        let t = cycle * 52;
        bridged.push(at(1, t, t + 5, false));
        bridged.push(at(1, t + 25, t + 27, true));
    }
    let mut account = mixed_account();
    account.push(Warehouse {
        auto_suspend: AutoSuspend::Seconds(30),
        ..warehouse("BRIDGE_WH", 10.0, bridged)
    });
    let e = estimate(&inputs, &plan, &account);
    assert!(
        e.warehouses
            .iter()
            .any(|a| a.name == "BRIDGE_WH" && a.verdict == Verdict::CostsMore)
    );
    let report = text(&inputs, &plan, &e);
    let section = rightsizing_section(&report);
    assert!(!section.contains("BRIDGE_WH"), "{section}");
    assert!(!section.contains("billing as now"), "{section}");
    assert!(section.contains("Estimates:"), "{section}");
    assert!(section.contains("can be below"), "{section}");
    assert!(
        section.contains("See Warehouses for the full replay"),
        "{section}"
    );
}

#[test]
fn an_omitted_warehouse_that_still_saves_is_not_described_as_saving_nothing() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let mut account = mixed_account();
    account.push(warehouse(
        "LONG_WH",
        10.2,
        vec![at(1, 0, 36_000, false), at(1, 40_000, 40_100, true)],
    ));
    let e = estimate(&inputs, &plan, &account);
    let long = e
        .warehouses
        .iter()
        .find(|a| a.name == "LONG_WH")
        .expect("LONG_WH");
    assert_eq!(long.verdict, Verdict::StaysUp);
    approx(long.avoided_compute, 175.0 / 3600.0);
    let report = text(&inputs, &plan, &e);
    let section = rightsizing_section(&report);
    assert!(!section.contains("LONG_WH"), "{section}");
    assert!(!section.contains("save nothing"), "{section}");
    assert!(!section.contains("billing as now"), "{section}");
}

#[test]
fn the_savings_formulas_describe_the_capped_replay_difference() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(
        &inputs,
        &plan,
        &[warehouse("SOLO_WH", 1.0, vec![at(1, 0, 10, true)])],
    );
    let rows = rows(&inputs, &plan, &e);
    let find = |item: &str| rows.iter().find(|r| r.item == item).expect(item);
    let low = find("SOLO_WH.avoided_compute_low_credits");
    approx(low.value, 70.0 / 3600.0);
    for row in [low, find("SOLO_WH.avoided_compute_high_credits")] {
        assert!(
            row.formula
                .contains("min(metered_compute, replay_all - replay_rest)"),
            "{}",
            row.formula
        );
        assert!(!row.formula.contains("metered x"), "{}", row.formula);
    }
    approx(
        find("SOLO_WH.suspend_saves_low_credits_per_month").value,
        70.0 / 3600.0 * MONTHS,
    );
}

#[test]
fn reads_are_counted_in_the_share_that_answers_them() {
    let plan = plan(&inputs(None));
    assert_eq!(
        plan.queries,
        BTreeMap::from([
            (Share::Policy, 10),
            (Share::NotBaseTable, 10),
            (Share::Construct, 10),
            (Share::Served, 10),
        ])
    );
}

#[test]
fn account_text_in_the_report_words_is_literal() {
    assert_eq!(
        markdown("**{{x}}** [a](b) `c` _d_ <e>"),
        r"\*\*\{\{x\}\}\*\* \[a\]\(b\) \`c\` \_d\_ \<e\>"
    );
    assert_eq!(markdown("US East 1\nok"), "US East 1 ok");
}

fn report_files(
    region: &str,
    csv: Option<&str>,
) -> (BTreeMap<String, String>, superheavy_estimate::Estimate) {
    let mut inputs = inputs(None);
    inputs.region = region.into();
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    (project(&inputs, &plan, &e, csv).into_iter().collect(), e)
}

fn csv_rows(file: &str) -> Vec<Vec<String>> {
    file.lines()
        .skip(1)
        .map(|line| {
            let mut fields = Vec::new();
            let mut field = String::new();
            let mut quoted = false;
            let mut chars = line.chars().peekable();
            while let Some(c) = chars.next() {
                match (c, quoted) {
                    ('"', true) if chars.peek() == Some(&'"') => {
                        field.push('"');
                        chars.next();
                    }
                    ('"', _) => quoted = !quoted,
                    (',', false) => fields.push(std::mem::take(&mut field)),
                    _ => field.push(c),
                }
            }
            fields.push(field);
            fields
        })
        .collect()
}

fn number(field: &str) -> f64 {
    field
        .parse()
        .unwrap_or_else(|_| panic!("{field:?} is not a number"))
}

#[test]
fn the_pdf_report_leads_with_net_savings_and_says_what_superheavy_is() {
    let (files, e) = report_files("AWS_US_EAST_1", Some("superheavy-estimate.csv"));
    let net = e.net_usd_per_month(3.0);
    let savings = csv_rows(&files["data/savings.csv"]);
    let lines: Vec<&str> = savings.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(
        lines,
        [
            "Snowflake warehouse time that stops",
            "Snowflake cloud services",
            "Snowflake credits to keep the copy in sync",
            "Superheavy server in your cloud (c8gd.xlarge)",
        ]
    );
    for (i, metric) in ["low_month", "high_month", "low_year", "high_year"]
        .iter()
        .enumerate()
    {
        assert!(files[&format!("metrics/{metric}.yaml")].contains(&format!("column: {metric}\n")));
        let total: f64 = savings.iter().map(|r| number(&r[i + 1])).sum();
        let want = [net.low, net.high, 12.0 * net.low, 12.0 * net.high][i];
        assert!((total - want).abs() < 1e-6, "{metric}: {total} vs {want}");
    }

    let report = &files["reports/estimate.md"];
    let body = &report[report.find("\n---\n\n").expect("frontmatter") + 6..];
    assert!(body.starts_with(
        "Superheavy would save this Snowflake account **{{low_month}} to {{high_month}} a month**, {{low_year}} to {{high_year}} a year, after its own running cost.\n"
    ), "{body}");
    assert!(report.contains("pdf:\n  paper: letter\n"));
    assert!(report.contains(
        "**A Snowflake cache in your own cloud.** Superheavy is an open-source read cache for Snowflake. It copies the tables your tools read most into object storage in your cloud and answers eligible queries there with DuckDB."
    ));
    assert!(report.contains("by: [line]\nmetrics: [low_month, high_month]"));
    assert!(report.contains("period:\n  asOf: 2026-11-02\n  range: { start: 2026-11-01, end: 2026-11-03 }\n  compare: none\n"));
    assert!(report.contains("**Based on only {{lookback_days}} days of usage logs.**"));
    assert!(report.contains("for every sync. Priced at {{credit_price}} a credit.\n"));
    assert!(report.contains("[superheavy.dev/docs/quickstart](https://superheavy.dev/docs/quickstart). Every figure and its formula: superheavy\\-estimate\\.csv."));
    let next = report.find("## Next step").expect("next step");
    let detail = report.find("## Detail").expect("detail");
    assert!(next < detail);
    assert!(report[..detail].ends_with("---\n\n"));
    assert!(files["hatchmark.yaml"].contains("brand:\n  logo: logo.svg\n"));
    assert!(files["logo.svg"].starts_with("<svg"));
    assert!(files["hatchmark.yaml"].contains("telemetry: false\n"));

    let reads = csv_rows(&files["data/reads.csv"]);
    let spend: f64 = reads.iter().map(|r| number(&r[1])).sum();
    let answered: f64 = reads
        .iter()
        .filter(|r| r[0] == "Superheavy")
        .map(|r| number(&r[1]))
        .sum();
    assert!((100.0 * answered / spend - 71.4).abs() < 0.05);
    assert!(
        reads
            .iter()
            .all(|r| r[0] == "Superheavy" || r[0] == "Snowflake")
    );
    let facts = csv_rows(&files["data/facts.csv"]);
    let names: Vec<&str> = files["data/facts.csv"]
        .lines()
        .next()
        .unwrap()
        .split(',')
        .collect();
    let fact = |name: &str| {
        let at = names
            .iter()
            .position(|n| n.trim_matches('"') == name)
            .unwrap_or_else(|| panic!("{name}"));
        number(&facts[0][at])
    };
    assert!((fact("served_spend") - 0.714).abs() < 0.0005);
    assert_eq!(fact("credit_price"), 3.0);

    let fallbacks = csv_rows(&files["data/fallbacks.csv"]);
    assert!(!fallbacks.is_empty());
    assert!(fallbacks.iter().all(|r| r[0] != "eligible and recommended"));
    assert!(report[detail..].contains("metric: fallback_spend\nby: reads\nlimit: 5\n"));
    let headings: Vec<(&str, &str)> = report
        .split("```hatchmark\n")
        .skip(1)
        .map(|block| {
            let block = &block[..block.find("```").expect("block end")];
            let field = |key: &str| {
                block
                    .lines()
                    .find_map(|line| line.strip_prefix(key))
                    .unwrap_or_else(|| panic!("{key} in {block}"))
            };
            (field("title: "), field("subtitle: "))
        })
        .collect();
    assert_eq!(
        headings,
        [
            ("Net savings a month", "false"),
            ("Who answers the read spend", "Read spend a month"),
            (
                "Why the other reads stay on Snowflake",
                "Read spend a month"
            ),
            ("Warehouses once the served reads move", "false"),
        ]
    );
}

#[test]
fn the_pdf_report_needs_a_hatchmark_that_knows_block_subtitles() {
    use superheavy_estimate::pdf::{Error, supported};
    for ok in ["0.1.1", "0.1.2", "0.2.0", "1.0.0"] {
        let json = format!(r#"{{"format_version":"1","version":"{ok}"}}"#);
        assert!(supported(json.as_bytes()).is_ok(), "{ok}");
    }
    for old in ["0.1.0", "0.0.0-stage", "0.0.9"] {
        let json = format!(r#"{{"format_version":"1","version":"{old}"}}"#);
        let error = supported(json.as_bytes()).expect_err(old);
        assert!(
            matches!(&error, Error::Outdated(found) if found == old),
            "{old}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the PDF report needs Hatchmark 0.1.1 or later, and {old} is installed. Update it: npm install -g hatchmark"
            )
        );
    }
    assert!(matches!(supported(b"not json"), Err(Error::Outdated(_))));
}

#[test]
fn the_pdf_report_keeps_account_names_out_of_its_markup() {
    let hostile = "**{{low_month}}** <img src=x>\n```hatchmark";
    let (files, _) = report_files(hostile, Some("[out](x).csv"));
    let report = &files["reports/estimate.md"];
    assert!(!report.contains(hostile));
    assert!(report.contains("Every figure and its formula: \\[out\\]\\(x\\)\\.csv."));
    assert_eq!(
        report.matches("```hatchmark\n").count(),
        report.matches("\n```\n").count()
    );
}

#[test]
fn the_text_report_says_reads_without_a_warehouse_use_no_warehouse_compute() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &[]);
    let report = text(&inputs, &plan, &e);
    assert!(
        report.contains(
            "7 successful SELECTs were answered by the result cache or metadata and use no warehouse compute."
        ),
        "{report}"
    );
    assert!(
        report.contains(
            "Reads answered by the result cache\n   use no warehouse compute and are not counted."
        ),
        "{report}"
    );
}

#[test]
fn the_pdf_report_holds_no_sql_text_or_literals_and_names_no_udf() {
    let mut inputs = inputs(None);
    inputs.families[2]
        .exclusions
        .push(Exclusion::Construct("function ACME_SCORE".into()));
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let files = project(&inputs, &plan, &e, None);
    let all: String = files
        .iter()
        .map(|(_, contents)| contents.as_str())
        .collect();
    assert!(!all.contains("4111"));
    assert!(!all.to_lowercase().contains("from orders"));
    assert!(!all.to_lowercase().contains("rank("));
    assert!(!all.contains("ACME_SCORE"));
}

#[test]
#[ignore = "needs the hatchmark CLI on the PATH"]
fn hatchmark_prints_the_pdf_report() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());
    let dir = tempfile::tempdir().expect("temp dir");
    let out = dir.path().join("report.pdf");
    superheavy_estimate::pdf::check().expect("hatchmark runs");
    superheavy_estimate::pdf::render(
        &project(&inputs, &plan, &e, Some("superheavy-estimate.csv")),
        &out,
    )
    .expect("hatchmark prints the report");
    let pdf = std::fs::read(&out).expect("the PDF");
    assert!(pdf.starts_with(b"%PDF-"));
    let checked = dir.path().join("project");
    for (path, contents) in project(&inputs, &plan, &e, None) {
        let file = checked.join(path);
        std::fs::create_dir_all(file.parent().expect("parent")).expect("dir");
        std::fs::write(file, contents).expect("write");
    }
    let check = std::process::Command::new("hatchmark")
        .args(["check", "--strict", "--json", "--cwd"])
        .arg(&checked)
        .output()
        .expect("hatchmark check");
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stdout)
    );
}

#[test]
fn the_terminal_rounds_halves_up_as_the_pdf_report_does() {
    assert_eq!(fixed(12.5, 0), "13");
    assert_eq!(fixed(1.25, 1), "1.3");
    assert_eq!(fixed(30.4375, 2), "30.44");
    assert_eq!(fixed(-2.5, 0), "-3");
    assert_eq!(fixed(-0.04, 1), "0.0");
    let mut inputs = inputs(None);
    inputs.lookback.days = 1.25;
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &[]);
    let report = text(&inputs, &plan, &e);
    assert!(report.contains("(1.3 days)"), "{report}");
    assert!(report.contains("only 1.3 days of history"), "{report}");
}

#[test]
fn an_exact_half_percent_share_prints_the_same_in_the_terminal_and_the_pdf() {
    let mut inputs = inputs(None);
    for (family, (credits, queries)) in
        inputs
            .families
            .iter_mut()
            .zip([(1.5, 10), (3.0, 30), (3.0, 30), (4.5, 10)])
    {
        family.family.credits = credits;
        family.family.queries = queries;
    }
    let plan = plan(&inputs);
    let read_total: f64 = plan.shares.values().sum();
    assert_eq!(plan.shares[&Share::Served] / read_total, 0.125);
    let e = estimate(&inputs, &plan, &warehouses());
    let report = text(&inputs, &plan, &e);
    assert!(report.contains(" 13%"), "{report}");
    assert!(!report.contains(" 12%"), "{report}");
    let files: BTreeMap<String, String> = project(&inputs, &plan, &e, None).into_iter().collect();
    assert!(files["metrics/served_spend.yaml"].contains("type: percent\n  decimals: 0\n"));
}
