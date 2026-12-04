use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::rightsizing::{AutoSuspend, Billing, Stretch, Verdict, Warehouse};
use superheavy_core::selection::{Family, Policy};
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_estimate::report::{csv, rows, text};
use superheavy_estimate::{Commitment, CreditPrice, Inputs, Share, estimate, plan};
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
                    attributed_compute: 2.6,
                    cloud_services: 0.3,
                },
                WarehouseCredits {
                    warehouse: "ETL_WH".into(),
                    compute: 6.0,
                    attributed_compute: 3.5,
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
        credits_per_hour: 1.0,
    }
}

fn warehouses() -> Vec<Warehouse> {
    vec![
        Warehouse {
            name: "BI_WH".into(),
            metered_compute: 4.0,
            attributed_compute: 2.5,
            auto_suspend: AutoSuspend::Seconds(60),
            billing: Billing::Uptime,
            stretches: vec![s(0, 100, false), s(1000, 1010, true), s(2000, 2100, false)],
        },
        Warehouse {
            name: "ETL_WH".into(),
            metered_compute: 6.0,
            attributed_compute: 3.5,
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
    approx(plan.sync_credits_per_day, 60.0 / 3600.0);
}

#[test]
fn net_savings_follow_the_documented_formula() {
    let inputs = inputs(None);
    let plan = plan(&inputs);
    let e = estimate(&inputs, &plan, &warehouses());

    approx(e.spend.reads, 2.0);
    approx(e.spend.other_queries, 4.0);
    approx(e.spend.unattributed, 0.1);
    approx(e.spend.idle, 10.0 - 6.1);
    approx(e.spend.cloud_services, 0.5);
    approx(e.spend.other_services, 1.0);

    let avoided = 4.0 * (1.0 - (175.0 + 175.0) / (175.0 + 85.0 + 175.0));
    approx(e.avoided_compute, avoided);
    assert_eq!(e.warehouses[0].verdict, Verdict::RunsLess);
    assert_eq!(e.warehouses[1].verdict, Verdict::Unchanged);

    let compute_left = 1.0 - avoided / 10.0;
    let sync_per_day = 60.0 / 3600.0;
    let day_one = (1.0 * (1.0 - 0.15 / 1.2) + 0.0023) - 0.1 * (5.0 * compute_left + sync_per_day);
    approx(e.cloud_services_saved, 0.5 - day_one);

    let sync_per_month = sync_per_day * 30.4375;
    approx(e.sync_credits_per_month, sync_per_month);
    let infrastructure = (2.0 * 0.196 + 0.0225) * 730.0 + 10.0 * 0.023;
    approx(e.infrastructure_usd_per_month, infrastructure);
    let low = 4.0 * (1.0 - 320.0 / 390.0);
    let high = 4.0 * (1.0 - 380.0 / 480.0);
    approx(e.avoided_compute_range.low, low);
    approx(e.avoided_compute_range.high, high);
    let net = e.net_usd_per_month(3.0);
    approx(
        net.low,
        (low * MONTHS - 2.0 * sync_per_month) * 3.0 - infrastructure,
    );
    approx(
        net.high,
        ((high + 0.5 - day_one) * MONTHS - sync_per_month) * 3.0 - infrastructure,
    );
    assert!(net.low < 0.0 && net.low < net.high);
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
        "unattributed",
        "idle",
        "cloud_services",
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
