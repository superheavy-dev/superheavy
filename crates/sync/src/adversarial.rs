use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime};

use superheavy_core::selection::{
    CostModel, Decision, Family, Lists, Policy, Selection, TableFacts, select,
};
use superheavy_core::{SourceId, TableRef};
use superheavy_snowflake::parse_table_name;

use crate::auto::{Change, Proposal, decide};

fn source() -> SourceId {
    SourceId("acct".into())
}

fn t(name: &str) -> TableRef {
    parse_table_name(&source(), name).unwrap()
}

fn model() -> CostModel {
    CostModel {
        credit_price_usd: 4.0,
        credits_per_hour: 1.0,
        unload_bytes_per_second: 22e9 / 60.0,
        resume_minimum_seconds: 60.0,
        poll_interval_seconds: 20.0,
    }
}

fn select_a(policy_on_a: Policy, lists: &Lists) -> Selection {
    let families = vec![Family {
        id: "reads_a".into(),
        tables: [t("DB.S.A")].into(),
        queries: 10,
        credits: 5.0,
        predicates: vec![],
        unsupported: vec![],
    }];
    let facts = vec![TableFacts {
        table: t("DB.S.A"),
        bytes: 1_000,
        writes: 1,
        policy: policy_on_a,
        ineligible: vec![],
    }];
    select(&families, &facts, lists, &model(), 1.0)
}

fn proposal(selection: &Selection, pins: &BTreeSet<TableRef>) -> Proposal {
    Proposal::from_selections(
        ("f".into(), "t".into()),
        4.0,
        100.0,
        selection,
        selection,
        pins,
        &[t("DB.S.A")].into(),
        &BTreeSet::new(),
        &BTreeMap::new(),
        crate::describe::describe_block,
    )
}

#[test]
fn a_policy_attached_after_a_table_is_copied_evicts_it_at_once_even_when_pinned() {
    let first = select_a(Policy::None, &Lists::default());
    assert!(matches!(
        first.tables[&t("DB.S.A")].decision,
        Decision::Selected(_)
    ));
    let protected = select_a(
        Policy::Protected(vec!["masking policy DB.S.MP".into()]),
        &Lists::default(),
    );
    let copied = BTreeMap::from([(t("DB.S.A"), SystemTime::now())]);
    for pins in [BTreeSet::new(), BTreeSet::from([t("DB.S.A")])] {
        let changes = decide(
            &copied,
            &proposal(&protected, &pins),
            SystemTime::now(),
            Duration::from_secs(86_400),
            None,
        );
        assert!(
            matches!(&changes[..], [Change::Evict { table, reason }]
                if *table == t("DB.S.A") && reason.contains("protected by masking policy DB.S.MP")),
            "{changes:?}"
        );
    }
}

#[test]
fn an_excluded_table_written_the_way_snowflake_users_type_it_is_excluded() {
    let mut lists = Lists::default();
    lists
        .exclude
        .insert(parse_table_name(&source(), "db.s.a").unwrap());
    let selection = select_a(Policy::None, &lists);
    assert!(
        !matches!(
            selection.tables[&t("DB.S.A")].decision,
            Decision::Selected(_)
        ),
        "exclude = [\"db.s.a\"] names DB.S.A in Snowflake, but the selection still copies it"
    );
}
