use std::collections::BTreeMap;

use superheavy_core::selection::{CostModel, Family, Lists, Policy, TableFacts, select};
use superheavy_core::{SourceId, TableRef};
use superheavy_snowflake::{ListedTable, Window, parse_table_name};

use crate::plan::{Inputs, Plan, TableDecision, build};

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

fn plan_with(policy_on_a: Policy, lists: &Lists) -> Plan {
    let families = vec![Family {
        id: "reads_a".into(),
        tables: [t("DB.S.A")].into(),
        queries: 10,
        credits: 5.0,
        predicates: vec![],
        unsupported: vec![],
    }];
    let listed: BTreeMap<TableRef, ListedTable> = [(
        t("DB.S.A"),
        ListedTable {
            table: t("DB.S.A"),
            created_on: "a0".into(),
            rows: 10,
            bytes: 1_000,
            retention_days: 1,
            ineligible: vec![],
        },
    )]
    .into();
    let facts = vec![TableFacts {
        table: t("DB.S.A"),
        bytes: 1_000,
        writes: 1,
        policy: policy_on_a,
        ineligible: vec![],
    }];
    let selection = select(&families, &facts, lists, &model(), 1.0);
    build(
        &selection,
        &Inputs {
            generated_at: "now".into(),
            source: &source(),
            window: &Window {
                from: "f".into(),
                to: "t".into(),
                days: 1,
            },
            model: &model(),
            sync_warehouse: "WH",
            lists,
            listed: &listed,
            siblings: &Ok(Default::default()),
            unattributed_queries: 0,
        },
    )
}

fn a(plan: &Plan) -> &crate::plan::PlanTable {
    plan.tables.iter().find(|x| x.table == "DB.S.A").unwrap()
}

#[test]
fn a_policy_attached_after_approval_drops_the_approval_on_replan() {
    let mut first = plan_with(Policy::None, &Lists::default());
    assert_eq!(a(&first).decision, TableDecision::Selected);
    first.approve(&["DB.S.A".into()], "t1", "r1").unwrap();

    let mut replan = plan_with(
        Policy::Protected(vec!["masking policy DB.S.MP".into()]),
        &Lists::default(),
    );
    let dropped = replan.carry_approvals(&first);
    assert_eq!(a(&replan).decision, TableDecision::Blocked);
    assert!(
        a(&replan).approved.is_none(),
        "a blocked, policy-protected table still carries an approval; dropped = {dropped:?}"
    );
}

#[test]
fn approve_refuses_a_table_whose_decision_was_edited_in_the_file() {
    let mut plan = plan_with(
        Policy::Protected(vec!["masking policy DB.S.MP".into()]),
        &Lists::default(),
    );
    let mut value = serde_json::to_value(&plan).unwrap();
    value["tables"][0]["decision"] = "selected".into();
    plan = serde_json::from_value(value).unwrap();
    assert!(
        plan.approve(&["DB.S.A".into()], "t1", "r1").is_err(),
        "approve trusts a hand-edited decision for a protected table"
    );
}

#[test]
fn a_replan_drops_the_approval_of_a_row_that_is_no_longer_selected() {
    let mut first = plan_with(Policy::None, &Lists::default());
    first.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
    let mut replan = plan_with(Policy::None, &Lists::default());
    replan.tables[0].decision = TableDecision::NotSelected;
    assert_eq!(replan.carry_approvals(&first), ["DB.S.A"]);
    assert!(replan.tables[0].approved.is_none());
}
#[test]
fn an_excluded_table_written_the_way_snowflake_users_type_it_is_excluded() {
    let mut lists = Lists::default();
    lists
        .exclude
        .insert(parse_table_name(&source(), "db.s.a").unwrap());
    let plan = plan_with(Policy::None, &lists);
    assert_ne!(
        a(&plan).decision,
        TableDecision::Selected,
        "--exclude db.s.a names DB.S.A in Snowflake, but the plan still selects it; exclude list = {:?}",
        plan.exclude
    );
}

#[test]
fn a_changed_layout_is_a_different_plan_and_needs_approval() {
    let mut first = plan_with(Policy::None, &Lists::default());
    first.tables[0].layout.sort_by = vec!["ID".into()];
    first.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
    let mut second = plan_with(Policy::None, &Lists::default());
    second.tables[0].layout.sort_by = vec!["AMOUNT".into()];
    assert_ne!(
        super::revision_of(&serde_json::to_vec(&first).unwrap()),
        super::revision_of(&serde_json::to_vec(&second).unwrap())
    );
    second.carry_approvals(&first);
    assert!(
        a(&second).approved.is_none(),
        "changed plan retained approval {:?}",
        a(&second).approved
    );
}

#[test]
fn a_table_selected_for_another_reason_needs_approval_again() {
    let mut first = plan_with(Policy::None, &Lists::default());
    first.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
    assert_eq!(first.tables[0].approved.as_ref().unwrap().revision, "r1");
    let mut same = plan_with(Policy::None, &Lists::default());
    assert!(same.carry_approvals(&first).is_empty());
    let mut second = plan_with(Policy::None, &Lists::default());
    second.tables[0].selected_for = Some("included".into());
    assert_eq!(second.carry_approvals(&first), ["DB.S.A"]);
    assert!(a(&second).approved.is_none());
}
