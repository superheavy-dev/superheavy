use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::{ClassKey, CurrentRole, class_version};

/// The rows of table A by region, and the live REGION_ROLES mapping after a change the policy
/// poller has not read yet: NORTH -> role NORTH was added. The policy is the region body
/// `IS_ROLE_IN_SESSION('ADMIN') OR EXISTS (SELECT 1 FROM REGION_ROLES m WHERE m.region = r AND
/// IS_ROLE_IN_SESSION(m.role_name))`. Written by hand, independent of the code under test.
const ROW_REGIONS: [&str; 3] = ["EAST", "WEST", "NORTH"];
const LIVE_MAPPING: [(&str, &str); 3] = [("EAST", "EAST"), ("WEST", "WEST"), ("NORTH", "NORTH")];

/// Roles each serve-as role holds with secondary roles off (its own hierarchy).
fn held(current: &str) -> &'static [&'static str] {
    match current {
        "BI_NORTH" => &["NORTH"],
        "BI_EAST" | "BI_EAST_2" => &["EAST"],
        "BI_WEST" => &["WEST"],
        _ => &[],
    }
}

fn live_hierarchy(current: &str, tested: &str, _: bool) -> bool {
    held(current).contains(&tested)
}

/// What a session of `role` alone reads under the live mapping.
fn oracle_rows(role: &str) -> BTreeSet<&'static str> {
    let held = held(role);
    ROW_REGIONS
        .into_iter()
        .filter(|region| {
            held.contains(&"ADMIN")
                || LIVE_MAPPING
                    .iter()
                    .any(|(r, mapped)| r == region && held.contains(mapped))
        })
        .collect()
}

#[tokio::test]
async fn an_unpolled_mapping_change_never_stages_one_copy_for_roles_that_read_different_rows() {
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = class_source(live_hierarchy, class_state(&t, false, "5", "h1")).await;
    let polled = version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
    let copies = source
        .class_copies(&t, &roles(&["BI_NORTH", "BI_PLAIN"]), staging)
        .await
        .unwrap();
    let reads_mapping = requests
        .lock()
        .unwrap()
        .iter()
        .any(|sql| sql.contains("REGION_ROLES"));
    for class in &copies {
        let Ok(copy) = &class.copy else { continue };
        let CopyOutcome::Staged(staged) = &copy.outcome else {
            continue;
        };
        let rows: BTreeMap<&str, BTreeSet<&str>> = class
            .roles
            .iter()
            .map(|r| (r.0.as_str(), oracle_rows(&r.0)))
            .collect();
        let distinct: BTreeSet<_> = rows.values().collect();
        eprintln!(
            "class {:?}: roles {:?}, live rows per role {rows:?}, staged.after == \
             class_version(current poll, K): {}, copy read REGION_ROLES: {reads_mapping}",
            class.key,
            class.roles,
            staged.after == class_version(&polled, &class.key),
        );
        assert_eq!(
            distinct.len(),
            1,
            "one staged copy under {:?} serves roles that read different rows: {rows:?}",
            class.roles[0]
        );
    }
}

#[tokio::test]
async fn an_ambiguous_mapping_version_never_stages_a_shared_copy_for_different_rows() {
    rejects_shared_mapping(true).await;
}

#[tokio::test]
async fn a_mapping_missing_from_the_census_is_not_assumed_unique() {
    rejects_shared_mapping(false).await;
}

async fn rejects_shared_mapping(census_contains_mapping: bool) {
    let t = table("M2_ADAPTER", "A");
    let (source, _) = class_source_with_mapping_sibling(
        live_hierarchy,
        |_, _, _| false,
        class_state(&t, false, "7", "h1"),
        true,
        census_contains_mapping,
    )
    .await;
    assert_eq!(oracle_rows("BI_NORTH"), BTreeSet::from(["NORTH"]));
    assert!(oracle_rows("BI_PLAIN").is_empty());
    let copies = source
        .class_copies(&t, &roles(&["BI_NORTH", "BI_PLAIN"]), staging)
        .await;
    if let Ok(copies) = copies {
        assert!(
            copies.iter().all(|class| {
                class.roles.len() <= 1
                    || !matches!(
                        class.copy,
                        Ok(crate::ClassCopy {
                            outcome: CopyOutcome::Staged(_),
                            ..
                        })
                    )
            }),
            "the shared mapping metadata did not identify its row set: {copies:?}"
        );
    }
}

#[tokio::test]
async fn a_role_change_after_one_class_copied_fails_only_the_later_class() {
    fn east_gains_west(current: &str, tested: &str, after_copy: bool) -> bool {
        live_hierarchy(current, tested, after_copy)
            || (after_copy && current == "BI_EAST" && tested == "WEST")
    }
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = class_source(east_gains_west, class_state(&t, false, "7", "h1")).await;
    let copies = source
        .class_copies(&t, &roles(&["BI_EAST", "BI_WEST"]), staging)
        .await
        .unwrap();
    let outcome: Vec<(Vec<Ident>, bool)> = copies
        .iter()
        .map(|c| (c.roles.clone(), c.copy.is_ok()))
        .collect();
    assert_eq!(
        outcome,
        [(roles(&["BI_WEST"]), true), (roles(&["BI_EAST"]), false)]
    );
    assert!(matches!(
        &copies[1].copy,
        Err(SourceError::ClassChanged(role)) if role.0 == "BI_EAST"
    ));
    let unloads = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|sql| sql.starts_with("COPY INTO"))
        .count();
    assert_eq!(unloads, 2);
}

#[test]
fn class_versions_differ_for_every_key_and_version() {
    let map = |pairs: &[(&str, bool)]| -> BTreeMap<String, bool> {
        pairs.iter().map(|(r, b)| (r.to_string(), *b)).collect()
    };
    let in_sessions = [
        map(&[]),
        map(&[("", false)]),
        map(&[("", true)]),
        map(&[("EAST", false)]),
        map(&[("EAST", true)]),
        map(&[("east", true)]),
        map(&[("EAST", true), ("WEST", false)]),
        map(&[("EAST\",\"WEST", true)]),
        map(&[("kind", true)]),
        map(&[("O'Brien\\", true)]),
    ];
    let currents = [
        CurrentRole::Untested,
        CurrentRole::Other,
        CurrentRole::Named(String::new()),
        CurrentRole::Named("other".into()),
        CurrentRole::Named("Other".into()),
        CurrentRole::Named("untested".into()),
        CurrentRole::Named("EAST".into()),
    ];
    let versions = [
        SourceVersion::new(Vec::new()),
        SourceVersion::new(b"class".to_vec()),
        SourceVersion::new(vec![0; 32]),
        SourceVersion::new(vec![1; 32]),
    ];
    let mut seen = BTreeSet::new();
    let mut count = 0;
    for version in &versions {
        seen.insert(version.as_bytes().to_vec());
        count += 1;
        for in_session in &in_sessions {
            for current in &currents {
                let key = ClassKey {
                    in_session: in_session.clone(),
                    current_role: current.clone(),
                    database_roles_in_session: Default::default(),
                };
                seen.insert(class_version(version, &key).as_bytes().to_vec());
                count += 1;
            }
        }
    }
    assert_eq!(seen.len(), count);
}

static MAPPING_CHANGED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn changes_mapping_during_unload(current: &str, tested: &str, after_copy: bool) -> bool {
    if after_copy {
        MAPPING_CHANGED.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    live_hierarchy(current, tested, after_copy)
}

fn token_after_unload(_: &str) -> &'static str {
    match MAPPING_CHANGED.load(std::sync::atomic::Ordering::SeqCst) {
        false => "7",
        true => "8",
    }
}

#[tokio::test]
async fn a_mapping_change_during_the_unload_stages_no_class() {
    let t = table("M2_ADAPTER", "A");
    let mut account = created_at(one_table_account("A", false), "0.000000100");
    let tables = account.schema_tables.as_mut().unwrap();
    let column = |name: &str| tables.columns.iter().position(|c| c == name).unwrap();
    let (name, created_on) = (column("name"), column("created_on"));
    let mut mapping = tables.rows[0].clone();
    mapping[name] = Some("REGION_ROLES".into());
    mapping[created_on] = Some("0.000000001".into());
    tables.rows.push(mapping);
    account.account_tables = with_dropped_on(tables.clone());
    let (source, requests) = source(Account {
        in_session: changes_mapping_during_unload,
        token: token_after_unload,
        ..account
    })
    .await;
    let source = source.with_policy_states(Duration::from_secs(60));
    superheavy_core::policy::PolicyStates::new(&source.store)
        .write(&class_state(&t, false, "7", "h1"))
        .await
        .unwrap();
    let copies = source
        .class_copies(&t, &roles(&["BI_EAST"]), staging)
        .await
        .unwrap();
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql.starts_with("COPY INTO"))
    );
    assert!(
        matches!(
            &copies[0].copy,
            Err(SourceError::Policies { reason, .. }) if reason.contains("changed since")
        ),
        "{:?}",
        copies[0].copy
    );
}
