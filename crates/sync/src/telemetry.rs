//! What superheavy sync reports to telemetry.

use std::collections::BTreeSet;
use std::time::Duration;

use superheavy_core::Ineligible;
use superheavy_core::selection::{Block, Decision, Policy, Selection};
use superheavy_telemetry::{Beat, SyncHeartbeat, SyncPlan, object_kind, source_type};

use crate::plan::Plan;

fn label(value: impl serde::Serialize) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| "other".into())
}

fn block_reasons(blocks: &[Block]) -> BTreeSet<String> {
    let mut reasons = BTreeSet::new();
    for block in blocks {
        match block {
            Block::Excluded => {
                reasons.insert("excluded".into());
            }
            Block::Unlisted => {
                reasons.insert("unlisted".into());
            }
            Block::Policy(Policy::Protected(_)) => {
                reasons.insert("policy_protected".into());
            }
            Block::Policy(Policy::Unreadable(_)) => {
                reasons.insert("policy_unreadable".into());
            }
            Block::Policy(Policy::None) => {}
            Block::Ineligible(list) => {
                reasons.extend(list.iter().map(|reason| match reason {
                    Ineligible::Precision { .. } => "precision".into(),
                    Ineligible::Collation { .. } => "collation".into(),
                    Ineligible::UnsupportedType { source_type: t, .. } => {
                        format!("unsupported_type:{}", source_type(t))
                    }
                    Ineligible::UnsupportedObject { kind } => {
                        format!("unsupported_object:{}", object_kind(kind))
                    }
                    Ineligible::CaseCollision { .. } => "case_collision".into(),
                }));
            }
        }
    }
    reasons
}

/// The counts of a finished plan, as sent.
pub(crate) fn plan_event(selection: &Selection, plan: &Plan, days: u32) -> SyncPlan {
    let mut event = SyncPlan {
        days,
        tables_listed: selection.tables.len() as u64,
        families: plan.families.len() as u64,
        incomplete_sibling_census: plan.incomplete_sibling_census.is_some(),
        ..Default::default()
    };
    for choice in selection.tables.values() {
        match &choice.decision {
            Decision::Selected(_) => event.tables_selected += 1,
            Decision::NotSelected => event.tables_not_selected += 1,
            Decision::Blocked(blocks) => {
                event.tables_blocked += 1;
                for reason in block_reasons(blocks) {
                    *event.block_reasons.entry(reason).or_default() += 1;
                }
            }
        }
    }
    for family in &plan.families {
        *event
            .family_outcomes
            .entry(label(family.outcome))
            .or_default() += 1;
    }
    event
}

/// Runs MIRROR, handing HEARTBEAT a heartbeat when it starts, every EVERY while it runs and when
/// it ends, however it ends.
pub(crate) async fn with_heartbeats<T>(
    tables: u64,
    every: Duration,
    heartbeat: impl Fn(SyncHeartbeat),
    mirror: impl Future<Output = T>,
) -> T {
    let started = tokio::time::Instant::now();
    let beat = |reason| {
        heartbeat(SyncHeartbeat {
            reason,
            uptime_s: started.elapsed().as_secs(),
            tables,
        })
    };
    beat(Beat::Start);
    let daily = async {
        let mut ticks = tokio::time::interval_at(started + every, every);
        loop {
            ticks.tick().await;
            beat(Beat::Daily);
        }
    };
    let outcome = tokio::select! {
        outcome = mirror => outcome,
        _ = daily => unreachable!("heartbeats never end"),
    };
    beat(Beat::Stop);
    outcome
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use superheavy_core::selection::{Selected, TableChoice};

    use super::*;

    #[test]
    fn block_reasons_carry_kinds_not_names() {
        use superheavy_core::{Ident, SourceId, TableRef};
        let table = |name: &str| TableRef {
            source: SourceId("ACME-SECRET".into()),
            path: ["DB", "S", name].map(|p| Ident(p.into())).to_vec(),
        };
        let choice = |decision| TableChoice {
            decision,
            families: Vec::new(),
            removed_credits_per_day: 0.0,
            sync: None,
            ratio: None,
            layout: Default::default(),
        };
        let selection = Selection {
            tables: BTreeMap::from([
                (table("A"), choice(Decision::Selected(Selected::Included))),
                (table("B"), choice(Decision::NotSelected)),
                (
                    table("C"),
                    choice(Decision::Blocked(vec![
                        Block::Policy(Policy::Protected(vec!["ACME.MASK_SSN".into()])),
                        Block::Ineligible(vec![
                            Ineligible::UnsupportedType {
                                column: Ident("SECRET_COL".into()),
                                source_type: "GEOGRAPHY".into(),
                            },
                            Ineligible::UnsupportedObject {
                                kind: "ACME_THING".into(),
                            },
                        ]),
                    ])),
                ),
            ]),
            families: Vec::new(),
        };
        let plan: Plan = serde_json::from_value(serde_json::json!({
            "generated_at": "2026-12-04T00:00:00Z",
            "source": "ACME-SECRET",
            "window": { "from": "a", "to": "b", "days": 7 },
            "cost_model": {
                "credit_price_usd": 3.0, "sync_warehouse": "ACME_WH", "credits_per_hour": 1.0,
                "unload_bytes_per_second": 1.0, "resume_minimum_seconds": 60.0,
                "poll_interval_seconds": 20.0, "stop_ratio": 2.0
            },
            "include": [], "exclude": [], "not_priced": [], "tables": [], "families": []
        }))
        .expect("plan");
        let event = plan_event(&selection, &plan, 7);
        assert_eq!(
            (
                event.tables_selected,
                event.tables_not_selected,
                event.tables_blocked
            ),
            (1, 1, 1)
        );
        assert_eq!(
            event.block_reasons.keys().collect::<Vec<_>>(),
            [
                "policy_protected",
                "unsupported_object:other",
                "unsupported_type:geography"
            ]
        );
        let event = superheavy_telemetry::Event::SyncPlan(event);
        assert!(superheavy_telemetry::matches_schema(&event));
        let sent = serde_json::to_string(&event).expect("json");
        for name in ["ACME", "MASK", "SECRET", "GEOGRAPHY"] {
            assert!(!sent.contains(name), "{name}: {sent}");
        }
    }

    async fn beats_of<T>(mirror: impl Future<Output = T>) -> (T, Vec<(Beat, u64, u64)>) {
        let beats = std::cell::RefCell::new(Vec::new());
        let outcome = with_heartbeats(
            3,
            Duration::from_secs(24 * 60 * 60),
            |beat| {
                let event = superheavy_telemetry::Event::SyncHeartbeat(beat.clone());
                assert!(superheavy_telemetry::matches_schema(&event), "{event:?}");
                beats
                    .borrow_mut()
                    .push((beat.reason, beat.uptime_s, beat.tables));
            },
            mirror,
        )
        .await;
        (outcome, beats.into_inner())
    }

    #[tokio::test(start_paused = true)]
    async fn a_running_daemon_beats_when_it_starts_once_a_day_and_when_it_stops() {
        let mirror = async {
            tokio::time::sleep(Duration::from_secs(2 * 86_400 + 3_600)).await;
            7
        };
        let (outcome, beats) = beats_of(mirror).await;
        assert_eq!(outcome, 7);
        assert_eq!(
            beats,
            [
                (Beat::Start, 0, 3),
                (Beat::Daily, 86_400, 3),
                (Beat::Daily, 172_800, 3),
                (Beat::Stop, 176_400, 3),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_daemon_that_fails_at_once_still_beats_its_stop() {
        let mirror = async { Err::<(), _>("store unreachable") };
        let (outcome, beats) = beats_of(mirror).await;
        assert_eq!(outcome, Err("store unreachable"));
        assert_eq!(beats, [(Beat::Start, 0, 3), (Beat::Stop, 0, 3)]);
    }
}
