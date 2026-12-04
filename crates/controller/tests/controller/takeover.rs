use std::time::Duration;

use superheavy_controller::Config;
use superheavy_core::{SourceInstant, Watermark};

use crate::sim::{CommitLog, Env, Faults};

fn scenario() -> Env {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    Env::new(log, vec!["A".into()], 3, Faults::default())
}

async fn equal_at(env: &Env) -> Vec<i64> {
    let Some(Watermark::Copied { equal_at, .. }) = env.watermark("A").await else {
        panic!("A has no copy");
    };
    equal_at.into_iter().map(|t| t.0).collect()
}

#[tokio::test]
async fn a_poll_that_may_not_confirm_adds_no_confirmation() {
    let env = scenario();
    env.sim.set_faults(Faults {
        unconfirmed: true,
        ..Faults::default()
    });
    let ctl = env.controller(&env.store).await;
    for _ in 0..3 {
        ctl.cycle().await.unwrap();
    }
    let read_at = env.state("A").await.unwrap().copy.unwrap().read_at.0;
    assert_eq!(equal_at(&env).await, vec![read_at]);

    env.sim.set_faults(Faults::default());
    ctl.cycle().await.unwrap();
    let latest = env.latest().await.unwrap();
    assert_eq!(
        equal_at(&env).await,
        vec![read_at, latest.tables[&crate::sim::table("A")].at.0]
    );
}

#[tokio::test]
async fn a_takeover_holds_back_confirmations_until_the_earlier_polls_time_out() {
    let env = scenario();
    let first = env.controller(&env.store).await;
    for _ in 0..2 {
        first.cycle().await.unwrap();
    }
    let earlier = env.latest().await.unwrap();
    let copied = env.state("A").await.unwrap().copy.unwrap();

    let timeout = Duration::from_millis(200);
    let successor = env
        .controller_timed(
            &env.store,
            Config {
                poll_timeout: timeout,
                ..Config::new("1".into())
            },
        )
        .await;
    successor.poll().await.unwrap();
    let held = env.latest().await.unwrap();
    assert_eq!(held.in_flight_since, Some(earlier.requested_at));
    assert_eq!(equal_at(&env).await, vec![copied.read_at.0]);
    successor.poll().await.unwrap();
    assert_eq!(
        env.latest().await.unwrap().in_flight_since,
        Some(earlier.requested_at),
        "the hold ended before the earlier poller's polls timed out"
    );

    tokio::time::sleep(timeout).await;
    successor.poll().await.unwrap();
    assert_eq!(env.latest().await.unwrap().in_flight_since, None);
    let state = env.state("A").await.unwrap();
    assert!(
        state.needs_copy(),
        "the hold ended without giving up on the earlier poller's polls"
    );
    assert_eq!(
        state.changed_at,
        Some(SourceInstant(
            earlier.requested_at.0.max(copied.opened_at.0 + 1)
        ))
    );
    successor.cycle().await.unwrap();
    successor.cycle().await.unwrap();
    env.assert_claims_hold().await;
    env.assert_converged().await;
}
