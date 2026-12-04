use std::sync::atomic::Ordering;

use superheavy_controller::{
    Config, ControllerError, CopyRecord, CopyResult, GuardCheck, GuardEvent,
};
use superheavy_core::ObjectStore;

use crate::sim::{CommitLog, Env, Faults, Rng, table};

fn seeds() -> u64 {
    if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        20_000
    } else {
        300
    }
}

async fn guard_events(env: &Env, name: &str) -> Vec<GuardEvent> {
    let mut events = Vec::new();
    for path in env
        .objects(&format!("_superheavy/guard/{}/", table(name).key()))
        .await
    {
        let object = env.store.healthy().get(&path).await.unwrap();
        events.push(serde_json::from_slice(&object.bytes).unwrap());
    }
    events
}

async fn copy_records(env: &Env, name: &str) -> Vec<CopyRecord> {
    let mut records = Vec::new();
    for path in env
        .objects(&format!("_superheavy/copies/{}/", table(name).key()))
        .await
    {
        let object = env.store.healthy().get(&path).await.unwrap();
        records.push(serde_json::from_slice(&object.bytes).unwrap());
    }
    records
}

#[tokio::test]
async fn watermarks_hold_the_guard_stays_quiet_and_tables_converge_over_random_schedules() {
    let mut claims = 0;
    let mut committed = 0;
    for seed in 0..seeds() {
        eprintln!("seed {seed}");
        let mut rng = Rng::new(seed);
        let names: Vec<String> = (0..2 + rng.below(4)).map(|i| format!("T{i}")).collect();
        let log = CommitLog::random(&mut rng, &names, 600);
        let env = Env::new(
            log,
            names.clone(),
            seed,
            Faults {
                poll_fail_percent: 15,
                short_poll_percent: 5,
                copy_fail_percent: 10,
                ..Faults::default()
            },
        );
        let ctl = env.controller(&env.store).await;
        while env.sim.now() <= env.sim.log.last_commit {
            match ctl.cycle().await {
                Ok(()) | Err(ControllerError::Poll(_) | ControllerError::UnexpectedPoll) => {}
                Err(e) => panic!("{e}"),
            }
            claims += env.assert_claims_hold().await;
        }
        env.sim.set_faults(Faults::default());
        for _ in 0..2 {
            ctl.cycle().await.unwrap();
            claims += env.assert_claims_hold().await;
        }
        env.assert_converged().await;
        assert_eq!(ctl.guard_events(), 0);
        assert!(env.objects("_superheavy/guard/").await.is_empty());
        assert!(env.objects("_superheavy/staging/").await.is_empty());
        for name in &names {
            committed += copy_records(&env, name)
                .await
                .iter()
                .filter(|r| r.result == CopyResult::Committed)
                .count();
        }
    }
    assert!(claims > 10 * seeds() as usize, "{claims} claims checked");
    assert!(
        committed > 3 * seeds() as usize,
        "{committed} copies committed"
    );
}

#[tokio::test]
async fn the_guard_fires_when_the_writer_drops_a_row() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 1, 2], true);
    log.create(0, "B", vec![], true);
    let env = Env::new(log, vec!["A".into(), "B".into()], 1, Faults::default());
    env.drop_row.store(true, Ordering::SeqCst);
    let ctl = env.controller(&env.store).await;
    ctl.cycle().await.unwrap();

    assert_eq!(ctl.guard_events(), 1);
    assert!(env.state("A").await.unwrap().copy.is_none());
    assert!(env.state("A").await.unwrap().needs_copy());
    assert!(env.state("B").await.unwrap().copy.is_some());
    let events = guard_events(&env, "A").await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].check, GuardCheck::Commit);
    assert_eq!((events[0].expected_rows, events[0].actual_rows), (3, 2));
    let records = copy_records(&env, "A").await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].result, CopyResult::Guard);
    assert_eq!(records[0].staged_rows, Some(3));
    assert!(env.objects("_superheavy/staging/").await.is_empty());

    env.drop_row.store(false, Ordering::SeqCst);
    for _ in 0..2 {
        ctl.cycle().await.unwrap();
    }
    env.assert_claims_hold().await;
    env.assert_converged().await;
    assert_eq!(ctl.guard_events(), 1);
}
#[tokio::test]
async fn the_guard_fires_when_a_copy_reads_another_instant_than_its_version() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    log.write(100, "A", vec![1, 2, 3]);
    let env = Env::new(
        log,
        vec!["A".into()],
        7,
        Faults {
            stale_read: 80,
            ..Faults::default()
        },
    );
    let ctl = env.controller(&env.store).await;
    while ctl.guard_events() == 0 && env.sim.now() < 400 {
        ctl.cycle().await.unwrap();
    }
    let events = guard_events(&env, "A").await;
    assert_eq!(ctl.guard_events(), 2);
    assert_eq!(
        events
            .iter()
            .map(|e| (e.check, e.expected_rows, e.actual_rows))
            .collect::<Vec<_>>(),
        vec![(GuardCheck::Poll, 2, 3), (GuardCheck::Staged, 3, 2)]
    );

    env.sim.set_faults(Faults::default());
    for _ in 0..2 {
        ctl.cycle().await.unwrap();
    }
    env.assert_claims_hold().await;
    env.assert_converged().await;
}

#[tokio::test]
async fn the_guard_withdraws_a_copy_when_a_later_poll_counts_other_rows_at_its_version() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    let env = Env::new(log, vec!["A".into()], 8, Faults::default());
    let ctl = env.controller(&env.store).await;
    for _ in 0..2 {
        ctl.cycle().await.unwrap();
    }
    env.assert_converged().await;

    env.sim.set_faults(Faults {
        miscount: true,
        ..Faults::default()
    });
    ctl.cycle().await.unwrap();
    let events = guard_events(&env, "A").await;
    assert_eq!(events[0].check, GuardCheck::Poll);
    assert_eq!((events[0].expected_rows, events[0].actual_rows), (2, 3));

    env.sim.set_faults(Faults::default());
    for _ in 0..2 {
        ctl.cycle().await.unwrap();
    }
    env.assert_claims_hold().await;
    env.assert_converged().await;
}

/// The faults that fire the poll and staged guards above stay silent when the polls carry no
/// row count: an unknown count is no expectation.
#[tokio::test]
async fn a_poll_without_a_row_count_never_fires_the_guard() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    log.write(100, "A", vec![1, 2, 3]);
    let env = Env::new(
        log,
        vec!["A".into()],
        7,
        Faults {
            stale_read: 80,
            miscount: true,
            uncounted: true,
            ..Faults::default()
        },
    );
    let ctl = env.controller(&env.store).await;
    while env.sim.now() < 400 {
        ctl.cycle().await.unwrap();
    }
    assert_eq!(ctl.guard_events(), 0);
    assert!(guard_events(&env, "A").await.is_empty());
    assert!(
        copy_records(&env, "A")
            .await
            .iter()
            .any(|r| r.result != CopyResult::Guard)
    );
}

#[tokio::test]
async fn an_ineligible_table_is_skipped_until_its_version_changes() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], false);
    log.create(500, "A", vec![2, 3], true);
    let env = Env::new(log, vec!["A".into()], 3, Faults::default());
    let ctl = env.controller(&env.store).await;
    while env.sim.now() < 400 {
        ctl.cycle().await.unwrap();
    }
    let records = copy_records(&env, "A").await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].result, CopyResult::Ineligible);
    assert_eq!(env.objects("_superheavy/eligibility/").await.len(), 1);

    while env.sim.now() <= 500 {
        ctl.cycle().await.unwrap();
    }
    ctl.cycle().await.unwrap();
    ctl.cycle().await.unwrap();
    env.assert_claims_hold().await;
    env.assert_converged().await;
    let committed = copy_records(&env, "A").await;
    assert_eq!(committed.len(), 2);
    assert!(committed.iter().any(|r| r.result == CopyResult::Committed
        && r.staged_rows == Some(2)
        && r.staged_bytes == Some(16)));
}

#[tokio::test]
async fn a_second_poller_stops_the_first() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], true);
    log.write(200, "A", vec![1, 2]);
    let env = Env::new(log, vec!["A".into()], 5, Faults::default());
    let first = env.controller(&env.store).await;
    first.cycle().await.unwrap();
    let second = env.controller(&env.store).await;
    second.cycle().await.unwrap();
    assert!(matches!(
        first.cycle().await,
        Err(ControllerError::AnotherPoller)
    ));
    assert!(matches!(
        first.cycle().await,
        Err(ControllerError::AnotherPoller)
    ));
    while env.sim.now() <= 200 {
        second.cycle().await.unwrap();
    }
    second.cycle().await.unwrap();
    second.cycle().await.unwrap();
    env.assert_claims_hold().await;
    env.assert_converged().await;
}

#[tokio::test]
async fn an_ineligible_table_is_judged_again_under_new_rules() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], false);
    let env = Env::new(log, vec!["A".into()], 4, Faults::default());
    let judged = async |rules: &str| {
        let ctl = env
            .controller_with(&env.store, Config::new(rules.into()))
            .await;
        for _ in 0..3 {
            ctl.cycle().await.unwrap();
        }
        copy_records(&env, "A").await.len()
    };
    assert_eq!(judged("1").await, 1);
    assert_eq!(judged("1").await, 1);
    assert_eq!(judged("2").await, 2);
}

async fn transient_swap_run(seed: u64, bracket: bool) -> Result<(), String> {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], true);
    log.create(0, "S", vec![7], false);
    log.write(40, "A", vec![1, 2]);
    log.swap(60, "A", "S");
    log.swap(70, "A", "S");
    let env = Env::new(
        log,
        vec!["A".into()],
        seed,
        Faults {
            judge_lag: 10,
            bracket,
            ..Faults::default()
        },
    );
    let ctl = env.controller(&env.store).await;
    while env.sim.now() <= 600 {
        ctl.cycle().await.map_err(|e| format!("cycle: {e}"))?;
    }
    for _ in 0..50 {
        ctl.cycle().await.unwrap();
    }
    let state = env.state("A").await.unwrap();
    let copied = state.copy.and_then(|c| c.source_version);
    if copied != Some(crate::sim::version(env.sim.log.current("A").unwrap())) {
        return Err(format!(
            "seed {seed}: A is eligible but its copy is {copied:?}"
        ));
    }
    Ok(())
}

#[tokio::test]
async fn a_swap_during_the_eligibility_judgement_never_skips_an_eligible_table() {
    let seeds = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        2_000
    } else {
        200
    };
    let mut unbracketed = 0;
    for seed in 0..seeds {
        if let Err(e) = transient_swap_run(seed, true).await {
            panic!("{e}");
        }
        unbracketed += usize::from(transient_swap_run(seed, false).await.is_err());
    }
    assert!(unbracketed > 0, "the unbracketed adapter never misjudged A");
}

#[tokio::test]
async fn a_wrong_ineligible_verdict_is_cleared_after_the_rejudgement_interval() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    let env = Env::new(
        log,
        vec!["A".into()],
        9,
        Faults {
            misjudge: true,
            ..Faults::default()
        },
    );
    let ctl = env
        .controller_with(
            &env.store,
            Config {
                rejudge_ineligible_after: std::time::Duration::from_nanos(500),
                ..Config::new("1".into())
            },
        )
        .await;
    ctl.cycle().await.unwrap();
    env.sim.set_faults(Faults::default());
    let judged_at = env.sim.now();
    while env.sim.now() < judged_at + 400 {
        ctl.cycle().await.unwrap();
    }
    let records = copy_records(&env, "A").await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].result, CopyResult::Ineligible);
    assert!(env.state("A").await.unwrap().copy.is_none());

    while env.sim.now() < judged_at + 600 {
        ctl.cycle().await.unwrap();
    }
    ctl.cycle().await.unwrap();
    env.assert_claims_hold().await;
    env.assert_converged().await;
}
