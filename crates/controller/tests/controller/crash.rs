use std::collections::BTreeSet;

use superheavy_controller::{ControllerError, CopyRecord, CopyResult};
use superheavy_core::ObjectStore;
use superheavy_core::SourceVersion;

use crate::sim::{CommitLog, Ctl, Env, Faults};

const QUIET: i64 = 300;

fn scenario() -> Env {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2, 3], true);
    log.create(0, "B", vec![5], true);
    log.create(0, "C", vec![9, 9], true);
    log.write(40, "A", vec![1, 2, 3, 4]);
    log.swap(70, "A", "B");
    log.swap(75, "A", "B");
    log.create(110, "B", vec![6, 6, 6], true);
    log.write(130, "A", vec![1, 2, 3, 4]);
    Env::new(
        log,
        vec!["A".into(), "B".into(), "C".into()],
        11,
        Faults::default(),
    )
}

type Final = Vec<(Option<SourceVersion>, Vec<i64>, bool)>;

async fn snapshots(env: &Env) -> BTreeSet<i64> {
    let mut snapshots = BTreeSet::new();
    for name in &env.names {
        if let Some(copy) = env.state(name).await.and_then(|s| s.copy) {
            snapshots.insert(copy.mirror.snapshot.0);
        }
    }
    snapshots
}

async fn assert_recorded(env: &Env, committed: &BTreeSet<i64>) {
    let mut recorded = BTreeSet::new();
    for path in env.objects("_superheavy/copies/").await {
        let object = env.store.healthy().get(&path).await.unwrap();
        let record: CopyRecord = serde_json::from_slice(&object.bytes).unwrap();
        if record.result == CopyResult::Committed {
            recorded.extend(record.snapshot);
        }
    }
    assert!(
        committed.is_subset(&recorded),
        "committed {committed:?}, recorded {recorded:?}"
    );
    assert!(env.objects("_superheavy/pending-copies/").await.is_empty());
}

async fn run_to_end(env: &Env, ctl: &mut Ctl) -> Final {
    while env.sim.now() <= QUIET {
        ctl.cycle().await.unwrap();
        env.assert_claims_hold().await;
    }
    for _ in 0..3 {
        ctl.cycle().await.unwrap();
        env.assert_claims_hold().await;
    }
    env.assert_converged().await;
    assert_recorded(env, &snapshots(env).await).await;
    let mut end = Vec::new();
    for name in &env.names {
        let state = env.state(name).await.unwrap();
        let copy = state.copy.as_ref().unwrap();
        let rows = crate::sim::read_mirror(&env.store.healthy(), &copy.metadata)
            .await
            .unwrap();
        end.push((copy.source_version.clone(), rows, state.needs_copy()));
    }
    end
}

fn kind(path: &str) -> &'static str {
    if path.starts_with("_superheavy/staging/") {
        "unload"
    } else if path.contains("/data/") {
        "data"
    } else if path.contains("/metadata/") {
        "metadata"
    } else if path.starts_with("_superheavy/tables/") {
        "state"
    } else if path.starts_with("_superheavy/polls/") {
        "poll"
    } else {
        "log"
    }
}

#[tokio::test]
async fn a_crash_at_any_write_leaves_a_readable_snapshot_and_a_restart_converges() {
    let baseline = scenario();
    let mut ctl = baseline.controller(&baseline.store).await;
    let expected = run_to_end(&baseline, &mut ctl).await;
    assert!(expected.iter().all(|(_, _, needs_copy)| !needs_copy));
    let writes = baseline.store.writes().len() as u64;

    for lost in [false, true] {
        let mut crashed_at = BTreeSet::new();
        for n in 1..=writes {
            let env = scenario();
            let failing = env.store.failing(n, lost, true);
            let ctl = env.controller(&failing).await;
            while !failing.failed() && env.sim.now() <= QUIET {
                let _ = ctl.cycle().await;
            }
            if !failing.failed() {
                continue;
            }
            crashed_at.insert(kind(&failing.writes()[n as usize - 1]));
            env.assert_claims_hold().await;
            let at_crash = snapshots(&env).await;
            let mut restarted = env.controller(&env.store.healthy()).await;
            assert_eq!(
                run_to_end(&env, &mut restarted).await,
                expected,
                "killed at write {n}, lost response {lost}"
            );
            assert_recorded(&env, &at_crash).await;
        }
        for k in ["unload", "data", "metadata", "state", "poll"] {
            assert!(
                crashed_at.contains(k),
                "never killed at a {k} write: {crashed_at:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_restart_removes_the_files_staged_by_a_copy_that_crashed() {
    let baseline = scenario();
    let mut ctl = baseline.controller(&baseline.store).await;
    run_to_end(&baseline, &mut ctl).await;
    let writes = baseline.store.writes().len() as u64;
    let mut left_behind = 0;
    for n in 1..=writes {
        let env = scenario();
        let failing = env.store.failing(n, false, true);
        let ctl = env.controller(&failing).await;
        while !failing.failed() && env.sim.now() <= QUIET {
            let _ = ctl.cycle().await;
        }
        if !env.objects("_superheavy/staging/").await.is_empty() {
            left_behind += 1;
        }
        let mut restarted = env.controller(&env.store.healthy()).await;
        run_to_end(&env, &mut restarted).await;
        let staged = env.objects("_superheavy/staging/").await;
        assert!(staged.is_empty(), "killed at write {n}: {staged:?}");
        restarted.cycle().await.unwrap();
        assert!(env.objects("_superheavy/staging/").await.is_empty());
    }
    assert!(left_behind > 0, "no crash left staged files behind");
}

#[tokio::test]
async fn a_controller_rides_out_one_failed_write_at_any_point() {
    let baseline = scenario();
    let mut ctl = baseline.controller(&baseline.store).await;
    let expected = run_to_end(&baseline, &mut ctl).await;
    let writes = baseline.store.writes().len() as u64;

    for mode in ["refused", "lost", "retried"] {
        for n in 1..=writes {
            let env = scenario();
            let flaky = match mode {
                "retried" => env.store.retrying(n),
                _ => env.store.failing(n, mode == "lost", false),
            };
            let mut ctl = env.controller(&flaky).await;
            while env.sim.now() <= QUIET {
                let result = ctl.cycle().await;
                assert!(
                    !matches!(result, Err(ControllerError::AnotherPoller)),
                    "failed write {n}, {mode}"
                );
                env.assert_claims_hold().await;
            }
            if !flaky.failed() {
                continue;
            }
            assert_eq!(
                run_to_end(&env, &mut ctl).await,
                expected,
                "failed write {n}, {mode}"
            );
        }
    }
}
