use superheavy_controller::Layout;

use crate::sim::{CommitLog, Env, Faults, table};

async fn copied_rows(env: &Env, name: &str) -> Option<u64> {
    env.state(name).await.and_then(|s| s.copy).map(|c| c.rows)
}

#[tokio::test]
async fn an_untracked_table_is_withdrawn_and_never_copied_again_until_tracked() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1, 2], true);
    log.create(0, "B", vec![1, 2, 3], true);
    let env = Env::new(log, vec!["A".into(), "B".into()], 11, Faults::default());
    let ctl = env.controller(&env.store).await;
    for _ in 0..2 {
        ctl.cycle().await.unwrap();
    }
    assert_eq!(copied_rows(&env, "B").await, Some(3));

    assert_eq!(ctl.untrack(&table("B")).await.unwrap(), vec![table("B")]);
    assert_eq!(copied_rows(&env, "B").await, None);
    let revision = env.state("B").await.unwrap().revision;
    for _ in 0..6 {
        ctl.cycle().await.unwrap();
        env.assert_claims_hold().await;
    }
    assert_eq!(env.state("B").await.unwrap().revision, revision);
    assert_eq!(copied_rows(&env, "B").await, None);
    assert_eq!(copied_rows(&env, "A").await, Some(2));
    assert!(ctl.untrack(&table("B")).await.unwrap().is_empty());

    ctl.track(table("B"), Layout::default());
    for _ in 0..3 {
        ctl.cycle().await.unwrap();
    }
    assert_eq!(copied_rows(&env, "B").await, Some(3));
    env.assert_claims_hold().await;
    env.assert_converged().await;
}

#[tokio::test]
async fn a_table_tracked_after_start_is_copied_and_claimed_like_one_approved_at_start() {
    let mut log = CommitLog::default();
    log.create(0, "A", vec![1], true);
    log.create(0, "C", vec![5, 6], true);
    let env = Env::new(log, vec!["A".into()], 12, Faults::default());
    let ctl = env.controller(&env.store).await;
    ctl.cycle().await.unwrap();
    assert_eq!(copied_rows(&env, "C").await, None);
    ctl.track(table("C"), Layout::default());
    for _ in 0..3 {
        ctl.cycle().await.unwrap();
    }
    assert_eq!(copied_rows(&env, "C").await, Some(2));
    let env_c = Env {
        names: vec!["A".into(), "C".into()],
        ..env
    };
    env_c.assert_claims_hold().await;
}
