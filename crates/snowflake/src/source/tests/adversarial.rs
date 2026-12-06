use std::sync::atomic::{AtomicUsize, Ordering};

use superheavy_core::policy::{PolicyState, PolicyStates, TablePolicies};
use superheavy_core::{Object, PutMode};
use superheavy_store::MemoryStore;

use super::*;

fn copy_sql(requests: &crate::fake::Requests) -> String {
    requests
        .lock()
        .unwrap()
        .iter()
        .find(|sql| sql.starts_with("COPY INTO"))
        .cloned()
        .expect("an unload ran")
}

fn select_list(copy: &str) -> Vec<String> {
    let start = copy.find("(SELECT ").unwrap() + "(SELECT ".len();
    let end = copy.find(" FROM \"").unwrap();
    copy[start..end]
        .split(", ")
        .map(|item| item.rsplit_once(" AS ").unwrap().1.to_string())
        .collect()
}

async fn staged_select(
    more: &'static [&'static str],
    state: PolicyState,
) -> Result<Vec<String>, String> {
    let (source, requests) = policy_source(more, Some(state)).await;
    match source
        .full_copy(&table("M2_ADAPTER", "A"), &ObjectPath("staging".into()))
        .await
    {
        Ok(CopyOutcome::Staged(_)) => Ok(select_list(&copy_sql(&requests))),
        other => Err(format!("{other:?}")),
    }
}

#[tokio::test]
async fn columns_that_differ_only_in_case_are_excluded_one_by_one() {
    let t = table("M2_ADAPTER", "A");
    let select = staged_select(
        &["ssn", "Ssn", "SSN"],
        policy_state(&t, 200, &["X", "ssn", "Ssn", "SSN"], &["ssn", "SSN"]),
    )
    .await
    .unwrap();
    assert_eq!(select, ["\"X\"", "\"Ssn\""]);
}

#[tokio::test]
async fn a_name_with_quotes_and_commas_is_excluded_and_cannot_reopen_the_list() {
    let t = table("M2_ADAPTER", "A");
    let evil = "Y\" AS \"Y\", \"SSN";
    let escaped = r#""Y"" AS ""Y"", ""SSN""#;
    let more: &'static [&'static str] = Box::leak(Box::new([evil, "SSN"]));
    let body = |copy: &str| {
        let start = copy.find("(SELECT ").unwrap() + "(SELECT ".len();
        copy[start..copy.find(" FROM \"SUPERHEAVY_TEST\"").unwrap()].to_string()
    };
    for (excluded, expected) in [
        (
            "SSN",
            format!(r#""X"::NUMBER(38,0) AS "X", {escaped}::NUMBER(38,0) AS {escaped}"#),
        ),
        (
            evil,
            r#""X"::NUMBER(38,0) AS "X", "SSN"::NUMBER(38,0) AS "SSN""#.to_string(),
        ),
    ] {
        let (source, requests) = policy_source(
            more,
            Some(policy_state(&t, 200, &["X", evil, "SSN"], &[excluded])),
        )
        .await;
        let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
        assert!(matches!(outcome, Ok(CopyOutcome::Staged(_))), "{outcome:?}");
        assert_eq!(
            body(&copy_sql(&requests)),
            expected,
            "excluding {excluded:?}"
        );
    }
}

#[tokio::test]
async fn an_excluded_name_the_table_does_not_have_fails_closed() {
    let t = table("M2_ADAPTER", "A");
    let outcome = staged_select(&["SSN"], policy_state(&t, 200, &["X", "SSN"], &["ssn"])).await;
    assert!(
        outcome.is_err(),
        "a mask the copy cannot place on a column still unloads every column: {outcome:?}"
    );
}

#[tokio::test]
async fn a_type_change_since_the_policy_read_is_refused() {
    let t = table("M2_ADAPTER", "A");
    let mut state = policy_state(&t, 200, &["X", "SSN"], &["SSN"]);
    if let TablePolicies::Read(read) = &mut state.policies {
        read.columns[1].1 =
            r#"{"type":"TEXT","length":11,"byteLength":44,"nullable":true,"fixed":false}"#.into();
    }
    assert!(staged_select(&["SSN"], state).await.is_err());
}

#[tokio::test]
async fn reordered_columns_since_the_policy_read_are_refused() {
    let t = table("M2_ADAPTER", "A");
    assert!(
        staged_select(&["SSN"], policy_state(&t, 200, &["SSN", "X"], &["SSN"]))
            .await
            .is_err()
    );
}

struct Switching {
    inner: MemoryStore,
    reads: AtomicUsize,
    switch_at: usize,
    later: Option<PolicyState>,
}

impl ObjectStore for Switching {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        if path.0.starts_with("_superheavy/policies/") {
            let n = self.reads.fetch_add(1, Ordering::SeqCst);
            if n >= self.switch_at {
                return match &self.later {
                    Some(later) => {
                        let bytes = serde_json::to_vec(later).unwrap();
                        self.inner.put(path, bytes, PutMode::Overwrite).await?;
                        self.inner.get(path).await
                    }
                    None => Err(StoreError::Other("injected store failure".into())),
                };
            }
        }
        self.inner.get(path).await
    }
    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<superheavy_core::ETag, StoreError> {
        self.inner.put(path, bytes, mode).await
    }
    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

async fn switching_source(
    more: &'static [&'static str],
    first: PolicyState,
    switch_at: usize,
    later: Option<PolicyState>,
) -> (SnowflakeSource<Switching>, crate::fake::Requests) {
    let (plain, requests) = policy_source(more, None).await;
    let store = Switching {
        inner: MemoryStore::default(),
        reads: AtomicUsize::new(0),
        switch_at,
        later,
    };
    PolicyStates::new(&store.inner).write(&first).await.unwrap();
    let source = SnowflakeSource::new(
        plain.client.clone(),
        SourceId("s".into()),
        store,
        plain.stage.clone(),
    )
    .with_policy_states();
    (source, requests)
}

#[tokio::test]
async fn a_mask_the_poller_records_during_the_unload_discards_the_copy() {
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = switching_source(
        &["SSN"],
        policy_state(&t, 200, &["X", "SSN"], &[]),
        1,
        Some(policy_state(&t, 500, &["X", "SSN"], &["SSN"])),
    )
    .await;
    let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
    assert!(copy_sql(&requests).contains("\"SSN\""));
    assert!(
        matches!(outcome, Err(SourceError::ChangedDuringCopy(_))),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_policy_read_failing_after_the_unload_discards_the_copy() {
    let t = table("M2_ADAPTER", "A");
    let (source, _) =
        switching_source(&["SSN"], policy_state(&t, 200, &["X", "SSN"], &[]), 1, None).await;
    let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
    assert!(
        matches!(outcome, Err(SourceError::ChangedDuringCopy(_))),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_policy_read_failing_before_the_unload_unloads_nothing() {
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = switching_source(
        &["SSN"],
        policy_state(&t, 200, &["X", "SSN"], &["SSN"]),
        0,
        None,
    )
    .await;
    let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
    assert!(
        matches!(outcome, Err(SourceError::Policies { .. })),
        "{outcome:?}"
    );
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql.starts_with("COPY INTO"))
    );
}

#[tokio::test]
async fn a_rewritten_state_with_the_same_policies_still_commits() {
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = switching_source(
        &["SSN"],
        policy_state(&t, 200, &["X", "SSN"], &["SSN"]),
        1,
        Some(policy_state(&t, 700, &["X", "SSN"], &["SSN"])),
    )
    .await;
    let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
    assert!(matches!(outcome, Ok(CopyOutcome::Staged(_))), "{outcome:?}");
    assert_eq!(select_list(&copy_sql(&requests)), ["\"X\""]);
}

#[tokio::test]
async fn a_policy_read_from_after_the_observation_is_accepted() {
    let t = table("M2_ADAPTER", "A");
    let (source, requests) = super::source(super::Account {
        more_columns_of_a: &["SSN"],
        token_clock: |now| now - 1,
        ..super::created_at(super::one_table_account("A", false), "0.000000100")
    })
    .await;
    let source = source.with_policy_states();
    PolicyStates::new(&source.store)
        .write(&policy_state(&t, 1_002, &["X", "SSN"], &["SSN"]))
        .await
        .unwrap();
    let outcome = source.full_copy(&t, &ObjectPath("staging".into())).await;
    assert!(matches!(outcome, Ok(CopyOutcome::Staged(_))), "{outcome:?}");
    assert_eq!(select_list(&copy_sql(&requests)), ["\"X\""]);
}

#[tokio::test]
async fn one_transient_policy_read_failure_changes_the_polled_version_and_back() {
    let t = table("M2_ADAPTER", "A");
    let state = policy_state(&t, 200, &["X", "SSN"], &["SSN"]);
    let (source, _) = switching_source(&["SSN"], state.clone(), 1, None).await;
    let first = version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
    let failed = version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
    PolicyStates::new(&source.store.inner)
        .write(&state)
        .await
        .unwrap();
    source.store.reads.store(0, Ordering::SeqCst);
    let back = version(&source.poll(std::slice::from_ref(&t)).await.unwrap()[0]);
    assert_ne!(first, failed);
    assert_eq!(first, back);
}
