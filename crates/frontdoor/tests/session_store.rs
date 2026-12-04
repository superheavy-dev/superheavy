use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use superheavy_core::{ETag, Object, ObjectPath, ObjectStore, PutMode, StoreError};
use superheavy_frontdoor::session::{Session, Sessions, TokenHash};
use superheavy_store::MemoryStore;
use tokio::sync::Notify;

#[derive(Default)]
struct PauseBeforeDelete {
    inner: MemoryStore,
    prefix: &'static str,
    armed: AtomicBool,
    reached: Notify,
    release: Notify,
}

struct Paused(Arc<PauseBeforeDelete>);

impl ObjectStore for Paused {
    async fn get(&self, path: &ObjectPath) -> Result<Object, StoreError> {
        self.0.inner.get(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Vec<u8>,
        mode: PutMode,
    ) -> Result<ETag, StoreError> {
        self.0.inner.put(path, bytes, mode).await
    }

    async fn list(&self, prefix: &ObjectPath) -> Result<Vec<ObjectPath>, StoreError> {
        self.0.inner.list(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let store = &self.0;
        if path.0.starts_with(store.prefix) && store.armed.swap(false, Ordering::SeqCst) {
            store.reached.notify_one();
            store.release.notified().await;
        }
        store.inner.delete(path).await
    }
}

fn claim(s: &mut Session) {
    s.claim();
}

async fn unaccepted_and_settled(sessions: &Sessions<Paused>, token: &TokenHash) -> Session {
    let session = sessions.enter(token, claim).await.unwrap();
    let mut unaccepted = false;
    sessions
        .update(&session.id, |s| {
            s.unanswered();
            unaccepted = s.settle(false);
        })
        .await
        .unwrap();
    assert!(unaccepted);
    session
}

#[tokio::test]
async fn a_request_entering_while_an_unaccepted_session_is_removed_still_reaches_a_record() {
    for prefix in ["front-door/tokens/", "front-door/sessions/"] {
        let store = Arc::new(PauseBeforeDelete {
            prefix,
            ..Default::default()
        });
        let sessions = Sessions::new(Paused(store.clone()));
        let token = TokenHash::of("valid-token-after-front-door-restart");
        let session = unaccepted_and_settled(&sessions, &token).await;

        store.armed.store(true, Ordering::SeqCst);
        let removal = sessions.remove_unconfirmed(&session.id);
        let second = async {
            store.reached.notified().await;
            let entered = sessions.enter(&token, claim).await;
            store.release.notify_one();
            entered
        };
        let (removed, entered) = tokio::join!(removal, second);
        removed.unwrap();
        entered.unwrap();

        let later = sessions.enter(&token, claim).await.unwrap();
        assert!(
            later
                .pins
                .contains(&superheavy_frontdoor::session::Pin::StateLost),
            "{prefix}"
        );
    }
}

#[tokio::test]
async fn a_renewal_landing_while_an_unaccepted_session_is_removed_leaves_its_new_token_usable() {
    for prefix in ["front-door/tokens/", "front-door/sessions/"] {
        let store = Arc::new(PauseBeforeDelete {
            prefix,
            ..Default::default()
        });
        let sessions = Sessions::new(Paused(store.clone()));
        let old = TokenHash::of("expired-token");
        let new = TokenHash::of("renewed-token");
        let session = unaccepted_and_settled(&sessions, &old).await;

        store.armed.store(true, Ordering::SeqCst);
        let removal = sessions.remove_unconfirmed(&session.id);
        let renewal = async {
            store.reached.notified().await;
            let renewed = sessions.alias(&old, new.clone()).await;
            store.release.notify_one();
            renewed
        };
        let (removed, renewed) = tokio::join!(removal, renewal);
        removed.unwrap();
        renewed.unwrap();

        sessions.enter(&new, claim).await.unwrap();
        sessions.enter(&old, claim).await.unwrap();
    }
}

#[tokio::test]
async fn two_refused_requests_racing_a_removal_leave_nothing_behind() {
    for prefix in ["front-door/tokens/", "front-door/sessions/"] {
        let store = Arc::new(PauseBeforeDelete {
            prefix,
            ..Default::default()
        });
        let sessions = Sessions::new(Paused(store.clone()));
        let token = TokenHash::of("forged-token");
        let session = unaccepted_and_settled(&sessions, &token).await;

        store.armed.store(true, Ordering::SeqCst);
        let removal = sessions.remove_unconfirmed(&session.id);
        let second = async {
            store.reached.notified().await;
            let entered = sessions.enter(&token, claim).await;
            store.release.notify_one();
            entered
        };
        let (removed, entered) = tokio::join!(removal, second);
        removed.unwrap();
        let entered = entered.unwrap();

        let mut unaccepted = false;
        sessions
            .update(&entered.id, |s| {
                s.unanswered();
                unaccepted = s.settle(false);
            })
            .await
            .unwrap();
        if unaccepted {
            sessions.remove_unconfirmed(&entered.id).await.unwrap();
        }
        let left: Vec<String> = store
            .inner
            .list(&ObjectPath("front-door/".into()))
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.0)
            .collect();
        assert_eq!(left, Vec::<String>::new(), "{prefix}");
    }
}

#[tokio::test]
async fn a_session_closed_after_its_first_answer_was_lost_leaves_nothing_behind() {
    let store = Arc::new(PauseBeforeDelete {
        prefix: "front-door/tokens/",
        ..Default::default()
    });
    let sessions = Sessions::new(Paused(store.clone()));
    let token = TokenHash::of("valid-token-after-front-door-restart");
    let first = sessions.enter(&token, claim).await.unwrap();

    store.armed.store(true, Ordering::SeqCst);
    let lost = async {
        let mut unaccepted = false;
        sessions
            .update(&first.id, |s| {
                s.unanswered();
                unaccepted = s.settle(false);
            })
            .await
            .unwrap();
        assert!(unaccepted);
        sessions.remove_unconfirmed(&first.id).await.unwrap();
    };
    let second = async {
        store.reached.notified().await;
        let entered = sessions.enter(&token, claim).await;
        store.release.notify_one();
        entered
    };
    let ((), second) = tokio::join!(lost, second);
    let second = second.unwrap();
    let mut unaccepted = true;
    sessions
        .update(&second.id, |s| unaccepted = s.settle(true))
        .await
        .unwrap()
        .unwrap();
    assert!(!unaccepted);

    let found = sessions.find(&token).await.unwrap();
    sessions.close(found.as_ref(), &token).await.unwrap();
    let left: Vec<String> = store
        .inner
        .list(&ObjectPath("front-door/".into()))
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.0)
        .collect();
    assert_eq!(left, Vec::<String>::new());
}
