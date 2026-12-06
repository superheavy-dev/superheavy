use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::{Client, Error};

/// The statements a set of clients have sent that Snowflake may still be running. Once
/// [`Statements::stop`] is called, every client tracked by it refuses new statements, and
/// [`Statements::cancel`] asks Snowflake to cancel the ones still in flight.
#[derive(Clone, Default)]
pub struct Statements {
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    submitted: Notify,
}

#[derive(Default)]
struct State {
    stopped: bool,
    next: u64,
    running: BTreeMap<u64, Running>,
}

struct Running {
    client: Client,
    statement: String,
    handle: Option<String>,
}

/// A statement that was in flight when its clients stopped, and what became of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cancelled {
    /// The statement's text, cut to its first 200 characters.
    pub statement: String,
    /// The statement's handle, its query ID, unless Snowflake had not returned one by the
    /// deadline.
    pub handle: Option<String>,
    pub outcome: Cancellation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cancellation {
    /// Snowflake accepted the cancellation. It also accepts one for a statement that already
    /// ended.
    Confirmed,
    /// Snowflake answered the cancellation with this error.
    Failed(String),
    /// The deadline passed before Snowflake answered, or before it returned the statement's
    /// handle.
    TimedOut,
}

pub(crate) struct Ticket {
    statements: Statements,
    pub(crate) id: u64,
}

impl Ticket {
    pub(crate) fn end(self) {
        self.statements.state().running.remove(&self.id);
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.statements.state();
        if !state.stopped {
            state.running.remove(&self.id);
        }
    }
}

impl Statements {
    /// Has every tracked client refuse new statements from now on.
    pub fn stop(&self) {
        self.state().stopped = true;
    }

    pub fn is_stopped(&self) -> bool {
        self.state().stopped
    }

    /// Asks Snowflake to cancel each statement in flight as soon as its handle is known, giving
    /// up on any handle or answer still missing at `deadline`.
    pub async fn cancel(&self, deadline: Instant) -> Vec<Cancelled> {
        let mut cancels = tokio::task::JoinSet::new();
        let mut cancelled = BTreeMap::new();
        loop {
            let submitted = self.shared.submitted.notified();
            tokio::pin!(submitted);
            submitted.as_mut().enable();
            let known: Vec<_> = self
                .state()
                .running
                .extract_if(.., |_, r| r.handle.is_some())
                .collect();
            for (id, running) in known {
                let Some(handle) = running.handle.clone() else {
                    continue;
                };
                cancels.spawn(async move {
                    let outcome =
                        match tokio::time::timeout_at(deadline, running.client.cancel(&handle))
                            .await
                        {
                            Ok(Ok(())) => Cancellation::Confirmed,
                            Ok(Err(e)) => Cancellation::Failed(e.to_string()),
                            Err(_) => Cancellation::TimedOut,
                        };
                    (
                        id,
                        Cancelled {
                            statement: running.statement,
                            handle: Some(handle),
                            outcome,
                        },
                    )
                });
            }
            if self.state().running.is_empty()
                || tokio::time::timeout_at(deadline, submitted).await.is_err()
            {
                break;
            }
        }
        for (id, running) in std::mem::take(&mut self.state().running) {
            cancelled.insert(
                id,
                Cancelled {
                    statement: running.statement,
                    handle: running.handle,
                    outcome: Cancellation::TimedOut,
                },
            );
        }
        while let Some(joined) = cancels.join_next().await {
            let (id, outcome) =
                joined.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
            cancelled.insert(id, outcome);
        }
        cancelled.into_values().collect()
    }

    pub(crate) fn begin(&self, client: Client, statement: &str) -> Result<Ticket, Error> {
        let mut state = self.state();
        if state.stopped {
            return Err(Error::Stopping);
        }
        let id = state.next;
        state.next += 1;
        state.running.insert(
            id,
            Running {
                client,
                statement: statement.chars().take(200).collect(),
                handle: None,
            },
        );
        Ok(Ticket {
            statements: self.clone(),
            id,
        })
    }

    pub(crate) fn submitted(&self, id: u64, handle: Option<String>) {
        let mut state = self.state();
        match handle {
            Some(handle) => {
                if let Some(running) = state.running.get_mut(&id) {
                    running.handle = Some(handle);
                }
            }
            None => {
                state.running.remove(&id);
            }
        }
        drop(state);
        self.shared.submitted.notify_waiters();
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.shared.state.lock().expect("lock poisoned")
    }
}
