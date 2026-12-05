//! The session map: what Snowflake holds for each client session, as far as later statements
//! depend on it.
//!
//! Every front door writes the map to one shared [`ObjectStore`], so a session whose requests
//! alternate between front doors has one state. Context (role, warehouse, database, schema and
//! session parameters) is copied from Snowflake's responses, never inferred from the SQL text.
//! Bearer tokens are never stored; a session is found by the SHA-256 of its session token.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use superheavy_core::{ObjectPath, ObjectStore, PutMode, StoreError};

use crate::protocol::{LoginResponse, QueryResponse, RESULT_NEUTRAL};
use crate::statement::{Kind, SecondaryRoles, Statement};

/// Snowflake's id for a session, as its login response reports it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionId(pub String);

impl SessionId {
    /// The id of the record kept for a token no front door saw log in.
    pub fn lost(token: &TokenHash) -> Self {
        Self(format!("unknown-{}", token.0))
    }
}

/// The SHA-256 of a session token, hex encoded.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TokenHash(pub String);

impl TokenHash {
    pub fn of(token: &str) -> Self {
        Self(
            Sha256::digest(token.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Context {
    pub role: Option<String>,
    pub warehouse: Option<String>,
    pub database: Option<String>,
    pub schema: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transaction {
    Closed,
    Open,
    /// A statement ran whose effect on the transaction cannot be known, such as a procedure.
    Unknown,
}

/// Why a session may never be answered from anywhere but Snowflake until it ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pin {
    TemporaryObject,
    Procedure,
    Unclassified,
    QueryHistory,
    SessionVariable,
    MultiStatement,
    AsyncExecution,
    /// The front doors saw a request for this session without having seen its login.
    StateLost,
    /// A statement may have run, but its answer never arrived or could not be read.
    AnswerLost,
    /// Snowflake ran statements the front door never saw, for a request to its REST API.
    RestApi,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Session {
    pub id: SessionId,
    pub user: Option<String>,
    pub context: Context,
    /// Snowflake's answer to USE ROLE reports the warehouse, database and schema the previous
    /// role could see, not the ones the session now has. They stay unknown until the answer to
    /// a later statement reports them.
    pub names_unknown: bool,
    /// True when the role is not known, as after a statement whose answer was lost, until a
    /// later answer reports it.
    pub role_unknown: bool,
    /// None until USE SECONDARY ROLES runs: the user's default applies.
    pub secondary_roles: Option<SecondaryRoles>,
    /// True when the secondary roles are not known. Snowflake's answers never report them, so
    /// they stay unknown until a USE SECONDARY ROLES succeeds.
    pub secondary_roles_unknown: bool,
    /// Session parameters as Snowflake last reported them.
    pub parameters: BTreeMap<String, Json>,
    /// True when the parameters were forgotten, so one Snowflake has not reported since is
    /// unknown rather than at its default.
    #[serde(default)]
    pub parameters_unknown: bool,
    /// Parameters the client set or unset whose values Snowflake's responses do not report,
    /// such as WEEK_START.
    pub unreported_parameters: BTreeSet<String>,
    pub transaction: Transaction,
    pub pins: BTreeSet<Pin>,
    /// Statements Snowflake accepted but has not finished, by query id.
    pub pending: BTreeMap<String, Kind>,
    /// The generation each pending statement was sent at, by query id.
    #[serde(default)]
    pub pending_generations: BTreeMap<String, u64>,
    pub tokens: BTreeSet<TokenHash>,
    /// Grows each time a REST API request that can change the session is sent or answered. An
    /// answer to a statement sent at an earlier generation may describe the session before that
    /// change.
    #[serde(default)]
    pub generation: u64,
    /// REST API requests that can change the session, sent and not yet answered.
    #[serde(default)]
    pub rest_changes_in_flight: u64,
    /// Requests sent and not yet answered while no Snowflake answer has accepted this
    /// session's token; None once one has.
    #[serde(default)]
    pub unconfirmed: Option<u64>,
    /// The result format Snowflake last answered one of this session's statements in.
    #[serde(default)]
    pub result_format: Option<String>,
    /// Superheavy answered a statement, or ran one of its own, in this session, so the
    /// session's query history in Snowflake no longer matches what its client saw.
    #[serde(default)]
    pub answered_locally: bool,
}

impl Session {
    pub fn from_login(id: SessionId, user: Option<String>, login: &LoginResponse) -> Self {
        Self {
            id,
            user,
            context: login.context.clone(),
            names_unknown: false,
            role_unknown: false,
            secondary_roles: None,
            secondary_roles_unknown: false,
            parameters: login.parameters.clone(),
            parameters_unknown: false,
            unreported_parameters: BTreeSet::new(),
            transaction: Transaction::Closed,
            pins: BTreeSet::new(),
            pending: BTreeMap::new(),
            pending_generations: BTreeMap::new(),
            tokens: BTreeSet::new(),
            generation: 0,
            rest_changes_in_flight: 0,
            unconfirmed: None,
            result_format: None,
            answered_locally: false,
        }
    }

    fn lost(token: TokenHash) -> Self {
        Self {
            id: SessionId::lost(&token),
            user: None,
            context: Context::default(),
            names_unknown: true,
            role_unknown: true,
            secondary_roles: None,
            secondary_roles_unknown: true,
            parameters: BTreeMap::new(),
            parameters_unknown: true,
            unreported_parameters: BTreeSet::new(),
            transaction: Transaction::Unknown,
            pins: BTreeSet::from([Pin::StateLost]),
            pending: BTreeMap::new(),
            pending_generations: BTreeMap::new(),
            tokens: BTreeSet::from([token]),
            generation: 0,
            rest_changes_in_flight: 0,
            unconfirmed: Some(0),
            result_format: None,
            answered_locally: false,
        }
    }

    /// Counts a request about to be sent in this session. Returns whether its answer must be
    /// passed to `settle`, which it must be when nothing has accepted the session's token yet.
    pub fn claim(&mut self) -> bool {
        match &mut self.unconfirmed {
            Some(in_flight) => {
                *in_flight += 1;
                true
            }
            None => false,
        }
    }

    /// Settles a request `claim` counted, with whether Snowflake's answer accepted the token.
    /// Returns whether the session should be removed: no answer accepted its token and no other
    /// request in it is still waiting for one.
    pub fn settle(&mut self, accepted: bool) -> bool {
        match &mut self.unconfirmed {
            Some(_) if accepted => {
                self.unconfirmed = None;
                false
            }
            Some(in_flight) => {
                *in_flight = in_flight.saturating_sub(1);
                *in_flight == 0
            }
            None => false,
        }
    }

    /// Whether AUTOCOMMIT is on, or None when it is not known.
    pub fn autocommit(&self) -> Option<bool> {
        match self.parameters.get("AUTOCOMMIT") {
            Some(value) => Some(value != &Json::Bool(false)),
            None if self.parameters_unknown => None,
            None => Some(true),
        }
    }

    /// Records what a statement does to the session as soon as it is sent, whatever its outcome.
    pub fn sent(&mut self, statement: &Statement, async_exec: bool) {
        let pin = match &statement.kind {
            Kind::Ddl { temporary: true } => Some(Pin::TemporaryObject),
            Kind::Procedure => Some(Pin::Procedure),
            Kind::Unknown => Some(Pin::Unclassified),
            Kind::SessionVariable => Some(Pin::SessionVariable),
            _ => None,
        };
        self.pins.extend(pin);
        if statement.reads_query_history {
            self.pins.insert(Pin::QueryHistory);
        }
        if statement.multiple {
            self.pins.insert(Pin::MultiStatement);
        }
        if async_exec {
            self.pins.insert(Pin::AsyncExecution);
        }
    }

    /// Applies Snowflake's answer to a statement of this kind sent at `generation`.
    pub fn answered(&mut self, kind: &Kind, response: &QueryResponse, generation: u64) {
        let current = self.current(generation);
        if current {
            self.observe(response);
        }
        match response.outcome {
            Outcome::Running => match &response.query_id {
                Some(id) => {
                    self.pending.insert(id.clone(), kind.clone());
                    self.pending_generations.insert(id.clone(), generation);
                }
                None => self.unanswered(),
            },
            Outcome::Succeeded => self.completed(kind, &response.parameters),
            Outcome::Failed => self.failed(kind, response.code.as_deref()),
            Outcome::Rejected => {}
        }
        if !current {
            self.forget();
        }
    }

    /// Applies Snowflake's answer to a poll for a statement sent earlier. Returns whether the
    /// answer finished a statement this session was waiting for; answers to anything else,
    /// such as a result fetched again later, change nothing.
    pub fn polled(&mut self, query_id: &str, response: &QueryResponse) -> bool {
        if matches!(response.outcome, Outcome::Running | Outcome::Rejected)
            || !self.pending.contains_key(query_id)
        {
            return false;
        }
        let kind = self.pending.remove(query_id).expect("checked above");
        let current = self
            .pending_generations
            .remove(query_id)
            .is_some_and(|generation| self.current(generation));
        if current {
            self.observe(response);
        }
        match response.outcome {
            Outcome::Succeeded => self.completed(&kind, &response.parameters),
            Outcome::Failed => self.failed(&kind, response.code.as_deref()),
            Outcome::Running | Outcome::Rejected => unreachable!("checked above"),
        }
        if !current {
            self.forget();
        }
        true
    }

    /// Records a request to Snowflake's REST API in this session. Snowflake answers a GET with
    /// SHOW and DESCRIBE statements of its own; any other method can run DDL or call a
    /// procedure, so nothing those could change is known any more.
    pub fn rest_api_sent(&mut self, read_only: bool) {
        self.pins.insert(Pin::RestApi);
        if !read_only {
            self.generation += 1;
            self.rest_changes_in_flight += 1;
            self.forget();
        }
    }

    /// Records the answer to, or the loss of, a REST API request `rest_api_sent` recorded.
    pub fn rest_api_answered(&mut self, read_only: bool) {
        if !read_only {
            self.generation += 1;
            self.rest_changes_in_flight = self.rest_changes_in_flight.saturating_sub(1);
            self.forget();
        }
    }

    fn current(&self, generation: u64) -> bool {
        self.generation == generation && self.rest_changes_in_flight == 0
    }

    fn forget(&mut self) {
        self.transaction = Transaction::Unknown;
        self.names_unknown = true;
        self.role_unknown = true;
        self.secondary_roles_unknown = true;
        self.parameters.clear();
        self.parameters_unknown = true;
    }

    /// Records that a statement may have run but Snowflake's answer was lost or unreadable, so
    /// nothing that statement could have changed is known any more.
    pub fn unanswered(&mut self) {
        self.forget();
        self.pins.insert(Pin::AnswerLost);
    }

    fn observe(&mut self, response: &QueryResponse) {
        if let Some(context) = &response.context {
            self.context = context.clone();
            self.names_unknown = false;
            self.role_unknown = false;
        }
        self.parameters.extend(response.parameters.clone());
        if let Some(format) = &response.result_format {
            self.result_format = Some(format.clone());
        }
    }

    /// Why no statement in this session may be answered from the mirror now, or `None` when
    /// the session is in a clean read-only state whose context Snowflake reported.
    pub fn serving_block(&self) -> Option<&'static str> {
        Some(if !self.pins.is_empty() {
            "pinned"
        } else if self.transaction != Transaction::Closed {
            "transaction"
        } else if self.autocommit() != Some(true) {
            "autocommit"
        } else if self.role_unknown || self.names_unknown || self.secondary_roles_unknown {
            "context_unknown"
        } else if self.parameters_unknown || !self.unreported_parameters.is_empty() {
            "parameters_unknown"
        } else if self.result_cache_off() {
            "result_cache_off"
        } else if !self.pending.is_empty() || self.rest_changes_in_flight > 0 {
            "statement_pending"
        } else if self.unconfirmed.is_some() {
            "unconfirmed"
        } else {
            return None;
        })
    }

    fn result_cache_off(&self) -> bool {
        match self.parameters.get("USE_CACHED_RESULT") {
            Some(Json::Bool(on)) => !on,
            Some(Json::String(on)) => on.eq_ignore_ascii_case("false"),
            _ => false,
        }
    }

    fn failed(&mut self, kind: &Kind, code: Option<&str>) {
        let compile_error = code
            .and_then(|c| c.parse::<u32>().ok())
            .is_some_and(|c| (1_000..3_000).contains(&c));
        let may_change = match kind {
            Kind::Dml | Kind::Ddl { .. } => {
                self.transaction != Transaction::Closed || self.autocommit() != Some(true)
            }
            Kind::Procedure | Kind::Unknown => true,
            _ => false,
        };
        if may_change && !compile_error {
            self.transaction = Transaction::Unknown;
        }
    }

    fn completed(&mut self, kind: &Kind, reported: &BTreeMap<String, Json>) {
        self.transaction = match kind {
            Kind::Begin => Transaction::Open,
            Kind::Commit | Kind::Rollback => Transaction::Closed,
            Kind::Ddl { .. } => Transaction::Closed,
            Kind::AlterSession { parameters } if parameters.iter().any(|p| p == "AUTOCOMMIT") => {
                Transaction::Closed
            }
            Kind::Dml => match self.autocommit() {
                Some(false) => Transaction::Open,
                None if self.transaction == Transaction::Closed => Transaction::Unknown,
                _ => self.transaction,
            },
            Kind::Procedure | Kind::Unknown => Transaction::Unknown,
            _ => self.transaction,
        };
        match kind {
            Kind::UseRole => self.names_unknown = true,
            Kind::UseSecondaryRoles(roles) => {
                self.secondary_roles = Some(roles.clone());
                self.secondary_roles_unknown = false;
            }
            Kind::AlterSession { parameters } => self.unreported_parameters.extend(
                parameters
                    .iter()
                    .filter(|p| !reported.contains_key(*p) && !RESULT_NEUTRAL.contains(&p.as_str()))
                    .cloned(),
            ),
            _ => {}
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Succeeded,
    Failed,
    /// Accepted and still running; the client polls for the result.
    Running,
    /// The request was refused before anything ran or finished (a 390xxx code, such as an
    /// expired session token); the driver renews its token and sends the request again.
    Rejected,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("session store: {0}")]
    Store(#[from] StoreError),
    #[error("session {0:?} was removed while a statement was being recorded")]
    Vanished(SessionId),
    #[error("session store holds an unreadable object at {0}: {1}")]
    Corrupt(String, serde_json::Error),
}

/// The session map, shared by every front door that writes to the same store.
pub struct Sessions<S> {
    store: S,
}

const PREFIX: &str = "front-door";

const ENTER_ATTEMPTS: usize = 3;

fn session_path(id: &SessionId) -> ObjectPath {
    ObjectPath(format!("{PREFIX}/sessions/{}.json", id.0))
}

fn token_path(token: &TokenHash) -> ObjectPath {
    ObjectPath(format!("{PREFIX}/tokens/{}", token.0))
}

fn sql_api_path(handle: &str) -> ObjectPath {
    ObjectPath(format!("{PREFIX}/sql-api/{handle}"))
}

impl<S: ObjectStore> Sessions<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }

    pub async fn get(&self, id: &SessionId) -> Result<Option<Session>, Error> {
        match self.store.get(&session_path(id)).await {
            Ok(object) => serde_json::from_slice(&object.bytes)
                .map(Some)
                .map_err(|e| Error::Corrupt(session_path(id).0, e)),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn find(&self, token: &TokenHash) -> Result<Option<SessionId>, Error> {
        match self.store.get(&token_path(token)).await {
            Ok(object) => Ok(Some(SessionId(
                String::from_utf8_lossy(&object.bytes).into_owned(),
            ))),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn create(&self, mut session: Session, token: TokenHash) -> Result<(), Error> {
        session.tokens.insert(token.clone());
        self.store
            .put(
                &token_path(&token),
                session.id.0.clone().into_bytes(),
                PutMode::Overwrite,
            )
            .await?;
        self.store
            .put(
                &session_path(&session.id),
                encode(&session),
                PutMode::Overwrite,
            )
            .await?;
        Ok(())
    }

    /// Makes `new` a second way to reach the session `old` reaches, as after a token renewal.
    pub async fn alias(&self, old: &TokenHash, new: TokenHash) -> Result<(), Error> {
        let session = self
            .enter(old, |s| {
                s.tokens.insert(new.clone());
                s.unconfirmed = None;
            })
            .await?;
        self.store
            .put(
                &token_path(&new),
                session.id.0.into_bytes(),
                PutMode::Overwrite,
            )
            .await?;
        Ok(())
    }

    /// Applies `change` to the session `token` reaches and returns the result. A token no front
    /// door saw log in, or whose session record is gone, reaches a new record with lost state,
    /// which lasts only while requests in it are in flight until an answer accepts the token
    /// (see [`Session::claim`]).
    pub async fn enter(
        &self,
        token: &TokenHash,
        mut change: impl FnMut(&mut Session),
    ) -> Result<Session, Error> {
        let mut found = self.find(token).await?;
        let mut id = None;
        for _ in 0..ENTER_ATTEMPTS {
            let current = match found.take() {
                Some(current) => current,
                None => self.lost(token.clone()).await?,
            };
            if let Some(session) = self.update(&current, &mut change).await? {
                return Ok(session);
            }
            id = Some(current);
        }
        Err(Error::Vanished(id.expect("at least one attempt")))
    }

    async fn lost(&self, token: TokenHash) -> Result<SessionId, Error> {
        let session = Session::lost(token.clone());
        let id = session.id.clone();
        match self
            .store
            .put(&session_path(&id), encode(&session), PutMode::Create)
            .await
        {
            Ok(_) | Err(StoreError::PreconditionFailed(_)) => {}
            Err(e) => return Err(e.into()),
        }
        self.store
            .put(
                &token_path(&token),
                id.0.clone().into_bytes(),
                PutMode::Overwrite,
            )
            .await?;
        Ok(id)
    }

    /// Applies `change` to the stored session, retrying when another front door wrote first.
    pub async fn update(
        &self,
        id: &SessionId,
        mut change: impl FnMut(&mut Session),
    ) -> Result<Option<Session>, Error> {
        let path = session_path(id);
        loop {
            let object = match self.store.get(&path).await {
                Ok(object) => object,
                Err(StoreError::NotFound(_)) => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            let mut session: Session = serde_json::from_slice(&object.bytes)
                .map_err(|e| Error::Corrupt(path.0.clone(), e))?;
            change(&mut session);
            match self
                .store
                .put(&path, encode(&session), PutMode::Update(object.etag))
                .await
            {
                Ok(_) => return Ok(Some(session)),
                Err(StoreError::PreconditionFailed(_)) => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Records a SQL API statement Snowflake accepted but has not finished.
    pub async fn sql_api_running(&self, handle: &str) -> Result<(), Error> {
        self.store
            .put(&sql_api_path(handle), Vec::new(), PutMode::Overwrite)
            .await?;
        Ok(())
    }

    /// Forgets a running SQL API statement once it has finished. Returns whether it was
    /// running, so that only the first answer that finishes it counts.
    pub async fn sql_api_finished(&self, handle: &str) -> Result<bool, Error> {
        match self.store.delete(&sql_api_path(handle)).await {
            Ok(_) => Ok(true),
            Err(StoreError::NotFound(_)) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Forgets a session no answer from Snowflake accepted, unless a request in it was sent or
    /// accepted since its last request settled.
    pub async fn remove_unconfirmed(&self, id: &SessionId) -> Result<(), Error> {
        match self.get(id).await? {
            Some(session) if session.unconfirmed == Some(0) => self.remove(id).await,
            _ => Ok(()),
        }
    }

    /// Forgets a session Snowflake has closed with `token`: the record `token` reached when the
    /// close was sent, the record kept for `token` if no front door saw its login, and the token.
    pub async fn close(&self, found: Option<&SessionId>, token: &TokenHash) -> Result<(), Error> {
        if let Some(id) = found {
            self.remove(id).await?;
        }
        self.remove(&SessionId::lost(token)).await?;
        ignore_missing(self.store.delete(&token_path(token)).await)?;
        Ok(())
    }

    /// Forgets a session Snowflake has closed.
    pub async fn remove(&self, id: &SessionId) -> Result<(), Error> {
        let Some(session) = self.get(id).await? else {
            return Ok(());
        };
        ignore_missing(self.store.delete(&session_path(id)).await)?;
        for token in &session.tokens {
            ignore_missing(self.store.delete(&token_path(token)).await)?;
        }
        Ok(())
    }
}

fn ignore_missing(result: Result<(), StoreError>) -> Result<(), StoreError> {
    match result {
        Err(StoreError::NotFound(_)) => Ok(()),
        other => other,
    }
}

fn encode(session: &Session) -> Vec<u8> {
    serde_json::to_vec_pretty(session).expect("sessions always serialize")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statement::classify;

    fn session() -> Session {
        let login = LoginResponse {
            session: SessionId("1".into()),
            token: "t".into(),
            context: Context::default(),
            parameters: BTreeMap::from([("AUTOCOMMIT".into(), Json::Bool(true))]),
        };
        Session::from_login(SessionId("1".into()), None, &login)
    }

    fn answer(outcome: Outcome, code: Option<&str>) -> QueryResponse {
        QueryResponse {
            outcome,
            code: code.map(str::to_owned),
            query_id: Some("q".into()),
            context: None,
            parameters: BTreeMap::new(),
            result_format: None,
        }
    }

    fn run(s: &mut Session, sql: &str, outcome: Outcome, code: Option<&str>) {
        let statement = classify(sql);
        s.sent(&statement, false);
        s.answered(&statement.kind, &answer(outcome, code), 0);
    }

    #[test]
    fn an_unseen_session_lasts_until_its_requests_settle_unless_one_is_accepted() {
        let mut s = Session::lost(TokenHash::of("t"));
        assert!(s.claim());
        assert!(s.claim());
        assert!(!s.settle(false));
        assert!(s.settle(false));

        let mut s = Session::lost(TokenHash::of("t"));
        assert!(s.claim());
        assert!(s.claim());
        assert!(!s.settle(true));
        assert!(!s.settle(false));
        assert!(!s.claim());
        assert_eq!(s.unconfirmed, None);

        assert!(!session().claim());
    }

    #[test]
    fn runtime_failures_leave_the_transaction_unknown() {
        let mut s = session();
        s.parameters.insert("AUTOCOMMIT".into(), Json::Bool(false));
        run(
            &mut s,
            "insert into t select 1/0",
            Outcome::Failed,
            Some("100051"),
        );
        assert_eq!(s.transaction, Transaction::Unknown);

        let mut s = session();
        run(&mut s, "begin", Outcome::Succeeded, None);
        run(
            &mut s,
            "create or replace table u as select 1/0",
            Outcome::Failed,
            Some("100051"),
        );
        assert_eq!(s.transaction, Transaction::Unknown);
        run(&mut s, "commit", Outcome::Succeeded, None);
        assert_eq!(s.transaction, Transaction::Closed);
    }

    #[test]
    fn compile_failures_and_autocommit_failures_change_nothing() {
        let mut s = session();
        run(&mut s, "begin", Outcome::Succeeded, None);
        run(
            &mut s,
            "create table t (a int)",
            Outcome::Failed,
            Some("002002"),
        );
        assert_eq!(s.transaction, Transaction::Open);

        let mut s = session();
        run(
            &mut s,
            "insert into t values (null)",
            Outcome::Failed,
            Some("100072"),
        );
        assert_eq!(s.transaction, Transaction::Closed);
    }

    #[test]
    fn a_timed_out_statement_is_not_a_compile_error() {
        let mut s = session();
        run(&mut s, "begin", Outcome::Succeeded, None);
        run(
            &mut s,
            "insert into t select 1",
            Outcome::Failed,
            Some("000630"),
        );
        assert_eq!(s.transaction, Transaction::Unknown);
    }

    #[test]
    fn only_a_pending_statement_is_finished_by_a_poll() {
        let mut s = session();
        let statement = classify("use schema OTHER");
        s.answered(&statement.kind, &answer(Outcome::Running, None), 0);
        let mut done = answer(Outcome::Succeeded, None);
        done.context = Some(Context {
            schema: Some("OTHER".into()),
            ..Context::default()
        });
        assert!(s.polled("q", &done));
        let mut replay = answer(Outcome::Succeeded, None);
        replay.context = Some(Context {
            schema: Some("PUBLIC".into()),
            ..Context::default()
        });
        assert!(!s.polled("q", &replay));
        assert_eq!(s.context.schema.as_deref(), Some("OTHER"));
    }

    #[test]
    fn only_a_parameter_that_can_change_a_result_blocks_serving() {
        let mut s = session();
        run(
            &mut s,
            "alter session set query_tag = 'nightly'",
            Outcome::Succeeded,
            None,
        );
        run(
            &mut s,
            "alter session unset query_tag",
            Outcome::Succeeded,
            None,
        );
        assert_eq!(s.serving_block(), None);
        for sql in [
            "alter session set query_tag = 'x' week_start = 1",
            "ALTER SESSION SET USE_CACHED_RESULT = FALSE",
        ] {
            let mut s = session();
            run(&mut s, sql, Outcome::Succeeded, None);
            assert_eq!(s.serving_block(), Some("parameters_unknown"), "{sql}");
        }
    }

    #[test]
    fn a_set_parameter_is_known_only_when_the_answer_reports_it() {
        let sql = "alter session set query_tag = 'a,b', timezone = 'UTC'";
        let mut s = session();
        s.parameters.insert(
            "TIMEZONE".into(),
            Json::String("America/Los_Angeles".into()),
        );
        run(&mut s, sql, Outcome::Succeeded, None);
        assert_eq!(s.serving_block(), Some("parameters_unknown"));

        let mut s = session();
        let statement = classify(sql);
        s.sent(&statement, false);
        let mut reported = answer(Outcome::Succeeded, None);
        reported
            .parameters
            .insert("TIMEZONE".into(), Json::String("UTC".into()));
        s.answered(&statement.kind, &reported, 0);
        assert_eq!(s.serving_block(), None);
        assert_eq!(s.parameters["TIMEZONE"], Json::String("UTC".into()));
    }

    #[test]
    fn a_session_that_turns_the_result_cache_off_is_never_served() {
        let sql = "ALTER SESSION SET USE_CACHED_RESULT = FALSE";
        let mut s = session();
        let statement = classify(sql);
        s.sent(&statement, false);
        let mut reported = answer(Outcome::Succeeded, None);
        reported
            .parameters
            .insert("USE_CACHED_RESULT".into(), Json::Bool(false));
        s.answered(&statement.kind, &reported, 0);
        assert_eq!(s.serving_block(), Some("result_cache_off"));

        for off in [Json::Bool(false), Json::String("false".into())] {
            let login = LoginResponse {
                session: SessionId("1".into()),
                token: "t".into(),
                context: Context::default(),
                parameters: BTreeMap::from([
                    ("AUTOCOMMIT".into(), Json::Bool(true)),
                    ("USE_CACHED_RESULT".into(), off),
                ]),
            };
            let s = Session::from_login(SessionId("1".into()), None, &login);
            assert_eq!(s.serving_block(), Some("result_cache_off"));
        }
        let mut s = session();
        s.parameters
            .insert("USE_CACHED_RESULT".into(), Json::Bool(true));
        assert_eq!(s.serving_block(), None);
    }
}
