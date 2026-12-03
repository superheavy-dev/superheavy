//! The session map: what Snowflake holds for each client session, as far as later statements
//! depend on it (DESIGN §6.5).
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

use crate::protocol::{LoginResponse, QueryResponse};
use crate::statement::{Kind, SecondaryRoles, Statement};

/// Snowflake's id for a session, as its login response reports it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SessionId(pub String);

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
    /// None until USE SECONDARY ROLES runs: the user's default applies.
    pub secondary_roles: Option<SecondaryRoles>,
    /// Session parameters as Snowflake last reported them.
    pub parameters: BTreeMap<String, Json>,
    /// Parameters the client set or unset whose values Snowflake's responses do not report,
    /// such as WEEK_START or QUERY_TAG.
    pub unreported_parameters: BTreeSet<String>,
    pub transaction: Transaction,
    pub pins: BTreeSet<Pin>,
    /// Statements Snowflake accepted but has not finished, by query id.
    pub pending: BTreeMap<String, Kind>,
    pub tokens: BTreeSet<TokenHash>,
}

impl Session {
    pub fn from_login(id: SessionId, user: Option<String>, login: &LoginResponse) -> Self {
        Self {
            id,
            user,
            context: login.context.clone(),
            names_unknown: false,
            secondary_roles: None,
            parameters: login.parameters.clone(),
            unreported_parameters: BTreeSet::new(),
            transaction: Transaction::Closed,
            pins: BTreeSet::new(),
            pending: BTreeMap::new(),
            tokens: BTreeSet::new(),
        }
    }

    fn lost(token: TokenHash) -> Self {
        Self {
            id: SessionId(format!("unknown-{}", token.0)),
            user: None,
            context: Context::default(),
            names_unknown: true,
            secondary_roles: None,
            parameters: BTreeMap::new(),
            unreported_parameters: BTreeSet::new(),
            transaction: Transaction::Unknown,
            pins: BTreeSet::from([Pin::StateLost]),
            pending: BTreeMap::new(),
            tokens: BTreeSet::from([token]),
        }
    }

    pub fn autocommit(&self) -> bool {
        self.parameters.get("AUTOCOMMIT") != Some(&Json::Bool(false))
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

    /// Applies Snowflake's answer to a statement of this kind.
    pub fn answered(&mut self, kind: &Kind, response: &QueryResponse) {
        self.observe(response);
        match response.outcome {
            Outcome::Running => {
                if let Some(id) = &response.query_id {
                    self.pending.insert(id.clone(), kind.clone());
                }
            }
            Outcome::Succeeded => self.completed(kind),
            Outcome::Failed => {}
        }
    }

    /// Applies Snowflake's answer to a poll for a statement sent earlier.
    pub fn polled(&mut self, query_id: &str, response: &QueryResponse) {
        self.observe(response);
        match response.outcome {
            Outcome::Running => {}
            Outcome::Succeeded => {
                if let Some(kind) = self.pending.remove(query_id) {
                    self.completed(&kind);
                }
            }
            Outcome::Failed => {
                self.pending.remove(query_id);
            }
        }
    }

    fn observe(&mut self, response: &QueryResponse) {
        if let Some(context) = &response.context {
            self.context = context.clone();
            self.names_unknown = false;
        }
        self.parameters.extend(response.parameters.clone());
    }

    fn completed(&mut self, kind: &Kind) {
        self.transaction = match kind {
            Kind::Begin => Transaction::Open,
            Kind::Commit | Kind::Rollback => Transaction::Closed,
            Kind::Ddl { .. } => Transaction::Closed,
            Kind::AlterSession { parameters } if parameters.iter().any(|p| p == "AUTOCOMMIT") => {
                Transaction::Closed
            }
            Kind::Dml if !self.autocommit() => Transaction::Open,
            Kind::Procedure | Kind::Unknown => Transaction::Unknown,
            _ => self.transaction,
        };
        match kind {
            Kind::UseRole => self.names_unknown = true,
            Kind::UseSecondaryRoles(roles) => self.secondary_roles = Some(roles.clone()),
            Kind::AlterSession { parameters } => self.unreported_parameters.extend(
                parameters
                    .iter()
                    .filter(|p| !self.parameters.contains_key(*p))
                    .cloned(),
            ),
            _ => {}
        }
    }
}

/// Snowflake's verdict on a statement in one response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Succeeded,
    Failed,
    /// Accepted and still running; the client polls for the result.
    Running,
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

fn session_path(id: &SessionId) -> ObjectPath {
    ObjectPath(format!("{PREFIX}/sessions/{}.json", id.0))
}

fn token_path(token: &TokenHash) -> ObjectPath {
    ObjectPath(format!("{PREFIX}/tokens/{}", token.0))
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

    /// Finds the session a token belongs to.
    pub async fn find(&self, token: &TokenHash) -> Result<Option<SessionId>, Error> {
        match self.store.get(&token_path(token)).await {
            Ok(object) => Ok(Some(SessionId(
                String::from_utf8_lossy(&object.bytes).into_owned(),
            ))),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Stores a new session reachable through `token`.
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
        let id = match self.find(old).await? {
            Some(id) => id,
            None => self.lost(old.clone()).await?,
        };
        self.store
            .put(
                &token_path(&new),
                id.0.clone().into_bytes(),
                PutMode::Overwrite,
            )
            .await?;
        self.update(&id, |s| {
            s.tokens.insert(new.clone());
        })
        .await?;
        Ok(())
    }

    /// Finds the session for `token`, recording one with lost state if no front door saw its login.
    pub async fn resolve(&self, token: &TokenHash) -> Result<SessionId, Error> {
        match self.find(token).await? {
            Some(id) => Ok(id),
            None => self.lost(token.clone()).await,
        }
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

    /// Forgets a session Snowflake has closed.
    pub async fn remove(&self, id: &SessionId) -> Result<(), Error> {
        let Some(session) = self.get(id).await? else {
            return Ok(());
        };
        for token in &session.tokens {
            ignore_missing(self.store.delete(&token_path(token)).await)?;
        }
        ignore_missing(self.store.delete(&session_path(id)).await)?;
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
