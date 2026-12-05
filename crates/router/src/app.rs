//! Answers for applications that query the mirror directly, with no Snowflake session behind
//! them. A statement is answered as a Snowflake session with default parameters would see it,
//! under the same translation, allowlist, policy and freshness rules as a front-door statement,
//! except that no table under a row access policy is read: with no Snowflake session there is
//! no role to choose the policy's copy by.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use serde_json::Value as Json;
use superheavy_core::{MirrorColumn, ObjectStore, TableRef};
use superheavy_translate::{ColumnSet, OutputColumn, translate};

use crate::instant::{Pinned, common_instant};
use crate::mirror::{self, Names};
use crate::{Context, Router, SourceClock, Upstream, Worker, display, params, statement};

/// The context an application statement is named and evaluated in.
#[derive(Clone, Copy, Debug)]
pub struct AppSession<'a> {
    pub database: Option<&'a str>,
    pub schema: Option<&'a str>,
    /// The IANA zone CURRENT_DATE and TIMESTAMP_LTZ values are read in.
    pub time_zone: &'a str,
}

/// A mirrored table a translated statement reads, under the name the engine reads it by.
#[derive(Clone, Copy, Debug)]
pub struct Relation<'a> {
    pub name: &'a str,
    pub table: &'a TableRef,
    /// The columns of the pinned copy.
    pub columns: &'a [MirrorColumn],
}

/// An application statement answered from the mirror.
#[derive(Debug)]
pub struct Answer {
    pub output: Vec<OutputColumn>,
    pub batches: Vec<RecordBatch>,
    /// How far the answer is behind the source now; `None` for a statement that reads no table.
    pub staleness: Option<Duration>,
}

struct NoSession;

impl Upstream for NoSession {
    async fn describe(&self, _: &str) -> Option<Json> {
        None
    }

    async fn run(&self, _: &str) -> Option<Json> {
        None
    }
}

impl<S: ObjectStore + Sync, W: Worker, C: SourceClock> Router<S, W, C> {
    /// The result columns `sql` would have, from the tables the mirror held at the last
    /// refresh, or why it cannot be answered. Nothing is read or run.
    pub fn prepare(
        &self,
        sql: &str,
        session: &AppSession<'_>,
    ) -> Result<Vec<OutputColumn>, String> {
        let now = self.clock.now().ok_or("source_clock_unknown")?;
        let parameters = parameters(session);
        let names = Names::new(self.view().names.clone());
        let translated = params::session(
            session.database,
            session.schema,
            &parameters,
            self.clock.earliest(),
            now,
        );
        let translation = translate(sql, &translated, &names);
        let servable = self.admit(&translation)?;
        Ok(servable.output().to_vec())
    }

    /// Answers one SELECT from copies equal to the source at one common instant within every
    /// table's tolerance. `scope` receives the DuckDB statement and every relation it reads,
    /// and returns the statement the engine runs instead, or why it may not run.
    pub async fn answer(
        &self,
        sql: &str,
        session: &AppSession<'_>,
        scope: impl FnOnce(&str, &[Relation<'_>]) -> Result<String, String>,
    ) -> Result<Answer, String> {
        let epoch = self.epoch.load(std::sync::atomic::Ordering::SeqCst);
        let now = self.clock.now().ok_or("source_clock_unknown")?;
        let earliest = self.clock.earliest();
        let parameters = parameters(session);
        let json: BTreeMap<String, Json> = parameters
            .iter()
            .map(|(k, v)| (k.clone(), Json::String(v.clone())))
            .collect();
        let cx = Context {
            session: "",
            user: None,
            role: None,
            secondary_roles: "",
            warehouse: None,
            database: session.database,
            schema: session.schema,
            parameters: &json,
            format: None,
        };

        let first = Names::new(self.view().names.clone());
        let translated =
            params::session(session.database, session.schema, &parameters, earliest, now);
        let translation = translate(sql, &translated, &first);
        self.admit(&translation)?;
        let tables = first.resolved();
        let constructs: Vec<_> = translation
            .outcome
            .as_ref()
            .map(|c| c.constructs().iter().cloned().collect())
            .unwrap_or_default();
        if let Some(limit) = constructs
            .iter()
            .find(|c| c.0.contains("LIMIT") && c.0 != "clause:LIMIT")
        {
            return Err(format!("unsupported:{}", limit.0));
        }

        let mut ran = false;
        let fresh = self.fresh(&tables, now, &cx, &NoSession, &mut ran).await?;
        if let Some(t) = fresh.iter().find(|t| t.class_key.is_some()) {
            return Err(format!("policy_row_access:{}", display(&t.table)));
        }
        self.unchanged(epoch)?;
        let mut defs = HashMap::new();
        for t in &fresh {
            mirror::define(
                &mut defs,
                &t.table,
                self.worker.relation(&t.served),
                mirror::columns(Some(&t.policies), None),
            );
        }
        let second = Names::new(Arc::new(defs));
        let translation = translate(sql, &translated, &second);
        let servable = self.admit(&translation)?;
        if servable.row_limit() != statement::top_limit(sql) {
            return Err("unsupported:row limit".into());
        }
        if second.resolved() != tables {
            return Err("mirror_changed".into());
        }
        if !matches!(translation.columns, ColumnSet::Complete(_)) {
            return Err("columns_incomplete".into());
        }

        let watermarks: Vec<_> = fresh.iter().map(|t| t.reading.watermark()).collect();
        let pinned: Vec<Pinned<'_>> = fresh
            .iter()
            .zip(&watermarks)
            .map(|(t, watermark)| Pinned {
                name: display(&t.table),
                watermark,
                fenced: t.reading.state().fenced(),
                written: self.written(&t.table),
                tolerance: self.config.tolerance(&t.table),
            })
            .collect();
        let staleness = common_instant(&pinned, now)?.map(|(_, staleness)| staleness);

        let names: Vec<String> = fresh
            .iter()
            .map(|t| self.worker.relation(&t.served))
            .collect();
        let relations: Vec<Relation<'_>> = fresh
            .iter()
            .zip(&names)
            .map(|(t, name)| Relation {
                name,
                table: &t.table,
                columns: &t.copy.columns,
            })
            .collect();
        let run_sql = scope(servable.run_sql(), &relations)?;
        let pins: Vec<_> = fresh.iter().map(|t| t.copy.mirror.clone()).collect();
        let batches = self
            .worker
            .run(session.time_zone, &run_sql, &pins)
            .await
            .map_err(|_| "engine_error".to_string())?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if servable
            .row_limit()
            .is_some_and(|limit| rows as u64 > limit)
        {
            return Err("limit_reached".into());
        }
        self.unchanged(epoch)?;
        Ok(Answer {
            output: servable.output().to_vec(),
            batches,
            staleness,
        })
    }
}

fn parameters(session: &AppSession<'_>) -> BTreeMap<String, String> {
    BTreeMap::from([("TIMEZONE".to_owned(), session.time_zone.to_owned())])
}
