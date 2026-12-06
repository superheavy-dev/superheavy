use std::collections::BTreeMap;

use serde::Deserialize;

use crate::translate::{Construct, OutputColumn, Probe, Refusal, Translation};

/// The constructs the differential suite has proven equal to Snowflake, each with the recorded
/// cases that prove it.
///
/// The shipped list is `allowlist.toml`: one `[[entry]]` per construct, with `construct`, the
/// key a [crate::Candidate] reports, and `cases`, the golden case names that cover it.
#[derive(Clone, Debug, Default)]
pub struct Allowlist {
    entries: BTreeMap<Construct, Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    entry: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    construct: String,
    cases: Vec<String>,
}

impl Allowlist {
    pub fn shipped() -> Allowlist {
        Allowlist::parse(include_str!("../allowlist.toml")).expect("the shipped allowlist parses")
    }

    pub fn parse(text: &str) -> Result<Allowlist, toml::de::Error> {
        let file: File = toml::from_str(text)?;
        Ok(Allowlist {
            entries: file
                .entry
                .into_iter()
                .map(|e| (Construct(e.construct), e.cases))
                .collect(),
        })
    }

    pub fn entries(&self) -> impl Iterator<Item = (&Construct, &[String])> {
        self.entries.iter().map(|(c, cases)| (c, cases.as_slice()))
    }

    /// The statement to serve, or every reason it must go to Snowflake.
    pub fn admit(&self, translation: &Translation) -> Result<Servable, Vec<Refusal>> {
        let candidate = translation.outcome.as_ref().map_err(Clone::clone)?;
        let missing: Vec<Refusal> = candidate
            .constructs()
            .iter()
            .filter(|c| !self.entries.contains_key(*c))
            .cloned()
            .map(Refusal::NotAllowlisted)
            .collect();
        if !missing.is_empty() {
            return Err(missing);
        }
        Ok(Servable {
            sql: candidate.unproven_sql().to_string(),
            probe: candidate.probe.clone(),
            output: candidate.output().to_vec(),
        })
    }
}

/// A DuckDB statement built only from allowlisted constructs.
#[derive(Clone, Debug)]
pub struct Servable {
    sql: String,
    probe: Option<Probe>,
    output: Vec<OutputColumn>,
}

impl Servable {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The statement to run to serve: [Servable::sql] with the outermost LIMIT, FETCH or TOP
    /// raised by one row when it asks for any rows. A limit of zero is run as it is, since
    /// Snowflake answers it with no rows whatever the table holds. A limit under an ORDER BY
    /// of a single SELECT is run as it is too: the statement fails in the engine when the limit
    /// would cut through rows that tie on every sort key, and otherwise Snowflake returns the
    /// same rows.
    pub fn run_sql(&self) -> &str {
        self.probe.as_ref().map_or(&self.sql, |p| &p.sql)
    }

    /// The row count the outermost LIMIT, FETCH or TOP asks for. When [Servable::run_sql]
    /// returns more rows than this, the limit cut rows Snowflake may pick differently and the
    /// result must not be served; otherwise it is the whole answer.
    pub fn row_limit(&self) -> Option<u64> {
        self.probe.as_ref().map(|p| p.row_limit)
    }

    pub fn output(&self) -> &[OutputColumn] {
        &self.output
    }
}
