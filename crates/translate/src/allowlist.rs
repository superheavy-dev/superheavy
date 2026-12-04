use std::collections::BTreeMap;

use serde::Deserialize;

use crate::translate::{Construct, OutputColumn, Refusal, Translation};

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
            output: candidate.output().to_vec(),
        })
    }
}

/// A DuckDB statement built only from allowlisted constructs.
#[derive(Clone, Debug)]
pub struct Servable {
    sql: String,
    output: Vec<OutputColumn>,
}

impl Servable {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn output(&self) -> &[OutputColumn] {
        &self.output
    }
}
