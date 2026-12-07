use serde::{Deserialize, Serialize};
use superheavy_core::{SourceId, TableRef};
use superheavy_snowflake::{parse_table_name, table_name};

/// The databases and schemas whose tables sync may copy and serve, chosen by the owner once.
/// Inside it, sync picks the tables from the account's reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Scope {
    /// Databases (`DB`) and schemas (`DB.SCHEMA`) whose tables may be copied.
    pub include: Vec<String>,
    /// Databases and schemas inside `include` whose tables are never copied.
    pub exclude: Vec<String>,
    /// Whether tables under masking, projection or row access policies may be copied when the
    /// mirror can keep their policies.
    pub protected: bool,
    /// The most the owner lets sync spend on copies per day, in US dollars.
    pub max_usd_per_day: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved: Option<ScopeApproval>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScopeApproval {
    pub at: String,
    pub revision: String,
}

pub(crate) fn container(source: &SourceId, name: &str) -> Result<String, String> {
    let parsed = parse_table_name(source, name).map_err(|e| format!("{name}: {e}"))?;
    match parsed.path.len() {
        1 | 2 => Ok(table_name(&parsed)),
        _ => Err(format!(
            "{name} is not a database or a schema; name it as DATABASE or DATABASE.SCHEMA"
        )),
    }
}

impl Scope {
    pub fn new(
        source: &SourceId,
        include: &[String],
        exclude: &[String],
        protected: bool,
        max_usd_per_day: f64,
    ) -> Result<Self, String> {
        let parse = |names: &[String]| {
            let mut parsed = names
                .iter()
                .map(|name| container(source, name))
                .collect::<Result<Vec<_>, _>>()?;
            parsed.sort();
            parsed.dedup();
            Ok::<_, String>(parsed)
        };
        Ok(Self {
            include: parse(include)?,
            exclude: parse(exclude)?,
            protected,
            max_usd_per_day,
            approved: None,
        })
    }

    pub fn contains(&self, table: &TableRef) -> bool {
        let under = |names: &[String]| {
            names.iter().any(|name| {
                parse_table_name(&table.source, name).is_ok_and(|container| {
                    container.path.len() < table.path.len()
                        && table.path.starts_with(&container.path)
                })
            })
        };
        under(&self.include) && !under(&self.exclude)
    }

    pub fn same_bounds(&self, other: &Scope) -> bool {
        self.include == other.include
            && self.exclude == other.exclude
            && self.protected == other.protected
            && self.max_usd_per_day == other.max_usd_per_day
    }

    pub fn describe(&self) -> String {
        format!(
            "{}{}; protected tables {}; at most USD {:.2}/day of sync",
            self.include.join(", "),
            if self.exclude.is_empty() {
                String::new()
            } else {
                format!(", excluding {}", self.exclude.join(", "))
            },
            if self.protected {
                "allowed where the mirror keeps their policies"
            } else {
                "not copied"
            },
            self.max_usd_per_day,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> SourceId {
        SourceId("acct".into())
    }

    fn t(name: &str) -> TableRef {
        parse_table_name(&source(), name).unwrap()
    }

    fn scope(include: &[&str], exclude: &[&str]) -> Scope {
        let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        Scope::new(&source(), &names(include), &names(exclude), false, 1.0).unwrap()
    }

    #[test]
    fn a_scope_holds_tables_under_its_databases_and_schemas_minus_its_exclusions() {
        let scope = scope(&["sales", "Analytics.Public"], &["SALES.PII"]);
        assert_eq!(scope.include, ["ANALYTICS.PUBLIC", "SALES"]);
        assert!(scope.contains(&t("SALES.PUBLIC.ORDERS")));
        assert!(scope.contains(&t("ANALYTICS.PUBLIC.EVENTS")));
        assert!(!scope.contains(&t("SALES.PII.CUSTOMERS")));
        assert!(!scope.contains(&t("ANALYTICS.STAGING.EVENTS")));
        assert!(!scope.contains(&t("SALESX.PUBLIC.ORDERS")));
        assert!(!scope.contains(&t(r#""sales".PUBLIC.ORDERS"#)));
    }

    #[test]
    fn a_table_name_is_not_a_scope() {
        assert!(container(&source(), "DB.S.T").is_err());
        assert!(container(&source(), "").is_err());
        assert_eq!(container(&source(), r#""a b".s"#).unwrap(), r#""a b".S"#);
    }
}
