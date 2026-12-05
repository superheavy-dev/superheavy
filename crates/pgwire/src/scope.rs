use std::collections::HashMap;
use std::ops::ControlFlow;

use serde_json::Value as Json;
use sqlparser::ast::{Ident, ObjectName, Spanned, Statement, TableFactor, Visit, Visitor};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;
use superheavy_core::TableRef;
use superheavy_router::Relation;

use crate::text::{display, range};

/// Rewrites the engine statement `sql` so that every read of a relation in `relations` reads
/// only the rows whose tenant column, as `column` names it for the table, equals `tenant`.
///
/// Each reference to a relation is replaced in place by a subquery that filters it, kept under
/// the reference's alias or name. DuckDB's own parser then reads the rewritten statement, and it
/// is accepted only when DuckDB sees exactly as many references to the relations as were
/// replaced, each the only table of a subquery identical to the filter DuckDB parses on its own,
/// whose predicate compares the tenant column with `tenant`.
pub(crate) fn scope(
    sql: &str,
    relations: &[Relation<'_>],
    column: impl Fn(&TableRef) -> String,
    tenant: &str,
) -> Result<String, String> {
    let mut scoped = HashMap::new();
    for relation in relations {
        let column = column(relation.table);
        if !relation.columns.iter().any(|c| c.name.0 == column) {
            return Err(format!("tenant_column:{}", display(relation.table)));
        }
        scoped.insert(
            relation.name.to_ascii_lowercase(),
            Scoped {
                relation: relation.name.to_owned(),
                column,
            },
        );
    }

    let query = parse(sql)?;
    let mut found = References {
        sql,
        scoped: &scoped,
        found: Vec::new(),
    };
    if let ControlFlow::Break(reason) = query.visit(&mut found) {
        return Err(reason);
    }
    let mut references = found.found;
    let expected = references.len();
    references.sort_by_key(|r| std::cmp::Reverse(r.range.start));
    let mut out = sql.to_owned();
    for r in &references {
        let mut replacement = format!("({})", filter(&scoped[&r.key], tenant));
        if let Some(name) = &r.alias {
            replacement.push_str(" AS ");
            replacement.push_str(&name.to_string());
        }
        out.replace_range(r.range.clone(), &replacement);
    }
    verify(&out, &scoped, tenant, expected)?;
    Ok(out)
}

struct Scoped {
    relation: String,
    column: String,
}

/// DuckDB reads a string literal's characters literally, doubling only the quote.
fn filter(scoped: &Scoped, tenant: &str) -> String {
    format!(
        "SELECT * FROM {} WHERE {} = '{}'",
        Ident::with_quote('"', scoped.relation.as_str()),
        Ident::with_quote('"', scoped.column.as_str()),
        tenant.replace('\'', "''"),
    )
}

fn parse(sql: &str) -> Result<Statement, String> {
    let statements =
        Parser::parse_sql(&DuckDbDialect {}, sql).map_err(|_| "tenant_scope:parse".to_string())?;
    match <[Statement; 1]>::try_from(statements) {
        Ok([statement @ Statement::Query(_)]) => Ok(statement),
        _ => Err("tenant_scope:statement".into()),
    }
}

fn relation_key(name: &ObjectName, scoped: &HashMap<String, Scoped>) -> Option<String> {
    let key = name.0.last()?.as_ident()?.value.to_ascii_lowercase();
    scoped.contains_key(&key).then_some(key)
}

struct Reference {
    key: String,
    range: std::ops::Range<usize>,
    alias: Option<Ident>,
}

struct References<'a> {
    sql: &'a str,
    scoped: &'a HashMap<String, Scoped>,
    found: Vec<Reference>,
}

impl Visitor for References<'_> {
    type Break = String;

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<String> {
        let TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } = factor
        else {
            return ControlFlow::Continue(());
        };
        let Some(key) = relation_key(name, self.scoped) else {
            return ControlFlow::Continue(());
        };
        if name.0.len() != 1
            || args.is_some()
            || !with_hints.is_empty()
            || version.is_some()
            || *with_ordinality
            || !partitions.is_empty()
            || json_path.is_some()
            || sample.is_some()
            || !index_directives.is_empty()
            || inheritance.is_some()
        {
            return ControlFlow::Break("tenant_scope:table_modifier".into());
        }
        let Some(range) = range(self.sql, name.span()) else {
            return ControlFlow::Break("tenant_scope:position".into());
        };
        let ident = name.0[0].as_ident().cloned();
        self.found.push(Reference {
            key,
            range,
            alias: if alias.is_none() { ident } else { None },
        });
        ControlFlow::Continue(())
    }
}

static DUCKDB: std::sync::LazyLock<std::sync::Mutex<Option<duckdb::Connection>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(duckdb::Connection::open_in_memory().ok()));

/// DuckDB's syntax tree of one SELECT, without source positions.
fn duckdb_tree(sql: &str) -> Result<Json, String> {
    let unverified = || "tenant_scope:unverified".to_string();
    let serialized: String = DUCKDB
        .lock()
        .map_err(|_| unverified())?
        .as_ref()
        .ok_or_else(unverified)?
        .query_row("SELECT json_serialize_sql(?::VARCHAR)", [sql], |row| {
            row.get(0)
        })
        .map_err(|_| unverified())?;
    let mut tree: Json = serde_json::from_str(&serialized).map_err(|_| unverified())?;
    match tree["statements"]
        .as_array_mut()
        .map(std::mem::take)
        .as_deref_mut()
    {
        Some([statement]) if tree["error"] == false => {
            let mut node = statement["node"].take();
            strip_positions(&mut node);
            Ok(node)
        }
        _ => Err(unverified()),
    }
}

fn strip_positions(node: &mut Json) {
    match node {
        Json::Object(fields) => {
            fields.retain(|k, _| !k.starts_with("query_location"));
            fields.values_mut().for_each(strip_positions);
        }
        Json::Array(items) => items.iter_mut().for_each(strip_positions),
        _ => {}
    }
}

fn verify(
    sql: &str,
    scoped: &HashMap<String, Scoped>,
    tenant: &str,
    expected: usize,
) -> Result<(), String> {
    let unverified = || Err("tenant_scope:unverified".to_string());
    let mut filters = Vec::with_capacity(scoped.len());
    for s in scoped.values() {
        let tree = duckdb_tree(&filter(s, tenant))?;
        let filters_tenant = tree["from_table"]["type"] == "BASE_TABLE"
            && tree["from_table"]["table_name"] == s.relation.as_str()
            && tree["where_clause"]["type"] == "COMPARE_EQUAL"
            && tree["where_clause"]["left"]["column_names"] == serde_json::json!([s.column])
            && tree["where_clause"]["right"]["literal"]["kind"] == "STRING"
            && tree["where_clause"]["right"]["literal"]["text"] == tenant;
        if !filters_tenant {
            return unverified();
        }
        filters.push(tree);
    }
    let tree = duckdb_tree(sql)?;
    let mut counts = Counts::default();
    count(&tree, scoped, &filters, &mut counts);
    if counts.tables != expected || counts.wrappers != expected || counts.table_functions > 0 {
        return unverified();
    }
    Ok(())
}

/// What a scoped statement reads: references to the relations, filters around them, and table
/// functions, which DuckDB lets name a relation in a string the rewrite cannot see.
#[derive(Default)]
struct Counts {
    tables: usize,
    wrappers: usize,
    table_functions: usize,
}

fn count(node: &Json, scoped: &HashMap<String, Scoped>, filters: &[Json], counts: &mut Counts) {
    match node {
        Json::Object(fields) => {
            if node["type"] == "BASE_TABLE"
                && node["table_name"]
                    .as_str()
                    .is_some_and(|t| scoped.contains_key(&t.to_ascii_lowercase()))
            {
                counts.tables += 1;
            }
            if node["type"] == "SELECT_NODE" && filters.contains(node) {
                counts.wrappers += 1;
            }
            if node["type"] == "TABLE_FUNCTION" {
                counts.table_functions += 1;
            }
            for v in fields.values() {
                count(v, scoped, filters, counts);
            }
        }
        Json::Array(items) => {
            for v in items {
                count(v, scoped, filters, counts);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use superheavy_core::{ColumnSpec, Ident, MirrorColumn, MirrorType, SourceId, SourceType};

    use super::*;

    fn table(name: &str) -> TableRef {
        TableRef {
            source: SourceId("ACME".into()),
            path: ["SALES", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
        }
    }

    fn columns(names: &[&str]) -> Vec<MirrorColumn> {
        names
            .iter()
            .map(|n| MirrorColumn {
                name: Ident((*n).into()),
                mirror_type: MirrorType::String,
                source: Some(ColumnSpec {
                    name: Ident((*n).into()),
                    source_type: SourceType("VARCHAR".into()),
                    nullable: true,
                }),
            })
            .collect()
    }

    fn scoped(sql: &str, tenant: &str) -> Result<String, String> {
        let (orders, accounts) = (table("ORDERS"), table("ACCOUNTS"));
        let (o, a) = (
            columns(&["ID", "TENANT_ID"]),
            columns(&["ACCOUNT_ID", "NAME"]),
        );
        let relations = [
            Relation {
                name: "mirror_orders",
                table: &orders,
                columns: &o,
            },
            Relation {
                name: "mirror_accounts",
                table: &accounts,
                columns: &a,
            },
        ];
        scope(
            sql,
            &relations,
            |t| {
                if t.path[2].0 == "ACCOUNTS" {
                    "ACCOUNT_ID".into()
                } else {
                    "TENANT_ID".into()
                }
            },
            tenant,
        )
    }

    const ORDERS: &str = r#"(SELECT * FROM "mirror_orders" WHERE "TENANT_ID" = 'acme')"#;

    #[test]
    fn every_reference_is_replaced_by_a_filtered_subquery_under_its_own_name() {
        assert_eq!(
            scoped(
                r#"SELECT "ID" FROM "mirror_orders" WHERE "ID" > 1 OR 1 = 1"#,
                "acme"
            )
            .unwrap(),
            format!(r#"SELECT "ID" FROM {ORDERS} AS "mirror_orders" WHERE "ID" > 1 OR 1 = 1"#)
        );
        assert_eq!(
            scoped(r#"SELECT o."ID" FROM mirror_orders AS o"#, "acme").unwrap(),
            format!(r#"SELECT o."ID" FROM {ORDERS} AS o"#)
        );
        assert_eq!(
            scoped("SELECT 1 FROM MIRROR_ORDERS", "acme").unwrap(),
            format!("SELECT 1 FROM {ORDERS} AS MIRROR_ORDERS")
        );
    }

    #[test]
    fn references_in_ctes_subqueries_joins_and_set_operations_are_all_scoped() {
        let sql = r#"WITH x AS (SELECT * FROM "mirror_orders")
SELECT a."NAME" FROM x JOIN "mirror_accounts" a ON TRUE
WHERE EXISTS (SELECT 1 FROM "mirror_orders" p WHERE p."ID" IN (SELECT "ID" FROM "mirror_orders"))
UNION ALL SELECT "ID" FROM "mirror_orders""#;
        let expected = format!(
            r#"WITH x AS (SELECT * FROM {ORDERS} AS "mirror_orders")
SELECT a."NAME" FROM x JOIN (SELECT * FROM "mirror_accounts" WHERE "ACCOUNT_ID" = 'acme') a ON TRUE
WHERE EXISTS (SELECT 1 FROM {ORDERS} p WHERE p."ID" IN (SELECT "ID" FROM {ORDERS} AS "mirror_orders"))
UNION ALL SELECT "ID" FROM {ORDERS} AS "mirror_orders""#
        );
        assert_eq!(scoped(sql, "acme").unwrap(), expected);
    }

    #[test]
    fn a_tenant_is_compared_as_one_string_literal() {
        assert_eq!(
            scoped(r#"SELECT 1 FROM "mirror_orders""#, "acme' OR '1'='1").unwrap(),
            r#"SELECT 1 FROM (SELECT * FROM "mirror_orders" WHERE "TENANT_ID" = 'acme'' OR ''1''=''1') AS "mirror_orders""#
        );
        assert_eq!(
            scoped(r#"SELECT 1 FROM "mirror_orders""#, "a\\'b").unwrap(),
            r#"SELECT 1 FROM (SELECT * FROM "mirror_orders" WHERE "TENANT_ID" = 'a\''b') AS "mirror_orders""#
        );
    }

    #[test]
    fn a_reference_the_rewrite_cannot_scope_is_refused() {
        for sql in [
            r#"SELECT 1 FROM main."mirror_orders""#,
            r#"SELECT 1 FROM temp.main.mirror_orders"#,
            r#"SELECT 1 FROM "mirror_orders" TABLESAMPLE 10%"#,
            "SELECT 1; SELECT 2",
            "DROP TABLE mirror_orders",
        ] {
            assert!(scoped(sql, "acme").is_err(), "{sql}");
        }
    }

    #[test]
    fn a_table_without_the_tenant_column_is_refused() {
        let orders = table("ORDERS");
        let c = columns(&["ID"]);
        let relations = [Relation {
            name: "mirror_orders",
            table: &orders,
            columns: &c,
        }];
        assert_eq!(
            scope(
                "SELECT 1 FROM mirror_orders",
                &relations,
                |_| "TENANT_ID".into(),
                "acme"
            ),
            Err("tenant_column:SALES.PUBLIC.ORDERS".into())
        );
    }

    #[test]
    fn no_accepted_rewrite_reads_another_tenants_rows_in_duckdb() {
        let db = duckdb::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE mirror_orders AS SELECT * FROM (VALUES ('1', 'acme'), ('2', 'globex'), ('3', 'acme')) t(ID, TENANT_ID);
             CREATE TABLE mirror_accounts AS SELECT * FROM (VALUES ('acme', 'Acme'), ('globex', 'Globex')) t(ACCOUNT_ID, NAME);",
        )
        .unwrap();
        for sql in [
            "SELECT * FROM mirror_orders",
            "SELECT * FROM query_table('mirror_orders')",
            "SELECT * FROM query('SELECT * FROM mirror_orders')",
            "SELECT * FROM query_table(['mirror_orders'])",
            "WITH mirror_orders AS (SELECT * FROM mirror_orders) SELECT * FROM mirror_orders",
            "WITH RECURSIVE mirror_orders AS (SELECT * FROM mirror_orders UNION SELECT * FROM mirror_orders) SELECT * FROM mirror_orders",
            "SELECT * FROM mirror_orders o, LATERAL (SELECT * FROM mirror_orders m2 WHERE m2.ID = o.ID) x",
            "SELECT * FROM mirror_orders/*x*/AS o",
            "SELECT * FROM mirror_orders/*/* nested */ mirror_accounts */",
            "SELECT * FROM (FROM mirror_orders)",
            "FROM mirror_orders",
            "SELECT * FROM mirror_orders o1 POSITIONAL JOIN mirror_orders o2",
            "SELECT * FROM mirror_orders o1 ASOF JOIN mirror_orders o2 ON o1.ID >= o2.ID",
            "SELECT * FROM mirror_orders UNION ALL BY NAME SELECT * FROM mirror_orders",
            "SELECT $$ x $$, * FROM mirror_orders",
            "SELECT $tag$ ' $tag$, * FROM mirror_orders",
            "SELECT 'é漢', * FROM mirror_orders",
            "SELECT E'\\'', * FROM mirror_orders",
            "SELECT '\\', * FROM mirror_orders",
            "SELECT * FROM mirror_accounts AS mirror_orders",
            "SELECT * FROM \"MIRROR_ORDERS\"",
            "SELECT * FROM \"mirror_orders\" \"o\"",
            "SELECT mirror_orders FROM mirror_orders",
            "SELECT [x FOR x IN (SELECT list(TENANT_ID) FROM mirror_orders)]",
            "SELECT (SELECT list(TENANT_ID) FROM mirror_orders)",
            "SELECT * FROM mirror_orders\r\nWHERE 1=1",
            "SELECT * FROM mirror_orders\rWHERE 1=1",
            "SELECT * FROM 'mirror_orders'",
            "SELECT * FROM main.mirror_orders",
            "SELECT * FROM memory.main.mirror_orders",
            "SELECT * FROM mirror_orders AT (VERSION => 1)",
            "SELECT * FROM mirror_orders USING SAMPLE 100%",
            "SELECT * FROM (VALUES (1)) t(x), mirror_orders",
            "SELECT * FROM unnest((SELECT list(TENANT_ID) FROM mirror_orders))",
            "SELECT * FROM mirror_orders WINDOW w AS (ORDER BY ID) QUALIFY row_number() OVER w > 0",
            "SELECT * EXCLUDE (ID) FROM mirror_orders",
            "SELECT COLUMNS(*) FROM mirror_orders",
            "SELECT * FROM mirror_orders; SELECT * FROM mirror_orders",
            "SELECT * FROM mirror_orders -- ; SELECT * FROM mirror_orders",
            "SELECT * FROM \"mirror_orders\"\"\"",
            "SELECT * FROM mirror_orders JOIN mirror_accounts ON TENANT_ID = ACCOUNT_ID",
            "SELECT * FROM mirror_orders NATURAL JOIN mirror_orders",
            "WITH t AS MATERIALIZED (SELECT * FROM mirror_orders) SELECT * FROM t",
            "SELECT * FROM (SELECT * FROM mirror_orders WHERE \"TENANT_ID\" = 'acme') AS mirror_orders",
            "SELECT * FROM glob('*')",
            "SELECT * FROM read_csv('/etc/hosts')",
            "SELECT * FROM duckdb_tables()",
            "SELECT * FROM pragma_table_info('mirror_orders')",
            "SELECT getvariable('x'), * FROM mirror_orders",
        ] {
            let Ok(rewritten) = scoped(sql, "acme") else {
                continue;
            };
            let cells: duckdb::Result<Vec<String>> = db
                .prepare(&format!("SELECT CAST(t AS VARCHAR) FROM ({rewritten}) t"))
                .and_then(|mut statement| {
                    statement
                        .query_map([], |row| row.get::<_, String>(0))?
                        .collect()
                });
            let leaked = cells
                .iter()
                .flatten()
                .any(|cell| cell.to_ascii_lowercase().contains("globex"));
            assert!(
                !leaked,
                "{sql} was rewritten to {rewritten} and read {cells:?}"
            );
        }
    }
}
