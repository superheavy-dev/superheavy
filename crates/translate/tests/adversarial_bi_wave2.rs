//! Grouping sets over empty input and window frames without ORDER BY: the translator must
//! answer as Snowflake 10.43.102 does (no grand-total row, and a frame needs an ORDER BY).

use duckdb::Connection;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, ColumnDef, Lookup, MemoryCatalog, Session, TableDef, translate,
};

fn catalog_and_session() -> (MemoryCatalog, Session) {
    let mut cat = MemoryCatalog::default();
    let col = |name: &str, source_type: &str| ColumnDef {
        name: Ident(name.into()),
        source_type: source_type.into(),
        collation: None,
        protected: false,
    };
    cat.insert(
        ["DB", "PUBLIC", "ORDERS"],
        Lookup::Table(TableDef {
            table: TableRef {
                source: SourceId("s".into()),
                path: vec![
                    Ident("DB".into()),
                    Ident("PUBLIC".into()),
                    Ident("ORDERS".into()),
                ],
            },
            engine_relation: "orders".into(),
            columns: vec![
                col("ID", "NUMBER(38,0)"),
                col("REGION", "VARCHAR"),
                col("STATUS", "VARCHAR"),
                col("AMOUNT", "NUMBER(12,2)"),
            ],
        }),
    );
    let session = Session::new(Some(Ident("DB".into())), Some(Ident("PUBLIC".into())));
    (cat, session)
}

fn duckdb_conn() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        r#"CREATE TABLE orders (
            "ID" DECIMAL(38,0),
            "REGION" VARCHAR,
            "STATUS" VARCHAR,
            "AMOUNT" DECIMAL(12,2)
        );
        INSERT INTO orders VALUES
            (1, 'West', 'complete', 100.00),
            (2, 'West', 'complete', 50.00);"#,
    )
    .unwrap();
    conn
}

#[test]
fn rollup_and_grouping_sets_on_empty_input_must_not_emit_phantom_grand_total() {
    // Snowflake: 10.43.102 returns 0 rows for all three statements on empty input.
    let (cat, session) = catalog_and_session();
    let allow = Allowlist::shipped();
    let conn = duckdb_conn();

    for sql in [
        "SELECT region, status, SUM(amount) AS s FROM orders WHERE 1 = 0 GROUP BY ROLLUP (region, status)",
        "SELECT region, status, SUM(amount) AS s, GROUPING(region, status) AS g FROM orders WHERE 1 = 0 GROUP BY GROUPING SETS ((region, status), (region), ())",
        "SELECT SUM(amount) AS s FROM orders WHERE 1 = 0 GROUP BY GROUPING SETS (())",
    ] {
        let tr = translate(sql, &session, &cat);
        if let Ok(servable) = allow.admit(&tr) {
            let mut stmt = conn.prepare(servable.sql()).unwrap();
            let count = stmt.query_map([], |_| Ok(())).unwrap().count();
            assert_eq!(
                count,
                0,
                "Snowflake returns 0 rows on empty input, but DuckDB returned {count} row(s)\n  Snowflake: {sql}\n  DuckDB: {}",
                servable.sql()
            );
        }
    }
}

#[test]
fn rows_window_frame_without_order_by_must_be_refused() {
    // Snowflake: 10.43.102 raises SQL compilation error 002305 ("Window frame requires an ORDER BY clause").
    let (cat, session) = catalog_and_session();
    let allow = Allowlist::shipped();

    for sql in [
        "SELECT id, SUM(amount) OVER (ROWS UNBOUNDED PRECEDING) AS s FROM orders",
        "SELECT id, SUM(amount) OVER (PARTITION BY region ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM orders",
        "SELECT region, SUM(SUM(amount)) OVER (ROWS UNBOUNDED PRECEDING) AS s FROM orders GROUP BY region",
        "SELECT id, SUM(amount) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS s FROM orders",
    ] {
        let tr = translate(sql, &session, &cat);
        assert!(
            allow.admit(&tr).is_err(),
            "ROWS window frame without ORDER BY was served instead of refused\n  SQL: {sql}\n  DuckDB: {}",
            allow.admit(&tr).unwrap().sql()
        );
    }
}
