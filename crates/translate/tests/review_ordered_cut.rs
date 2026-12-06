mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{Allowlist, LIMIT_THROUGH_TIES, NullOrdering, Refusal, translate};

fn inputs() -> (Connection, superheavy_translate::MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "CUTS"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("K", "NUMBER(38,0)"),
            col("V", "FLOAT"),
            col("TS", "TIMESTAMP_NTZ(9)"),
        ],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_cuts(ID DECIMAL(38,0), K DECIMAL(38,0), V DOUBLE, TS TIMESTAMP);
         INSERT INTO sales_public_cuts VALUES
         (1,1,'-0.0','2025-12-01'), (2,2,'0.0','2025-12-01'),
         (3,2,'NaN','2025-12-01'), (4,NULL,'NaN','2025-12-01'),
         (5,NULL,1,'2025-12-01')",
    )
    .unwrap();
    (db, catalog)
}

#[test]
fn a_nanosecond_literal_is_refused_whatever_separates_date_and_time() {
    let (_, catalog) = inputs();
    for separator in [" ", "T", "\t", r"\t", "\n", r"\n", "  "] {
        for sql in [
            format!(
                "select id from cuts where ts = cast('2025-12-01{separator}00:00:00.000000500' as timestamp_ntz)"
            ),
            format!(
                "select id from cuts where ts = '2025-12-01{separator}00:00:00.000000500'::timestamp_ntz(9)"
            ),
            format!(
                "select id from cuts where ts = timestamp_ntz '2025-12-01{separator}00:00:00.000000500'"
            ),
        ] {
            let tr = translate(&sql, &session(), &catalog);
            assert!(Allowlist::shipped().admit(&tr).is_err(), "{sql:?}");
        }
    }
}

#[test]
fn opposite_sign_nans_tie_on_the_sort_key() {
    let (db, catalog) = inputs();
    db.execute("UPDATE sales_public_cuts SET v = -v WHERE id = 4", [])
        .unwrap();
    let sign: bool = db
        .query_row(
            "SELECT signbit(v) FROM sales_public_cuts WHERE id = 4",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(sign);
    let run = |sql: &str| {
        let tr = translate(sql, &session(), &catalog);
        let s = Allowlist::shipped().admit(&tr).unwrap();
        db.query_row(s.run_sql(), [], |r| r.get::<_, i64>(0))
    };
    let err = run("select id from cuts order by v desc nulls last limit 1").unwrap_err();
    assert!(err.to_string().contains(LIMIT_THROUGH_TIES), "{err}");
    assert_eq!(
        run("select id from cuts order by v desc nulls last, id desc limit 1").unwrap(),
        4
    );
    assert_eq!(
        run("select id from cuts order by v desc nulls last, id limit 1").unwrap(),
        3
    );
    assert_eq!(
        run("select id from cuts order by v, id desc limit 1").unwrap(),
        1
    );
}

#[test]
fn cut_matrix() {
    let (db, catalog) = inputs();
    let mut custom = session();
    custom.null_ordering = NullOrdering::First;
    for (sql, result) in [
        ("select id from cuts order by k limit 1", Some(vec![1])),
        ("select id from cuts order by k desc limit 1", None),
        (
            "select id from cuts order by k asc nulls first limit 1",
            None,
        ),
        (
            "select id from cuts order by k desc nulls last limit 1",
            None,
        ),
        (
            "select id from cuts order by k asc nulls last limit 2",
            None,
        ),
        (
            "select id from cuts order by k desc nulls last limit 0",
            Some(vec![]),
        ),
        (
            "select id from cuts order by k desc nulls last fetch next 3 rows only",
            Some(vec![]),
        ),
        ("select top 1 id from cuts order by k", Some(vec![1])),
        ("select id from cuts order by v limit 1", Some(vec![1])),
        ("select id from cuts order by v limit 2", Some(vec![1, 2])),
        ("select id from cuts order by v limit 4", None),
        ("select id from cuts order by v desc limit 1", None),
        ("select id as x from cuts order by x limit 1", Some(vec![1])),
        (
            "select id as x from cuts order by 1 fetch first 1 row only",
            Some(vec![1]),
        ),
        (
            "select id as x from cuts order by id - 1 desc limit 1",
            Some(vec![5]),
        ),
        (
            "select k, count(*) as n from cuts group by k having count(*) > 0 order by n desc, k nulls last limit 1",
            Some(vec![2]),
        ),
        (
            "with c as (select id, k from cuts) select id from c order by k limit 1",
            Some(vec![1]),
        ),
    ] {
        let t = translate(sql, &session(), &catalog);
        let s = Allowlist::shipped()
            .admit(&t)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let actual = (|| -> duckdb::Result<Vec<i64>> {
            db.prepare(s.run_sql())?
                .query_map([], |r| r.get::<_, i64>(0))?
                .collect()
        })();
        match result {
            Some(expect) if expect.is_empty() && sql.contains("fetch next") => {
                let mut got = actual.unwrap();
                got.sort_unstable();
                assert_eq!(got, vec![1, 2, 3], "{sql}");
            }
            Some(expect) => assert_eq!(
                actual.unwrap_or_else(|e| panic!("{sql}: {e}")),
                expect,
                "{sql}"
            ),
            None => assert!(
                actual.unwrap_err().to_string().contains(LIMIT_THROUGH_TIES),
                "{sql}"
            ),
        }
    }
    let tie = translate("select id from cuts order by k limit 1", &custom, &catalog);
    let s = Allowlist::shipped().admit(&tie).unwrap();
    let err = db
        .query_row(s.run_sql(), [], |r| r.get::<_, i64>(0))
        .unwrap_err();
    assert!(err.to_string().contains(LIMIT_THROUGH_TIES));
    for (sql, why) in [
        ("select id from cuts order by k limit 1 offset 1", "OFFSET"),
        (
            "select id from cuts order by k limit null",
            "LIMIT expression",
        ),
    ] {
        let t = translate(sql, &session(), &catalog);
        assert!(
            t.outcome
                .unwrap_err()
                .contains(&Refusal::Unsupported(why.into())),
            "{sql}"
        );
    }
}

#[test]
fn cut_fallback_shapes() {
    let (_, catalog) = inputs();
    for sql in [
        "select id from cuts limit 1",
        "select distinct id from cuts order by id limit 1",
        "select name from customers union all select name from customers order by 1 limit 1",
        "select id from cuts qualify rank() over (order by id) <= 3 order by id limit 1",
        "select id, rank() over(order by id) as r from cuts order by r limit 1",
        "select id from (select id from cuts order by id limit 1) c order by id limit 1",
        "with c as (select id from cuts order by id limit 1) select id from c order by id limit 1",
    ] {
        let tr = translate(sql, &session(), &catalog);
        let Ok(s) = Allowlist::shipped().admit(&tr) else {
            println!(
                "{sql}: refused ({:?})",
                Allowlist::shipped().admit(&tr).unwrap_err()
            );
            continue;
        };
        assert!(!s.run_sql().contains(LIMIT_THROUGH_TIES), "{sql}");
        assert!(s.run_sql().ends_with(" LIMIT 2"), "{sql}: {}", s.run_sql());
        println!("{sql}: n+1");
    }
}

fn boundary() -> (Connection, superheavy_translate::MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "BOUNDARY"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("K", "NUMBER(38,0)"),
            col("V", "FLOAT"),
            col("NK", "NUMBER(38,0)"),
        ],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_boundary(ID DECIMAL(38,0), K DECIMAL(38,0), V DOUBLE, NK DECIMAL(38,0));
         INSERT INTO sales_public_boundary SELECT
           i,
           CASE i WHEN 11 THEN 10 WHEN 21 THEN 22 ELSE i END,
           CASE i WHEN 5 THEN '-0.0'::DOUBLE WHEN 6 THEN '0.0'::DOUBLE
                  WHEN 999 THEN 'NaN'::DOUBLE WHEN 1000 THEN -('NaN'::DOUBLE) ELSE i END,
           CASE WHEN i >= 990 THEN NULL ELSE i END
         FROM range(1, 1001) r(i)",
    )
    .unwrap();
    let signs: Vec<bool> = db
        .prepare("SELECT signbit(v) FROM sales_public_boundary WHERE id IN (999, 1000) ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(signs, [false, true]);
    (db, catalog)
}

enum Cut {
    Rows(Vec<i64>),
    AnyOrder(Vec<i64>),
    Ties,
}

#[test]
fn ties_at_rows_n_and_n_plus_one_reach_the_limit_among_a_thousand_rows() {
    use Cut::*;
    let (db, catalog) = boundary();
    let range = |a: i64, b: i64| (a..=b).collect::<Vec<_>>();
    let desc = |a: i64, b: i64| (b..=a).rev().collect::<Vec<_>>();
    let mut v_desc = desc(998, 7);
    v_desc.extend([4, 3, 2, 1, 6]);
    let mut nulls_then_one = range(990, 1000);
    nulls_then_one.push(1);
    let mut nk_desc = range(990, 1000);
    nk_desc.extend(desc(989, 1));
    for (sql, expect) in [
        (
            "select id from boundary order by k limit 9",
            Rows(range(1, 9)),
        ),
        ("select id from boundary order by k limit 10", Ties),
        (
            "select id from boundary order by k limit 11",
            AnyOrder(range(1, 11)),
        ),
        (
            "select id from boundary order by k limit 20",
            AnyOrder(range(1, 20)),
        ),
        ("select id from boundary order by k limit 21", Ties),
        (
            "select id from boundary order by k limit 22",
            AnyOrder(range(1, 22)),
        ),
        (
            "select id from boundary order by k, id limit 10",
            Rows(range(1, 10)),
        ),
        (
            "select id from boundary order by k desc limit 978",
            Rows(desc(1000, 23)),
        ),
        ("select id from boundary order by k desc limit 979", Ties),
        (
            "select top 9 id from boundary order by k",
            Rows(range(1, 9)),
        ),
        ("select top 10 id from boundary order by k", Ties),
        (
            "select id from boundary order by k fetch first 10 rows only",
            Ties,
        ),
        ("select id from boundary order by v limit 1", Rows(vec![5])),
        (
            "select id from boundary order by v limit 2",
            Rows(vec![5, 6]),
        ),
        (
            "select id from boundary order by v desc nulls last limit 1",
            Ties,
        ),
        (
            "select id from boundary order by v desc limit 2",
            AnyOrder(vec![999, 1000]),
        ),
        (
            "select id from boundary order by v desc, id limit 1",
            Rows(vec![999]),
        ),
        (
            "select id from boundary order by v limit 998",
            AnyOrder([5, 6, 1, 2, 3, 4].into_iter().chain(7..=998).collect()),
        ),
        ("select id from boundary order by v limit 999", Ties),
        (
            "select id from boundary order by v desc limit 999",
            AnyOrder([999, 1000].into_iter().chain(v_desc.clone()).collect()),
        ),
        (
            "select id from boundary order by v desc limit 1000",
            AnyOrder(range(1, 1000)),
        ),
        (
            "select id from boundary order by nk limit 989",
            Rows(range(1, 989)),
        ),
        ("select id from boundary order by nk limit 990", Ties),
        (
            "select id from boundary order by nk nulls first limit 1",
            Ties,
        ),
        (
            "select id from boundary order by nk nulls first limit 10",
            Ties,
        ),
        (
            "select id from boundary order by nk nulls first limit 11",
            AnyOrder(range(990, 1000)),
        ),
        (
            "select id from boundary order by nk nulls first limit 12",
            AnyOrder(nulls_then_one),
        ),
        (
            "select id from boundary order by nk desc limit 1000",
            AnyOrder(nk_desc),
        ),
        (
            "select id from boundary order by k limit 4611686018427387903",
            AnyOrder(range(1, 1000)),
        ),
        (
            "select id as \"__superheavy_cut_1\" from boundary order by k limit 9",
            Rows(range(1, 9)),
        ),
        (
            "select id as \"__SUPERHEAVY_CUT_1\" from boundary order by k limit 10",
            Ties,
        ),
        (
            "with b as (select id, k from boundary) select id from b order by k limit 10",
            Ties,
        ),
        (
            "with b as (select id, k from boundary) select id from b order by k limit 9",
            Rows(range(1, 9)),
        ),
    ] {
        let t = translate(sql, &session(), &catalog);
        let s = Allowlist::shipped()
            .admit(&t)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let actual = (|| -> duckdb::Result<Vec<i64>> {
            db.prepare(s.run_sql())?
                .query_map([], |r| r.get::<_, i64>(0))?
                .collect()
        })();
        match expect {
            Rows(rows) => assert_eq!(
                actual.unwrap_or_else(|e| panic!("{sql}: {e}")),
                rows,
                "{sql}"
            ),
            AnyOrder(mut rows) => {
                let mut got = actual.unwrap_or_else(|e| panic!("{sql}: {e}"));
                got.sort_unstable();
                rows.sort_unstable();
                assert_eq!(got, rows, "{sql}");
            }
            Ties => assert!(
                actual
                    .map_err(|e| e.to_string())
                    .unwrap_err()
                    .contains(LIMIT_THROUGH_TIES),
                "{sql}"
            ),
        }
    }
}

#[test]
fn repeated_output_columns_survive_the_tie_check() {
    let (db, catalog) = boundary();
    let t = translate(
        "select id, id, k from boundary order by k desc limit 3",
        &session(),
        &catalog,
    );
    let s = Allowlist::shipped().admit(&t).unwrap();
    let rows: Vec<(i64, i64, i64)> = db
        .prepare(s.run_sql())
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows, [(1000, 1000, 1000), (999, 999, 999), (998, 998, 998)]);
}

#[test]
fn the_tie_check_ranks_only_the_first_n_plus_one_rows() {
    let (db, catalog) = boundary();
    let t = translate(
        "select id from boundary order by k desc limit 10",
        &session(),
        &catalog,
    );
    let s = Allowlist::shipped().admit(&t).unwrap();
    let plan: String = db
        .prepare(&format!("EXPLAIN {}", s.run_sql()))
        .unwrap()
        .query_map([], |r| r.get::<_, String>(1))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .concat();
    let window = plan.find("Window").expect("window");
    let inner_top_n = plan.find("Top: 11").expect("top 11");
    assert!(window < inner_top_n, "{plan}");
}
