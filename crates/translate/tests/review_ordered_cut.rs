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
