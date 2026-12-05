//! Relative dates, CONVERT_TIMEZONE, PIVOT and ROW_NUMBER cuts in QUALIFY: the shapes the
//! translator must refuse, and a seeded differential check of the ROW_NUMBER tie guard against
//! an oracle that enumerates the row sets Snowflake may return.

use std::collections::BTreeSet;

use duckdb::Connection;
use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, ColumnDef, Lookup, MemoryCatalog, Session, TableDef, UNANSWERABLE, translate,
};

fn catalog() -> MemoryCatalog {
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
                path: ["DB", "PUBLIC", "ORDERS"].map(|p| Ident(p.into())).to_vec(),
            },
            engine_relation: "orders".into(),
            columns: vec![
                col("ID", "NUMBER(38,0)"),
                col("GRP", "NUMBER(38,0)"),
                col("K", "NUMBER(38,0)"),
                col("REGION", "VARCHAR"),
                col("STATUS", "VARCHAR"),
                col("AMOUNT", "NUMBER(12,2)"),
                col("ORDERED_ON", "DATE"),
                col("CREATED_AT", "TIMESTAMP_NTZ(6)"),
            ],
        }),
    );
    cat
}

fn session() -> Session {
    let mut session = Session::new(Some(Ident("DB".into())), Some(Ident("PUBLIC".into())));
    session.now = Some("2026-03-09 10:30:00".into());
    session
}

fn served(sql: &str, session: &Session) -> bool {
    Allowlist::shipped()
        .admit(&translate(sql, session, &catalog()))
        .is_ok()
}

#[test]
fn the_bi_shapes_are_served() {
    for sql in [
        "SELECT SUM(amount) AS revenue FROM orders WHERE ordered_on >= DATEADD(day, -30, CURRENT_DATE())",
        "SELECT status, COUNT(*) AS n FROM orders WHERE created_at >= DATEADD('day', -29, DATE_TRUNC('day', CURRENT_TIMESTAMP())) GROUP BY 1",
        "SELECT id FROM orders WHERE ordered_on < DATE_TRUNC('day', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP))",
        "SELECT DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', CAST(created_at AS TIMESTAMP_NTZ))) AS d, COUNT(*) AS n FROM orders GROUP BY 1",
        "SELECT * FROM (SELECT region, status, amount FROM orders) PIVOT (SUM(amount) FOR region IN ('WEST', 'EAST')) AS p",
        "SELECT region, id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) <= 5",
        "SELECT grp, id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY created_at DESC) = 1",
    ] {
        assert!(served(sql, &session()), "not served: {sql}");
    }
}

#[test]
fn the_current_time_is_refused_where_it_reaches_below_a_day() {
    for sql in [
        "SELECT id FROM orders WHERE created_at >= CURRENT_TIMESTAMP()",
        "SELECT id FROM orders WHERE created_at >= CAST(CURRENT_TIMESTAMP() AS TIMESTAMP)",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('hour', CURRENT_TIMESTAMP())",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', DATEADD(hour, -3, CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', DATEADD(minute, 90, CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', DATEADD(day, -3661, CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', DATEADD(day, id, CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_LTZ))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CURRENT_TIMESTAMP(3))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CURRENT_TIMESTAMP() + INTERVAL '1 hour')",
        "SELECT DATE_TRUNC('day', CURRENT_TIMESTAMP()) AS today FROM orders",
        "SELECT id FROM orders WHERE created_at >= SYSDATE()",
        "SELECT id FROM orders WHERE created_at >= LOCALTIMESTAMP()",
    ] {
        assert!(!served(sql, &session()), "served: {sql}");
    }
}

const DAY_BUCKET: &str = "DATE_TRUNC('day', CURRENT_TIMESTAMP())";

const NTZ_9_COLUMN: &str = "CAST(created_at AS TIMESTAMP_NTZ(9))";

fn translated(sql: &str) -> bool {
    translate(sql, &session(), &catalog()).outcome.is_ok()
}

#[test]
fn convert_timezone_over_a_current_timestamp_day_bucket_is_refused() {
    for shape in [
        "SELECT id FROM orders WHERE created_at >= CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', {x})",
        "SELECT id FROM orders WHERE created_at >= CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', DATEADD(day, -7, {x}))",
        "SELECT id FROM orders WHERE created_at >= CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', CAST({x} AS TIMESTAMP_NTZ))",
        "SELECT id FROM orders WHERE created_at >= CONVERT_TIMEZONE('UTC', 'UTC', DATE_TRUNC('month', {x}))",
    ] {
        let control = shape.replace("{x}", NTZ_9_COLUMN);
        assert!(translated(&control), "control refused: {control}");
        let sql = shape.replace("{x}", DAY_BUCKET);
        assert!(!translated(&sql), "translated: {sql}");
    }
    for sql in [
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_NTZ)))",
    ] {
        assert!(!translated(sql), "translated: {sql}");
    }
}

#[test]
fn a_current_timestamp_day_bucket_reaches_only_date_level_operations() {
    for sql in [
        "SELECT id FROM orders WHERE created_at >= DATEADD(day, -1, DATE_TRUNC('month', CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('month', DATE_TRUNC('day', CURRENT_TIMESTAMP()))",
        "SELECT id FROM orders WHERE ordered_on < DATEADD(day, 1, DATE_TRUNC('day', CURRENT_TIMESTAMP()))",
    ] {
        assert!(served(sql, &session()), "not served: {sql}");
    }
    for shape in [
        "SELECT id FROM orders WHERE created_at >= DATEADD(hour, -3, {x})",
        "SELECT id FROM orders WHERE created_at >= DATEADD(minute, 90, {x})",
        "SELECT id FROM orders WHERE created_at >= DATEADD(second, 1, {x})",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('hour', {x})",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('minute', {x})",
        "SELECT id FROM orders WHERE DATEDIFF(hour, CAST(created_at AS TIMESTAMP_NTZ(9)), {x}) < 5",
        "SELECT id FROM orders WHERE YEAR({x}) = 2026",
        "SELECT id FROM orders WHERE COALESCE(CAST(created_at AS TIMESTAMP_NTZ(9)), {x}) >= created_at",
        "SELECT id FROM orders WHERE IFF(id > 1, CAST(created_at AS TIMESTAMP_NTZ(9)), {x}) >= created_at",
        "SELECT id FROM orders ORDER BY DATEADD(hour, id, {x})",
    ] {
        let control = shape.replace("{x}", NTZ_9_COLUMN);
        assert!(translated(&control), "control refused: {control}");
        let sql = shape.replace("{x}", DAY_BUCKET);
        assert!(!translated(&sql), "translated: {sql}");
    }
}

#[test]
fn the_current_time_is_refused_without_the_session_clock() {
    let mut session = session();
    session.now = None;
    for sql in [
        "SELECT id FROM orders WHERE ordered_on >= CURRENT_DATE()",
        "SELECT id FROM orders WHERE created_at >= DATE_TRUNC('day', CURRENT_TIMESTAMP())",
    ] {
        assert!(!served(sql, &session), "served: {sql}");
    }
    for now in [
        "2026-03-09",
        "2026-03-09T10:30:00",
        "2026-03-09 10:30:00' OR 1=1 --",
    ] {
        session.now = Some(now.into());
        assert!(
            !served(
                "SELECT id FROM orders WHERE ordered_on >= CURRENT_DATE()",
                &session
            ),
            "served with clock {now:?}"
        );
    }
}

#[test]
fn convert_timezone_is_refused_outside_utc_to_a_known_zone() {
    for sql in [
        "SELECT CONVERT_TIMEZONE('America/New_York', 'UTC', created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Santiago', created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('UTC', 'america/los_angeles', created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('UTC', 'PST', created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('UTC', region, created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('America/Los_Angeles', created_at) AS t FROM orders",
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', ordered_on) AS t FROM orders",
    ] {
        assert!(!served(sql, &session()), "served: {sql}");
    }
}

#[test]
fn pivot_is_refused_outside_one_aggregate_over_a_literal_list() {
    let source = "(SELECT region, status, amount FROM orders)";
    for pivot in [
        "PIVOT (SUM(amount) FOR region IN (ANY ORDER BY region))",
        "PIVOT (SUM(amount) FOR region IN (SELECT region FROM orders))",
        "PIVOT (SUM(amount) FOR region IN ('WEST', 'EAST') DEFAULT ON NULL (0))",
        "PIVOT (SUM(amount) FOR region IN ('WEST' AS w, 'EAST'))",
        "PIVOT (SUM(amount) FOR region IN ('WEST', 'WEST'))",
        "PIVOT (SUM(amount) FOR region IN ('O''HARE'))",
        "PIVOT (SUM(amount) FOR region IN (1, 2))",
        "PIVOT (SUM(amount * 2) FOR region IN ('WEST'))",
        "PIVOT (SUM(DISTINCT amount) FOR region IN ('WEST'))",
        "PIVOT (MEDIAN(amount) FOR region IN ('WEST'))",
        "PIVOT (SUM(amount) AS s FOR region IN ('WEST'))",
        "PIVOT (SUM(amount) FOR missing IN ('WEST'))",
    ] {
        let sql = format!("SELECT * FROM {source} {pivot} AS p");
        assert!(!served(&sql, &session()), "served: {sql}");
    }
    assert!(!served(
        "SELECT * FROM (SELECT region, amount FROM orders) PIVOT (SUM(amount) FOR region IN ('WEST')) AS p",
        &session()
    ));
    let mut ignore_case = session();
    ignore_case.quoted_identifiers_ignore_case = true;
    assert!(!served(
        &format!("SELECT * FROM {source} PIVOT (SUM(amount) FOR region IN ('West')) AS p"),
        &ignore_case
    ));
}

/// Snowflake reads `'\\'` as one backslash and `''` as one quote
/// (https://docs.snowflake.com/en/sql-reference/data-types-text#escape-sequences-in-single-quoted-string-constants),
/// so each filter below keeps only the 10.00 row.
#[test]
fn pivot_keeps_the_literals_of_its_input() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        r#"CREATE TABLE orders ("ID" DECIMAL(38,0), "GRP" DECIMAL(38,0), "K" DECIMAL(38,0), "REGION" VARCHAR, "STATUS" VARCHAR, "AMOUNT" DECIMAL(12,2), "ORDERED_ON" DATE, "CREATED_AT" TIMESTAMP);
        INSERT INTO orders VALUES
            (1, NULL, NULL, 'WEST', 'open\n', 10, NULL, NULL),
            (2, NULL, NULL, 'WEST', 'open' || chr(10), 20, NULL, NULL),
            (3, NULL, NULL, 'WEST', 'two''''quotes', 10, NULL, NULL),
            (4, NULL, NULL, 'WEST', 'two''quotes', 40, NULL, NULL);"#,
    )
    .unwrap();
    for filter in [r"status = 'open\\n'", "status = 'two''''quotes'"] {
        let sql = format!(
            "SELECT * FROM (SELECT id, region, amount FROM orders WHERE {filter}) PIVOT (SUM(amount) FOR region IN ('WEST')) AS p"
        );
        let servable = Allowlist::shipped()
            .admit(&translate(&sql, &session(), &catalog()))
            .unwrap_or_else(|r| panic!("{sql}: {r:?}"));
        let sums: Vec<String> = conn
            .prepare(&format!(
                r#"SELECT CAST("'WEST'" AS VARCHAR) FROM ({}) AS t"#,
                servable.sql()
            ))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(sums, ["10.00"], "{sql}\n{}", servable.sql());
    }
}

#[test]
fn row_number_is_refused_outside_a_qualify_cut() {
    for sql in [
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) AS rn FROM orders",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) AS rn FROM orders QUALIFY rn <= 2",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp) <= 2",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k ROWS UNBOUNDED PRECEDING) <= 2",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) <= k",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) <> 2",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) <= 2 AND id > 0",
        "SELECT id FROM orders QUALIFY NOT ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) <= 2",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) <= 2.5",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) IN (1, 2)",
        "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) BETWEEN 1 AND 2",
    ] {
        assert!(!served(sql, &session()), "served: {sql}");
    }
}

struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// Every row set Snowflake may return for `ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k)`
/// compared with `n` by `op`: it numbers rows of equal `k` in any order, so this tries every
/// order within each group of ties.
fn possible_answers(rows: &[(i64, i64, Option<i64>)], op: &str, n: i64) -> BTreeSet<Vec<i64>> {
    let groups: BTreeSet<i64> = rows.iter().map(|r| r.1).collect();
    let mut answers: BTreeSet<Vec<i64>> = BTreeSet::from([Vec::new()]);
    for g in groups {
        let mut part: Vec<&(i64, i64, Option<i64>)> = rows.iter().filter(|r| r.1 == g).collect();
        part.sort_by_key(|r| (r.2.is_none(), r.2));
        let mut orders: Vec<Vec<i64>> = vec![Vec::new()];
        let mut i = 0;
        while i < part.len() {
            let j = (i..part.len())
                .find(|&j| part[j].2 != part[i].2)
                .unwrap_or(part.len());
            let ties: Vec<i64> = part[i..j].iter().map(|r| r.0).collect();
            let mut next = Vec::new();
            for prefix in &orders {
                for perm in permutations(&ties) {
                    let mut o = prefix.clone();
                    o.extend(perm);
                    next.push(o);
                }
            }
            orders = next;
            i = j;
        }
        let kept: BTreeSet<Vec<i64>> = orders
            .iter()
            .map(|o| {
                let mut ids: Vec<i64> = o
                    .iter()
                    .enumerate()
                    .filter(|(pos, _)| {
                        let rn = *pos as i64 + 1;
                        match op {
                            "<=" => rn <= n,
                            "<" => rn < n,
                            "=" => rn == n,
                            ">" => rn > n,
                            ">=" => rn >= n,
                            _ => unreachable!(),
                        }
                    })
                    .map(|(_, id)| *id)
                    .collect();
                ids.sort_unstable();
                ids
            })
            .collect();
        answers = answers
            .iter()
            .flat_map(|a| {
                kept.iter().map(move |k| {
                    let mut v = a.clone();
                    v.extend(k);
                    v.sort_unstable();
                    v
                })
            })
            .collect();
    }
    answers
}

fn permutations(items: &[i64]) -> Vec<Vec<i64>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for i in 0..items.len() {
        let mut rest = items.to_vec();
        let head = rest.remove(i);
        for mut p in permutations(&rest) {
            p.insert(0, head);
            all.push(p);
        }
    }
    all
}

#[test]
fn the_row_number_cut_answers_only_when_snowflake_has_one_answer() {
    let cat = catalog();
    let session = session();
    let allow = Allowlist::shipped();
    let mut rng = Lcg(0x5eed_2378);
    let (mut answered, mut refused) = (0, 0);
    for round in 0..300 {
        let len = 1 + rng.next(9) as usize;
        let rows: Vec<(i64, i64, Option<i64>)> = (0..len)
            .map(|i| {
                let k = (rng.next(5) != 0).then(|| rng.next(4) as i64);
                (i as i64 + 1, rng.next(3) as i64, k)
            })
            .collect();
        let conn = Connection::open_in_memory().unwrap();
        let values: Vec<String> = rows
            .iter()
            .map(|(id, g, k)| {
                let k = k.map_or("NULL".into(), |k| k.to_string());
                format!("({id}, {g}, {k}, NULL, NULL, NULL, NULL, NULL)")
            })
            .collect();
        conn.execute_batch(&format!(
            r#"CREATE TABLE orders ("ID" DECIMAL(38,0), "GRP" DECIMAL(38,0), "K" DECIMAL(38,0), "REGION" VARCHAR, "STATUS" VARCHAR, "AMOUNT" DECIMAL(12,2), "ORDERED_ON" DATE, "CREATED_AT" TIMESTAMP); INSERT INTO orders VALUES {};"#,
            values.join(", ")
        ))
        .unwrap();
        let op = ["<=", "<", "=", ">", ">="][rng.next(5) as usize];
        let n = rng.next(5) as i64;
        let sql = if rng.next(2) == 0 {
            format!(
                "SELECT id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k) {op} {n}"
            )
        } else {
            let flipped = match op {
                "<=" => ">=",
                "<" => ">",
                ">" => "<",
                ">=" => "<=",
                other => other,
            };
            format!(
                "SELECT id FROM orders QUALIFY {n} {flipped} ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k)"
            )
        };
        let servable = allow
            .admit(&translate(&sql, &session, &cat))
            .unwrap_or_else(|r| panic!("{sql}: {r:?}"));
        let possible = possible_answers(&rows, op, n);
        let run = conn.prepare(servable.sql()).and_then(|mut st| {
            let mut ids: Vec<i64> = st
                .query_map([], |r| r.get::<_, i64>(0))?
                .collect::<Result<_, _>>()?;
            ids.sort_unstable();
            Ok(ids)
        });
        match run {
            Ok(ids) => {
                assert_eq!(
                    possible,
                    BTreeSet::from([ids.clone()]),
                    "round {round}: {sql}\nrows {rows:?}\nDuckDB {ids:?}"
                );
                answered += 1;
            }
            Err(e) => {
                assert!(e.to_string().contains(UNANSWERABLE), "round {round}: {e}");
                assert!(
                    possible.len() > 1,
                    "round {round}: refused a cut with one answer: {sql}\nrows {rows:?}"
                );
                refused += 1;
            }
        }
    }
    assert!(
        answered > 100 && refused > 20,
        "{answered} answered, {refused} refused"
    );
}
