mod common;

use common::{add_table, col, session};
use duckdb::Connection;
use superheavy_translate::{MemoryCatalog, Refusal, translate};

const TABLES: [&str; 3] = ["BENCH", "T2", "TEXTS"];
const COLUMNS: [&str; 4] = ["K", "ID", "A", "N"];
const PER_SEED: usize = 4_000;
const FULL_SWEEP_PER_SEED: usize = 40_000;
const SEEDS: [u64; 3] = [0x5EED_0001, 0x5EED_0002, 0x5EED_0003];

fn catalog() -> MemoryCatalog {
    let mut catalog = MemoryCatalog::default();
    for table in TABLES {
        add_table(
            &mut catalog,
            ["SALES", "PUBLIC", table],
            vec![
                col("K", "NUMBER(38,0)"),
                col("ID", "NUMBER(38,0)"),
                col("A", "NUMBER(38,0)"),
                col("N", "NUMBER(10,2)"),
            ],
        );
    }
    catalog
}

fn duckdb() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    for table in TABLES {
        db.execute_batch(&format!(
            "CREATE TABLE sales_public_{}(K DECIMAL(38,0), ID DECIMAL(38,0), A DECIMAL(38,0), N DECIMAL(10,2));
             INSERT INTO sales_public_{} VALUES (1, 1, 7, 1.25), (-7, 2, 0, NULL), (NULL, 3, -9, 99.99), (5, 13, 4, 0.00);",
            table.to_lowercase(),
            table.to_lowercase()
        ))
        .unwrap();
    }
    db
}

fn refusals(sql: &str) -> Vec<String> {
    match translate(sql, &session(), &catalog()).outcome {
        Ok(candidate) => panic!("translated: {sql}\n{}", candidate.unproven_sql()),
        Err(refusals) => refusals
            .iter()
            .map(|r| match r {
                Refusal::Unsupported(what) => what.clone(),
                other => panic!("{sql}: refused for {other:?}"),
            })
            .collect(),
    }
}

fn rows(sql: &str) -> Vec<Vec<Option<String>>> {
    let candidate = translate(sql, &session(), &catalog())
        .outcome
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let db = duckdb();
    let mut statement = db
        .prepare(&format!(
            "SELECT CAST(COLUMNS(*) AS VARCHAR) FROM ({}) ORDER BY ALL",
            candidate.unproven_sql()
        ))
        .unwrap_or_else(|e| panic!("{sql}: {e}\n{}", candidate.unproven_sql()));
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            (0..width)
                .map(|i| row.get::<_, Option<String>>(i))
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn cells(rows: &[&[&str]]) -> Vec<Vec<Option<String>>> {
    rows.iter()
        .map(|r| r.iter().map(|v| Some((*v).to_string())).collect())
        .collect()
}

#[test]
fn having_without_group_by_on_a_level_without_aggregates_filters_rows() {
    assert_eq!(
        rows("select id from bench having k > 0"),
        cells(&[&["1"], &["13"]])
    );
    assert_eq!(
        rows("select 1 as one from bench having 1 = 1"),
        cells(&[&["1"], &["1"], &["1"], &["1"]])
    );
    assert_eq!(
        rows("select id, sum(k) over () as s from bench where id < 13 having k > 0 or k is null"),
        cells(&[&["1", "1"], &["3", "1"]])
    );
    assert_eq!(
        rows("select k as q from bench having q < 0"),
        cells(&[&["-7"]])
    );
}

#[test]
fn having_without_group_by_on_an_aggregating_level_stays_a_group_filter() {
    assert_eq!(
        rows("select count(*) from bench having count(*) > 3"),
        cells(&[&["4"]])
    );
    assert!(rows("select count(*) from bench having count(*) > 4").is_empty());
    assert_eq!(
        rows("select 1 as one from bench having 1 = 1 order by count(*)"),
        cells(&[&["1"]])
    );
    assert_eq!(
        rows("select count(*) from bench having ' OVER (' = ' OVER ('"),
        cells(&[&["4"]])
    );
    assert_eq!(
        rows(
            "select count(*) from bench having (select min(r) from (select sum(k) over () as r from t2) w) = -1"
        ),
        cells(&[&["4"]])
    );
}

#[test]
fn a_window_on_a_nested_level_of_a_row_filter_having_is_served() {
    assert_eq!(
        rows(
            "select id from bench having (select min(r) from (select sum(k) over () as r from t2) w) < 0 and k > 0"
        ),
        cells(&[&["1"], &["13"]])
    );
}

#[test]
fn a_column_outside_an_aggregate_without_group_by_is_refused() {
    for sql in [
        "select id, count(*) from bench having count(*) > 1",
        "select sum(k) from bench having k > 0",
        "select count(*) from bench t having count(*) > (select max(t2.k) from t2 where t2.id = t.id)",
        "select count(*) from bench having max(k) > 0 qualify sum(k) over (partition by id) > 0",
        "select id, count(*) from bench",
    ] {
        assert!(
            refusals(sql).contains(&"column outside an aggregate without GROUP BY".to_string()),
            "{sql}"
        );
    }
    assert!(
        refusals("select id from bench having id > 0 order by count(*)")
            .contains(&"column outside an aggregate without GROUP BY".to_string())
    );
    assert!(
        refusals("select id, sum(k) over () as s from bench having s > 1")
            .contains(&"window function in HAVING without GROUP BY".to_string())
    );
}

#[test]
fn an_aggregate_of_outer_columns_only_in_a_subquery_is_refused() {
    for sql in [
        "select id, (select max(t.k) from t2 where t2.id = t.id) from bench t",
        "select id, (select count(t.k) from t2) from bench t",
        "select max(k), (select max(t.k) from t2 where t2.id = 1) from bench t",
        "select id from bench t where exists (select 1 from t2 having max(t.k) > 0)",
    ] {
        assert!(
            refusals(sql).contains(&"aggregate of outer columns only in a subquery".to_string()),
            "{sql}"
        );
    }
    assert_eq!(
        rows("select id, (select max(t.k + t2.k) from t2 where t2.id = t.id) from bench t"),
        vec![
            vec![Some("1".into()), Some("2".into())],
            vec![Some("13".into()), Some("10".into())],
            vec![Some("2".into()), Some("-14".into())],
            vec![Some("3".into()), None],
        ]
    );
}

#[test]
fn qualify_without_a_window_function_is_refused() {
    for sql in [
        "select id, k as q from bench qualify q > 0",
        "select id from bench qualify k > 0",
        "select id from bench qualify (select max(r) from (select rank() over (order by k) as r from t2) x) > 0",
    ] {
        assert!(
            refusals(sql).contains(&"QUALIFY without a window function".to_string()),
            "{sql}"
        );
    }
    assert_eq!(
        rows("select id, sum(k) over (partition by id) as s from bench qualify id > 1"),
        vec![
            vec![Some("13".into()), Some("5".into())],
            vec![Some("2".into()), Some("-7".into())],
            vec![Some("3".into()), None],
        ]
    );
}

#[test]
fn a_window_function_inside_a_window_definition_is_refused() {
    for sql in [
        "select avg(id) over (partition by (select max(z) from (select avg(id) over (partition by id) as z from texts) t)) from bench",
        "select sum(k) over (order by (select max(r) from (select rank() over (order by id) as r from t2) x)) from bench",
        "select sum(k) over (order by sum(k) over ()) from bench",
        "select min(k) over () as w, min(id) over (partition by w) as z from bench",
    ] {
        assert!(
            refusals(sql).contains(&"window function inside a window definition".to_string()),
            "{sql}"
        );
    }
    rows("select max(z) from (select avg(id) over (partition by id) as z from texts) t");
    assert!(rows("select min(k) over () as w, w as z from bench qualify z > 0").is_empty());
}

const WIDE: [(&str, &str, &str); 13] = [
    ("ID", "NUMBER(38,0)", "DECIMAL(38,0)"),
    ("V", "VARCHAR(100)", "VARCHAR"),
    ("D", "DATE", "DATE"),
    ("T", "TIMESTAMP_NTZ(9)", "TIMESTAMP"),
    ("F", "FLOAT", "DOUBLE"),
    ("N", "NUMBER(10,2)", "DECIMAL(10,2)"),
    ("A", "NUMBER(38,0)", "DECIMAL(38,0)"),
    ("P", "NUMBER(38,0)", "DECIMAL(38,0)"),
    ("X", "NUMBER(38,0)", "DECIMAL(38,0)"),
    ("B", "NUMBER(38,0)", "DECIMAL(38,0)"),
    ("S", "VARCHAR(100)", "VARCHAR"),
    ("G", "FLOAT", "DOUBLE"),
    ("K", "NUMBER(38,0)", "DECIMAL(38,0)"),
];

const PROBES: &[(&str, Option<&str>)] = &[
    (
        "select count(*) from bench having count(*) > 0 and 'a' <> ' OVER ('",
        None,
    ),
    (
        "select max(n) from bench having max(n) > 0 or upper('see OVER (x)') = 'Y'",
        None,
    ),
    (
        "select count(*) from bench having count(*) >= (select max(s) from (select sum(x) over () s from t2))",
        None,
    ),
    ("select 4 from bench having 1 = 1 order by min(d)", None),
    (
        "select 4 from bench where n > 0 having 1 = 1 order by min(n)",
        None,
    ),
    (
        "select count(*) from bench having count(*) >= (select max(s) from (select sum(x) over () s from t2))",
        None,
    ),
    (
        "select count(*) from bench having max(v) <> ' OVER ('",
        None,
    ),
    (
        "select count(*) c from bench having count(*) > 0 and max(v) <> 'a OVER (b'",
        None,
    ),
    (
        "select count(*) from bench having count(*) in (select sum(x) over () from t2)",
        None,
    ),
    (
        "select max(x) from bench having max(x) > (select max(r) from (select rank() over (order by x) r from t2))",
        None,
    ),
    (
        "select (select sum(u.x) from t2 u where u.k = t.k) from bench t",
        None,
    ),
    (
        "select t.id, (select sum(u.x + t.x) from t2 u where u.k = t.k) from bench t",
        None,
    ),
    (
        "select t.id, (select sum(t.x) from t2 u where u.k = t.k) from bench t",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select t.id, (select count(t.x) from t2 u) from bench t",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select t.id, (select sum(k) from t2 a join texts b using (k) where a.id = t.id) from bench t",
        None,
    ),
    ("select x from bench qualify sum(x) over () > 0", None),
    (
        "select x, sum(x) over () s from bench qualify s > 1",
        Some("name is both a column and an alias:S"),
    ),
    (
        "select k, sum(x) from bench group by k having sum(x) > 0",
        None,
    ),
    ("select k, sum(x) from bench group by k having k > 0", None),
    ("select x, rank() over (order by x) from bench", None),
    (
        "select sum(x) over (partition by k order by id) from bench",
        None,
    ),
    ("select 1 from bench having 1 = 1", None),
    ("select x from bench having x > 0", None),
    ("select x, sum(x) over () from bench having x > 1", None),
    ("select x from bench where id > 0 having x > 0", None),
    ("select count(*) from bench having 1=1", None),
    (
        "select count(*) from bench having x > 1",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "select x from bench having count(*) > 0",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "select (select sum(t.x)) from bench t",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select count(*), (select sum(t.x) from t2) from bench t",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select x from bench qualify x > 2",
        Some("QUALIFY without a window function"),
    ),
    (
        "select sum(x) over (partition by (select max(r) from (select rank() over (order by x) r from t2))) from bench",
        Some("window function inside a window definition"),
    ),
    (
        "select x, count(*) from bench",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "with c as (select x from bench having x > 1) select * from c",
        None,
    ),
    ("select * from (select x from bench having x > 1) d", None),
    (
        "select x from bench having x > 1 union all select x from t2 having x > 2",
        None,
    ),
    (
        "with c as (select x from bench) select (select sum(c.x) from t2) from c",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select * from (select t.id, (select sum(t.x) from t2) s from bench t)",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select x from bench union all select x from t2 qualify x > 2",
        Some("QUALIFY without a window function"),
    ),
    (
        "with c as (select x from bench qualify x > 2) select * from c",
        Some("QUALIFY without a window function"),
    ),
    (
        "select * from bench where exists (select 1 from t2 u having sum(bench.x) > 0)",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select * from (select x, sum(x) over (partition by (select max(r) from (select rank() over (order by x) r from t2))) from bench)",
        Some("window function inside a window definition"),
    ),
    (
        "with c as (select x, count(*) from bench) select * from c",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "select count(*) as c from bench union all select count(*) from t2 order by c",
        None,
    ),
    (
        "select count(*) as c from bench union all select count(*) from t2 order by 1",
        None,
    ),
    ("select count(*) from bench order by count(*)", None),
    (
        "select sum(x) from bench qualify rank() over (order by sum(x)) = 1",
        None,
    ),
    (
        "select count(*), 'x' as label from bench order by label",
        None,
    ),
    ("select max(n) as m from bench order by m", None),
    (
        "select max(n) from bench where d > (select min(u.d) from t2 u where u.k = bench.k)",
        None,
    ),
    (
        "select max(n) from bench b where exists (select 1 from t2 u where u.k = b.k)",
        None,
    ),
    (
        "select k, max(n) from bench b group by k having max(n) > (select avg(u.n) from t2 u where u.k = b.k)",
        None,
    ),
    (
        "select x from bench b where x > (select avg(u.x) from t2 u where u.k = b.k)",
        None,
    ),
    (
        "select x from bench b where x in (select max(u.x) from t2 u group by u.k)",
        None,
    ),
    (
        "select k, (select max(b.k) from t2 u) from bench b group by k",
        Some("aggregate of outer columns only in a subquery"),
    ),
    (
        "select b.id, (select max(u.n) from t2 u where u.k = b.k having count(*) > 0) from bench b",
        Some("scalar subquery that may return several rows"),
    ),
    (
        "select * from (select x, rank() over (order by x) r from bench) d qualify r > 1",
        Some("QUALIFY without a window function"),
    ),
    (
        "select x, rank() over (order by x) r from bench qualify r = 1",
        None,
    ),
    (
        "select x from bench qualify x > (select max(r) from (select rank() over (order by x) r from t2))",
        Some("QUALIFY without a window function"),
    ),
    (
        "select x from bench qualify rank() over (order by x) = 1 and x > 0",
        None,
    ),
    (
        "select x from bench order by rank() over (order by x)",
        None,
    ),
    (
        "select x, sum(x) over (partition by k order by (select max(u.x) from t2 u)) from bench",
        None,
    ),
    (
        "select x, sum(x) over (partition by k order by x) from bench where x > (select max(r) from (select rank() over (order by x) r from t2))",
        None,
    ),
    (
        "select count(*) from bench having count(*) > (select count(*) from t2)",
        None,
    ),
    (
        "select count(*) from bench having sum(x) > 0 qualify rank() over (order by count(*)) = 1",
        None,
    ),
    (
        "select max(n) from bench having max(n) > 0 order by 1",
        None,
    ),
    ("select 1 from bench having count(*) > 0", None),
    (
        "select count(*) from bench b where b.k in (select u.k from t2 u having count(*) > 0)",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "select (select count(*) from t2 u where u.k = b.k having count(*) > 1) from bench b",
        Some("scalar subquery that may return several rows"),
    ),
    (
        "select (select max(u.x) from t2 u where u.k = b.k qualify rank() over (order by u.x) = 1) from bench b",
        Some("column outside an aggregate without GROUP BY"),
    ),
    (
        "with a as (select k, count(*) c from bench group by k) select * from a where c > (select avg(c) from a)",
        None,
    ),
    (
        "with a as (select x from bench) select x from a having x > 1",
        None,
    ),
    ("select x from bench having x > 1 order by x", None),
    ("select distinct x from bench having x > 1", None),
    ("select x, x as y from bench having y > 1", None),
    (
        "select x as y from bench having y > 1 qualify rank() over (order by y) = 1",
        None,
    ),
    ("select sum(x) over () from bench having x > 1", None),
    ("select x from bench having x > 1 limit 2", None),
    (
        "select x from bench having x > (select avg(u.x) from t2 u)",
        None,
    ),
    (
        "select x from bench having exists (select 1 from t2 u where u.k = bench.k)",
        None,
    ),
    (
        "select x from bench b having x > (select max(u.x) from t2 u where u.k = b.k)",
        None,
    ),
    (
        "select x from bench where k > 0 having x > 1 qualify sum(x) over () > 2",
        None,
    ),
];

#[test]
fn level_detectors_refuse_only_the_shapes_they_name() {
    let mut catalog = MemoryCatalog::default();
    let db = Connection::open_in_memory().unwrap();
    for table in TABLES {
        add_table(
            &mut catalog,
            ["SALES", "PUBLIC", table],
            WIDE.iter().map(|(name, ty, _)| col(name, ty)).collect(),
        );
        let columns: Vec<String> = WIDE
            .iter()
            .map(|(name, _, ty)| format!("{name} {ty}"))
            .collect();
        db.execute_batch(&format!(
            "CREATE TABLE sales_public_{}({})",
            table.to_lowercase(),
            columns.join(", ")
        ))
        .unwrap();
    }
    for (sql, expected) in PROBES {
        match (translate(sql, &session(), &catalog).outcome, expected) {
            (Ok(candidate), None) => {
                if let Err(e) = db.prepare(candidate.unproven_sql()) {
                    panic!("{sql}: {e}\n{}", candidate.unproven_sql());
                }
            }
            (Ok(candidate), Some(reason)) => {
                panic!(
                    "{sql}: translated, expected {reason}\n{}",
                    candidate.unproven_sql()
                )
            }
            (Err(refusals), None) => panic!("{sql}: refused for {refusals:?}"),
            (Err(refusals), Some(reason)) => assert!(
                refusals
                    .iter()
                    .any(|r| matches!(r, Refusal::Unsupported(what) if what == reason)),
                "{sql}: {refusals:?}, expected {reason}"
            ),
        }
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

struct Statements {
    rng: Rng,
}

impl Statements {
    fn column(&mut self, alias: &str) -> String {
        format!("{alias}.{}", self.rng.pick(&COLUMNS))
    }

    fn aggregate(&mut self, arg: &str) -> String {
        let name = self.rng.pick(&["max", "min", "sum", "avg", "count"]);
        format!("{name}({arg})")
    }

    fn window(&mut self, alias: &str) -> String {
        let partition = match self.rng.below(3) {
            0 => String::new(),
            1 => format!("partition by {} ", self.column(alias)),
            _ => format!("partition by {} ", self.scalar(alias, 1)),
        };
        let key = self.column(alias);
        if self.rng.chance(20) {
            format!("rank() over ({partition}order by {key})")
        } else {
            let name = self.rng.pick(&["sum", "max", "count", "avg"]);
            let order = if self.rng.chance(50) {
                format!("order by {}", self.column(alias))
            } else {
                String::new()
            };
            format!("{name}({key}) over ({partition}{order})")
        }
    }

    fn scalar(&mut self, outer: &str, depth: usize) -> String {
        let inner = format!("i{depth}");
        let mut aggregate = match self.rng.below(5) {
            0 => {
                let c = self.column(&inner);
                self.aggregate(&c)
            }
            1 => {
                let c = self.column(outer);
                self.aggregate(&c)
            }
            2 => {
                let arg = format!("{} + {}", self.column(&inner), self.column(outer));
                self.aggregate(&arg)
            }
            3 => self.aggregate("1"),
            _ => "count(*)".to_string(),
        };
        if depth < 2 && self.rng.chance(15) {
            aggregate = format!("max(({}))", self.scalar(&inner, depth + 1));
        }
        let table = self.rng.pick(&TABLES).to_lowercase();
        let filter = match self.rng.below(3) {
            0 => String::new(),
            1 => format!(" where {inner}.id = {outer}.id"),
            _ => format!(" where {inner}.k > {outer}.k"),
        };
        let grouping = if self.rng.chance(30) {
            format!(" group by {inner}.id")
        } else {
            String::new()
        };
        let having = match self.rng.below(4) {
            0 => {
                let c = self.column(&inner);
                format!(" having {} > 0", self.aggregate(&c))
            }
            1 => format!(" having {} > 0", self.column(outer)),
            _ => String::new(),
        };
        format!("(select {aggregate} from {table} {inner}{filter}{grouping}{having})")
    }

    fn item(&mut self) -> String {
        match self.rng.below(9) {
            0 => self.column("o"),
            1 => {
                let c = self.column("o");
                self.aggregate(&c)
            }
            2 => self.window("o"),
            3 => self.scalar("o", 1),
            4 => "1".to_string(),
            5 => format!("{} as q", self.column("o")),
            6 => {
                let c = self.column("o");
                format!("{} as m", self.aggregate(&c))
            }
            7 => format!("{} as w", self.window("o")),
            _ => "count(*)".to_string(),
        }
    }

    fn predicate(&mut self, row_level: bool) -> String {
        match self.rng.below(9) {
            0 => format!("{} > 0", self.column("o")),
            1 if !row_level => {
                let c = self.column("o");
                format!("{} > 0", self.aggregate(&c))
            }
            2 => "q > 0".to_string(),
            3 if !row_level => "m > 0".to_string(),
            4 if !row_level => "w > 0".to_string(),
            5 if !row_level => format!("{} > 1", self.window("o")),
            6 => format!("exists {}", self.scalar("o", 1)),
            7 => "1 = 1".to_string(),
            8 => format!("{} > 0", self.scalar("o", 1)),
            _ => format!("{} < 9", self.column("o")),
        }
    }

    fn next(&mut self) -> String {
        let items: Vec<String> = (0..1 + self.rng.below(3)).map(|_| self.item()).collect();
        let from = self.rng.pick(&[
            "bench o",
            "(select * from t2) o",
            "bench o join t2 x using (id)",
        ]);
        let mut sql = format!("select {} from {from}", items.join(", "));
        if self.rng.chance(40) {
            sql.push_str(&format!(" where {}", self.predicate(true)));
        }
        if self.rng.chance(50) {
            sql.push_str(&format!(" having {}", self.predicate(false)));
        }
        if self.rng.chance(30) {
            sql.push_str(&format!(" qualify {}", self.predicate(false)));
        }
        if self.rng.chance(30) {
            let key = match self.rng.below(3) {
                0 => "1".to_string(),
                1 => self.column("o"),
                _ => {
                    let c = self.column("o");
                    self.aggregate(&c)
                }
            };
            sql.push_str(&format!(" order by {key}"));
        }
        if self.rng.chance(15) {
            sql = format!("with c as ({sql}) select * from c");
        }
        sql
    }
}

#[test]
fn every_translation_without_group_by_binds_in_duckdb() {
    let per_seed = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        FULL_SWEEP_PER_SEED
    } else {
        PER_SEED
    };
    let db = duckdb();
    let catalog = catalog();
    let mut translated = 0;
    let mut failures = Vec::new();
    for seed in SEEDS {
        let mut statements = Statements { rng: Rng(seed) };
        for _ in 0..per_seed {
            let sql = statements.next();
            let Ok(candidate) = translate(&sql, &session(), &catalog).outcome else {
                continue;
            };
            translated += 1;
            if let Err(e) = db.prepare(candidate.unproven_sql()) {
                failures.push(format!("{sql}\n  {e}"));
            }
        }
    }
    assert!(
        translated > SEEDS.len() * per_seed / 10,
        "only {translated} translated"
    );
    assert!(
        failures.is_empty(),
        "{} of {translated} translations fail to bind:\n{}",
        failures.len(),
        failures[..failures.len().min(10)].join("\n")
    );
}
