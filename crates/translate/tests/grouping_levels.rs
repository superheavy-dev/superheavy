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
