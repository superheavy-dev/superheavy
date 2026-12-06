mod common;

use std::cmp::Ordering;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{Allowlist, LIMIT_THROUGH_TIES, translate};

#[derive(Clone, Debug)]
struct Row {
    id: i64,
    a: Option<i64>,
    b: Option<f64>,
    s: Option<String>,
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone, Copy, Debug)]
enum Key {
    A,
    B,
    S,
    Id,
}

#[derive(Clone, Copy, Debug)]
struct Sort {
    key: Key,
    desc: bool,
    nulls: Option<bool>,
}

fn nulls_first(s: &Sort) -> bool {
    s.nulls.unwrap_or(s.desc)
}

fn cmp_f(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => {
            if x == 0.0 && y == 0.0 {
                x.is_sign_positive().cmp(&y.is_sign_positive())
            } else {
                x.partial_cmp(&y).unwrap()
            }
        }
    }
}

fn cmp_opt<T>(x: &Option<T>, y: &Option<T>, s: &Sort, f: impl Fn(&T, &T) -> Ordering) -> Ordering {
    match (x, y) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first(s) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first(s) {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            let o = f(x, y);
            if s.desc { o.reverse() } else { o }
        }
    }
}

fn cmp_rows(x: &Row, y: &Row, sorts: &[Sort]) -> Ordering {
    for s in sorts {
        let o = match s.key {
            Key::A => cmp_opt(&x.a, &y.a, s, |p, q| p.cmp(q)),
            Key::B => cmp_opt(&x.b, &y.b, s, |p, q| cmp_f(*p, *q)),
            Key::S => cmp_opt(&x.s, &y.s, s, |p, q| p.as_bytes().cmp(q.as_bytes())),
            Key::Id => cmp_opt(&Some(x.id), &Some(y.id), s, |p, q| p.cmp(q)),
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

fn sort_sql(s: &Sort) -> String {
    let k = match s.key {
        Key::A => "a",
        Key::B => "b",
        Key::S => "s",
        Key::Id => "id",
    };
    format!(
        "{k}{}{}",
        if s.desc {
            " desc"
        } else if s.key as u8 % 2 == 0 {
            " asc"
        } else {
            ""
        },
        match s.nulls {
            None => "",
            Some(true) => " nulls first",
            Some(false) => " nulls last",
        }
    )
}

fn oracle(rows: &[Row], sorts: &[Sort], n: usize) -> Result<Vec<Row>, ()> {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|x, y| cmp_rows(x, y, sorts));
    if sorted.len() > n && n > 0 && cmp_rows(&sorted[n - 1], &sorted[n], sorts) == Ordering::Equal {
        return Err(());
    }
    sorted.truncate(n);
    Ok(sorted)
}

#[test]
fn ordered_cuts_match_an_independent_sort_and_tie_oracle() {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "T"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("A", "NUMBER(38,0)"),
            col("B", "FLOAT"),
            col("S", "VARCHAR"),
        ],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_t(ID DECIMAL(38,0), A DECIMAL(38,0), B DOUBLE, S VARCHAR)",
    )
    .unwrap();
    let iters = if std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some() {
        7_500
    } else {
        500
    };
    let mut rng = Rng(0x9E3779B97F4A7C15 ^ 1);
    let floats = [
        -0.0,
        0.0,
        1.0,
        -1.0,
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        2.5,
    ];
    let strs = ["a", "B", "b", "A", "", "aa", "Z"];
    let (mut served, mut tie_err) = (0, 0);
    for _ in 0..iters {
        let len = rng.below(14) as usize;
        let rows: Vec<Row> = (0..len)
            .map(|i| Row {
                id: i as i64 + 1,
                a: (rng.below(5) != 0).then(|| rng.below(3) as i64),
                b: (rng.below(6) != 0).then(|| floats[rng.below(floats.len() as u64) as usize]),
                s: (rng.below(6) != 0)
                    .then(|| strs[rng.below(strs.len() as u64) as usize].to_string()),
            })
            .collect();
        db.execute_batch("DELETE FROM sales_public_t").unwrap();
        {
            let mut ins = db
                .prepare("INSERT INTO sales_public_t VALUES (?, ?, ?, ?)")
                .unwrap();
            for r in &rows {
                ins.execute(duckdb::params![r.id, r.a, r.b, r.s]).unwrap();
            }
        }
        let nkeys = 1 + rng.below(3) as usize;
        let sorts: Vec<Sort> = (0..nkeys)
            .map(|_| Sort {
                key: {
                    let m = if rng.below(4) == 0 { 4 } else { 3 };
                    [Key::A, Key::B, Key::S, Key::Id][rng.below(m) as usize]
                },
                desc: rng.below(2) == 0,
                nulls: [None, Some(true), Some(false)][rng.below(3) as usize],
            })
            .collect();
        let n = 1 + rng.below(len as u64 + 3) as usize;
        let shape = rng.below(4);
        let order = sorts.iter().map(sort_sql).collect::<Vec<_>>().join(", ");
        let (sql, filter): (String, Box<dyn Fn(&Row) -> bool>) = match shape {
            0 => (
                format!("select id, b, id from t order by {order} limit {n}"),
                Box::new(|_| true),
            ),
            1 => (
                format!("select * from t where s <> 'Z' order by {order} limit {n}"),
                Box::new(|r: &Row| r.s.as_deref().is_some_and(|s| s != "Z")),
            ),
            2 => (
                format!("select top {n} s, id from t order by {order}"),
                Box::new(|_| true),
            ),
            _ => (
                format!("select id from t order by {order} fetch first {n} rows only"),
                Box::new(|_| true),
            ),
        };
        let input: Vec<Row> = rows.iter().filter(|r| filter(r)).cloned().collect();
        let expect = oracle(&input, &sorts, n);
        let tr = translate(&sql, &session(), &catalog);
        let s = Allowlist::shipped()
            .admit(&tr)
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let id_col = match shape {
            0 | 3 => 0,
            1 => 0,
            _ => 1,
        };
        let got: duckdb::Result<Vec<i64>> = (|| {
            db.prepare(s.run_sql())?
                .query_map([], |r| r.get::<_, i64>(id_col))?
                .collect()
        })();
        match (expect, got) {
            (Err(()), Err(e)) => {
                assert!(e.to_string().contains(LIMIT_THROUGH_TIES), "{sql}: {e}");
                tie_err += 1;
            }
            (Ok(exp), Ok(got)) => {
                let byid = |id: i64| input.iter().find(|r| r.id == id).unwrap().clone();
                let mut e_ids: Vec<i64> = exp.iter().map(|r| r.id).collect();
                let mut g_ids = got.clone();
                for w in got.windows(2) {
                    assert_ne!(
                        cmp_rows(&byid(w[0]), &byid(w[1]), &sorts),
                        Ordering::Greater,
                        "order {sql}: {got:?} rows {rows:?}"
                    );
                }
                e_ids.sort();
                g_ids.sort();
                assert_eq!(e_ids, g_ids, "{sql} rows {rows:?}\nsql {}", s.run_sql());
                served += 1;
            }
            (e, g) => panic!(
                "mismatch {sql}: expect {e:?} got {g:?} rows {rows:?}\nsql {}",
                s.run_sql()
            ),
        }
    }
    assert!(
        served > iters / 2 && tie_err > iters / 20,
        "served {served}, ties {tie_err}"
    );
}
