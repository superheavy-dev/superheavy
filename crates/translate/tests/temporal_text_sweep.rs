mod common;

use common::{add_table, col, retail, session};
use duckdb::Connection;
use superheavy_translate::{Allowlist, MemoryCatalog, translate};

fn inputs() -> (Connection, MemoryCatalog) {
    let mut catalog = retail();
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "STAMPS"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("TS", "TIMESTAMP_NTZ(6)"),
            col("D", "DATE"),
        ],
    );
    add_table(
        &mut catalog,
        ["SALES", "PUBLIC", "TEXTS"],
        vec![
            col("ID", "NUMBER(38,0)"),
            col("V", "VARCHAR(100)"),
            col("W", "VARCHAR(100)"),
        ],
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE sales_public_stamps(ID DECIMAL(38,0), TS TIMESTAMP, D DATE);
         INSERT INTO sales_public_stamps VALUES (1, '2025-01-01 00:00:00', '2025-01-01'), (2, '2025-01-02 00:00:00', '2025-01-02');
         CREATE TABLE sales_public_texts(ID DECIMAL(38,0), V VARCHAR, W VARCHAR);",
    )
    .unwrap();
    (db, catalog)
}

fn store(db: &Connection, value: &str) {
    db.execute("DELETE FROM sales_public_texts", []).unwrap();
    db.execute("INSERT INTO sales_public_texts VALUES (1, ?, '2025-01-01 00:00:00'), (2, '2025-01-02', '2025-01-02 00:00:00')", [value])
        .unwrap();
}

const LOOSE: [&str; 20] = [
    "infinity",
    "-infinity",
    "epoch",
    "today",
    "2025-01-01 BC",
    "0000-01-01",
    "10000-01-01",
    "2025-01-01 24:00:00",
    "2025-01-01T00:00:00",
    "2025-01-01 00:00:00Z",
    "2025-01-01 00:00:00+09:00",
    "2025-1-1",
    " 2025-01-01",
    "2025-01-01\n",
    "1900-02-29",
    "0100-02-29",
    "2025-13-01",
    "2025-01-01 00:00:00.1234567",
    "2025-01-01 00:00:00.123456789",
    "2025-01-01 00:00:00.12345600001",
];

fn shapes(ty: &str) -> Vec<String> {
    let t = ty;
    vec![
        format!("select coalesce(v, 'x')::{t} from texts"),
        format!("select coalesce(v::{t}, v::{t}) from texts"),
        format!("select nvl(v, w)::{t} from texts"),
        format!("select (case when id = 1 then v else '2025-01-01' end)::{t} from texts"),
        format!("select case when id = 1 then v::{t} end from texts"),
        format!("select nullif(v, 'zz')::{t} from texts"),
        format!("select iff(id = 1, v, w)::{t} from texts"),
        format!("select iff(id = 1, v::{t}, null) from texts"),
        format!("select concat(v, '')::{t} from texts"),
        format!("select concat(v)::{t} from texts"),
        format!("select trim(v)::{t} from texts"),
        format!("select ltrim(v)::{t} from texts"),
        format!("select lpad(v, 10, '0')::{t} from texts"),
        format!("select substr(v, 1)::{t} from texts"),
        format!("select split_part(v, '|', 1)::{t} from texts"),
        format!("select lower(v)::{t} from texts"),
        format!("select (v collate 'en-ci')::{t} from texts"),
        format!("select v::varchar::{t} from texts"),
        format!("select v::varchar(100)::{t} from texts"),
        format!("select v::{t}::varchar::{t} from texts"),
        format!("select (select max(v) from texts)::{t} from stamps"),
        format!("select (select max(v::{t}) from texts) from stamps"),
        format!("select (select min(v::{t}) from texts t2 where t2.id = stamps.id) from stamps"),
        format!("select v::{t} from texts union all select v::{t} from texts"),
        format!("select v::{t} from texts union select v::{t} from texts"),
        format!("select v::{t} from texts intersect select v::{t} from texts"),
        format!("select v::{t} from texts except select v::{t} from texts where id = 2"),
        format!("select v::{t} from texts minus select v::{t} from texts where id = 2"),
        format!("select count(*) from texts join stamps on stamps.d = texts.v::{t}"),
        format!(
            "select count(*) from texts left join stamps on stamps.id = texts.id and stamps.d = texts.v::{t}"
        ),
        format!("select count(*) from texts, stamps where stamps.d = texts.v::{t}"),
        format!("select count(*) from texts join stamps on stamps.ts = texts.v::{t}"),
        "select count(*) from texts join stamps on stamps.d = texts.v".to_owned(),
        "select count(*) from texts join stamps on stamps.ts = texts.w".to_owned(),
        format!("select v::{t} from texts group by v::{t}"),
        format!("select count(*) from texts group by v::{t}"),
        format!("select v::{t}, count(*) from texts group by 1"),
        format!("select v::{t} as k, count(*) from texts group by k"),
        format!("select v::{t}, count(*) from texts group by all"),
        format!("select count(*) from texts group by rollup (v::{t})"),
        format!("select count(*) from texts group by v having max(v::{t}) is not null"),
        format!("select id from texts order by v::{t}"),
        format!("select id from texts order by v::{t} limit 5"),
        format!("select id from texts order by v::{t} limit 1"),
        format!("select id, v::{t} as k from texts order by k"),
        format!("select id from texts order by 1, v::{t}"),
        format!("select row_number() over (partition by v::{t} order by id) from texts"),
        format!("select max(id) over (partition by v::{t}) from texts"),
        format!("select sum(id) over (order by v::{t}) from texts"),
        format!("select rank() over (order by v::{t}) from texts"),
        format!("select max(v::{t}) over () from texts"),
        format!("select id from texts qualify rank() over (order by v::{t}) = 1"),
        format!("select distinct v::{t} from texts"),
        format!("select count(distinct v::{t}) from texts"),
        format!("select count(v::{t}) from texts"),
        format!("select min(v::{t}) from texts"),
        format!("select max(v::{t}) from texts"),
        format!("select count(*) from texts where v::{t} is null"),
        format!("select count(*) from texts where v::{t} = '2025-01-01'"),
        format!("select count(*) from texts where v::{t} > '2025-01-01'"),
        format!("select count(*) from texts where v::{t} between '2025-01-01' and '2025-12-31'"),
        format!("select count(*) from texts where v::{t} in ('2025-01-01', '2025-01-02')"),
        format!("select count(*) from texts where v::{t} not in ('2025-01-01')"),
        format!("select count(*) from texts where v::{t} is distinct from null"),
        format!(
            "select count(*) from texts where exists (select 1 from stamps where stamps.d = texts.v::{t})"
        ),
        format!("select count(*) from stamps where d in (select v::{t} from texts)"),
        format!("select count(*) from stamps where d = any (select v::{t} from texts)"),
        "select count(*) from stamps where d in (select v from texts)".to_owned(),
        "select count(*) from stamps where d = (select max(v) from texts)".to_owned(),
        format!("select date_trunc('month', v::{t}) from texts"),
        format!("select date_trunc(month, v::{t}) from texts"),
        format!("select dateadd(day, 1, v::{t}) from texts"),
        format!("select dateadd('day', 1, v::{t}) from texts"),
        format!("select datediff(day, v::{t}, v::{t}) from texts"),
        format!("select year(v::{t}) from texts"),
        format!("select month(v::{t}) from texts"),
        format!("select to_char(v::{t}) from texts"),
        format!("select to_varchar(v::{t}) from texts"),
        format!("select v::{t}::date from texts"),
        format!("select v::{t}::timestamp_ntz(6) from texts"),
        format!("select v::{t} + 1 from texts"),
        format!("select with_v.k from (select v::{t} as k from texts) with_v"),
        format!("with c as (select v::{t} as k from texts) select k from c"),
        format!(
            "with c as (select v as k from texts) select a.k::{t} from c a join c b on a.k = b.k"
        ),
        format!("select k from texts, lateral (select v::{t} as k)"),
        format!("select f.value::{t} from texts, lateral flatten(input => array_construct(v)) f"),
        format!("select column1::{t} from (values ('infinity'))"),
        format!("select v::{t} from texts sample (100)"),
        format!("select try_cast(v as {t}) from texts"),
        format!("select try_cast(coalesce(v, 'x') as {t}) from texts"),
        format!("select cast(v as {t}) from texts"),
        format!("select greatest(v::{t}, v::{t}) from texts"),
        format!("select zeroifnull(year(v::{t})) from texts"),
    ]
}

const FUNCS: [&str; 30] = [
    "select to_date(v) from texts",
    "select to_date(v, 'YYYY-MM-DD') from texts",
    "select try_to_date(v) from texts",
    "select date(v) from texts",
    "select to_timestamp(v) from texts",
    "select to_timestamp_ntz(v) from texts",
    "select try_to_timestamp(v) from texts",
    "select v::timestamp from texts",
    "select v::timestamp_ntz from texts",
    "select v::timestamp_ntz(9) from texts",
    "select v::timestamp_ntz(3) from texts",
    "select v::timestamp_ntz(0) from texts",
    "select v::datetime from texts",
    "select v::timestamp_ltz from texts",
    "select v::timestamp_tz from texts",
    "select v::time from texts",
    "select date_trunc('day', v) from texts",
    "select dateadd(day, 1, v) from texts",
    "select datediff(day, v, d) from texts, stamps",
    "select year(v) from texts",
    "select count(*) from texts, stamps where d = v",
    "select count(*) from texts, stamps where d > v",
    "select count(*) from texts, stamps where d between v and v",
    "select count(*) from texts, stamps where d in (v)",
    "select coalesce(d, v) from texts, stamps",
    "select iff(true, d, v) from texts, stamps",
    "select case when true then d else v end from texts, stamps",
    "select d from stamps union all select v from texts",
    "select nullif(d, v) from texts, stamps",
    "select greatest(d, v) from texts, stamps",
];

fn outcome(db: &Connection, catalog: &MemoryCatalog, sql: &str) -> (String, String) {
    let translation = translate(sql, &session(), catalog);
    let (gate, run_sql) = match Allowlist::shipped().admit(&translation) {
        Ok(s) => ("shipped", s.sql().to_owned()),
        Err(_) => match &translation.outcome {
            Ok(c) => ("unproven", c.unproven_sql().to_owned()),
            Err(_) => return ("refused".into(), String::new()),
        },
    };
    let text = format!("SELECT CAST(list(x ORDER BY x) AS VARCHAR) FROM ({run_sql}) AS t(x)");
    match db.query_row(&text, [], |r| r.get::<_, Option<String>>(0)) {
        Ok(v) => (gate.into(), format!("SERVED {}", v.unwrap_or_default())),
        Err(e) => (
            gate.into(),
            format!("ERR {}", e.to_string().lines().next().unwrap_or("")),
        ),
    }
}

fn expected(text: &str, sql: &str) -> Option<String> {
    let time = if sql.contains("timestamp_ntz") {
        " 00:00:00"
    } else {
        ""
    };
    let pair = |a: &str, b: &str| {
        if time.is_empty() {
            format!("SERVED [{a}, {b}]")
        } else {
            format!("SERVED ['{a}{time}', '{b}{time}']")
        }
    };
    if sql.starts_with("select (select max(v) from texts)::") && text < "2025-01-02" {
        return Some(pair("2025-01-02", "2025-01-02"));
    }
    if text == " 2025-01-01"
        && (sql.starts_with("select trim(v)::") || sql.starts_with("select ltrim(v)::"))
    {
        return Some(pair("2025-01-01", "2025-01-02"));
    }
    None
}

#[test]
fn no_loose_text_is_served_through_any_cast_shape() {
    let (db, catalog) = inputs();
    let mut wrong = Vec::new();
    for text in LOOSE {
        store(&db, text);
        let mut queries: Vec<String> = FUNCS.iter().map(|s| (*s).to_owned()).collect();
        for ty in ["date", "timestamp_ntz(6)"] {
            queries.extend(shapes(ty));
        }
        for sql in queries {
            let (gate, result) = outcome(&db, &catalog, &sql);
            let served = result.starts_with("SERVED").then_some(result);
            if served != expected(text, &sql) {
                wrong.push(format!("{text:?}\t{gate}\t{sql}\t{served:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
