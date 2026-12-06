//! A seeded generator of Snowflake SELECT statements composed from allowlisted constructs, over
//! a fixed schema of two generated tables.
//!
//! Query `i` of seed `s` depends only on `(s, i)`, so any batch of a corpus can be regenerated
//! on its own.

#![allow(
    dead_code,
    reason = "each test binary uses a different part of the generator"
)]

use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    ColumnDef, Lookup, MemoryCatalog, NullOrdering, Session, SqlType, TableDef, TimestampMapping,
};

pub const NULL: &str = "\\N";
pub const DATABASE: &str = "FUZZ";
pub const SCHEMA: &str = "PUBLIC";
pub const SEEDS: [u64; 3] = [0x5EED_0001, 0x5EED_0002, 0x5EED_0003];

pub struct Table {
    pub name: &'static str,
    pub columns: &'static [(&'static str, &'static str)],
    pub rows: &'static [&'static [&'static str]],
}

pub const SALES: Table = Table {
    name: "SALES",
    columns: &[
        ("ID", "NUMBER(38,0)"),
        ("STORE_ID", "NUMBER(38,0)"),
        ("QTY", "NUMBER(38,0)"),
        ("DIVISOR", "NUMBER(38,0)"),
        ("TENTHS", "NUMBER(10,1)"),
        ("PRICE", "NUMBER(10,2)"),
        ("WEIGHT", "NUMBER(10,3)"),
        ("RATE", "NUMBER(18,6)"),
        ("RATIO", "NUMBER(10,8)"),
        ("SCORE", "FLOAT"),
        ("CITY", "VARCHAR"),
        ("NOTE", "VARCHAR"),
        ("FLAG_TEXT", "VARCHAR"),
        ("DAY_TEXT", "VARCHAR"),
        ("STAMP_TEXT", "VARCHAR"),
        ("SOLD_ON", "DATE"),
        ("SHIPPED_ON", "DATE"),
        ("SOLD_AT", "TIMESTAMP_NTZ(6)"),
        ("SHIPPED_AT", "TIMESTAMP_NTZ(6)"),
    ],
    rows: &[
        &[
            "1",
            "1",
            "3",
            "2",
            "2.5",
            "10.00",
            "1.255",
            "0.500000",
            "0.12345678",
            "1.5",
            "Boston",
            "gift wrap",
            "yes",
            "2024-01-31",
            "2024-03-10 02:30:00",
            "2024-01-31",
            "2024-02-29",
            "2024-01-31 23:59:59.999999",
            "2024-02-01 00:00:00",
        ],
        &[
            "2",
            "1",
            "-7",
            "3",
            "-2.5",
            "-0.05",
            "0.125",
            "0.333333",
            "1.00000001",
            "-0.1",
            "New York",
            "  padded  ",
            "no",
            "2023-12-31",
            "2024-11-03 01:30:00.5",
            "2023-12-31",
            "2024-01-01",
            "2023-12-31 12:00:00",
            "2024-01-01 11:59:59.5",
        ],
        &[
            "3",
            "2",
            "2",
            "5",
            "0.5",
            "99999999.99",
            "123.450",
            "-0.000001",
            "0.00000001",
            "3.0",
            "São Paulo",
            "100% cotton",
            "T",
            "2024-02-29",
            "2024-02-29 12:00:00.123456",
            "2024-02-29",
            "2025-02-28",
            "2024-02-29 08:15:00",
            "2024-03-01 08:14:59",
        ],
        &[
            "4", "2", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N", "\\N",
            "\\N", "\\N", "\\N", "\\N", "\\N", "\\N",
        ],
        &[
            "5",
            "3",
            "12345678901",
            "7",
            "1.5",
            "1.00",
            "0.001",
            "12.345678",
            "99.99999999",
            "0",
            "Austin ",
            "a_b",
            "off",
            "1999-12-31",
            "1999-12-31 23:59:59",
            "1999-12-31",
            "2000-01-01",
            "1999-12-31 23:59:59",
            "2000-01-01 00:00:00",
        ],
        &[
            "6",
            "3",
            "0",
            "1",
            "-0.5",
            "0.00",
            "-1.000",
            "0.000000",
            "-0.50000000",
            "-0",
            " Denver",
            "back\\slash",
            "N",
            "2020-06-15",
            "2020-06-15 06:00:00",
            "2020-06-15",
            "2020-06-14",
            "2020-06-15 00:00:00",
            "2020-06-14 23:00:00",
        ],
        &[
            "7",
            "4",
            "1",
            "4",
            "3.5",
            "15.50",
            "2.500",
            "1.500000",
            "0.25000000",
            "2.5",
            "Zürich",
            "",
            "1",
            "2024-03-31",
            "2024-03-31 00:00:00",
            "2024-03-31",
            "2024-04-30",
            "2024-03-31 10:30:00",
            "2024-04-30 10:30:01",
        ],
        &[
            "8",
            "4",
            "-1",
            "6",
            "-3.5",
            "15.50",
            "2.500",
            "-1.500000",
            "0.25000000",
            "1e300",
            "boston",
            "STRASSE",
            "0",
            "2024-12-31",
            "2024-12-31 23:59:59.999999",
            "2024-12-31",
            "2025-01-01",
            "2024-12-31 23:59:59.999999",
            "2025-01-01 00:00:00",
        ],
        &[
            "9",
            "\\N",
            "5",
            "2",
            "9.9",
            "7.25",
            "0.500",
            "2.718281",
            "3.14159265",
            "1e-300",
            "Lagos",
            "x,y,z",
            "true",
            "2025-06-30",
            "2025-06-30 18:45:00",
            "2025-06-30",
            "2025-07-31",
            "2025-06-30 18:45:00",
            "2025-07-01 18:44:00",
        ],
        &[
            "10",
            "1",
            "10",
            "3",
            "0.0",
            "-12.34",
            "-0.005",
            "-3.141592",
            "-0.00000001",
            "-2.5",
            "Tokyo",
            "a,b,c",
            "maybe",
            "2021-02-28",
            "2021-02-28 12:34:56.789",
            "2021-02-28",
            "2021-03-28",
            "2021-02-28 12:34:56.789",
            "2021-03-28 12:34:56.788",
        ],
        &[
            "11",
            "2",
            "3",
            "2",
            "4.4",
            "10.00",
            "1.255",
            "0.500000",
            "0.12345678",
            "1.5",
            "Boston",
            "gift wrap",
            "Y",
            "2024-01-31",
            "2024-03-10 02:30:00",
            "2024-01-31",
            "2024-02-29",
            "2024-01-31 23:59:59.999999",
            "2024-02-01 00:00:00",
        ],
        &[
            "12",
            "5",
            "-4",
            "9",
            "-9.9",
            "0.01",
            "999.999",
            "999.999999",
            "0.99999999",
            "-1e-5",
            "Mexico City",
            "%_!",
            "F",
            "1970-01-01",
            "1970-01-01 00:00:00",
            "1970-01-01",
            "1969-12-31",
            "1970-01-01 00:00:00",
            "1969-12-31 23:59:59.999999",
        ],
    ],
};

pub const STORES: Table = Table {
    name: "STORES",
    columns: &[
        ("ID", "NUMBER(38,0)"),
        ("REGION", "VARCHAR"),
        ("NAME", "VARCHAR"),
        ("OPENED_ON", "DATE"),
    ],
    rows: &[
        &["1", "US-East", "Boston", "2019-03-01"],
        &["2", "LATAM", "São Paulo", "2020-02-29"],
        &["3", "US-West", "Austin", "2018-12-31"],
        &["4", "EMEA", "Zürich", "\\N"],
        &["5", "\\N", "Mexico City", "2024-01-31"],
        &["6", "US-East", "New York", "2021-07-04"],
    ],
};

pub const TABLES: [&Table; 2] = [&SALES, &STORES];

pub fn table_ref(name: &str) -> TableRef {
    TableRef {
        source: SourceId("fuzz".into()),
        path: [DATABASE, SCHEMA, name].map(|p| Ident(p.into())).to_vec(),
    }
}

pub fn engine_relation(name: &str) -> String {
    format!("fuzz_{}", name.to_lowercase())
}

pub fn catalog() -> MemoryCatalog {
    let mut catalog = MemoryCatalog::default();
    for table in TABLES {
        catalog.insert(
            [DATABASE, SCHEMA, table.name],
            Lookup::Table(TableDef {
                table: table_ref(table.name),
                engine_relation: engine_relation(table.name),
                columns: table
                    .columns
                    .iter()
                    .map(|(name, ty)| ColumnDef {
                        name: Ident((*name).into()),
                        source_type: (*ty).into(),
                        collation: None,
                        protected: false,
                    })
                    .collect(),
            }),
        );
    }
    catalog
}

fn sql_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// DuckDB DDL and inserts that load the schema, the way the mirror types each column.
pub fn duckdb_ddl() -> String {
    let mut ddl = String::new();
    for table in TABLES {
        let types: Vec<String> = table
            .columns
            .iter()
            .map(|(_, ty)| {
                SqlType::parse(ty, TimestampMapping::Ntz)
                    .and_then(SqlType::duckdb)
                    .expect("fuzz column type maps to DuckDB")
            })
            .collect();
        let columns: Vec<String> = table
            .columns
            .iter()
            .zip(&types)
            .map(|((name, _), ty)| format!("\"{name}\" {ty}"))
            .collect();
        ddl.push_str(&format!(
            "CREATE TABLE {} ({});",
            engine_relation(table.name),
            columns.join(", ")
        ));
        for row in table.rows {
            assert_eq!(row.len(), types.len(), "{}: row width", table.name);
            let values: Vec<String> = row
                .iter()
                .zip(&types)
                .map(|(v, ty)| {
                    if *v == NULL {
                        "NULL".into()
                    } else {
                        format!("CAST({} AS {ty})", sql_text(v))
                    }
                })
                .collect();
            ddl.push_str(&format!(
                "INSERT INTO {} VALUES ({});",
                engine_relation(table.name),
                values.join(", ")
            ));
        }
    }
    ddl
}

/// A set of Snowflake session parameters one query runs under, the defaults left unset.
pub struct Variant {
    pub name: &'static str,
    pub parameters: &'static [(&'static str, &'static str)],
}

pub const VARIANTS: [Variant; 11] = [
    Variant {
        name: "default",
        parameters: &[],
    },
    Variant {
        name: "tz-los-angeles",
        parameters: &[("TIMEZONE", "America/Los_Angeles")],
    },
    Variant {
        name: "tz-seoul",
        parameters: &[("TIMEZONE", "Asia/Seoul")],
    },
    Variant {
        name: "tz-lord-howe",
        parameters: &[("TIMEZONE", "Australia/Lord_Howe")],
    },
    Variant {
        name: "week-start-1",
        parameters: &[("WEEK_START", "1")],
    },
    Variant {
        name: "week-start-7",
        parameters: &[("WEEK_START", "7")],
    },
    Variant {
        name: "week-of-year-policy-1",
        parameters: &[("WEEK_OF_YEAR_POLICY", "1")],
    },
    Variant {
        name: "timestamp-ltz",
        parameters: &[("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_LTZ")],
    },
    Variant {
        name: "timestamp-tz",
        parameters: &[("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_TZ")],
    },
    Variant {
        name: "quoted-identifiers-ignore-case",
        parameters: &[("QUOTED_IDENTIFIERS_IGNORE_CASE", "TRUE")],
    },
    Variant {
        name: "nulls-first",
        parameters: &[("DEFAULT_NULL_ORDERING", "FIRST")],
    },
];

impl Variant {
    pub fn session(&self) -> Session {
        let mut session = Session::new(Some(Ident(DATABASE.into())), Some(Ident(SCHEMA.into())));
        for (key, value) in self.parameters {
            match (*key, *value) {
                ("DEFAULT_NULL_ORDERING", "FIRST") => session.null_ordering = NullOrdering::First,
                ("QUOTED_IDENTIFIERS_IGNORE_CASE", "TRUE") => {
                    session.quoted_identifiers_ignore_case = true
                }
                ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_LTZ") => {
                    session.timestamp_mapping = TimestampMapping::Ltz
                }
                ("TIMESTAMP_TYPE_MAPPING", "TIMESTAMP_TZ") => {
                    session.timestamp_mapping = TimestampMapping::Tz
                }
                ("WEEK_START", v) => {
                    session.week_start = v.parse().expect("WEEK_START is a number")
                }
                ("TIMEZONE" | "WEEK_OF_YEAR_POLICY", _) => {}
                _ => panic!("{}: no session field for {key}={value}", self.name),
            }
        }
        session.now = Some(NOW.into());
        session
    }
}

pub struct Query {
    pub id: String,
    pub index: u64,
    pub variant: &'static Variant,
    pub sql: String,
    /// The ORDER BY fixes a total order, so rows compare in order rather than as a multiset.
    pub ordered: bool,
}

/// The first index of the BI-tool corpus: statements shaped like Sigma, Looker, Metabase and
/// Hex output (CTE chains, derived tables, FETCH, DATE_TRUNC buckets, LEFT JOIN dimensions, IN
/// list filters, COUNT(DISTINCT)). Indices below it keep the general corpus unchanged.
pub const BI_START: u64 = 1 << 32;

/// The first index of the second BI-tool corpus: AND filters, text comparisons with dates,
/// case-insensitive filters, IFF and ZEROIFNULL measures, percent-of-total and running totals,
/// UNION ALL, ROLLUP and GROUPING SETS, TO_CHAR month labels and TIMESTAMP_NTZ(9) casts.
/// Indices below it keep both earlier corpora unchanged.
pub const BI_FILTERS_START: u64 = 1 << 33;

/// The first index of the third BI-tool corpus: CURRENT_DATE and day buckets of
/// CURRENT_TIMESTAMP, CONVERT_TIMEZONE from UTC, DATE compared with TIMESTAMP_NTZ, PIVOT over a
/// literal list and top-N or latest-row ROW_NUMBER cuts in QUALIFY. The relative-date filters
/// reach back far enough that every row the tables hold falls on the same side of them for
/// years after the session clock. Indices below it keep the earlier corpora unchanged.
pub const BI_DATES_START: u64 = 1 << 34;

/// The session wall clock every variant runs under.
pub const NOW: &str = "2026-03-09 10:30:00";

pub fn query(seed: u64, index: u64) -> Query {
    let mut rng = Rng::new(seed ^ index.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let variant = &VARIANTS[(index % VARIANTS.len() as u64) as usize];
    let mut generator = Gen {
        rng: &mut rng,
        join: false,
    };
    let (sql, ordered) = if index >= BI_DATES_START {
        generator.bi_dates_statement(variant.session().quoted_identifiers_ignore_case)
    } else if index >= BI_FILTERS_START {
        generator.bi_filters_statement()
    } else if index >= BI_START {
        let monday_weeks = variant.session().week_start <= 1;
        generator.bi_statement(monday_weeks)
    } else {
        generator.statement()
    };
    Query {
        id: format!("{seed:x}-{index}"),
        index,
        variant,
        sql,
        ordered,
    }
}

pub fn corpus(seed: u64, start: u64, count: u64) -> Vec<Query> {
    (start..start + count).map(|i| query(seed, i)).collect()
}

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    N0,
    N1,
    N2,
    N3,
    N6,
    N8,
    N12,
    Float,
    Varchar,
    Date,
    Ntz,
    Ntz9,
    Boolean,
}

struct Gen<'a> {
    rng: &'a mut Rng,
    join: bool,
}

const SCALAR_KINDS: [Kind; 13] = [
    Kind::N0,
    Kind::N1,
    Kind::N2,
    Kind::N3,
    Kind::N6,
    Kind::N8,
    Kind::N12,
    Kind::Float,
    Kind::Varchar,
    Kind::Date,
    Kind::Ntz,
    Kind::Ntz9,
    Kind::Boolean,
];

impl Gen<'_> {
    fn col(&mut self, name: &str) -> String {
        if self.join {
            format!("s.{name}")
        } else {
            name.to_lowercase()
        }
    }

    fn column(&mut self, kind: Kind) -> String {
        let names: &[&str] = match kind {
            Kind::N0 => &["ID", "QTY", "STORE_ID", "DIVISOR"],
            Kind::N1 => &["TENTHS"],
            Kind::N2 => &["PRICE"],
            Kind::N3 => &["WEIGHT"],
            Kind::N6 => &["RATE"],
            Kind::N8 => &["RATIO"],
            Kind::N12 => unreachable!("N12 has no column"),
            Kind::Float => &["SCORE"],
            Kind::Varchar => &["CITY", "NOTE"],
            Kind::Date => &["SOLD_ON", "SHIPPED_ON"],
            Kind::Ntz => &["SOLD_AT", "SHIPPED_AT"],
            Kind::Ntz9 => {
                return format!(
                    "{}::TIMESTAMP_NTZ",
                    self.rng.pick(&[
                        "'2024-03-10 02:30:00'",
                        "'2024-11-03 01:30:00.5'",
                        "'1999-12-31 23:59:59.999999'"
                    ])
                );
            }
            Kind::Boolean => return format!("{}::BOOLEAN", self.col("FLAG_TEXT")),
        };
        if self.join && kind == Kind::Varchar && self.rng.one_in(3) {
            return self.rng.pick(&["t.region", "t.name"]).to_string();
        }
        if self.join && kind == Kind::Date && self.rng.one_in(3) {
            return "t.opened_on".into();
        }
        let name = *self.rng.pick(names);
        self.col(name)
    }

    fn literal(&mut self, kind: Kind) -> Option<String> {
        let options: &[&str] = match kind {
            Kind::N0 => &["0", "1", "2", "3", "7", "10", "100", "-1"],
            Kind::N1 => &["1.5", "0.5", "-2.5", "9.9"],
            Kind::N2 => &["0.05", "10.00", "12.34", "15.50"],
            Kind::N3 => &["1.255", "0.125", "1.000"],
            Kind::N6 => &["0.333333", "0.500000", "1.500000"],
            Kind::Varchar => &["'Boston'", "'x'", "''", "' a '", "'São Paulo'", "'%'"],
            _ => return None,
        };
        Some(self.rng.pick(options).to_string())
    }

    fn leaf(&mut self, kind: Kind) -> String {
        if self.rng.one_in(3)
            && let Some(l) = self.literal(kind)
        {
            return l;
        }
        self.column(kind)
    }

    fn divisor(&mut self) -> String {
        match self.rng.below(12) {
            0 => format!("({q} - {q})", q = self.col("QTY")),
            1..=5 => self.col("DIVISOR"),
            _ => self.rng.pick(&["1", "2", "3", "7"]).to_string(),
        }
    }

    fn small(&mut self) -> &'static str {
        self.rng.pick(&["0", "1", "2", "3", "-1"])
    }

    fn expr(&mut self, kind: Kind, depth: u32) -> String {
        if kind == Kind::N12 {
            let d = depth.saturating_sub(1);
            return if self.rng.one_in(2) {
                format!("({} * {})", self.expr(Kind::N8, d), self.expr(Kind::N8, d))
            } else {
                format!("({} / {})", self.expr(Kind::N8, d), self.divisor())
            };
        }
        if depth == 0 || self.rng.one_in(3) {
            return self.leaf(kind);
        }
        let d = depth - 1;
        match kind {
            Kind::N0 => match self.rng.below(17) {
                0 => format!("({} % {})", self.expr(Kind::N0, d), self.divisor()),
                1 => format!("({} * {})", self.expr(Kind::N0, d), self.expr(Kind::N0, d)),
                2 => format!("({} - {})", self.expr(Kind::N0, d), self.expr(Kind::N0, d)),
                3 => format!("-({})", self.expr(Kind::N0, d)),
                4 => match self.rng.below(4) {
                    0 => format!("CAST({} AS INT)", self.expr(Kind::N1, d)),
                    1 => format!("ROUND({}, 0, 'HALF_TO_EVEN')", self.expr(Kind::N1, d)),
                    2 => format!("ROUND({}, 0)", self.expr(Kind::N2, d)),
                    _ => format!("ROUND({}, 0)", self.expr(Kind::N3, d)),
                },
                5 => format!("YEAR({})", self.expr(Kind::Date, d)),
                6 => format!("DAY({})", self.expr(Kind::Date, d)),
                7 => format!("MONTH({})", self.expr(Kind::Ntz, d)),
                8 | 15 => {
                    let part = *self.rng.pick(&["day", "month", "year"]);
                    format!(
                        "DATEDIFF({part}, {}, {})",
                        self.expr(Kind::Date, d),
                        self.expr(Kind::Date, d)
                    )
                }
                9 => {
                    let part = *self.rng.pick(&["hour", "second"]);
                    format!(
                        "DATEDIFF({part}, {}, {})",
                        self.expr(Kind::Ntz, d),
                        self.expr(Kind::Ntz, d)
                    )
                }
                10 => format!("LENGTH({})", self.expr(Kind::Varchar, d)),
                11 => format!("FLOOR({})", self.expr(Kind::N1, d)),
                12 => format!("CEIL({})", self.expr(Kind::N1, d)),
                13 => format!("ROUND({})", self.expr(Kind::N1, d)),
                14 => format!("({})::INT", self.expr(Kind::N1, d)),
                _ => self.leaf(kind),
            },
            Kind::N1 => match self.rng.below(3) {
                0 => format!("-({})", self.expr(Kind::N1, d)),
                1 => format!("ROUND({}, 1)", self.expr(Kind::N2, d)),
                _ => self.leaf(kind),
            },
            Kind::N2 => match self.rng.below(4) {
                0 => format!("CAST({} AS NUMBER(10,2))", self.expr(Kind::N8, d)),
                1 => format!("ROUND({}, 2)", self.expr(Kind::N3, d)),
                _ => self.leaf(kind),
            },
            Kind::N3 => match self.rng.below(3) {
                0 => format!(
                    "ROUND({}, {})",
                    self.expr(Kind::N3, d),
                    self.rng.pick(&["3", "4"])
                ),
                _ => self.leaf(kind),
            },
            Kind::N6 => match self.rng.below(3) {
                0 => format!("({} / {})", self.expr(Kind::N0, d), self.divisor()),
                _ => self.leaf(kind),
            },
            Kind::N8 => match self.rng.below(6) {
                0 => format!("({} + {})", self.expr(Kind::N8, d), self.expr(Kind::N0, d)),
                1 => format!("({} - {})", self.expr(Kind::N8, d), self.expr(Kind::N8, d)),
                2 => format!("({} / {})", self.expr(Kind::N2, d), self.divisor()),
                3 => format!("({} / {})", self.expr(Kind::N2, d), self.col("RATIO")),
                _ => self.leaf(kind),
            },
            Kind::Float => match self.rng.below(11) {
                0 => format!(
                    "({} + {})",
                    self.expr(Kind::Float, d),
                    self.expr(Kind::Float, d)
                ),
                1 => format!(
                    "({} * {})",
                    self.expr(Kind::Float, d),
                    self.expr(Kind::N0, d)
                ),
                2 => format!("({} / {})", self.expr(Kind::Float, d), self.divisor()),
                3 => format!("CAST({} AS FLOAT)", self.expr(Kind::N0, d)),
                4 => format!("({})::FLOAT", self.expr(Kind::N1, d)),
                5 => format!("({})::FLOAT", self.expr(Kind::N3, d)),
                6 => format!("ROUND({})", self.expr(Kind::Float, d)),
                7 => format!("ROUND({}, {})", self.expr(Kind::Float, d), self.small()),
                8 => format!("FLOOR({})", self.expr(Kind::Float, d)),
                _ => self.leaf(kind),
            },
            Kind::Varchar => match self.rng.below(9) {
                0 => format!(
                    "CONCAT({}, {})",
                    self.expr(Kind::Varchar, d),
                    self.expr(Kind::Varchar, d)
                ),
                1 => format!(
                    "({} || {})",
                    self.expr(Kind::Varchar, d),
                    self.expr(Kind::Varchar, d)
                ),
                2 => format!("TRIM({})", self.expr(Kind::Varchar, d)),
                3 => format!("RTRIM({})", self.expr(Kind::Varchar, d)),
                4 => format!("SUBSTR({}, {})", self.expr(Kind::Varchar, d), self.small()),
                5 => format!(
                    "SUBSTR({}, {}, {})",
                    self.expr(Kind::Varchar, d),
                    self.small(),
                    self.rng.pick(&["1", "2", "5"])
                ),
                6 => format!(
                    "SPLIT_PART({}, {}, {})",
                    self.expr(Kind::Varchar, d),
                    self.rng.pick(&["' '", "','", "'a'"]),
                    self.small()
                ),
                _ => self.leaf(kind),
            },
            Kind::Date => match self.rng.below(6) {
                0 | 1 => {
                    let part = *self.rng.pick(&["month", "year"]);
                    format!(
                        "DATEADD({part}, {}, {})",
                        self.rng.pick(&["1", "-1", "12", "13"]),
                        self.expr(Kind::Date, d)
                    )
                }
                2 => format!("DATE_TRUNC('month', {})", self.expr(Kind::Date, d)),
                3 => format!("{}::DATE", self.col("DAY_TEXT")),
                _ => self.leaf(kind),
            },
            Kind::Ntz => match self.rng.below(3) {
                0 => format!("DATE_TRUNC('month', {})", self.expr(Kind::Ntz, d)),
                _ => self.leaf(kind),
            },
            Kind::Ntz9 | Kind::N12 => self.leaf(kind),
            Kind::Boolean => match self.rng.below(5) {
                0 => format!("({})::BOOLEAN", self.expr(Kind::N0, d)),
                1 => format!("({})::BOOLEAN", self.expr(Kind::N1, d)),
                2 => format!("TRY_CAST({} AS BOOLEAN)", self.col("FLAG_TEXT")),
                _ => self.leaf(kind),
            },
        }
    }

    fn predicate(&mut self, depth: u32) -> String {
        let d = 1;
        match self.rng.below(16) {
            0 => format!("{} > {}", self.expr(Kind::N0, d), self.expr(Kind::N0, d)),
            1 => format!("{} = {}", self.expr(Kind::N0, d), self.expr(Kind::N0, d)),
            2 => format!(
                "{} > {}",
                self.expr(Kind::N2, d),
                self.literal(Kind::N0).unwrap()
            ),
            3 => format!(
                "{} < {}",
                self.expr(Kind::N2, d),
                self.literal(Kind::N0).unwrap()
            ),
            4 => format!(
                "{} > {}",
                self.expr(Kind::Float, d),
                self.literal(Kind::N2).unwrap()
            ),
            5 => format!(
                "{} = {}",
                self.expr(Kind::Float, d),
                self.expr(Kind::Float, d)
            ),
            6 => format!("{} = {}", self.expr(Kind::Float, d), self.expr(Kind::N0, d)),
            7 => format!(
                "{} > {}",
                self.expr(Kind::N6, d),
                self.literal(Kind::N6).unwrap()
            ),
            8 => format!(
                "{} = {}",
                self.expr(Kind::Varchar, d),
                self.expr(Kind::Varchar, d)
            ),
            9 => format!(
                "{} LIKE {}",
                self.expr(Kind::Varchar, d),
                self.rng
                    .pick(&["'B%'", "'%o%'", "'_'", "'%\\\\%'", "'a_b'", "'%, %'"])
            ),
            10 => format!(
                "{} ILIKE {}",
                self.expr(Kind::Varchar, d),
                self.rng.pick(&["'boston'", "'%STRASSE%'", "'s%'", "'%ü%'"])
            ),
            11 => format!(
                "{} LIKE {} ESCAPE '!'",
                self.expr(Kind::Varchar, d),
                self.rng.pick(&["'100!%%'", "'%!_%'", "'%!!%'"])
            ),
            12 => format!(
                "{} IN ({})",
                self.expr(Kind::N0, d),
                self.rng.pick(&["1, 2, 3", "-7, 0", "10"])
            ),
            13 => {
                let kind = *self.rng.pick(&SCALAR_KINDS);
                format!("{} IS NULL", self.expr(kind, d))
            }
            14 if depth > 0 => format!(
                "({} OR {})",
                self.predicate(depth - 1),
                self.predicate(depth - 1)
            ),
            _ => format!(
                "{} > {}",
                self.expr(Kind::N2, d),
                self.literal(Kind::N0).unwrap()
            ),
        }
    }

    fn sort_key(&mut self) -> String {
        let kind = *self
            .rng
            .pick(&[Kind::N0, Kind::N2, Kind::Float, Kind::Varchar]);
        let mut key = self.expr(kind, 1);
        if key.parse::<f64>().is_ok() {
            key = self.column(kind);
        }
        if self.rng.one_in(2) {
            key.push_str(" DESC");
        }
        if self.rng.one_in(4) {
            key.push_str(self.rng.pick(&[" NULLS FIRST", " NULLS LAST"]));
        }
        key
    }

    fn alias(&mut self, i: usize) -> String {
        match self.rng.below(6) {
            0 => format!("\"Col{i}\""),
            1 => format!("\"C{i}\""),
            _ => format!("c{i}"),
        }
    }

    fn order_and_limit(&mut self, sql: &mut String, unique: &str) -> bool {
        if self.rng.one_in(3) {
            return false;
        }
        let keys: Vec<String> = (0..self.rng.below(3)).map(|_| self.sort_key()).collect();
        let total = !self.rng.one_in(4);
        let mut keys = keys;
        if total {
            keys.push(unique.to_string());
        }
        if keys.is_empty() {
            return false;
        }
        sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
        if total && self.rng.one_in(2) {
            sql.push_str(&format!(
                " LIMIT {}",
                self.rng.pick(&["1", "3", "5", "100"])
            ));
        }
        total
    }

    fn projection(&mut self) -> (String, bool) {
        self.join = self.rng.one_in(4);
        let n = 1 + self.rng.below(4);
        let items: Vec<String> = (0..n)
            .map(|i| {
                let kind = *self.rng.pick(&SCALAR_KINDS);
                format!("{} AS {}", self.expr(kind, 2), self.alias(i))
            })
            .collect();
        let mut sql = format!("SELECT {}", items.join(", "));
        sql.push_str(self.from());
        if self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.predicate(2)));
        }
        let unique = self.col("ID");
        let ordered = self.order_and_limit(&mut sql, &unique);
        (sql, ordered)
    }

    fn from(&self) -> &'static str {
        if self.join {
            " FROM sales s JOIN stores t ON s.store_id = t.id"
        } else {
            " FROM sales"
        }
    }

    fn group_key(&mut self) -> String {
        if self.rng.one_in(2) {
            self.expr(Kind::Varchar, 1)
        } else {
            self.expr(Kind::Float, 1)
        }
    }

    fn aggregate(&mut self) -> String {
        match self.rng.below(6) {
            0 => "COUNT(*)".into(),
            1 => format!("SUM({})", self.expr(Kind::N2, 1)),
            2 => format!("MIN({})", self.expr(Kind::N2, 1)),
            3 => format!("MAX({})", self.expr(Kind::N2, 1)),
            4 => format!("AVG({})", self.expr(Kind::N0, 1)),
            _ => format!("AVG({})", self.expr(Kind::N2, 1)),
        }
    }

    fn having(&mut self) -> String {
        match self.rng.below(4) {
            0 => format!("COUNT(*) > {}", self.rng.pick(&["0", "1"])),
            1 => format!(
                "SUM({}) > {}",
                self.column(Kind::N2),
                self.literal(Kind::N0).unwrap()
            ),
            2 => format!(
                "MIN({}) < {}",
                self.column(Kind::N2),
                self.literal(Kind::N0).unwrap()
            ),
            _ => format!(
                "(COUNT(*) > 1 OR MAX({}) > {})",
                self.column(Kind::N2),
                self.literal(Kind::N0).unwrap()
            ),
        }
    }

    fn grouped(&mut self) -> (String, bool) {
        self.join = self.rng.one_in(4);
        let key = self.group_key();
        let aggs: Vec<String> = (0..1 + self.rng.below(3))
            .map(|i| format!("{} AS {}", self.aggregate(), self.alias(i + 1)))
            .collect();
        let mut sql = format!("SELECT {key} AS k, {}", aggs.join(", "));
        sql.push_str(self.from());
        if self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.predicate(1)));
        }
        sql.push_str(match self.rng.below(3) {
            0 => " GROUP BY ALL",
            1 => " GROUP BY k",
            _ => " GROUP BY 1",
        });
        if self.rng.one_in(2) {
            sql.push_str(&format!(" HAVING {}", self.having()));
        }
        let ordered = self.rng.one_in(2);
        if ordered {
            sql.push_str(&format!(
                " ORDER BY k{}",
                self.rng.pick(&["", " DESC", " NULLS FIRST"])
            ));
            if self.rng.one_in(2) {
                sql.push_str(&format!(" LIMIT {}", self.rng.pick(&["1", "2", "100"])));
            }
        }
        (sql, ordered)
    }

    fn window(&mut self) -> String {
        let partition = if self.rng.one_in(2) {
            format!("PARTITION BY {} ", self.expr(Kind::Varchar, 1))
        } else {
            String::new()
        };
        let order = {
            let key = self.sort_key();
            format!("ORDER BY {key}")
        };
        match self.rng.below(4) {
            0 => format!("RANK() OVER ({partition}{order})"),
            1 => format!("DENSE_RANK() OVER ({partition}{order})"),
            2 => format!("SUM({}) OVER ({partition}{order})", self.column(Kind::N2)),
            _ => format!(
                "SUM({}) OVER ({})",
                self.column(Kind::N2),
                partition.trim_end()
            ),
        }
    }

    fn windowed(&mut self) -> (String, bool) {
        self.join = self.rng.one_in(5);
        let id = self.col("ID");
        let w = self.window();
        let extra = self.rng.pick(&SCALAR_KINDS).to_owned();
        let mut sql = format!(
            "SELECT {id} AS row_id, {} AS v, {w} AS w",
            self.expr(extra, 1)
        );
        sql.push_str(self.from());
        if self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.predicate(1)));
        }
        if self.rng.one_in(2) {
            let rank = if self.rng.one_in(2) {
                "RANK"
            } else {
                "DENSE_RANK"
            };
            let order = self.sort_key();
            sql.push_str(&format!(
                " QUALIFY {rank}() OVER (ORDER BY {order}) {}",
                self.rng.pick(&["= 1", "> 2", "IN (1, 2)"])
            ));
        }
        let ordered = self.rng.one_in(2);
        if ordered {
            sql.push_str(" ORDER BY row_id");
            if self.rng.one_in(2) {
                sql.push_str(" LIMIT 4");
            }
        }
        (sql, ordered)
    }

    fn set_operation(&mut self) -> (String, bool) {
        self.join = false;
        let left = self.expr(Kind::Varchar, 2);
        let mut sql = format!("SELECT {left} AS v FROM sales");
        if self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.predicate(1)));
        }
        let op = *self.rng.pick(&["UNION ALL", "EXCEPT", "INTERSECT"]);
        let right = *self
            .rng
            .pick(&["region", "name", "TRIM(name)", "SUBSTR(name, 1, 3)"]);
        sql.push_str(&format!(" {op} SELECT {right} FROM stores"));
        if self.rng.one_in(3) {
            sql.push_str(&format!(
                " WHERE region {}",
                self.rng.pick(&["LIKE 'US%'", "IS NULL", "= 'EMEA'"])
            ));
        }
        let ordered = op != "UNION ALL" && self.rng.one_in(2);
        if ordered {
            sql.push_str(" ORDER BY v");
        }
        (sql, ordered)
    }

    fn star(&mut self) -> (String, bool) {
        self.join = false;
        let (table, columns): (&str, &[&str]) = if self.rng.one_in(2) {
            ("stores", &["region", "name", "opened_on"])
        } else {
            (
                "sales",
                &["note", "flag_text", "stamp_text", "score", "rate"],
            )
        };
        let mut sql = "SELECT *".to_string();
        if self.rng.one_in(2) {
            let n = 1 + self.rng.below(columns.len() - 1);
            let start = self.rng.below(columns.len() - n + 1);
            sql.push_str(&format!(
                " EXCLUDE ({})",
                columns[start..start + n].join(", ")
            ));
        }
        sql.push_str(&format!(" FROM {table}"));
        if self.rng.one_in(2) {
            let p = if table == "stores" {
                self.rng
                    .pick(&[
                        "region LIKE 'US%'",
                        "name = 'Boston'",
                        "id > 2",
                        "region IS NULL OR id IN (1, 2)",
                    ])
                    .to_string()
            } else {
                self.predicate(1)
            };
            sql.push_str(&format!(" WHERE {p}"));
        }
        let ordered = self.rng.one_in(2);
        if ordered {
            sql.push_str(" ORDER BY id");
            if self.rng.one_in(2) {
                sql.push_str(" LIMIT 3");
            }
        }
        (sql, ordered)
    }

    fn select_alias(&mut self) -> (String, bool) {
        self.join = false;
        let place = self.expr(Kind::Varchar, 1);
        let mut sql = format!("SELECT {place} AS place, COUNT(*) AS n FROM sales");
        sql.push_str(&format!(
            " WHERE place {} GROUP BY place",
            self.rng.pick(&[
                "LIKE 'B%'",
                "IS NULL OR place ILIKE '%o%'",
                "= 'Boston'",
                "LIKE '%a%'"
            ])
        ));
        let ordered = self.rng.one_in(2);
        if ordered {
            sql.push_str(" ORDER BY place");
        }
        (sql, ordered)
    }

    fn bi_date_bucket(&mut self, monday_weeks: bool) -> String {
        let column = *self.rng.pick(&["s.sold_on", "s.shipped_on"]);
        let mut units = vec![
            "'day'",
            "day",
            "'dd'",
            "\"day\"",
            "'quarter'",
            "\"quarter\"",
            "'q'",
            "'year'",
            "year",
            "'yyyy'",
            "'month'",
            "\"month\"",
        ];
        if monday_weeks {
            units.extend(["'week'", "week", "\"week\"", "'wk'", "'weeks'"]);
        }
        format!("date_trunc({}, {column})", self.rng.pick(&units))
    }

    fn bi_time_bucket(&mut self, monday_weeks: bool) -> String {
        let column = *self.rng.pick(&["s.sold_at", "s.shipped_at"]);
        let mut units = vec![
            "'hour'",
            "\"hour\"",
            "'hh'",
            "'day'",
            "\"day\"",
            "'quarter'",
            "'qtr'",
            "quarter",
            "'year'",
            "'y'",
        ];
        if monday_weeks {
            units.extend(["'week'", "\"WEEK\"", "'w'"]);
        }
        format!("DATE_TRUNC({}, {column})", self.rng.pick(&units))
    }

    fn bi_dimension(&mut self, monday_weeks: bool, joined: bool) -> String {
        match self.rng.below(if joined { 9 } else { 8 }) {
            0 | 1 => self.bi_date_bucket(monday_weeks),
            2 => (*self.rng.pick(&["s.sold_on", "s.shipped_on"])).into(),
            3 => (*self.rng.pick(&["s.city", "s.note"])).into(),
            4 => (*self.rng.pick(&["s.store_id", "s.qty"])).into(),
            5 => format!(
                "CASE s.city WHEN 'Boston' THEN 'East' WHEN {} THEN 'West' ELSE 'Other' END",
                self.rng.pick(&["'Austin'", "'São Paulo'", "''"])
            ),
            6 => format!(
                "CASE WHEN s.price > {} THEN 'Yes' ELSE 'No' END",
                self.rng.pick(&["10", "0", "100"])
            ),
            7 => "CASE WHEN s.qty > 2 THEN 'many' WHEN s.qty IS NULL THEN 'unknown' END".into(),
            _ => (*self.rng.pick(&["t.region", "t.name", "t.opened_on"])).into(),
        }
    }

    fn bi_measure(&mut self) -> String {
        match self.rng.below(7) {
            0 => "COUNT(*)".into(),
            1 => "SUM(s.price)".into(),
            2 => format!(
                "COUNT(DISTINCT {})",
                self.rng.pick(&["s.store_id", "s.qty", "s.id"])
            ),
            3 => format!("COUNT(DISTINCT {})", self.rng.pick(&["s.city", "s.note"])),
            4 => "COALESCE(SUM(s.price), 0)".into(),
            5 => "MAX(s.price)".into(),
            _ => "MIN(s.price)".into(),
        }
    }

    fn bi_filter(&mut self, joined: bool) -> Option<String> {
        let mut options = vec![
            "s.city IN ('Boston', 'Austin', 'x')",
            "s.city NOT IN ('New York', '')",
            "s.note IN ('gift wrap', '  padded  ') OR s.note IS NULL",
            "s.city IN ('São Paulo') OR s.price > 10",
            "s.sold_on IS NULL OR s.city IN ('Boston', 'New York')",
        ];
        if joined {
            options.extend([
                "t.region IN ('US-East', 'EMEA')",
                "t.region NOT IN ('LATAM') OR t.region IS NULL",
                "t.id IS NULL OR t.name IN ('Boston', 'Zürich')",
            ]);
        }
        (!self.rng.one_in(3)).then(|| self.rng.pick(&options).to_string())
    }

    fn bi_from(&mut self) -> (&'static str, bool) {
        match self.rng.below(3) {
            0 => (
                " FROM sales s LEFT JOIN stores t ON s.store_id = t.id",
                true,
            ),
            1 => (
                " FROM sales s LEFT OUTER JOIN stores t ON t.id = s.store_id",
                true,
            ),
            _ => (" FROM sales s", false),
        }
    }

    fn bi_end(&mut self, sql: &mut String) {
        match self.rng.below(4) {
            0 => sql.push_str(" LIMIT 25001"),
            1 => sql.push_str(&format!(
                " FETCH {} {} {} ONLY",
                self.rng.pick(&["NEXT", "FIRST"]),
                self.rng.pick(&["500", "100", "12"]),
                self.rng.pick(&["ROWS", "ROW"])
            )),
            _ => {}
        }
    }

    fn bi_grouped(&mut self, monday_weeks: bool) -> (String, bool) {
        let (from, joined) = self.bi_from();
        let dimension = self.bi_dimension(monday_weeks, joined);
        let measures: Vec<String> = (0..1 + self.rng.below(3))
            .map(|_| self.bi_measure())
            .collect();
        let mut inner = format!("SELECT {dimension} AS d");
        for (i, m) in measures.iter().enumerate() {
            inner.push_str(&format!(", {m} AS m{i}"));
        }
        inner.push_str(from);
        if let Some(f) = self.bi_filter(joined) {
            inner.push_str(&format!(" WHERE {f}"));
        }
        inner.push_str(
            self.rng
                .pick(&[" GROUP BY 1", " GROUP BY d", " GROUP BY ALL"]),
        );
        let (order, ordered) = match self.rng.below(4) {
            0 => (" ORDER BY d", true),
            1 => (" ORDER BY 1 DESC", true),
            2 => (" ORDER BY m0 DESC, d", true),
            _ => ("", false),
        };
        let mut sql = match self.rng.below(4) {
            0 => format!("WITH Q1 AS ({inner}) SELECT * FROM Q1{order}"),
            1 => format!(
                "SELECT \"source\".d AS d, \"source\".m0 AS m0 FROM ({inner}) AS \"source\"{order}"
            ),
            _ => format!("{inner}{order}"),
        };
        if ordered {
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_chained(&mut self, monday_weeks: bool) -> (String, bool) {
        let (from, joined) = self.bi_from();
        let dimension = self.bi_dimension(monday_weeks, joined);
        let mut base = format!("SELECT {dimension} AS d, s.price AS p, s.store_id AS k{from}");
        if let Some(f) = self.bi_filter(joined) {
            base.push_str(&format!(" WHERE {f}"));
        }
        let measure = *self.rng.pick(&[
            "SUM(p)",
            "COUNT(*)",
            "COUNT(DISTINCT k)",
            "COALESCE(SUM(p), 0)",
        ]);
        let shape = self.rng.below(2);
        let mut sql = if shape == 0 {
            format!(
                "WITH base AS ({base}), q2 AS (SELECT d, {measure} AS m FROM base GROUP BY d) SELECT d, m FROM q2"
            )
        } else {
            format!("SELECT x.d, {measure} AS m FROM (SELECT * FROM ({base}) y) x GROUP BY x.d")
        };
        let ordered = !self.rng.one_in(3);
        if ordered {
            sql.push_str(if shape == 0 {
                " ORDER BY d"
            } else {
                " ORDER BY x.d"
            });
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_rows(&mut self, monday_weeks: bool) -> (String, bool) {
        let (from, joined) = self.bi_from();
        let mut items = vec!["s.id".to_string()];
        for _ in 0..1 + self.rng.below(3) {
            items.push(match self.rng.below(3) {
                0 => self.bi_time_bucket(monday_weeks),
                1 => self.bi_date_bucket(monday_weeks),
                _ => self.bi_dimension(monday_weeks, joined),
            });
        }
        let items: Vec<String> = items
            .iter()
            .enumerate()
            .map(|(i, e)| format!("{e} AS c{i}"))
            .collect();
        let mut sql = format!("SELECT {}{from}", items.join(", "));
        if let Some(f) = self.bi_filter(joined) {
            sql.push_str(&format!(" WHERE {f}"));
        }
        let ordered = !self.rng.one_in(4);
        if ordered {
            sql.push_str(" ORDER BY s.id");
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_statement(&mut self, monday_weeks: bool) -> (String, bool) {
        match self.rng.below(4) {
            0 | 1 => self.bi_grouped(monday_weeks),
            2 => self.bi_chained(monday_weeks),
            _ => self.bi_rows(monday_weeks),
        }
    }

    fn bi_filter_predicate(&mut self) -> String {
        (*self.rng.pick(&[
            "s.qty > 0 AND s.city <> 'Boston'",
            "s.store_id <= 1 AND s.price IS NOT NULL",
            "s.sold_on BETWEEN '2024-01-01' AND '2024-02-29'",
            "s.sold_on NOT BETWEEN '2023-12-31' AND '2024-01-31' OR s.sold_on IS NULL",
            "UPPER(s.city) = 'BOSTON' OR LOWER(s.note) LIKE '%wrap%'",
            "s.city <> 'New York' AND s.qty <= 2 AND s.price > 0",
            "(s.qty <= 2 AND s.store_id <= 1) OR s.note IS NULL",
            "LOWER(s.city) LIKE '%o%' AND s.id <= 4",
            "CAST(s.sold_at AS TIMESTAMP_NTZ) >= '2024-01-15' AND CAST(s.sold_at AS TIMESTAMP_NTZ) < '2024-02-01'",
            "CAST(s.shipped_at AS TIMESTAMP_NTZ) > CAST(s.sold_at AS TIMESTAMP_NTZ) OR CAST(s.sold_at AS TIMESTAMP_NTZ) <= '2024-01-31 23:59:59.999999'",
            "CAST(s.sold_at AS TIMESTAMP_NTZ) <> CAST(s.shipped_at AS TIMESTAMP_NTZ) AND CAST(s.sold_at AS TIMESTAMP_NTZ) BETWEEN '2024-01-01' AND '2024-01-31 23:59:59.999999'",
            "CAST(s.sold_at AS TIMESTAMP_NTZ) = CAST(s.shipped_at AS TIMESTAMP_NTZ) OR s.sold_at IS NULL",
        ]))
        .into()
    }

    fn bi_filters_dimension(&mut self) -> String {
        (*self.rng.pick(&[
            "s.city",
            "UPPER(s.city)",
            "LOWER(s.note)",
            "s.sold_on",
            "s.sold_at",
            "DATE_TRUNC('month', s.sold_at)",
            "CAST(s.sold_at AS TIMESTAMP_NTZ)",
            "DATE_TRUNC('day', CAST(s.shipped_on AS TIMESTAMP_NTZ))",
            "FLOOR(s.price / 50.0) * 50.0",
            "CASE WHEN s.price > 10 THEN 1 ELSE 0 END",
            "IFF(s.qty > 2, 'many', 'few')",
        ]))
        .into()
    }

    fn bi_filters_measure(&mut self, dimension: &str) -> String {
        let guarded = ["/", "UPPER", "LOWER"]
            .iter()
            .any(|g| dimension.contains(g));
        match self.rng.below(8) {
            5 if guarded => "COUNT(*)".into(),
            0 => "SUM(s.price) / SUM(SUM(s.price)) OVER ()".into(),
            1 => "ZEROIFNULL(SUM(s.price))".into(),
            2 => "IFF(SUM(s.price) > 100, 'large', 'small')".into(),
            3 => (*self.rng.pick(&["MIN(s.sold_on)", "MAX(s.shipped_on)"])).into(),
            4 => "COUNT(*)".into(),
            5 => format!(
                "SUM(SUM(s.price)) OVER (ORDER BY {dimension}{} {})",
                self.rng.pick(&["", " ASC", " DESC"]),
                self.rng.pick(&[
                    "ROWS UNBOUNDED PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                ])
            ),
            6 => "MIN(COUNT(*)) OVER ()".into(),
            _ => "SUM(s.price)".into(),
        }
    }

    fn bi_filters_grouped(&mut self) -> (String, bool) {
        let dimension = self.bi_filters_dimension();
        let measures: Vec<String> = (0..1 + self.rng.below(2))
            .map(|_| self.bi_filters_measure(&dimension))
            .collect();
        let mut sql = format!("SELECT {dimension} AS d");
        for (i, m) in measures.iter().enumerate() {
            sql.push_str(&format!(", {m} AS m{i}"));
        }
        sql.push_str(" FROM sales s");
        if !self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.bi_filter_predicate()));
        }
        sql.push_str(&format!(" GROUP BY {dimension}"));
        let ordered = !self.rng.one_in(4);
        if ordered {
            sql.push_str(self.rng.pick(&[" ORDER BY d", " ORDER BY 1 DESC"]));
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_filters_rows(&mut self) -> (String, bool) {
        let items: Vec<&str> = (0..1 + self.rng.below(3))
            .map(|_| {
                *self.rng.pick(&[
                    "CASE WHEN s.price > 10 THEN 1 ELSE 0 END",
                    "MIN(s.qty) OVER (PARTITION BY s.city)",
                    "MIN(s.store_id) OVER (PARTITION BY s.sold_on)",
                    "UPPER(s.city)",
                    "LOWER(s.note)",
                    "IFF(s.qty > 2, 'many', 'few')",
                    "ZEROIFNULL(s.price)",
                    "FLOOR(s.price / 50.0) * 50.0",
                    "TO_CHAR(s.sold_at, 'YYYY-MM')",
                    "CAST(s.sold_at AS TIMESTAMP_NTZ)",
                    "s.price / 4.25",
                    "(s.qty <= 2 AND s.price > 0)",
                ])
            })
            .collect();
        let items: Vec<String> = items
            .iter()
            .enumerate()
            .map(|(i, e)| format!("{e} AS c{i}"))
            .collect();
        let mut sql = format!("SELECT s.id, {} FROM sales s", items.join(", "));
        if !self.rng.one_in(3) {
            sql.push_str(&format!(" WHERE {}", self.bi_filter_predicate()));
        }
        let ordered = !self.rng.one_in(4);
        if ordered {
            sql.push_str(" ORDER BY s.id");
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_filters_union(&mut self) -> (String, bool) {
        let (a, b) = (self.bi_filter_predicate(), self.bi_filter_predicate());
        let mut sql = format!(
            "SELECT 'first' AS segment, SUM(s.price) AS revenue FROM sales s WHERE {a} UNION ALL SELECT 'second', SUM(s.price) FROM sales s WHERE {b}"
        );
        let ordered = !self.rng.one_in(3);
        if ordered {
            sql.push_str(" ORDER BY segment");
        }
        (sql, ordered)
    }

    fn bi_filters_grouping_sets(&mut self) -> (String, bool) {
        let sets = *self.rng.pick(&[
            "ROLLUP (s.city, s.note)",
            "GROUPING SETS ((s.city, s.note), (s.city), ())",
            "GROUPING SETS ((s.city), (s.note))",
        ]);
        let mut sql = String::from(
            "SELECT s.city AS a, s.note AS b, SUM(s.price) AS m, GROUPING(s.city, s.note) AS g FROM sales s",
        );
        if self.rng.one_in(2) {
            sql.push_str(&format!(" WHERE {}", self.bi_filter_predicate()));
        }
        sql.push_str(&format!(" GROUP BY {sets}"));
        let ordered = !self.rng.one_in(3);
        if ordered {
            sql.push_str(" ORDER BY 4, 1, 2");
            if self.rng.one_in(2) {
                sql.push_str(" LIMIT 25001");
            }
        }
        (sql, ordered)
    }

    fn bi_filters_month_label(&mut self) -> (String, bool) {
        let column = *self.rng.pick(&["s.sold_at", "s.shipped_at"]);
        let mut sql = format!(
            "SELECT TO_CHAR(DATE_TRUNC('month', {column}), 'YYYY-MM') AS m, COUNT(*) AS n FROM sales s"
        );
        if self.rng.one_in(2) {
            sql.push_str(&format!(" WHERE {}", self.bi_filter_predicate()));
        }
        sql.push_str(&format!(" GROUP BY DATE_TRUNC('month', {column})"));
        let ordered = !self.rng.one_in(4);
        if ordered {
            sql.push_str(" ORDER BY 1 DESC");
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_filters_moving_average(&mut self) -> (String, bool) {
        let dimension = self.bi_filters_dimension();
        let mut inner = format!("SELECT {dimension} AS d, SUM(s.price) AS m FROM sales s");
        if self.rng.one_in(2) {
            inner.push_str(&format!(" WHERE {}", self.bi_filter_predicate()));
        }
        inner.push_str(self.rng.pick(&[" GROUP BY 1", " GROUP BY d"]));
        let frame = *self.rng.pick(&[
            "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
            "ROWS UNBOUNDED PRECEDING",
            "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
        ]);
        let window = *self.rng.pick(&["AVG(m)", "SUM(m)"]);
        let mut sql = if self.rng.one_in(2) {
            format!(
                "WITH q1 AS ({inner}) SELECT d, m, {window} OVER (ORDER BY d {frame}) AS w FROM q1"
            )
        } else {
            format!("SELECT x.d, {window} OVER (ORDER BY x.d DESC {frame}) AS w FROM ({inner}) x")
        };
        let ordered = !self.rng.one_in(4);
        if ordered {
            sql.push_str(" ORDER BY 1 DESC");
            self.bi_end(&mut sql);
        }
        (sql, ordered)
    }

    fn bi_filters_statement(&mut self) -> (String, bool) {
        match self.rng.below(9) {
            0..=2 => self.bi_filters_grouped(),
            3 | 4 => self.bi_filters_rows(),
            5 => self.bi_filters_union(),
            6 => self.bi_filters_grouping_sets(),
            7 => self.bi_filters_moving_average(),
            _ => self.bi_filters_month_label(),
        }
    }

    fn bi_dates_statement(&mut self, ignore_case: bool) -> (String, bool) {
        let back = *self.rng.pick(&["3650", "3000", "2500"]);
        match self.rng.below(7) {
            4 if ignore_case => self.bi_dates_statement(ignore_case),
            0 => (
                format!(
                    "SELECT s.city AS d, COUNT(*) AS n FROM sales s WHERE s.sold_on >= DATEADD(day, -{back}, CURRENT_DATE()) AND s.sold_on < CURRENT_DATE() GROUP BY s.city"
                ),
                false,
            ),
            1 => (
                format!(
                    "SELECT s.city AS d, COUNT(*) AS n FROM sales s WHERE s.sold_at >= DATEADD('day', -{back}, DATE_TRUNC('month', CURRENT_TIMESTAMP())) AND s.sold_at < DATEADD('day', 30, DATE_TRUNC('day', CURRENT_TIMESTAMP())) GROUP BY 1 ORDER BY 2 DESC, 1"
                ),
                true,
            ),
            2 => (
                format!(
                    "SELECT DATE_TRUNC('day', CAST(s.sold_on AS TIMESTAMP_NTZ)) AS d, COUNT(*) AS n FROM sales s WHERE s.sold_on >= DATE_TRUNC('day', CAST(DATEADD(day, -{back}, CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_NTZ)) AS TIMESTAMP_NTZ)) AND s.sold_on < DATE_TRUNC('day', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_NTZ)) GROUP BY 1 ORDER BY 1 DESC"
                ),
                true,
            ),
            3 => {
                let zone = *self.rng.pick(&[
                    "America/Los_Angeles",
                    "America/New_York",
                    "Europe/London",
                    "Asia/Tokyo",
                    "Australia/Sydney",
                    "UTC",
                ]);
                (
                    format!(
                        "SELECT s.id, CONVERT_TIMEZONE('UTC', '{zone}', s.sold_at) AS local_at, DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', '{zone}', CAST(s.shipped_at AS TIMESTAMP_NTZ))) AS local_day FROM sales s WHERE s.shipped_on >= s.sold_at"
                    ),
                    false,
                )
            }
            4 => {
                let (agg, measure) = *self.rng.pick(&[
                    ("SUM", "price"),
                    ("MIN", "price"),
                    ("MAX", "price"),
                    ("AVG", "price"),
                    ("COUNT", "qty"),
                ]);
                let values = *self.rng.pick(&[
                    "'Boston', 'New York'",
                    "'Austin ', 'Boston', 'Nowhere'",
                    "'São Paulo'",
                ]);
                (
                    format!(
                        "SELECT * FROM (SELECT s.city, s.store_id, s.{measure} FROM sales s) PIVOT ({agg}({measure}) FOR city IN ({values})) AS p ORDER BY store_id"
                    ),
                    true,
                )
            }
            5 => (
                "SELECT s.city AS d, COUNT(s.qty) AS n, SUM(CASE WHEN s.qty > 0 THEN s.price END) AS total FROM sales s GROUP BY s.city".into(),
                false,
            ),
            _ => {
                let key = *self.rng.pick(&[
                    "s.price DESC, s.id",
                    "s.sold_at DESC, s.id",
                    "s.id",
                    "s.sold_on, s.id DESC",
                ]);
                let cut = *self.rng.pick(&["<= 1", "<= 2", "= 1", "> 1", "< 3"]);
                (
                    format!(
                        "SELECT s.store_id, s.id FROM sales s QUALIFY ROW_NUMBER() OVER (PARTITION BY s.store_id ORDER BY {key}) {cut}"
                    ),
                    false,
                )
            }
        }
    }

    fn statement(&mut self) -> (String, bool) {
        match self.rng.below(20) {
            0..=6 => self.projection(),
            7..=10 => self.grouped(),
            11..=13 => self.windowed(),
            14..=15 => self.set_operation(),
            16..=17 => self.star(),
            _ => self.select_alias(),
        }
    }
}
