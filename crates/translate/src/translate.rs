use std::collections::BTreeSet;
use std::fmt;
use std::ops::ControlFlow;

use sqlparser::ast::{
    self, BinaryOperator, CastKind, DuplicateTreatment, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator, ObjectNamePart, OrderByKind,
    OrderBySort, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier,
    Statement, TableFactor, UnaryOperator, Value, Visit, Visitor, WildcardAdditionalOptions,
    WindowFrameBound, WindowFrameUnits, WindowType,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};
use superheavy_core::{Ident, TableRef};

use crate::catalog::{Catalog, Lookup, NullOrdering, Session, TableDef, ViewDef};
use crate::types::{Arith, INTEGER, SqlType, number_result};

/// One column of one mirrored table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ColumnRef {
    pub table: TableRef,
    pub column: Ident,
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for part in &self.table.path {
            write!(f, "{}.", part.0)?;
        }
        f.write_str(&self.column.0)
    }
}

/// Every base-table column a statement reads, in any clause, after view and \`*\` expansion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnSet {
    Complete(BTreeSet<ColumnRef>),
    /// Part of the statement could not be resolved, so it may read columns beyond these.
    Incomplete(BTreeSet<ColumnRef>),
}

impl ColumnSet {
    pub fn known(&self) -> &BTreeSet<ColumnRef> {
        match self {
            ColumnSet::Complete(columns) | ColumnSet::Incomplete(columns) => columns,
        }
    }
}

/// A construct in its binding context, such as \`op:/(NUMBER(*,0),NUMBER(*,2))\`. The allowlist
/// is a set of these.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Construct(pub String);

impl fmt::Display for Construct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The start of a DuckDB error a translation raises when the data it reads has no answer
/// DuckDB can give as Snowflake does; the router answers such a statement from Snowflake.
pub const UNANSWERABLE: &str = "superheavy: no DuckDB answer";

/// Part of the DuckDB error a translation raises when its outermost LIMIT, FETCH or TOP would
/// cut through rows that tie on every ORDER BY key, so Snowflake may return any of them.
pub const LIMIT_THROUGH_TIES: &str = "LIMIT cuts through tied rows";

/// The token ending the DuckDB error a translation raises when a text value it casts to DATE or
/// TIMESTAMP_NTZ is not in the ISO form that DuckDB and Snowflake read the same way.
pub const TEXT_NOT_ISO: &str = "[superheavy:temporal_text]";

/// Whether an engine error is the one a translation raises for text that is not in ISO form.
// DuckDB: error() raises an Invalid Input Error whose whole message is the text it was given,
// while errors that quote a data value carry more text around it.
pub fn text_not_iso(error: &str) -> bool {
    error == format!("Invalid Input Error: {UNANSWERABLE}: {TEXT_NOT_ISO}")
}

const LIMIT_MAX: i64 = 1 << 62;

const CUT_COLUMN: &str = "__superheavy_cut_";

/// Why a statement cannot be answered from the mirror.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Refusal {
    /// The translator has no translation for a construct, or never serves it.
    Unsupported(String),
    /// The statement reads a column a masking or projection policy protects.
    PolicyColumn(ColumnRef),
    /// The translator can translate the construct, but no differential evidence has admitted
    /// it to the allowlist.
    NotAllowlisted(Construct),
}

impl Refusal {
    /// The reason class a router reports: \`unsupported\`, \`policy:column\` or
    /// \`not-allowlisted\`.
    pub fn code(&self) -> &'static str {
        match self {
            Refusal::Unsupported(_) => "unsupported",
            Refusal::PolicyColumn(_) => "policy:column",
            Refusal::NotAllowlisted(_) => "not-allowlisted",
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refusal::Unsupported(what) => write!(f, "unsupported:{what}"),
            Refusal::PolicyColumn(column) => write!(f, "policy:column:{column}"),
            Refusal::NotAllowlisted(construct) => write!(f, "not-allowlisted:{construct}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputColumn {
    /// Snowflake's name for the column, when the translator knows it.
    pub name: Option<Ident>,
    /// \`None\` for a column that is NULL in every row by construction.
    pub ty: Option<SqlType>,
}

/// A DuckDB translation of a statement that has not yet been checked against the allowlist.
#[derive(Clone, Debug)]
pub struct Candidate {
    pub(crate) sql: String,
    pub(crate) probe: Option<Probe>,
    pub(crate) constructs: BTreeSet<Construct>,
    pub(crate) output: Vec<OutputColumn>,
}

struct Cut {
    at: usize,
    keys: String,
    top: Option<TopCut>,
}

struct TopCut {
    list_end: usize,
    columns: Vec<String>,
    names: Vec<String>,
    keys: String,
}

#[derive(Clone, Debug)]
pub(crate) struct Probe {
    pub(crate) sql: String,
    pub(crate) row_limit: u64,
}

impl Candidate {
    /// The DuckDB statement. It is unproven until every construct is allowlisted, so only a
    /// differential test may run it; serving goes through [crate::Allowlist::admit].
    pub fn unproven_sql(&self) -> &str {
        &self.sql
    }

    pub fn constructs(&self) -> &BTreeSet<Construct> {
        &self.constructs
    }

    pub fn output(&self) -> &[OutputColumn] {
        &self.output
    }
}

#[derive(Clone, Debug)]
pub struct Translation {
    pub columns: ColumnSet,
    pub outcome: Result<Candidate, Vec<Refusal>>,
}

/// Parses \`sql\` as Snowflake SQL, binds every name against \`catalog\` in \`session\`, and
/// translates it to DuckDB SQL. The column set is computed even when translation is refused.
pub fn translate(sql: &str, session: &Session, catalog: &dyn Catalog) -> Translation {
    let refused = |what: &str| Translation {
        columns: ColumnSet::Incomplete(BTreeSet::new()),
        outcome: Err(vec![Refusal::Unsupported(what.into())]),
    };
    if !escapes_agree(sql) {
        return refused("string escape");
    }
    let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, sql) else {
        return refused("parse");
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return refused("statement");
    };
    let mut binder = Binder::new(session, catalog);
    let bound = binder.query(query, Naming::Output);
    let columns = if binder.complete {
        ColumnSet::Complete(binder.columns)
    } else {
        ColumnSet::Incomplete(binder.columns)
    };
    let mut refusals: Vec<Refusal> = binder
        .unsupported
        .into_iter()
        .map(Refusal::Unsupported)
        .collect();
    refusals.extend(binder.protected.into_iter().map(Refusal::PolicyColumn));
    if bound
        .cols
        .iter()
        .any(|c| matches!(c.ty, Ty::WallClock | Ty::DayBucket))
    {
        refusals.push(Refusal::Unsupported(
            "a CURRENT_TIMESTAMP day bucket in the result".into(),
        ));
    }
    let outcome = if refusals.is_empty() {
        Ok(Candidate {
            sql: bound.sql,
            probe: binder.probe,
            constructs: binder.constructs.into_iter().map(Construct).collect(),
            output: bound
                .cols
                .into_iter()
                .map(|c| OutputColumn {
                    name: c.name,
                    ty: match c.ty {
                        Ty::Of(ty) => Some(ty),
                        Ty::Null | Ty::WallClock | Ty::DayBucket | Ty::Refused => None,
                    },
                })
                .collect(),
        })
    } else {
        Err(refusals)
    };
    Translation { columns, outcome }
}

impl<'a> Binder<'a> {
    fn new(session: &'a Session, catalog: &'a dyn Catalog) -> Binder<'a> {
        Binder {
            catalog,
            session,
            ctx: Ctx {
                database: session.database.clone(),
                search_path: session.search_path.clone(),
                ..Ctx::default()
            },
            columns: BTreeSet::new(),
            protected: BTreeSet::new(),
            complete: true,
            quiet: false,
            unsupported: BTreeSet::new(),
            constructs: BTreeSet::new(),
            next: 0,
            views: Vec::new(),
            query_depth: 0,
            probe: None,
            day_bucket: 0,
            guards: 0,
            nesting: Nesting::default(),
            deepest: None,
            aggregating: Vec::new(),
            window_definition: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ty {
    Null,
    Of(SqlType),
    WallClock,
    DayBucket,
    Refused,
}

impl Ty {
    fn compared_as(self) -> Ty {
        match self {
            Ty::DayBucket => Ty::Of(SqlType::TimestampNtz { precision: 9 }),
            other => other,
        }
    }
}

#[derive(Clone, Debug)]
struct E {
    sql: String,
    ty: Ty,
    guarded: bool,
    nesting: Nesting,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Nesting {
    repeats: u8,
    unshared: u8,
    null_tests: u8,
    subquery: bool,
    columns: bool,
}

impl Nesting {
    fn max(self, other: Nesting) -> Nesting {
        Nesting {
            repeats: self.repeats.max(other.repeats),
            unshared: self.unshared.max(other.unshared),
            null_tests: self.null_tests.max(other.null_tests),
            subquery: self.subquery || other.subquery,
            columns: self.columns || other.columns,
        }
    }

    fn repeated(self) -> Nesting {
        Nesting {
            repeats: self.repeats.saturating_add(1),
            ..self
        }
    }
}

impl E {
    fn refused() -> E {
        E {
            guarded: false,
            nesting: Nesting::default(),
            sql: "NULL".into(),
            ty: Ty::Refused,
        }
    }
}

#[derive(Clone, Debug)]
struct OutCol {
    name: Option<Ident>,
    ty: Ty,
    key: bool,
}

struct Bound {
    sql: String,
    cols: Vec<OutCol>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Naming {
    Output,
    Positional,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Clause {
    Projection,
    Filter,
    Grouped,
    Order,
    Other,
}

#[derive(Clone, Debug)]
struct RelCol {
    key: bool,
    name: Option<Ident>,
    ty: Ty,
    bad_type: Option<String>,
    sql: String,
    base: Option<ColumnRef>,
    protected: bool,
    collation: Option<String>,
}

#[derive(Clone, Debug)]
struct Rel {
    sql: String,
    alias: Ident,
    path: Option<[Ident; 3]>,
    cols: Vec<RelCol>,
}

#[derive(Clone, Debug)]
struct UsingCol {
    name: Ident,
    start: usize,
    end: usize,
    e: E,
}

#[derive(Default)]
struct Frame {
    rels: Vec<Rel>,
    using: Vec<UsingCol>,
    aliases: Vec<(Ident, E, usize)>,
    clause: Option<Clause>,
    row_frames: Vec<(String, Vec<String>)>,
    aggregated: bool,
    windows: usize,
    windowed_items: BTreeSet<usize>,
    ungrouped: bool,
}

struct CteDef {
    name: Ident,
    sql: String,
    cols: Vec<OutCol>,
}

#[derive(Default)]
struct Ctx {
    frames: Vec<Frame>,
    ctes: Vec<Vec<CteDef>>,
    defining: Vec<Ident>,
    database: Option<Ident>,
    search_path: Vec<[Ident; 2]>,
}

#[derive(Clone, Copy, Default)]
struct Call<'a> {
    part: Option<&'a str>,
    star: bool,
    distinct: bool,
    over: Option<&'a str>,
}

enum Hit {
    Col(usize, usize),
    Using(usize),
}

struct Binder<'a> {
    catalog: &'a dyn Catalog,
    session: &'a Session,
    ctx: Ctx,
    columns: BTreeSet<ColumnRef>,
    protected: BTreeSet<ColumnRef>,
    complete: bool,
    quiet: bool,
    unsupported: BTreeSet<String>,
    constructs: BTreeSet<String>,
    next: usize,
    views: Vec<TableRef>,
    query_depth: usize,
    probe: Option<Probe>,
    day_bucket: usize,
    guards: usize,
    nesting: Nesting,
    deepest: Option<usize>,
    aggregating: Vec<usize>,
    window_definition: usize,
}

/// IANA time zones whose offsets and daylight-saving rules have not changed since 2008, so
/// Snowflake's and DuckDB's time zone data agree on them, and whose daylight-saving changes
/// never fall at a local midnight.
pub const STABLE_TIME_ZONES: &[&str] = &[
    "UTC",
    "America/Los_Angeles",
    "America/Denver",
    "America/Phoenix",
    "America/Chicago",
    "America/New_York",
    "Europe/London",
    "Europe/Berlin",
    "Europe/Paris",
    "Asia/Tokyo",
    "Asia/Singapore",
    "Asia/Kolkata",
    "Australia/Sydney",
];

const MAX_VIEW_DEPTH: usize = 16;
const RUNTIME_ERRORS: [&str; 2] = ["Division by zero", "Boolean value is not recognized"];
const MAX_DIVISION_OPERAND: usize = 4096;
const MAX_INLINE_REPEATS: u8 = 2;
const MAX_UNSHARED: u8 = 2;
const MAX_NULL_TESTS: u8 = 2;
const TIES_PICKING: [&str; 8] = [
    "ROW_NUMBER",
    "FIRST_VALUE",
    "LAST_VALUE",
    "NTH_VALUE",
    "LAG",
    "LEAD",
    "NTILE",
    "ANY_VALUE",
];

fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

// Snowflake: decodes `\ooo`, `\xhh` and `\uhhhh` and drops the backslash of any other unknown escape
// (https://docs.snowflake.com/en/sql-reference/data-types-text#escape-sequences-in-single-quoted-string-constants);
// the parser follows other dialects for some of these.
fn escapes_agree(sql: &str) -> bool {
    let dialect = SnowflakeDialect {};
    let tokens = |unescape: bool| {
        Tokenizer::new(&dialect, sql)
            .with_unescape(unescape)
            .tokenize()
            .ok()
    };
    let (Some(raw), Some(parsed)) = (tokens(false), tokens(true)) else {
        return true;
    };
    if raw.len() != parsed.len() {
        return false;
    }
    raw.iter().zip(&parsed).all(|pair| match pair {
        (Token::SingleQuotedString(raw), Token::SingleQuotedString(parsed)) => {
            snowflake_unescape(raw).as_deref() == Some(parsed.as_str())
        }
        (Token::SingleQuotedString(_), _) | (_, Token::SingleQuotedString(_)) => false,
        _ => true,
    })
}

fn snowflake_unescape(raw: &str) -> Option<String> {
    let mut out = String::new();
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.push(match chars.next()? {
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0'..='9' | 'x' | 'X' | 'u' | 'U' | 'Z' | '%' | '_' => return None,
                other => other,
            }),
            '\'' => {
                if chars.next() != Some('\'') {
                    return None;
                }
                out.push('\'');
            }
            other => out.push(other),
        }
    }
    Some(out)
}

fn ntz_value_fits(ty: SqlType, text: Option<&str>) -> bool {
    let SqlType::TimestampNtz { precision } = ty else {
        return true;
    };
    match text {
        _ if precision < 6 => false,
        Some(text) => text.split('.').skip(1).all(|digits| {
            digits
                .bytes()
                .take_while(u8::is_ascii_digit)
                .skip(6)
                .all(|b| b == b'0')
        }),
        None => precision == 6,
    }
}

// Snowflake: a string position of 0 means the first character, as 1 does
// (https://docs.snowflake.com/en/sql-reference/functions/substr,
// https://docs.snowflake.com/en/sql-reference/functions/split_part).
fn one_based(position: &str) -> String {
    format!("CASE WHEN {position} = 0 THEN 1 ELSE {position} END")
}

fn iso_temporal(text: &str, target: SqlType, fraction: usize) -> bool {
    let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
    let (date, time) = match text.split_once(' ') {
        Some((d, t)) => (d, Some(t)),
        None => (text, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    let [y, m, d] = parts.as_slice() else {
        return false;
    };
    if !(digits(y, 4) && digits(m, 2) && digits(d, 2)) {
        return false;
    }
    let (y, m, d): (u32, u32, u32) = (
        y.parse().unwrap_or(0),
        m.parse().unwrap_or(0),
        d.parse().unwrap_or(0),
    );
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    if y == 0 || d == 0 || d > days {
        return false;
    }
    match time {
        None => true,
        Some(_) if target == SqlType::Date => false,
        Some(time) => {
            let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
            let parts: Vec<&str> = hms.split(':').collect();
            let [h, mi, sec] = parts.as_slice() else {
                return false;
            };
            digits(h, 2)
                && digits(mi, 2)
                && digits(sec, 2)
                && h.parse::<u32>().is_ok_and(|h| h < 24)
                && mi.parse::<u32>().is_ok_and(|m| m < 60)
                && sec.parse::<u32>().is_ok_and(|s| s < 60)
                && frac.len() <= fraction
                && frac.bytes().all(|b| b.is_ascii_digit())
                && !time.ends_with('.')
        }
    }
}

// DuckDB: CAST from text also reads 'infinity', 'epoch', '24:00:00', 'BC', offsets and zone names,
// which Snowflake reads differently or not at all, so only the forms iso_temporal admits for
// literals are cast and any other value raises an error that sends the statement to Snowflake.
fn iso_text_cast(v: &str, to: SqlType) -> String {
    let year = "(000[1-9]|00[1-9][0-9]|0[1-9][0-9]{2}|[1-9][0-9]{3})";
    let pattern = match to {
        SqlType::Date => format!("{year}-[0-9]{{2}}-[0-9]{{2}}"),
        _ => format!(
            "{year}-[0-9]{{2}}-[0-9]{{2}}( ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{{1,6}}0{{0,3}})?)?"
        ),
    };
    let ty = to.duckdb().expect("DATE and NTZ map");
    format!(
        "CASE WHEN {v} IS NULL THEN NULL WHEN regexp_full_match({v}, '{pattern}') THEN coalesce(TRY_CAST({v} AS {ty}), error('{UNANSWERABLE}: {TEXT_NOT_ISO}')) ELSE error('{UNANSWERABLE}: {TEXT_NOT_ISO}') END"
    )
}

fn string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn ten_to(power: u8) -> String {
    format!("1{}", "0".repeat(power as usize))
}

fn ty_class(ty: Ty) -> String {
    match ty {
        Ty::Of(ty) => ty.class(),
        Ty::WallClock | Ty::DayBucket => SqlType::TimestampNtz { precision: 9 }.class(),
        Ty::Null | Ty::Refused => "NULL".into(),
    }
}

fn number(ty: Ty) -> Option<(u8, u8)> {
    match ty {
        Ty::Of(SqlType::Number { precision, scale }) => Some((precision, scale)),
        _ => None,
    }
}

fn comparable(a: Ty, b: Ty) -> bool {
    match (a.compared_as(), b.compared_as()) {
        (Ty::Null, _) | (_, Ty::Null) => true,
        (Ty::Of(a), Ty::Of(b)) => {
            let numeric = |t: SqlType| matches!(t, SqlType::Number { .. } | SqlType::Float);
            (numeric(a) && numeric(b)) || std::mem::discriminant(&a) == std::mem::discriminant(&b)
        }
        _ => false,
    }
}

fn unify(a: Ty, b: Ty) -> Option<Ty> {
    match (a, b) {
        (Ty::Null, other) | (other, Ty::Null) => Some(other),
        (Ty::Of(x), Ty::Of(y)) if x == y => Some(a),
        (Ty::Of(SqlType::Number { .. }), Ty::Of(SqlType::Number { .. })) => {
            let ((p1, s1), (p2, s2)) = (number(a)?, number(b)?);
            let scale = s1.max(s2);
            let lead = (p1 - s1).max(p2 - s2);
            Some(Ty::Of(SqlType::Number {
                precision: (lead + scale).min(38),
                scale,
            }))
        }
        (Ty::Of(SqlType::Number { .. } | SqlType::Float), Ty::Of(SqlType::Float))
        | (Ty::Of(SqlType::Float), Ty::Of(SqlType::Number { .. })) => Some(Ty::Of(SqlType::Float)),
        (
            Ty::Of(SqlType::TimestampNtz { precision: p1 }),
            Ty::Of(SqlType::TimestampNtz { precision: p2 }),
        ) => Some(Ty::Of(SqlType::TimestampNtz {
            precision: p1.max(p2),
        })),
        _ => None,
    }
}

// Snowflake: date and time part names, from
// https://docs.snowflake.com/en/sql-reference/functions-date-time#supported-date-and-time-parts
fn date_trunc_part(name: &str) -> Option<&'static str> {
    Some(match name {
        "year" | "y" | "yy" | "yyy" | "yyyy" | "yr" | "years" | "yrs" => "year",
        "quarter" | "q" | "qtr" | "qtrs" | "quarters" => "quarter",
        "month" | "mm" | "mon" | "mons" | "months" => "month",
        "week" | "w" | "wk" | "weeks" => "week",
        "day" | "d" | "dd" | "days" | "dayofmonth" => "day",
        "hour" | "h" | "hh" | "hr" | "hours" | "hrs" => "hour",
        _ => return None,
    })
}

fn now_chain(expr: &Expr) -> bool {
    let named = |f: &ast::Function, names: &[&str]| {
        matches!(f.name.0.as_slice(), [ObjectNamePart::Identifier(ident)]
            if ident.quote_style.is_none()
                && names.iter().any(|n| ident.value.eq_ignore_ascii_case(n)))
    };
    match expr {
        Expr::Nested(inner) => now_chain(inner),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => {
            matches!(
                data_type.to_string().to_ascii_uppercase().as_str(),
                "TIMESTAMP" | "TIMESTAMP_NTZ" | "TIMESTAMPNTZ" | "DATETIME"
            ) && now_chain(expr)
        }
        Expr::Function(f)
            if f.over.is_none()
                && f.filter.is_none()
                && f.within_group.is_empty()
                && matches!(f.parameters, FunctionArguments::None) =>
        {
            match &f.args {
                FunctionArguments::None => named(f, &["CURRENT_TIMESTAMP"]),
                FunctionArguments::List(list)
                    if list.clauses.is_empty() && list.duplicate_treatment.is_none() =>
                {
                    let args: Option<Vec<&Expr>> = list
                        .args
                        .iter()
                        .map(|a| match a {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                            _ => None,
                        })
                        .collect();
                    match args.as_deref() {
                        Some([]) => named(f, &["CURRENT_TIMESTAMP"]),
                        Some([part, n, inner]) if named(f, &["DATEADD", "TIMESTAMPADD"]) => {
                            let part = match part {
                                Expr::Identifier(ident) if ident.quote_style.is_none() => {
                                    Some(ident.value.to_ascii_lowercase())
                                }
                                other => string_value(other).map(str::to_ascii_lowercase),
                            };
                            let whole = part.is_some_and(|p| {
                                [
                                    "year", "years", "y", "yy", "yyyy", "month", "months", "mm",
                                    "mon", "day", "days", "d", "dd",
                                ]
                                .contains(&p.as_str())
                            });
                            whole
                                && integer_literal(n).is_some_and(|n| n.abs() <= 3660)
                                && now_chain(inner)
                        }
                        _ => false,
                    }
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn integer_literal(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => integer_literal(expr).map(|n| -n),
        _ => None,
    }
}

// Snowflake: reads an ORDER BY key of signs and parentheses around a numeric literal as a position:
// ORDER BY -(-1) sorts by the first column and ORDER BY -(1) is a compilation error.
fn signed_position(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(text, _) if text.bytes().all(|b| b.is_ascii_digit()) => {
                Some(text.parse().unwrap_or(i64::MAX))
            }
            Value::Number(..) => Some(i64::MAX),
            _ => None,
        },
        Expr::Nested(expr) => signed_position(expr),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => signed_position(expr).map(|n| -n),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => signed_position(expr),
        _ => None,
    }
}

fn string_value(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

fn constant_text(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Nested(inner) => constant_text(inner),
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s)
            | Value::DollarQuotedString(ast::DollarQuotedString { value: s, .. }) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

fn variant_name(expr: &Expr) -> String {
    let debug = format!("{expr:?}");
    debug
        .split(|c: char| !c.is_alphanumeric())
        .next()
        .unwrap_or_default()
        .to_string()
}

struct Names {
    paths: Vec<Vec<ast::Ident>>,
}

impl Visitor for Names {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => self.paths.push(vec![ident.clone()]),
            Expr::CompoundIdentifier(parts) => self.paths.push(parts.clone()),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct ItemKind {
    aggregate: bool,
    nested: bool,
}

impl Visitor for ItemKind {
    type Break = ();

    fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        self.nested = true;
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(f) = expr {
            if f.over.is_some() {
                self.nested = true;
                return ControlFlow::Break(());
            }
            if matches!(
                f.name.to_string().to_ascii_uppercase().as_str(),
                "COUNT" | "SUM" | "MIN" | "MAX" | "AVG"
            ) {
                self.aggregate = true;
            }
        }
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct LevelAggregate {
    depth: usize,
}

impl Visitor for LevelAggregate {
    type Break = ();

    fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Function(f)
                if self.depth == 0
                    && f.over.is_none()
                    && matches!(
                        f.name.to_string().to_ascii_uppercase().as_str(),
                        "COUNT" | "SUM" | "MIN" | "MAX" | "AVG"
                    ) =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

fn aggregates(expr: &Expr) -> bool {
    expr.visit(&mut LevelAggregate::default()).is_break()
}

// Snowflake: a text, boolean or NULL literal sort key orders nothing; DuckDB rejects it as an ORDER BY
// non-integer literal.
fn constant_sort_key(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => constant_sort_key(inner),
        Expr::Value(v) => {
            matches!(v.value, Value::Null | Value::Boolean(_))
                || v.value.clone().into_string().is_some()
        }
        _ => false,
    }
}

// Snowflake: orders FLOAT -0.0 before 0.0 where DuckDB ties them.
fn sort_key(key: &str, value: &str, direction: &str, item: &ast::OrderByExpr, ty: Ty) -> String {
    if ty != Ty::Of(SqlType::Float) {
        return format!("{key}{direction}");
    }
    let negative_first = matches!(item.options.sort, None | Some(OrderBySort::Asc));
    format!(
        "{key}{direction}, ({value} = 0 AND signbit({value})) {}",
        if negative_first { "DESC" } else { "ASC" }
    )
}

// DuckDB: rejects a volatile function such as error() in a window PARTITION BY or ORDER BY key, and
// treats a conversion error as constant, evaluating it only on the rows that reach it.
fn window_key(sql: String) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut quote = None;
    let mut rest = sql.as_str();
    while let Some(c) = rest.chars().next() {
        if quote.is_none()
            && let Some((message, tail)) = RUNTIME_ERRORS.iter().find_map(|m| {
                rest.strip_prefix(&format!("error('{m}')"))
                    .map(|tail| (m, tail))
            })
        {
            out.push_str(&format!(
                "(CASE WHEN CAST('{message}' AS BOOLEAN) THEN NULL END)"
            ));
            rest = tail;
            continue;
        }
        match quote {
            None if c == '\'' || c == '"' => quote = Some(c),
            Some(q) if c == q => quote = None,
            _ => {}
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

// DuckDB: leaves constant items out of GROUP BY ALL, so a grouping by constants alone returns one
// row over empty input where Snowflake returns none.
fn group_by_all_keys(projection: &[SelectItem]) -> Option<Vec<String>> {
    let mut keys = Vec::new();
    for (i, item) in projection.iter().enumerate() {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return None,
        };
        let mut kind = ItemKind::default();
        let _ = expr.visit(&mut kind);
        if kind.nested {
            return None;
        }
        if !kind.aggregate {
            keys.push((i + 1).to_string());
        }
    }
    (!keys.is_empty()).then_some(keys)
}

fn resolved_keys(keys: &[String], items: &[(E, Option<Ident>)]) -> Vec<String> {
    keys.iter()
        .map(|k| match k.parse::<usize>() {
            Ok(n) => items[n - 1].0.sql.clone(),
            Err(_) => k.clone(),
        })
        .collect()
}

fn grouped_float(key: &str) -> String {
    format!(
        "(CASE WHEN min(signbit({key})) IS NOT DISTINCT FROM max(signbit({key})) THEN {key} ELSE error('{UNANSWERABLE}: a FLOAT group holds -0.0 and 0.0') END)"
    )
}

impl Binder<'_> {
    fn refuse(&mut self, what: impl Into<String>) {
        self.unsupported.insert(what.into());
    }

    fn construct(&mut self, key: impl Into<String>) {
        self.constructs.insert(key.into());
    }

    // Snowflake: a FLOAT grouping key holding both -0.0 and 0.0 is one group, returned with the
    // sign of a row picked by scan order, which DuckDB cannot reproduce.
    fn unsigned_group_keys(&mut self, items: &mut [(E, Option<Ident>)], keys: &mut [String]) {
        for key in keys {
            if let Ok(n) = key.parse::<usize>()
                && let Some((e, _)) = items.get_mut(n - 1)
                && e.ty == Ty::Of(SqlType::Float)
            {
                *key = e.sql.clone();
                e.sql = grouped_float(key);
                match self.unshared(e) {
                    Some(nesting) => e.nesting = nesting,
                    None => self.refuse("nested FLOAT group"),
                }
            }
        }
    }

    fn repeated(&mut self, input: &E) {
        self.nesting = self.nesting.max(input.nesting.repeated());
    }

    // DuckDB: an expression cannot bind a value to a name, so a guard that names its input
    // several times repeats the input's SQL, and nesting one guard inside another would grow
    // exponentially. A lambda over a one-element list takes the input once, but costs a list per
    // row and stops constant folding, so it is used only when the input already holds a guard or
    // two guards that repeat their input.
    fn once(&mut self, input: &E, body: impl Fn(&str) -> String) -> String {
        self.single(
            input,
            input.guarded || input.nesting.repeats >= MAX_INLINE_REPEATS,
            body,
        )
    }

    fn single(&mut self, input: &E, lambda: bool, body: impl Fn(&str) -> String) -> String {
        if lambda {
            format!(
                "list_transform([{}], lambda v: {})[1]",
                input.sql,
                body("v")
            )
        } else {
            self.repeated(input);
            format!("({})", body(&input.sql))
        }
    }

    fn bigint_once(&mut self, input: &E, body: impl Fn(&str) -> String) -> String {
        let cast = E {
            sql: format!("CAST({} AS BIGINT)", input.sql),
            ..input.clone()
        };
        self.single(&cast, cast.nesting.repeats >= MAX_INLINE_REPEATS, body)
    }

    // DuckDB: a CASE tests the divisor before it evaluates the dividend, and a constant NULL
    // divisor folds the quotient to NULL without evaluating the dividend. The single-evaluation
    // form keeps a dividend that does not repeat in the divisor's lambda body; a lambda body cannot
    // hold a subquery and is bound twice per enclosing lambda, so any other dividend is evaluated
    // after the checked divisor, which raises the same error first.
    fn checked_divisor(&mut self, l: &E, op: &str, r: &E) -> String {
        let check = |v: &str, then: &str| {
            format!("CASE WHEN {v} = 0 THEN error('Division by zero') ELSE {then} END")
        };
        if r.nesting.repeats < MAX_INLINE_REPEATS {
            self.repeated(r);
            format!("({})", check(&r.sql, &format!("{} {op} {}", l.sql, r.sql)))
        } else if l.nesting.repeats < MAX_INLINE_REPEATS && !l.nesting.subquery {
            let body = check("v", &format!("{} {op} v", l.sql));
            let body = if constant(r) {
                format!("CASE WHEN v IS NULL THEN NULL ELSE {body} END")
            } else {
                body
            };
            format!("list_transform([{}], lambda v: {body})[1]", r.sql)
        } else {
            let quotient = format!(
                "list_transform([{{'d': list_transform([{}], lambda v: {})[1], 'n': {}}}], lambda p: p['n'] {op} p['d'])[1]",
                r.sql,
                check("v", "v"),
                l.sql
            );
            if constant(r) {
                if !self.null_tested(r) {
                    self.refuse("nested division");
                    return "NULL".into();
                }
                format!(
                    "(CASE WHEN {} IS NULL THEN NULL ELSE {quotient} END)",
                    r.sql
                )
            } else {
                quotient
            }
        }
    }

    // DuckDB: split_part is a macro that names its string, delimiter and position twice, tests
    // them for NULL in that order before evaluating the next, and folds a constant NULL argument
    // to NULL without evaluating the others. A lambda body cannot hold a subquery and is bound
    // twice per enclosing lambda, so an argument that repeats or holds a subquery is bound in a
    // list behind a NULL test of the arguments before it, and the others stay inline. An argument
    // bound after another sits in that lambda's body, so it is refused at the third stacked level.
    fn split_part_once(&mut self, args: &[E]) -> Option<String> {
        let names = ["s", "d", "p"];
        let values = [
            args[0].sql.clone(),
            args[1].sql.clone(),
            format!("CAST({} AS BIGINT)", args[2].sql),
        ];
        let bound: Vec<bool> = args
            .iter()
            .map(|a| a.nesting.repeats >= MAX_INLINE_REPEATS || a.nesting.subquery)
            .collect();
        let first = bound.iter().position(|b| *b).unwrap_or(args.len());
        if args[first + 1..]
            .iter()
            .zip(&bound[first + 1..])
            .any(|(a, b)| *b && a.nesting.subquery)
        {
            return Some(format!(
                "list_transform([{{'s': {}, 'd': {}, 'p': {}}}], lambda x: split_part(x['s'], x['d'], {}))[1]",
                values[0],
                values[1],
                values[2],
                one_based("x['p']")
            ));
        }
        for i in first + 1..args.len() {
            if bound[i] && self.unshared(&args[i]).is_none() {
                return None;
            }
        }
        if !args
            .iter()
            .filter(|a| constant(a))
            .all(|a| self.null_tested(a))
        {
            self.refuse("nested SPLIT_PART");
            return Some("NULL".into());
        }
        let arg = |i: usize| {
            if bound[i] {
                names[i]
            } else {
                values[i].as_str()
            }
        };
        let mut sql = format!("split_part({}, {}, {})", arg(0), arg(1), one_based(arg(2)));
        for i in (0..args.len()).rev() {
            if !bound[i] {
                continue;
            }
            sql = format!(
                "list_transform([{}], lambda {}: {sql})[1]",
                values[i], names[i]
            );
            let before: Vec<String> = (0..i).map(|j| format!("{} IS NULL", arg(j))).collect();
            if !before.is_empty() {
                sql = format!("CASE WHEN {} THEN NULL ELSE {sql} END", before.join(" OR "));
            }
        }
        for (a, b) in args.iter().zip(&bound) {
            if !b {
                self.repeated(a);
            }
        }
        let constants: Vec<String> = args
            .iter()
            .zip(&values)
            .filter(|(a, _)| constant(a))
            .map(|(_, v)| format!("{v} IS NULL"))
            .collect();
        Some(if constants.is_empty() {
            format!("({sql})")
        } else {
            format!(
                "(CASE WHEN {} THEN NULL ELSE {sql} END)",
                constants.join(" OR ")
            )
        })
    }

    fn unshared(&mut self, input: &E) -> Option<Nesting> {
        let nesting = Nesting {
            unshared: input.nesting.unshared.saturating_add(1),
            ..input.nesting.repeated()
        };
        self.nesting = self.nesting.max(nesting);
        (nesting.unshared <= MAX_UNSHARED).then_some(nesting)
    }

    // DuckDB: an expression cannot bind a value to a name, and a lambda body stops the constant
    // folding that drops a guard's errors behind a constant NULL operand, so a constant operand is
    // tested for NULL by repeating it.
    fn null_tested(&mut self, constant: &E) -> bool {
        let null_tests = constant.nesting.null_tests.saturating_add(1);
        self.nesting.null_tests = self.nesting.null_tests.max(null_tests);
        null_tests <= MAX_NULL_TESTS
    }

    fn fresh(&mut self, prefix: &str) -> String {
        self.next += 1;
        format!("{prefix}{}", self.next)
    }

    fn fold(&self, ident: &ast::Ident) -> Ident {
        if ident.quote_style.is_some() && !self.session.quoted_identifiers_ignore_case {
            Ident(ident.value.clone())
        } else if ident.quote_style.is_some() {
            Ident(ident.value.to_uppercase())
        } else {
            Ident(ident.value.to_ascii_uppercase())
        }
    }

    fn frame(&mut self) -> &mut Frame {
        self.ctx
            .frames
            .last_mut()
            .expect("a frame is pushed for every SELECT")
    }

    fn query(&mut self, query: &ast::Query, naming: Naming) -> Bound {
        self.query_depth += 1;
        let bound = self.query_body(query, naming);
        self.query_depth -= 1;
        bound
    }

    fn limit_construct(&mut self) {
        if self.query_depth > 1 {
            self.construct("clause:LIMIT in subquery");
        } else {
            self.construct("clause:LIMIT");
        }
    }

    fn query_body(&mut self, query: &ast::Query, naming: Naming) -> Bound {
        if !query.locks.is_empty()
            || query.for_clause.is_some()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
        {
            self.refuse("query clause");
            self.complete = false;
        }
        self.ctx.ctes.push(Vec::new());
        let mut with = Vec::new();
        if let Some(w) = &query.with {
            if w.recursive {
                self.refuse("WITH RECURSIVE");
            }
            for cte in &w.cte_tables {
                if cte.from.is_some() || cte.materialized.is_some() {
                    self.refuse("CTE modifier");
                }
                let name = self.fold(&cte.alias.name);
                if self.ctx.ctes.iter().flatten().any(|c| c.name == name) {
                    self.refuse("CTE name defined twice");
                }
                self.ctx.defining.push(name.clone());
                let body = self.query(&cte.query, Naming::Positional);
                self.ctx.defining.pop();
                let cols = self.rename(body.cols, &cte.alias.columns);
                let sql = self.fresh("c");
                with.push(format!("{sql} AS ({})", body.sql));
                self.ctx
                    .ctes
                    .last_mut()
                    .expect("pushed above")
                    .push(CteDef { name, sql, cols });
            }
        }
        let mut limit = self.limit(query);
        let order = match &query.order_by {
            None => None,
            Some(order) => match &order.kind {
                OrderByKind::Expressions(items) if order.interpolate.is_none() => Some(items),
                _ => {
                    self.refuse("ORDER BY form");
                    None
                }
            },
        };
        let mut cut = None;
        let (mut sql, cols) = match query.body.as_ref() {
            SetExpr::Select(select) => {
                let (sql, cols, top, select_cut) =
                    self.select(select, naming, order.map(|v| v.as_slice()));
                if let Some(top) = top {
                    if limit.is_none() {
                        limit = Some(top);
                    } else {
                        self.refuse("TOP with LIMIT");
                    }
                }
                cut = select_cut;
                (sql, cols)
            }
            body => {
                let bound = self.set_expr(body, naming);
                let mut sql = bound.sql;
                if let Some(items) = order {
                    let keys: Vec<String> = items
                        .iter()
                        .map(|item| self.set_order_item(item, &bound.cols))
                        .collect();
                    sql = format!("{sql} ORDER BY {}", keys.join(", "));
                }
                (sql, bound.cols)
            }
        };
        let over_select = matches!(query.body.as_ref(), SetExpr::Select(_));
        let fetch = query
            .fetch
            .as_ref()
            .and_then(|f| self.fetch(f, limit, over_select));
        let rows = limit.or(fetch);
        let checked = match (rows, cut) {
            (Some(n), Some(cut)) if n > 0 && self.query_depth == 1 => {
                self.construct("clause:LIMIT cut by ORDER BY");
                let qualify = |keys: &str| {
                    let window = format!(" OVER (ORDER BY {keys})");
                    format!(
                        " QUALIFY (CASE WHEN rank(){window} <= {n} AND count(*){window} > {n} THEN error('{UNANSWERABLE}: {LIMIT_THROUGH_TIES}') ELSE true END)"
                    )
                };
                match cut
                    .top
                    .filter(|_| !sql.to_ascii_lowercase().contains(CUT_COLUMN))
                {
                    Some(top) => {
                        let mut inner = sql;
                        inner.insert_str(top.list_end, &format!(", {}", top.columns.join(", ")));
                        sql = format!(
                            "SELECT * EXCLUDE ({}) FROM ({inner} LIMIT {}){} ORDER BY {}",
                            top.names.join(", "),
                            n + 1,
                            qualify(&top.keys),
                            top.keys
                        );
                    }
                    None => sql.insert_str(cut.at, &qualify(&cut.keys)),
                }
                true
            }
            _ => false,
        };
        let probe = rows
            .filter(|_| self.query_depth == 1)
            .map(|n| format!("{sql} LIMIT {}", n + i64::from(n > 0 && !checked)));
        if let Some(n) = rows {
            sql.push_str(&format!(" LIMIT {n}"));
        }
        self.ctx.ctes.pop();
        let with = if with.is_empty() {
            String::new()
        } else {
            format!("WITH {} ", with.join(", "))
        };
        if let (Some(probe), Some(n)) = (probe, rows) {
            self.probe = Some(Probe {
                sql: format!("{with}{probe}"),
                row_limit: n as u64,
            });
        }
        Bound {
            sql: format!("{with}{sql}"),
            cols,
        }
    }

    fn limit(&mut self, query: &ast::Query) -> Option<i64> {
        let clause = query.limit_clause.as_ref()?;
        let ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } = clause
        else {
            self.refuse("LIMIT form");
            return None;
        };
        if !limit_by.is_empty() {
            self.refuse("LIMIT BY");
        }
        let rows = limit
            .as_ref()
            .and_then(|limit| match integer_literal(limit) {
                Some(n) if (0..LIMIT_MAX).contains(&n) => {
                    self.limit_construct();
                    Some(n)
                }
                _ => {
                    self.refuse("LIMIT expression");
                    self.complete = false;
                    None
                }
            });
        if let Some(offset) = offset {
            if integer_literal(&offset.value).is_none() {
                self.complete = false;
            }
            self.refuse("OFFSET");
        }
        rows
    }

    fn fetch(&mut self, fetch: &ast::Fetch, limit: Option<i64>, over_select: bool) -> Option<i64> {
        let n = fetch.quantity.as_ref().and_then(integer_literal);
        if n.is_none() {
            self.complete = false;
        }
        match n {
            Some(n)
                if (0..LIMIT_MAX).contains(&n)
                    && !fetch.with_ties
                    && !fetch.percent
                    && limit.is_none()
                    && over_select
                    && self.query_depth == 1 =>
            {
                self.construct("clause:FETCH");
                Some(n)
            }
            _ => {
                self.refuse("FETCH form");
                None
            }
        }
    }

    fn rename(&mut self, mut cols: Vec<OutCol>, names: &[ast::TableAliasColumnDef]) -> Vec<OutCol> {
        if names.is_empty() {
            return cols;
        }
        if names.len() != cols.len() || names.iter().any(|n| n.data_type.is_some()) {
            self.refuse("column alias list");
            return cols;
        }
        for (col, name) in cols.iter_mut().zip(names) {
            col.name = Some(self.fold(&name.name));
        }
        cols
    }

    fn set_expr(&mut self, body: &SetExpr, naming: Naming) -> Bound {
        match body {
            SetExpr::Select(select) => {
                let (sql, cols, top, _) = self.select(select, naming, None);
                if top.is_some() {
                    self.refuse("TOP in a set operation");
                }
                Bound { sql, cols }
            }
            SetExpr::Query(query) => {
                let bound = self.query(query, naming);
                Bound {
                    sql: format!("({})", bound.sql),
                    cols: bound.cols,
                }
            }
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                let keyword = match (op, set_quantifier) {
                    (SetOperator::Union, SetQuantifier::All) => Some("UNION ALL"),
                    (SetOperator::Union, SetQuantifier::None | SetQuantifier::Distinct) => {
                        Some("UNION")
                    }
                    (SetOperator::Intersect, SetQuantifier::None | SetQuantifier::Distinct) => {
                        Some("INTERSECT")
                    }
                    (
                        SetOperator::Except | SetOperator::Minus,
                        SetQuantifier::None | SetQuantifier::Distinct,
                    ) => Some("EXCEPT"),
                    _ => None,
                };
                let left = self.set_expr(left, naming);
                let right = self.set_expr(right, naming);
                let Some(keyword) = keyword else {
                    self.refuse(format!("set operation {op} {set_quantifier}"));
                    return left;
                };
                let mut cols = Vec::new();
                if left.cols.len() != right.cols.len() {
                    self.refuse("set operation arity");
                } else {
                    for (l, r) in left.cols.iter().zip(&right.cols) {
                        let same = match (l.ty, r.ty) {
                            (Ty::Refused, _) | (_, Ty::Refused) => Some(Ty::Refused),
                            (Ty::Null, t) | (t, Ty::Null) => Some(t),
                            (a, b) if a == b => Some(a),
                            _ => None,
                        };
                        let ty = same.unwrap_or_else(|| {
                            self.refuse("set operation over different column types");
                            Ty::Refused
                        });
                        self.construct(format!("set:{keyword}({})", ty_class(ty)));
                        cols.push(OutCol {
                            name: l.name.clone(),
                            ty,
                            key: false,
                        });
                    }
                }
                Bound {
                    sql: format!("{} {keyword} {}", left.sql, right.sql),
                    cols,
                }
            }
            other => {
                self.refuse(format!(
                    "query body {}",
                    other
                        .to_string()
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                ));
                Bound {
                    sql: String::new(),
                    cols: Vec::new(),
                }
            }
        }
    }

    fn set_order_item(&mut self, item: &ast::OrderByExpr, cols: &[OutCol]) -> String {
        let position = match &item.expr {
            Expr::Identifier(ident) => {
                let name = self.fold(ident);
                let matches: Vec<usize> = cols
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.name.as_ref() == Some(&name))
                    .map(|(i, _)| i + 1)
                    .collect();
                match matches.as_slice() {
                    [one] => Some(*one),
                    _ => None,
                }
            }
            other => integer_literal(other)
                .filter(|n| *n >= 1 && (*n as usize) <= cols.len())
                .map(|n| n as usize),
        };
        let Some(position) = position else {
            self.refuse("ORDER BY over a set operation by expression");
            self.complete = false;
            return String::new();
        };
        let ty = cols[position - 1].ty;
        if ty == Ty::Of(SqlType::Float) {
            self.refuse("FLOAT sort key over a set operation");
        }
        format!("{position}{}", self.direction(item, ty))
    }

    fn sort_key(&mut self, key: &str, value: &str, item: &ast::OrderByExpr, ty: Ty) -> String {
        let direction = self.direction(item, ty);
        sort_key(key, value, &direction, item, ty)
    }

    fn direction(&mut self, item: &ast::OrderByExpr, ty: Ty) -> String {
        if item.with_fill.is_some() {
            self.refuse("WITH FILL");
        }
        let descending = match &item.options.sort {
            None | Some(OrderBySort::Asc) => false,
            Some(OrderBySort::Desc) => true,
            Some(OrderBySort::Using(_)) => {
                self.refuse("ORDER BY USING");
                false
            }
        };
        let nulls_first = item
            .options
            .nulls_first
            .unwrap_or(match self.session.null_ordering {
                NullOrdering::Last => descending,
                NullOrdering::First => !descending,
            });
        self.construct(format!("sort({})", ty_class(ty)));
        format!(
            " {} NULLS {}",
            if descending { "DESC" } else { "ASC" },
            if nulls_first { "FIRST" } else { "LAST" }
        )
    }

    fn select(
        &mut self,
        select: &ast::Select,
        naming: Naming,
        order: Option<&[ast::OrderByExpr]>,
    ) -> (String, Vec<OutCol>, Option<i64>, Option<Cut>) {
        if select.into.is_some()
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || !select.connect_by.is_empty()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || !select.named_window.is_empty()
            || select.value_table_mode.is_some()
            || select.select_modifiers.is_some()
            || select.exclude.is_some()
            || !select.optimizer_hints.is_empty()
            || !matches!(select.flavor, ast::SelectFlavor::Standard)
        {
            self.refuse("SELECT clause");
            self.complete = false;
        }
        self.ctx.frames.push(Frame::default());
        let mut from = Vec::new();
        for item in &select.from {
            let start = self.frame().rels.len();
            from.push(self.table_with_joins(item, start));
        }
        if !select.from.is_empty() {
            self.construct(format!("from:{}", select.from.len().min(2)));
        }

        self.frame().clause = Some(Clause::Projection);
        let mut items: Vec<(E, Option<Ident>)> = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let windows = self.frame().windows;
                    let e = self.expr(expr);
                    let name = match expr {
                        Expr::Identifier(ident) => Some(self.fold(ident)),
                        Expr::CompoundIdentifier(parts) => parts.last().map(|p| self.fold(p)),
                        _ => None,
                    };
                    self.push_alias(&name, &e, items.len(), windows);
                    items.push((e, name));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let windows = self.frame().windows;
                    let e = self.expr(expr);
                    let name = Some(self.fold(alias));
                    self.push_alias(&name, &e, items.len(), windows);
                    items.push((e, name));
                }
                SelectItem::Wildcard(options) => {
                    let rels: Vec<usize> = (0..self.frame().rels.len()).collect();
                    let expanded = self.wildcard(&rels, options);
                    items.extend(expanded);
                }
                SelectItem::QualifiedWildcard(kind, options) => {
                    let rels = match kind {
                        SelectItemQualifiedWildcardKind::ObjectName(name) => {
                            let parts: Vec<Ident> = name
                                .0
                                .iter()
                                .filter_map(|p| p.as_ident().map(|i| self.fold(i)))
                                .collect();
                            let frame = self.ctx.frames.last().expect("pushed above");
                            frame
                                .rels
                                .iter()
                                .enumerate()
                                .filter(|(_, rel)| qualifies(rel, &parts))
                                .map(|(i, _)| i)
                                .collect::<Vec<_>>()
                        }
                        SelectItemQualifiedWildcardKind::Expr(_) => Vec::new(),
                    };
                    if rels.len() != 1 {
                        self.refuse("qualified wildcard");
                        self.complete = false;
                    }
                    let expanded = self.wildcard(&rels, options);
                    items.extend(expanded);
                }
                SelectItem::ExprWithAliases { expr, .. } => {
                    self.expr(expr);
                    self.refuse("multiple aliases");
                }
            }
        }

        let mut sql = String::from("SELECT ");
        match &select.distinct {
            None | Some(ast::Distinct::All) => {}
            Some(ast::Distinct::Distinct) => {
                self.construct("clause:DISTINCT");
                for (e, _) in &items {
                    let key = format!("distinct({})", ty_class(e.ty));
                    self.construct(key);
                }
                sql.push_str("DISTINCT ");
            }
            Some(ast::Distinct::On(exprs)) => {
                for e in exprs {
                    self.expr(e);
                }
                self.refuse("DISTINCT ON");
            }
        }
        let head = sql;
        let mut group_all = false;
        let mut sql = String::new();
        if !from.is_empty() {
            sql.push_str(" FROM ");
            sql.push_str(&from.join(", "));
        }

        let mut filter = None;
        if let Some(selection) = &select.selection {
            self.frame().clause = Some(Clause::Filter);
            let e = self.expr(selection);
            self.require_boolean(&e, "WHERE");
            self.construct("clause:WHERE");
            sql.push_str(&format!(" WHERE {}", e.sql));
            filter = Some(e.sql);
        }

        self.frame().clause = Some(Clause::Filter);
        let mut group_keys: Option<Vec<String>> = None;
        let mut grouping_sets = false;
        match &select.group_by {
            GroupByExpr::Expressions(exprs, modifiers) => {
                if !modifiers.is_empty() {
                    self.refuse("GROUP BY modifier");
                }
                if !exprs.is_empty() {
                    let mut keys = Vec::new();
                    let mut sets = false;
                    for expr in exprs {
                        let (kind, lists) = match expr {
                            Expr::Rollup(lists) => ("ROLLUP", lists),
                            Expr::GroupingSets(lists) => ("GROUPING SETS", lists),
                            _ => {
                                let (sql, ty) = self.positional_or_expr(expr, &items);
                                self.construct(format!("group({})", ty_class(ty)));
                                keys.push(sql);
                                continue;
                            }
                        };
                        sets = true;
                        self.construct(format!("group:{kind}"));
                        let lists: Vec<String> = lists
                            .iter()
                            .map(|list| {
                                let list: Vec<String> = list
                                    .iter()
                                    .map(|e| self.grouping_set_key(e, &items))
                                    .collect();
                                format!("({})", list.join(", "))
                            })
                            .collect();
                        keys.push(format!("{kind} ({})", lists.join(", ")));
                    }
                    if !sets {
                        group_keys = Some(resolved_keys(&keys, &items));
                    }
                    grouping_sets = sets;
                    self.unsigned_group_keys(&mut items, &mut keys);
                    sql.push_str(&format!(" GROUP BY {}", keys.join(", ")));
                }
            }
            GroupByExpr::All(modifiers) => {
                if !modifiers.is_empty() {
                    self.refuse("GROUP BY modifier");
                }
                self.construct("clause:GROUP BY ALL");
                match group_by_all_keys(&select.projection) {
                    Some(mut keys) => {
                        for key in &keys {
                            if let Ok(n) = key.parse::<usize>() {
                                self.construct(format!("group({})", ty_class(items[n - 1].0.ty)));
                            }
                        }
                        group_keys = Some(resolved_keys(&keys, &items));
                        self.unsigned_group_keys(&mut items, &mut keys);
                        sql.push_str(&format!(" GROUP BY {}", keys.join(", ")));
                    }
                    None => {
                        for (e, _) in &items {
                            self.construct(format!("group({})", ty_class(e.ty)));
                        }
                        sql.push_str(" GROUP BY ALL");
                        group_all = true;
                    }
                }
            }
        }
        let keyed = group_keys
            .as_ref()
            .filter(|keys| keys.iter().all(|k| items.iter().any(|(e, _)| &e.sql == k)));
        let mut cols = Vec::new();
        let mut list = Vec::new();
        for (i, (e, name)) in items.iter().enumerate() {
            let alias = match (naming, name) {
                (Naming::Output, Some(name)) => format!(" AS {}", quote(&name.0)),
                (Naming::Output, None) => String::new(),
                (Naming::Positional, _) => format!(" AS k{}", i + 1),
            };
            list.push(format!("{}{alias}", e.sql));
            cols.push(OutCol {
                name: name.clone(),
                ty: e.ty,
                key: keyed.is_some_and(|keys| keys.contains(&e.sql)),
            });
        }
        if list.is_empty() {
            self.refuse("empty projection");
        }
        let list = list.join(", ");
        let list_end = head.len() + list.len();
        let mut sql = format!("{head}{list}{sql}");

        // DuckDB: the empty grouping set yields a grand-total row over no input rows, where
        // Snowflake yields none.
        let nonempty = grouping_sets.then_some("count(*) > 0");
        let ungrouped = matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty());
        let mut row_filter = false;
        if let Some(having) = &select.having {
            self.frame().clause = Some(Clause::Grouped);
            let windows = self.frame().windows;
            let e = self.expr(having);
            self.frame().clause = Some(Clause::Filter);
            self.require_boolean(&e, "HAVING");
            let mut later = order
                .into_iter()
                .flatten()
                .map(|item| &item.expr)
                .chain(&select.qualify);
            row_filter = ungrouped && !self.frame().aggregated && !later.any(aggregates);
            if ungrouped && self.frame().windows > windows {
                self.refuse("window function in HAVING without GROUP BY");
            }
            // Snowflake: HAVING without GROUP BY on a level with no aggregate filters rows before
            // windows are computed, as WHERE does; DuckDB makes the level one group.
            if row_filter {
                self.construct("clause:HAVING without GROUP BY");
                let tail = filter
                    .as_ref()
                    .map_or_else(String::new, |w| format!(" WHERE {w}"));
                debug_assert!(sql.ends_with(&tail));
                sql.truncate(sql.len() - tail.len());
                match &filter {
                    Some(w) => sql.push_str(&format!(" WHERE ({w}) AND ({})", e.sql)),
                    None => sql.push_str(&format!(" WHERE {}", e.sql)),
                }
            } else {
                self.construct("clause:HAVING");
                match nonempty {
                    Some(guard) => sql.push_str(&format!(" HAVING {guard} AND ({})", e.sql)),
                    None => sql.push_str(&format!(" HAVING {}", e.sql)),
                }
            }
        } else if let Some(guard) = nonempty {
            sql.push_str(&format!(" HAVING {guard}"));
        }
        if let Some(qualify) = &select.qualify {
            self.frame().clause = Some(Clause::Grouped);
            let e = match self.row_number_cut(qualify) {
                Some(e) => e,
                None => {
                    let e = self.expr(qualify);
                    if self.frame().windows == 0 {
                        self.refuse("QUALIFY without a window function");
                    }
                    e
                }
            };
            self.frame().clause = Some(Clause::Filter);
            self.require_boolean(&e, "QUALIFY");
            self.construct("clause:QUALIFY");
            sql.push_str(&format!(" QUALIFY {}", e.sql));
        }

        let mut cut = None;
        if let Some(order) = order {
            self.frame().clause = Some(Clause::Order);
            let mut keys = Vec::new();
            let plain = select.qualify.is_none()
                && matches!(select.distinct, None | Some(ast::Distinct::All));
            let mut cut_keys = plain.then(Vec::new);
            let mut hidden = Vec::new();
            for item in order {
                let (key, ty) = self.positional_or_expr(&item.expr, &items);
                if constant_sort_key(&item.expr) {
                    continue;
                }
                let value = match key.parse::<usize>() {
                    Ok(n) => items[n - 1].0.sql.clone(),
                    Err(_) => key.clone(),
                };
                let direction = self.direction(item, ty);
                keys.push(sort_key(&key, &value, &direction, item, ty));
                if value.contains(" OVER (")
                    || value.contains(&format!("error('{UNANSWERABLE}"))
                    || window_key(value.clone()) != value
                {
                    cut_keys = None;
                }
                if let Some(cut_keys) = &mut cut_keys {
                    cut_keys.push(sort_key(&value, &value, &direction, item, ty));
                    let name = format!("\"{CUT_COLUMN}{}\"", hidden.len() + 1);
                    let key = sort_key(&name, &name, &direction, item, ty);
                    hidden.push((format!("{value} AS {name}"), name, key));
                }
            }
            if !keys.is_empty() {
                let top = (!group_all).then(|| TopCut {
                    list_end,
                    columns: hidden.iter().map(|(c, _, _)| c.clone()).collect(),
                    names: hidden.iter().map(|(_, n, _)| n.clone()).collect(),
                    keys: hidden
                        .iter()
                        .map(|(_, _, k)| k.clone())
                        .collect::<Vec<_>>()
                        .join(", "),
                });
                cut = cut_keys.map(|k| Cut {
                    at: sql.len(),
                    keys: k.join(", "),
                    top,
                });
                sql.push_str(&format!(" ORDER BY {}", keys.join(", ")));
            }
        }

        let top = select.top.as_ref().and_then(|top| {
            let n = match &top.quantity {
                Some(ast::TopQuantity::Constant(n)) => Some(*n as i64),
                Some(ast::TopQuantity::Expr(e)) => integer_literal(e),
                None => None,
            };
            match n {
                Some(n) if !top.percent && !top.with_ties && (0..LIMIT_MAX).contains(&n) => {
                    self.limit_construct();
                    Some(n)
                }
                _ => {
                    self.refuse("TOP form");
                    self.complete = false;
                    None
                }
            }
        });
        let frame = self.ctx.frames.pop().expect("pushed above");
        if ungrouped && frame.aggregated {
            if row_filter {
                self.refuse("aggregate next to HAVING without GROUP BY");
            } else if frame.ungrouped {
                self.refuse("column outside an aggregate without GROUP BY");
            }
        }
        let grouped = !ungrouped;
        let row_keys: Option<Vec<String>> = match (&group_keys, frame.rels.as_slice()) {
            (Some(keys), _) => Some(keys.clone()),
            (None, [rel]) if !grouped && rel.cols.iter().any(|c| c.key) => Some(
                rel.cols
                    .iter()
                    .filter(|c| c.key)
                    .map(|c| format!("{}.{}", rel.sql, c.sql))
                    .collect(),
            ),
            _ => None,
        };
        for (name, order_keys) in frame.row_frames {
            let unique = row_keys
                .as_ref()
                .is_some_and(|keys| keys.iter().all(|k| order_keys.contains(k)));
            if !unique {
                self.refuse(format!("window that picks among ties:{name}"));
            }
        }
        (sql, cols, top, cut)
    }

    fn grouping_set_key(&mut self, expr: &Expr, items: &[(E, Option<Ident>)]) -> String {
        let (sql, ty) = self.positional_or_expr(expr, items);
        if ty == Ty::Of(SqlType::Float) {
            self.refuse("FLOAT key in a grouping set");
        }
        self.construct(format!("group({})", ty_class(ty)));
        match sql.parse::<usize>() {
            Ok(n) => items[n - 1].0.sql.clone(),
            Err(_) => sql,
        }
    }

    fn push_alias(&mut self, name: &Option<Ident>, e: &E, index: usize, windows: usize) {
        if self.frame().windows > windows {
            self.frame().windowed_items.insert(index);
        }
        if let Some(name) = name {
            self.frame().aliases.push((name.clone(), e.clone(), index));
        }
    }

    // Snowflake: ROW_NUMBER numbers tied rows in an arbitrary order, so a cut returns the rows Snowflake
    // returns only when no group of rows tied in the window order holds positions on both sides of it.
    fn row_number_cut(&mut self, qualify: &Expr) -> Option<E> {
        let Expr::BinaryOp { left, op, right } = qualify else {
            return None;
        };
        let (call, op, n) = match (&**left, &**right) {
            (Expr::Function(f), other) => (f, op.clone(), integer_literal(other)?),
            (other, Expr::Function(f)) => {
                let flipped = match op {
                    BinaryOperator::Lt => BinaryOperator::Gt,
                    BinaryOperator::LtEq => BinaryOperator::GtEq,
                    BinaryOperator::Gt => BinaryOperator::Lt,
                    BinaryOperator::GtEq => BinaryOperator::LtEq,
                    other => other.clone(),
                };
                (f, flipped, integer_literal(other)?)
            }
            _ => return None,
        };
        let is_row_number = matches!(
            call.name.0.as_slice(),
            [ObjectNamePart::Identifier(ident)]
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("ROW_NUMBER")
        );
        let no_args = match &call.args {
            FunctionArguments::None => true,
            FunctionArguments::List(list) => {
                list.args.is_empty()
                    && list.clauses.is_empty()
                    && list.duplicate_treatment.is_none()
            }
            FunctionArguments::Subquery(_) => false,
        };
        let Some(WindowType::WindowSpec(spec)) = &call.over else {
            return None;
        };
        if !is_row_number
            || !no_args
            || call.uses_odbc_syntax
            || !matches!(call.parameters, FunctionArguments::None)
            || !call.within_group.is_empty()
            || call.filter.is_some()
            || call.null_treatment.is_some()
            || spec.order_by.is_empty()
            || spec.window_frame.is_some()
        {
            return None;
        }
        let (last, keep) = match op {
            BinaryOperator::Eq => (n, format!("= {n}")),
            BinaryOperator::LtEq => (n, format!("<= {n}")),
            BinaryOperator::Lt => (n.checked_sub(1)?, format!("< {n}")),
            BinaryOperator::Gt => (n, format!("> {n}")),
            BinaryOperator::GtEq => (n.checked_sub(1)?, format!(">= {n}")),
            _ => return None,
        };
        let (window, _) = self.window(spec, true);
        let over = format!(" OVER ({window})");
        self.construct("qualify:ROW_NUMBER() OVER cut");
        let straddles = if op == BinaryOperator::Eq {
            format!(
                "rank(){over} <= {last} AND count(*){over} >= {last} AND count(*){over} > rank(){over}"
            )
        } else {
            format!("rank(){over} <= {last} AND count(*){over} > {last}")
        };
        Some(E {
            guarded: false,
            nesting: Nesting::default(),
            sql: format!(
                "(CASE WHEN {straddles} THEN error('{UNANSWERABLE}: ROW_NUMBER cuts through tied rows') ELSE row_number(){over} {keep} END)"
            ),
            ty: Ty::Of(SqlType::Boolean),
        })
    }

    fn require_boolean(&mut self, e: &E, clause: &str) {
        if !matches!(e.ty, Ty::Of(SqlType::Boolean) | Ty::Null | Ty::Refused) {
            self.refuse(format!("{clause} on {}", ty_class(e.ty)));
        }
    }

    fn positional_or_expr(&mut self, expr: &Expr, items: &[(E, Option<Ident>)]) -> (String, Ty) {
        if let Expr::Value(v) = expr
            && let Value::Number(text, _) = &v.value
        {
            return match text.parse::<usize>() {
                Ok(n) if n >= 1 && n <= items.len() => (n.to_string(), items[n - 1].0.ty),
                _ => {
                    self.refuse("position out of range");
                    (String::new(), Ty::Refused)
                }
            };
        }
        if let Some(n) = signed_position(expr) {
            return match usize::try_from(n) {
                Ok(n)
                    if n >= 1 && n <= items.len() && self.frame().clause == Some(Clause::Order) =>
                {
                    (n.to_string(), items[n - 1].0.ty)
                }
                _ => {
                    self.refuse("signed number as a position");
                    (String::new(), Ty::Refused)
                }
            };
        }
        let e = self.expr(expr);
        let ty = e.ty;
        let grouped = grouped_float(&e.sql);
        if let Some(position) = items
            .iter()
            .position(|(item, _)| item.sql == e.sql || item.sql == grouped)
        {
            return ((position + 1).to_string(), ty);
        }
        (e.sql, ty)
    }

    fn wildcard(
        &mut self,
        rels: &[usize],
        options: &WildcardAdditionalOptions,
    ) -> Vec<(E, Option<Ident>)> {
        let mut excluded: Vec<(Ident, bool)> = Vec::new();
        if let Some(exclude) = &options.opt_exclude {
            let names = match exclude {
                ast::ExcludeSelectItem::Single(name) => vec![name.clone()],
                ast::ExcludeSelectItem::Multiple(names) => names.clone(),
            };
            for name in names {
                match name.0.as_slice() {
                    [ObjectNamePart::Identifier(ident)] => excluded.push((self.fold(ident), false)),
                    _ => self.refuse("EXCLUDE form"),
                }
            }
            self.construct("clause:* EXCLUDE");
        }
        let mut renames: Vec<(Ident, Ident)> = Vec::new();
        if let Some(rename) = &options.opt_rename {
            let pairs = match rename {
                ast::RenameSelectItem::Single(pair) => vec![pair.clone()],
                ast::RenameSelectItem::Multiple(pairs) => pairs.clone(),
            };
            for pair in pairs {
                renames.push((self.fold(&pair.ident), self.fold(&pair.alias)));
            }
            self.construct("clause:* RENAME");
        }
        if let Some(replace) = &options.opt_replace {
            for item in &replace.items {
                self.expr(&item.expr);
            }
        }
        if options.opt_ilike.is_some()
            || options.opt_except.is_some()
            || options.opt_replace.is_some()
            || options.opt_alias.is_some()
        {
            self.refuse("wildcard option");
            excluded.clear();
        }
        if !self.frame().using.is_empty() {
            self.refuse("* over a USING join");
        }
        if rels.is_empty() {
            self.refuse("* without FROM");
        }
        self.construct("clause:*");
        let depth = self.ctx.frames.len() - 1;
        let mut out = Vec::new();
        for &rel in rels {
            for col in 0..self.ctx.frames[depth].rels[rel].cols.len() {
                let name = self.ctx.frames[depth].rels[rel].cols[col].name.clone();
                if let Some(name) = &name
                    && let Some(entry) = excluded.iter_mut().find(|(n, _)| n == name)
                {
                    entry.1 = true;
                    continue;
                }
                let e = self.use_col(depth, rel, col);
                let name = name.map(|n| {
                    renames
                        .iter()
                        .find(|(from, _)| *from == n)
                        .map(|(_, to)| to.clone())
                        .unwrap_or(n)
                });
                out.push((e, name));
            }
        }
        if excluded.iter().any(|(_, found)| !found) {
            self.refuse("EXCLUDE of a missing column");
        }
        out
    }

    fn table_with_joins(&mut self, item: &ast::TableWithJoins, start: usize) -> String {
        let mut sql = self.factor(&item.relation);
        for join in &item.joins {
            let (keyword, constraint) = match &join.join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) => ("JOIN", Some(c)),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => ("LEFT JOIN", Some(c)),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => ("RIGHT JOIN", Some(c)),
                JoinOperator::FullOuter(c) => ("FULL JOIN", Some(c)),
                JoinOperator::CrossJoin(c) => ("CROSS JOIN", Some(c)),
                _ => ("", None),
            };
            let left_end = self.frame().rels.len();
            let right = self.factor(&join.relation);
            let right_end = self.frame().rels.len();
            if join.global || keyword.is_empty() {
                self.refuse("join kind");
                self.record_all(start..right_end);
                continue;
            }
            let condition = match constraint.expect("set with keyword") {
                JoinConstraint::On(expr) if keyword != "CROSS JOIN" => {
                    let saved = self.frame().clause.replace(Clause::Other);
                    let e = self.expr(expr);
                    self.frame().clause = saved;
                    self.require_boolean(&e, "ON");
                    format!(" ON {}", e.sql)
                }
                JoinConstraint::Using(names) if keyword != "CROSS JOIN" => {
                    let mut conditions = Vec::new();
                    for name in names {
                        let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
                            self.refuse("USING form");
                            continue;
                        };
                        let name = self.fold(ident);
                        let left = self.using_side(&name, start, start..left_end);
                        let right = self.using_side(&name, left_end, left_end..right_end);
                        let (Some(left), Some(right)) = (left, right) else {
                            self.refuse("USING column not on both sides");
                            self.complete = false;
                            continue;
                        };
                        if left.ty != right.ty {
                            self.refuse("USING over different column types");
                        }
                        self.construct(format!(
                            "op:=({},{})",
                            ty_class(left.ty),
                            ty_class(right.ty)
                        ));
                        conditions.push(format!("{} = {}", left.sql, right.sql));
                        let e = E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!("COALESCE({}, {})", left.sql, right.sql),
                            ty: left.ty,
                        };
                        let frame = self.frame();
                        frame.using.retain(|u| u.name != name || u.start < start);
                        frame.using.push(UsingCol {
                            name,
                            start,
                            end: right_end,
                            e,
                        });
                    }
                    self.construct("join:USING");
                    if conditions.is_empty() {
                        String::new()
                    } else {
                        format!(" ON {}", conditions.join(" AND "))
                    }
                }
                JoinConstraint::None if keyword == "CROSS JOIN" => String::new(),
                _ => {
                    self.refuse("join constraint");
                    self.record_all(start..right_end);
                    String::new()
                }
            };
            self.construct(format!("join:{keyword}"));
            sql = format!("{sql} {keyword} {right}{condition}");
        }
        sql
    }

    fn using_side(
        &mut self,
        name: &Ident,
        start: usize,
        rels: std::ops::Range<usize>,
    ) -> Option<E> {
        let depth = self.ctx.frames.len() - 1;
        let frame = &self.ctx.frames[depth];
        if let Some(u) = frame
            .using
            .iter()
            .find(|u| &u.name == name && u.start >= start && rels.contains(&u.start))
        {
            return Some(u.e.clone());
        }
        let hits: Vec<(usize, usize)> = rels
            .flat_map(|r| {
                frame.rels[r]
                    .cols
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.name.as_ref() == Some(name))
                    .map(move |(c, _)| (r, c))
            })
            .collect();
        match hits.as_slice() {
            [(rel, col)] => Some(self.use_col(depth, *rel, *col)),
            _ => {
                for (rel, col) in hits {
                    self.use_col(depth, rel, col);
                }
                None
            }
        }
    }

    fn record_all(&mut self, rels: std::ops::Range<usize>) {
        let depth = self.ctx.frames.len() - 1;
        for rel in rels {
            for col in 0..self.ctx.frames[depth].rels[rel].cols.len() {
                self.use_col(depth, rel, col);
            }
        }
    }

    fn factor(&mut self, factor: &TableFactor) -> String {
        match factor {
            TableFactor::Table {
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
            } => {
                if args.is_some()
                    || !with_hints.is_empty()
                    || *with_ordinality
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || !index_directives.is_empty()
                    || inheritance.is_some()
                {
                    self.refuse("table modifier");
                }
                if version.is_some() {
                    self.refuse("AT or BEFORE");
                }
                if sample.is_some() {
                    self.refuse("SAMPLE");
                }
                let mut parts = Vec::new();
                for part in &name.0 {
                    match part.as_ident() {
                        Some(ident) => parts.push(self.fold(ident)),
                        None => {
                            self.refuse("IDENTIFIER()");
                            self.complete = false;
                            return self.placeholder_rel(alias);
                        }
                    }
                }
                self.object(&parts, alias)
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if *lateral {
                    self.refuse("LATERAL");
                }
                if sample.is_some() {
                    self.refuse("SAMPLE");
                }
                let saved = std::mem::take(&mut self.ctx.frames);
                let bound = self.query(subquery, Naming::Positional);
                self.ctx.frames = saved;
                let cols = match alias {
                    Some(alias) => self.rename(bound.cols, &alias.columns),
                    None => bound.cols,
                };
                let alias_name = alias.as_ref().map(|a| self.fold(&a.name));
                self.construct("from:derived");
                self.push_derived(format!("({})", bound.sql), alias_name, None, cols)
            }
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                alias,
            } => match self.pivot_query(table, aggregate_functions, value_column, value_source) {
                Some(query) if default_on_null.is_none() => {
                    let saved = std::mem::take(&mut self.ctx.frames);
                    let bound = self.query(&query, Naming::Positional);
                    self.ctx.frames = saved;
                    let cols = match alias {
                        Some(alias) => self.rename(bound.cols, &alias.columns),
                        None => bound.cols,
                    };
                    let alias_name = alias.as_ref().map(|a| self.fold(&a.name));
                    self.construct("from:PIVOT");
                    self.push_derived(format!("({})", bound.sql), alias_name, None, cols)
                }
                _ => {
                    self.refuse("PIVOT");
                    self.complete = false;
                    self.placeholder_rel(alias)
                }
            },
            _ => {
                self.refuse("table function or other FROM item");
                self.complete = false;
                self.placeholder_rel(&None)
            }
        }
    }

    // Snowflake: a PIVOT groups by every other column of the input, with one aggregate per listed value,
    // named as the value's literal is written.
    fn pivot_query(
        &mut self,
        table: &TableFactor,
        aggregates: &[ast::ExprWithAlias],
        value_column: &[Expr],
        source: &ast::PivotValueSource,
    ) -> Option<ast::Query> {
        if self.session.quoted_identifiers_ignore_case {
            return None;
        }
        let ([aggregate], [Expr::Identifier(pivot)]) = (aggregates, value_column) else {
            return None;
        };
        let Expr::Function(function) = &aggregate.expr else {
            return None;
        };
        let agg = match function.name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] if ident.quote_style.is_none() => {
                ident.value.to_ascii_uppercase()
            }
            _ => return None,
        };
        let FunctionArguments::List(list) = &function.args else {
            return None;
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(measure)))] =
            list.args.as_slice()
        else {
            return None;
        };
        let ast::PivotValueSource::List(values) = source else {
            return None;
        };
        let values: Option<Vec<&str>> = values
            .iter()
            .map(|v| match v.alias {
                None => string_value(&v.expr),
                Some(_) => None,
            })
            .collect();
        let values = values?;
        let distinct: BTreeSet<&str> = values.iter().copied().collect();
        if aggregate.alias.is_some()
            || !matches!(agg.as_str(), "SUM" | "MIN" | "MAX" | "AVG" | "COUNT")
            || list.duplicate_treatment.is_some()
            || !list.clauses.is_empty()
            || function.over.is_some()
            || function.filter.is_some()
            || !function.within_group.is_empty()
            || !matches!(function.parameters, FunctionArguments::None)
            || values.is_empty()
            || distinct.len() != values.len()
            || values.iter().any(|v| v.contains(['"', '\\', '\'']))
        {
            return None;
        }
        let (pivot, measure) = (self.fold(pivot), self.fold(measure));
        self.ctx.frames.push(Frame::default());
        self.factor(table);
        let frame = self.ctx.frames.pop().expect("pushed above");
        let [rel] = frame.rels.as_slice() else {
            return None;
        };
        let names: Option<Vec<Ident>> = rel.cols.iter().map(|c| c.name.clone()).collect();
        let names = names?;
        if !names.contains(&pivot) || !names.contains(&measure) || pivot == measure {
            return None;
        }
        let others: Vec<String> = names
            .iter()
            .filter(|n| **n != pivot && **n != measure)
            .map(|n| quote(&n.0))
            .collect();
        if others.is_empty() {
            return None;
        }
        let aggregates: Vec<String> = values
            .iter()
            .map(|v| {
                let literal = string_literal(v);
                format!(
                    "{agg}(CASE WHEN {} = {literal} THEN {} END) AS {}",
                    quote(&pivot.0),
                    quote(&measure.0),
                    quote(&literal)
                )
            })
            .collect();
        let sql = format!(
            "SELECT {others}, {aggregates} FROM pivot_input GROUP BY {others}",
            others = others.join(", "),
            aggregates = aggregates.join(", "),
        );
        let Statement::Query(mut query) =
            Parser::parse_sql(&SnowflakeDialect {}, &sql).ok()?.pop()?
        else {
            return None;
        };
        let SetExpr::Select(select) = query.body.as_mut() else {
            return None;
        };
        let [from] = select.from.as_mut_slice() else {
            return None;
        };
        from.relation = table.clone();
        Some(*query)
    }

    fn placeholder_rel(&mut self, alias: &Option<ast::TableAlias>) -> String {
        let alias = alias
            .as_ref()
            .map(|a| self.fold(&a.name))
            .unwrap_or(Ident(String::new()));
        let sql = self.fresh("r");
        self.frame().rels.push(Rel {
            sql: sql.clone(),
            alias,
            path: None,
            cols: Vec::new(),
        });
        sql
    }

    fn push_derived(
        &mut self,
        source: String,
        alias: Option<Ident>,
        path: Option<[Ident; 3]>,
        cols: Vec<OutCol>,
    ) -> String {
        let sql = self.fresh("r");
        let cols = cols
            .into_iter()
            .enumerate()
            .map(|(i, c)| RelCol {
                key: c.key,
                name: c.name,
                ty: c.ty,
                bad_type: None,
                sql: format!("k{}", i + 1),
                base: None,
                protected: false,
                collation: None,
            })
            .collect();
        let alias = alias
            .or_else(|| path.as_ref().map(|p| p[2].clone()))
            .unwrap_or(Ident(String::new()));
        let path = path.filter(|p| p[2] == alias);
        self.frame().rels.push(Rel {
            sql: sql.clone(),
            alias,
            path,
            cols,
        });
        format!("{source} AS {sql}")
    }

    fn object(&mut self, parts: &[Ident], alias: &Option<ast::TableAlias>) -> String {
        if let [name] = parts {
            if self.ctx.defining.contains(name) {
                self.refuse("CTE body that names its own CTE");
            }
            let found = self
                .ctx
                .ctes
                .iter()
                .rev()
                .flat_map(|level| level.iter().rev())
                .find(|cte| &cte.name == name)
                .map(|cte| (cte.sql.clone(), cte.cols.clone()));
            if let Some((sql, cols)) = found {
                let cols = match alias {
                    Some(alias) => self.rename(cols, &alias.columns),
                    None => cols,
                };
                let alias_name = Some(
                    alias
                        .as_ref()
                        .map(|a| self.fold(&a.name))
                        .unwrap_or_else(|| name.clone()),
                );
                self.construct("from:cte");
                return self.push_derived(sql, alias_name, None, cols);
            }
        }
        let candidates: Vec<[Ident; 3]> = match parts {
            [name] => self
                .ctx
                .search_path
                .iter()
                .map(|[db, schema]| [db.clone(), schema.clone(), name.clone()])
                .collect(),
            [schema, name] => match &self.ctx.database {
                Some(db) => vec![[db.clone(), schema.clone(), name.clone()]],
                None => Vec::new(),
            },
            [db, schema, name] => vec![[db.clone(), schema.clone(), name.clone()]],
            _ => Vec::new(),
        };
        let display = parts
            .iter()
            .map(|p| p.0.as_str())
            .collect::<Vec<_>>()
            .join(".");
        for path in candidates {
            match self.catalog.lookup(&path) {
                Lookup::Absent => continue,
                Lookup::Unknown | Lookup::Unmirrored => {
                    self.refuse(format!("object not mirrored:{display}"));
                    self.complete = false;
                    return self.placeholder_rel(alias);
                }
                Lookup::Table(table) => return self.table(table, path, alias),
                Lookup::View(view) => return self.view(view, path, alias),
            }
        }
        self.refuse(format!("unresolved object:{display}"));
        self.complete = false;
        self.placeholder_rel(alias)
    }

    fn table(
        &mut self,
        table: TableDef,
        path: [Ident; 3],
        alias: &Option<ast::TableAlias>,
    ) -> String {
        let mut seen = BTreeSet::new();
        for column in &table.columns {
            if !seen.insert(column.name.0.to_lowercase()) {
                self.refuse("column names that differ only in case");
            }
        }
        let mut cols: Vec<RelCol> = table
            .columns
            .iter()
            .map(|c| {
                let parsed = SqlType::parse(&c.source_type, self.session.timestamp_mapping);
                let representable = parsed.filter(|t| t.duckdb().is_some());
                RelCol {
                    key: false,
                    name: Some(c.name.clone()),
                    ty: representable.map_or(Ty::Refused, Ty::Of),
                    bad_type: representable.is_none().then(|| c.source_type.clone()),
                    sql: quote(&c.name.0),
                    base: Some(ColumnRef {
                        table: table.table.clone(),
                        column: c.name.clone(),
                    }),
                    protected: c.protected,
                    collation: c.collation.clone(),
                }
            })
            .collect();
        let alias_name = match alias {
            Some(a) => {
                if !a.columns.is_empty() {
                    if a.columns.len() == cols.len()
                        && a.columns.iter().all(|c| c.data_type.is_none())
                    {
                        for (col, name) in cols.iter_mut().zip(&a.columns) {
                            col.name = Some(self.fold(&name.name));
                        }
                    } else {
                        self.refuse("column alias list");
                    }
                }
                self.fold(&a.name)
            }
            None => path[2].clone(),
        };
        let sql = self.fresh("r");
        self.frame().rels.push(Rel {
            sql: sql.clone(),
            alias: alias_name,
            path: alias.is_none().then_some(path),
            cols,
        });
        self.construct("from:table");
        format!("{} AS {sql}", quote(&table.engine_relation))
    }

    fn view(&mut self, view: ViewDef, path: [Ident; 3], alias: &Option<ast::TableAlias>) -> String {
        if view.secure {
            self.refuse("secure view");
            self.complete = false;
            return self.placeholder_rel(alias);
        }
        if self.views.contains(&view.table) || self.views.len() >= MAX_VIEW_DEPTH {
            self.refuse("view nesting");
            self.complete = false;
            return self.placeholder_rel(alias);
        }
        if !escapes_agree(&view.query) {
            self.refuse("string escape");
            self.complete = false;
            return self.placeholder_rel(alias);
        }
        let query = match Parser::parse_sql(&SnowflakeDialect {}, &view.query) {
            Ok(statements) => match <[Statement; 1]>::try_from(statements) {
                Ok([Statement::Query(query)]) => query,
                _ => {
                    self.refuse("view text");
                    self.complete = false;
                    return self.placeholder_rel(alias);
                }
            },
            Err(_) => {
                self.refuse("view text");
                self.complete = false;
                return self.placeholder_rel(alias);
            }
        };
        let saved = std::mem::replace(
            &mut self.ctx,
            Ctx {
                database: Some(path[0].clone()),
                search_path: vec![[path[0].clone(), path[1].clone()]],
                ..Ctx::default()
            },
        );
        self.views.push(view.table.clone());
        let bound = self.query(&query, Naming::Positional);
        self.views.pop();
        self.ctx = saved;
        let mut cols = bound.cols;
        if let Some(names) = &view.columns {
            if names.len() == cols.len() {
                for (col, name) in cols.iter_mut().zip(names) {
                    col.name = Some(name.clone());
                }
            } else {
                self.refuse("view column list");
            }
        }
        let alias_name = alias.as_ref().map(|a| self.fold(&a.name));
        let cols = match alias {
            Some(a) => self.rename(cols, &a.columns),
            None => cols,
        };
        self.construct("from:view");
        let path = alias.is_none().then_some(path);
        self.push_derived(format!("({})", bound.sql), alias_name, path, cols)
    }

    fn use_col(&mut self, depth: usize, rel: usize, col: usize) -> E {
        self.reached(depth);
        let rel = &self.ctx.frames[depth].rels[rel];
        let c = rel.cols[col].clone();
        let sql = format!("{}.{}", rel.sql, c.sql);
        if let Some(base) = &c.base {
            self.columns.insert(base.clone());
            if c.protected {
                self.protected.insert(base.clone());
            }
        }
        if let Some(collation) = &c.collation {
            self.refuse(format!("collation:{collation}"));
            return E::refused();
        }
        if let Some(text) = &c.bad_type {
            self.refuse(format!("type:{text}"));
            return E::refused();
        }
        E {
            sql,
            ty: c.ty,
            guarded: false,
            nesting: Nesting::default(),
        }
    }

    fn reached(&mut self, depth: usize) {
        self.deepest = Some(self.deepest.map_or(depth, |d| d.max(depth)));
        let outside_aggregate = !self.aggregating.contains(&depth);
        let frame = &mut self.ctx.frames[depth];
        if outside_aggregate
            && matches!(
                frame.clause,
                Some(Clause::Projection | Clause::Grouped | Clause::Order)
            )
        {
            frame.ungrouped = true;
        }
    }

    fn unresolved(&mut self, display: &str) -> E {
        if !self.quiet {
            self.refuse(format!("unresolved column:{display}"));
            self.complete = false;
        }
        E::refused()
    }

    fn column(&mut self, parts: &[ast::Ident]) -> E {
        self.nesting.columns = true;
        let names: Vec<Ident> = parts.iter().map(|p| self.fold(p)).collect();
        let display = names
            .iter()
            .map(|n| n.0.as_str())
            .collect::<Vec<_>>()
            .join(".");
        let (qualifier, name) = names.split_at(names.len() - 1);
        let name = &name[0];
        let top = self.ctx.frames.len();
        for depth in (0..top).rev() {
            let frame = &self.ctx.frames[depth];
            let mut hits = Vec::new();
            if qualifier.is_empty() {
                let merged: Vec<usize> = frame
                    .using
                    .iter()
                    .enumerate()
                    .filter(|(_, u)| &u.name == name)
                    .map(|(i, _)| i)
                    .collect();
                for &u in &merged {
                    hits.push(Hit::Using(u));
                }
                for (r, rel) in frame.rels.iter().enumerate() {
                    let covered = merged
                        .iter()
                        .any(|&u| (frame.using[u].start..frame.using[u].end).contains(&r));
                    if covered {
                        continue;
                    }
                    for (c, col) in rel.cols.iter().enumerate() {
                        if col.name.as_ref() == Some(name) {
                            hits.push(Hit::Col(r, c));
                        }
                    }
                }
            } else {
                for (r, rel) in frame.rels.iter().enumerate() {
                    if qualifies(rel, qualifier) {
                        for (c, col) in rel.cols.iter().enumerate() {
                            if col.name.as_ref() == Some(name) {
                                hits.push(Hit::Col(r, c));
                            }
                        }
                    }
                }
            }
            let alias = if qualifier.is_empty() && depth == top - 1 {
                match frame.clause {
                    Some(Clause::Projection | Clause::Filter | Clause::Grouped | Clause::Order) => {
                        frame
                            .aliases
                            .iter()
                            .rev()
                            .find(|(alias, _, _)| alias == name)
                            .map(|(_, e, index)| (e.clone(), *index))
                    }
                    _ => None,
                }
            } else {
                None
            };
            let found = match hits.as_slice() {
                [] => None,
                [Hit::Using(u)] => {
                    let e = frame.using[*u].e.clone();
                    self.reached(depth);
                    Some(e)
                }
                [Hit::Col(r, c)] => Some(self.use_col(depth, *r, *c)),
                _ => {
                    let cols: Vec<(usize, usize)> = hits
                        .iter()
                        .filter_map(|h| match h {
                            Hit::Col(r, c) => Some((*r, *c)),
                            Hit::Using(_) => None,
                        })
                        .collect();
                    for (r, c) in cols {
                        self.use_col(depth, r, c);
                    }
                    self.refuse(format!("ambiguous column:{display}"));
                    return E::refused();
                }
            };
            match (found, alias) {
                (None, None) => continue,
                (None, Some((alias, index))) => {
                    self.construct("name:select alias");
                    if self.ctx.frames[depth].windowed_items.contains(&index) {
                        self.ctx.frames[depth].windows += 1;
                        if self.window_definition > 0 {
                            self.refuse("window function inside a window definition");
                        }
                    }
                    return alias;
                }
                (Some(e), None) => return e,
                (Some(e), Some((alias, _))) => {
                    if alias.sql != e.sql {
                        self.refuse(format!("name is both a column and an alias:{display}"));
                        return E::refused();
                    }
                    return e;
                }
            }
        }
        self.unresolved(&display)
    }

    fn expr(&mut self, expr: &Expr) -> E {
        let before = self.guards;
        let outer = std::mem::take(&mut self.nesting);
        let mut e = self.bind(expr);
        e.guarded |= self.guards != before;
        self.guards += usize::from(e.guarded);
        e.nesting = e.nesting.max(self.nesting);
        self.nesting = outer.max(e.nesting);
        e
    }

    fn bind(&mut self, expr: &Expr) -> E {
        match expr {
            Expr::Identifier(ident) => self.column(std::slice::from_ref(ident)),
            Expr::CompoundIdentifier(parts) => self.column(parts),
            Expr::Nested(inner) => {
                let e = self.expr(inner);
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({})", e.sql),
                    ty: e.ty,
                }
            }
            Expr::Value(v) => self.literal(&v.value),
            Expr::TypedString(typed) => {
                let text = match &typed.value.value {
                    Value::SingleQuotedString(s) => Some(s.clone()),
                    _ => None,
                };
                let ty =
                    SqlType::parse(&typed.data_type.to_string(), self.session.timestamp_mapping);
                match (text, ty) {
                    (Some(text), Some(ty @ (SqlType::Date | SqlType::TimestampNtz { .. })))
                        if iso_temporal(&text, ty, 9) && ntz_value_fits(ty, Some(&text)) =>
                    {
                        self.construct(format!("literal:{}", ty.class()));
                        E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!(
                                "CAST({} AS {})",
                                string_literal(&text),
                                ty.duckdb().expect("DATE and NTZ map")
                            ),
                            ty: Ty::Of(ty),
                        }
                    }
                    _ => {
                        self.refuse(format!("typed literal:{}", typed.data_type));
                        E::refused()
                    }
                }
            }
            Expr::UnaryOp { op, expr } => {
                let e = self.expr(expr);
                match (op, e.ty) {
                    (_, Ty::Refused) => E::refused(),
                    (UnaryOperator::Not, Ty::Of(SqlType::Boolean) | Ty::Null) => {
                        self.construct("op:NOT");
                        E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!("(NOT {})", e.sql),
                            ty: Ty::Of(SqlType::Boolean),
                        }
                    }
                    (UnaryOperator::Minus, Ty::Of(SqlType::Number { .. } | SqlType::Float)) => {
                        self.construct(format!("op:neg({})", ty_class(e.ty)));
                        E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!("(-{})", e.sql),
                            ty: e.ty,
                        }
                    }
                    (UnaryOperator::Plus, Ty::Of(SqlType::Number { .. } | SqlType::Float)) => e,
                    _ => {
                        self.refuse(format!("op:{op}({})", ty_class(e.ty)));
                        E::refused()
                    }
                }
            }
            Expr::BinaryOp { left, op, right } => {
                let mut l = self.expr(left);
                let mut r = self.expr(right);
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) {
                    l = self.temporal_literal(l, left, r.ty);
                    r = self.temporal_literal(r, right, l.ty);
                }
                self.binary(l, op, r)
            }
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                let e = self.expr(inner);
                let not = if matches!(expr, Expr::IsNotNull(_)) {
                    " NOT"
                } else {
                    ""
                };
                self.construct("op:IS NULL");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} IS{not} NULL)", e.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::IsTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsNotFalse(inner) => {
                let e = self.expr(inner);
                if !matches!(e.ty, Ty::Of(SqlType::Boolean) | Ty::Null | Ty::Refused) {
                    self.refuse(format!("IS TRUE on {}", ty_class(e.ty)));
                }
                let test = match expr {
                    Expr::IsTrue(_) => "IS TRUE",
                    Expr::IsFalse(_) => "IS FALSE",
                    Expr::IsNotTrue(_) => "IS NOT TRUE",
                    _ => "IS NOT FALSE",
                };
                self.construct(format!("op:{test}"));
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} {test})", e.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                let (a, b) = (self.expr(a), self.expr(b));
                let not = if matches!(expr, Expr::IsNotDistinctFrom(..)) {
                    " NOT"
                } else {
                    ""
                };
                self.compare_check(&a, &b, &format!("IS{not} DISTINCT FROM"));
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} IS{not} DISTINCT FROM {})", a.sql, b.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::In {
                expr: inner,
                target,
                negated,
                global,
            } => {
                let e = self.expr(inner);
                let not = if *negated { "NOT " } else { "" };
                if *global {
                    self.refuse("GLOBAL IN");
                }
                match target {
                    ast::InTarget::List(list) => {
                        let items: Vec<E> = list
                            .iter()
                            .map(|i| {
                                let item = self.expr(i);
                                self.temporal_literal(item, i, e.ty)
                            })
                            .collect();
                        for item in &items {
                            self.compare_check(&e, item, "IN");
                        }
                        let list: Vec<String> = items.into_iter().map(|i| i.sql).collect();
                        E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!("({} {not}IN ({}))", e.sql, list.join(", ")),
                            ty: Ty::Of(SqlType::Boolean),
                        }
                    }
                    ast::InTarget::Subquery(query) => {
                        let bound = self.subquery(query);
                        match bound.cols.as_slice() {
                            [col] => {
                                let item = E {
                                    guarded: false,
                                    nesting: Nesting::default(),
                                    sql: String::new(),
                                    ty: col.ty,
                                };
                                self.compare_check(&e, &item, "IN subquery");
                            }
                            _ => self.refuse("IN subquery arity"),
                        }
                        E {
                            guarded: false,
                            nesting: Nesting::default(),
                            sql: format!("({} {not}IN ({}))", e.sql, bound.sql),
                            ty: Ty::Of(SqlType::Boolean),
                        }
                    }
                    _ => {
                        self.refuse("IN target");
                        self.complete = false;
                        E::refused()
                    }
                }
            }
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let (e, lo, hi) = (self.expr(inner), self.expr(low), self.expr(high));
                let lo = self.temporal_literal(lo, low, e.ty);
                let hi = self.temporal_literal(hi, high, e.ty);
                self.compare_check(&e, &lo, "BETWEEN");
                self.compare_check(&e, &hi, "BETWEEN");
                let not = if *negated { "NOT " } else { "" };
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} {not}BETWEEN {} AND {})", e.sql, lo.sql, hi.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::Like {
                negated,
                any,
                expr: inner,
                pattern,
                escape_char,
            }
            | Expr::ILike {
                negated,
                any,
                expr: inner,
                pattern,
                escape_char,
            } => {
                let keyword = if matches!(expr, Expr::Like { .. }) {
                    "LIKE"
                } else {
                    "ILIKE"
                };
                let (e, p) = (self.expr(inner), self.expr(pattern));
                let escape = escape_char.as_ref().map(|c| self.expr(c));
                if *any {
                    self.refuse(format!("{keyword} ANY"));
                }
                for operand in [&e, &p].into_iter().chain(escape.as_ref()) {
                    if !matches!(
                        operand.ty,
                        Ty::Of(SqlType::Varchar) | Ty::Null | Ty::Refused
                    ) {
                        self.refuse(format!("{keyword} on {}", ty_class(operand.ty)));
                    }
                }
                let not = if *negated { "NOT " } else { "" };
                let escape_sql = match &escape {
                    Some(c) => {
                        self.construct(format!("op:{keyword} ESCAPE"));
                        format!(" ESCAPE {}", c.sql)
                    }
                    None => {
                        self.construct(format!("op:{keyword}"));
                        String::new()
                    }
                };
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} {not}{keyword} {}{escape_sql})", e.sql, p.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand = operand.as_ref().map(|o| self.expr(o));
                let mut ty = Ty::Null;
                let mut sql = String::from("CASE");
                if let Some(o) = &operand {
                    sql.push_str(&format!(" {}", o.sql));
                }
                let mut branches = Vec::new();
                for when in conditions {
                    let c = self.expr(&when.condition);
                    match &operand {
                        Some(o) => self.compare_check(o, &c, "CASE"),
                        None => self.require_boolean(&c, "CASE WHEN"),
                    }
                    let r = self.expr(&when.result);
                    branches.push(r.ty);
                    sql.push_str(&format!(" WHEN {} THEN {}", c.sql, r.sql));
                }
                if let Some(other) = else_result {
                    let r = self.expr(other);
                    branches.push(r.ty);
                    sql.push_str(&format!(" ELSE {}", r.sql));
                }
                sql.push_str(" END");
                for branch in branches {
                    ty = self.unify_or_refuse(ty, branch, "CASE");
                }
                self.construct(format!("op:CASE({})", ty_class(ty)));
                E {
                    sql,
                    ty,
                    guarded: false,
                    nesting: Nesting::default(),
                }
            }
            Expr::Cast {
                kind,
                expr: inner,
                data_type,
                format,
            } => {
                let e = self.expr(inner);
                if format.is_some() {
                    self.refuse("CAST FORMAT");
                }
                let lenient = match kind {
                    CastKind::Cast | CastKind::DoubleColon => false,
                    CastKind::TryCast => true,
                    CastKind::SafeCast => {
                        self.refuse("SAFE_CAST");
                        return E::refused();
                    }
                };
                self.cast(
                    e,
                    &data_type.to_string(),
                    lenient,
                    string_value(inner),
                    constant_text(inner),
                )
            }
            Expr::Function(function) => self.function(function),
            Expr::Exists { subquery, negated } => {
                let bound = self.subquery(subquery);
                let not = if *negated { "NOT " } else { "" };
                self.construct("op:EXISTS");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({not}EXISTS ({}))", bound.sql),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Expr::Subquery(query) => {
                let single_row = single_row_aggregate(query);
                let bound = self.subquery(query);
                if !single_row {
                    self.refuse("scalar subquery that may return several rows");
                }
                let ty = match bound.cols.as_slice() {
                    [col] => col.ty,
                    _ => {
                        self.refuse("scalar subquery arity");
                        Ty::Refused
                    }
                };
                self.construct("op:scalar subquery");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({})", bound.sql),
                    ty,
                }
            }
            Expr::Ceil { expr: inner, field } | Expr::Floor { expr: inner, field } => {
                let name = if matches!(expr, Expr::Ceil { .. }) {
                    "CEIL"
                } else {
                    "FLOOR"
                };
                let e = self.expr(inner);
                if !matches!(
                    field,
                    ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime)
                ) {
                    self.refuse(format!("function:{name} with scale"));
                    return E::refused();
                }
                self.rounding(name, e)
            }
            Expr::Substring {
                expr: inner,
                substring_from: Some(from),
                substring_for,
                ..
            } => {
                let mut args = vec![self.expr(inner), self.expr(from)];
                if let Some(length) = substring_for {
                    args.push(self.expr(length));
                }
                self.builtin("SUBSTR", args)
            }
            Expr::Trim {
                expr: inner,
                trim_where: None,
                trim_what: None,
                trim_characters: None,
            } => {
                let args = vec![self.expr(inner)];
                self.builtin("TRIM", args)
            }
            Expr::Collate { expr: inner, .. } => {
                self.expr(inner);
                self.refuse("COLLATE");
                E::refused()
            }
            Expr::JsonAccess { value, path } => {
                self.expr(value);
                for elem in &path.path {
                    if let ast::JsonPathElem::Bracket { key }
                    | ast::JsonPathElem::ColonBracket { key } = elem
                    {
                        self.expr(key);
                    }
                }
                self.refuse("semi-structured path");
                E::refused()
            }
            other => self.fallback(other),
        }
    }

    fn builtin(&mut self, name: &str, args: Vec<E>) -> E {
        if args.iter().any(|e| e.ty == Ty::Refused) {
            return E::refused();
        }
        let types: Vec<String> = args.iter().map(|e| ty_class(e.ty)).collect();
        let key = format!("fn:{name}({})", types.join(","));
        match self.known_function(name, &args, &[], Call::default()) {
            Some(e) => {
                self.construct(key);
                e
            }
            None => {
                self.refuse(format!("function:{name}({})", types.join(",")));
                E::refused()
            }
        }
    }

    fn fallback(&mut self, expr: &Expr) -> E {
        let mut names = Names { paths: Vec::new() };
        let _ = expr.visit(&mut names);
        self.complete = false;
        let quiet = std::mem::replace(&mut self.quiet, true);
        for path in &names.paths {
            self.column(path);
        }
        self.quiet = quiet;
        self.refuse(format!("expression:{}", variant_name(expr)));
        E::refused()
    }

    fn subquery(&mut self, query: &ast::Query) -> Bound {
        self.nesting.subquery = true;
        self.query(query, Naming::Positional)
    }

    fn literal(&mut self, value: &Value) -> E {
        match value {
            Value::Number(text, _) => {
                if text.contains(['e', 'E']) {
                    self.construct("literal:FLOAT");
                    return E {
                        guarded: false,
                        nesting: Nesting::default(),
                        sql: format!("CAST({} AS DOUBLE)", string_literal(text)),
                        ty: Ty::Of(SqlType::Float),
                    };
                }
                let (int, frac) = text.split_once('.').unwrap_or((text, ""));
                let int = int.trim_start_matches('0');
                // Snowflake: a decimal literal is typed without its trailing fractional zeros,
                // so 10.00 is NUMBER(2,0) and 10.00 / 3 has scale 6, not 8.
                let frac = frac.trim_end_matches('0');
                let scale = frac.len();
                let precision = int.len().max(1) + scale;
                if precision > 38 {
                    self.refuse("numeric literal over 38 digits");
                    return E::refused();
                }
                let ty = SqlType::Number {
                    precision: precision as u8,
                    scale: scale as u8,
                };
                self.construct(format!("literal:{}", ty.class()));
                let digits = if frac.is_empty() {
                    if int.is_empty() { "0" } else { int }.to_string()
                } else {
                    format!("{int}.{frac}")
                };
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!(
                        "CAST({} AS {})",
                        string_literal(&digits),
                        ty.duckdb().expect("NUMBER maps")
                    ),
                    ty: Ty::Of(ty),
                }
            }
            Value::SingleQuotedString(text)
            | Value::DollarQuotedString(ast::DollarQuotedString { value: text, .. }) => {
                self.construct("literal:VARCHAR");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: string_literal(text),
                    ty: Ty::Of(SqlType::Varchar),
                }
            }
            Value::Boolean(b) => {
                self.construct("literal:BOOLEAN");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: if *b { "TRUE" } else { "FALSE" }.into(),
                    ty: Ty::Of(SqlType::Boolean),
                }
            }
            Value::Null => E {
                guarded: false,
                nesting: Nesting::default(),
                sql: "NULL".into(),
                ty: Ty::Null,
            },
            Value::Placeholder(name) => {
                if name.starts_with('$') {
                    self.complete = false;
                }
                self.refuse("bind variable");
                E::refused()
            }
            other => {
                let kind = format!("{other:?}");
                let kind = kind
                    .split(|c: char| !c.is_alphanumeric())
                    .next()
                    .unwrap_or_default();
                self.refuse(format!("literal:{kind}"));
                E::refused()
            }
        }
    }

    // Snowflake: compares a DATE or TIMESTAMP_NTZ with a text value by casting the text to the other
    // side's type. A literal in ISO form casts the same way in DuckDB.
    fn temporal_literal(&mut self, e: E, expr: &Expr, other: Ty) -> E {
        let target = match other.compared_as() {
            Ty::Of(t @ (SqlType::Date | SqlType::TimestampNtz { .. })) => t,
            _ => return e,
        };
        match string_value(expr) {
            Some(text) if e.ty == Ty::Of(SqlType::Varchar) && iso_temporal(text, target, 6) => {
                self.cast(e, &target.to_string(), false, Some(text), Some(text))
            }
            _ => e,
        }
    }

    fn compare_check(&mut self, a: &E, b: &E, what: &str) {
        if a.ty == Ty::Refused || b.ty == Ty::Refused {
            return;
        }
        let date_and_timestamp = matches!(
            (a.ty.compared_as(), b.ty.compared_as()),
            (Ty::Of(SqlType::Date), Ty::Of(SqlType::TimestampNtz { .. }))
                | (Ty::Of(SqlType::TimestampNtz { .. }), Ty::Of(SqlType::Date))
        );
        if comparable(a.ty, b.ty) || date_and_timestamp {
            self.construct(format!("op:{what}({},{})", ty_class(a.ty), ty_class(b.ty)));
        } else {
            self.refuse(format!("op:{what}({},{})", ty_class(a.ty), ty_class(b.ty)));
        }
    }

    fn unify_or_refuse(&mut self, a: Ty, b: Ty, what: &str) -> Ty {
        if a == Ty::Refused || b == Ty::Refused {
            return Ty::Refused;
        }
        match unify(a, b) {
            Some(ty) => ty,
            None => {
                self.refuse(format!("{what} over {} and {}", ty_class(a), ty_class(b)));
                Ty::Refused
            }
        }
    }

    fn binary(&mut self, l: E, op: &BinaryOperator, r: E) -> E {
        let boolean = Ty::Of(SqlType::Boolean);
        if l.ty == Ty::Refused || r.ty == Ty::Refused {
            return E::refused();
        }
        match op {
            BinaryOperator::And | BinaryOperator::Or => {
                for side in [&l, &r] {
                    if !matches!(side.ty, Ty::Of(SqlType::Boolean) | Ty::Null) {
                        self.refuse(format!("op:{op} on {}", ty_class(side.ty)));
                    }
                }
                self.construct(format!("op:{op}"));
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} {op} {})", l.sql, r.sql),
                    ty: boolean,
                }
            }
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => {
                self.compare_check(&l, &r, &op.to_string());
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} {op} {})", l.sql, r.sql),
                    ty: boolean,
                }
            }
            BinaryOperator::StringConcat => {
                for side in [&l, &r] {
                    if !matches!(side.ty, Ty::Of(SqlType::Varchar) | Ty::Null) {
                        self.refuse(format!("op:|| on {}", ty_class(side.ty)));
                    }
                }
                self.construct("op:||(VARCHAR,VARCHAR)");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("({} || {})", l.sql, r.sql),
                    ty: Ty::Of(SqlType::Varchar),
                }
            }
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => self.arithmetic(l, op, r),
            _ => {
                self.refuse(format!("op:{op}"));
                E::refused()
            }
        }
    }

    fn arithmetic(&mut self, l: E, op: &BinaryOperator, r: E) -> E {
        let key = format!("op:{op}({},{})", ty_class(l.ty), ty_class(r.ty));
        let arith = match op {
            BinaryOperator::Plus | BinaryOperator::Minus => Arith::Add,
            BinaryOperator::Multiply => Arith::Multiply,
            BinaryOperator::Divide => Arith::Divide,
            _ => Arith::Modulo,
        };
        let numeric = |t: Ty| {
            matches!(
                t,
                Ty::Of(SqlType::Number { .. } | SqlType::Float) | Ty::Null
            )
        };
        if !numeric(l.ty) || !numeric(r.ty) {
            self.refuse(key);
            return E::refused();
        }
        if l.ty == Ty::Null || r.ty == Ty::Null {
            self.construct(key);
            return E {
                guarded: false,
                nesting: Nesting::default(),
                sql: "NULL".into(),
                ty: Ty::Null,
            };
        }
        match (number(l.ty), number(r.ty)) {
            (Some(a), Some(b)) => {
                let (precision, scale) = number_result(arith, a, b);
                let ty = Ty::Of(SqlType::Number { precision, scale });
                let sql = match arith {
                    Arith::Add => format!("({} {op} {})", l.sql, r.sql),
                    Arith::Multiply => {
                        let product = format!(
                            "(CAST({} AS DECIMAL(38,{})) * CAST({} AS DECIMAL(38,{})))",
                            l.sql, a.1, r.sql, b.1
                        );
                        if a.1 + b.1 == scale {
                            product
                        } else {
                            format!("CAST({product} AS DECIMAL(38,{scale}))")
                        }
                    }
                    Arith::Modulo => self.checked_divisor(&l, "%", &r),
                    Arith::Divide
                        if l.nesting.repeats.max(r.nesting.repeats) < MAX_INLINE_REPEATS =>
                    {
                        if l.sql.len() + r.sql.len() > MAX_DIVISION_OPERAND {
                            self.refuse("nested division");
                            return E::refused();
                        }
                        self.guards += 1;
                        self.repeated(&l);
                        self.repeated(&r);
                        exact_divide(&l.sql, a.1, &r.sql, b.1, scale, true)
                    }
                    Arith::Divide => {
                        self.guards += 1;
                        let captured =
                            r.nesting.repeats < MAX_INLINE_REPEATS && !r.nesting.subquery;
                        if captured {
                            self.repeated(&r);
                        }
                        let tested = if constant(&r) {
                            Some(&r)
                        } else {
                            (!captured && constant(&l)).then_some(&l)
                        };
                        if tested.is_some_and(|e| !self.null_tested(e)) {
                            self.refuse("nested division");
                            "NULL".into()
                        } else {
                            exact_divide_once(&l, a.1, &r, b.1, scale, captured)
                        }
                    }
                };
                self.construct(key);
                E {
                    sql,
                    ty,
                    guarded: false,
                    nesting: Nesting::default(),
                }
            }
            _ if arith == Arith::Modulo => {
                self.refuse(key);
                E::refused()
            }
            _ => {
                self.construct(key);
                let l = E {
                    sql: format!("CAST({} AS DOUBLE)", l.sql),
                    ..l
                };
                let r = E {
                    sql: format!("CAST({} AS DOUBLE)", r.sql),
                    ..r
                };
                let sql = if arith == Arith::Divide {
                    self.checked_divisor(&l, "/", &r)
                } else {
                    format!("({} {op} {})", l.sql, r.sql)
                };
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql,
                    ty: Ty::Of(SqlType::Float),
                }
            }
        }
    }

    fn cast(
        &mut self,
        e: E,
        target: &str,
        lenient: bool,
        literal: Option<&str>,
        constant: Option<&str>,
    ) -> E {
        if e.ty == Ty::Refused {
            return E::refused();
        }
        let upper = target.to_ascii_uppercase();
        let to = SqlType::parse(target, self.session.timestamp_mapping);
        let sized_text = to == Some(SqlType::Varchar) && upper.contains('(');
        let cast = if lenient { "TRY_CAST" } else { "CAST" };
        let key = format!(
            "{}({}->{})",
            cast.to_ascii_lowercase(),
            ty_class(e.ty),
            to.map(|t| t.class()).unwrap_or(upper.clone())
        );
        let Some(to) = to.filter(|t| t.duckdb().is_some() && !sized_text) else {
            self.refuse(key);
            return E::refused();
        };
        let from = match e.ty {
            Ty::Of(from) => from,
            Ty::WallClock | Ty::DayBucket => {
                let ty = match to {
                    SqlType::TimestampNtz { precision } if precision >= 6 && !lenient => e.ty,
                    SqlType::Date if e.ty == Ty::DayBucket && !lenient => Ty::Of(to),
                    _ => {
                        self.refuse(key);
                        return E::refused();
                    }
                };
                self.construct(key);
                return E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("CAST({} AS {})", e.sql, to.duckdb().expect("checked")),
                    ty,
                };
            }
            Ty::Null | Ty::Refused => {
                self.construct(key);
                return E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("CAST(NULL AS {})", to.duckdb().expect("checked")),
                    ty: Ty::Of(to),
                };
            }
        };
        use SqlType::*;
        let allowed = matches!(
            (from, to),
            (Number { .. } | Float | Varchar, Number { .. } | Float)
                | (Number { .. } | Varchar | Boolean | Date, Varchar)
                | (Varchar | TimestampNtz { .. }, Date)
                | (Varchar | Date | TimestampNtz { .. }, TimestampNtz { .. })
                | (Varchar | Number { .. }, Boolean)
                | (Boolean, Boolean)
                | (Date, Date)
        );
        let fits = match from {
            Date => true,
            Varchar if matches!(to, Date | TimestampNtz { .. }) => {
                constant
                    .is_none_or(|text| iso_temporal(text, to, 9) && ntz_value_fits(to, Some(text)))
                    && ntz_value_fits(to, literal)
            }
            Varchar => ntz_value_fits(to, literal),
            _ => ntz_value_fits(to, Some("")),
        };
        if !allowed || !fits || (lenient && from != Varchar) {
            self.refuse(key);
            return E::refused();
        }
        self.construct(key);
        let sql = if from == Varchar && to == Boolean {
            let fallback = if lenient {
                "NULL"
            } else {
                "error('Boolean value is not recognized')"
            };
            self.guards += 1;
            self.once(&e, |v| {
                format!(
                    "CASE WHEN {v} IS NULL THEN NULL WHEN lower(trim({v}, ' ')) IN ('true', 't', 'yes', 'y', 'on', '1') THEN TRUE WHEN lower(trim({v}, ' ')) IN ('false', 'f', 'no', 'n', 'off', '0') THEN FALSE ELSE {fallback} END"
                )
            })
        } else if from == Varchar && constant.is_none() && matches!(to, Date | TimestampNtz { .. })
        {
            self.guards += 1;
            self.once(&e, |v| iso_text_cast(v, to))
        } else {
            format!("{cast}({} AS {})", e.sql, to.duckdb().expect("checked"))
        };
        E {
            guarded: false,
            nesting: Nesting::default(),
            sql,
            ty: Ty::Of(to),
        }
    }

    fn rounding(&mut self, name: &str, e: E) -> E {
        let key = format!("fn:{name}({})", ty_class(e.ty));
        let ty = match e.ty {
            Ty::Refused => return E::refused(),
            Ty::Null => Ty::Null,
            Ty::Of(SqlType::Number { precision, scale }) => Ty::Of(SqlType::Number {
                precision: (precision - scale).max(1),
                scale: 0,
            }),
            Ty::Of(SqlType::Float) => e.ty,
            _ => {
                self.refuse(key);
                return E::refused();
            }
        };
        self.construct(key);
        E {
            guarded: false,
            nesting: Nesting::default(),
            sql: unsigned_zero(format!("{}({})", name.to_ascii_lowercase(), e.sql), ty),
            ty,
        }
    }

    fn function(&mut self, function: &ast::Function) -> E {
        let name = match function.name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] if ident.quote_style.is_none() => {
                Some(ident.value.to_ascii_uppercase())
            }
            _ => None,
        };
        let display = name.clone().unwrap_or_else(|| function.name.to_string());
        if let Some(e) = self.current_time(name.as_deref(), function) {
            return e;
        }
        if name.as_deref() == Some("IDENTIFIER") {
            self.complete = false;
        }
        let mut args: Vec<&Expr> = Vec::new();
        let mut star = false;
        let mut distinct = false;
        let mut well_formed = !function.uses_odbc_syntax
            && matches!(function.parameters, FunctionArguments::None)
            && function.within_group.is_empty()
            && function.filter.is_none()
            && function.null_treatment.is_none();
        if !matches!(function.parameters, FunctionArguments::None) {
            self.complete = false;
        }
        if let Some(filter) = &function.filter {
            self.expr(filter);
        }
        for item in &function.within_group {
            self.expr(&item.expr);
        }
        match &function.args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(query) => {
                self.subquery(query);
                well_formed = false;
            }
            FunctionArguments::List(list) => {
                distinct = matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct));
                if !list.clauses.is_empty() {
                    well_formed = false;
                    self.complete = false;
                }
                for arg in &list.args {
                    match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => args.push(e),
                        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                            star = true;
                            let reads_rows_only = name.as_deref() == Some("COUNT")
                                && list.duplicate_treatment.is_none();
                            if !reads_rows_only {
                                let rels = self.frame().rels.len();
                                self.record_all(0..rels);
                            }
                        }
                        FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(e),
                            ..
                        }
                        | FunctionArg::ExprNamed {
                            arg: FunctionArgExpr::Expr(e),
                            ..
                        } => {
                            args.push(e);
                            well_formed = false;
                        }
                        _ => {
                            well_formed = false;
                            self.complete = false;
                        }
                    }
                }
            }
        }
        let part_arg = matches!(
            name.as_deref(),
            Some("DATEADD" | "TIMESTAMPADD" | "DATEDIFF" | "TIMESTAMPDIFF" | "DATE_TRUNC")
        );
        let part = if part_arg && !args.is_empty() {
            let first = args.remove(0);
            let raw = match first {
                Expr::Identifier(ident)
                    if ident.quote_style.is_none() || name.as_deref() == Some("DATE_TRUNC") =>
                {
                    Some(ident.value.to_ascii_lowercase())
                }
                other => string_value(other).map(|s| s.to_ascii_lowercase()),
            };
            match name.as_deref() {
                Some("DATE_TRUNC") => raw.map(|p| date_trunc_part(&p).map_or(p, str::to_owned)),
                _ => raw,
            }
        } else {
            None
        };
        let part = match (name.as_deref(), args.as_slice()) {
            (Some("TO_CHAR" | "TO_VARCHAR"), [_, format]) => match string_value(format) {
                Some(format) => {
                    let format = format.to_owned();
                    args.pop();
                    Some(format)
                }
                None => part,
            },
            _ => part,
        };
        let day_bucket = name.as_deref() == Some("DATE_TRUNC")
            && matches!(
                part.as_deref(),
                Some("year" | "quarter" | "month" | "week" | "day")
            )
            && matches!(args.as_slice(), [arg] if now_chain(arg));
        let level = self.ctx.frames.len().checked_sub(1);
        let aggregate = function.over.is_none()
            && matches!(
                name.as_deref(),
                Some("COUNT" | "SUM" | "MIN" | "MAX" | "AVG")
            );
        let aggregate_level = level.filter(|_| aggregate);
        if let Some(level) = aggregate_level {
            self.aggregating.push(level);
        }
        let reached = self.deepest.take();
        self.day_bucket += usize::from(day_bucket);
        let bound: Vec<E> = args.iter().map(|a| self.expr(a)).collect();
        self.day_bucket -= usize::from(day_bucket);
        let deepest = std::mem::replace(&mut self.deepest, reached);
        self.deepest = self.deepest.max(deepest);
        if let Some(level) = aggregate_level {
            self.aggregating.pop();
            self.ctx.frames[level].aggregated = true;
            // Snowflake: rejects an aggregate of outer columns only in a subquery, which DuckDB and
            // the SQL standard evaluate in the outer query.
            if deepest.is_some_and(|d| d < level) {
                self.refuse("aggregate of outer columns only in a subquery");
            }
        }
        if function.over.is_some() {
            if self.window_definition > 0 {
                self.refuse("window function inside a window definition");
            }
            if let Some(level) = level {
                self.ctx.frames[level].windows += 1;
            }
        }
        let over = match &function.over {
            None => None,
            Some(WindowType::WindowSpec(spec)) => {
                Some(self.window(spec, matches!(name.as_deref(), Some("RANK" | "DENSE_RANK"))))
            }
            Some(WindowType::NamedWindow(_)) => {
                self.refuse("named window");
                Some((String::new(), None))
            }
        };
        let Some(name) = name.filter(|_| well_formed) else {
            self.refuse(format!("function:{display}"));
            return E::refused();
        };
        if bound.iter().any(|e| e.ty == Ty::Refused) {
            return E::refused();
        }
        let types: Vec<String> = bound.iter().map(|e| ty_class(e.ty)).collect();
        let part_key = part.as_ref().map(|p| format!("[{p}]")).unwrap_or_default();
        let distinct_key = if distinct { "DISTINCT " } else { "" };
        let mut key = format!("fn:{name}{part_key}({distinct_key}{})", types.join(","));
        let over_sql = over.as_ref().map(|(sql, _)| format!(" OVER ({sql})"));
        if let Some((_, row_order)) = &over {
            key.push_str(" OVER");
            if TIES_PICKING.contains(&name.as_str()) {
                self.refuse(format!("window that picks among ties:{name}"));
                return E::refused();
            }
            if let Some(order_keys) = row_order {
                key.push_str(" ROWS");
                self.frame()
                    .row_frames
                    .push((name.clone(), order_keys.clone()));
            }
        }
        let call = Call {
            part: part.as_deref(),
            star,
            distinct,
            over: over_sql.as_deref(),
        };
        let result = self.known_function(&name, &bound, &args, call);
        match result {
            Some(e) => {
                self.construct(key);
                e
            }
            None => {
                self.refuse(match &part {
                    Some(part) => format!("function:{name}({part},{})", types.join(",")),
                    None => format!("function:{name}({})", types.join(",")),
                });
                E::refused()
            }
        }
    }

    // Snowflake: ranks FLOAT -0.0 below 0.0, and a window frame keeps them peers and returns -0.0 from a
    // FLOAT column as 0.0, which DuckDB does not.
    fn window(&mut self, spec: &ast::WindowSpec, ranking: bool) -> (String, Option<Vec<String>>) {
        if spec.window_name.is_some() {
            self.refuse("named window");
        }
        let mut parts = Vec::new();
        let mut order_keys = Vec::new();
        self.window_definition += 1;
        if !spec.partition_by.is_empty() {
            let keys: Vec<String> = spec
                .partition_by
                .iter()
                .map(|p| {
                    let e = self.expr(p);
                    self.construct(format!("group({})", ty_class(e.ty)));
                    self.window_key(e.sql)
                })
                .collect();
            parts.push(format!("PARTITION BY {}", keys.join(", ")));
        }
        if !spec.order_by.is_empty() {
            let keys: Vec<String> = spec
                .order_by
                .iter()
                .map(|item| {
                    let mut e = self.expr(&item.expr);
                    let raw = e.sql.clone();
                    e.sql = self.window_key(e.sql);
                    order_keys.push(if e.sql == raw { raw } else { String::new() });
                    if ranking {
                        self.sort_key(&e.sql, &e.sql, item, e.ty)
                    } else {
                        if e.ty == Ty::Of(SqlType::Float) {
                            self.refuse("FLOAT key in a window frame ORDER BY");
                        }
                        format!("{}{}", e.sql, self.direction(item, e.ty))
                    }
                })
                .collect();
            parts.push(format!("ORDER BY {}", keys.join(", ")));
        }
        self.window_definition -= 1;
        let mut ordered_rows = false;
        if let Some(frame) = &spec.window_frame {
            let units = match frame.units {
                WindowFrameUnits::Rows => "ROWS",
                WindowFrameUnits::Range => "RANGE",
                WindowFrameUnits::Groups => {
                    self.refuse("GROUPS frame");
                    "GROUPS"
                }
            };
            if spec.order_by.is_empty() {
                self.refuse("window frame without ORDER BY");
            }
            ordered_rows = units == "ROWS";
            let mut bound = |b: &WindowFrameBound| -> String {
                match b {
                    WindowFrameBound::CurrentRow => "CURRENT ROW".into(),
                    WindowFrameBound::Preceding(None) => "UNBOUNDED PRECEDING".into(),
                    WindowFrameBound::Following(None) => "UNBOUNDED FOLLOWING".into(),
                    WindowFrameBound::Preceding(Some(n)) | WindowFrameBound::Following(Some(n)) => {
                        let dir = if matches!(b, WindowFrameBound::Preceding(_)) {
                            "PRECEDING"
                        } else {
                            "FOLLOWING"
                        };
                        match integer_literal(n) {
                            Some(n) if n >= 0 && units == "ROWS" => format!("{n} {dir}"),
                            _ => {
                                self.refuse("window frame offset");
                                String::new()
                            }
                        }
                    }
                }
            };
            let start = bound(&frame.start_bound);
            let sql = match &frame.end_bound {
                Some(end) => format!("{units} BETWEEN {start} AND {}", bound(end)),
                None => format!("{units} {start}"),
            };
            self.construct(format!("window frame:{units}"));
            parts.push(sql);
        }
        (parts.join(" "), ordered_rows.then_some(order_keys))
    }

    // Snowflake: CURRENT_TIMESTAMP is a TIMESTAMP_LTZ, so it is read as its wall clock in the session's
    // time zone, which a projection would show with a different type.
    fn current_time(&mut self, name: Option<&str>, function: &ast::Function) -> Option<E> {
        let name = name.filter(|n| matches!(*n, "CURRENT_DATE" | "CURRENT_TIMESTAMP"))?;
        let bare = match &function.args {
            FunctionArguments::None => true,
            FunctionArguments::List(list) => {
                list.args.is_empty()
                    && list.clauses.is_empty()
                    && list.duplicate_treatment.is_none()
            }
            FunctionArguments::Subquery(_) => false,
        } && function.over.is_none()
            && function.filter.is_none()
            && function.within_group.is_empty()
            && function.null_treatment.is_none()
            && !function.uses_odbc_syntax
            && matches!(function.parameters, FunctionArguments::None);
        let now = self.session.now.clone().filter(|now| {
            let b = now.as_bytes();
            b.len() == 19
                && b.iter().enumerate().all(|(i, c)| match i {
                    4 | 7 => *c == b'-',
                    10 => *c == b' ',
                    13 | 16 => *c == b':',
                    _ => c.is_ascii_digit(),
                })
        });
        let in_projection =
            self.ctx.frames.last().and_then(|f| f.clause) == Some(Clause::Projection);
        let e = match (name, now) {
            ("CURRENT_DATE", Some(now)) if bare => {
                self.construct("fn:CURRENT_DATE()");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("DATE '{}'", &now[..10]),
                    ty: Ty::Of(SqlType::Date),
                }
            }
            ("CURRENT_TIMESTAMP", Some(now)) if bare && self.day_bucket > 0 && !in_projection => {
                self.construct("fn:CURRENT_TIMESTAMP() in a day bucket");
                E {
                    guarded: false,
                    nesting: Nesting::default(),
                    sql: format!("TIMESTAMP '{now}'"),
                    ty: Ty::WallClock,
                }
            }
            _ => {
                self.refuse(format!("function:{name}()"));
                E::refused()
            }
        };
        Some(e)
    }

    fn window_key(&mut self, sql: String) -> String {
        if sql.contains(&format!("error('{UNANSWERABLE}")) {
            self.refuse("a value guard in a window key");
        }
        window_key(sql)
    }

    fn known_function(
        &mut self,
        name: &str,
        args: &[E],
        raw: &[&Expr],
        call: Call<'_>,
    ) -> Option<E> {
        use SqlType::*;
        let Call {
            part,
            star,
            distinct,
            over,
        } = call;
        let over_sql = over.unwrap_or("");
        let distinct_sql = if distinct { "DISTINCT " } else { "" };
        let ty = |i: usize| args.get(i).map(|e| e.ty);
        let sql = |i: usize| args[i].sql.as_str();
        let integer = |t: Option<Ty>| matches!(t, Some(Ty::Of(Number { scale: 0, .. })));
        let text = |t: Option<Ty>| matches!(t, Some(Ty::Of(Varchar) | Ty::Null));
        let numeric = |t: Option<Ty>| matches!(t, Some(Ty::Of(Number { .. } | Float)));
        let temporal = |t: Option<Ty>| matches!(t, Some(Ty::Of(Date | TimestampNtz { .. })));
        let aggregate = matches!(name, "COUNT" | "SUM" | "MIN" | "MAX" | "AVG");
        if distinct && (!aggregate || over.is_some()) {
            return None;
        }
        if over.is_some() && !aggregate && !matches!(name, "RANK" | "DENSE_RANK") {
            return None;
        }
        if star && name != "COUNT" {
            return None;
        }
        let e = |sql: String, ty: Ty| {
            Some(E {
                sql,
                ty,
                guarded: false,
                nesting: Nesting::default(),
            })
        };
        let monday_weeks = matches!(self.session.week_start, 0 | 1);
        match (name, args.len()) {
            ("COUNT", 0) if star && !distinct => e(
                format!("count(*){over_sql}"),
                Ty::Of(Number {
                    precision: 18,
                    scale: 0,
                }),
            ),
            ("COUNT", 1) if !star => e(
                format!("count({distinct_sql}{}){over_sql}", sql(0)),
                Ty::Of(Number {
                    precision: 18,
                    scale: 0,
                }),
            ),
            ("SUM", 1) => match ty(0)? {
                Ty::Of(Number { scale, .. }) => e(
                    format!("sum({distinct_sql}{}){over_sql}", sql(0)),
                    Ty::Of(Number {
                        precision: 38,
                        scale,
                    }),
                ),
                Ty::Of(Float) => e(
                    format!("sum({distinct_sql}{}){over_sql}", sql(0)),
                    Ty::Of(Float),
                ),
                _ => None,
            },
            ("MIN" | "MAX", 1) if !matches!(ty(0)?, Ty::Null) => e(
                format!(
                    "{}({distinct_sql}{}){over_sql}",
                    name.to_ascii_lowercase(),
                    sql(0)
                ),
                ty(0)?,
            ),
            ("AVG", 1) => match ty(0)? {
                Ty::Of(Number {
                    precision: input,
                    scale,
                }) => {
                    let sum = format!("sum({distinct_sql}{}){over_sql}", sql(0));
                    let count = format!(
                        "CAST(count({distinct_sql}{}){over_sql} AS DECIMAL(38,0))",
                        sql(0)
                    );
                    // Snowflake: a windowed AVG of NUMBER(p,s) is NUMBER(p+15,s+3) truncated to
                    // that scale, while the aggregate is NUMBER(p+18,s+6) capped at scale 12 and
                    // rounded.
                    let (precision, result_scale) = if over.is_some() {
                        if scale + 3 > 37 {
                            return None;
                        }
                        ((input + 15).min(38), scale + 3)
                    } else {
                        number_result(Arith::Divide, (38, scale), (18, 0))
                    };
                    let input = E {
                        nesting: args[0].nesting.max(self.nesting),
                        ..args[0].clone()
                    };
                    if self.unshared(&input).is_none() {
                        self.refuse("nested division");
                        return Some(E::refused());
                    }
                    self.guards += 1;
                    e(
                        exact_divide(&sum, scale, &count, 0, result_scale, over.is_none()),
                        Ty::Of(Number {
                            precision,
                            scale: result_scale,
                        }),
                    )
                }
                Ty::Of(Float) => e(
                    format!("avg({distinct_sql}{}){over_sql}", sql(0)),
                    Ty::Of(Float),
                ),
                _ => None,
            },
            ("RANK" | "DENSE_RANK", 0) if over.is_some_and(|o| o.contains("ORDER BY")) => e(
                format!("{}(){over_sql}", name.to_ascii_lowercase()),
                Ty::Of(Number {
                    precision: 18,
                    scale: 0,
                }),
            ),
            ("ABS", 1) if numeric(ty(0)) => e(format!("abs({})", sql(0)), ty(0)?),
            ("UPPER" | "LOWER", 1) if text(ty(0)) => {
                self.guards += 1;
                e(
                    self.once(&args[0], |v| case_mapped(name, v)),
                    Ty::Of(Varchar),
                )
            }
            ("LENGTH" | "LEN", 1) if text(ty(0)) => {
                e(format!("length({})", sql(0)), Ty::Of(INTEGER))
            }
            ("TRIM" | "LTRIM" | "RTRIM", 1) if text(ty(0)) => e(
                format!("{}({})", name.to_ascii_lowercase(), sql(0)),
                Ty::Of(Varchar),
            ),
            ("COALESCE" | "NVL", n) if n >= 2 && (name == "COALESCE" || n == 2) => {
                let mut ty = Ty::Null;
                for arg in args {
                    ty = unify(ty, arg.ty)?;
                }
                let list: Vec<String> = match ty {
                    Ty::Of(Number { scale, .. }) => args
                        .iter()
                        .map(|a| format!("CAST({} AS DECIMAL(38,{scale}))", a.sql))
                        .collect(),
                    _ => args.iter().map(|a| a.sql.clone()).collect(),
                };
                e(format!("coalesce({})", list.join(", ")), ty)
            }
            ("TO_CHAR" | "TO_VARCHAR", 1) if temporal(ty(0)) => {
                let pattern = strftime_pattern(part?, ty(0)? == Ty::Of(Date))?;
                self.guards += 1;
                e(
                    self.once(&args[0], |v| {
                        format!(
                            "CASE WHEN year({v}) NOT BETWEEN 1000 AND 9999 THEN error('{UNANSWERABLE}: TO_CHAR of a year outside 1000 to 9999') ELSE strftime({v}, '{pattern}') END"
                        )
                    }),
                    Ty::Of(Varchar),
                )
            }
            ("GROUPING", n) if n >= 1 && over.is_none() => e(
                format!(
                    "grouping({})",
                    args.iter()
                        .map(|a| a.sql.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                Ty::Of(Number {
                    precision: 18,
                    scale: 0,
                }),
            ),
            ("ZEROIFNULL", 1) => match ty(0)? {
                Ty::Of(Number { precision, scale }) => e(
                    format!(
                        "coalesce({}, CAST(0 AS DECIMAL({precision},{scale})))",
                        sql(0)
                    ),
                    ty(0)?,
                ),
                Ty::Of(Float) => e(format!("coalesce({}, CAST(0 AS DOUBLE))", sql(0)), ty(0)?),
                _ => None,
            },
            ("IFF", 3) if matches!(ty(0)?, Ty::Of(Boolean) | Ty::Null) => {
                let ty = unify(ty(1)?, ty(2)?)?;
                e(
                    format!("(CASE WHEN {} THEN {} ELSE {} END)", sql(0), sql(1), sql(2)),
                    ty,
                )
            }
            // DuckDB: nullif is a macro that names its first argument twice and folds a constant
            // NULL first argument to NULL without evaluating the second.
            ("NULLIF", 2) if comparable(ty(0)?, ty(1)?) => {
                let (value, other) = (&args[0], &args[1]);
                let sql = if value.nesting.repeats < MAX_INLINE_REPEATS {
                    self.repeated(value);
                    format!("nullif({}, {})", sql(0), sql(1))
                } else if other.nesting.repeats < MAX_INLINE_REPEATS && !other.nesting.subquery {
                    let body = format!("nullif(v, {})", sql(1));
                    let body = if constant(value) {
                        format!("CASE WHEN v IS NULL THEN NULL ELSE {body} END")
                    } else {
                        body
                    };
                    format!("list_transform([{}], lambda v: {body})[1]", sql(0))
                } else {
                    let pair = format!(
                        "list_transform([{{'v': {}, 'o': {}}}], lambda x: nullif(x['v'], x['o']))[1]",
                        sql(0),
                        sql(1)
                    );
                    if constant(value) && !self.null_tested(value) {
                        self.refuse("nested NULLIF");
                        "NULL".into()
                    } else if constant(value) {
                        format!("(CASE WHEN {} IS NULL THEN NULL ELSE {pair} END)", sql(0))
                    } else {
                        pair
                    }
                };
                e(sql, ty(0)?)
            }
            ("CONCAT", n) if n >= 1 && args.iter().all(|a| text(Some(a.ty))) => {
                let list: Vec<&str> = args.iter().map(|a| a.sql.as_str()).collect();
                e(format!("({})", list.join(" || ")), Ty::Of(Varchar))
            }
            ("ROUND", 1..=3) => round(args, raw),
            ("CEIL" | "CEILING" | "FLOOR", 1) => {
                let e = self.rounding(
                    if name == "FLOOR" { "FLOOR" } else { "CEIL" },
                    args[0].clone(),
                );
                (e.ty != Ty::Refused).then_some(e)
            }
            ("SUBSTR" | "SUBSTRING", 2 | 3)
                if text(ty(0)) && integer(ty(1)) && (args.len() == 2 || integer(ty(2))) =>
            {
                let start = self.bigint_once(&args[1], one_based);
                let length = if args.len() == 3 {
                    let length = self.bigint_once(&args[2], |v| {
                        format!("CASE WHEN {v} < 0 THEN 0 ELSE {v} END")
                    });
                    format!(", {length}")
                } else {
                    String::new()
                };
                e(
                    format!("substring({}, {start}{length})", sql(0)),
                    Ty::Of(Varchar),
                )
            }
            ("SPLIT_PART", 3) if text(ty(0)) && text(ty(1)) && integer(ty(2)) => {
                if args.iter().all(|a| a.nesting.repeats < MAX_INLINE_REPEATS) {
                    self.repeated(&args[0]);
                    self.repeated(&args[1]);
                    let part = self.bigint_once(&args[2], one_based);
                    e(
                        format!("split_part({}, {}, {part})", sql(0), sql(1)),
                        Ty::Of(Varchar),
                    )
                } else {
                    let Some(sql) = self.split_part_once(args) else {
                        self.refuse("nested SPLIT_PART");
                        return Some(E::refused());
                    };
                    e(sql, Ty::Of(Varchar))
                }
            }
            ("YEAR" | "MONTH" | "DAY" | "QUARTER", 1) if temporal(ty(0)) => e(
                format!("extract({} FROM {})", name.to_ascii_lowercase(), sql(0)),
                Ty::Of(INTEGER),
            ),
            ("CONVERT_TIMEZONE", 3)
                if matches!(ty(2), Some(Ty::Of(TimestampNtz { .. })))
                    && string_value(raw[0]) == Some("UTC")
                    && string_value(raw[1]).is_some_and(|z| STABLE_TIME_ZONES.contains(&z)) =>
            {
                let zone = string_value(raw[1])?;
                self.guards += 1;
                e(
                    self.once(&args[2], |v| {
                        format!(
                            "CASE WHEN {v} < TIMESTAMP '1970-01-01' OR {v} >= TIMESTAMP '2038-01-01' THEN error('{UNANSWERABLE}: CONVERT_TIMEZONE outside 1970 to 2037') ELSE timezone('{zone}', timezone('UTC', {v})) END"
                        )
                    }),
                    Ty::Of(TimestampNtz { precision: 9 }),
                )
            }
            ("DATE_TRUNC", 1) if matches!(ty(0), Some(Ty::WallClock | Ty::DayBucket)) => {
                let part = part?;
                if !(["year", "quarter", "month", "day"].contains(&part)
                    || (part == "week" && monday_weeks))
                {
                    return None;
                }
                e(
                    format!("CAST(date_trunc('{part}', {}) AS TIMESTAMP)", sql(0)),
                    Ty::DayBucket,
                )
            }
            ("DATE_TRUNC", 1) if temporal(ty(0)) => {
                let part = part?;
                let date = ty(0)? == Ty::Of(Date);
                let allowed = ["year", "quarter", "month", "day"].contains(&part)
                    || (part == "week" && monday_weeks)
                    || (!date && ["hour", "minute", "second"].contains(&part));
                if !allowed {
                    return None;
                }
                let inner = format!("date_trunc('{part}', {})", sql(0));
                e(
                    if date {
                        format!("CAST({inner} AS DATE)")
                    } else {
                        format!("CAST({inner} AS TIMESTAMP)")
                    },
                    ty(0)?,
                )
            }
            ("DATEADD" | "TIMESTAMPADD", 2)
                if integer(ty(0)) && matches!(ty(1), Some(Ty::WallClock | Ty::DayBucket)) =>
            {
                let unit = match part? {
                    "year" | "years" | "y" | "yy" | "yyyy" => "to_years",
                    "month" | "months" | "mm" | "mon" => "to_months",
                    "day" | "days" | "d" | "dd" => "to_days",
                    _ => return None,
                };
                e(
                    format!(
                        "CAST(({} + {unit}(CAST({} AS INTEGER))) AS TIMESTAMP)",
                        sql(1),
                        sql(0)
                    ),
                    ty(1)?,
                )
            }
            ("DATEADD" | "TIMESTAMPADD", 2) if integer(ty(0)) && temporal(ty(1)) => {
                let part = part?;
                let date = ty(1)? == Ty::Of(Date);
                let unit = match part {
                    "year" | "years" | "y" | "yy" | "yyyy" => "to_years",
                    "month" | "months" | "mm" | "mon" => "to_months",
                    "day" | "days" | "d" | "dd" => "to_days",
                    "hour" | "hours" | "h" | "hh" if !date => "to_hours",
                    "minute" | "minutes" | "mi" if !date => "to_minutes",
                    "second" | "seconds" | "s" | "ss" if !date => "to_seconds",
                    _ => return None,
                };
                let inner = format!("({} + {unit}(CAST({} AS INTEGER)))", sql(1), sql(0));
                e(
                    if date {
                        format!("CAST({inner} AS DATE)")
                    } else {
                        format!("CAST({inner} AS TIMESTAMP)")
                    },
                    ty(1)?,
                )
            }
            ("DATEDIFF" | "TIMESTAMPDIFF", 2) if temporal(ty(0)) && ty(0) == ty(1) => {
                let part = match part? {
                    "year" | "years" | "y" | "yy" | "yyyy" => "year",
                    "quarter" | "quarters" | "q" => "quarter",
                    "month" | "months" | "mm" | "mon" => "month",
                    "day" | "days" | "d" | "dd" => "day",
                    "hour" | "hours" | "h" | "hh" => "hour",
                    "minute" | "minutes" | "mi" => "minute",
                    "second" | "seconds" | "s" | "ss" => "second",
                    _ => return None,
                };
                e(
                    format!("date_diff('{part}', {}, {})", sql(0), sql(1)),
                    Ty::Of(Number {
                        precision: 18,
                        scale: 0,
                    }),
                )
            }
            _ => None,
        }
    }
}

// Snowflake: prints YYYY, MM, DD, HH24, MI and SS zero-padded to a fixed width for years 1000 to 9999
// (https://docs.snowflake.com/en/sql-reference/functions-conversion#label-date-time-format-conversion).
fn strftime_pattern(format: &str, date: bool) -> Option<String> {
    let mut rest = format;
    let mut pattern = String::new();
    while !rest.is_empty() {
        if rest.starts_with("MMMM") {
            return None;
        }
        let (token, spec) = [
            ("YYYY", "%Y"),
            ("MM", "%m"),
            ("DD", "%d"),
            ("HH24", "%H"),
            ("MI", "%M"),
            ("SS", "%S"),
        ]
        .into_iter()
        .find(|(t, _)| rest.starts_with(t))
        .map_or_else(
            || {
                let c = rest.chars().next().expect("not empty");
                matches!(c, '-' | '/' | ':' | ' ' | '.' | ',').then(|| (&rest[..1], &rest[..1]))
            },
            |(t, spec)| (!date || matches!(t, "YYYY" | "MM" | "DD")).then_some((t, spec)),
        )?;
        pattern.push_str(spec);
        rest = &rest[token.len()..];
    }
    (!pattern.is_empty()).then_some(pattern)
}

// Snowflake: upper- and lower-cases with Unicode's full mappings (UPPER('ß') is 'SS') and lower-cases
// a word-final sigma to 'ς', where DuckDB maps one code point to one. Measured over every code
// point, the two agree below U+0530 except on the characters listed.
fn case_mapped(name: &str, value: &str) -> String {
    let differing = if name == "UPPER" {
        "ßŉǰʂΐΰ"
    } else {
        "İΣ"
    };
    format!(
        "CASE WHEN regexp_matches({value}, '[^\\x00-\\x{{52F}}]|[{differing}]') THEN error('{UNANSWERABLE}: {name} of a character DuckDB cases differently') ELSE {}({value}) END",
        name.to_ascii_lowercase()
    )
}

fn round(args: &[E], raw: &[&Expr]) -> Option<E> {
    let digits = match raw.get(1) {
        None => 0,
        Some(arg) => integer_literal(arg)?,
    };
    let function = match raw.get(2) {
        None => "round",
        Some(mode) => match string_value(mode)?.to_ascii_uppercase().as_str() {
            "HALF_AWAY_FROM_ZERO" => "round",
            "HALF_TO_EVEN" => "round_even",
            _ => return None,
        },
    };
    let ty = match args[0].ty {
        Ty::Of(SqlType::Number { precision, scale }) => {
            let scale = (scale as i64).min(digits.max(0)) as u8;
            Ty::Of(SqlType::Number { precision, scale })
        }
        Ty::Of(SqlType::Float) => Ty::Of(SqlType::Float),
        _ => return None,
    };
    Some(E {
        guarded: false,
        nesting: Nesting::default(),
        sql: unsigned_zero(format!("{function}({}, {digits})", args[0].sql), ty),
        ty,
    })
}

// Snowflake: ROUND, FLOOR and CEIL on FLOAT never return negative zero, where DuckDB keeps the
// operand's sign (ROUND(-0.4) is -0.0).
fn unsigned_zero(sql: String, ty: Ty) -> String {
    if ty == Ty::Of(SqlType::Float) {
        format!("({sql} + CAST(0 AS DOUBLE))")
    } else {
        sql
    }
}

fn qualifies(rel: &Rel, qualifier: &[Ident]) -> bool {
    match qualifier {
        [name] => &rel.alias == name,
        [schema, name] => rel
            .path
            .as_ref()
            .is_some_and(|p| &p[1] == schema && &p[2] == name),
        [db, schema, name] => rel
            .path
            .as_ref()
            .is_some_and(|p| &p[0] == db && &p[1] == schema && &p[2] == name),
        _ => false,
    }
}

fn single_row_aggregate(query: &ast::Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let no_grouping =
        matches!(&select.group_by, GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
    let aggregate_only = match select.projection.as_slice() {
        [
            SelectItem::UnnamedExpr(Expr::Function(f))
            | SelectItem::ExprWithAlias {
                expr: Expr::Function(f),
                ..
            },
        ] => {
            f.over.is_none()
                && matches!(
                    f.name.to_string().to_ascii_uppercase().as_str(),
                    "COUNT" | "SUM" | "MIN" | "MAX" | "AVG"
                )
        }
        _ => false,
    };
    no_grouping
        && aggregate_only
        && select.having.is_none()
        && select.qualify.is_none()
        && query.with.is_none()
        && query.limit_clause.is_none()
        && select.distinct.is_none()
}

// DuckDB: a CASE evaluates the divisor only where the dividend is not NULL and folds a constant
// NULL operand to NULL without evaluating the other, so a divisor that does not repeat is kept in
// the dividend's lambda body and a constant one is tested first. A lambda body cannot hold a
// subquery and is bound twice per enclosing lambda, so a divisor that repeats or holds a
// subquery is bound next to the dividend instead, which also evaluates it where the dividend is
// NULL, as Snowflake does; a constant operand is tested for NULL first. DuckDB binds `p.a` in a
// lambda body to a table column named P, so struct fields are read as `p['a']`.
fn exact_divide_once(l: &E, l_scale: u8, r: &E, r_scale: u8, scale: u8, captured: bool) -> String {
    let quotient = |a: &str, b: &str| exact_divide(a, l_scale, b, r_scale, scale, true);
    let null_first = |tests: &[&E], sql: String| {
        let tests: Vec<String> = tests.iter().map(|e| format!("{} IS NULL", e.sql)).collect();
        format!(
            "(CASE WHEN {} THEN NULL ELSE {sql} END)",
            tests.join(" OR ")
        )
    };
    let pair = || {
        format!(
            "list_transform([{{'a': {}, 'b': {}}}], lambda p: {})[1]",
            l.sql,
            r.sql,
            quotient("p['a']", "p['b']")
        )
    };
    if captured {
        let sql = format!(
            "list_transform([{}], lambda a: {})[1]",
            l.sql,
            quotient("a", &r.sql)
        );
        if constant(r) {
            null_first(&[r], sql)
        } else {
            sql
        }
    } else if constant(r) {
        null_first(&[r], pair())
    } else if constant(l) {
        null_first(&[l], pair())
    } else {
        pair()
    }
}

fn constant(e: &E) -> bool {
    !e.guarded && !e.nesting.columns && !e.nesting.subquery
}

// DuckDB: divides DECIMAL through DOUBLE, so Snowflake's exact NUMBER quotient is computed on the
// unscaled 128-bit integers instead.
fn exact_divide(l: &str, l_scale: u8, r: &str, r_scale: u8, scale: u8, round: bool) -> String {
    let unscaled = |sql: &str, s: u8| {
        if s == 0 {
            format!("CAST({sql} AS HUGEINT)")
        } else {
            format!(
                "CAST(CAST({sql} AS DECIMAL(38,{s})) * CAST('{}' AS DECIMAL(38,0)) AS HUGEINT)",
                ten_to(s)
            )
        }
    };
    let shift = scale + r_scale - l_scale;
    let n = if shift == 0 {
        unscaled(l, l_scale)
    } else {
        format!(
            "({} * CAST('{}' AS HUGEINT))",
            unscaled(l, l_scale),
            ten_to(shift)
        )
    };
    let d = unscaled(r, r_scale);
    let quotient = if round {
        format!(
            "sign({n}) * sign({d}) * ((abs({n}) // abs({d})) + CASE WHEN (abs({n}) % abs({d})) >= abs({d}) - (abs({n}) % abs({d})) THEN 1 ELSE 0 END)"
        )
    } else {
        format!("sign({n}) * sign({d}) * (abs({n}) // abs({d}))")
    };
    let value = if scale == 0 {
        format!("CAST({quotient} AS DECIMAL(38,0))")
    } else {
        format!(
            "CAST(CAST({quotient} AS DECIMAL(38,0)) * CAST('0.{}1' AS DECIMAL(38,{scale})) AS DECIMAL(38,{scale}))",
            "0".repeat(scale as usize - 1)
        )
    };
    format!(
        "(CASE WHEN {l} IS NULL OR {r} IS NULL THEN NULL WHEN {d} = 0 THEN error('Division by zero') ELSE {value} END)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::MemoryCatalog;

    #[test]
    fn a_guard_over_a_constant_refused_for_its_null_tests_stops_repeating_its_operand() {
        let chains = [
            ("'a,b,c'", "split_part(@, ',', 1)", "nested SPLIT_PART"),
            ("5", "nullif(@, nullif(nullif(1, 2), 3))", "nested NULLIF"),
            ("3", "((7 % (7 % 3)) % @)", "nested division"),
            ("3e0", "((7e0 / (7e0 / 3e0)) / @)", "nested division"),
        ];
        let session = Session::new(None, None);
        let catalog = MemoryCatalog::default();
        for (start, step, key) in chains {
            let mut value = start.to_owned();
            let mut sizes = Vec::new();
            for _ in 0..14 {
                value = step.replace('@', &value);
                let source = format!("select {value}");
                let statements = Parser::parse_sql(&SnowflakeDialect {}, &source).unwrap();
                let [Statement::Query(query)] = statements.as_slice() else {
                    panic!("{source}");
                };
                let mut binder = Binder::new(&session, &catalog);
                sizes.push(binder.query(query, Naming::Output).sql.len());
                if sizes.len() == 14 {
                    assert!(
                        binder.unsupported.contains(key),
                        "{key}: {:?}",
                        binder.unsupported
                    );
                }
            }
            assert!(sizes.iter().all(|size| *size < 8192), "{key}: {sizes:?}");
        }
    }
}
