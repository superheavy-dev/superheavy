//! Bind values of the extended query protocol, put into the statement as Snowflake literals.

use std::ops::{ControlFlow, Range};

use sqlparser::ast::{
    CastKind, DataType, ExactNumberInfo, Expr, Query, Select, Statement, TimezoneInfo, Value,
    Visit, VisitMut, Visitor, VisitorMut, visit_expressions,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::encode::{
    BOOL, DATE, FLOAT4, FLOAT8, INT2, INT4, INT8, NUMERIC, TEXT, TIMESTAMP, UNKNOWN, VARCHAR,
};
use crate::text::range;

/// The highest parameter number Postgres accepts in one statement.
const MAX_PARAMETERS: usize = 65_535;

/// One bind value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Bound {
    Null,
    Text(String),
    Int(i64),
    Numeric(String),
    Float(f64),
    Bool(bool),
    Date(jiff::civil::Date),
    Timestamp(jiff::civil::DateTime),
}

/// The placeholders `$1`..`$n` of a statement.
#[derive(Clone, Debug)]
pub(crate) struct Placeholders {
    /// Each placeholder's number, from 1, where it is in the statement, and where a `::type`
    /// cast that follows it ends.
    found: Vec<(usize, Range<usize>, Option<usize>)>,
    /// The highest number.
    pub count: usize,
}

impl Placeholders {
    /// Whether every occurrence of parameter `n` carries a one-word `::type` cast, which then
    /// only types the parameter: the value is bound as a literal of that type in its place.
    fn absorbs(&self, n: usize) -> bool {
        let mut occurrences = self.found.iter().filter(|(m, _, _)| *m == n).peekable();
        occurrences.peek().is_some() && occurrences.all(|(_, _, cast)| cast.is_some())
    }
}

/// Type names a `::` cast on a placeholder may absorb, each one word and the type the
/// parameter takes from it.
const ABSORBED_TYPES: &[&str] = &[
    "bigint",
    "int8",
    "int",
    "integer",
    "int4",
    "smallint",
    "int2",
    "text",
    "varchar",
    "date",
    "timestamp",
    "float8",
    "float4",
    "real",
    "boolean",
    "bool",
    "numeric",
    "decimal",
];

/// The placeholders of `sql`, read from its Snowflake tokens so that a `$1` in a string or
/// comment is not one. Only `$n` placeholders are accepted.
pub(crate) fn placeholders(sql: &str) -> Result<Placeholders, String> {
    let tokens = Tokenizer::new(&SnowflakeDialect {}, sql)
        .tokenize_with_location()
        .map_err(|_| "unsupported:parse".to_string())?;
    let mut found = Vec::new();
    let significant = |from: usize| {
        tokens
            .iter()
            .enumerate()
            .skip(from)
            .find(|(_, t)| !matches!(t.token, Token::Whitespace(_)))
    };
    for (i, token) in tokens.iter().enumerate() {
        let Token::Placeholder(p) = &token.token else {
            continue;
        };
        let number = p
            .strip_prefix('$')
            .filter(|n| {
                !n.is_empty() && !n.starts_with('0') && n.bytes().all(|b| b.is_ascii_digit())
            })
            .and_then(|n| n.parse::<usize>().ok())
            .filter(|n| *n <= MAX_PARAMETERS)
            .ok_or_else(|| format!("unsupported:placeholder {p}"))?;
        let at = range(sql, token.span).ok_or("unsupported:placeholder position")?;
        if sql.get(at.clone()) != Some(p.as_str()) {
            return Err("unsupported:placeholder position".into());
        }
        let cast = match significant(i + 1) {
            Some((j, t)) if t.token == Token::DoubleColon => match significant(j + 1) {
                Some((k, t))
                    if matches!(&t.token, Token::Word(w)
                    if w.quote_style.is_none()
                        && ABSORBED_TYPES.contains(&w.value.to_ascii_lowercase().as_str())) =>
                {
                    let ends_type = significant(k + 1).is_none_or(|(_, next)| {
                        !matches!(&next.token,
                            Token::LParen | Token::LBracket | Token::DoubleColon)
                            && !matches!(&next.token, Token::Word(w) if ["precision", "varying", "with", "without"]
                                .contains(&w.value.to_ascii_lowercase().as_str()))
                    });
                    range(sql, t.span).filter(|_| ends_type).map(|r| r.end)
                }
                _ => None,
            },
            _ => None,
        };
        found.push((number, at, cast));
    }
    let count = found.iter().map(|(n, _, _)| *n).max().unwrap_or(0);
    Ok(Placeholders { found, count })
}

/// The type of each parameter: the type the client declared, else the type a placeholder is
/// cast to, else text.
pub(crate) fn types(
    sql: &str,
    placeholders: &Placeholders,
    declared: &[u32],
) -> Result<Vec<u32>, String> {
    if declared.len() > placeholders.count.max(declared.len()) {
        return Err("unsupported:parameter count".into());
    }
    let mut types = vec![0; placeholders.count.max(declared.len())];
    for (t, d) in types.iter_mut().zip(declared) {
        *t = *d;
    }
    if types.contains(&0) && placeholders.count > 0 {
        let statement = parse(sql)?;
        let _ = visit_expressions(&statement, |e| {
            if let Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type,
                ..
            } = e
                && let Expr::Value(v) = expr.as_ref()
                && let Value::Placeholder(p) = &v.value
                && let Some(n) = p.strip_prefix('$').and_then(|n| n.parse::<usize>().ok())
                && let Some(slot) = types.get_mut(n.wrapping_sub(1))
                && *slot == 0
                && let Some(oid) = cast_type(data_type)
            {
                *slot = oid;
            }
            ControlFlow::<()>::Continue(())
        });
    }
    for t in &mut types {
        *t = match *t {
            0 | UNKNOWN => TEXT,
            BOOL | INT2 | INT4 | INT8 | TEXT | VARCHAR | FLOAT4 | FLOAT8 | NUMERIC | DATE
            | TIMESTAMP => *t,
            other => return Err(format!("unsupported:parameter type {other}")),
        };
    }
    Ok(types)
}

fn cast_type(ty: &DataType) -> Option<u32> {
    Some(match ty {
        DataType::Boolean | DataType::Bool => BOOL,
        DataType::SmallInt(_) | DataType::Int2(_) => INT2,
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => INT4,
        DataType::BigInt(_) | DataType::Int8(_) => INT8,
        DataType::Text | DataType::String(_) | DataType::Varchar(_) => TEXT,
        DataType::Real | DataType::Float4 => FLOAT4,
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float8 | DataType::Float(_) => {
            FLOAT8
        }
        DataType::Numeric(ExactNumberInfo::None) | DataType::Decimal(ExactNumberInfo::None) => {
            NUMERIC
        }
        DataType::Date => DATE,
        DataType::Timestamp(None, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => TIMESTAMP,
        _ => return None,
    })
}

/// Reads one bind value of type `oid` in `format` (0 text, 1 binary).
pub(crate) fn decode(oid: u32, format: i16, value: Option<&[u8]>) -> Result<Bound, String> {
    let Some(raw) = value else {
        return Ok(Bound::Null);
    };
    let bad = || format!("invalid bind value for type {oid}");
    if format == 1 {
        let fixed = |n: usize| (raw.len() == n).then_some(raw).ok_or_else(bad);
        return Ok(match oid {
            BOOL => match fixed(1)? {
                [0] => Bound::Bool(false),
                [1] => Bound::Bool(true),
                _ => return Err(bad()),
            },
            INT2 => Bound::Int(i64::from(i16::from_be_bytes(
                fixed(2)?.try_into().map_err(|_| bad())?,
            ))),
            INT4 => Bound::Int(i64::from(i32::from_be_bytes(
                fixed(4)?.try_into().map_err(|_| bad())?,
            ))),
            INT8 => Bound::Int(i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?)),
            FLOAT4 => finite(f64::from(f32::from_be_bytes(
                fixed(4)?.try_into().map_err(|_| bad())?,
            )))
            .ok_or_else(bad)?,
            FLOAT8 => finite(f64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?))
                .ok_or_else(bad)?,
            TEXT | VARCHAR => Bound::Text(utf8(raw).ok_or_else(bad)?),
            NUMERIC => Bound::Numeric(numeric_from_binary(raw).ok_or_else(bad)?),
            DATE => {
                let days = i32::from_be_bytes(fixed(4)?.try_into().map_err(|_| bad())?);
                Bound::Date(
                    jiff::civil::date(2000, 1, 1)
                        .checked_add(jiff::Span::new().try_days(days).map_err(|_| bad())?)
                        .map_err(|_| bad())?,
                )
            }
            TIMESTAMP => {
                let micros = i64::from_be_bytes(fixed(8)?.try_into().map_err(|_| bad())?);
                let at = micros
                    .checked_add(946_684_800_000_000)
                    .and_then(|m| jiff::Timestamp::from_microsecond(m).ok())
                    .ok_or_else(bad)?;
                Bound::Timestamp(at.to_zoned_datetime(jiff::tz::TimeZone::UTC).datetime())
            }
            _ => return Err(bad()),
        });
    }
    if format != 0 {
        return Err(bad());
    }
    let text = utf8(raw).ok_or_else(bad)?;
    let trimmed = text.trim();
    Ok(match oid {
        BOOL => match trimmed.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Bound::Bool(true),
            "f" | "false" | "n" | "no" | "off" | "0" => Bound::Bool(false),
            _ => return Err(bad()),
        },
        INT2 | INT4 | INT8 => Bound::Int(trimmed.parse().map_err(|_| bad())?),
        FLOAT4 | FLOAT8 => finite(trimmed.parse().map_err(|_| bad())?).ok_or_else(bad)?,
        NUMERIC => Bound::Numeric(plain_decimal(trimmed).ok_or_else(bad)?),
        DATE => Bound::Date(trimmed.parse().map_err(|_| bad())?),
        TIMESTAMP => Bound::Timestamp(trimmed.parse().map_err(|_| bad())?),
        _ => Bound::Text(text),
    })
}

fn utf8(raw: &[u8]) -> Option<String> {
    std::str::from_utf8(raw)
        .ok()
        .filter(|s| !s.contains('\0'))
        .map(str::to_owned)
}

fn finite(v: f64) -> Option<Bound> {
    v.is_finite().then_some(Bound::Float(v))
}

fn plain_decimal(s: &str) -> Option<String> {
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let ok = |p: &str| p.bytes().all(|b| b.is_ascii_digit());
    if (int.is_empty() && frac.is_empty()) || !ok(int) || !ok(frac) {
        return None;
    }
    let sign = if s.starts_with('-') { "-" } else { "" };
    let int = if int.is_empty() { "0" } else { int };
    Some(if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}

/// Postgres's binary numeric as decimal text; NaN and infinities are refused.
fn numeric_from_binary(raw: &[u8]) -> Option<String> {
    let word = |i: usize| -> Option<u16> {
        Some(u16::from_be_bytes(
            raw.get(i * 2..i * 2 + 2)?.try_into().ok()?,
        ))
    };
    let ndigits = usize::from(word(0)?);
    let weight = i32::from(word(1)? as i16);
    let sign = word(2)?;
    let dscale = usize::from(word(3)?);
    if raw.len() != 8 + ndigits * 2 || dscale > 1000 || !(sign == 0 || sign == 0x4000) {
        return None;
    }
    let digits: Vec<u16> = (0..ndigits).map(|i| word(4 + i)).collect::<Option<_>>()?;
    if digits.iter().any(|d| *d > 9999) {
        return None;
    }
    let digit = |i: i32| -> u16 {
        usize::try_from(i)
            .ok()
            .and_then(|i| digits.get(i).copied())
            .unwrap_or(0)
    };
    let mut int = String::new();
    for i in 0..=weight.max(-1) {
        int.push_str(&format!("{:04}", digit(i)));
    }
    let int = int.trim_start_matches('0');
    let int = if int.is_empty() { "0" } else { int };
    let mut frac = String::new();
    let groups = i32::try_from(dscale.div_ceil(4)).ok()?;
    for k in 1..=groups {
        frac.push_str(&format!("{:04}", digit(weight + k)));
    }
    if (weight + groups + 1..i32::try_from(ndigits).ok()?).any(|i| digit(i) != 0) {
        return None;
    }
    frac.truncate(dscale);
    let negative = sign == 0x4000 && digits.iter().any(|d| *d != 0);
    let sign = if negative { "-" } else { "" };
    Some(if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    })
}

/// The Snowflake literal a value is bound as.
fn literal(value: &Bound) -> String {
    match value {
        Bound::Null => "NULL".into(),
        Bound::Text(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''")),
        Bound::Int(i) => i.to_string(),
        Bound::Numeric(n) => n.clone(),
        Bound::Float(f) => format!("{f:e}"),
        Bound::Bool(b) => format!("CAST('{b}' AS BOOLEAN)"),
        Bound::Date(d) => format!("CAST('{d}' AS DATE)"),
        Bound::Timestamp(t) => format!(
            "CAST('{}' AS TIMESTAMP_NTZ(9))",
            t.strftime("%Y-%m-%d %H:%M:%S%.f")
        ),
    }
}

/// A value of each type that stands for any value of it when a statement is described.
pub(crate) fn representative(oid: u32) -> Bound {
    match oid {
        BOOL => Bound::Bool(true),
        INT2 | INT4 | INT8 => Bound::Int(0),
        NUMERIC => Bound::Numeric("0".into()),
        FLOAT4 | FLOAT8 => Bound::Float(0.0),
        DATE => Bound::Date(jiff::civil::date(2000, 1, 1)),
        TIMESTAMP => Bound::Timestamp(jiff::civil::date(2000, 1, 1).at(0, 0, 0, 0)),
        _ => Bound::Text(String::new()),
    }
}

/// `sql` with each placeholder replaced by its value as a parenthesized Snowflake literal.
///
/// A placeholder may not stand in a select list, GROUP BY, ORDER BY, LIMIT, OFFSET, FETCH or
/// TOP, where a value could change a result column's type or be read as a column position. The
/// bound text is accepted only when it parses to exactly the statement's own syntax tree with
/// each placeholder replaced by its literal, so no value can change the statement's shape.
pub(crate) fn bind(
    sql: &str,
    placeholders: &Placeholders,
    values: &[Bound],
) -> Result<String, String> {
    if placeholders.count > values.len() {
        return Err("bind:missing value".into());
    }
    let mut statement = parse(sql)?;
    if let ControlFlow::Break(()) = statement.visit(&mut Positions) {
        return Err("unsupported:placeholder position".into());
    }
    let literals: Vec<String> = values.iter().map(literal).collect();
    let mut expected = Vec::with_capacity(literals.len());
    for l in &literals {
        let expr = Parser::new(&SnowflakeDialect {})
            .try_with_sql(l)
            .and_then(|mut p| p.parse_expr())
            .map_err(|_| "bind:literal".to_string())?;
        expected.push(expr);
    }
    let mut replace = Replace {
        expected: &expected,
        placeholders,
        missing: false,
    };
    let _ = VisitMut::visit(&mut statement, &mut replace);
    if replace.missing {
        return Err("bind:placeholder".into());
    }
    let mut found = placeholders.found.clone();
    found.sort_by_key(|(_, r, _)| std::cmp::Reverse(r.start));
    let mut out = sql.to_owned();
    for (n, at, cast) in found {
        let end = cast.filter(|_| placeholders.absorbs(n)).unwrap_or(at.end);
        out.replace_range(at.start..end, &format!("({})", literals[n - 1]));
    }
    if parse(&out)? != statement {
        return Err("bind:shape".into());
    }
    Ok(out)
}

fn parse(sql: &str) -> Result<Statement, String> {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, sql)
        .map_err(|_| "unsupported:parse".to_string())?;
    match <[Statement; 1]>::try_from(statements) {
        Ok([statement @ Statement::Query(_)]) => Ok(statement),
        _ => Err("unsupported:statement".into()),
    }
}

fn has_placeholder<V: Visit>(node: &V) -> bool {
    visit_expressions(node, |e| match e {
        Expr::Value(v) if matches!(v.value, Value::Placeholder(_)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

struct Positions;

impl Visitor for Positions {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if has_placeholder(&query.order_by)
            || has_placeholder(&query.limit_clause)
            || has_placeholder(&query.fetch)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if has_placeholder(&select.projection)
            || has_placeholder(&select.group_by)
            || has_placeholder(&select.top)
            || has_placeholder(&select.distinct)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

struct Replace<'a> {
    expected: &'a [Expr],
    placeholders: &'a Placeholders,
    missing: bool,
}

fn number(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Placeholder(p) => p.strip_prefix('$')?.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

impl VisitorMut for Replace<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Cast {
            kind: CastKind::DoubleColon,
            expr: inner,
            ..
        } = expr
            && let Some(n) = number(inner)
            && self.placeholders.absorbs(n)
            && let Some(literal) = self.expected.get(n.wrapping_sub(1))
        {
            *expr = Expr::Nested(Box::new(literal.clone()));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Value(v) = expr
            && let Value::Placeholder(p) = &v.value
        {
            match p
                .strip_prefix('$')
                .and_then(|n| n.parse::<usize>().ok())
                .and_then(|n| self.expected.get(n.wrapping_sub(1)))
            {
                Some(literal) => *expr = Expr::Nested(Box::new(literal.clone())),
                None => self.missing = true,
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound(sql: &str, values: &[Bound]) -> Result<String, String> {
        bind(sql, &placeholders(sql)?, values)
    }

    #[test]
    fn placeholders_in_strings_and_comments_are_not_parameters() {
        let p = placeholders("select '$1', x -- $2\nfrom t where a = $1 /* $3 */").unwrap();
        assert_eq!(p.count, 1);
        for sql in [
            "select 1 from t where a = $01",
            "select 1 from t where a = ?",
            "select 1 from t where a = :1",
        ] {
            assert!(
                placeholders(sql)
                    .and_then(|p| bind(sql, &p, &[Bound::Int(1)]))
                    .is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn each_value_becomes_a_literal_of_its_own_type() {
        let values = [
            Bound::Text("it's a \\ test".into()),
            Bound::Int(-7),
            Bound::Numeric("12.50".into()),
            Bound::Float(1.5),
            Bound::Bool(true),
            Bound::Date(jiff::civil::date(2026, 12, 4)),
            Bound::Timestamp(jiff::civil::date(2026, 12, 4).at(18, 30, 0, 250_000_000)),
            Bound::Null,
        ];
        assert_eq!(
            bound("select a from t where a = $1 and b = $2 and c = $3 and d = $4 and e = $5 and f = $6 and g = $7 and h = $8", &values).unwrap(),
            "select a from t where a = ('it''s a \\\\ test') and b = (-7) and c = (12.50) and d = (1.5e0) \
             and e = (CAST('true' AS BOOLEAN)) and f = (CAST('2026-12-04' AS DATE)) \
             and g = (CAST('2026-12-04 18:30:00.25' AS TIMESTAMP_NTZ(9))) and h = (NULL)"
        );
    }

    #[test]
    fn a_value_can_never_change_the_statement() {
        for evil in [
            "' or '1'='1",
            "\\' or 1 = 1 --",
            "'; drop table t; --",
            "$1",
            "*/ or 1=1 /*",
            "\\",
        ] {
            let sql = bound("select a from t where a = $1", &[Bound::Text(evil.into())]).unwrap();
            let Statement::Query(q) = parse(&sql).unwrap() else {
                panic!()
            };
            let sqlparser::ast::SetExpr::Select(s) = q.body.as_ref() else {
                panic!()
            };
            let Some(Expr::BinaryOp { right, .. }) = &s.selection else {
                panic!("{sql}")
            };
            let Expr::Nested(inner) = right.as_ref() else {
                panic!("{sql}")
            };
            let Expr::Value(v) = inner.as_ref() else {
                panic!("{sql}")
            };
            assert_eq!(v.value, Value::SingleQuotedString(evil.into()), "{sql}");
        }
    }

    #[test]
    fn placeholders_that_could_change_result_types_or_positions_are_refused() {
        for sql in [
            "select $1 from t",
            "select a + $1 from t",
            "select a from t order by $1",
            "select a from t group by $1",
            "select a from t limit $1",
            "select top $1 a from t",
            "select (select $1) from t",
            "select a from (select $1 as a) t",
        ] {
            assert!(bound(sql, &[Bound::Int(1)]).is_err(), "{sql}");
        }
        assert!(
            bound(
                "select a from t join u on t.a = $1 where b = $2 having count(*) > $3",
                &[Bound::Int(1), Bound::Int(2), Bound::Int(3)]
            )
            .is_ok()
        );
    }

    #[test]
    fn a_cast_that_types_a_placeholder_is_replaced_by_the_typed_literal() {
        assert_eq!(
            bound(
                "select a from t where a = $1::bigint and b = $2 :: date",
                &[Bound::Int(3), Bound::Date(jiff::civil::date(2026, 1, 2))]
            )
            .unwrap(),
            "select a from t where a = (3) and b = (CAST('2026-01-02' AS DATE))"
        );
        assert_eq!(
            bound(
                "select a from t where a = $1::bigint or b = $1",
                &[Bound::Int(3)]
            )
            .unwrap(),
            "select a from t where a = (3)::bigint or b = (3)"
        );
        assert_eq!(
            bound(
                "select a from t where a = $1::varchar(3)",
                &[Bound::Text("x".into())]
            )
            .unwrap(),
            "select a from t where a = ('x')::varchar(3)"
        );
    }

    #[test]
    fn types_come_from_the_client_then_casts_then_text() {
        let sql =
            "select a from t where a = $1 and b = $2::bigint and c = cast($3 as date) and d = $4";
        let p = placeholders(sql).unwrap();
        assert_eq!(
            types(sql, &p, &[0, 0, 0, FLOAT8]).unwrap(),
            vec![TEXT, INT8, DATE, FLOAT8]
        );
        assert!(types(sql, &p, &[0, 0, 0, 114]).is_err());
    }

    #[test]
    fn text_and_binary_values_decode_exactly() {
        assert_eq!(
            decode(INT8, 1, Some(&(-5i64).to_be_bytes())),
            Ok(Bound::Int(-5))
        );
        assert_eq!(decode(INT4, 0, Some(b"42")), Ok(Bound::Int(42)));
        assert_eq!(decode(BOOL, 0, Some(b"t")), Ok(Bound::Bool(true)));
        assert_eq!(decode(TEXT, 0, None), Ok(Bound::Null));
        assert!(decode(FLOAT8, 0, Some(b"NaN")).is_err());
        assert!(decode(NUMERIC, 0, Some(b"1e5")).is_err());
        assert_eq!(
            decode(DATE, 1, Some(&0i32.to_be_bytes())),
            Ok(Bound::Date(jiff::civil::date(2000, 1, 1)))
        );
        let numeric = |words: &[u16]| {
            words
                .iter()
                .flat_map(|w| w.to_be_bytes())
                .collect::<Vec<u8>>()
        };
        assert_eq!(
            decode(NUMERIC, 1, Some(&numeric(&[2, 0, 0, 4, 1234, 5678]))),
            Ok(Bound::Numeric("1234.5678".into()))
        );
        assert_eq!(
            decode(NUMERIC, 1, Some(&numeric(&[1, 0xffff, 0x4000, 3, 10]))),
            Ok(Bound::Numeric("-0.001".into()))
        );
        assert_eq!(
            decode(NUMERIC, 1, Some(&numeric(&[1, 1, 0, 0, 1]))),
            Ok(Bound::Numeric("10000".into()))
        );
        assert_eq!(
            decode(NUMERIC, 1, Some(&numeric(&[0, 0, 0, 2]))),
            Ok(Bound::Numeric("0.00".into()))
        );
        assert!(decode(NUMERIC, 1, Some(&numeric(&[0, 0, 0xC000, 0]))).is_err());
    }
}
