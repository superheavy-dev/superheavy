//! Bind values a driver sends with a statement, put into its text as literals of the type
//! Snowflake gives each bind, so the statement can be answered from the mirror.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use serde::Deserialize;
use serde_json::Value as Json;
use serde_json::value::RawValue;
use sqlparser::ast::{
    Expr, Query, SetExpr, Statement, Value, VisitMut, VisitorMut, visit_expressions,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

/// Why a statement's bind values were not put into its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unbound {
    /// The bindings are not a map from 1, 2, ... to one typed scalar each, such as the array of
    /// values a driver sends to run a statement once per row.
    Shape,
    /// A bind type or value without a literal of exactly that type, such as VARIANT or a
    /// TIMESTAMP_LTZ that depends on the session's time zone.
    Type,
    /// The statement is not one query, or does not parse.
    Statement,
    /// Placeholders other than all ? or all :1, :2, ..., or ones that do not match the bindings
    /// one to one.
    Placeholders,
    /// A placeholder outside WHERE and HAVING, where the bind's type could change a result
    /// column's type or be read as a column position.
    Position,
    /// The statement with its literals in place does not parse to the query with each
    /// placeholder replaced.
    Text,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    #[serde(rename = "type")]
    ty: String,
    value: Json,
    #[serde(default)]
    fmt: Json,
    #[serde(default)]
    schema: Json,
}

struct Bindings(BTreeMap<String, Binding>);

impl<'de> Deserialize<'de> for Bindings {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Unique;
        impl<'de> serde::de::Visitor<'de> for Unique {
            type Value = Bindings;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a map of bindings with distinct keys")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Bindings, A::Error> {
                let mut bindings = BTreeMap::new();
                while let Some((key, binding)) = map.next_entry::<String, Binding>()? {
                    if bindings.insert(key, binding).is_some() {
                        return Err(serde::de::Error::custom("repeated binding key"));
                    }
                }
                Ok(Bindings(bindings))
            }
        }
        deserializer.deserialize_map(Unique)
    }
}

/// The statement text with each placeholder replaced by its bind value as a literal, for a
/// query whose binds all have a literal of the same Snowflake type.
pub fn bind(sql: &str, bindings: &RawValue) -> Result<String, Unbound> {
    let Bindings(bindings) = serde_json::from_str(bindings.get()).map_err(|_| Unbound::Shape)?;
    let mut literals = BTreeMap::new();
    for (key, binding) in &bindings {
        let index = key
            .parse::<usize>()
            .ok()
            .filter(|i| *i >= 1 && i.to_string() == *key)
            .ok_or(Unbound::Shape)?;
        if !binding.fmt.is_null() || !binding.schema.is_null() {
            return Err(Unbound::Shape);
        }
        literals.insert(index, literal(binding)?);
    }
    if literals.keys().copied().ne(1..=literals.len()) {
        return Err(Unbound::Shape);
    }
    let dialect = SnowflakeDialect {};
    let mut statements = Parser::parse_sql(&dialect, sql).map_err(|_| Unbound::Statement)?;
    let statement = match (statements.pop(), statements.is_empty()) {
        (Some(statement @ Statement::Query(_)), true) => statement,
        _ => return Err(Unbound::Statement),
    };
    let placed = placeholders(sql)?;
    let named = placed.iter().map(|p| p.index).collect::<Vec<_>>();
    let mut found = Vec::new();
    let _ = visit_expressions(&statement, |expr| {
        if let Expr::Value(v) = expr
            && let Value::Placeholder(name) = &v.value
        {
            found.push(name.clone());
        }
        ControlFlow::<()>::Continue(())
    });
    let expected = placed.iter().map(|p| p.name.clone()).collect::<Vec<_>>();
    let mut used = named.clone();
    used.sort_unstable();
    used.dedup();
    if found != expected || used.into_iter().ne(1..=literals.len()) {
        return Err(Unbound::Placeholders);
    }
    if outside_predicates(&statement) {
        return Err(Unbound::Position);
    }
    let mut exprs = BTreeMap::new();
    for (index, text) in &literals {
        let parenthesized = format!("({text})");
        let mut parser = Parser::new(&dialect)
            .try_with_sql(&parenthesized)
            .map_err(|_| Unbound::Text)?;
        let expr = parser.parse_expr().map_err(|_| Unbound::Text)?;
        if parser.peek_token().token != Token::EOF {
            return Err(Unbound::Text);
        }
        exprs.insert(*index, expr);
    }
    let mut replaced = statement;
    let mut next = named.iter();
    let _ = replaced.visit(&mut Replace {
        next: &mut next,
        exprs: &exprs,
    });
    let mut text = String::with_capacity(sql.len());
    let mut copied = 0;
    for placeholder in &placed {
        text.push_str(&sql[copied..placeholder.start]);
        text.push('(');
        text.push_str(&literals[&placeholder.index]);
        text.push(')');
        copied = placeholder.end;
    }
    text.push_str(&sql[copied..]);
    match Parser::parse_sql(&dialect, &text).as_deref() {
        Ok([reparsed]) if *reparsed == replaced => Ok(text),
        _ => Err(Unbound::Text),
    }
}

fn literal(binding: &Binding) -> Result<String, Unbound> {
    let value = match &binding.value {
        Json::Null => None,
        Json::String(s) => Some(s.as_str()),
        _ => return Err(Unbound::Shape),
    };
    let Some(value) = value else {
        let ty = match binding.ty.as_str() {
            "ANY" => return Ok("NULL".into()),
            "FIXED" => "NUMBER(38,0)",
            "REAL" => "FLOAT",
            "TEXT" => "VARCHAR",
            "BOOLEAN" => "BOOLEAN",
            "DATE" => "DATE",
            "TIMESTAMP_NTZ" => "TIMESTAMP_NTZ(9)",
            _ => return Err(Unbound::Type),
        };
        return Ok(format!("CAST(NULL AS {ty})"));
    };
    match binding.ty.as_str() {
        "FIXED" => {
            let digits = value.strip_prefix('-').unwrap_or(value);
            let (int, frac) = digits.split_once('.').unwrap_or((digits, "0"));
            let decimal = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if decimal(int) && decimal(frac) {
                Ok(value.to_owned())
            } else {
                Err(Unbound::Type)
            }
        }
        "REAL" => value
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| format!("{f:e}"))
            .ok_or(Unbound::Type),
        "TEXT" => Ok(format!(
            "'{}'",
            value.replace('\\', "\\\\").replace('\'', "''")
        )),
        "BOOLEAN" => match value.to_ascii_lowercase().as_str() {
            text @ ("true" | "false") => Ok(format!("CAST('{text}' AS BOOLEAN)")),
            _ => Err(Unbound::Type),
        },
        "DATE" => {
            let millis: i64 = value.parse().map_err(|_| Unbound::Type)?;
            const DAY: i64 = 86_400_000;
            if millis % DAY != 0 {
                return Err(Unbound::Type);
            }
            let date = jiff::civil::date(1970, 1, 1)
                .checked_add(
                    jiff::Span::new()
                        .try_days(millis / DAY)
                        .map_err(|_| Unbound::Type)?,
                )
                .map_err(|_| Unbound::Type)?;
            if date.year() < 1 {
                return Err(Unbound::Type);
            }
            Ok(format!(
                "CAST('{:04}-{:02}-{:02}' AS DATE)",
                date.year(),
                date.month(),
                date.day()
            ))
        }
        "TIMESTAMP_NTZ" => {
            let nanos: i128 = value.parse().map_err(|_| Unbound::Type)?;
            let at = jiff::Timestamp::from_nanosecond(nanos).map_err(|_| Unbound::Type)?;
            let t = jiff::tz::TimeZone::UTC.to_datetime(at);
            if t.year() < 1 {
                return Err(Unbound::Type);
            }
            let nanos = t.subsec_nanosecond();
            let fraction = if nanos % 1_000 == 0 {
                format!("{:06}", nanos / 1_000)
            } else {
                format!("{nanos:09}")
            };
            Ok(format!(
                "CAST('{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{fraction}' AS TIMESTAMP_NTZ(9))",
                t.year(),
                t.month(),
                t.day(),
                t.hour(),
                t.minute(),
                t.second(),
            ))
        }
        _ => Err(Unbound::Type),
    }
}

struct Placed {
    name: String,
    index: usize,
    start: usize,
    end: usize,
}

/// The placeholders in the statement text in order, with their byte ranges.
fn placeholders(sql: &str) -> Result<Vec<Placed>, Unbound> {
    let tokens = Tokenizer::new(&SnowflakeDialect {}, sql)
        .tokenize_with_location()
        .map_err(|_| Unbound::Statement)?;
    let offset = offsets(sql);
    let mut placed = Vec::new();
    let mut question = 0;
    let mut tokens = tokens.iter().peekable();
    while let Some(TokenWithSpan { token, span }) = tokens.next() {
        match token {
            Token::Placeholder(name) if name == "?" => {
                question += 1;
                placed.push(Placed {
                    name: name.clone(),
                    index: question,
                    start: offset(span.start)?,
                    end: offset(span.end)?,
                });
            }
            Token::Placeholder(name) if !name.starts_with('$') => {
                return Err(Unbound::Placeholders);
            }
            Token::Colon => {
                if let Some(TokenWithSpan {
                    token: Token::Number(digits, false),
                    span: number,
                }) = tokens.peek()
                    && number.start == span.end
                {
                    let index = digits
                        .parse::<usize>()
                        .ok()
                        .filter(|i| *i >= 1 && i.to_string() == *digits)
                        .ok_or(Unbound::Placeholders)?;
                    placed.push(Placed {
                        name: format!(":{digits}"),
                        index,
                        start: offset(span.start)?,
                        end: offset(number.end)?,
                    });
                    tokens.next();
                }
            }
            _ => {}
        }
    }
    let questions = placed.iter().filter(|p| p.name == "?").count();
    if questions != 0 && questions != placed.len() {
        return Err(Unbound::Placeholders);
    }
    Ok(placed)
}

/// Maps a tokenizer location, a 1-based line and character column, to a byte offset.
fn offsets(sql: &str) -> impl Fn(Location) -> Result<usize, Unbound> + '_ {
    move |at: Location| {
        let (mut line, mut column) = (1, 1);
        for (offset, c) in sql.char_indices() {
            if (line, column) == (at.line, at.column) {
                return Ok(offset);
            }
            if c == '\n' {
                line += 1;
                column = 1;
            } else {
                column += 1;
            }
        }
        if (line, column) == (at.line, at.column) {
            Ok(sql.len())
        } else {
            Err(Unbound::Text)
        }
    }
}

/// Whether a placeholder appears anywhere but in a WHERE or HAVING condition.
fn outside_predicates(statement: &Statement) -> bool {
    struct Local {
        depth: usize,
    }
    impl VisitorMut for Local {
        type Break = ();
        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.depth == 0
                && let Expr::Value(v) = expr
                && matches!(v.value, Value::Placeholder(_))
            {
                v.value = Value::Null;
            }
            ControlFlow::Continue(())
        }
    }
    struct Strip;
    impl VisitorMut for Strip {
        type Break = ();
        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            fn strip(body: &mut SetExpr) {
                match body {
                    SetExpr::Select(select) => {
                        for predicate in [&mut select.selection, &mut select.having]
                            .into_iter()
                            .flatten()
                        {
                            let _ = predicate.visit(&mut Local { depth: 0 });
                        }
                    }
                    SetExpr::SetOperation { left, right, .. } => {
                        strip(left);
                        strip(right);
                    }
                    _ => {}
                }
            }
            strip(&mut query.body);
            ControlFlow::Continue(())
        }
    }
    let mut stripped = statement.clone();
    let _ = stripped.visit(&mut Strip);
    visit_expressions(&stripped, |expr| match expr {
        Expr::Value(v) if matches!(v.value, Value::Placeholder(_)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

struct Replace<'a, I> {
    next: &'a mut I,
    exprs: &'a BTreeMap<usize, Expr>,
}

impl<'a, I: Iterator<Item = &'a usize>> VisitorMut for Replace<'_, I> {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Value(v) = expr
            && matches!(v.value, Value::Placeholder(_))
            && let Some(index) = self.next.next()
        {
            *expr = self.exprs[index].clone();
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound(sql: &str, bindings: &str) -> Result<String, Unbound> {
        let raw: Box<RawValue> = serde_json::from_str(bindings).unwrap();
        bind(sql, &raw)
    }

    #[test]
    fn each_bind_type_becomes_a_literal_of_that_type() {
        let cases = [
            (r#"{"type": "FIXED", "value": "42"}"#, "(42)"),
            (r#"{"type": "FIXED", "value": "-7"}"#, "(-7)"),
            (r#"{"type": "FIXED", "value": "12.50"}"#, "(12.50)"),
            (r#"{"type": "REAL", "value": "1.5"}"#, "(1.5e0)"),
            (r#"{"type": "REAL", "value": "-2.5e-10"}"#, "(-2.5e-10)"),
            (r#"{"type": "TEXT", "value": "New York"}"#, "('New York')"),
            (
                r#"{"type": "BOOLEAN", "value": "true"}"#,
                "(CAST('true' AS BOOLEAN))",
            ),
            (
                r#"{"type": "BOOLEAN", "value": "False"}"#,
                "(CAST('false' AS BOOLEAN))",
            ),
            (
                r#"{"type": "DATE", "value": "1796342400000"}"#,
                "(CAST('2026-12-04' AS DATE))",
            ),
            (
                r#"{"type": "DATE", "value": "-86400000"}"#,
                "(CAST('1969-12-31' AS DATE))",
            ),
            (
                r#"{"type": "TIMESTAMP_NTZ", "value": "1796407200123456000"}"#,
                "(CAST('2026-12-04 18:00:00.123456' AS TIMESTAMP_NTZ(9)))",
            ),
            (
                r#"{"type": "TIMESTAMP_NTZ", "value": "-1"}"#,
                "(CAST('1969-12-31 23:59:59.999999999' AS TIMESTAMP_NTZ(9)))",
            ),
            (r#"{"type": "ANY", "value": null}"#, "(NULL)"),
            (
                r#"{"type": "FIXED", "value": null}"#,
                "(CAST(NULL AS NUMBER(38,0)))",
            ),
            (
                r#"{"type": "TEXT", "value": null}"#,
                "(CAST(NULL AS VARCHAR))",
            ),
            (
                r#"{"type": "DATE", "value": null, "fmt": null, "schema": null}"#,
                "(CAST(NULL AS DATE))",
            ),
        ];
        for (binding, literal) in cases {
            assert_eq!(
                bound(
                    "select a from t where a = ?",
                    &format!(r#"{{"1": {binding}}}"#)
                ),
                Ok(format!("select a from t where a = {literal}")),
                "{binding}"
            );
        }
    }

    #[test]
    fn bindings_as_the_python_connector_and_jdbc_driver_send_them() {
        let python = r#"{"1":{"type":"TEXT","value":"New York"},"2":{"type":"BOOLEAN","value":"true"},"3":{"type":"DATE","value":"1795996800000"},"4":{"type":"TIMESTAMP_NTZ","value":"1796026500123457000"},"5":{"type":"REAL","value":"3.1"},"6":{"type":"FIXED","value":"12.51"}}"#;
        assert_eq!(
            bound("select id from trips where city = ? and paid = ? and day >= ? and started < ? and distance > ? and fare < ?", python),
            Ok("select id from trips where city = ('New York') and paid = (CAST('true' AS BOOLEAN)) and day >= (CAST('2026-11-30' AS DATE)) and started < (CAST('2026-11-30 08:15:00.123457' AS TIMESTAMP_NTZ(9))) and distance > (3.1e0) and fare < (12.51)".into())
        );
        let jdbc = r#"{"1":{"fmt":null,"schema":null,"type":"DATE","value":"1795996800000"},"2":{"fmt":null,"schema":null,"type":"BOOLEAN","value":"true"},"3":{"fmt":null,"schema":null,"type":"REAL","value":"3.1"},"4":{"fmt":null,"schema":null,"type":"FIXED","value":"12.51"},"5":{"fmt":null,"schema":null,"type":"ANY","value":null}}"#;
        assert_eq!(
            bound("select id from trips where day >= ? and paid = ? and distance > ? and fare < ? and city <> ?", jdbc),
            Ok("select id from trips where day >= (CAST('2026-11-30' AS DATE)) and paid = (CAST('true' AS BOOLEAN)) and distance > (3.1e0) and fare < (12.51) and city <> (NULL)".into())
        );
        let jdbc_timestamp = r#"{"1":{"fmt":null,"schema":null,"type":"TIMESTAMP_LTZ","value":"1796026500123457000"}}"#;
        assert_eq!(
            bound("select id from trips where started < ?", jdbc_timestamp),
            Err(Unbound::Type)
        );
    }

    #[test]
    fn text_values_cannot_leave_their_literal() {
        for value in [
            "it's",
            r"back\slash",
            r"\",
            r"\'; select 1; --",
            "'' or 1 = 1 --",
            "line\nbreak\ttab\r",
            "$$ dollar $$",
            "?",
            ":1",
            "São Paulo 東京",
            "/* x */ --",
        ] {
            let bindings = serde_json::json!({"1": {"type": "TEXT", "value": value}}).to_string();
            let text = bound("select a from t where b = ? and c = 1", &bindings).unwrap();
            let statements = Parser::parse_sql(&SnowflakeDialect {}, &text).unwrap();
            let [Statement::Query(query)] = statements.as_slice() else {
                panic!("{text}")
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("{text}")
            };
            let expected = format!(
                "b = ({}) AND c = 1",
                Expr::value(Value::SingleQuotedString(value.into()))
            );
            assert_eq!(
                select.selection.as_ref().unwrap().to_string(),
                expected,
                "{value:?}"
            );
        }
    }

    #[test]
    fn question_marks_and_numbered_placeholders_take_their_own_binding() {
        let two = r#"{"1": {"type": "FIXED", "value": "1"}, "2": {"type": "TEXT", "value": "x"}}"#;
        assert_eq!(
            bound("select a from t where a = ? and b = ? or c = '?' -- ?", two),
            Ok("select a from t where a = (1) and b = ('x') or c = '?' -- ?".into())
        );
        assert_eq!(
            bound("select a from t where b = :2 and a = :1 or a > :1", two),
            Ok("select a from t where b = ('x') and a = (1) or a > (1)".into())
        );
        assert_eq!(
            bound(
                "select a from t group by a having sum(b) > ? and max(c) = ?",
                two
            ),
            Ok("select a from t group by a having sum(b) > (1) and max(c) = ('x')".into())
        );
        assert_eq!(
            bound(
                "select a from t where a in (select b from u where c = ?) and d = ?",
                two
            ),
            Ok("select a from t where a in (select b from u where c = (1)) and d = ('x')".into())
        );
        assert_eq!(
            bound(
                "select a from (select b from u where c = ?) x where exists (select 1 from v group by d having max(e) = ?)",
                two
            ),
            Ok("select a from (select b from u where c = (1)) x where exists (select 1 from v group by d having max(e) = ('x'))".into())
        );
        assert_eq!(
            bound(
                "select a\nfrom t\nwhere b = 'é'\n  and a = ? and c = ?",
                two
            ),
            Ok("select a\nfrom t\nwhere b = 'é'\n  and a = (1) and c = ('x')".into())
        );
    }

    #[test]
    fn unsafe_or_ambiguous_bindings_are_not_put_into_the_text() {
        let one = r#"{"1": {"type": "FIXED", "value": "1"}}"#;
        let two = r#"{"1": {"type": "FIXED", "value": "1"}, "2": {"type": "FIXED", "value": "2"}}"#;
        let cases = [
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": ["1", "2"]}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"[{"type": "FIXED", "value": "1"}]"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"0": {"type": "FIXED", "value": "1"}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"01": {"type": "FIXED", "value": "1"}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ? and b = ?",
                r#"{"1": {"type": "FIXED", "value": "1"}, "3": {"type": "FIXED", "value": "3"}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": "1", "fmt": "x"}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": "1", "extra": 1}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": 1}}"#,
                Unbound::Shape,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "VARIANT", "value": "{}"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "OBJECT", "value": "{}"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "ARRAY", "value": "[]"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "BINARY", "value": "00"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "TIME", "value": "0"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "TIMESTAMP_LTZ", "value": "0"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "TIMESTAMP_TZ", "value": "0 1440"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "VARIANT", "value": null}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "fixed", "value": "1"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": "1e3"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": "1 or 1=1"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": ".5"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "REAL", "value": "NaN"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "REAL", "value": "inf"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "BOOLEAN", "value": "1"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "DATE", "value": "1796342400001"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "DATE", "value": "2026-12-04"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "DATE", "value": "-62167219200000"}}"#,
                Unbound::Type,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "TIMESTAMP_NTZ", "value": "x"}}"#,
                Unbound::Type,
            ),
            ("select a from t where a = ?", two, Unbound::Placeholders),
            (
                "select a from t where a = ? and b = ?",
                one,
                Unbound::Placeholders,
            ),
            ("select a from t where a = 1", one, Unbound::Placeholders),
            (
                "select a from t where a = ? and b = :1",
                one,
                Unbound::Placeholders,
            ),
            ("select a from t where a = :1", two, Unbound::Placeholders),
            (
                "select a from t where a = :2 and b = :3",
                two,
                Unbound::Placeholders,
            ),
            (
                "select a from t where a = :name",
                one,
                Unbound::Placeholders,
            ),
            ("select a from t where a = ?1", one, Unbound::Placeholders),
            ("select ? from t", one, Unbound::Position),
            ("select a + ? from t where b = 1", one, Unbound::Position),
            ("select a from t order by ?", one, Unbound::Position),
            ("select a from t group by ?", one, Unbound::Position),
            ("select a from t limit ?", one, Unbound::Position),
            (
                "select a from t join u on t.a = u.a and u.b = ?",
                one,
                Unbound::Position,
            ),
            (
                "with q as (select ? as x) select x from q",
                one,
                Unbound::Position,
            ),
            (
                "select id from t where id in (select ? from u)",
                one,
                Unbound::Position,
            ),
            (
                "select a from t where a = ?",
                r#"{"1": {"type": "FIXED", "value": "1"}, "1": {"type": "FIXED", "value": "2"}}"#,
                Unbound::Shape,
            ),
            (
                "select id from t where id = (select b from u order by ? limit 1)",
                one,
                Unbound::Position,
            ),
            (
                "select id from t where exists (select 1 from u join v on u.a = v.a and v.b = ?)",
                one,
                Unbound::Position,
            ),
            (
                "select id from t where id = ? and id in (select ? from v)",
                two,
                Unbound::Position,
            ),
            ("insert into t values (?)", one, Unbound::Statement),
            (
                "select a from t where a = ?; select 1",
                one,
                Unbound::Statement,
            ),
            ("select from where ?", one, Unbound::Statement),
        ];
        let mut wrong = Vec::new();
        for (sql, bindings, why) in cases {
            let got = bound(sql, bindings);
            if got != Err(why) {
                wrong.push(format!("{sql} {bindings}: expected {why:?}, got {got:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
