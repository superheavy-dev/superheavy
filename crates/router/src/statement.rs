use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, LimitClause, ObjectName, ObjectNamePart, Query, SetExpr, Statement, TopQuantity, Value,
    visit_relations,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;

fn one(sql: &str) -> Option<Statement> {
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).ok()?;
    (statements.len() == 1).then(|| statements.remove(0))
}

/// The statement printed back from its syntax tree: keyword case, whitespace and comments
/// normalized, identifiers, their quotes and literals kept.
pub(crate) fn normalized(sql: &str) -> Option<String> {
    one(sql).map(|s| s.to_string())
}

/// The row count the outermost LIMIT, FETCH or TOP of a SELECT asks for.
pub(crate) fn top_limit(sql: &str) -> Option<u64> {
    let Some(Statement::Query(query)) = one(sql) else {
        return None;
    };
    limit_of(&query)
}

fn limit_of(query: &Query) -> Option<u64> {
    if let Some(LimitClause::LimitOffset {
        limit: Some(limit), ..
    }) = &query.limit_clause
    {
        return integer(limit);
    }
    if let Some(fetch) = &query.fetch {
        return match &fetch.quantity {
            Some(quantity) if !fetch.percent => integer(quantity),
            _ => None,
        };
    }
    match query.body.as_ref() {
        SetExpr::Select(select) => match select.top.as_ref()?.quantity.as_ref()? {
            TopQuantity::Constant(n) => Some(*n),
            TopQuantity::Expr(e) => integer(e),
        },
        _ => None,
    }
}

fn integer(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        Expr::Nested(e) => integer(e),
        _ => None,
    }
}

/// The tables a write may have changed, each as the name parts it was written with, in the
/// case Snowflake resolves them to.
#[derive(Debug, PartialEq, Eq)]
pub enum Written {
    Named(Vec<Vec<String>>),
    /// The statement may have changed any table.
    Any,
}

/// Every table a DML statement names. A statement that cannot be parsed, names nothing, or
/// is not plain DML may change any table.
pub fn written(sql: &str) -> Written {
    let Some(statement) = one(sql) else {
        return Written::Any;
    };
    if !matches!(
        statement,
        Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
            | Statement::Truncate(_)
    ) {
        return Written::Any;
    }
    let mut named = Vec::new();
    let _ = visit_relations(&statement, |name: &ObjectName| {
        named.push(parts(name));
        ControlFlow::<()>::Continue(())
    });
    if named.is_empty()
        || named.iter().any(|n| {
            n.as_ref()
                .is_none_or(|parts| parts.iter().all(String::is_empty))
        })
    {
        return Written::Any;
    }
    Written::Named(named.into_iter().flatten().collect())
}

fn parts(name: &ObjectName) -> Option<Vec<String>> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(match ident.quote_style {
                Some(_) => ident.value.clone(),
                None => ident.value.to_ascii_uppercase(),
            }),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalization_keeps_identifiers_and_literals_but_not_layout() {
        assert_eq!(
            normalized("select  a\n  from t -- note\n where b = 'X  y'"),
            normalized("SELECT a FROM t WHERE b = 'X  y'")
        );
        assert_ne!(
            normalized("select a as x from t"),
            normalized("select a as y from t")
        );
        assert_ne!(
            normalized("select \"a\" from t"),
            normalized("select a from t")
        );
        assert_eq!(normalized("select 1; select 2"), None);
    }

    #[test]
    fn the_outermost_limit_or_top_is_read() {
        assert_eq!(top_limit("select a from t limit 10"), Some(10));
        assert_eq!(top_limit("select top 3 a from t"), Some(3));
        assert_eq!(
            top_limit("select a from t order by a fetch next 500 rows only"),
            Some(500)
        );
        assert_eq!(
            top_limit("select a from t order by a fetch first 1 row only"),
            Some(1)
        );
        assert_eq!(
            top_limit("select a from t order by a offset 0 rows fetch next 2 rows only"),
            Some(2)
        );
        assert_eq!(
            top_limit("select a from t order by a fetch next 1 rows with ties"),
            Some(1)
        );
        assert_eq!(
            top_limit("select a from t order by a fetch first 10 percent rows only"),
            None
        );
        assert_eq!(
            top_limit("select * from (select a from t fetch next 5 rows only) order by a"),
            None
        );
        assert_eq!(top_limit("select a from t order by a"), None);
        assert_eq!(
            top_limit("select * from (select a from t limit 5) order by a"),
            None
        );
    }

    #[test]
    fn dml_names_its_tables_and_anything_else_may_write_any() {
        assert_eq!(
            written("insert into sales.public.orders select * from \"staging\""),
            Written::Named(vec![
                vec!["SALES".into(), "PUBLIC".into(), "ORDERS".into()],
                vec!["staging".into()],
            ])
        );
        assert_eq!(
            written("delete from orders where id = 1"),
            Written::Named(vec![vec!["ORDERS".into()]])
        );
        assert_eq!(
            written("create or replace table t as select 1"),
            Written::Any
        );
        assert_eq!(written("call refresh()"), Written::Any);
        assert_eq!(written("not sql at all"), Written::Any);
    }

    #[test]
    fn every_spelling_of_a_write_to_orders_fences_orders() {
        for sql in [
            "insert into orders values (5, 'SOUTH', 1.00)",
            "insert into SALES..ORDERS values (5, 'SOUTH', 1.00)",
            "insert into sales.public.orders values (5, 'SOUTH', 1.00)",
            "insert into \"orders\" values (5, 'SOUTH', 1.00)",
            "insert into \"ORDERS\" values (5, 'SOUTH', 1.00)",
            "insert into identifier('orders') values (5, 'SOUTH', 1.00)",
            "insert overwrite into orders select * from orders",
            "insert all into orders into regions select 1, 'x', 1",
            "insert first when 1=1 then into orders select 1, 'x', 1",
            "/* c */ insert into orders values (5, 'SOUTH', 1.00)",
            "-- c\ninsert into orders values (5, 'SOUTH', 1.00)",
            "update orders set amount = 0",
            "update SALES..orders set amount = 0",
            "delete from orders",
            "delete from orders using regions where orders.region = regions.region",
            "merge into orders o using regions r on o.region = r.region when matched then delete",
            "truncate orders",
            "truncate table orders",
            "truncate table if exists orders",
            "copy into orders from @s",
            "with x as (select 1) insert into orders select * from x",
            "insert into orders with x as (select 1 a, 'x' b, 1 c) select * from x",
            "insert into orders values (5, 'SOUTH', 1.00);",
            "insert into orders values (5, 'SOUTH', 1.00) ; -- tail",
            "insert into \"SALES\".\"PUBLIC\".\"ORDERS\" values (1,'a',1)",
            "insert into sales.\"PUBLIC\".orders values (1,'a',1)",
            "insert into $tbl values (1,'a',1)",
        ] {
            let fenced = match written(sql) {
                Written::Any => true,
                Written::Named(names) => names
                    .iter()
                    .any(|n| n.last().is_some_and(|t| t.eq_ignore_ascii_case("ORDERS"))),
            };
            assert!(fenced, "{sql} => {:?}", written(sql));
        }
    }
}
