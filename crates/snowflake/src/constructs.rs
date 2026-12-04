use std::collections::BTreeSet;
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, DataType, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, JoinOperator, OrderByKind, Query, Select, SelectItem, SetExpr, SetOperator,
    SetQuantifier, Statement, TableFactor, TableWithJoins, UnaryOperator, Value, Visit, Visitor,
    WildcardAdditionalOptions,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;

/// Functions a read may call and still count as servable before the engine's own allowlist
/// exists. AVG, division and casts are left out because Snowflake's NUMBER scale rules differ
/// from DuckDB's.
pub const FUNCTIONS: [&str; 8] = [
    "COUNT", "SUM", "MIN", "MAX", "COALESCE", "UPPER", "LOWER", "ABS",
];

/// The constructs in SQL that fall outside the conservative allowlist a read must stay inside to
/// count as servable, or an empty list when every construct is on it.
///
/// The allowlist covers one SELECT statement with CTEs, subqueries, inner and outer joins,
/// WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, DISTINCT and UNION ALL over base tables; column
/// references; number, string, boolean and NULL literals and DATE literals; comparisons,
/// AND/OR/NOT, +, - and *; IN, BETWEEN, IS [NOT] NULL, LIKE and CASE; and the functions in
/// [FUNCTIONS] without window or filter clauses.
///
/// Each entry names a construct kind or a function name, never a literal or any other part of
/// the statement's text.
pub fn unsupported_constructs(sql: &str) -> Vec<String> {
    let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, sql) else {
        return vec!["statement the parser does not read".into()];
    };
    let [Statement::Query(query)] = statements.as_slice() else {
        return vec!["statement other than a single query".into()];
    };
    let mut check = Check::default();
    let _ = query.visit(&mut check);
    check.found.into_iter().collect()
}

#[derive(Default)]
struct Check {
    found: BTreeSet<String>,
}

impl Check {
    fn flag(&mut self, construct: impl Into<String>) {
        self.found.insert(construct.into());
    }

    fn set_expr(&mut self, body: &SetExpr) {
        match body {
            SetExpr::Select(_) | SetExpr::Query(_) => {}
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                if !(*op == SetOperator::Union && *set_quantifier == SetQuantifier::All) {
                    self.flag("set operation other than UNION ALL");
                }
                self.set_expr(left);
                self.set_expr(right);
            }
            SetExpr::Values(_) => self.flag("VALUES list"),
            _ => self.flag("statement other than a single query"),
        }
    }

    fn joins(&mut self, from: &[TableWithJoins]) {
        for table in from {
            for join in &table.joins {
                match join.join_operator {
                    JoinOperator::Join(_)
                    | JoinOperator::Inner(_)
                    | JoinOperator::Left(_)
                    | JoinOperator::LeftOuter(_)
                    | JoinOperator::Right(_)
                    | JoinOperator::RightOuter(_)
                    | JoinOperator::FullOuter(_)
                    | JoinOperator::CrossJoin(_) => {}
                    _ => self.flag(format!("{} join", kind(&join.join_operator))),
                }
            }
        }
    }

    fn wildcard(&mut self, options: &WildcardAdditionalOptions) {
        if options.opt_ilike.is_some()
            || options.opt_exclude.is_some()
            || options.opt_except.is_some()
            || options.opt_replace.is_some()
            || options.opt_rename.is_some()
        {
            self.flag("wildcard modifier");
        }
    }
}

impl Visitor for Check {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if query.with.as_ref().is_some_and(|with| with.recursive) {
            self.flag("recursive CTE");
        }
        if query.fetch.is_some() {
            self.flag("FETCH");
        }
        if !query.locks.is_empty() || query.for_clause.is_some() {
            self.flag("locking or FOR clause");
        }
        if query.settings.is_some() || query.format_clause.is_some() {
            self.flag("query settings");
        }
        if !query.pipe_operators.is_empty() {
            self.flag("pipe operator");
        }
        if let Some(order_by) = &query.order_by
            && (!matches!(order_by.kind, OrderByKind::Expressions(_))
                || order_by.interpolate.is_some())
        {
            self.flag("ORDER BY ALL or INTERPOLATE");
        }
        self.set_expr(&query.body);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if matches!(select.distinct, Some(Distinct::On(_))) {
            self.flag("DISTINCT ON");
        }
        if select.top.is_some() {
            self.flag("TOP");
        }
        if select.into.is_some() {
            self.flag("SELECT INTO");
        }
        if select.exclude.is_some() || select.select_modifiers.is_some() {
            self.flag("select modifier");
        }
        if !select.lateral_views.is_empty() {
            self.flag("LATERAL");
        }
        if select.prewhere.is_some()
            || !select.connect_by.is_empty()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
        {
            self.flag("dialect clause");
        }
        if !select.named_window.is_empty() {
            self.flag("window function");
        }
        if select.qualify.is_some() {
            self.flag("QUALIFY");
        }
        if select.value_table_mode.is_some() {
            self.flag("value table");
        }
        match &select.group_by {
            GroupByExpr::Expressions(_, modifiers) if modifiers.is_empty() => {}
            GroupByExpr::Expressions(..) => self.flag("GROUP BY modifier"),
            GroupByExpr::All(_) => self.flag("GROUP BY ALL"),
        }
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
                    self.wildcard(options)
                }
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. } => {}
                _ => self.flag("select item kind"),
            }
        }
        self.joins(&select.from);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        match factor {
            TableFactor::Table {
                args,
                with_hints,
                version,
                partitions,
                json_path,
                sample,
                index_directives,
                ..
            } => {
                if args.is_some() {
                    self.flag("table function");
                }
                if version.is_some() {
                    self.flag("time travel");
                }
                if sample.is_some() {
                    self.flag("sampling");
                }
                if !with_hints.is_empty()
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || !index_directives.is_empty()
                {
                    self.flag("table modifier");
                }
            }
            TableFactor::Derived {
                lateral, sample, ..
            } => {
                if *lateral {
                    self.flag("LATERAL");
                }
                if sample.is_some() {
                    self.flag("sampling");
                }
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.joins(std::slice::from_ref(table_with_joins.as_ref())),
            other => self.flag(format!("{} in FROM", kind(other))),
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Nested(_)
            | Expr::Subquery(_)
            | Expr::Exists { .. }
            | Expr::Case { .. }
            | Expr::Between { .. }
            | Expr::In { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(..) => {}
            Expr::Value(value) => match value.value {
                Value::Number(..)
                | Value::SingleQuotedString(_)
                | Value::Boolean(_)
                | Value::Null => {}
                _ => self.flag("literal kind"),
            },
            Expr::TypedString(typed) if typed.data_type == DataType::Date => {}
            Expr::TypedString(_) => self.flag("typed literal other than DATE"),
            Expr::Like {
                any, escape_char, ..
            } => {
                if *any || escape_char.is_some() {
                    self.flag("LIKE ANY or ESCAPE");
                }
            }
            Expr::UnaryOp { op, .. } => {
                if !matches!(
                    op,
                    UnaryOperator::Not | UnaryOperator::Minus | UnaryOperator::Plus
                ) {
                    self.flag("unary operator");
                }
            }
            Expr::BinaryOp { op, .. } => match op {
                BinaryOperator::Plus
                | BinaryOperator::Minus
                | BinaryOperator::Multiply
                | BinaryOperator::Gt
                | BinaryOperator::Lt
                | BinaryOperator::GtEq
                | BinaryOperator::LtEq
                | BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::And
                | BinaryOperator::Or => {}
                BinaryOperator::Divide => self.flag("division"),
                _ => self.flag("operator"),
            },
            Expr::Function(function) => {
                let name = function.name.to_string().to_uppercase();
                if !FUNCTIONS.contains(&name.as_str()) {
                    self.flag(format!("function {name}"));
                }
                if function.over.is_some() {
                    self.flag("window function");
                }
                if function.filter.is_some()
                    || !function.within_group.is_empty()
                    || function.null_treatment.is_some()
                {
                    self.flag("aggregate clause");
                }
                if !matches!(function.parameters, FunctionArguments::None) {
                    self.flag("function parameters");
                }
                match &function.args {
                    FunctionArguments::List(list) => {
                        if !list.clauses.is_empty() {
                            self.flag("aggregate clause");
                        }
                        for arg in &list.args {
                            if !matches!(
                                arg,
                                FunctionArg::Unnamed(
                                    FunctionArgExpr::Expr(_) | FunctionArgExpr::Wildcard
                                )
                            ) {
                                self.flag("function argument kind");
                            }
                        }
                    }
                    FunctionArguments::None => self.flag(format!("function {name}")),
                    FunctionArguments::Subquery(_) => self.flag("function argument kind"),
                }
            }
            Expr::JsonAccess { .. } | Expr::CompoundFieldAccess { .. } => {
                self.flag("semi-structured access")
            }
            Expr::Collate { .. } => self.flag("COLLATE"),
            Expr::Cast { .. } => self.flag("cast"),
            other => self.flag(kind(other)),
        }
        ControlFlow::Continue(())
    }
}

/// The variant name of an AST node, which names its kind without any of its contents.
fn kind(node: &impl std::fmt::Debug) -> String {
    format!("{node:?}")
        .split(|c: char| !c.is_ascii_alphanumeric())
        .next()
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "4111-1111-1111-1111";

    #[test]
    fn dashboard_reads_over_base_tables_are_on_the_allowlist() {
        for sql in [
            "select region, count(*), sum(amount) from sales where day >= date '2026-01-01' and status in ('paid', 'sent') group by region order by 2 desc limit 50",
            "with recent as (select * from orders where id between 1 and 10) select o.id, c.name from recent o left join customers c on c.id = o.customer_id",
            "select case when amount > 100 then 'big' else 'small' end as size, coalesce(note, '') from orders where name like 'A%' and note is not null",
            "select distinct upper(sku) from items union all select lower(sku) from archived_items",
            "select id from t where exists (select 1 from u where u.id = t.id) and -amount * 2 < 10",
        ] {
            assert_eq!(unsupported_constructs(sql), Vec::<String>::new(), "{sql}");
        }
    }

    #[test]
    fn constructs_whose_semantics_differ_or_are_untested_are_named() {
        for (sql, construct) in [
            ("select avg(x) from t", "function AVG"),
            ("select a / b from t", "division"),
            ("select x::float from t", "cast"),
            (
                "select row_number() over (order by x) from t",
                "window function",
            ),
            ("select v:customer.name from t", "semi-structured access"),
            ("select * from t at(offset => -60)", "time travel"),
            ("select * from t sample (10)", "sampling"),
            ("select current_timestamp()", "function CURRENT_TIMESTAMP"),
            ("select a from t qualify a > 1", "QUALIFY"),
            (
                "select a from t intersect select a from u",
                "set operation other than UNION ALL",
            ),
            ("select a collate 'en-ci' from t", "COLLATE"),
            (
                "select timestamp '2026-01-01 00:00:00' from t",
                "typed literal other than DATE",
            ),
            (
                "insert into t select * from u",
                "statement other than a single query",
            ),
            ("select 1; select 2", "statement other than a single query"),
            ("selec nothing", "statement the parser does not read"),
        ] {
            let found = unsupported_constructs(sql);
            assert!(found.iter().any(|c| c == construct), "{sql}: {found:?}");
        }
        let flatten = unsupported_constructs("select * from table(flatten(input => t.v))");
        assert!(!flatten.is_empty(), "{flatten:?}");
    }

    #[test]
    fn reasons_never_carry_literals_from_the_statement() {
        for sql in [
            format!("select * from t where card = '{SECRET}' and to_char(x) = '{SECRET}'"),
            format!("select parse_json('{{\"k\": \"{SECRET}\"}}'):k from t"),
            format!("select * from t where card = $${SECRET}$$"),
            format!("select '{SECRET}'::variant from t"),
            format!("select * from t where '{SECRET}' rlike card"),
            format!("insert into t values ('{SECRET}')"),
            format!("select * from t where card = '{SECRET}"),
            format!("select {SECRET} from t where x in (select '{SECRET}' from u)"),
        ] {
            for reason in unsupported_constructs(&sql) {
                assert!(!reason.contains("4111"), "{reason}");
                assert!(!reason.contains('\''), "{reason}");
            }
        }
    }
}
