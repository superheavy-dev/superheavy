use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, ExcludeSelectItem, Expr, InTarget, JoinConstraint, JoinOperator, ObjectName,
    Query, RenameSelectItem, Select, SelectItem, SetExpr, Statement, TableAlias, TableFactor,
    UnaryOperator, Visit, Visitor,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use superheavy_core::selection::PredicateColumn;
use superheavy_core::{Ident, TableRef};

/// The base tables a read touched, each with the columns the access log recorded for it.
pub type BaseColumns = BTreeMap<TableRef, BTreeSet<String>>;

/// The columns of TABLES that the WHERE, JOIN ON and QUALIFY predicates of SQL compare, with
/// equality to a constant marked as a point lookup.
///
/// Aliases, CTEs and subqueries in FROM that project plain columns are followed to their base
/// tables. SQL that does not parse, and columns that do not resolve to exactly one base
/// column, are left out.
pub fn predicate_columns(sql: &str, tables: &BaseColumns) -> Vec<PredicateColumn> {
    let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, sql) else {
        return Vec::new();
    };
    let mut walk = Walk {
        tables,
        found: BTreeSet::new(),
    };
    for statement in &statements {
        if let Statement::Query(query) = statement {
            walk.query(query, &Ctes::new());
        }
    }
    walk.found.into_iter().collect()
}

type BaseColumn = (TableRef, String);
type Output = BTreeMap<String, Option<BaseColumn>>;
type Ctes = BTreeMap<String, Option<Output>>;
type Aliases<'a> = BTreeMap<String, &'a Expr>;

enum Source {
    Base(TableRef),
    Derived(Option<Output>),
}

struct Relation {
    name: Option<String>,
    source: Source,
}

impl Relation {
    fn unknown(name: Option<String>) -> Self {
        Relation {
            name,
            source: Source::Derived(None),
        }
    }
}

struct Walk<'a> {
    tables: &'a BaseColumns,
    found: BTreeSet<PredicateColumn>,
}

impl Walk<'_> {
    fn query(&mut self, query: &Query, outer: &Ctes) -> Option<Output> {
        let mut ctes = outer.clone();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let output = self.query(&cte.query, &ctes);
                ctes.insert(
                    normalize(&cte.alias.name),
                    output.filter(|_| cte.alias.columns.is_empty()),
                );
            }
        }
        self.set_expr(&query.body, &ctes)
    }

    fn set_expr(&mut self, body: &SetExpr, ctes: &Ctes) -> Option<Output> {
        match body {
            SetExpr::Select(select) => Some(self.select(select, ctes)),
            SetExpr::Query(query) => self.query(query, ctes),
            SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left, ctes);
                self.set_expr(right, ctes);
                None
            }
            _ => None,
        }
    }

    fn select(&mut self, select: &Select, ctes: &Ctes) -> Output {
        let mut scope = Vec::new();
        let mut joins = Vec::new();
        for from in &select.from {
            scope.push(self.relation(&from.relation, ctes));
            for join in &from.joins {
                scope.push(self.relation(&join.relation, ctes));
                if let Some(JoinConstraint::On(on)) = join_constraint(&join.join_operator) {
                    joins.push(on);
                }
            }
        }
        for on in joins {
            self.predicate(on, &scope, &Aliases::new(), ctes);
        }
        let aliases: Aliases = select
            .projection
            .iter()
            .filter_map(|item| match item {
                SelectItem::ExprWithAlias { expr, alias } => Some((normalize(alias), expr)),
                _ => None,
            })
            .collect();
        for predicate in select.selection.iter().chain(&select.qualify) {
            self.predicate(predicate, &scope, &aliases, ctes);
        }
        for item in &select.projection {
            self.subqueries(item, ctes);
        }
        if let Some(having) = &select.having {
            self.subqueries(having, ctes);
        }

        let mut output = Output::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    if let Some(name) = column_name(expr) {
                        output.insert(name, self.resolve(expr, &scope));
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    output.insert(normalize(alias), self.resolve(expr, &scope));
                }
                SelectItem::Wildcard(options) => {
                    let mut columns: Output = scope.iter().flat_map(|r| self.columns(r)).collect();
                    let excluded: Option<Vec<String>> = match &options.opt_exclude {
                        None => Some(Vec::new()),
                        Some(ExcludeSelectItem::Single(name)) => last_name(name).map(|n| vec![n]),
                        Some(ExcludeSelectItem::Multiple(names)) => {
                            names.iter().map(last_name).collect()
                        }
                    };
                    let Some(excluded) = excluded
                        .filter(|_| options.opt_ilike.is_none() && options.opt_alias.is_none())
                    else {
                        output.extend(columns.into_keys().map(|column| (column, None)));
                        continue;
                    };
                    let excepted = options.opt_except.iter().flat_map(|except| {
                        std::iter::once(&except.first_element).chain(&except.additional_elements)
                    });
                    for column in excluded.into_iter().chain(excepted.map(normalize)) {
                        columns.remove(&column);
                    }
                    for replace in options.opt_replace.iter().flat_map(|r| &r.items) {
                        if let Some(slot) = columns.get_mut(&normalize(&replace.column_name)) {
                            *slot = self.resolve(&replace.expr, &scope);
                        }
                    }
                    let renames = match &options.opt_rename {
                        None => &[][..],
                        Some(RenameSelectItem::Single(rename)) => std::slice::from_ref(rename),
                        Some(RenameSelectItem::Multiple(renames)) => renames.as_slice(),
                    };
                    for rename in renames {
                        if let Some(lineage) = columns.remove(&normalize(&rename.ident)) {
                            columns.insert(normalize(&rename.alias), lineage);
                        }
                    }
                    output.extend(columns);
                }
                _ => {}
            }
        }
        output
    }

    fn relation(&mut self, factor: &TableFactor, ctes: &Ctes) -> Relation {
        match factor {
            TableFactor::Table { name, alias, .. } => {
                let parts: Option<Vec<String>> = name
                    .0
                    .iter()
                    .map(|part| part.as_ident().map(normalize))
                    .collect();
                let Some(parts) = parts else {
                    return Relation::unknown(alias_name(alias));
                };
                let source = match parts.as_slice() {
                    [single] if ctes.contains_key(single) => Source::Derived(ctes[single].clone()),
                    _ => {
                        let mut matches = self.tables.keys().filter(|table| {
                            table.path.len() >= parts.len()
                                && table.path[table.path.len() - parts.len()..]
                                    .iter()
                                    .zip(&parts)
                                    .all(|(ident, part)| ident.0 == *part)
                        });
                        match (matches.next(), matches.next()) {
                            (Some(table), None) => Source::Base(table.clone()),
                            _ => Source::Derived(None),
                        }
                    }
                };
                Relation {
                    name: alias_name(alias).or_else(|| parts.last().cloned()),
                    source,
                }
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let output = self.query(subquery, ctes);
                let renamed = alias.as_ref().is_some_and(|a| !a.columns.is_empty());
                Relation {
                    name: alias_name(alias),
                    source: Source::Derived(output.filter(|_| !renamed)),
                }
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                let mut scope = vec![self.relation(&table_with_joins.relation, ctes)];
                for join in &table_with_joins.joins {
                    scope.push(self.relation(&join.relation, ctes));
                }
                for join in &table_with_joins.joins {
                    if let Some(JoinConstraint::On(on)) = join_constraint(&join.join_operator) {
                        self.predicate(on, &scope, &Aliases::new(), ctes);
                    }
                }
                Relation::unknown(alias_name(alias))
            }
            _ => Relation::unknown(None),
        }
    }

    fn columns(&self, relation: &Relation) -> Output {
        match &relation.source {
            Source::Base(table) => self
                .tables
                .get(table)
                .into_iter()
                .flatten()
                .map(|column| (column.clone(), Some((table.clone(), column.clone()))))
                .collect(),
            Source::Derived(output) => output.clone().unwrap_or_default(),
        }
    }

    fn has_column(&self, relation: &Relation, column: &str) -> Option<bool> {
        match &relation.source {
            Source::Base(table) => Some(
                self.tables
                    .get(table)
                    .is_some_and(|columns| columns.contains(column)),
            ),
            Source::Derived(Some(output)) => Some(output.contains_key(column)),
            Source::Derived(None) => None,
        }
    }

    fn resolve(&self, expr: &Expr, scope: &[Relation]) -> Option<BaseColumn> {
        let (relation, column) = match expr {
            Expr::Nested(inner) => return self.resolve(inner, scope),
            Expr::Identifier(ident) => {
                let column = normalize(ident);
                let known: Vec<Option<bool>> =
                    scope.iter().map(|r| self.has_column(r, &column)).collect();
                if known.contains(&None) {
                    return None;
                }
                let mut holders = scope
                    .iter()
                    .zip(&known)
                    .filter(|(_, has)| **has == Some(true));
                let (Some((relation, _)), None) = (holders.next(), holders.next()) else {
                    return None;
                };
                (relation, column)
            }
            Expr::CompoundIdentifier(parts) => {
                let [qualifiers @ .., column] = parts.as_slice() else {
                    return None;
                };
                let qualifiers: Vec<String> = qualifiers.iter().map(normalize).collect();
                let [.., qualifier] = qualifiers.as_slice() else {
                    return None;
                };
                let mut named = scope.iter().filter(|r| {
                    r.name.as_deref() == Some(qualifier.as_str())
                        && match &r.source {
                            _ if qualifiers.len() == 1 => true,
                            Source::Base(table) => {
                                table.path.len() >= qualifiers.len()
                                    && table.path[table.path.len() - qualifiers.len()..]
                                        .iter()
                                        .zip(&qualifiers)
                                        .all(|(ident, part)| ident.0 == *part)
                            }
                            Source::Derived(_) => false,
                        }
                });
                let (Some(relation), None) = (named.next(), named.next()) else {
                    return None;
                };
                (relation, normalize(column))
            }
            _ => return None,
        };
        match &relation.source {
            Source::Base(table) => Some((table.clone(), column)),
            Source::Derived(Some(output)) => output.get(&column).cloned().flatten(),
            Source::Derived(None) => None,
        }
    }

    /// Records the columns EXPR compares. A bare name that no relation in SCOPE has as a column
    /// refers to the select-list alias of that name, as Snowflake resolves it in WHERE and
    /// QUALIFY.
    fn predicate(&mut self, expr: &Expr, scope: &[Relation], aliases: &Aliases, ctes: &Ctes) {
        let mut collect = Collect::default();
        let _ = expr.visit(&mut collect);
        for (column, point_lookup) in &collect.columns {
            let column = match column {
                Expr::Identifier(ident) => {
                    let name = normalize(ident);
                    match aliases.get(&name) {
                        Some(aliased)
                            if !scope
                                .iter()
                                .any(|r| self.has_column(r, &name) == Some(true)) =>
                        {
                            unnest(aliased)
                        }
                        _ => column,
                    }
                }
                _ => column,
            };
            if let Some((table, column)) = self.resolve(column, scope) {
                self.found.insert(PredicateColumn {
                    table,
                    column: Ident(column),
                    point_lookup: *point_lookup,
                });
            }
        }
        for query in &collect.subqueries {
            self.query(query, ctes);
        }
    }

    fn subqueries<V: Visit>(&mut self, node: &V, ctes: &Ctes) {
        let mut collect = Collect::default();
        let _ = node.visit(&mut collect);
        for query in &collect.subqueries {
            self.query(query, ctes);
        }
    }
}

#[derive(Default)]
struct Collect {
    depth: usize,
    columns: Vec<(Expr, bool)>,
    subqueries: Vec<Query>,
}

impl Collect {
    fn column(&mut self, expr: &Expr, point_lookup: bool) {
        let expr = unnest(expr);
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            self.columns.push((expr.clone(), point_lookup));
        }
    }
}

impl Visitor for Collect {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if self.depth == 0 {
            self.subqueries.push(query.clone());
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Lambda(_)) {
            self.depth += 1;
        }
        if self.depth > 0 {
            return ControlFlow::Continue(());
        }
        match expr {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => self.column(expr, false),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                for (column, other) in [(left, right), (right, left)] {
                    if is_constant(other) {
                        self.column(column, true);
                    }
                }
            }
            Expr::In {
                expr: column,
                target: InTarget::List(list),
                negated: false,
                ..
            } if list.iter().all(is_constant) => self.column(column, true),
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if matches!(expr, Expr::Lambda(_)) {
            self.depth -= 1;
        }
        ControlFlow::Continue(())
    }
}

fn unnest(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => unnest(inner),
        other => other,
    }
}

fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Value(_) | Expr::TypedString(_) => true,
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => is_constant(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => is_constant(expr),
        _ => false,
    }
}

fn join_constraint(operator: &JoinOperator) -> Option<&JoinConstraint> {
    match operator {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::CrossJoin(c)
        | JoinOperator::Semi(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::RightSemi(c)
        | JoinOperator::Anti(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::RightAnti(c)
        | JoinOperator::StraightJoin(c) => Some(c),
        _ => None,
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match unnest(expr) {
        Expr::Identifier(ident) => Some(normalize(ident)),
        Expr::CompoundIdentifier(parts) => parts.last().map(normalize),
        _ => None,
    }
}

fn alias_name(alias: &Option<TableAlias>) -> Option<String> {
    alias.as_ref().map(|a| normalize(&a.name))
}

fn last_name(name: &ObjectName) -> Option<String> {
    name.0.last()?.as_ident().map(normalize)
}

/// Snowflake stores unquoted identifiers in upper case and quoted ones exactly as written.
pub(crate) fn normalize(ident: &sqlparser::ast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_uppercase()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use superheavy_core::SourceId;

    fn table(path: &str) -> TableRef {
        TableRef {
            source: SourceId("acct".into()),
            path: path.split('.').map(|p| Ident(p.into())).collect(),
        }
    }

    fn tables(entries: &[(&str, &[&str])]) -> BaseColumns {
        entries
            .iter()
            .map(|(path, columns)| {
                (
                    table(path),
                    columns.iter().map(|c| (*c).to_string()).collect(),
                )
            })
            .collect()
    }

    fn found(sql: &str, base: &BaseColumns) -> Vec<(String, String, bool)> {
        predicate_columns(sql, base)
            .into_iter()
            .map(|p| {
                (
                    p.table.path.last().expect("name").0.clone(),
                    p.column.0,
                    p.point_lookup,
                )
            })
            .collect()
    }

    fn expect(entries: &[(&str, &str, bool)]) -> Vec<(String, String, bool)> {
        let mut entries: Vec<_> = entries
            .iter()
            .map(|(t, c, p)| ((*t).to_string(), (*c).to_string(), *p))
            .collect();
        entries.sort();
        entries
    }

    #[test]
    fn ranges_and_equalities_on_one_table() {
        let base = tables(&[("DB.S.TYPE_MATRIX", &["D", "BOOL", "N10_2"])]);
        assert_eq!(
            found(
                "select count(*), sum(n10_2) from db.s.type_matrix where d >= '2000-01-01' and bool = true",
                &base
            ),
            expect(&[
                ("TYPE_MATRIX", "BOOL", false),
                ("TYPE_MATRIX", "BOOL", true),
                ("TYPE_MATRIX", "D", false),
            ])
        );
    }

    #[test]
    fn a_join_resolves_aliases_and_counts_its_keys_as_filters() {
        let base = tables(&[
            ("DB.S.TYPE_MATRIX", &["ID", "S"]),
            ("DB.S.PRECISION_PAIRS", &["ID", "KIND", "A_NTZ"]),
        ]);
        assert_eq!(
            found(
                "select tm.s, pp.a_ntz from type_matrix tm join s.precision_pairs pp on tm.id = pp.id where pp.kind = 'a'",
                &base
            ),
            expect(&[
                ("PRECISION_PAIRS", "ID", false),
                ("PRECISION_PAIRS", "KIND", false),
                ("PRECISION_PAIRS", "KIND", true),
                ("TYPE_MATRIX", "ID", false),
            ])
        );
    }

    #[test]
    fn a_cte_projecting_plain_columns_is_followed_to_its_table() {
        let base = tables(&[("DB.P.EVENTS", &["ID", "REGION", "AMOUNT", "EVENT_DATE"])]);
        assert_eq!(
            found(
                "with recent as (select id, region as r_region, amount from events where event_date > '2015-01-01') \
                 select r.r_region, sum(r.amount) from recent r where r.id = 3 and r.r_region in ('us', 'eu') group by 1",
                &base
            ),
            expect(&[
                ("EVENTS", "EVENT_DATE", false),
                ("EVENTS", "ID", false),
                ("EVENTS", "ID", true),
                ("EVENTS", "REGION", false),
                ("EVENTS", "REGION", true),
            ])
        );
    }

    #[test]
    fn unqualified_columns_resolve_through_the_logged_columns_or_not_at_all() {
        let base = tables(&[("DB.S.A", &["X", "K"]), ("DB.S.B", &["Y", "K"])]);
        assert_eq!(
            found(
                "select * from a join b on a.k = b.k where x = 1 and y > 2 and k = 3",
                &base
            ),
            expect(&[
                ("A", "K", false),
                ("A", "X", false),
                ("A", "X", true),
                ("B", "K", false),
                ("B", "Y", false),
            ])
        );
    }

    #[test]
    fn columns_of_computed_outputs_views_and_qualify_windows() {
        let base = tables(&[("DB.S.A", &["X", "K", "T"])]);
        assert_eq!(
            found(
                "select * from (select k, x + 1 as x1 from a) d, some_view v \
                 where d.x1 = 5 and d.k = v.k and v.z = 1 \
                 qualify row_number() over (partition by d.k order by d.k) = 1",
                &base
            ),
            expect(&[("A", "K", false)])
        );
    }

    #[test]
    fn subqueries_in_predicates_and_projections_have_their_own_scope() {
        let base = tables(&[("DB.S.A", &["X", "K"]), ("DB.S.B", &["K", "FLAG"])]);
        assert_eq!(
            found(
                "select (select max(flag) from b where b.k = 7), x from a \
                 where a.k in (select k from b where flag = 'y') and \"X\" = -1",
                &base
            ),
            expect(&[
                ("A", "K", false),
                ("A", "X", false),
                ("A", "X", true),
                ("B", "FLAG", false),
                ("B", "FLAG", true),
                ("B", "K", false),
                ("B", "K", true),
            ])
        );
    }

    #[test]
    fn select_list_aliases_resolve_to_their_columns_and_computed_ones_to_nothing() {
        let base = tables(&[("DB.S.T", &["ID", "K"])]);
        assert_eq!(
            found(
                "SELECT ROW_NUMBER() OVER (ORDER BY ID) AS RN FROM DB.S.T QUALIFY RN = 1",
                &base
            ),
            expect(&[])
        );
        assert_eq!(
            found(
                "select k as key, id + 1 as next_id from t where key = 3 and next_id > 7",
                &base
            ),
            expect(&[("T", "K", false), ("T", "K", true)])
        );
        assert_eq!(
            found("select k as id from t where id = 3", &base),
            expect(&[("T", "ID", false), ("T", "ID", true)])
        );
    }

    #[test]
    fn wildcard_replace_exclude_and_rename_carry_only_the_lineage_they_keep() {
        let base = tables(&[("DB.S.T", &["ID", "K"]), ("DB.S.U", &["K"])]);
        assert_eq!(
            found(
                "SELECT D.ID FROM (SELECT * REPLACE (0 AS ID) FROM DB.S.T WHERE ID > 4) D \
                 WHERE D.ID = 0",
                &base
            ),
            expect(&[("T", "ID", false)])
        );
        assert_eq!(
            found(
                "select 1 from (select * replace (k as id) from t) d where d.id = 1",
                &base
            ),
            expect(&[("T", "K", false), ("T", "K", true)])
        );
        assert_eq!(
            found(
                "select 1 from (select * rename (k as key) from t) d where d.key = 2 and d.k = 3",
                &base
            ),
            expect(&[("T", "K", false), ("T", "K", true)])
        );
        assert_eq!(
            found(
                "select 1 from (select * exclude k from t) d, u where k = 4",
                &base
            ),
            expect(&[("U", "K", false), ("U", "K", true)])
        );
        assert_eq!(
            found(
                "select 1 from (select * ilike 'I%' from t) d where d.id = 5",
                &base
            ),
            expect(&[])
        );
    }

    #[test]
    fn quoted_identifiers_keep_their_case_and_ambiguous_tables_are_skipped() {
        let base = tables(&[
            ("DB.Mixed Case.T", &["id"]),
            ("DB.ONE.U", &["ID"]),
            ("DB.TWO.U", &["ID"]),
        ]);
        assert_eq!(
            found(
                "select 1 from db.\"Mixed Case\".t where \"id\" = 4 and id = 5",
                &base
            ),
            expect(&[("T", "id", false), ("T", "id", true)])
        );
        assert_eq!(found("select 1 from u where id = 1", &base), expect(&[]));
        assert_eq!(found("not sql at all", &base), expect(&[]));
    }
}
