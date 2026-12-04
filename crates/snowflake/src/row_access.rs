use std::collections::{BTreeMap, BTreeSet};

use sqlparser::ast::{
    BinaryOperator, CaseWhen, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, InTarget, ObjectName, ObjectNamePart, Query, Select,
    SelectFlavor, SelectItem, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins,
    UnaryOperator, Value,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;
use superheavy_core::{Ident, TableRef};

use crate::predicates::normalize;

/// A column of a mapping table that a row access policy body reads.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MappingColumn {
    pub table: TableRef,
    pub column: Ident,
}

/// A row access policy whose body the whitelist proves depends only on role context, the
/// protected row's own values and the contents of the mapping tables it reads. Only
/// `[classify]` makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleOnly {
    literal_roles: BTreeSet<String>,
    role_columns: BTreeSet<MappingColumn>,
    mapping_tables: BTreeSet<TableRef>,
    tests_current_role: bool,
}

impl RoleOnly {
    /// The role names the body writes as string literals and passes to IS_ROLE_IN_SESSION or
    /// compares with CURRENT_ROLE(), exactly as written.
    pub fn literal_roles(&self) -> &BTreeSet<String> {
        &self.literal_roles
    }

    /// The mapping-table columns whose values the body passes to IS_ROLE_IN_SESSION or
    /// compares with CURRENT_ROLE(). Every value they hold is a role the body can test.
    pub fn role_columns(&self) -> &BTreeSet<MappingColumn> {
        &self.role_columns
    }

    /// Every table the body reads, with names resolved against the policy's database and
    /// schema. The classification holds only while each one is a plain table that carries no
    /// policy of its own: a view, a secure view or a protected table makes the policy
    /// unclassifiable, and the caller checks that before it trusts this value.
    pub fn mapping_tables(&self) -> &BTreeSet<TableRef> {
        &self.mapping_tables
    }

    /// Whether the body calls CURRENT_ROLE(), so that a session's class key includes its
    /// current role.
    pub fn tests_current_role(&self) -> bool {
        self.tests_current_role
    }

    /// Roles(P): the literal roles plus every value of the role columns, given the values read
    /// from each of `RoleOnly::role_columns`. None when a column's values are missing.
    pub fn roles(
        &self,
        column_values: &BTreeMap<MappingColumn, BTreeSet<String>>,
    ) -> Option<BTreeSet<String>> {
        let mut roles = self.literal_roles.clone();
        for column in &self.role_columns {
            roles.extend(column_values.get(column)?.iter().cloned());
        }
        Some(roles)
    }
}

/// Why a row access policy cannot be served from role-class copies.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rejection {
    /// The DESCRIBE ROW ACCESS POLICY row does not have the expected shape. This says nothing
    /// about the policy itself.
    #[error("unexpected DESCRIBE ROW ACCESS POLICY output: {0}")]
    Shape(String),
    /// The body uses something outside the whitelist.
    #[error("the row access policy body is not role-only: {0}")]
    Unclassifiable(String),
}

/// Classifies the row access policy POLICY (database, schema and name) from its DESCRIBE ROW
/// ACCESS POLICY row: name, signature, return type and body.
///
/// The body is role-only when it is built only from signature arguments, literals,
/// CURRENT_ROLE(), IS_ROLE_IN_SESSION, AND, OR, NOT, comparisons, the IS tests, IN, CASE,
/// COALESCE, and EXISTS or IN subqueries that select one value from plain tables with at most
/// a WHERE clause made of the same. IS_ROLE_IN_SESSION takes a string literal or a
/// mapping-table column. CURRENT_ROLE() is only compared for equality, directly, through IN or
/// as a CASE operand, with string literals or mapping-table columns, so that every role
/// outside Roles(P) sees the same rows. Everything else is unclassifiable.
pub fn classify(policy: &TableRef, describe: &[Option<String>]) -> Result<RoleOnly, Rejection> {
    let shape = |what: &str| Rejection::Shape(what.to_string());
    let [Some(name), Some(signature), Some(return_type), Some(body)] = describe else {
        return Err(shape("expected four non-null columns"));
    };
    let [_, _, policy_name] = policy.path.as_slice() else {
        return Err(shape("the policy name is not database.schema.name"));
    };
    if *name != policy_name.0 {
        return Err(shape("the row names a different policy"));
    }
    if !return_type.eq_ignore_ascii_case("BOOLEAN") {
        return Err(shape("the return type is not BOOLEAN"));
    }
    let args = signature_args(signature).ok_or_else(|| shape("unreadable signature"))?;
    classify_body(policy, args, body).map_err(Rejection::Unclassifiable)
}

fn signature_args(signature: &str) -> Option<BTreeSet<String>> {
    let statements =
        Parser::parse_sql(&SnowflakeDialect {}, &format!("CREATE TABLE t {signature}")).ok()?;
    let [Statement::CreateTable(table)] = statements.as_slice() else {
        return None;
    };
    if table.columns.is_empty() || table.query.is_some() {
        return None;
    }
    Some(table.columns.iter().map(|c| normalize(&c.name)).collect())
}

fn classify_body(
    policy: &TableRef,
    args: BTreeSet<String>,
    body: &str,
) -> Result<RoleOnly, String> {
    if body.contains('\\') {
        return Err("backslash escapes may decode differently from Snowflake".into());
    }
    let dialect = SnowflakeDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(body)
        .map_err(|e| e.to_string())?;
    let expr = parser.parse_expr().map_err(|e| e.to_string())?;
    if parser.peek_token().token != Token::EOF {
        return Err("text follows the expression".into());
    }
    let mut walk = Walk {
        policy,
        args,
        found: RoleOnly {
            literal_roles: BTreeSet::new(),
            role_columns: BTreeSet::new(),
            mapping_tables: BTreeSet::new(),
            tests_current_role: false,
        },
    };
    walk.plain(&expr, &[])?;
    Ok(walk.found)
}

#[derive(Clone)]
enum Term {
    CurrentRole,
    Role(RoleName),
    Other,
}

#[derive(Clone)]
enum RoleName {
    Literal(String),
    Column(MappingColumn),
}

type Scope = Vec<(String, TableRef)>;

struct Walk<'a> {
    policy: &'a TableRef,
    args: BTreeSet<String>,
    found: RoleOnly,
}

impl Walk<'_> {
    fn plain(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<(), String> {
        match self.term(expr, scopes)? {
            Term::CurrentRole => Err("CURRENT_ROLE() used other than in an equality".into()),
            Term::Role(_) | Term::Other => Ok(()),
        }
    }

    fn term(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<Term, String> {
        match expr {
            Expr::Identifier(ident) => self.name(None, ident, scopes),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [qualifier, column] => self.name(Some(qualifier), column, scopes),
                _ => Err(format!("name {expr}")),
            },
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(s) => Ok(Term::Role(RoleName::Literal(s.clone()))),
                Value::Number(..) | Value::Boolean(_) | Value::Null => Ok(Term::Other),
                other => Err(format!("literal {other}")),
            },
            Expr::Nested(inner) => self.term(inner, scopes),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => {
                self.plain(expr, scopes)?;
                Ok(Term::Other)
            }
            Expr::BinaryOp { left, op, right } => {
                match op {
                    BinaryOperator::Eq | BinaryOperator::NotEq => {
                        let left = self.term(left, scopes)?;
                        let right = self.term(right, scopes)?;
                        self.equality(left, right)?;
                    }
                    BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        self.plain(left, scopes)?;
                        self.plain(right, scopes)?;
                    }
                    other => return Err(format!("operator {other}")),
                }
                Ok(Term::Other)
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                let left = self.term(left, scopes)?;
                let right = self.term(right, scopes)?;
                self.equality(left, right)?;
                Ok(Term::Other)
            }
            Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner) => {
                self.plain(inner, scopes)?;
                Ok(Term::Other)
            }
            Expr::In {
                expr,
                target,
                negated: _,
                global: false,
            } => {
                let left = self.term(expr, scopes)?;
                match target {
                    InTarget::List(items) => {
                        for item in items {
                            let item = self.term(item, scopes)?;
                            self.equality(left.clone(), item)?;
                        }
                    }
                    InTarget::Subquery(query) => {
                        let selected = self.subquery(query, scopes)?;
                        self.equality(left, selected)?;
                    }
                    _ => return Err(format!("IN target of {expr}")),
                }
                Ok(Term::Other)
            }
            Expr::Exists {
                subquery,
                negated: _,
            } => match self.subquery(subquery, scopes)? {
                Term::CurrentRole => Err("CURRENT_ROLE() selected in EXISTS".into()),
                Term::Role(_) | Term::Other => Ok(Term::Other),
            },
            Expr::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => {
                let operand = match operand {
                    Some(operand) => Some(self.term(operand, scopes)?),
                    None => None,
                };
                for CaseWhen { condition, result } in conditions {
                    match &operand {
                        Some(operand) => {
                            let condition = self.term(condition, scopes)?;
                            self.equality(operand.clone(), condition)?;
                        }
                        None => self.plain(condition, scopes)?,
                    }
                    self.plain(result, scopes)?;
                }
                if let Some(else_result) = else_result {
                    self.plain(else_result, scopes)?;
                }
                Ok(Term::Other)
            }
            Expr::Function(function) => self.function(function, scopes),
            other => Err(format!("expression {other}")),
        }
    }

    fn equality(&mut self, left: Term, right: Term) -> Result<(), String> {
        match (left, right) {
            (Term::CurrentRole, Term::Role(role)) | (Term::Role(role), Term::CurrentRole) => {
                self.record(role);
                Ok(())
            }
            (Term::CurrentRole, _) | (_, Term::CurrentRole) => Err(
                "CURRENT_ROLE() compared with something other than a role literal or a mapping column"
                    .into(),
            ),
            _ => Ok(()),
        }
    }

    fn record(&mut self, role: RoleName) {
        match role {
            RoleName::Literal(name) => self.found.literal_roles.insert(name),
            RoleName::Column(column) => self.found.role_columns.insert(column),
        };
    }

    fn function(&mut self, function: &Function, scopes: &[Scope]) -> Result<Term, String> {
        let Function {
            name,
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args:
                FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args,
                    clauses,
                }),
            within_group,
            filter: None,
            null_treatment: None,
            over: None,
        } = function
        else {
            return Err(format!("function call {function}"));
        };
        let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
            return Err(format!("function {name}"));
        };
        if ident.quote_style.is_some() || !clauses.is_empty() || !within_group.is_empty() {
            return Err(format!("function call {function}"));
        }
        let args = args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => Err(format!("argument {arg}")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        match (ident.value.to_uppercase().as_str(), args.as_slice()) {
            ("CURRENT_ROLE", []) => {
                self.found.tests_current_role = true;
                Ok(Term::CurrentRole)
            }
            ("IS_ROLE_IN_SESSION", [role]) => match self.term(role, scopes)? {
                Term::Role(role) => {
                    self.record(role);
                    Ok(Term::Other)
                }
                Term::CurrentRole | Term::Other => Err(format!(
                    "IS_ROLE_IN_SESSION({role}) on something other than a role literal or a mapping column"
                )),
            },
            ("COALESCE", [_, ..]) => {
                for arg in args {
                    self.plain(arg, scopes)?;
                }
                Ok(Term::Other)
            }
            _ => Err(format!("function {function}")),
        }
    }

    fn name(
        &mut self,
        qualifier: Option<&sqlparser::ast::Ident>,
        ident: &sqlparser::ast::Ident,
        scopes: &[Scope],
    ) -> Result<Term, String> {
        let column = normalize(ident);
        let table = match qualifier {
            None if self.args.contains(&column) => return Ok(Term::Other),
            None => {
                if ident.quote_style.is_none() && !plain_column_name(&column) {
                    return Err(format!("name {ident}"));
                }
                match scopes.last().map(Vec::as_slice) {
                    Some([(_, table)]) => table.clone(),
                    Some(_) => return Err(format!("{ident} is ambiguous between tables")),
                    None => return Err(format!("{ident} is not a signature argument")),
                }
            }
            Some(qualifier) => {
                let qualifier = normalize(qualifier);
                scopes
                    .iter()
                    .rev()
                    .flatten()
                    .find(|(name, _)| *name == qualifier)
                    .map(|(_, table)| table.clone())
                    .ok_or_else(|| format!("unknown qualifier {qualifier}"))?
            }
        };
        Ok(Term::Role(RoleName::Column(MappingColumn {
            table,
            column: Ident(column),
        })))
    }

    fn subquery(&mut self, query: &Query, scopes: &[Scope]) -> Result<Term, String> {
        let Query {
            with: None,
            body,
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks,
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators,
        } = query
        else {
            return Err(format!("subquery {query}"));
        };
        let SetExpr::Select(select) = body.as_ref() else {
            return Err(format!("subquery {query}"));
        };
        let Select {
            select_token: _,
            optimizer_hints,
            distinct: None,
            select_modifiers: None,
            top: None,
            top_before_distinct: _,
            projection,
            exclude: None,
            into: None,
            from,
            lateral_views,
            prewhere: None,
            selection,
            connect_by,
            group_by: GroupByExpr::Expressions(group_by, group_by_modifiers),
            cluster_by,
            distribute_by,
            sort_by,
            having: None,
            named_window,
            qualify: None,
            window_before_qualify: _,
            value_table_mode: None,
            flavor: SelectFlavor::Standard,
        } = select.as_ref()
        else {
            return Err(format!("subquery {query}"));
        };
        if !(locks.is_empty()
            && pipe_operators.is_empty()
            && optimizer_hints.is_empty()
            && lateral_views.is_empty()
            && connect_by.is_empty()
            && group_by.is_empty()
            && group_by_modifiers.is_empty()
            && cluster_by.is_empty()
            && distribute_by.is_empty()
            && sort_by.is_empty()
            && named_window.is_empty()
            && !from.is_empty())
        {
            return Err(format!("subquery {query}"));
        }
        let mut scope = Scope::new();
        for table in from {
            let (qualifier, table) = self.table(table)?;
            self.found.mapping_tables.insert(table.clone());
            scope.push((qualifier, table));
        }
        let scopes = [scopes, &[scope]].concat();
        if let Some(selection) = selection {
            self.plain(selection, &scopes)?;
        }
        match projection.as_slice() {
            [SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, alias: _ }] => {
                self.term(expr, &scopes)
            }
            _ => Err(format!(
                "subquery {query} does not select exactly one value"
            )),
        }
    }

    fn table(&self, table: &TableWithJoins) -> Result<(String, TableRef), String> {
        let TableWithJoins {
            relation:
                TableFactor::Table {
                    name,
                    alias,
                    args: None,
                    with_hints,
                    version: None,
                    with_ordinality: false,
                    partitions,
                    json_path: None,
                    sample: None,
                    index_directives,
                    inheritance: None,
                },
            joins,
        } = table
        else {
            return Err(format!("FROM {table}"));
        };
        if !(joins.is_empty()
            && with_hints.is_empty()
            && partitions.is_empty()
            && index_directives.is_empty())
        {
            return Err(format!("FROM {table}"));
        }
        let resolved = self.resolve(name).ok_or_else(|| format!("table {name}"))?;
        let qualifier = match alias {
            None => resolved.path[2].0.clone(),
            Some(TableAlias {
                explicit: _,
                name,
                columns,
                at: None,
            }) if columns.is_empty() => normalize(name),
            Some(alias) => return Err(format!("table alias {alias}")),
        };
        Ok((qualifier, resolved))
    }

    fn resolve(&self, name: &ObjectName) -> Option<TableRef> {
        let parts = name
            .0
            .iter()
            .map(|part| match part {
                ObjectNamePart::Identifier(ident) => Some(Ident(normalize(ident))),
                ObjectNamePart::Function(_) => None,
            })
            .collect::<Option<Vec<_>>>()?;
        let inherited = 3usize
            .checked_sub(parts.len())
            .filter(|_| !parts.is_empty())?;
        Some(TableRef {
            source: self.policy.source.clone(),
            path: self.policy.path[..inherited]
                .iter()
                .cloned()
                .chain(parts)
                .collect(),
        })
    }
}

fn plain_column_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with("CURRENT_")
        && !name.starts_with("LOCALTIME")
        && !name.starts_with("SYS")
}

#[cfg(test)]
mod adversarial;
#[cfg(test)]
mod tests;
