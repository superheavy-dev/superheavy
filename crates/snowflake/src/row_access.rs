use std::collections::{BTreeMap, BTreeSet};

use sqlparser::ast::{
    BinaryOperator, CaseWhen, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, InTarget, ObjectName, ObjectNamePart, Query, Select,
    SelectFlavor, SelectItem, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins,
    UnaryOperator, Value,
};
use sqlparser::dialect::SnowflakeDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
use superheavy_core::{Ident, TableRef};

use crate::predicates::normalize;

const MAX_BODY_BYTES: usize = 16 * 1024;
const MAX_DEPTH: usize = 100;

/// A column of a mapping table that a row access policy body reads.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MappingColumn {
    pub table: TableRef,
    pub column: Ident,
}

/// The columns of one table and their data types exactly as DESCRIBE TABLE prints them, such
/// as `VARCHAR(16777216)` or `NUMBER(38,0)`.
pub type TableColumns = BTreeMap<Ident, String>;

/// A row access policy body that passed the whitelist. It becomes a `RoleOnly` only
/// through `RoleOnlyBody::confirm`, with the columns of every mapping table it reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleOnlyBody {
    literal_roles: BTreeSet<String>,
    role_columns: BTreeSet<MappingColumn>,
    literal_database_roles: BTreeSet<String>,
    database_role_columns: BTreeSet<MappingColumn>,
    columns: BTreeSet<MappingColumn>,
    mapping_tables: BTreeSet<TableRef>,
    tests_current_role: bool,
    same_class: Vec<(Ty, Ty)>,
    shadowable_args: Vec<(String, Vec<TableRef>)>,
}

/// A row access policy whose body depends only on role context, the protected row's own values
/// and the contents of the mapping tables it reads, with every comparison between values of
/// one text, number or boolean type, so no session parameter can change its result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleOnly {
    roles: BTreeSet<String>,
    database_roles: BTreeSet<String>,
    mapping_tables: BTreeSet<TableRef>,
    tests_current_role: bool,
}

impl RoleOnlyBody {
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

    /// The database role names the body passes to IS_DATABASE_ROLE_IN_SESSION as string
    /// literals, exactly as written.
    pub fn literal_database_roles(&self) -> &BTreeSet<String> {
        &self.literal_database_roles
    }

    /// The mapping-table columns whose values the body passes to IS_DATABASE_ROLE_IN_SESSION.
    /// Every value they hold is a database role the body can test.
    pub fn database_role_columns(&self) -> &BTreeSet<MappingColumn> {
        &self.database_role_columns
    }

    /// Every mapping-table column whose values name a role or a database role the body tests:
    /// the columns whose values [`RoleOnlyBody::confirm`] needs.
    pub fn name_columns(&self) -> BTreeSet<MappingColumn> {
        self.role_columns
            .union(&self.database_role_columns)
            .cloned()
            .collect()
    }

    /// Every table the body reads, with names resolved against the policy's database and
    /// schema. The classification holds only while each one is a plain table that carries no
    /// policy, the protected table included; the caller checks that, because the body cannot
    /// show it.
    pub fn mapping_tables(&self) -> &BTreeSet<TableRef> {
        &self.mapping_tables
    }

    /// Whether the body calls CURRENT_ROLE(), so that a session's class key includes its
    /// current role.
    pub fn tests_current_role(&self) -> bool {
        self.tests_current_role
    }

    /// Checks the body against the columns of every mapping table, as DESCRIBE TABLE lists
    /// them, and computes Roles(P) from the values read from each role and database-role
    /// column. It rejects a missing table, column or role-column value, a column of any type
    /// other than text, number or boolean (a collation included), a comparison between
    /// different types, a signature argument that a column of an enclosing mapping table could
    /// shadow, and a qualified database role name.
    pub fn confirm(
        &self,
        tables: &BTreeMap<TableRef, TableColumns>,
        role_values: &BTreeMap<MappingColumn, BTreeSet<String>>,
    ) -> Result<RoleOnly, Rejection> {
        let reject = |why: String| Err(Rejection::Unclassifiable(why));
        for table in &self.mapping_tables {
            if !tables.contains_key(table) {
                return reject(format!("no columns given for {}", dotted(table)));
            }
        }
        for (arg, open) in &self.shadowable_args {
            if open
                .iter()
                .any(|table| tables[table].contains_key(&Ident(arg.clone())))
            {
                return reject(format!("{arg} is both an argument and a mapping column"));
            }
        }
        let class = |ty: &Ty| -> Result<Option<Class>, Rejection> {
            match ty {
                Ty::Null => Ok(None),
                Ty::Known(class) => Ok(Some(*class)),
                Ty::Column(column) => {
                    let data_type = tables[&column.table].get(&column.column).ok_or_else(|| {
                        Rejection::Unclassifiable(format!(
                            "{}.{} does not exist",
                            dotted(&column.table),
                            column.column.0
                        ))
                    })?;
                    type_class(data_type).map(Some).ok_or_else(|| {
                        Rejection::Unclassifiable(format!(
                            "{}.{} has type {data_type}",
                            dotted(&column.table),
                            column.column.0
                        ))
                    })
                }
            }
        };
        for column in &self.columns {
            class(&Ty::Column(column.clone()))?;
        }
        for (left, right) in &self.same_class {
            if let (Some(left), Some(right)) = (class(left)?, class(right)?)
                && left != right
            {
                return reject(format!("compares {left:?} with {right:?}"));
            }
        }
        let values = |columns: &BTreeSet<MappingColumn>| -> Result<Vec<String>, Rejection> {
            let mut found = Vec::new();
            for column in columns {
                let Some(values) = role_values.get(column) else {
                    return Err(Rejection::Unclassifiable(format!(
                        "no values given for {}.{}",
                        dotted(&column.table),
                        column.column.0
                    )));
                };
                found.extend(values.iter().cloned());
            }
            Ok(found)
        };
        let mut roles = self.literal_roles.clone();
        roles.extend(values(&self.role_columns)?);
        let mut database_roles = self.literal_database_roles.clone();
        database_roles.extend(values(&self.database_role_columns)?);
        if let Some(qualified) = database_roles.iter().find(|r| !relative_database_role(r)) {
            return reject(format!(
                "database role {qualified:?} is not a relative name"
            ));
        }
        Ok(RoleOnly {
            roles,
            database_roles,
            mapping_tables: self.mapping_tables.clone(),
            tests_current_role: self.tests_current_role,
        })
    }
}

impl RoleOnly {
    /// Roles(P): every role name the body can test, exactly as written or stored.
    pub fn roles(&self) -> &BTreeSet<String> {
        &self.roles
    }

    /// The database roles in Roles(P): every name the body can pass to
    /// IS_DATABASE_ROLE_IN_SESSION, exactly as written or stored. Snowflake resolves each one
    /// against the protected table's database.
    pub fn database_roles(&self) -> &BTreeSet<String> {
        &self.database_roles
    }

    /// Every table the body reads; a change to any of them changes the rows of every class.
    pub fn mapping_tables(&self) -> &BTreeSet<TableRef> {
        &self.mapping_tables
    }

    /// Whether the body calls CURRENT_ROLE(), so that a session's class key includes its
    /// current role.
    pub fn tests_current_role(&self) -> bool {
        self.tests_current_role
    }
}

/// Why a row access policy cannot be served from role-class copies.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rejection {
    /// The DESCRIBE ROW ACCESS POLICY row does not have the expected shape. This says nothing
    /// about the policy itself.
    #[error("unexpected DESCRIBE ROW ACCESS POLICY output: {0}")]
    Shape(String),
    /// The body or its signature uses something outside the whitelist.
    #[error("the row access policy body is not role-only: {0}")]
    Unclassifiable(String),
}

/// Classifies the row access policy POLICY (database, schema and name) from its DESCRIBE ROW
/// ACCESS POLICY row: name, signature, return type and body.
///
/// Signature arguments must be text, number or boolean, with upper-case names that Snowflake
/// cannot read as a function called without parentheses. The body is role-only when it is
/// built only from those arguments, literals, CURRENT_ROLE(), IS_ROLE_IN_SESSION,
/// IS_DATABASE_ROLE_IN_SESSION, AND, OR,
/// NOT, comparisons, the IS tests, IN, CASE, COALESCE, and EXISTS or IN subqueries that select
/// one value from plain tables with at most a WHERE clause made of the same. Every comparison
/// is between values of one type, so no implicit conversion can depend on a session
/// parameter. IS_ROLE_IN_SESSION and IS_DATABASE_ROLE_IN_SESSION take a string literal or a
/// mapping-table column; a database role literal is a relative name, never qualified.
/// CURRENT_ROLE() is only compared for equality, directly, through IN or as a CASE operand,
/// with string literals or mapping-table columns, so that every role outside Roles(P) sees the
/// same rows. A column inside a nested subquery is named with its table's alias. The body has
/// no characters that end a comment in Snowflake other than line feed, and no block comments.
/// Everything else is unclassifiable.
pub fn classify(policy: &TableRef, describe: &[Option<String>]) -> Result<RoleOnlyBody, Rejection> {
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
    let args = signature_args(signature)
        .ok_or_else(|| shape("unreadable signature"))?
        .map_err(Rejection::Unclassifiable)?;
    let (mut body, ty) = classify_body(policy, args, body).map_err(Rejection::Unclassifiable)?;
    body.same_class.push((ty, Ty::Known(Class::Boolean)));
    Ok(body)
}

fn signature_args(signature: &str) -> Option<Result<BTreeMap<String, Class>, String>> {
    let statements =
        Parser::parse_sql(&SnowflakeDialect {}, &format!("CREATE TABLE t {signature}")).ok()?;
    let [Statement::CreateTable(table)] = statements.as_slice() else {
        return None;
    };
    if table.columns.is_empty() || table.query.is_some() {
        return None;
    }
    let mut args = BTreeMap::new();
    for column in &table.columns {
        let name = normalize(&column.name);
        if column.name.quote_style.is_none() && column.name.value != name {
            return Some(Err(format!("argument {} is not upper case", column.name)));
        }
        if !plain_column_name(&name) {
            return Some(Err(format!("argument {name}")));
        }
        let Some(class) = type_class(&column.data_type.to_string()) else {
            return Some(Err(format!(
                "argument {name} has type {}",
                column.data_type
            )));
        };
        args.insert(name, class);
    }
    Some(Ok(args))
}

fn classify_body(
    policy: &TableRef,
    args: BTreeMap<String, Class>,
    body: &str,
) -> Result<(RoleOnlyBody, Ty), String> {
    if body.len() > MAX_BODY_BYTES {
        return Err(format!("the body is longer than {MAX_BODY_BYTES} bytes"));
    }
    if body.contains('\\') {
        return Err("backslash escapes may decode differently from Snowflake".into());
    }
    if body
        .chars()
        .any(|c| (c.is_control() || c.is_whitespace()) && !matches!(c, ' ' | '\n' | '\t'))
    {
        return Err("a line terminator or control character other than line feed".into());
    }
    let dialect = SnowflakeDialect {};
    let tokens = Tokenizer::new(&dialect, body)
        .tokenize()
        .map_err(|e| e.to_string())?;
    for token in &tokens {
        match token {
            Token::Whitespace(Whitespace::MultiLineComment(_)) => {
                return Err("block comment".into());
            }
            Token::Whitespace(Whitespace::SingleLineComment { prefix, .. })
                if prefix != "--" && prefix != "//" =>
            {
                return Err(format!("{prefix} comment"));
            }
            _ => {}
        }
    }
    let mut parser = Parser::new(&dialect).with_tokens(tokens);
    let expr = parser.parse_expr().map_err(|e| e.to_string())?;
    if parser.peek_token().token != Token::EOF {
        return Err("text follows the expression".into());
    }
    let mut walk = Walk {
        policy,
        args,
        depth: 0,
        found: RoleOnlyBody {
            literal_roles: BTreeSet::new(),
            role_columns: BTreeSet::new(),
            literal_database_roles: BTreeSet::new(),
            database_role_columns: BTreeSet::new(),
            columns: BTreeSet::new(),
            mapping_tables: BTreeSet::new(),
            tests_current_role: false,
            same_class: Vec::new(),
            shadowable_args: Vec::new(),
        },
    };
    let ty = walk.plain(&expr, &[])?;
    Ok((walk.found, ty))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    Text,
    Number,
    Boolean,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Ty {
    Known(Class),
    Column(MappingColumn),
    Null,
}

#[derive(Clone)]
enum Kind {
    CurrentRole,
    Role(RoleName),
    Other,
}

#[derive(Clone)]
struct Term {
    kind: Kind,
    ty: Ty,
}

impl Term {
    fn other(class: Class) -> Self {
        Term {
            kind: Kind::Other,
            ty: Ty::Known(class),
        }
    }
}

#[derive(Clone)]
enum RoleName {
    Literal(String),
    Column(MappingColumn),
}

type Scope = Vec<(String, TableRef)>;

struct Walk<'a> {
    policy: &'a TableRef,
    args: BTreeMap<String, Class>,
    depth: usize,
    found: RoleOnlyBody,
}

impl Walk<'_> {
    fn plain(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<Ty, String> {
        let term = self.term(expr, scopes)?;
        match term.kind {
            Kind::CurrentRole => Err("CURRENT_ROLE() used other than in an equality".into()),
            Kind::Role(_) | Kind::Other => Ok(term.ty),
        }
    }

    fn boolean(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<(), String> {
        let ty = self.plain(expr, scopes)?;
        self.same(ty, Ty::Known(Class::Boolean));
        Ok(())
    }

    fn same(&mut self, left: Ty, right: Ty) {
        self.found.same_class.push((left, right));
    }

    fn term(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<Term, String> {
        if self.depth == MAX_DEPTH {
            return Err(format!("the body nests deeper than {MAX_DEPTH}"));
        }
        self.depth += 1;
        let term = self.term_at_depth(expr, scopes);
        self.depth -= 1;
        term
    }

    fn term_at_depth(&mut self, expr: &Expr, scopes: &[Scope]) -> Result<Term, String> {
        match expr {
            Expr::Identifier(ident) => self.name(None, ident, scopes),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [qualifier, column] => self.name(Some(qualifier), column, scopes),
                _ => Err(format!("name {expr}")),
            },
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(s) => Ok(Term {
                    kind: Kind::Role(RoleName::Literal(s.clone())),
                    ty: Ty::Known(Class::Text),
                }),
                Value::Number(..) => Ok(Term::other(Class::Number)),
                Value::Boolean(_) => Ok(Term::other(Class::Boolean)),
                Value::Null => Ok(Term {
                    kind: Kind::Other,
                    ty: Ty::Null,
                }),
                other => Err(format!("literal {other}")),
            },
            Expr::Nested(inner) => self.term(inner, scopes),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => {
                self.boolean(expr, scopes)?;
                Ok(Term::other(Class::Boolean))
            }
            Expr::BinaryOp { left, op, right } => {
                match op {
                    BinaryOperator::Eq | BinaryOperator::NotEq => {
                        let left = self.term(left, scopes)?;
                        let right = self.term(right, scopes)?;
                        self.equality(left, right)?;
                    }
                    BinaryOperator::And | BinaryOperator::Or => {
                        self.boolean(left, scopes)?;
                        self.boolean(right, scopes)?;
                    }
                    BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        let left = self.plain(left, scopes)?;
                        let right = self.plain(right, scopes)?;
                        self.same(left, right);
                    }
                    other => return Err(format!("operator {other}")),
                }
                Ok(Term::other(Class::Boolean))
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                let left = self.term(left, scopes)?;
                let right = self.term(right, scopes)?;
                self.equality(left, right)?;
                Ok(Term::other(Class::Boolean))
            }
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                self.plain(inner, scopes)?;
                Ok(Term::other(Class::Boolean))
            }
            Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner) => {
                self.boolean(inner, scopes)?;
                Ok(Term::other(Class::Boolean))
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
                Ok(Term::other(Class::Boolean))
            }
            Expr::Exists {
                subquery,
                negated: _,
            } => match self.subquery(subquery, scopes)?.kind {
                Kind::CurrentRole => Err("CURRENT_ROLE() selected in EXISTS".into()),
                Kind::Role(_) | Kind::Other => Ok(Term::other(Class::Boolean)),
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
                let mut results = Vec::new();
                for CaseWhen { condition, result } in conditions {
                    match &operand {
                        Some(operand) => {
                            let condition = self.term(condition, scopes)?;
                            self.equality(operand.clone(), condition)?;
                        }
                        None => self.boolean(condition, scopes)?,
                    }
                    results.push(self.plain(result, scopes)?);
                }
                if let Some(else_result) = else_result {
                    results.push(self.plain(else_result, scopes)?);
                }
                Ok(Term {
                    kind: Kind::Other,
                    ty: self.all_same(results),
                })
            }
            Expr::Function(function) => self.function(function, scopes),
            other => Err(format!("expression {other}")),
        }
    }

    fn all_same(&mut self, types: Vec<Ty>) -> Ty {
        let first = types.first().cloned().unwrap_or(Ty::Null);
        for ty in types.into_iter().skip(1) {
            self.same(first.clone(), ty);
        }
        first
    }

    fn equality(&mut self, left: Term, right: Term) -> Result<(), String> {
        self.same(left.ty, right.ty);
        match (left.kind, right.kind) {
            (Kind::CurrentRole, Kind::Role(role)) | (Kind::Role(role), Kind::CurrentRole) => {
                self.record(role, false);
                Ok(())
            }
            (Kind::CurrentRole, _) | (_, Kind::CurrentRole) => Err(
                "CURRENT_ROLE() compared with something other than a role literal or a mapping column"
                    .into(),
            ),
            _ => Ok(()),
        }
    }

    fn record(&mut self, role: RoleName, database: bool) {
        let found = &mut self.found;
        match (role, database) {
            (RoleName::Literal(name), false) => found.literal_roles.insert(name),
            (RoleName::Column(column), false) => found.role_columns.insert(column),
            (RoleName::Literal(name), true) => found.literal_database_roles.insert(name),
            (RoleName::Column(column), true) => found.database_role_columns.insert(column),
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
                Ok(Term {
                    kind: Kind::CurrentRole,
                    ty: Ty::Known(Class::Text),
                })
            }
            (function @ ("IS_ROLE_IN_SESSION" | "IS_DATABASE_ROLE_IN_SESSION"), [role]) => {
                let database = function == "IS_DATABASE_ROLE_IN_SESSION";
                let term = self.term(role, scopes)?;
                let Kind::Role(name) = term.kind else {
                    return Err(format!(
                        "{function}({role}) on something other than a role literal or a mapping column"
                    ));
                };
                if let (true, RoleName::Literal(literal)) = (database, &name)
                    && !relative_database_role(literal)
                {
                    return Err(format!("{function}({role}) on a qualified name"));
                }
                self.same(term.ty, Ty::Known(Class::Text));
                self.record(name, database);
                Ok(Term::other(Class::Boolean))
            }
            ("COALESCE", [_, ..]) => {
                let mut types = Vec::new();
                for arg in args {
                    types.push(self.plain(arg, scopes)?);
                }
                Ok(Term {
                    kind: Kind::Other,
                    ty: self.all_same(types),
                })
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
            None => {
                if let Some(class) = self.args.get(&column) {
                    if !scopes.is_empty() {
                        let open = scopes.iter().flatten().map(|(_, t)| t.clone()).collect();
                        self.found.shadowable_args.push((column, open));
                    }
                    return Ok(Term::other(*class));
                }
                if ident.quote_style.is_none() && !plain_column_name(&column) {
                    return Err(format!("name {ident}"));
                }
                match scopes {
                    [] => return Err(format!("{ident} is not a signature argument")),
                    [scope] => match scope.as_slice() {
                        [(_, table)] => table.clone(),
                        _ => return Err(format!("{ident} is ambiguous between tables")),
                    },
                    _ => return Err(format!("{ident} is unqualified in a nested subquery")),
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
        let column = MappingColumn {
            table,
            column: Ident(column),
        };
        self.found.columns.insert(column.clone());
        Ok(Term {
            kind: Kind::Role(RoleName::Column(column.clone())),
            ty: Ty::Column(column),
        })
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
            self.boolean(selection, &scopes)?;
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
                ObjectNamePart::Identifier(ident) if !ident.value.is_empty() => {
                    Some(Ident(normalize(ident)))
                }
                _ => None,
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

fn type_class(data_type: &str) -> Option<Class> {
    let data_type = data_type.trim().to_uppercase();
    let (base, rest) = match data_type.split_once('(') {
        Some((base, rest)) => (base, Some(rest)),
        None => (data_type.as_str(), None),
    };
    if let Some(rest) = rest {
        let params = rest.strip_suffix(')')?;
        if params.is_empty()
            || !params
                .split(',')
                .all(|p| !p.trim().is_empty() && p.trim().chars().all(|c| c.is_ascii_digit()))
        {
            return None;
        }
    }
    match base {
        "VARCHAR" | "CHAR" | "CHARACTER" | "STRING" | "TEXT" | "NCHAR" | "NVARCHAR"
        | "NVARCHAR2" => Some(Class::Text),
        "NUMBER" | "NUMERIC" | "DECIMAL" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT"
        | "TINYINT" | "BYTEINT" | "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" => {
            Some(Class::Number)
        }
        "BOOLEAN" if rest.is_none() => Some(Class::Boolean),
        _ => None,
    }
}

fn relative_database_role(name: &str) -> bool {
    !name.contains('.')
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

fn dotted(table: &TableRef) -> String {
    table
        .path
        .iter()
        .map(|i| i.0.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod adversarial;
#[cfg(test)]
mod tests;
