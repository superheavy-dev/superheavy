//! What a statement asks of the session: a read from the mirror, a transaction boundary, a
//! setting, or something Superheavy refuses.

use sqlparser::ast::{
    ContextModifier, Expr, FunctionArguments, Ident, ObjectName, SelectItem, Set, SetExpr,
    Statement, TransactionIsolationLevel, TransactionMode, Value,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

/// The server version clients are told, which sets the protocol features they use.
pub(crate) const SERVER_VERSION: &str = "16.0";

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Command {
    /// A SELECT the mirror answers.
    Mirror,
    Begin,
    Commit,
    Rollback,
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    Set {
        local: bool,
        settings: Vec<(Setting, String)>,
    },
    Show(Setting),
    /// A SELECT of session functions, answered from the session.
    Functions(Vec<Function>),
    Discard,
    Refuse(&'static str, String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Setting {
    ApplicationName,
    ClientEncoding,
    DateStyle,
    ExtraFloatDigits,
    IntervalStyle,
    TimeZone,
    SearchPath,
    StandardConformingStrings,
    StatementTimeout,
    LockTimeout,
    IdleInTransactionTimeout,
    ByteaOutput,
    TransactionIsolation,
    TransactionReadOnly,
    ServerVersion,
    ServerEncoding,
    IntegerDatetimes,
    IsSuperuser,
    MaxIdentifierLength,
}

impl Setting {
    fn named(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "application_name" => Self::ApplicationName,
            "client_encoding" | "names" => Self::ClientEncoding,
            "datestyle" => Self::DateStyle,
            "extra_float_digits" => Self::ExtraFloatDigits,
            "intervalstyle" => Self::IntervalStyle,
            "timezone" | "time zone" | "time_zone" => Self::TimeZone,
            "search_path" | "schema" => Self::SearchPath,
            "standard_conforming_strings" => Self::StandardConformingStrings,
            "statement_timeout" => Self::StatementTimeout,
            "lock_timeout" => Self::LockTimeout,
            "idle_in_transaction_session_timeout" => Self::IdleInTransactionTimeout,
            "bytea_output" => Self::ByteaOutput,
            "transaction_isolation"
            | "default_transaction_isolation"
            | "transaction isolation level" => Self::TransactionIsolation,
            "transaction_read_only" | "default_transaction_read_only" => Self::TransactionReadOnly,
            "server_version" => Self::ServerVersion,
            "server_encoding" => Self::ServerEncoding,
            "integer_datetimes" => Self::IntegerDatetimes,
            "is_superuser" => Self::IsSuperuser,
            "max_identifier_length" => Self::MaxIdentifierLength,
            _ => return None,
        })
    }

    /// The name Postgres reports the setting under.
    pub fn name(self) -> &'static str {
        match self {
            Self::ApplicationName => "application_name",
            Self::ClientEncoding => "client_encoding",
            Self::DateStyle => "DateStyle",
            Self::ExtraFloatDigits => "extra_float_digits",
            Self::IntervalStyle => "IntervalStyle",
            Self::TimeZone => "TimeZone",
            Self::SearchPath => "search_path",
            Self::StandardConformingStrings => "standard_conforming_strings",
            Self::StatementTimeout => "statement_timeout",
            Self::LockTimeout => "lock_timeout",
            Self::IdleInTransactionTimeout => "idle_in_transaction_session_timeout",
            Self::ByteaOutput => "bytea_output",
            Self::TransactionIsolation => "transaction_isolation",
            Self::TransactionReadOnly => "transaction_read_only",
            Self::ServerVersion => "server_version",
            Self::ServerEncoding => "server_encoding",
            Self::IntegerDatetimes => "integer_datetimes",
            Self::IsSuperuser => "is_superuser",
            Self::MaxIdentifierLength => "max_identifier_length",
        }
    }

    /// Whether Postgres reports a change to the setting with a ParameterStatus message.
    pub fn reported(self) -> bool {
        matches!(
            self,
            Self::ApplicationName
                | Self::ClientEncoding
                | Self::DateStyle
                | Self::IntervalStyle
                | Self::TimeZone
                | Self::StandardConformingStrings
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Function {
    Version,
    CurrentSchema,
    CurrentDatabase,
    CurrentUser,
    BackendPid,
}

impl Function {
    pub fn column(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::CurrentSchema => "current_schema",
            Self::CurrentDatabase => "current_database",
            Self::CurrentUser => "current_user",
            Self::BackendPid => "pg_backend_pid",
        }
    }
}

/// What `sql`, one statement, asks for. A statement Postgres's grammar does not parse goes to
/// the mirror, which refuses anything but a SELECT it can answer.
pub(crate) fn command(sql: &str) -> Command {
    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return Command::Mirror;
    };
    let [statement] = statements.as_slice() else {
        return Command::Refuse("0A000", "one statement at a time".into());
    };
    match statement {
        Statement::Query(_) if reads_catalog(statement) => {
            Command::Refuse("42704", "Superheavy has no Postgres system catalog".into())
        }
        Statement::Query(query) => functions(query).map_or(Command::Mirror, Command::Functions),
        Statement::Savepoint { name } => Command::Savepoint(name.value.clone()),
        Statement::ReleaseSavepoint { name } => Command::Release(name.value.clone()),
        Statement::Rollback {
            chain: false,
            savepoint: Some(name),
        } => Command::RollbackTo(name.value.clone()),
        Statement::StartTransaction { modes, .. } => match isolation(modes) {
            Ok(()) => Command::Begin,
            Err(refusal) => refusal,
        },
        Statement::Commit { chain: false, .. } => Command::Commit,
        Statement::Rollback {
            chain: false,
            savepoint: None,
        } => Command::Rollback,
        Statement::Set(set) => set_command(set),
        Statement::ShowVariable { variable } => {
            let name = variable
                .iter()
                .map(|i| i.value.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            match Setting::named(&name) {
                Some(setting) => Command::Show(setting),
                None => Command::Refuse(
                    "42704",
                    format!("unrecognized configuration parameter \"{name}\""),
                ),
            }
        }
        Statement::Discard { .. } | Statement::Deallocate { .. } => Command::Discard,
        Statement::Insert(_)
        | Statement::Update(_)
        | Statement::Delete(_)
        | Statement::Merge(_)
        | Statement::Truncate(_)
        | Statement::Copy { .. }
        | Statement::CreateTable(_)
        | Statement::CreateView(_)
        | Statement::CreateIndex(_)
        | Statement::Drop { .. }
        | Statement::AlterTable(_)
        | Statement::Grant(_)
        | Statement::Revoke(_) => Command::Refuse(
            "25006",
            "Superheavy serves read-only queries; send writes to the source".into(),
        ),
        _ => Command::Refuse("0A000", "Superheavy does not support this statement".into()),
    }
}

/// Whether a statement names a relation of Postgres's system catalog, which Superheavy does not
/// have: a schema-qualified name in `pg_catalog` or `information_schema`, or a `pg_` table.
fn reads_catalog(statement: &Statement) -> bool {
    sqlparser::ast::visit_relations(statement, |name| {
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|p| p.as_ident().map(|i| i.value.to_ascii_lowercase()))
            .collect();
        let catalog = match parts.as_slice() {
            [table] => table.starts_with("pg_"),
            [.., schema, _] => schema == "pg_catalog" || schema == "information_schema",
            [] => false,
        };
        if catalog {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    })
    .is_break()
}

fn isolation(modes: &[TransactionMode]) -> Result<(), Command> {
    match modes.iter().find(|m| {
        matches!(
            m,
            TransactionMode::IsolationLevel(l) if *l != TransactionIsolationLevel::ReadCommitted
        )
    }) {
        None => Ok(()),
        Some(_) => Err(Command::Refuse(
            "0A000",
            "each statement reads the newest copies, so only READ COMMITTED is supported".into(),
        )),
    }
}

fn set_command(set: &Set) -> Command {
    let (local, assignments): (bool, Vec<(String, &[Expr])>) = match set {
        Set::SingleAssignment {
            scope,
            variable,
            values,
            ..
        } => (
            *scope == Some(ContextModifier::Local),
            vec![(name(variable), values.as_slice())],
        ),
        Set::SetTimeZone { local, value } => (
            *local,
            vec![("timezone".into(), std::slice::from_ref(value))],
        ),
        Set::SetNames { charset_name, .. } => {
            return value_command(Setting::ClientEncoding, &charset_name.value);
        }
        Set::SetTransaction { modes, .. } => {
            return match isolation(modes) {
                Ok(()) => Command::Set {
                    local: false,
                    settings: Vec::new(),
                },
                Err(refusal) => refusal,
            };
        }
        _ => return Command::Refuse("0A000", "Superheavy does not support this SET".into()),
    };
    let mut settings = Vec::new();
    for (name, values) in assignments {
        let Some(setting) = Setting::named(&name) else {
            return Command::Refuse(
                "42704",
                format!("unrecognized configuration parameter \"{name}\""),
            );
        };
        let text: Vec<String> = values.iter().map(value_text).collect();
        match checked(setting, &text.join(", ")) {
            Ok(value) => settings.push((setting, value)),
            Err(refusal) => return refusal,
        }
    }
    Command::Set { local, settings }
}

fn value_command(setting: Setting, value: &str) -> Command {
    match checked(setting, value) {
        Ok(value) => Command::Set {
            local: false,
            settings: vec![(setting, value)],
        },
        Err(refusal) => refusal,
    }
}

fn name(variable: &ObjectName) -> String {
    variable
        .0
        .iter()
        .filter_map(|p| p.as_ident().map(|i| i.value.clone()))
        .collect::<Vec<_>>()
        .join(".")
}

fn value_text(expr: &Expr) -> String {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            Value::Number(n, _) => n.to_string(),
            other => other.to_string(),
        },
        Expr::Identifier(Ident { value, .. }) => value.clone(),
        other => other.to_string(),
    }
}

/// The value a setting takes, or why it cannot: Superheavy sends values one way, so a setting
/// that would change how they are written is accepted only at that value.
fn checked(setting: Setting, value: &str) -> Result<String, Command> {
    let lower = value.trim().to_ascii_lowercase();
    let refuse = || {
        Err(Command::Refuse(
            "0A000",
            format!("Superheavy does not support {} = {value}", setting.name()),
        ))
    };
    match setting {
        Setting::ClientEncoding if matches!(lower.as_str(), "utf8" | "utf-8" | "unicode") => {
            Ok("UTF8".into())
        }
        Setting::DateStyle if lower.contains("iso") && !lower.contains("dmy") => {
            Ok("ISO, MDY".into())
        }
        Setting::IntervalStyle if lower == "postgres" => Ok("postgres".into()),
        Setting::StandardConformingStrings if matches!(lower.as_str(), "on" | "true") => {
            Ok("on".into())
        }
        Setting::ByteaOutput if lower == "hex" => Ok("hex".into()),
        Setting::TransactionIsolation if lower == "read committed" => Ok("read committed".into()),
        Setting::TimeZone => {
            let zone = match lower.as_str() {
                "local" | "default" | "utc" | "gmt" | "z" | "zulu" => "UTC".to_owned(),
                _ => value.trim().to_owned(),
            };
            match jiff::tz::TimeZone::get(&zone) {
                Ok(_) => Ok(zone),
                Err(_) => refuse(),
            }
        }
        Setting::ApplicationName
        | Setting::ExtraFloatDigits
        | Setting::SearchPath
        | Setting::StatementTimeout
        | Setting::LockTimeout
        | Setting::IdleInTransactionTimeout
        | Setting::TransactionReadOnly => Ok(value.to_owned()),
        _ => refuse(),
    }
}

fn functions(query: &sqlparser::ast::Query) -> Option<Vec<Function>> {
    if query.with.is_some() || query.order_by.is_some() || query.limit_clause.is_some() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if !select.from.is_empty() || select.selection.is_some() || select.projection.is_empty() {
        return None;
    }
    select
        .projection
        .iter()
        .map(|item| {
            let expr = match item {
                SelectItem::UnnamedExpr(e) => e,
                _ => return None,
            };
            match expr {
                Expr::Function(f)
                    if matches!(f.args, FunctionArguments::None)
                        || matches!(&f.args, FunctionArguments::List(l) if l.args.is_empty()) =>
                {
                    let name = f
                        .name
                        .0
                        .iter()
                        .filter_map(|p| p.as_ident().map(|i| i.value.to_ascii_lowercase()))
                        .collect::<Vec<_>>();
                    let name = match name.as_slice() {
                        [n] => n.as_str(),
                        [schema, n] if schema == "pg_catalog" => n.as_str(),
                        _ => return None,
                    };
                    Some(match name {
                        "version" => Function::Version,
                        "current_schema" => Function::CurrentSchema,
                        "current_database" => Function::CurrentDatabase,
                        "current_user" | "session_user" | "user" => Function::CurrentUser,
                        "pg_backend_pid" => Function::BackendPid,
                        _ => return None,
                    })
                }
                Expr::Identifier(i)
                    if i.quote_style.is_none()
                        && matches!(
                            i.value.to_ascii_lowercase().as_str(),
                            "current_user" | "session_user" | "current_schema"
                        ) =>
                {
                    Some(if i.value.eq_ignore_ascii_case("current_schema") {
                        Function::CurrentSchema
                    } else {
                        Function::CurrentUser
                    })
                }
                _ => None,
            }
        })
        .collect()
}
