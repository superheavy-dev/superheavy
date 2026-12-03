//! Classifies one Snowflake SQL request by what it does to session state.
//!
//! This is not a parser: it reads the leading keywords and scans the remaining tokens for the
//! few names that change how later statements in the session may be answered. Anything it does
//! not recognise is reported as [`Kind::Unknown`], which pins the session.

use std::borrow::Cow;

/// What a statement is, as far as session state is concerned.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// SELECT, WITH or VALUES.
    Query,
    /// SHOW, DESCRIBE, EXPLAIN, LIST.
    Metadata,
    /// USE DATABASE, SCHEMA or WAREHOUSE.
    Use,
    /// USE ROLE.
    UseRole,
    /// USE SECONDARY ROLES.
    UseSecondaryRoles(SecondaryRoles),
    /// ALTER SESSION, with the names of the parameters it sets or unsets.
    AlterSession {
        parameters: Vec<String>,
    },
    /// SET or UNSET of a session variable.
    SessionVariable,
    Begin,
    Commit,
    Rollback,
    /// INSERT, UPDATE, DELETE, MERGE, TRUNCATE or COPY INTO.
    Dml,
    /// CREATE, ALTER (other than SESSION), DROP, UNDROP, COMMENT.
    Ddl {
        temporary: bool,
    },
    /// GRANT or REVOKE, which Snowflake runs inside an open transaction without committing it.
    Grant,
    /// CALL, EXECUTE IMMEDIATE, DECLARE or a BEGIN ... END block.
    Procedure,
    /// PUT, GET, REMOVE.
    FileTransfer,
    Unknown,
}

/// The secondary roles a session uses, as USE SECONDARY ROLES sets them.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecondaryRoles {
    All,
    None,
    Roles(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    pub kind: Kind,
    /// The text holds more than one statement.
    pub multiple: bool,
    /// The text names LAST_QUERY_ID or RESULT_SCAN anywhere outside a literal or comment.
    pub reads_query_history: bool,
}

/// The most tokens of the first statement kept for classifying it. The rest of the text is
/// scanned without being kept, so classifying a statement takes the same memory however long
/// it is.
const FIRST_STATEMENT_TOKENS: usize = 1024;

/// Words longer than this are never keywords or names, so they are not upper-cased.
const MAX_NAME_BYTES: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token<'a> {
    Word(Cow<'a, str>),
    /// A quoted name as written, with its doubled quotes still doubled.
    Quoted(&'a str),
    Literal,
    Semicolon,
    Comma,
    Equals,
    Punct,
}

impl Token<'_> {
    fn is_name(&self, name: &str) -> bool {
        match self {
            Token::Word(w) => w.eq_ignore_ascii_case(name),
            Token::Quoted(q) => q.eq_ignore_ascii_case(name),
            _ => false,
        }
    }
}

pub fn classify(sql: &str) -> Statement {
    let mut first = Vec::new();
    let mut truncated = false;
    let mut statements = 0;
    let mut in_statement = false;
    let mut reads_query_history = false;
    for token in tokens(sql) {
        reads_query_history |= token.is_name("LAST_QUERY_ID") || token.is_name("RESULT_SCAN");
        if token == Token::Semicolon {
            in_statement = false;
            continue;
        }
        if !in_statement {
            in_statement = true;
            statements += 1;
        }
        if statements == 1 {
            if first.len() < FIRST_STATEMENT_TOKENS {
                first.push(token);
            } else {
                truncated = true;
            }
        }
    }
    let kind = match kind(&first) {
        Kind::AlterSession { .. } | Kind::UseSecondaryRoles(_) if truncated => Kind::Unknown,
        kind => kind,
    };
    Statement {
        kind,
        multiple: statements > 1,
        reads_query_history,
    }
}

fn kind(tokens: &[Token]) -> Kind {
    let word = |i: usize| match tokens.get(i) {
        Some(Token::Word(w)) => Some(w.as_ref()),
        _ => None,
    };
    match word(0) {
        Some("SELECT" | "WITH" | "VALUES") => Kind::Query,
        Some("SHOW" | "DESC" | "DESCRIBE" | "EXPLAIN" | "LIST" | "LS") => Kind::Metadata,
        Some("USE") if word(1) == Some("SECONDARY") => match secondary_roles(&tokens[2..]) {
            Some(roles) => Kind::UseSecondaryRoles(roles),
            None => Kind::Unknown,
        },
        Some("USE") if word(1) == Some("ROLE") => Kind::UseRole,
        Some("USE") => Kind::Use,
        Some("ALTER") if word(1) == Some("SESSION") => match session_parameters(&tokens[2..]) {
            Some(parameters) => Kind::AlterSession { parameters },
            None => Kind::Unknown,
        },
        Some("SET" | "UNSET") => Kind::SessionVariable,
        Some("BEGIN") => match word(1) {
            None if tokens.len() == 1 => Kind::Begin,
            Some("TRANSACTION" | "WORK" | "NAME") => Kind::Begin,
            _ => Kind::Procedure,
        },
        Some("START") if word(1) == Some("TRANSACTION") => Kind::Begin,
        Some("COMMIT") => Kind::Commit,
        Some("ROLLBACK") => Kind::Rollback,
        Some("INSERT" | "UPDATE" | "DELETE" | "MERGE" | "TRUNCATE") => Kind::Dml,
        Some("COPY") if word(1) == Some("INTO") => Kind::Dml,
        Some("CREATE") => Kind::Ddl {
            temporary: tokens[1..]
                .iter()
                .map_while(|t| match t {
                    Token::Word(w) => Some(w.as_ref()),
                    _ => None,
                })
                .take_while(|w| {
                    matches!(
                        *w,
                        "OR" | "REPLACE"
                            | "LOCAL"
                            | "GLOBAL"
                            | "TEMP"
                            | "TEMPORARY"
                            | "VOLATILE"
                            | "TRANSIENT"
                    )
                })
                .any(|w| matches!(w, "TEMP" | "TEMPORARY" | "VOLATILE")),
        },
        Some("GRANT" | "REVOKE") => Kind::Grant,
        Some("ALTER" | "DROP" | "UNDROP" | "COMMENT") => Kind::Ddl { temporary: false },
        Some("CALL" | "DECLARE") => Kind::Procedure,
        Some("EXECUTE") if word(1) == Some("IMMEDIATE") => Kind::Procedure,
        Some("PUT" | "GET" | "REMOVE" | "RM") => Kind::FileTransfer,
        _ => Kind::Unknown,
    }
}

fn session_parameters(tokens: &[Token]) -> Option<Vec<String>> {
    let (Some(Token::Word(verb)), rest) = (tokens.first(), tokens.get(1..)?) else {
        return None;
    };
    let names: Vec<String> = match verb.as_ref() {
        "SET" => rest
            .windows(2)
            .filter_map(|pair| match pair {
                [Token::Word(name), Token::Equals] => Some(name.to_string()),
                _ => None,
            })
            .collect(),
        "UNSET" => rest
            .iter()
            .filter_map(|t| match t {
                Token::Word(name) => Some(name.to_string()),
                _ => None,
            })
            .collect(),
        _ => return None,
    };
    (!names.is_empty()).then_some(names)
}

fn secondary_roles(tokens: &[Token]) -> Option<SecondaryRoles> {
    let (Some(Token::Word(keyword)), rest) = (tokens.first(), tokens.get(1..)?) else {
        return None;
    };
    if keyword != "ROLE" && keyword != "ROLES" {
        return None;
    }
    match rest {
        [Token::Word(w)] if w == "ALL" => return Some(SecondaryRoles::All),
        [Token::Word(w)] if w == "NONE" => return Some(SecondaryRoles::None),
        _ => {}
    }
    if rest.len() % 2 == 0 {
        return None;
    }
    let mut roles = Vec::new();
    for (i, token) in rest.iter().enumerate() {
        match (i % 2, token) {
            (0, Token::Word(name)) => roles.push(name.to_string()),
            (0, Token::Quoted(name)) => roles.push(name.replace("\"\"", "\"")),
            (1, Token::Comma) => {}
            _ => return None,
        }
    }
    Some(SecondaryRoles::Roles(roles))
}

fn tokens(sql: &str) -> impl Iterator<Item = Token<'_>> {
    let mut chars = sql.char_indices().peekable();
    std::iter::from_fn(move || {
        loop {
            let (start, c) = chars.next()?;
            let next = chars.peek().map(|&(_, c)| c);
            if c.is_whitespace() {
                continue;
            }
            if (c == '-' && next == Some('-')) || (c == '/' && next == Some('/')) {
                while chars.next_if(|&(_, c)| c != '\n').is_some() {}
                continue;
            }
            if (c == '/' && next == Some('*')) || (c == '$' && next == Some('$')) {
                let close = if c == '/' { '*' } else { '$' };
                chars.next();
                while let Some((_, c)) = chars.next() {
                    if c == close
                        && chars
                            .next_if(|&(_, c)| c == if close == '*' { '/' } else { '$' })
                            .is_some()
                    {
                        break;
                    }
                }
                if close == '*' {
                    continue;
                }
                return Some(Token::Literal);
            }
            return Some(match c {
                '\'' => {
                    while let Some((_, c)) = chars.next() {
                        match c {
                            '\\' => {
                                chars.next();
                            }
                            '\'' if chars.next_if(|&(_, c)| c == '\'').is_none() => break,
                            _ => {}
                        }
                    }
                    Token::Literal
                }
                '"' => {
                    let mut end = sql.len();
                    while let Some((i, c)) = chars.next() {
                        if c == '"' && chars.next_if(|&(_, c)| c == '"').is_none() {
                            end = i;
                            break;
                        }
                    }
                    Token::Quoted(&sql[start + 1..end])
                }
                c if c.is_alphabetic() || c == '_' => {
                    while chars
                        .next_if(|&(_, c)| c.is_alphanumeric() || c == '_' || c == '$')
                        .is_some()
                    {}
                    let end = chars.peek().map_or(sql.len(), |&(i, _)| i);
                    let word = &sql[start..end];
                    Token::Word(if word.len() <= MAX_NAME_BYTES {
                        Cow::Owned(word.to_uppercase())
                    } else {
                        Cow::Borrowed(word)
                    })
                }
                c if c.is_ascii_digit() => {
                    while chars
                        .next_if(|&(_, c)| c.is_ascii_alphanumeric() || c == '.')
                        .is_some()
                    {}
                    Token::Literal
                }
                ';' => Token::Semicolon,
                ',' => Token::Comma,
                '=' => Token::Equals,
                _ => Token::Punct,
            });
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k(sql: &str) -> Kind {
        classify(sql).kind
    }

    #[test]
    fn leading_keywords() {
        assert_eq!(k("select 1"), Kind::Query);
        assert_eq!(
            k("  -- note\n/* block */ WITH x AS (SELECT 1) SELECT * FROM x"),
            Kind::Query
        );
        assert_eq!(k("show tables"), Kind::Metadata);
        assert_eq!(k("use schema PUBLIC"), Kind::Use);
        assert_eq!(k("use role r"), Kind::UseRole);
        assert_eq!(k("use warehouse w"), Kind::Use);
        assert_eq!(k("use \"ROLE\""), Kind::Use);
        let alter = |names: &[&str]| Kind::AlterSession {
            parameters: names.iter().map(|n| n.to_string()).collect(),
        };
        assert_eq!(
            k("alter session set timezone = 'UTC'"),
            alter(&["TIMEZONE"])
        );
        assert_eq!(
            k("alter session set autocommit = false week_start=1"),
            alter(&["AUTOCOMMIT", "WEEK_START"])
        );
        assert_eq!(
            k("alter session set query_tag = 'autocommit = x', timezone = 'UTC'"),
            alter(&["QUERY_TAG", "TIMEZONE"])
        );
        assert_eq!(
            k("alter session unset autocommit, week_start"),
            alter(&["AUTOCOMMIT", "WEEK_START"])
        );
        assert_eq!(k("alter session"), Kind::Unknown);
        assert_eq!(k("grant select on table t to role r"), Kind::Grant);
        assert_eq!(
            k("alter table t add column c int"),
            Kind::Ddl { temporary: false }
        );
        assert_eq!(k("set v = 1"), Kind::SessionVariable);
        assert_eq!(k("unset v"), Kind::SessionVariable);
        assert_eq!(k("insert into t values (1)"), Kind::Dml);
        assert_eq!(k("copy into t from @s"), Kind::Dml);
        assert_eq!(k("call p()"), Kind::Procedure);
        assert_eq!(k("execute immediate 'select 1'"), Kind::Procedure);
        assert_eq!(k("put file:///tmp/x @~"), Kind::FileTransfer);
        assert_eq!(k("frobnicate everything"), Kind::Unknown);
        assert_eq!(k("(select 1)"), Kind::Unknown);
        assert_eq!(k(""), Kind::Unknown);
    }

    #[test]
    fn transactions_and_blocks() {
        assert_eq!(k("begin"), Kind::Begin);
        assert_eq!(k("BEGIN;"), Kind::Begin);
        assert_eq!(k("begin transaction"), Kind::Begin);
        assert_eq!(k("begin work"), Kind::Begin);
        assert_eq!(k("begin name t1"), Kind::Begin);
        assert_eq!(k("start transaction"), Kind::Begin);
        assert_eq!(k("commit work"), Kind::Commit);
        assert_eq!(k("rollback"), Kind::Rollback);
        assert_eq!(k("begin select 1; end"), Kind::Procedure);
        assert_eq!(k("declare x int; begin return x; end"), Kind::Procedure);
    }

    #[test]
    fn temporary_objects() {
        for sql in [
            "create temporary table t (a int)",
            "CREATE TEMP TABLE t (a int)",
            "create or replace temp table t as select 1 a",
            "create local temporary table t (a int)",
            "create global temporary table t (a int)",
            "create volatile table t (a int)",
            "create temporary stage s",
            "create or replace temporary view v as select 1",
        ] {
            assert_eq!(k(sql), Kind::Ddl { temporary: true }, "{sql}");
        }
        for sql in [
            "create table temp (a int)",
            "create transient table t (a int)",
            "create table t as select 'temporary' a",
            "create view v as select temp from x",
        ] {
            assert_eq!(k(sql), Kind::Ddl { temporary: false }, "{sql}");
        }
    }

    #[test]
    fn secondary_roles() {
        assert_eq!(
            k("use secondary roles all"),
            Kind::UseSecondaryRoles(SecondaryRoles::All)
        );
        assert_eq!(
            k("USE SECONDARY ROLES NONE"),
            Kind::UseSecondaryRoles(SecondaryRoles::None)
        );
        assert_eq!(
            k("use secondary roles a, \"b c\""),
            Kind::UseSecondaryRoles(SecondaryRoles::Roles(vec!["A".into(), "b c".into()]))
        );
        assert_eq!(k("use secondary roles a b"), Kind::Unknown);
        assert_eq!(k("use secondary roles"), Kind::Unknown);
    }

    #[test]
    fn query_history_is_found_outside_literals_only() {
        assert!(classify("select last_query_id()").reads_query_history);
        assert!(classify("select * from table(result_scan(-1))").reads_query_history);
        assert!(classify("select * from table(\"RESULT_SCAN\"(-1))").reads_query_history);
        assert!(!classify("select 'last_query_id()'").reads_query_history);
        assert!(!classify("select 1 -- result_scan\n").reads_query_history);
        assert!(!classify("select $$ result_scan $$").reads_query_history);
        assert!(!classify("select 1 /* last_query_id */").reads_query_history);
    }

    #[test]
    fn multiple_statements() {
        assert!(!classify("select 1;").multiple);
        assert!(!classify("select ';'; -- trailing").multiple);
        assert!(classify("select 1; select 2").multiple);
        assert!(!classify("select 'a\\'; select 2'").multiple);
        assert!(!classify("select 'it''s; fine'").multiple);
    }

    #[test]
    fn statements_longer_than_the_kept_tokens() {
        let rows = vec!["(1)"; 5000].join(",");
        let insert = format!("insert into t values {rows}");
        assert_eq!(classify(&insert).kind, Kind::Dml);
        assert!(!classify(&insert).multiple);
        assert!(classify(&format!("{insert}; select 2")).multiple);
        assert!(classify(&format!("{insert}, (last_query_id())")).reads_query_history);
        let names = (0..2000).map(|i| format!("p{i} = 1")).collect::<Vec<_>>();
        assert_eq!(
            classify(&format!("alter session set {}", names.join(", "))).kind,
            Kind::Unknown
        );
        assert_eq!(
            classify(&format!("select '{}'", "x".repeat(1 << 20))).kind,
            Kind::Query
        );
        assert_eq!(
            classify(&format!("use secondary roles \"{}\"", "a\"\"b")).kind,
            Kind::UseSecondaryRoles(SecondaryRoles::Roles(vec!["a\"b".into()]))
        );
    }
}
