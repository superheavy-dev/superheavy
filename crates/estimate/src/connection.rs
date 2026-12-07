//! Connection settings: a named connection from the Snowflake CLI's `connections.toml` (or the
//! `[connections]` section of its `config.toml`), overridden field by field by `SNOWFLAKE_*`
//! environment variables.

use std::path::{Path, PathBuf};

use toml::{Table, Value};

/// How the estimate signs in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Auth {
    /// An unencrypted PKCS#8 private key registered on the user.
    KeyPair(PathBuf),
    ProgrammaticAccessToken(String),
    OAuth(String),
    /// A browser sign-in through the account's built-in OAuth integration for local
    /// applications, which follows the account's single sign-on.
    Browser,
}

impl Auth {
    pub fn label(&self) -> &'static str {
        match self {
            Auth::KeyPair(_) => "key_pair",
            Auth::ProgrammaticAccessToken(_) => "programmatic_access_token",
            Auth::OAuth(_) => "oauth",
            Auth::Browser => "browser",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    pub account: String,
    /// A host name that replaces the account's public host, such as a private endpoint.
    pub host: Option<String>,
    pub user: String,
    pub role: String,
    pub warehouse: String,
    pub auth: Auth,
}

/// The connections defined in a Snowflake configuration directory.
#[derive(Debug, Default)]
pub struct Connections {
    pub file: Option<PathBuf>,
    pub default: Option<String>,
    pub entries: Vec<(String, Table)>,
}

impl Connections {
    pub fn names(&self) -> Vec<&str> {
        self.entries.iter().map(|(name, _)| name.as_str()).collect()
    }

    pub fn get(&self, name: &str) -> Option<&Table> {
        self.entries
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, table)| table)
    }
}

/// The Snowflake configuration directory: `SNOWFLAKE_HOME`, else `~/.snowflake`.
pub fn snowflake_home(env: impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    env("SNOWFLAKE_HOME")
        .map(PathBuf::from)
        .or_else(|| env("HOME").map(|home| Path::new(&home).join(".snowflake")))
}

/// Reads the connections in HOME. As in the Snowflake CLI, a `connections.toml` there replaces
/// the `[connections]` section of `config.toml`; `default_connection_name` comes from either file.
pub fn load(home: &Path) -> Result<Connections, String> {
    let read = |name: &str| -> Result<Option<(PathBuf, Table)>, String> {
        let path = home.join(name);
        match std::fs::read_to_string(&path) {
            Ok(text) => text
                .parse::<Table>()
                .map(|table| Some((path.clone(), table)))
                .map_err(|e| parse_error(&path, &text, &e)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    };
    let config = read("config.toml")?;
    let connections = read("connections.toml")?;
    let default_in = |table: &Table| {
        table
            .get("default_connection_name")
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let default = connections
        .as_ref()
        .and_then(|(_, t)| default_in(t))
        .or_else(|| config.as_ref().and_then(|(_, t)| default_in(t)));
    let (file, entries) = match (connections, config) {
        (Some((path, table)), _) => (Some(path), table),
        (None, Some((path, table))) => (
            Some(path),
            table
                .get("connections")
                .and_then(Value::as_table)
                .cloned()
                .unwrap_or_default(),
        ),
        (None, None) => (None, Table::new()),
    };
    Ok(Connections {
        file,
        default,
        entries: entries
            .into_iter()
            .filter_map(|(name, value)| match value {
                Value::Table(table) => Some((name, table)),
                _ => None,
            })
            .collect(),
    })
}

fn parse_error(path: &Path, text: &str, error: &toml::de::Error) -> String {
    let message = error.message();
    match error.span() {
        Some(span) => {
            let before = &text[..span.start.min(text.len())];
            let line = before.matches('\n').count() + 1;
            let column = before.len() - before.rfind('\n').map_or(0, |i| i + 1) + 1;
            format!(
                "{}: line {line}, column {column}: {message}",
                path.display()
            )
        }
        None => format!("{}: {message}", path.display()),
    }
}

/// The connection to use when none is named: SNOWFLAKE_DEFAULT_CONNECTION_NAME, the files'
/// default_connection_name, one called "default", or the only one defined.
pub fn default_name(
    connections: &Connections,
    env: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    env("SNOWFLAKE_DEFAULT_CONNECTION_NAME")
        .or_else(|| connections.default.clone())
        .or_else(|| connections.get("default").map(|_| "default".to_string()))
        .or_else(|| match connections.names().as_slice() {
            [only] => Some(only.to_string()),
            _ => None,
        })
}

/// Settings from TABLE (or none) with SNOWFLAKE_* variables taking precedence.
pub fn resolve(
    table: Option<&Table>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Settings, String> {
    let field = |keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|key| env(&format!("SNOWFLAKE_{}", key.to_ascii_uppercase())))
            .or_else(|| {
                keys.iter().find_map(|key| {
                    table
                        .and_then(|t| t.get(*key))
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
            })
            .filter(|value| !value.is_empty())
    };
    let required = |key: &str| {
        field(&[key]).ok_or_else(|| {
            format!(
                "no {key}: set it in the connection or in SNOWFLAKE_{}",
                key.to_ascii_uppercase()
            )
        })
    };
    let account = required("account")?;
    let account = account
        .strip_suffix(".snowflakecomputing.com")
        .unwrap_or(&account)
        .to_string();
    let role = required("role")?;
    let warehouse = required("warehouse")?;
    let user = field(&["user"]).unwrap_or_default();
    let host = field(&["host"]);

    if field(&["private_key_file_pwd", "private_key_passphrase"]).is_some() {
        return Err(
            "encrypted private keys are not supported; use an unencrypted PKCS#8 key \
                    readable only by you, or authenticator = \"externalbrowser\""
                .into(),
        );
    }
    let key = field(&["private_key_path", "private_key_file"]).map(|path| {
        match (path.strip_prefix("~/"), env("HOME")) {
            (Some(rest), Some(home)) => Path::new(&home).join(rest),
            _ => PathBuf::from(path),
        }
    });
    let token = || -> Result<Option<String>, String> {
        if let Some(token) = field(&["token"]) {
            return Ok(Some(token));
        }
        match field(&["token_file_path"]) {
            Some(path) => std::fs::read_to_string(&path)
                .map(|t| Some(t.trim().to_string()))
                .map_err(|e| format!("{path}: {e}")),
            None => Ok(None),
        }
    };
    let authenticator = field(&["authenticator"])
        .unwrap_or_default()
        .to_ascii_lowercase();
    let auth = match authenticator.as_str() {
        "externalbrowser" | "oauth_authorization_code" => Auth::Browser,
        "programmatic_access_token" => Auth::ProgrammaticAccessToken(
            token()?
                .ok_or("authenticator programmatic_access_token needs token or token_file_path")?,
        ),
        "oauth" => {
            Auth::OAuth(token()?.ok_or("authenticator oauth needs token or token_file_path")?)
        }
        "snowflake_jwt" | "" => match key {
            Some(path) => Auth::KeyPair(path),
            None if authenticator.is_empty() => {
                return Err(
                    "the connection has no way to sign in that the estimate supports: \
                            set authenticator = \"externalbrowser\", a private_key_file, or a \
                            programmatic access token"
                        .into(),
                );
            }
            None => return Err("authenticator snowflake_jwt needs private_key_file".into()),
        },
        "snowflake" | "username_password_mfa" => {
            return Err(
                "password sign-in is not available through Snowflake's SQL API; use \
                        authenticator = \"externalbrowser\", a key pair, or a programmatic access \
                        token"
                    .into(),
            );
        }
        other => return Err(format!("authenticator {other} is not supported")),
    };
    if matches!(auth, Auth::KeyPair(_)) && user.is_empty() {
        return Err(
            "no user: key-pair sign-in needs the connection's user or SNOWFLAKE_USER".into(),
        );
    }
    Ok(Settings {
        account,
        host,
        user,
        role,
        warehouse,
        auth,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |name| vars.get(name).cloned()
    }

    fn table(text: &str) -> Table {
        text.parse().unwrap()
    }

    #[test]
    fn a_browser_connection_needs_no_key() {
        let t = table(
            r#"account = "myorg-myaccount.snowflakecomputing.com"
               user = "alice@example.com"
               role = "SUPERHEAVY_ESTIMATE"
               warehouse = "XS_WH"
               authenticator = "externalbrowser""#,
        );
        assert_eq!(
            resolve(Some(&t), env(&[])),
            Ok(Settings {
                account: "myorg-myaccount".into(),
                host: None,
                user: "alice@example.com".into(),
                role: "SUPERHEAVY_ESTIMATE".into(),
                warehouse: "XS_WH".into(),
                auth: Auth::Browser,
            })
        );
    }

    #[test]
    fn environment_variables_override_the_file_field_by_field() {
        let t = table(
            r#"account = "a-b"
               user = "u"
               role = "R"
               warehouse = "W"
               private_key_file = "~/keys/k.p8""#,
        );
        let s = resolve(
            Some(&t),
            env(&[("SNOWFLAKE_ROLE", "OTHER"), ("HOME", "/home/u")]),
        )
        .unwrap();
        assert_eq!(s.role, "OTHER");
        assert_eq!(s.auth, Auth::KeyPair(PathBuf::from("/home/u/keys/k.p8")));
    }

    #[test]
    fn passwords_and_encrypted_keys_are_refused_with_a_way_forward() {
        let base = r#"account = "a-b"
                      role = "R"
                      warehouse = "W"
                      user = "u""#;
        for extra in [
            r#"authenticator = "snowflake""#,
            r#"password = "x""#,
            r#"private_key_file = "/k.p8"
               private_key_file_pwd = "x""#,
        ] {
            let error = resolve(Some(&table(&format!("{base}\n{extra}"))), env(&[])).unwrap_err();
            assert!(error.contains("externalbrowser"), "{error}");
        }
    }

    #[test]
    fn tokens_come_from_the_connection() {
        let t = table(
            r#"account = "a-b"
               role = "R"
               warehouse = "W"
               authenticator = "PROGRAMMATIC_ACCESS_TOKEN"
               token = "pat-1""#,
        );
        assert_eq!(
            resolve(Some(&t), env(&[])).unwrap().auth,
            Auth::ProgrammaticAccessToken("pat-1".into())
        );
    }

    #[test]
    fn connections_toml_replaces_the_config_toml_section() {
        let dir = std::env::temp_dir().join(format!("estimate-conn-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            "default_connection_name = \"prod\"\n[connections.old]\naccount = \"x-y\"\n",
        )
        .unwrap();
        let only_config = load(&dir).unwrap();
        assert_eq!(only_config.names(), vec!["old"]);
        std::fs::write(
            dir.join("connections.toml"),
            "[prod]\naccount = \"a-b\"\n[dev]\naccount = \"c-d\"\n",
        )
        .unwrap();
        let both = load(&dir).unwrap();
        assert_eq!(both.names(), vec!["dev", "prod"]);
        assert_eq!(default_name(&both, env(&[])), Some("prod".into()));
        assert_eq!(
            default_name(&both, env(&[("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "dev")])),
            Some("dev".into())
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_broken_line_is_located_without_echoing_its_secret() {
        let dir = std::env::temp_dir().join(format!("estimate-secret-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (file, text) in [
            (
                "connections.toml",
                "[default]\naccount = \"a-b\"\ntoken = \"FAKEPAT-0123456789abcdef\n",
            ),
            (
                "connections.toml",
                "[prod]\naccount = \"a-b\"\n[legacy]\npassword = \"FAKEPASSWORD-1\"\npassword = \"FAKEPASSWORD-2\"\n",
            ),
        ] {
            std::fs::write(dir.join(file), text).unwrap();
            let error = load(&dir).unwrap_err();
            assert!(!error.contains("FAKE"), "{error}");
            assert!(error.contains("line "), "{error}");
        }
        std::fs::remove_file(dir.join("connections.toml")).unwrap();
        std::fs::write(
            dir.join("config.toml"),
            "[connections.prod]\naccount = FAKESECRET-unquoted\n",
        )
        .unwrap();
        let error = load(&dir).unwrap_err();
        assert!(!error.contains("FAKE"), "{error}");
        assert!(error.contains("line 2"), "{error}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_private_endpoint_host_comes_from_the_connection() {
        let t = table(
            r#"account = "a-b"
               host = "a-b.privatelink.snowflakecomputing.com"
               role = "R"
               warehouse = "W"
               authenticator = "externalbrowser""#,
        );
        assert_eq!(
            resolve(Some(&t), env(&[])).unwrap().host.as_deref(),
            Some("a-b.privatelink.snowflakecomputing.com")
        );
    }
}
