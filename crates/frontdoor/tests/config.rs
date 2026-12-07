use superheavy_frontdoor::config::{self, Config};

const SNOWFLAKE: &str = "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\naudit_log = \"audit.jsonl\"\n";

const CLIENTS: &str = "[clients]\nallow = []\n";

const COPY: &str = "[copy]\nsource = \"ACME\"\nstore = \"copy\"\nwork_dir = \"worker\"\n";

const TLS: &str = "[tls]\ncertificate = \"server.pem\"\nprivate_key = \"server.key\"\n";

fn load(text: &str) -> Result<Config, String> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("superheavy.toml");
    std::fs::write(&path, text).unwrap();
    Config::load(&path).map_err(|e| e.to_string())
}

#[test]
fn bypass_is_off_and_telemetry_on_unless_the_file_says_otherwise() {
    let config = load(&format!("{SNOWFLAKE}{CLIENTS}")).unwrap();
    assert!(!config.bypass);
    assert!(config.telemetry);
    let config = load(&format!(
        "bypass = true\ntelemetry = false\n{SNOWFLAKE}{CLIENTS}"
    ))
    .unwrap();
    assert!(config.bypass);
    assert!(!config.telemetry);
    assert!(load(&format!("bypass = \"yes\"\n{SNOWFLAKE}{CLIENTS}")).is_err());
}

#[test]
fn a_postgres_listener_alone_needs_no_snowflake_keys() {
    let config = load(&format!("{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\n")).unwrap();
    assert!(config.serve.is_none());
    let pgwire = config.pgwire.unwrap();
    assert_eq!(pgwire.listen.port(), 5433);
    assert_eq!(pgwire.max_connections, 100);
    assert_eq!(pgwire.authentication_timeout_seconds, 60);
    assert!(pgwire.tls.is_none());
}

#[test]
fn every_configuration_mistake_is_refused_with_its_reason() {
    for (text, reason) in [
        (String::new(), "nothing to run"),
        (COPY.to_owned(), "nothing to run"),
        (
            format!("listen = \"127.0.0.1:0\"\naudit_log = \"a\"\n{CLIENTS}"),
            "listen needs snowflake",
        ),
        (
            format!(
                "listen = \"127.0.0.1:0\"\nsnowflake = \"https://acme.snowflakecomputing.com\"\n{CLIENTS}"
            ),
            "listen needs audit_log",
        ),
        (SNOWFLAKE.to_owned(), "listen needs [clients]"),
        (
            "[pgwire]\nlisten = \"127.0.0.1:5433\"\n".to_owned(),
            "[pgwire] needs [copy]",
        ),
        (
            format!("audit_log = \"a\"\n{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\n"),
            "audit_log applies to the Snowflake server",
        ),
        (
            format!(
                "{COPY}[ui]\nlisten = \"127.0.0.1:0\"\n[pgwire]\nlisten = \"127.0.0.1:5433\"\n"
            ),
            "[ui] applies to the Snowflake server",
        ),
        (
            format!(
                "{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\nmax_connections = 4\n\
                 [pgwire.tenancy]\nclaim = \"t\"\ncolumn = \"T\"\nalgorithm = \"HS256\"\nkey = \"k\"\n\
                 max_connections_per_tenant = 4\n"
            ),
            "must be below max_connections",
        ),
        (
            format!("{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\nport = 1\n"),
            "unknown field",
        ),
        (
            format!("{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\nmax_connections = 0\n"),
            "max_connections must be between 1 and",
        ),
        (
            format!(
                "{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\nmax_connections = 9223372036854775807\n"
            ),
            "max_connections must be between 1 and",
        ),
    ] {
        let error = load(&text)
            .err()
            .unwrap_or_else(|| panic!("accepted:\n{text}"));
        assert!(error.contains(reason), "{reason}: {error}");
    }
}

#[test]
fn the_postgres_listener_inherits_the_top_level_tls_unless_it_names_its_own() {
    let config = load(&format!(
        "{SNOWFLAKE}{CLIENTS}{TLS}{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\n"
    ))
    .unwrap();
    let inherited = config.pgwire.unwrap().tls.unwrap();
    let Some(config::Tls::Files(top)) = config.tls else {
        panic!("certificate files in [tls]");
    };
    assert_eq!(inherited.certificate, top.certificate);
    assert!(inherited.certificate.ends_with("server.pem"));

    let config = load(&format!(
        "{TLS}{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\n[pgwire.tls]\ncertificate = \"pg.pem\"\nprivate_key = \"pg.key\"\n"
    ))
    .unwrap();
    let own = config.pgwire.unwrap().tls.unwrap();
    assert!(own.certificate.ends_with("pg.pem") && own.certificate.is_absolute());
    assert!(own.private_key.ends_with("pg.key"));
}

#[test]
fn an_acme_certificate_serves_only_snowflake_drivers() {
    const ACME: &str = "[tls]\nacme = [\"superheavy.example.com\"]\n";
    let config = load(&format!(
        "{SNOWFLAKE}{CLIENTS}{ACME}{COPY}[pgwire]\nlisten = \"127.0.0.1:5433\"\n"
    ))
    .unwrap();
    assert!(matches!(config.tls, Some(config::Tls::Acme(_))));
    assert!(config.pgwire.unwrap().tls.is_none());

    let error = load(&format!(
        "{SNOWFLAKE}{CLIENTS}{ACME}{COPY}[pgwire]\nlisten = \"0.0.0.0:5433\"\n"
    ))
    .err()
    .unwrap();
    assert!(error.contains("needs [pgwire.tls]"), "{error}");

    let config = load(&format!(
        "{SNOWFLAKE}{CLIENTS}{ACME}{COPY}[pgwire]\nlisten = \"0.0.0.0:5433\"\n\
         [pgwire.tls]\ncertificate = \"pg.pem\"\nprivate_key = \"pg.key\"\n"
    ))
    .unwrap();
    assert!(
        config
            .pgwire
            .unwrap()
            .tls
            .unwrap()
            .certificate
            .ends_with("pg.pem")
    );
}

const SYNC: &str = "[sync]\ndatabases = [\"SALES\"]\nmax_usd_per_day = 5.0\ncredit_price = 3.0\naccount = \"acme\"\nuser = \"SYNC\"\nrole = \"SYNC\"\nwarehouse = \"WH\"\ndatabase = \"SUPERHEAVY\"\nschema = \"SYNC\"\n";

#[test]
fn a_sync_section_alone_needs_only_the_copy() {
    let config = load(&format!("{COPY}{SYNC}private_key_path = \"keys/k.p8\"\n")).unwrap();
    assert!(config.serve.is_none() && config.pgwire.is_none());
    let sync = config.sync.unwrap();
    assert_eq!(sync.databases, ["SALES"]);
    assert!(sync.schemas.is_empty() && sync.include.is_empty() && sync.exclude.is_empty());
    assert!(!sync.protected);
    assert_eq!((sync.max_usd_per_day, sync.credit_price), (5.0, 3.0));
    let key = sync.private_key_path.unwrap();
    assert!(key.is_absolute() && key.ends_with("keys/k.p8"), "{key:?}");
    assert!(sync.storage_integration.is_none() && sync.policy_role.is_none());
}

#[test]
fn every_sync_mistake_is_refused_with_its_reason() {
    for (text, reason) in [
        (SYNC.to_owned(), "[sync] needs [copy]"),
        (
            format!("{COPY}{}", SYNC.replace("databases = [\"SALES\"]\n", "")),
            "[sync] needs databases or schemas",
        ),
        (
            format!(
                "{COPY}{}",
                SYNC.replace("max_usd_per_day = 5.0", "max_usd_per_day = -1.0")
            ),
            "[sync] max_usd_per_day must be a positive number",
        ),
        (
            format!(
                "{COPY}{}",
                SYNC.replace("credit_price = 3.0", "credit_price = nan")
            ),
            "[sync] credit_price must be a positive number",
        ),
        (
            format!("{COPY}{}", SYNC.replace("credit_price = 3.0\n", "")),
            "missing field `credit_price`",
        ),
        (
            format!("{COPY}{}", SYNC.replace("schema = \"SYNC\"\n", "")),
            "missing field `schema`",
        ),
        (
            format!(
                "{COPY}{}",
                SYNC.replace("warehouse = \"WH\"", "warehouse = \" \"")
            ),
            "[sync] warehouse is empty",
        ),
        (
            format!("{COPY}{SYNC}storage_integration = \"S3_INT\"\n"),
            "storage_integration needs an s3:// store",
        ),
        (
            format!("{COPY}{SYNC}plan = \"superheavy-plan.json\"\n"),
            "unknown field `plan`",
        ),
    ] {
        let error = load(&text).unwrap_err();
        assert!(error.contains(reason), "{reason}: {error}");
    }
}
