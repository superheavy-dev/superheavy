use std::cell::RefCell;
use std::collections::HashMap;

use super::*;

struct Fixture {
    _dir: tempfile::TempDir,
    vars: RefCell<HashMap<String, String>>,
}

impl Fixture {
    fn new() -> Fixture {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut vars = HashMap::new();
        vars.insert("HOME".to_string(), dir.path().display().to_string());
        Fixture {
            _dir: dir,
            vars: RefCell::new(vars),
        }
    }

    fn set(&self, name: &str, value: &str) {
        self.vars
            .borrow_mut()
            .insert(name.to_string(), value.to_string());
    }

    fn env(&self) -> impl Fn(&str) -> Option<String> + '_ {
        |name| self.vars.borrow().get(name).cloned()
    }

    fn settings(&self) -> PathBuf {
        settings_directory(&self.env())
            .expect("a directory")
            .join(SETTINGS_FILE)
    }

    fn start(&self) -> (Telemetry, String) {
        let mut stderr = Vec::new();
        let telemetry = Telemetry::start_in(Product::Estimate, None, &self.env(), &mut stderr);
        (telemetry, String::from_utf8(stderr).expect("utf-8"))
    }

    fn run(&self, action: &str) -> (ExitCode, String) {
        let mut out = Vec::new();
        let code = command_in(&[action.to_string()], &self.env(), &mut out);
        (code, String::from_utf8(out).expect("utf-8"))
    }
}

fn command_event() -> Event {
    Event::Command(Command {
        command: "estimate",
        flags: vec!["days".into(), "json".into()],
        days: Some(30),
        duration_ms: 1234,
        exit: Exit::Ok,
        error_kind: None,
    })
}

#[test]
fn the_first_run_prints_the_notice_stores_an_id_and_records_nothing() {
    let fixture = Fixture::new();
    let (mut first, stderr) = fixture.start();
    assert!(stderr.contains("Nothing is sent from this run"), "{stderr}");
    assert!(stderr.contains("superheavy telemetry disable"));
    assert!(stderr.contains(DOCS));
    first.record(command_event());
    assert!(first.events.is_empty());
    assert!(matches!(first.mode, Mode::Notice));

    let settings = std::fs::read_to_string(fixture.settings()).expect("settings written");
    assert!(settings.contains("notice_shown = true"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(fixture.settings())
            .expect("metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    let (mut second, stderr) = fixture.start();
    assert_eq!(stderr, "");
    second.record(command_event());
    assert_eq!(second.events.len(), 1);
    let Mode::On(sender) = &second.mode else {
        panic!("telemetry is on after the notice");
    };
    assert!(settings.contains(&sender.install_id));
}

#[test]
fn every_opt_out_in_the_environment_turns_it_off_without_touching_the_settings_file() {
    for (name, value, reason) in [
        ("SUPERHEAVY_TELEMETRY", "off", Reason::Variable),
        ("SUPERHEAVY_TELEMETRY", "0", Reason::Variable),
        ("SUPERHEAVY_TELEMETRY", "FALSE", Reason::Variable),
        ("DO_NOT_TRACK", "1", Reason::DoNotTrack),
        ("DO_NOT_TRACK", "true", Reason::DoNotTrack),
        ("DO_NOT_TRACK", "off", Reason::DoNotTrack),
        ("DO_NOT_TRACK", "no", Reason::DoNotTrack),
        ("CI", "0", Reason::Ci),
        ("CI", "false", Reason::Ci),
        ("CI", "true", Reason::Ci),
        ("GITHUB_ACTIONS", "true", Reason::Ci),
        ("BUILDKITE", "true", Reason::Ci),
    ] {
        let fixture = Fixture::new();
        fixture.set(name, value);
        assert_eq!(
            status(&fixture.env()),
            Status { on: false, reason },
            "{name}={value}"
        );
        let (mut telemetry, stderr) = fixture.start();
        telemetry.record(command_event());
        assert!(matches!(telemetry.mode, Mode::Off), "{name}={value}");
        assert!(telemetry.events.is_empty());
        assert_eq!(stderr, "", "{name}={value} printed the notice");
        assert!(
            !fixture.settings().exists(),
            "{name}={value} wrote the settings file"
        );
    }
}

#[test]
fn values_that_do_not_opt_out_leave_it_on() {
    for (name, value) in [
        ("DO_NOT_TRACK", "0"),
        ("DO_NOT_TRACK", "FALSE"),
        ("DO_NOT_TRACK", ""),
        ("CI", ""),
        ("SUPERHEAVY_TELEMETRY", "on"),
    ] {
        let fixture = Fixture::new();
        fixture.set(name, value);
        assert!(status(&fixture.env()).on, "{name}={value}");
    }
}

#[test]
fn disable_and_enable_change_the_settings_file() {
    let fixture = Fixture::new();
    let (code, out) = fixture.run("disable");
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(
        out.starts_with("Telemetry is off (enabled = false"),
        "{out}"
    );
    let (telemetry, stderr) = fixture.start();
    assert!(matches!(telemetry.mode, Mode::Off));
    assert_eq!(stderr, "", "a disabled install still printed the notice");

    let (_, out) = fixture.run("enable");
    assert!(out.starts_with("Telemetry is on (enabled = true"), "{out}");
    assert!(out.contains("Install id: "));
    let (telemetry, stderr) = fixture.start();
    assert!(matches!(telemetry.mode, Mode::On(_)));
    assert_eq!(stderr, "", "enable counts as having read the notice");

    fixture.set("DO_NOT_TRACK", "1");
    let (_, out) = fixture.run("status");
    assert!(
        out.starts_with("Telemetry is off (DO_NOT_TRACK is set)"),
        "{out}"
    );
}

/// Stderr that runs `telemetry disable` the moment the notice is written to it.
struct DisablesWhenWritten<'a>(&'a Fixture);

impl Write for DisablesWhenWritten<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.run("disable");
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_disable_while_the_first_run_prints_the_notice_is_kept() {
    let fixture = Fixture::new();
    let _ = Telemetry::start_in(
        Product::Estimate,
        None,
        &fixture.env(),
        &mut DisablesWhenWritten(&fixture),
    );
    assert!(!status(&fixture.env()).on);
    let (telemetry, stderr) = fixture.start();
    assert!(matches!(telemetry.mode, Mode::Off));
    assert_eq!(stderr, "");
}

#[test]
fn a_disable_after_start_stops_what_is_still_to_be_sent() {
    let fixture = Fixture::new();
    fixture.start();
    let (telemetry, _) = fixture.start();
    let (_, body) = telemetry
        .outgoing(&fixture.env(), &[command_event()])
        .expect("a batch");
    assert_eq!(
        deliverable(&fixture.env(), None, body.as_bytes()),
        Some((fixture.settings().with_file_name(SENT_FILE), body.clone()))
    );
    let spaced = format!(" {body}\n");
    assert_eq!(
        deliverable(&fixture.env(), None, spaced.as_bytes()).map(|(_, sent)| sent),
        Some(body.clone())
    );
    let doubled = format!("{{\"install_id\":\"/home/someone/secret\",{}", &body[1..]);
    assert_eq!(deliverable(&fixture.env(), None, doubled.as_bytes()), None);
    let nested = body.replacen("\"event\":", "\"event\":\"command\",\"event\":", 1);
    assert_ne!(nested, body);
    assert_eq!(deliverable(&fixture.env(), None, nested.as_bytes()), None);
    let fixture_batch = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../collector/test/fixtures/accepted.json"),
    )
    .expect("accepted fixture");
    for literal in [
        "0.9999999999999999",
        "1.0000000000000002",
        "5e-324",
        "12345.678901234567",
    ] {
        let exact = fixture_batch.replace(
            "\"savings_high_pct\": 33.3",
            &format!("\"savings_high_pct\": {literal}"),
        );
        assert_ne!(exact, fixture_batch);
        let sent = deliverable(&fixture.env(), None, exact.as_bytes()).map(|(_, sent)| sent);
        assert!(
            sent.as_deref()
                .is_some_and(|s| s.contains(&format!("\"savings_high_pct\":{literal},"))),
            "{literal} changed on the wire: {sent:?}"
        );
    }
    assert_eq!(
        deliverable(&fixture.env(), None, b"{\"sql\":\"select 1\"}"),
        None
    );
    fixture.set("DO_NOT_TRACK", "1");
    assert_eq!(deliverable(&fixture.env(), None, body.as_bytes()), None);
    fixture.vars.borrow_mut().remove("DO_NOT_TRACK");
    fixture.run("disable");
    assert_eq!(deliverable(&fixture.env(), None, body.as_bytes()), None);
}

#[test]
fn every_error_kind_the_code_can_name_matches_the_schema_and_nothing_else_does() {
    let spec = &schema()["events"]["command"]["fields"]["error_kind"];
    let kinds = names::IO_KINDS.iter().map(|k| format!("io_{k}")).chain(
        [
            "other",
            "key",
            "http_timeout",
            "http_status:404",
            "response:503",
            "response:other",
            "statement:002003",
            "statement:other",
            "source:not_a_table",
            "io_other",
        ]
        .map(str::to_string),
    );
    for kind in kinds {
        assert_eq!(check(spec, &Value::from(kind.as_str())), Ok(()), "{kind}");
    }
    for kind in [
        "statement:private_account",
        "source:private",
        "io_private_table",
        "response:private",
        "response:0",
        "http_status:4040",
    ] {
        assert!(check(spec, &Value::from(kind)).is_err(), "{kind}");
    }
    let error = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    assert_eq!(error_kind(&error), "io_permission_denied");
}

#[test]
fn a_response_without_an_http_status_is_sent_with_its_batch() {
    for (status, kind) in [
        (0, "response:other"),
        (99, "response:other"),
        (1000, "response:other"),
        (200, "response:200"),
        (503, "response:503"),
    ] {
        let error = superheavy_snowflake::Error::Response {
            status,
            body: "/Users/someone/private".into(),
        };
        assert_eq!(error_kind(&error), kind);
        let event = Event::Command(Command {
            error_kind: Some(error_kind(&error)),
            exit: Exit::Failed,
            ..match command_event() {
                Event::Command(command) => command,
                _ => unreachable!("a command event"),
            }
        });
        assert!(matches_schema(&event), "{kind}");
        assert!(
            telemetry().batch(&sender(), &[event]).is_some(),
            "{kind} drops its batch"
        );
    }
}

#[test]
fn numbers_are_checked_the_same_way_as_the_collector_reads_them() {
    let integer = serde_json::json!({ "type": "integer" });
    for (value, ok) in [
        ("5", true),
        ("5.0", true),
        ("9007199254740991", true),
        ("9007199254740992", false),
        ("9007199254740993", false),
        ("5.5", false),
        ("-1", false),
    ] {
        let value: Value = serde_json::from_str(value).expect("json");
        assert_eq!(check(&integer, &value).is_ok(), ok, "{value}");
    }
    let one = serde_json::json!({ "const": 1, "type": "integer" });
    assert_eq!(check(&one, &serde_json::json!(1.0)), Ok(()));
    assert!(check(&one, &serde_json::json!(2)).is_err());
}

#[test]
fn an_install_id_that_is_not_a_uuid_v4_is_replaced() {
    for id in [
        "00000000-0000-4000-0000-000000000000",
        "9b2f7c1e-3d4a-1b5c-8d6e-7f8091a2b3c4",
    ] {
        assert_eq!(valid_id(&Some(id.into())), None, "{id}");
    }
    let id = "9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4";
    assert_eq!(valid_id(&Some(id.into())).as_deref(), Some(id));
}

#[cfg(unix)]
#[test]
fn status_with_an_opt_out_in_the_environment_never_opens_the_settings_file() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.settings().parent().expect("parent")).expect("dir");
    let made = std::process::Command::new("mkfifo")
        .arg(fixture.settings())
        .status()
        .expect("mkfifo");
    assert!(made.success());
    fixture.set("DO_NOT_TRACK", "1");
    let env: HashMap<String, String> = fixture.vars.borrow().clone();
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut out = Vec::new();
        command_in(
            &["status".to_string()],
            &|name| env.get(name).cloned(),
            &mut out,
        );
        let _ = done.send(String::from_utf8(out).expect("utf-8"));
    });
    let out = finished
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("status returns without opening the settings file");
    assert!(
        out.starts_with("Telemetry is off (DO_NOT_TRACK is set)"),
        "{out}"
    );
    assert!(!out.contains("Install id"), "{out}");
}

#[test]
fn a_settings_file_that_cannot_be_read_turns_it_off() {
    let fixture = Fixture::new();
    std::fs::create_dir_all(fixture.settings().parent().expect("parent")).expect("dir");
    std::fs::write(fixture.settings(), "enabled = \"no\"\n").expect("write");
    assert!(!status(&fixture.env()).on);
    let (telemetry, _) = fixture.start();
    assert!(matches!(telemetry.mode, Mode::Off));
}

#[test]
fn without_a_home_directory_it_is_off() {
    let env = |_: &str| None;
    assert_eq!(
        status(&env),
        Status {
            on: false,
            reason: Reason::NoSettingsDirectory
        }
    );
}

#[test]
fn the_debug_variable_prints_instead_of_sending() {
    let fixture = Fixture::new();
    fixture.start();
    fixture.set("SUPERHEAVY_TELEMETRY_DEBUG", "1");
    let (telemetry, _) = fixture.start();
    let Mode::On(sender) = &telemetry.mode else {
        panic!("on");
    };
    assert!(sender.debug);
}

fn samples() -> Vec<Event> {
    let map = |pairs: &[(&str, u64)]| -> BTreeMap<String, u64> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    };
    vec![
        command_event(),
        Event::Command(Command {
            command: "sync_plan",
            flags: vec!["include".into()],
            days: None,
            duration_ms: 5,
            exit: Exit::Failed,
            error_kind: Some("statement:002003".into()),
        }),
        Event::Estimate(Estimate {
            auth: "key_pair",
            stage_ms: [("connect", 10), ("replay", 20)].into_iter().collect(),
            queries: 100,
            read_families: 10,
            tables: 4,
            warehouses: 2,
            share_pct: [("served", 61.5), ("construct", 38.5)]
                .into_iter()
                .collect(),
            constructs: map(&[("function other", 3), ("window function", 2)]),
            hot_set_bytes: 1 << 30,
            spend_usd_per_month: 12_000.5,
            net_low_usd_per_month: 1_500.25,
            net_high_usd_per_month: 4_000.0,
            savings_low_pct: 12.5,
            savings_high_pct: 33.3,
            credit_price_usd: 3.0,
            credit_price_assumed: true,
            commitment: false,
            snowflake_cloud: "aws".into(),
            snowflake_region: "aws_us_east_1".into(),
        }),
        Event::SyncPlan(SyncPlan {
            days: 7,
            tables_listed: 10,
            tables_selected: 3,
            tables_not_selected: 5,
            tables_blocked: 2,
            block_reasons: map(&[("policy_protected", 1), ("unsupported_type:geography", 1)]),
            families: 8,
            family_outcomes: map(&[("picked", 3), ("below_ratio", 5)]),
            incomplete_sibling_census: false,
        }),
        Event::SyncApprove(SyncApprove { tables: 3 }),
        Event::SyncHeartbeat(SyncHeartbeat {
            reason: Beat::Daily,
            uptime_s: 86_400,
            tables: 3,
        }),
        Event::FrontDoorStatements(FrontDoorStatements {
            period_s: 86_400,
            served: 900,
            live: 100,
            fallbacks: [
                ("not_allowlisted:fn:FLOOR", 40),
                ("bind_var", 30),
                ("udf", 20),
                ("parse_error", 10),
            ]
            .into_iter()
            .collect(),
        }),
    ]
}

fn sender() -> Sender {
    Sender {
        install_id: uuid::Uuid::new_v4().hyphenated().to_string(),
        session_id: uuid::Uuid::new_v4().hyphenated().to_string(),
        endpoint: ENDPOINT.into(),
        debug: false,
        tty: false,
        agent: "none",
        root: None,
    }
}

fn telemetry() -> Telemetry {
    Telemetry {
        product: Product::Estimate,
        mode: Mode::Off,
        started: Instant::now(),
        events: Vec::new(),
    }
}

#[test]
fn every_event_the_code_builds_matches_the_schema() {
    let body = telemetry()
        .batch(&sender(), &samples())
        .expect("the samples match the schema");
    let batch: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(
        batch["events"].as_array().map(Vec::len),
        Some(samples().len())
    );
}

#[test]
fn every_field_in_the_schema_is_one_the_code_can_send() {
    let batch: Value =
        serde_json::from_str(&telemetry().batch(&sender(), &samples()).expect("valid"))
            .expect("json");
    for (name, spec) in schema()["events"].as_object().expect("events") {
        let sent: std::collections::BTreeSet<&str> = batch["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter(|e| e["event"] == name.as_str())
            .flat_map(|e| e.as_object().expect("object").keys().map(String::as_str))
            .collect();
        for field in spec["fields"].as_object().expect("fields").keys() {
            assert!(
                sent.contains(field.as_str()),
                "{name}.{field} is never built"
            );
        }
    }
    let flags: Vec<&str> = schema()["events"]["command"]["fields"]["flags"]["list"]
        .as_array()
        .expect("flags")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(flags, FLAGS);
}

#[test]
fn a_batch_with_an_undeclared_field_or_value_is_rejected() {
    let body = telemetry()
        .batch(&sender(), &[command_event()])
        .expect("valid");
    let good: Value = serde_json::from_str(&body).expect("json");
    type Mutation = Box<dyn Fn(&mut Value)>;
    let mutations: Vec<(&str, Mutation)> = vec![
        (
            "extra envelope field",
            Box::new(|b| b["hostname"] = "db1".into()),
        ),
        (
            "extra event field",
            Box::new(|b| b["events"][0]["sql"] = "select 1".into()),
        ),
        (
            "unknown event",
            Box::new(|b| b["events"][0]["event"] = "query".into()),
        ),
        (
            "enum value",
            Box::new(|b| b["events"][0]["command"] = "drop".into()),
        ),
        (
            "flag name",
            Box::new(|b| b["events"][0]["flags"][0] = "password".into()),
        ),
        (
            "error text",
            Box::new(|b| {
                b["events"][0]["error_kind"] =
                    "Snowflake error 002003: Table 'SECRET' does not exist".into()
            }),
        ),
        (
            "missing field",
            Box::new(|b| {
                b["events"][0]
                    .as_object_mut()
                    .expect("object")
                    .remove("exit");
            }),
        ),
        (
            "string as number",
            Box::new(|b| b["events"][0]["duration_ms"] = "12".into()),
        ),
        (
            "negative count",
            Box::new(|b| b["events"][0]["duration_ms"] = (-1).into()),
        ),
        (
            "install id",
            Box::new(|b| b["install_id"] = "user@example.com".into()),
        ),
        (
            "install id that is not an RFC 4122 UUID v4",
            Box::new(|b| b["install_id"] = "00000000-0000-4000-0000-000000000000".into()),
        ),
        ("schema version", Box::new(|b| b["schema"] = 2.into())),
        (
            "no events",
            Box::new(|b| b["events"] = serde_json::json!([])),
        ),
    ];
    assert_eq!(validate(&good), Ok(()));
    for (what, mutate) in mutations {
        let mut bad = good.clone();
        mutate(&mut bad);
        assert!(validate(&bad).is_err(), "{what} was accepted");
    }
}

#[test]
fn an_event_that_does_not_match_the_schema_is_never_sent() {
    let leaky = Event::Estimate(Estimate {
        auth: "key_pair",
        snowflake_cloud: "aws".into(),
        snowflake_region: "aws_us_east_1".into(),
        constructs: [("function MY_SECRET_UDF(\"ORDERS\")".to_string(), 1)]
            .into_iter()
            .collect(),
        ..Default::default()
    });
    assert_eq!(telemetry().batch(&sender(), &[leaky]), None);
}

#[test]
fn names_outside_the_fixed_lists_are_sent_as_other() {
    assert_eq!(construct("function SUM"), "function SUM");
    assert_eq!(construct("function datediff"), "function DATEDIFF");
    assert_eq!(construct("function ACME_REVENUE_UDF"), "function other");
    assert_eq!(construct("window function"), "window function");
    assert_eq!(construct("x'secret'"), "other");
    assert_eq!(source_type("GEOGRAPHY"), "geography");
    assert_eq!(source_type("VECTOR(FLOAT, 3)"), "vector");
    assert_eq!(source_type("ACME_TYPE"), "other");
    assert_eq!(object_kind("VIEW"), "view");
    assert_eq!(object_kind("MATERIALIZED_VIEW"), "materialized_view");
    assert_eq!(object_kind("acme orders"), "other");
    assert_eq!(
        region("AWS_US_EAST_1"),
        ("aws".into(), "aws_us_east_1".into())
    );
    assert_eq!(
        region("PUBLIC.AZURE_WESTEUROPE"),
        ("azure".into(), "azure_westeurope".into())
    );
    assert_eq!(region("acme-org.secret"), ("other".into(), "other".into()));
    assert_eq!(
        region("AWS_PRIVATE_ACCOUNT"),
        ("aws".into(), "other".into())
    );
    assert_eq!(construct("PRIVATE_TABLE_NAME"), "other");
}

#[test]
fn the_fixed_lists_are_the_schema_lists() {
    let schema = schema();
    let listed = |spec: &Value| -> std::collections::BTreeSet<String> {
        spec.as_array()
            .expect("a list")
            .iter()
            .map(|v| v.as_str().expect("text").to_string())
            .collect()
    };
    let estimate = &schema["events"]["estimate"]["fields"];
    let constructs = names::KINDS
        .iter()
        .map(|k| k.to_string())
        .chain(names::FUNCTIONS.iter().map(|f| format!("function {f}")))
        .chain(["function other".into(), "other".into()])
        .collect();
    assert_eq!(listed(&estimate["constructs"]["map"]["enum"]), constructs);
    let regions = names::REGIONS
        .iter()
        .map(|r| r.to_string())
        .chain(["other".into()])
        .collect();
    assert_eq!(listed(&estimate["snowflake_region"]["enum"]), regions);
    let reasons = [
        "case_collision",
        "collation",
        "excluded",
        "policy_protected",
        "policy_unreadable",
        "precision",
        "unlisted",
        "unsupported_type:other",
        "unsupported_object:other",
    ]
    .into_iter()
    .map(str::to_string)
    .chain(
        names::TYPES
            .iter()
            .map(|t| format!("unsupported_type:{}", names::label(t))),
    )
    .chain(
        names::OBJECT_KINDS
            .iter()
            .map(|o| format!("unsupported_object:{}", names::label(o))),
    )
    .collect();
    assert_eq!(
        listed(&schema["events"]["sync_plan"]["fields"]["block_reasons"]["map"]["enum"]),
        reasons
    );
    assert_eq!(
        &listed(&schema["events"]["front_door_statements"]["fields"]["fallbacks"]["map"]["enum"]),
        names::fallback_keys()
    );
}

#[test]
fn every_construct_the_allowlist_check_names_is_in_the_list() {
    let source = include_str!("../../snowflake/src/constructs.rs");
    let source = &source[..source.find("#[cfg(test)]").expect("tests")];
    let literal = regex_lite::Regex::new(r#"(?:flag\(|vec!\[)"([^"]+)""#).expect("regex");
    let named: Vec<&str> = literal
        .captures_iter(source)
        .map(|c| c.get(1).expect("name").as_str())
        .collect();
    assert!(named.len() > 30, "{named:?}");
    for name in named {
        assert_eq!(construct(name), name, "{name} is sent as other");
    }
}

#[test]
fn error_kinds_carry_no_message() {
    let statement = superheavy_snowflake::Error::Statement {
        code: "002003".into(),
        sql_state: "42S02".into(),
        message: "Table 'ACME.SECRET.ORDERS' does not exist".into(),
    };
    assert_eq!(error_kind(&statement), "statement:002003");
    let io = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "/home/alice/key.p8");
    assert_eq!(error_kind(&io), "io_permission_denied");
    let text: Box<dyn std::error::Error> = "no connection named acme_prod".into();
    assert_eq!(error_kind(text.as_ref()), "other");
}

#[test]
fn a_large_batch_drops_events_until_it_fits() {
    let events: Vec<Event> = std::iter::repeat_n(samples()[2].clone(), 200).collect();
    let body = telemetry().batch(&sender(), &events).expect("fits");
    assert!(body.len() <= 16_384);
}

#[test]
fn the_client_and_the_collector_agree_on_the_shared_fixtures() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../collector/test/fixtures");
    let read = |path: &Path| -> Value {
        serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).expect("json")
    };
    assert_eq!(validate(&read(&fixtures.join("accepted.json"))), Ok(()));
    let mut accepted = 0;
    for entry in std::fs::read_dir(fixtures.join("accepted")).expect("accepted fixtures") {
        let path = entry.expect("entry").path();
        assert_eq!(
            validate(&read(&path)),
            Ok(()),
            "{} was rejected",
            path.display()
        );
        accepted += 1;
    }
    assert!(accepted >= 3);
    let mut rejected = 0;
    for entry in std::fs::read_dir(fixtures.join("rejected")).expect("rejected fixtures") {
        let path = entry.expect("entry").path();
        assert!(
            validate(&read(&path)).is_err(),
            "{} was accepted",
            path.display()
        );
        rejected += 1;
    }
    assert!(rejected > 10);
}

#[test]
fn telemetry_md_lists_every_field_under_its_event() {
    let doc =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../TELEMETRY.md"))
            .expect("TELEMETRY.md");
    let section = |heading: &str| -> String {
        let start = doc
            .find(heading)
            .unwrap_or_else(|| panic!("TELEMETRY.md has no {heading}"));
        let rest = &doc[start + heading.len()..];
        rest[..rest.find("\n#").unwrap_or(rest.len())].to_string()
    };
    let envelope = section("### Every batch");
    for field in schema()["envelope"].as_object().expect("envelope").keys() {
        assert!(envelope.contains(&format!("| `{field}` |")), "{field}");
    }
    for (name, spec) in schema()["events"].as_object().expect("events") {
        let text = section(&format!("### `{name}`"));
        for field in spec["fields"].as_object().expect("fields").keys() {
            assert!(
                text.contains(&format!("| `{field}` |")),
                "TELEMETRY.md does not list {name}.{field}"
            );
        }
    }
    let never = section("## Never sent");
    for item in schema()["never_sent"].as_array().expect("never_sent") {
        assert!(never.contains(item.as_str().expect("text")), "{item}");
    }
}

fn start_in_root(fixture: &Fixture, root: &Path) -> (Telemetry, String) {
    let mut stderr = Vec::new();
    let telemetry = Telemetry::start_in(Product::Sync, Some(root), &fixture.env(), &mut stderr);
    (telemetry, String::from_utf8(stderr).expect("utf-8"))
}

fn heartbeat() -> Event {
    Event::SyncHeartbeat(SyncHeartbeat {
        reason: Beat::Daily,
        uptime_s: 86_400,
        tables: 2,
    })
}

#[test]
fn a_running_process_sends_nothing_more_once_telemetry_is_turned_off() {
    let fixture = Fixture::new();
    fixture.start();
    let (telemetry, _) = fixture.start();
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_some());
    fixture.run("disable");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_none());
    fixture.run("enable");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_some());
    fixture.set("DO_NOT_TRACK", "1");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_none());
    fixture.vars.borrow_mut().remove("DO_NOT_TRACK");
    std::fs::write(fixture.settings(), "enabled = \"no\"\n").expect("write");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_none());
}

#[test]
fn a_root_without_a_home_directory_keeps_one_install_id() {
    let root = tempfile::tempdir().expect("root");
    let fixture = Fixture::new();
    fixture.vars.borrow_mut().remove("HOME");
    let (first, stderr) = start_in_root(&fixture, root.path());
    assert!(matches!(first.mode, Mode::Notice));
    assert!(stderr.contains("Nothing is sent from this run"), "{stderr}");
    let written = std::fs::read_to_string(root.path().join("telemetry.toml")).expect("root file");
    assert!(written.contains("notice_shown = true"), "{written}");

    let mut ids = Vec::new();
    for _ in 0..2 {
        let (telemetry, stderr) = start_in_root(&fixture, root.path());
        assert_eq!(stderr, "");
        let (sender, body) = telemetry
            .outgoing(&fixture.env(), &[heartbeat()])
            .expect("on in a root with the notice shown");
        assert!(written.contains(&sender.install_id), "{written}");
        assert_eq!(
            deliverable(&fixture.env(), Some(root.path()), body.as_bytes()),
            Some((root.path().join(SENT_FILE), body.clone()))
        );
        assert_eq!(deliverable(&fixture.env(), None, body.as_bytes()), None);
        ids.push(sender.install_id.clone());
    }
    assert_eq!(ids[0], ids[1]);

    fixture.set("HOME", fixture._dir.path().to_str().expect("utf-8"));
    let (telemetry, _) = start_in_root(&fixture, root.path());
    let Mode::On(sender) = &telemetry.mode else {
        panic!("on with a fresh home directory");
    };
    assert_eq!(sender.install_id, ids[0]);
    assert!(!fixture.settings().exists());

    std::fs::write(
        root.path().join("telemetry.toml"),
        written.replace("notice_shown", "enabled = false\nnotice_shown"),
    )
    .expect("write");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_none());
    let (telemetry, _) = start_in_root(&fixture, root.path());
    assert!(matches!(telemetry.mode, Mode::Off));
}

#[test]
fn a_new_root_reuses_the_install_id_of_a_user_who_saw_the_notice() {
    let fixture = Fixture::new();
    fixture.start();
    let user = read_settings(&fixture.settings()).expect("user settings");
    let root = tempfile::tempdir().expect("root");
    let (telemetry, stderr) = start_in_root(&fixture, root.path());
    assert_eq!(stderr, "");
    let Mode::On(sender) = &telemetry.mode else {
        panic!("on");
    };
    assert_eq!(Some(sender.install_id.clone()), user.install_id);
    let kept = read_settings(&root.path().join(SETTINGS_FILE)).expect("root settings");
    assert_eq!(kept.install_id, user.install_id);
    fixture.run("disable");
    assert!(telemetry.outgoing(&fixture.env(), &[heartbeat()]).is_none());
    let (telemetry, _) = start_in_root(&fixture, root.path());
    assert!(matches!(telemetry.mode, Mode::Off));
}

#[cfg(unix)]
#[test]
fn a_fifo_at_a_settings_path_turns_it_off_without_waiting() {
    let fifo = |path: &Path| {
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        let made = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .expect("mkfifo runs");
        assert!(made.success());
    };
    let within = |what: &'static str, check: Box<dyn FnOnce() -> bool + Send>| {
        let (done, wait) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(check()));
        let off = wait
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("{what} waited on the FIFO"));
        assert!(off, "{what}");
    };

    let home = tempfile::tempdir().expect("home");
    let settings = home.path().join(".config/superheavy").join(SETTINGS_FILE);
    fifo(&settings);
    let env = move |home: &Path| {
        let home = home.display().to_string();
        move |name: &str| (name == "HOME").then(|| home.clone())
    };
    let user = home.path().to_path_buf();
    within(
        "start",
        Box::new(move || {
            let telemetry =
                Telemetry::start_in(Product::Estimate, None, &env(&user), &mut Vec::new());
            matches!(telemetry.mode, Mode::Off)
        }),
    );
    let user = home.path().to_path_buf();
    within("status", Box::new(move || !status(&env(&user)).on));
    let user = home.path().to_path_buf();
    within(
        "telemetry status",
        Box::new(move || {
            let mut out = Vec::new();
            command_in(&["status".into()], &env(&user), &mut out);
            String::from_utf8_lossy(&out).contains("Telemetry is off")
        }),
    );
    std::fs::remove_file(&settings).expect("remove");
    std::fs::write(
        &settings,
        "install_id = \"9b2f7c1e-3d4a-4b5c-8d6e-7f8091a2b3c4\"\nnotice_shown = true\n",
    )
    .expect("settings");
    fifo(&settings.with_file_name(SENT_FILE));
    let user = home.path().to_path_buf();
    within(
        "telemetry show",
        Box::new(move || {
            command_in(&["show".into()], &env(&user), &mut Vec::new()) == ExitCode::SUCCESS
        }),
    );
    fifo(&settings.with_extension("toml.lock"));
    let user = home.path().to_path_buf();
    within(
        "telemetry disable",
        Box::new(move || {
            command_in(&["disable".into()], &env(&user), &mut Vec::new()) != ExitCode::SUCCESS
        }),
    );

    let root = tempfile::tempdir().expect("root");
    fifo(&root.path().join(SETTINGS_FILE));
    let fresh = tempfile::tempdir().expect("fresh home");
    let (user, root_path) = (fresh.path().to_path_buf(), root.path().to_path_buf());
    within(
        "start in a root",
        Box::new(move || {
            let telemetry = Telemetry::start_in(
                Product::Sync,
                Some(&root_path),
                &env(&user),
                &mut Vec::new(),
            );
            matches!(telemetry.mode, Mode::Off)
        }),
    );
}

fn holding(body: &[u8]) -> std::fs::File {
    let mut file = tempfile::tempfile().expect("temporary file");
    file.write_all(body).expect("write");
    file
}

#[test]
fn the_batch_file_falls_back_to_the_root_when_the_temporary_directory_cannot_hold_it() {
    let root = tempfile::tempdir().expect("root");
    let missing = root.path().join("no-such-temporary-directory");
    assert!(scratch_file(&missing, None).is_err());
    let mut file = scratch_file(&missing, Some(root.path())).expect("a file in the root");
    file.write_all(b"{}").expect("writable");
    assert_eq!(
        std::fs::read_dir(root.path()).expect("root").count(),
        0,
        "the file is unlinked"
    );
}

#[cfg(unix)]
#[test]
fn a_hand_off_never_waits_for_the_child_to_read_and_reaps_it() {
    let dir = tempfile::tempdir().expect("dir");
    let body = vec![b'x'; 1 << 20];
    let started = Instant::now();
    let held = hand_off(
        std::process::Command::new("sleep").arg("30"),
        holding(&body),
        start_thread,
    )
    .expect("handed off");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "waited {:?} for a child that never reads",
        started.elapsed()
    );
    let alive = |pid: u32| {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .expect("kill runs")
            .success()
    };
    assert!(alive(held));
    let killed = std::process::Command::new("kill")
        .arg(held.to_string())
        .status()
        .expect("kill runs");
    assert!(killed.success());
    let deadline = Instant::now() + Duration::from_secs(10);
    while alive(held) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(!alive(held), "the child was left a zombie");

    let out = dir.path().join("read");
    let reader = hand_off(
        std::process::Command::new("sh")
            .arg("-c")
            .arg(format!("wc -c > {}", out.display())),
        holding(&body),
        start_thread,
    )
    .expect("handed off");
    while alive(reader) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let read = std::fs::read_to_string(&out).expect("the child read its stdin");
    assert_eq!(read.trim(), (1 << 20).to_string());
}

#[cfg(unix)]
#[test]
fn no_child_starts_when_its_reaper_cannot() {
    let dir = tempfile::tempdir().expect("dir");
    let marker = dir.path().join("started");
    let result = hand_off(
        std::process::Command::new("touch").arg(&marker),
        holding(b"{}"),
        |_| Err(std::io::Error::from(std::io::ErrorKind::WouldBlock)),
    );
    assert!(result.is_err());
    std::thread::sleep(Duration::from_millis(500));
    assert!(!marker.exists(), "a child started without a reaper");
}

#[test]
fn fallbacks_name_kinds_and_built_in_functions_never_what_the_statement_named() {
    for (reason, key) in [
        (
            "not-allowlisted:fn:FLOOR(NUMBER(*,2))",
            "not_allowlisted:fn:FLOOR",
        ),
        (
            "not-allowlisted:fn:DATE_TRUNC[DAY](DATE)",
            "not_allowlisted:fn:DATE_TRUNC",
        ),
        (
            "not-allowlisted:clause:QUALIFY",
            "not_allowlisted:clause:QUALIFY",
        ),
        (
            "not-allowlisted:cast(NUMBER(*,0)->FLOAT)",
            "not_allowlisted:cast",
        ),
        (
            "not-allowlisted:op:/(NUMBER(*,0),NUMBER(*,2))",
            "not_allowlisted:op",
        ),
        ("not-allowlisted:fn:ACME_SECRET_UDF(NUMBER)", "udf"),
        (
            "not-allowlisted:clause:ACME_SECRET",
            "not_allowlisted:clause:other",
        ),
        ("not-allowlisted:ACME_SECRET", "not_allowlisted:other"),
        (
            "unsupported:function:CONVERT_TIMEZONE(VARCHAR,TIMESTAMP_NTZ)",
            "unsupported:fn:CONVERT_TIMEZONE",
        ),
        (
            "unsupported:function:FLOOR with scale",
            "unsupported:fn:FLOOR",
        ),
        ("unsupported:function:acme_secret_udf", "udf"),
        ("unsupported:function:ACME.SECRET.FLOOR", "udf"),
        ("unsupported:function:\"floor\"", "udf"),
        ("unsupported:function:FLOORS", "udf"),
        (
            "unsupported:clause:LIMIT in subquery",
            "unsupported:clause:LIMIT in subquery",
        ),
        ("unsupported:parse", "parse_error"),
        ("unsupported:bind variable", "bind_var"),
        ("unsupported:WITH RECURSIVE", "unsupported:WITH RECURSIVE"),
        (
            "unsupported:unresolved object:ACME.SECRET.ORDERS",
            "unsupported:unresolved object",
        ),
        (
            "unsupported:unresolved column:SECRET_SSN",
            "unsupported:unresolved column",
        ),
        (
            "unsupported:typed literal:DATE '2024-01-01'",
            "unsupported:typed literal",
        ),
        ("unsupported:IS TRUE on VARIANT", "unsupported:IS TRUE"),
        (
            "unsupported:CASE over NUMBER and VARCHAR",
            "unsupported:CASE",
        ),
        (
            "unsupported:set operation UNION DISTINCT",
            "unsupported:set operation",
        ),
        ("unsupported:ACME secret text", "unsupported:other"),
        ("unsupported", "unsupported:other"),
        ("policy:column:ACME.SECRET.ORDERS.SSN", "policy:column"),
        ("unmirrored:ACME.SECRET.ORDERS", "unmirrored"),
        ("stale:ACME.SECRET.ORDERS", "stale"),
        ("policy_live:ACME.SECRET.MASK_SSN", "policy_live"),
        (
            "encode_error:value 'secret@example.com' does not fit",
            "encode_error",
        ),
        ("snowflake_refused:002003", "snowflake_refused"),
        ("session:transaction", "session:transaction"),
        ("session:ACME_SECRET", "session:other"),
        ("session:unconfirmed", "session:unconfirmed"),
        ("unsupported:LIKE ANY", "unsupported:LIKE ANY"),
        ("unsupported:ILIKE on NUMBER", "unsupported:ILIKE"),
        ("unsupported:WHERE on NUMBER", "unsupported:WHERE"),
        ("unsupported:HAVING on NUMBER", "unsupported:HAVING"),
        ("unsupported:ON on VARCHAR", "unsupported:ON"),
        ("unsupported:query body VALUES", "unsupported:query body"),
        ("bind_var", "bind_var"),
        ("bind_var:ACME_SECRET", "other"),
        ("bypass", "bypass"),
        ("select ssn from acme.secret.orders", "other"),
        ("", "other"),
    ] {
        assert_eq!(fallback(reason), key, "{reason}");
        assert!(names::fallback_keys().contains(key), "{key}");
    }
}

fn sources(crate_dir: &str) -> Vec<(String, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(crate_dir);
    let mut files: Vec<(String, String)> = std::fs::read_dir(&dir)
        .expect("source directory")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|e| e == "rs"))
        .map(|path| {
            let text = std::fs::read_to_string(&path).expect("source");
            let text = match text.find("#[cfg(test)]") {
                Some(end) => text[..end].to_string(),
                None => text,
            };
            (path.display().to_string(), text)
        })
        .collect();
    files.sort();
    files
}

fn has_its_own_key(reason: &str) -> bool {
    let key = fallback(reason);
    key != "other" && !key.ends_with(":other")
}

/// The reasons in the router sources FILES that have no key of their own: every string literal
/// shaped like a reason (snake case with an underscore, or `class:detail`), however it is
/// wrapped, and every literal returned as an error.
fn unmapped_router_reasons(files: &[(String, String)]) -> (Vec<String>, usize) {
    let returned = regex_lite::Regex::new(
        r#"(?:Err|ok_or|ok_or_else|map_err)\((?:\|[^|]*\|\s*)?(?:format!\(\s*)?"([a-z_]+(?::[^"]*)?)""#,
    )
    .expect("regex");
    let shaped = regex_lite::Regex::new(r#""([a-z]+(?:_[a-z]+)+|[a-z_]+:[^"]*)""#).expect("regex");
    let placeholder = regex_lite::Regex::new(r"\{[^}]*\}").expect("regex");
    let not_reasons = [
        "timestamp_ltz",
        "timestamp_ntz",
        "timestamp_tz",
        "clause:LIMIT",
    ];
    let mut unmapped = Vec::new();
    let mut checked = 0;
    for (file, source) in files {
        for re in [&returned, &shaped] {
            for c in re.captures_iter(source) {
                let literal = placeholder.replace_all(&c[1], "X").into_owned();
                if not_reasons.contains(&literal.as_str()) || literal == "unsupported:X" {
                    continue;
                }
                checked += 1;
                if !has_its_own_key(&literal) {
                    unmapped.push(format!(
                        "{file}: {literal} is sent as {}",
                        fallback(&literal)
                    ));
                }
            }
        }
    }
    (unmapped, checked)
}

#[test]
fn every_reason_the_router_gives_has_a_key_of_its_own() {
    let (unmapped, checked) = unmapped_router_reasons(&sources("router/src"));
    assert!(checked > 40, "{checked}");
    assert_eq!(unmapped, Vec::<String>::new());
}

#[test]
fn the_router_scan_finds_a_new_reason_however_it_is_written() {
    let files = sources("router/src");
    let (file, lib) = files
        .iter()
        .find(|(file, _)| file.ends_with("lib.rs"))
        .expect("lib.rs");
    let site = r#"return Err("unsupported:row limit".into());"#;
    assert!(lib.contains(site));
    for written in [
        r#"return Err("unsupported:novel refusal".into());"#,
        r#"return Err(String::from("unsupported:novel refusal"));"#,
        r#"return Err("unsupported:novel refusal".to_string());"#,
        r#"return Err(format!("unsupported:novel refusal {}", 1));"#,
        r#"return Err(String::from("novel_reason"));"#,
        r#"let reason = "novel_reason:{name}"; return Err(reason.into());"#,
    ] {
        let changed = vec![(file.clone(), lib.replacen(site, written, 1))];
        let (unmapped, _) = unmapped_router_reasons(&changed);
        assert!(!unmapped.is_empty(), "{written} was not found");
    }
}

#[test]
fn every_refusal_the_translator_gives_has_a_key_of_its_own() {
    let mut fixed = Vec::new();
    let mut formatted = Vec::new();
    let mut boolean_clauses = Vec::new();
    let mut unified = Vec::new();
    let fixed_re = regex_lite::Regex::new(r#"refused?\(\s*"([^"]+)"\s*\)"#).expect("regex");
    let formatted_re =
        regex_lite::Regex::new(r#"refuse\(\s*format!\(\s*"([^"]+)""#).expect("regex");
    let boolean_re =
        regex_lite::Regex::new(r#"require_boolean\([^;]*?"([^"]+)"\s*\)"#).expect("regex");
    let unified_re =
        regex_lite::Regex::new(r#"unify_or_refuse\([^;]*?"([^"]+)"\s*\)"#).expect("regex");
    let clause_re = regex_lite::Regex::new(r#""clause:([^"{]+)""#).expect("regex");
    let construct_re = regex_lite::Regex::new(
        r#"(?:construct\(\s*(?:format!\(\s*)?|let (?:mut )?key = format!\(\s*)"([^"]+)""#,
    )
    .expect("regex");
    let argument_re =
        regex_lite::Regex::new(r#"\.(refuse|construct)\(\s*([a-zA-Z_!&]+)"#).expect("regex");
    let mut constructs = Vec::new();
    let mut arguments = std::collections::BTreeSet::new();
    for (_, source) in sources("translate/src") {
        let capture = |re: &regex_lite::Regex| -> Vec<String> {
            re.captures_iter(&source)
                .map(|c| c.get(1).expect("literal").as_str().to_string())
                .collect()
        };
        fixed.extend(capture(&fixed_re));
        formatted.extend(capture(&formatted_re));
        boolean_clauses.extend(capture(&boolean_re));
        unified.extend(capture(&unified_re));
        constructs.extend(capture(&construct_re));
        for c in argument_re.captures_iter(&source) {
            arguments.insert(format!("{}({}", &c[1], &c[2]));
        }
        for name in capture(&clause_re) {
            assert!(names::CLAUSES.contains(&name.as_str()), "clause:{name}");
        }
    }
    assert_eq!(
        arguments,
        [
            "construct(format!",
            "construct(key",
            "refuse(format!",
            "refuse(key",
            "refuse(match",
        ]
        .into_iter()
        .map(str::to_string)
        .collect(),
        "a refusal or construct named another way needs its words checked here"
    );
    let placeholder = regex_lite::Regex::new(r"\{[^}]*\}").expect("regex");
    let mut named: Vec<String> = Vec::new();
    for template in &constructs {
        if template.starts_with('{') {
            assert_eq!(
                template, "{}({}->{})",
                "a construct that starts with a placeholder"
            );
            named.extend(["cast(X->X)".to_string(), "try_cast(X->X)".to_string()]);
        } else {
            named.push(placeholder.replace_all(template, "X").into_owned());
        }
    }
    assert!(named.len() > 40, "{named:?}");
    for construct in named {
        for class in ["not-allowlisted", "unsupported"] {
            let reason = format!("{class}:{construct}");
            assert!(
                has_its_own_key(&reason),
                "{reason} is sent as {}",
                fallback(&reason)
            );
        }
    }
    assert!(fixed.len() > 60, "{fixed:?}");
    for what in &fixed {
        assert!(has_its_own_key(&format!("unsupported:{what}")), "{what}");
    }
    let led: std::collections::BTreeSet<&str> = formatted
        .iter()
        .map(String::as_str)
        .filter(|what| what.starts_with('{'))
        .collect();
    assert_eq!(
        led,
        [
            "{clause} on {}",
            "{keyword} ANY",
            "{keyword} on {}",
            "{what} over {} and {}"
        ]
        .into_iter()
        .collect(),
        "a refusal that starts with a placeholder needs its words checked here"
    );
    let mut reasons: Vec<String> = formatted
        .iter()
        .filter(|what| !what.starts_with('{'))
        .map(|what| placeholder.replace_all(what, "X").into_owned())
        .collect();
    assert!(reasons.len() > 15, "{reasons:?}");
    assert!(boolean_clauses.len() >= 4, "{boolean_clauses:?}");
    reasons.extend(boolean_clauses.iter().map(|c| format!("{c} on NUMBER")));
    assert!(!unified.is_empty());
    reasons.extend(
        unified
            .iter()
            .map(|w| format!("{w} over NUMBER and VARCHAR")),
    );
    for keyword in ["LIKE", "ILIKE"] {
        reasons.push(format!("{keyword} ANY"));
        reasons.push(format!("{keyword} on NUMBER"));
    }
    for what in reasons {
        assert!(
            has_its_own_key(&format!("unsupported:{what}")),
            "{what} is sent as {}",
            fallback(&format!("unsupported:{what}"))
        );
    }
}

#[test]
fn every_reason_the_front_door_gives_has_a_key_of_its_own() {
    let session = include_str!("../../frontdoor/src/session.rs");
    let start = session.find("pub fn serving_block").expect("serving_block");
    let body = &session[start..start + session[start..].find("\n    }\n").expect("end")];
    let literal = regex_lite::Regex::new(r#""([a-z_]+)""#).expect("regex");
    let blocks: Vec<&str> = literal
        .captures_iter(body)
        .map(|c| c.get(1).expect("block").as_str())
        .collect();
    assert!(blocks.len() >= 7, "{blocks:?}");
    for block in blocks {
        let reason = format!("session:{block}");
        assert_eq!(fallback(&reason), reason);
    }
    let protocol = include_str!("../../frontdoor/src/protocol.rs");
    let start = protocol.find("pub fn option").expect("option");
    let body = &protocol[start..start + protocol[start..].find("\n    }\n").expect("end")];
    let options: Vec<&str> = literal
        .captures_iter(body)
        .map(|c| c.get(1).expect("option").as_str())
        .collect();
    assert_eq!(options.len(), 4, "{options:?}");
    for option in options {
        assert_eq!(fallback(option), option);
    }
    let front_door = include_str!("../../frontdoor/src/lib.rs");
    let live = regex_lite::Regex::new(r#"live = Some\("([^"]+)""#).expect("regex");
    let fixed: Vec<&str> = live
        .captures_iter(front_door)
        .map(|c| c.get(1).expect("reason").as_str())
        .collect();
    assert!(!fixed.is_empty());
    for reason in fixed {
        assert!(has_its_own_key(reason), "{reason}");
    }
}

#[test]
fn a_report_carries_the_most_frequent_fallbacks_and_starts_again() {
    let fallbacks = Fallbacks::default();
    assert_eq!(fallbacks.report(), None);
    fallbacks.served();
    fallbacks.served();
    let functions: Vec<String> = names::FUNCTIONS
        .iter()
        .take(TOP_FALLBACKS + 8)
        .map(|f| format!("unsupported:function:{f}"))
        .collect();
    for (i, reason) in functions.iter().enumerate() {
        for _ in 0..=i {
            fallbacks.live(reason);
        }
    }
    let report = fallbacks.report().expect("counted");
    assert_eq!(report.served, 2);
    assert_eq!(report.live, (1..=functions.len() as u64).sum::<u64>());
    assert_eq!(report.fallbacks.len(), TOP_FALLBACKS);
    assert!(report.fallbacks.values().all(|n| *n > 8));
    assert!(matches_schema(&Event::FrontDoorStatements(report)));
    assert_eq!(fallbacks.report(), None);
    fallbacks.live("unmirrored:ACME.SECRET.ORDERS");
    let again = fallbacks.report().expect("counted");
    assert_eq!((again.served, again.live), (0, 1));
    assert_eq!(again.fallbacks, [("unmirrored", 1)].into_iter().collect());
}

#[test]
fn totals_count_since_start_with_telemetry_off_and_survive_reports() {
    let fallbacks = Fallbacks::default();
    assert_eq!(fallbacks.totals(), Totals::default());
    fallbacks.set_counting(false);
    fallbacks.served();
    fallbacks.live("unmirrored:ACME.SECRET.ORDERS");
    fallbacks.live("bypass");
    fallbacks.live("bypass");
    assert_eq!(fallbacks.report(), None);
    fallbacks.set_counting(true);
    fallbacks.served();
    fallbacks.live("unsupported:function:MY_UDF");
    assert!(fallbacks.report().is_some());
    assert_eq!(
        fallbacks.totals(),
        Totals {
            served: 2,
            live: 4,
            fallbacks: vec![("bypass", 2), ("udf", 1), ("unmirrored", 1)],
        }
    );
}

#[test]
fn front_door_counts_go_nowhere_under_any_opt_out() {
    let report = || {
        let fallbacks = Fallbacks::default();
        fallbacks.live("unsupported:function:CONVERT_TIMEZONE(VARCHAR)");
        vec![Event::FrontDoorStatements(
            fallbacks.report().expect("counted"),
        )]
    };
    let start = |fixture: &Fixture| {
        let mut stderr = Vec::new();
        Telemetry::start_in(Product::FrontDoor, None, &fixture.env(), &mut stderr)
    };
    for (name, value) in [("SUPERHEAVY_TELEMETRY", "off"), ("DO_NOT_TRACK", "1")] {
        let fixture = Fixture::new();
        start(&fixture);
        fixture.set(name, value);
        let telemetry = start(&fixture);
        assert!(matches!(telemetry.mode, Mode::Off), "{name}");
        assert!(
            telemetry.outgoing(&fixture.env(), &report()).is_none(),
            "{name}"
        );
    }
    let paused = Fallbacks::default();
    paused.set_counting(false);
    paused.served();
    paused.live("unsupported:bind variable");
    assert_eq!(paused.report(), None);
    let fixture = Fixture::new();
    start(&fixture);
    let telemetry = start(&fixture);
    assert!(telemetry.sends());
    let (_, body) = telemetry
        .outgoing(&fixture.env(), &report())
        .expect("on by default");
    let batch: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(batch["product"], "front_door");
    assert_eq!(validate(&batch), Ok(()));
    fixture.run("disable");
    assert!(telemetry.outgoing(&fixture.env(), &report()).is_none());
}

#[tokio::test(start_paused = true)]
async fn a_running_front_door_reports_once_a_day_and_when_it_stops() {
    let fallbacks = Fallbacks::default();
    let sent = RefCell::new(Vec::new());
    let serve = async {
        fallbacks.served();
        fallbacks.live("unsupported:bind variable");
        tokio::time::sleep(Duration::from_secs(86_400 + 60)).await;
        tokio::time::sleep(Duration::from_secs(86_400)).await;
        fallbacks.live("unmirrored:ACME.SECRET.ORDERS");
        tokio::time::sleep(Duration::from_secs(3_600)).await;
        7
    };
    let outcome = report_while(
        &fallbacks,
        Duration::from_secs(86_400),
        |s| sent.borrow_mut().push(s),
        serve,
    )
    .await;
    assert_eq!(outcome, 7);
    let sent: Vec<_> = sent
        .into_inner()
        .into_iter()
        .map(|s| {
            (
                s.period_s,
                s.served,
                s.live,
                s.fallbacks.into_iter().collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        sent,
        [
            (86_400, 1, 1, vec![("bind_var", 1)]),
            (3_660, 0, 1, vec![("unmirrored", 1)]),
        ]
    );
}

#[test]
fn a_report_agrees_with_itself_while_counting_goes_on() {
    let fallbacks = Fallbacks::default();
    let done = std::sync::atomic::AtomicBool::new(false);
    let started = std::sync::Barrier::new(2);
    let mut reports = Vec::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            started.wait();
            for i in 0..20_000 {
                if i % 2 == 0 {
                    fallbacks.live("bypass");
                } else {
                    fallbacks.live("unsupported:bind variable");
                }
            }
            done.store(true, std::sync::atomic::Ordering::Release);
        });
        started.wait();
        while !done.load(std::sync::atomic::Ordering::Acquire) {
            reports.extend(fallbacks.report());
        }
    });
    reports.extend(fallbacks.report());
    for report in &reports {
        assert_eq!(
            report.live,
            report.fallbacks.values().sum::<u64>(),
            "{report:?}"
        );
    }
    assert_eq!(reports.iter().map(|r| r.live).sum::<u64>(), 20_000);
}
