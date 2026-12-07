use std::process::{Command, Output};

fn superheavy(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .args(args)
        .env_clear()
        .output()
        .expect("superheavy runs")
}

#[test]
fn help_lists_every_command_and_version_names_the_binary() {
    let help = superheavy(&["--help"]);
    assert!(help.status.success());
    let help = String::from_utf8_lossy(&help.stdout);
    for command in ["estimate", "sync", "serve", "telemetry"] {
        assert!(help.contains(command), "{command} missing from:\n{help}");
    }
    let commands = help
        .lines()
        .skip_while(|line| !line.starts_with("Commands:"))
        .skip(1)
        .take_while(|line| line.starts_with("  "))
        .filter_map(|line| line.split_whitespace().next())
        .collect::<Vec<_>>();
    assert_eq!(commands, ["estimate", "sync", "serve", "telemetry", "help"]);
    let sync = String::from_utf8_lossy(&superheavy(&["sync", "--help"]).stdout).into_owned();
    for command in ["plan", "approve", "run"] {
        assert!(sync.contains(command), "{command} missing from:\n{sync}");
    }
    let version = superheavy(&["--version"]);
    assert_eq!(
        String::from_utf8_lossy(&version.stdout).trim(),
        format!("superheavy {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn no_help_text_names_the_front_door_or_the_mirror() {
    for args in [
        &["--help"][..],
        &["estimate", "--help"],
        &["sync", "--help"],
        &["sync", "plan", "--help"],
        &["sync", "approve", "--help"],
        &["sync", "run", "--help"],
        &["serve", "--help"],
        &["telemetry", "--help"],
    ] {
        let help = superheavy(args);
        assert!(help.status.success(), "{args:?}");
        let help = String::from_utf8_lossy(&help.stdout).to_lowercase();
        for term in ["front door", "front-door", "frontdoor", "mirror"] {
            assert!(
                !help.contains(term),
                "{args:?} help names {term:?}:\n{help}"
            );
        }
    }
}

#[test]
fn a_usage_error_exits_2_and_a_failed_command_exits_1() {
    for args in [
        &["sync", "plan"][..],
        &["sync", "approve", "--revision", "0f"],
        &["sync", "run"],
        &["estimate", "--days", "0"],
        &["serve"],
    ] {
        let output = superheavy(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
    }
    let dir = std::env::temp_dir().join(format!("superheavy-commands-{}", std::process::id()));
    let missing = dir.join("missing.toml");
    let output = superheavy(&["serve", missing.to_str().expect("utf-8 path")]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).starts_with("error: "));
    let plan = dir.join("plan.json");
    let output = superheavy(&[
        "sync",
        "run",
        "--root",
        dir.to_str().expect("utf-8 path"),
        "--plan",
        plan.to_str().expect("utf-8 path"),
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("error: ") && stderr.contains("plan.json"),
        "{stderr}"
    );
}

#[test]
fn estimate_show_sql_runs_offline_through_the_single_binary() {
    let output = superheavy(&["estimate", "--show-sql"]);
    assert!(output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .to_lowercase()
            .contains("snowflake.account_usage")
    );
}
