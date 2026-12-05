use std::path::Path;
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

fn helper_pids(dir: &Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("pids"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn alive(pid: &str) -> bool {
    let output = Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .expect("ps runs");
    let state = String::from_utf8_lossy(&output.stdout);
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}

fn wait_until(deadline: Duration, mut done: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    while !done() {
        if started.elapsed() > deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

struct Started {
    dir: tempfile::TempDir,
    child: Child,
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for pid in helper_pids(self.dir.path()) {
            let _ = Command::new("kill")
                .args(["-KILL", &pid])
                .stderr(std::process::Stdio::null())
                .status();
        }
    }
}

impl Started {
    fn exit_after(&mut self, signal: &str) -> ExitStatus {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args([signal, &pid])
                .status()
                .expect("kill runs")
                .success()
        );
        let mut status = None;
        let exited = wait_until(Duration::from_secs(10), || {
            status = self
                .child
                .try_wait()
                .expect("the front door can be waited on");
            status.is_some()
        });
        assert!(exited, "the front door still runs 10 s after {signal}");
        status.expect("the front door exited")
    }

    fn surviving_helpers(&self) -> Vec<String> {
        let pids = helper_pids(self.dir.path());
        wait_until(Duration::from_secs(5), || {
            !pids.iter().any(|pid| alive(pid))
        });
        pids.into_iter().filter(|pid| alive(pid)).collect()
    }
}

fn front_door_waiting_on_a_hung_credential_process(profile: &str) -> Started {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pids = dir.path().join("pids");
    let helper = dir.path().join("helper.sh");
    std::fs::write(
        &helper,
        format!(
            "echo $$ >> '{pids}'\nsh -c \"echo \\$\\$ >> '{pids}'; exec sleep 120\"\n",
            pids = pids.display()
        ),
    )
    .expect("the helper is written");
    std::fs::write(
        dir.path().join("aws-config"),
        format!(
            "[profile process]\ncredential_process = sh {}\n\
             [profile role]\nrole_arn = arn:aws:iam::123456789012:role/local-only\nsource_profile = process\n",
            helper.display()
        ),
    )
    .expect("the AWS config is written");
    let config = dir.path().join("front-door.toml");
    std::fs::write(
        &config,
        "listen = \"127.0.0.1:0\"\nsnowflake = \"http://127.0.0.1:9\"\naudit_log = \"audit.jsonl\"\n\
         [clients]\nallow = [\"127.0.0.1/32\"]\n\
         [mirror]\nsource = \"ACME\"\nstore = \"s3://mirror-bucket/mirror\"\nwork_dir = \"worker\"\n",
    )
    .expect("the front door configuration is written");
    let child = Command::new(env!("CARGO_BIN_EXE_superheavy"))
        .arg("front-door")
        .arg(&config)
        .env_clear()
        .env("PATH", std::env::var("PATH").expect("PATH is set"))
        .env("HOME", dir.path())
        .env("AWS_CONFIG_FILE", dir.path().join("aws-config"))
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            dir.path().join("aws-credentials"),
        )
        .env("AWS_PROFILE", profile)
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:9")
        .stdout(std::process::Stdio::null())
        .spawn()
        .expect("superheavy starts");
    let started = Started { dir, child };
    assert!(
        wait_until(Duration::from_secs(60), || helper_pids(started.dir.path())
            .len()
            == 2),
        "the credential_process never started: {:?}",
        helper_pids(started.dir.path())
    );
    started
}

#[test]
fn ctrl_c_during_startup_ends_the_front_door_and_its_credential_process() {
    let mut started = front_door_waiting_on_a_hung_credential_process("process");
    let status = started.exit_after("-INT");
    assert!(status.success(), "{status:?}");
    assert_eq!(started.surviving_helpers(), Vec::<String>::new());
}

#[test]
fn sigterm_during_startup_ends_the_front_door_and_its_credential_process() {
    let mut started = front_door_waiting_on_a_hung_credential_process("process");
    let status = started.exit_after("-TERM");
    assert!(status.success(), "{status:?}");
    assert_eq!(started.surviving_helpers(), Vec::<String>::new());
}

#[test]
fn ctrl_c_during_startup_ends_the_front_door_and_its_role_source_credential_process() {
    let mut started = front_door_waiting_on_a_hung_credential_process("role");
    let status = started.exit_after("-INT");
    assert!(status.success(), "{status:?}");
    assert_eq!(started.surviving_helpers(), Vec::<String>::new());
}

#[test]
fn sigterm_during_startup_ends_the_front_door_and_its_role_source_credential_process() {
    let mut started = front_door_waiting_on_a_hung_credential_process("role");
    let status = started.exit_after("-TERM");
    assert!(status.success(), "{status:?}");
    assert_eq!(started.surviving_helpers(), Vec::<String>::new());
}
