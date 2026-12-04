"""The Go driver's own test suite (github.com/snowflakedb/gosnowflake) at a pinned release.

The test binaries are built and run in Linux containers, so a run direct to Snowflake and a run
through a front door share one platform. Each container works on its own copy of the checkout. The
root package's tests run in SHARDS containers at once, each in its own throwaway schema, and the
other packages run beside them. Not run: tests in EXCLUDED, tests that only talk to a local
WireMock server, structured-type tests, which set session parameters that only Snowflake's own
test accounts accept and then fail or hang, and offline tests that call authenticate() with stubbed
HTTP functions, which wait forever on platform detection unless a test earlier in the same process
opened a connection.
"""

import concurrent.futures
import itertools
import json
import os
import pathlib
import re
import subprocess
import threading

from harness import account as accounts
from harness import endpoint as endpoints

VERSION = "v2.4.0"
REPOSITORY = "https://github.com/snowflakedb/gosnowflake"
MODULE = "github.com/snowflakedb/gosnowflake/v2"
SHARDS = 8
TIMEOUT = "6m"
PREFLIGHT = "TestPing"
CLOSE_ROUNDS = 5
CLOSE_ROUND_SECONDS = 1
IMAGE = "golang:1.27.3-bookworm@sha256:dc0963f32053e4bc451d24d87e3892d42d01021b61f093e98eb95c0352bb84b0"
SOURCE_MOUNT = "/mnt/gosnowflake"
BIN_MOUNT = "/mnt/gosnowflake-bin"
SOURCE_IN_CONTAINER = "/tmp/gosnowflake"
BIN_IN_CONTAINER = "/tmp/gosnowflake-bin"
COPY_AND_RUN = f'cp -a {SOURCE_MOUNT} {SOURCE_IN_CONTAINER} && cp -a {BIN_MOUNT} {BIN_IN_CONTAINER} && cd "$1" && shift && exec "$@"'
KEY_IN_CONTAINER = "/run/secrets/snowflake_key.p8"
CA_FILE_IN_CONTAINER = "/run/secrets/ca-bundle.pem"

EXCLUDED = {
    "TestConnIsCleanAfterClose": "creates a database",
    "TestHTAPOptimizations": "creates databases and a warehouse",
    "TestHybridTablesE2E": "creates databases",
    "TestLoadS3": "switches to SYSADMIN and creates a database and a warehouse",
    "TestPutLoadFromUserStage": "switches to SYSADMIN and creates a database and a warehouse",
    "TestPutLocalFile": "switches to SYSADMIN and creates a database and a warehouse",
    "TestSetAndGetCredential": "writes to the user's OS credential store",
    "TestUnitDownloadWithInvalidLocalPath": "switches to SYSADMIN",
    "TestUnitIsInValidityRange": "an offline unit test whose subtest names embed the current time, so no two runs share test ids",
}

WIREMOCK = re.compile(r"(?<![\"\w])(?:wiremock|wiremockHTTPS)\.|\bnewWiremockMapping\(")
OFFLINE_AUTHENTICATE = re.compile(r"\bauthenticate(?:WithConfig)?\(")
STRUCTURED_TYPES = re.compile(r"\.(?:enableStructuredTypes\w*|forceNativeArrow)\(|\bforAllStructureTypeFormats\(")
TOP_LEVEL_TEST = re.compile(r"^func (Test\w+)\(t \*testing\.T\) \{\n(.*?)^\}", re.S | re.M)
ACTIONS = {"pass": "passed", "fail": "failed", "skip": "skipped"}
REPORTED_LINE = re.compile(r"^\s*(?:[\w.-]+\.go:\d+: |panic: )")
STATUS_LINE = re.compile(r"^\s*(?:=== (?:RUN|PAUSE|CONT|NAME)|--- (?:PASS|FAIL|SKIP):|PASS$|FAIL$|ok\s)")


def run(ctx) -> dict[str, str]:
    source = checkout(ctx.cache)
    bin_dir = ctx.cache / "gosnowflake-bin" / VERSION / "linux"
    binaries = build(source, bin_dir, ctx.cache / "gosnowflake-go", ctx.out)
    redact = accounts.redactor(ctx.account.private_key_path)
    schemas = [f"GOSNOWFLAKE_{ctx.run_id}_{shard}" for shard in range(SHARDS)]
    base = environment(ctx)
    linux = Containers(ctx, source, bin_dir)
    pool = concurrent.futures.ThreadPoolExecutor(SHARDS + len(binaries))
    outcomes: dict[str, str] = {}
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        try:
            jobs = []
            for package, binary in binaries.items():
                directory = source / package.removeprefix(MODULE).lstrip("/")
                name = package.removeprefix(MODULE + "/").replace("/", "-") if package != MODULE else "root"
                skip = excluded(directory)
                tests = [t for t in pool.submit(listed, linux.run, binary, directory, base, f"list-{name}").result() if t not in skip]
                if package == MODULE:
                    for shard, schema in enumerate(schemas):
                        jobs.append((package, binary, directory, tests[shard::SHARDS], dict(base, SNOWFLAKE_TEST_SCHEMA=schema), f"root-{shard}"))
                elif tests:
                    jobs.append((package, binary, directory, tests, dict(base, SNOWFLAKE_TEST_SCHEMA=schemas[0]), name))
            for schema in schemas:
                cursor.execute(f'CREATE SCHEMA "{ctx.account.database}"."{schema}"')
            preflight = pool.submit(execute, ctx, linux.run, MODULE, binaries[MODULE], source, [PREFLIGHT], dict(base, SNOWFLAKE_TEST_SCHEMA=schemas[0]), "preflight", redact, "3m").result()
            if preflight[test_id(MODULE, PREFLIGHT)] != "passed":
                log = ctx.out / "preflight.log"
                raise RuntimeError(f"{PREFLIGHT} did not pass through {ctx.endpoint.label}; {log} ends with:\n{tail(log)}")
            for result in pool.map(lambda job: execute(ctx, linux.run, *job, redact, TIMEOUT), jobs):
                outcomes.update(result)
        finally:
            linux.close()
            pool.shutdown(cancel_futures=True)
            for schema in schemas:
                cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}"')
    return outcomes


class Containers:
    """Starts each test binary in its own named Linux container and removes them all on close.

    Python raises a signal's exception only on the main thread, so containers are started from worker
    threads: a SIGTERM cannot land between starting a docker client and recording it.
    """

    def __init__(self, ctx, source: pathlib.Path, bin_dir: pathlib.Path):
        self.prefix = f"superheavy-conformance-gosnowflake-{ctx.run_id}"
        self.source = source
        passwd = ctx.out / "container-passwd"
        passwd.write_text(f"root:x:0:0:root:/root:/bin/sh\nconformance:x:{os.getuid()}:{os.getgid()}:conformance:/tmp:/bin/sh\n")
        self.args = [
            "--user", f"{os.getuid()}:{os.getgid()}",
            "-v", f"{passwd}:/etc/passwd:ro",
            *endpoints.docker_args(ctx.endpoint),
            "-v", f"{source}:{SOURCE_MOUNT}:ro",
            "-v", f"{bin_dir}:{BIN_MOUNT}:ro",
            "-v", f"{ctx.account.private_key_path}:{KEY_IN_CONTAINER}:ro",
        ]
        if ctx.endpoint.ca_file:
            self.args += ["-v", f"{pathlib.Path(ctx.endpoint.ca_file).resolve()}:{CA_FILE_IN_CONTAINER}:ro"]
        self.names: list[str] = []
        self.clients: list[subprocess.Popen] = []
        self.closed = False
        self.lock = threading.RLock()

    def command(self, name: str, binary: pathlib.Path, directory: pathlib.Path, variables: dict[str, str], args: list[str]) -> list[str]:
        container = f"{self.prefix}-{name}"
        with self.lock:
            if self.closed:
                raise RuntimeError(f"{name}: not started because the run is ending")
            if container in self.names:
                raise RuntimeError(f"two containers would share the name {container}")
            self.names.append(container)
        workdir = pathlib.PurePosixPath(SOURCE_IN_CONTAINER) / directory.relative_to(self.source).as_posix()
        environment = [arg for key, value in variables.items() for arg in ("-e", f"{key}={value}")]
        return ["docker", "run", "--rm", "--log-driver", "none", "--name", container, *self.args, *environment, IMAGE,
                "sh", "-c", COPY_AND_RUN, "sh", str(workdir), f"{BIN_IN_CONTAINER}/{binary.name}", *args]

    def run(self, name: str, binary: pathlib.Path, directory: pathlib.Path, variables: dict[str, str], args: list[str], **popen) -> subprocess.CompletedProcess:
        with self.lock:
            command = self.command(name, binary, directory, variables, args)
            client = subprocess.Popen(command, **popen)
            self.clients.append(client)
        stdout, stderr = client.communicate()
        return subprocess.CompletedProcess(command, client.returncode, stdout, stderr)

    def close(self) -> None:
        with self.lock:
            self.closed = True
            names = list(self.names)
            clients = list(self.clients)
        for attempt in itertools.count():
            starting = [client for client in clients if client.poll() is None]
            if names:
                subprocess.run(["docker", "rm", "-f", *names], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not starting:
                return
            for client in starting:
                try:
                    client.wait(timeout=CLOSE_ROUND_SECONDS)
                except subprocess.TimeoutExpired:
                    if attempt + 1 >= CLOSE_ROUNDS:
                        client.kill()
                        client.wait()


def checkout(cache: pathlib.Path) -> pathlib.Path:
    source = cache / f"gosnowflake-{VERSION}"
    if not (source / "go.mod").exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", VERSION, REPOSITORY, str(source)], check=True)
    return source


def build(source: pathlib.Path, bin_dir: pathlib.Path, go_cache: pathlib.Path, out: pathlib.Path) -> dict[str, pathlib.Path]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    go_cache.mkdir(parents=True, exist_ok=True)
    go = [
        "docker", "run", "--rm", "--log-driver", "none", "--user", f"{os.getuid()}:{os.getgid()}",
        "-v", f"{source}:{SOURCE_MOUNT}:ro", "-v", f"{bin_dir}:{BIN_MOUNT}", "-v", f"{go_cache}:/go-cache",
        "-e", "HOME=/tmp", "-e", "GOCACHE=/go-cache/build", "-e", "GOMODCACHE=/go-cache/mod", "-e", "GOFLAGS=-buildvcs=false",
        "-w", SOURCE_MOUNT, IMAGE, "go",
    ]
    packages = subprocess.run(
        [*go, "list", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./..."],
        check=True, capture_output=True, text=True,
    ).stdout.split()
    binaries = {}
    with open(out / "build.log", "w") as log:
        for package in packages:
            name = (package.removeprefix(MODULE).strip("/").replace("/", "-") or "gosnowflake") + ".test"
            subprocess.run([*go, "test", "-c", "-o", f"{BIN_MOUNT}/{name}", package], check=True, stdout=log, stderr=subprocess.STDOUT)
            binaries[package] = bin_dir / name
    return binaries


def environment(ctx) -> dict[str, str]:
    env = dict(
        HOME="/tmp",
        SKIP_SETUP="true",
        SNOWFLAKE_TEST_PROTOCOL=ctx.endpoint.protocol,
        SNOWFLAKE_TEST_HOST=ctx.endpoint.host,
        SNOWFLAKE_TEST_PORT=str(ctx.endpoint.port),
        SNOWFLAKE_TEST_ACCOUNT=ctx.account.account,
        SNOWFLAKE_TEST_USER=ctx.account.user,
        SNOWFLAKE_TEST_AUTHENTICATOR="SNOWFLAKE_JWT",
        SNOWFLAKE_TEST_PRIVATE_KEY=KEY_IN_CONTAINER,
        SNOWFLAKE_TEST_ROLE=ctx.account.role,
        SNOWFLAKE_TEST_WAREHOUSE=ctx.account.warehouse,
        SNOWFLAKE_TEST_DATABASE=ctx.account.database,
    )
    if ctx.endpoint.ca_file:
        env["SSL_CERT_FILE"] = CA_FILE_IN_CONTAINER
    return env


def listed(start, binary: pathlib.Path, directory: pathlib.Path, variables: dict[str, str], name: str) -> list[str]:
    listing = start(name, binary, directory, variables, ["-test.list", ".*"], cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    listing.check_returncode()
    names = listing.stdout.split()
    return sorted(test for test in names if test.startswith("Test"))


def excluded(directory: pathlib.Path) -> set[str]:
    names = set(EXCLUDED)
    for path in directory.glob("*_test.go"):
        names.update(m.group(1) for m in TOP_LEVEL_TEST.finditer(path.read_text()) if any(pattern.search(m.group(2)) for pattern in (WIREMOCK, STRUCTURED_TYPES, OFFLINE_AUTHENTICATE)))
    return names


def test_id(package: str, test: str) -> str:
    return "gosnowflake" + package.removeprefix(MODULE) + "::" + test


def tail(path: pathlib.Path, lines: int = 15) -> str:
    return "\n".join(path.read_text().splitlines()[-lines:])


def execute(ctx, start, package, binary, directory, tests, variables, name, redact, timeout) -> dict[str, str]:
    args = ["-test.v=test2json", "-test.count=1", f"-test.timeout={timeout}", "-test.run", "^(" + "|".join(tests) + ")$"]
    binary_run = start(name, binary, directory, variables, args, cwd=directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    raw = binary_run.stdout
    # test2json splits long output lines into 1 KiB events, so the key is removed before framing.
    framed = subprocess.run(
        ["go", "tool", "test2json", "-p", package], input=redact(raw.decode(errors="replace")).encode(),
        cwd=directory, stdout=subprocess.PIPE, check=True,
    ).stdout.decode()
    outcomes: dict[str, str] = {}
    package_result = None
    started: set[str] = set()
    with open(ctx.out / f"{name}.jsonl", "w") as events, open(ctx.out / f"{name}.log", "w") as log:
        for line in framed.splitlines(keepends=True):
            events.write(line)
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                log.write(line)
                continue
            if event.get("Action") == "output":
                log.write(event.get("Output", ""))
            elif event.get("Test") and event.get("Action") == "run":
                if test_id(package, event["Test"]) in started:
                    raise RuntimeError(f"{name}: two tests share the id {test_id(package, event['Test'])}")
                started.add(test_id(package, event["Test"]))
            elif event.get("Test") and event.get("Action") in ACTIONS:
                outcomes[test_id(package, event["Test"])] = ACTIONS[event["Action"]]
            elif not event.get("Test") and event.get("Action") in ("pass", "fail"):
                package_result = event["Action"]
    log = ctx.out / (name + ".log")
    lines = [line.strip("\x16").strip() for line in raw.decode(errors="replace").splitlines() if line.strip("\x16").strip()]
    raw_result = {"PASS": "pass", "FAIL": "fail"}.get(lines[-1] if lines else "")
    failed = "failed" in outcomes.values()
    expected = {0: ("pass", False), 1: ("fail", True)}.get(binary_run.returncode)
    if not outcomes or raw_result is None or package_result != raw_result or (raw_result, failed) != expected:
        raise RuntimeError(f"{name} did not finish (exit {binary_run.returncode}, package result {raw_result}, a test failed: {failed}); see {log}")
    unfinished = sorted(started - outcomes.keys())
    if unfinished:
        raise RuntimeError(f"{name} started {', '.join(unfinished)} without a result; see {log}")
    missing = [test for test in tests if test_id(package, test) not in outcomes]
    if missing:
        raise RuntimeError(f"{name} finished without reporting {', '.join(missing)}; see {log}")
    return outcomes


def failures(out: pathlib.Path) -> dict[str, list[str]]:
    """Each test's reported lines (file.go:line messages and panics) with its subtests', from the retained test2json events."""
    own: dict[str, list[str]] = {}
    for path in sorted(out.glob("*.jsonl")):
        for line in path.read_text().splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not (event.get("Test") and event.get("Action") == "output"):
                continue
            reported = own.setdefault(test_id(event.get("Package", MODULE), event["Test"]), [])
            text = event.get("Output", "")
            if REPORTED_LINE.match(text):
                reported.append(text.strip())
            elif reported and text.strip() and not STATUS_LINE.match(text):
                reported[-1] += "\n" + text.strip()
    return {test: [text for other, lines in own.items() if other == test or other.startswith(test + "/") for text in lines] for test in own}
