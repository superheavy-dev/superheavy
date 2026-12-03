"""The Go driver's own test suite (github.com/snowflakedb/gosnowflake) at a pinned release.

The root package's tests run in SHARDS processes at once, each in its own throwaway schema, and the
other packages run beside them. Not run: tests in EXCLUDED, tests that only talk to a local
WireMock server, and structured-type tests, which set session parameters that only Snowflake's own
test accounts accept and then fail or hang.
"""

import base64
import concurrent.futures
import json
import os
import pathlib
import re
import subprocess
import sys

from harness import account as accounts

VERSION = "v2.4.0"
REPOSITORY = "https://github.com/snowflakedb/gosnowflake"
MODULE = "github.com/snowflakedb/gosnowflake/v2"
SHARDS = 8
TIMEOUT = "6m"
PREFLIGHT = "TestPing"

EXCLUDED = {
    "TestConnIsCleanAfterClose": "creates a database",
    "TestHTAPOptimizations": "creates databases and a warehouse",
    "TestHybridTablesE2E": "creates databases",
    "TestLoadS3": "switches to SYSADMIN and creates a database and a warehouse",
    "TestPutLoadFromUserStage": "switches to SYSADMIN and creates a database and a warehouse",
    "TestPutLocalFile": "switches to SYSADMIN and creates a database and a warehouse",
    "TestSetAndGetCredential": "writes to the macOS login keychain, which waits on a password dialog",
    "TestUnitDownloadWithInvalidLocalPath": "switches to SYSADMIN",
    "TestUnitIsInValidityRange": "an offline unit test whose subtest names embed the current time, so no two runs share test ids",
}

WIREMOCK = re.compile(r"(?<![\"\w])(?:wiremock|wiremockHTTPS)\.|\bnewWiremockMapping\(")
STRUCTURED_TYPES = re.compile(r"\.(?:enableStructuredTypes\w*|forceNativeArrow)\(|\bforAllStructureTypeFormats\(")
TOP_LEVEL_TEST = re.compile(r"^func (Test\w+)\(t \*testing\.T\) \{\n(.*?)^\}", re.S | re.M)
ACTIONS = {"pass": "passed", "fail": "failed", "skip": "skipped"}


def run(ctx) -> dict[str, str]:
    if ctx.endpoint.ca_file and sys.platform == "darwin":
        raise RuntimeError("Go on macOS takes TLS trust only from the system keychain and ignores SSL_CERT_FILE")
    source = checkout(ctx.cache)
    binaries = build(source, ctx.cache / "gosnowflake-bin" / VERSION, ctx.out)
    redact = redactor(ctx.account.private_key_path)
    schemas = [f"GOSNOWFLAKE_{ctx.run_id}_{shard}" for shard in range(SHARDS)]
    base = environment(ctx)

    jobs = []
    for package, binary in binaries.items():
        directory = source / package.removeprefix(MODULE).lstrip("/")
        skip = excluded(directory)
        tests = [t for t in listed(binary, directory, base) if t not in skip]
        if package == MODULE:
            for shard, schema in enumerate(schemas):
                jobs.append((package, binary, directory, tests[shard::SHARDS], dict(base, SNOWFLAKE_TEST_SCHEMA=schema), f"root-{shard}"))
        elif tests:
            name = package.removeprefix(MODULE + "/").replace("/", "-")
            jobs.append((package, binary, directory, tests, dict(base, SNOWFLAKE_TEST_SCHEMA=schemas[0]), name))

    outcomes: dict[str, str] = {}
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        try:
            for schema in schemas:
                cursor.execute(f'CREATE SCHEMA "{ctx.account.database}"."{schema}"')
            preflight = execute(ctx, MODULE, binaries[MODULE], source, [PREFLIGHT], dict(base, SNOWFLAKE_TEST_SCHEMA=schemas[0]), "preflight", redact, "3m")
            if preflight[test_id(MODULE, PREFLIGHT)] != "passed":
                log = ctx.out / "preflight.log"
                raise RuntimeError(f"{PREFLIGHT} did not pass through {ctx.endpoint.label}; {log} ends with:\n{tail(log)}")
            with concurrent.futures.ThreadPoolExecutor(len(jobs)) as pool:
                for result in pool.map(lambda job: execute(ctx, *job, redact, TIMEOUT), jobs):
                    outcomes.update(result)
        finally:
            for schema in schemas:
                cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}"')
    return outcomes


def checkout(cache: pathlib.Path) -> pathlib.Path:
    source = cache / f"gosnowflake-{VERSION}"
    if not (source / "go.mod").exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", VERSION, REPOSITORY, str(source)], check=True)
    return source


def build(source: pathlib.Path, bin_dir: pathlib.Path, out: pathlib.Path) -> dict[str, pathlib.Path]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    packages = subprocess.run(
        ["go", "list", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./..."],
        cwd=source, check=True, capture_output=True, text=True,
    ).stdout.split()
    binaries = {}
    with open(out / "build.log", "w") as log:
        for package in packages:
            binary = bin_dir / ((package.removeprefix(MODULE).strip("/").replace("/", "-") or "gosnowflake") + ".test")
            subprocess.run(["go", "test", "-c", "-o", str(binary), package], cwd=source, check=True, stdout=log, stderr=subprocess.STDOUT)
            binaries[package] = binary
    return binaries


def environment(ctx) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SNOWFLAKE_", "GITHUB_", "JENKINS_", "WIREMOCK_", "RUN_AUTH_TESTS"))}
    env.update(
        SKIP_SETUP="true",
        SNOWFLAKE_TEST_PROTOCOL=ctx.endpoint.protocol,
        SNOWFLAKE_TEST_HOST=ctx.endpoint.host,
        SNOWFLAKE_TEST_PORT=str(ctx.endpoint.port),
        SNOWFLAKE_TEST_ACCOUNT=ctx.account.account,
        SNOWFLAKE_TEST_USER=ctx.account.user,
        SNOWFLAKE_TEST_AUTHENTICATOR="SNOWFLAKE_JWT",
        SNOWFLAKE_TEST_PRIVATE_KEY=ctx.account.private_key_path,
        SNOWFLAKE_TEST_ROLE=ctx.account.role,
        SNOWFLAKE_TEST_WAREHOUSE=ctx.account.warehouse,
        SNOWFLAKE_TEST_DATABASE=ctx.account.database,
    )
    if ctx.endpoint.ca_file:
        env["SSL_CERT_FILE"] = ctx.endpoint.ca_file
    return env


def listed(binary: pathlib.Path, directory: pathlib.Path, env: dict[str, str]) -> list[str]:
    names = subprocess.run([str(binary), "-test.list", ".*"], cwd=directory, env=env, check=True, capture_output=True, text=True).stdout.split()
    return sorted(name for name in names if name.startswith("Test"))


def excluded(directory: pathlib.Path) -> set[str]:
    names = set(EXCLUDED)
    for path in directory.glob("*_test.go"):
        names.update(m.group(1) for m in TOP_LEVEL_TEST.finditer(path.read_text()) if WIREMOCK.search(m.group(2)) or STRUCTURED_TYPES.search(m.group(2)))
    return names


def redactor(private_key_path: str):
    pem = pathlib.Path(private_key_path).read_text()
    der = base64.b64decode("".join(line for line in pem.splitlines() if line and not line.startswith("-----")))
    url_safe = base64.urlsafe_b64encode(der).decode()
    secrets = (url_safe, url_safe.replace("=", "%3D"), base64.b64encode(der).decode())

    def redact(text: str) -> str:
        for secret in secrets:
            text = text.replace(secret, "<private key>")
        return text

    return redact


def test_id(package: str, test: str) -> str:
    return "gosnowflake" + package.removeprefix(MODULE) + "::" + test


def tail(path: pathlib.Path, lines: int = 15) -> str:
    return "\n".join(path.read_text().splitlines()[-lines:])


def execute(ctx, package, binary, directory, tests, env, name, redact, timeout) -> dict[str, str]:
    command = [
        str(binary), "-test.v=test2json", "-test.count=1", f"-test.timeout={timeout}",
        "-test.run", "^(" + "|".join(tests) + ")$",
    ]
    binary_run = subprocess.run(command, cwd=directory, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    raw = binary_run.stdout
    # test2json splits long output lines into 1 KiB events, so the key is removed before framing.
    framed = subprocess.run(
        ["go", "tool", "test2json", "-p", package], input=redact(raw.decode(errors="replace")).encode(),
        cwd=directory, env=env, stdout=subprocess.PIPE, check=True,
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
    if binary_run.returncode not in (0, 1) or package_result is None or not outcomes:
        raise RuntimeError(f"{name} did not finish (exit {binary_run.returncode}); see {ctx.out / (name + '.log')}")
    missing = [test for test in tests if test_id(package, test) not in outcomes]
    if missing:
        raise RuntimeError(f"{name} finished without reporting {', '.join(missing)}; see {ctx.out / (name + '.log')}")
    return outcomes
