"""snowflake-sdk (Node.js): the driver's own integration tests, run from its source tree.

The tagged release is cloned and its development dependencies are installed with npm as they
resolved on the release day. Mocha runs every file in test/integration in its own process and its
own throwaway schema, six at a time, with the driver's own 180-second per-test timeout and no
retries, so flakiness stays visible. A small mocha reporter records each test's outcome. The
driver's hang web server, which some HTTP client and OCSP tests expect on port 12345, runs beside
them as it does in the driver's CI.

Not run: test/integration/wiremock and the tests in EXCLUDED, which only talk to a local WireMock
server or create databases, and tests that share their full title with another test, so their
outcomes cannot be told apart.
"""

import concurrent.futures
import contextlib
import json
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import threading
import time

from harness import account as accounts
from harness import endpoint as endpoints
from harness import results

VERSION = "3.4.1"
RELEASED = "2026-10-27T00:00:00Z"
REPOSITORY = "https://github.com/snowflakedb/snowflake-connector-nodejs"
NODE_HOME = "/opt/homebrew/opt/node@22"
MOCHA = "node_modules/mocha/bin/mocha.js"
REPORTER = pathlib.Path(__file__).resolve().parent / "nodejs_reporter.js"
TEST_DIR = "test/integration"
WORKERS = 6
DEADLINE_SECONDS = 12 * 60
HANG_SERVER_PORT = 12345
PREFLIGHT = "testConnection.js::Connection test > Simple Connect"
SETUP_HOOKS = ("beforeAll", "beforeEach")

EXCLUDED = {
    "testInbandTelemetry.ts": "only talks to a local WireMock server",
    "testLoginRequestBody.ts": "only talks to a local WireMock server",
    "testHTAP.ts::Query Context Cache": "creates databases",
    "testHTAP.ts::Query Context Cache on failed query": "only talks to a local WireMock server",
    "testPutSmkIdStringConversion.ts::smkId patching in PUT statements > wiremock environment": "only talks to a local WireMock server",
    "testConnectionWithOCSP.js::Connection with OCSP test > Proxy environment": "needs a WireMock proxy in front of the endpoint",
    "testOcsp.js::Test setup ocsp server url > test is valid": "two tests share this title",
    "testStructuredType.js::Test Structured types > test object > test object all types": "two tests share this title",
}


def run(ctx) -> dict[str, str]:
    source = checkout(ctx.cache / f"snowflake-connector-nodejs-{VERSION}", ctx.cache / "npm-cache", ctx.out / "install.log")
    redact = accounts.redactor(ctx.account.private_key_path)
    home = ctx.out / "home"
    home.mkdir()
    env = environment(ctx, home)
    selected = select(listed(source, env, redact, ctx.out))
    schemas = {file: f"CONFORMANCE_NODEJS_{ctx.run_id}_{pathlib.PurePath(file).stem.upper()}" for file in selected}
    preflight_file = PREFLIGHT.split("::")[0]
    preflight = {preflight_file: {PREFLIGHT: selected[preflight_file][PREFLIGHT]}}
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        region = cursor.execute("SELECT CURRENT_REGION()").fetchone()[0]
        before = schema_names(cursor, ctx.account.database)
        try:
            for schema in schemas.values():
                cursor.execute(f'CREATE SCHEMA "{ctx.account.database}"."{schema}"')
            env["CLOUD_PROVIDER"] = region.split("_", 1)[0]
            with hang_server(source, ctx.out / "hang-server.log"):
                if run_files(ctx, source, env, preflight, schemas, redact, 180, "preflight").get(PREFLIGHT) != "passed":
                    log = ctx.out / "preflight" / f"{pathlib.PurePath(preflight_file).stem}.log"
                    raise RuntimeError(f"snowflake-sdk cannot connect through {ctx.endpoint.label}; {log} ends with:\n{tail(log)}")
                return run_files(ctx, source, env, selected, schemas, redact, DEADLINE_SECONDS, "tests")
        finally:
            for schema in schemas.values():
                cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}"')
            leftover = sorted(schema_names(cursor, ctx.account.database) - before)
            (ctx.out / "leftover-schemas.txt").write_text("".join(f"{name}\n" for name in leftover))
            if leftover:
                print(f"nodejs: schemas that appeared in {ctx.account.database} during the run and remain: {', '.join(leftover)}")


def checkout(source: pathlib.Path, npm_cache: pathlib.Path, log: pathlib.Path) -> pathlib.Path:
    if not source.exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", f"v{VERSION}", REPOSITORY, str(source)], check=True)
    if not (source / MOCHA).exists():
        env = dict(os.environ, PATH=f"{NODE_HOME}/bin:{os.environ['PATH']}")
        with log.open("w") as out:
            done = subprocess.run(
                ["npm", "install", "--ignore-scripts", "--no-audit", "--no-fund", f"--before={RELEASED}", f"--cache={npm_cache}"],
                cwd=source, env=env, stdout=out, stderr=subprocess.STDOUT,
            )
        if done.returncode:
            raise RuntimeError(f"npm could not install snowflake-sdk {VERSION}'s test dependencies; see {log}")
    return source


def environment(ctx, home: pathlib.Path) -> dict[str, str]:
    account, endpoint = ctx.account, ctx.endpoint
    proxies = {"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy", "RUN_MANUAL_TESTS_ONLY"}
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SNOWFLAKE_", "SF_", "NODE_")) and k not in proxies}
    env.update(
        PATH=f"{NODE_HOME}/bin:{os.environ['PATH']}",
        HOME=str(home),
        TZ="UTC",
        SNOWFLAKE_TEST_PROTOCOL=endpoint.protocol,
        SNOWFLAKE_TEST_HOST=endpoint.host,
        SNOWFLAKE_TEST_PORT=str(endpoint.port),
        SNOWFLAKE_TEST_ACCOUNT=account.account,
        SNOWFLAKE_TEST_USER=account.user,
        SNOWFLAKE_TEST_AUTHENTICATOR="SNOWFLAKE_JWT",
        SNOWFLAKE_TEST_PRIVATE_KEY_FILE=account.private_key_path,
        SNOWFLAKE_TEST_ROLE=account.role,
        SNOWFLAKE_TEST_WAREHOUSE=account.warehouse,
        SNOWFLAKE_TEST_DATABASE=account.database,
    )
    env.update(endpoints.node_trust_env(endpoint))
    return env


def test_id(file: str, title_path) -> str:
    return f"{file}::{' > '.join(title_path)}"


def listed(source: pathlib.Path, env, redact, out: pathlib.Path) -> dict[str, list[tuple[str, list[str]]]]:
    files = sorted(str(p.relative_to(source)) for p in (source / TEST_DIR).glob("*") if p.suffix in (".js", ".ts"))
    events = out / "list.jsonl"
    done = subprocess.run(
        ["node", MOCHA, "--dry-run", "--retries", "0", "--exit", "--reporter", str(REPORTER), *files],
        cwd=source, env=dict(env, SUPERHEAVY_MOCHA_EVENTS=str(events)), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    (out / "list.log").write_text(redact(done.stdout.decode(errors="replace")))
    records = [json.loads(line) for line in events.read_text().splitlines()] if events.exists() else []
    if done.returncode or not any(r.get("end") for r in records):
        raise RuntimeError(f"mocha could not list snowflake-sdk's tests (exit {done.returncode}); see {out / 'list.log'}")
    tests: dict[str, list[tuple[str, list[str]]]] = {}
    for r in records:
        if not r.get("end"):
            file = str(pathlib.PurePosixPath(r["file"]).relative_to(TEST_DIR))
            tests.setdefault(file, []).append((test_id(file, r["titlePath"]), r["titlePath"]))
    return tests


def select(tests: dict[str, list[tuple[str, list[str]]]]) -> dict[str, dict[str, list[str]]]:
    used = set()
    selected: dict[str, dict[str, list[str]]] = {}
    for file, found in tests.items():
        for test, title_path in found:
            key = next((k for k in EXCLUDED if k in (file, test) or test.startswith(k + " > ")), None)
            if key:
                used.add(key)
                continue
            if test in selected.get(file, {}):
                raise RuntimeError(f"two snowflake-sdk tests share the id {test}")
            selected.setdefault(file, {})[test] = title_path
    stale = sorted(set(EXCLUDED) - used)
    if stale:
        raise RuntimeError(f"exclusions that match no snowflake-sdk {VERSION} test: {', '.join(stale)}")
    return selected


def exactly(title_paths) -> str:
    return "^(?:" + "|".join(re.sub(r"[.*+?^${}()|[\]\\/]", r"\\\g<0>", " ".join(t)) for t in title_paths) + ")$"


def run_files(ctx, source: pathlib.Path, env, jobs: dict[str, dict[str, list[str]]], schemas: dict[str, str], redact, timeout: float, label: str) -> dict[str, str]:
    logs = ctx.out / label
    logs.mkdir()
    deadline = time.monotonic() + timeout
    lock = threading.Lock()
    processes: list[subprocess.Popen] = []
    stopping = threading.Event()

    def one(file: str, tests: dict[str, list[str]]) -> dict[str, str]:
        stem = pathlib.PurePath(file).stem
        events, log = logs / f"{stem}.jsonl", logs / f"{stem}.log"
        command = ["node", MOCHA, "--retries", "0", "--exit", "--reporter", str(REPORTER), "--grep", exactly(tests.values()), f"{TEST_DIR}/{file}"]
        with lock:
            if stopping.is_set():
                return {}
            process = subprocess.Popen(
                command, cwd=source, env=dict(env, SNOWFLAKE_TEST_SCHEMA=schemas[file], SUPERHEAVY_MOCHA_EVENTS=str(events)),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True,
            )
            processes.append(process)
        try:
            output, _ = process.communicate(timeout=max(0.0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            kill(process)
            output, _ = process.communicate()
            log.write_text(redact(output.decode(errors="replace")))
            raise RuntimeError(f"{file} was still running at the {timeout / 60:.0f} minute deadline; see {log}")
        log.write_text(redact(output.decode(errors="replace")))
        return outcomes(file, tests, events, process.returncode, log)

    pool = concurrent.futures.ThreadPoolExecutor(WORKERS)
    try:
        found: dict[str, str] = {}
        for future in concurrent.futures.as_completed([pool.submit(one, file, tests) for file, tests in jobs.items()]):
            found.update(future.result())
        return found
    finally:
        with lock:
            stopping.set()
            for process in processes:
                kill(process)
        pool.shutdown(wait=True, cancel_futures=True)
        for process in processes:
            process.wait()


def outcomes(file: str, tests: dict[str, list[str]], events: pathlib.Path, code: int, log: pathlib.Path) -> dict[str, str]:
    records = [json.loads(line) for line in events.read_text().splitlines()] if events.exists() else []
    ends = [r for r in records if r.get("end")]
    if not ends or code != min(ends[0]["failures"], 255):
        raise RuntimeError(f"mocha did not finish {file} (exit {code}); see {log}")
    by_path = {tuple(title_path): test for test, title_path in tests.items()}
    found: dict[str, str] = {}
    broken = []
    teardown = []
    for r in records:
        if r.get("end"):
            continue
        if r["hook"] and r.get("phase") not in SETUP_HOOKS:
            teardown.append(" > ".join(r["titlePath"]) or "the root suite")
            continue
        if r["hook"]:
            broken.append(tuple(r["titlePath"]))
            continue
        test = by_path.get(tuple(r["titlePath"]))
        if test is None:
            raise RuntimeError(f"{file} reported {' > '.join(r['titlePath'])}, which was not selected; see {log}")
        found[test] = results.worse(found.get(test), r["outcome"])
    if teardown:
        raise RuntimeError(f"{file}: a teardown hook failed in {', '.join(teardown)}, which no test result accounts for; see {log}")
    reported = set(found)
    unexplained = []
    for suite in broken:
        cut_short = [test for test, title_path in tests.items() if test not in reported and tuple(title_path[: len(suite)]) == suite]
        if not cut_short:
            unexplained.append(" > ".join(suite) or "the root suite")
        found.update(dict.fromkeys(cut_short, "error"))
    if unexplained:
        raise RuntimeError(f"{file}: a hook failed in {', '.join(unexplained)} after every test it covers had reported, so the exit is not explained by a test; see {log}")
    missing = sorted(set(tests) - set(found))
    if missing:
        raise RuntimeError(f"{file} finished without reporting {', '.join(missing)}; see {log}")
    return found


def kill(process: subprocess.Popen) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


@contextlib.contextmanager
def hang_server(source: pathlib.Path, log_path: pathlib.Path):
    with socket.socket() as probe:
        if probe.connect_ex(("127.0.0.1", HANG_SERVER_PORT)) == 0:
            raise RuntimeError(f"port {HANG_SERVER_PORT}, where snowflake-sdk's tests expect their hang web server, is in use")
    with log_path.open("w") as log:
        process = subprocess.Popen(
            [sys.executable, "-I", "ci/container/hang_webserver.py", str(HANG_SERVER_PORT)],
            cwd=source, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 10
            while True:
                with socket.socket() as probe:
                    if probe.connect_ex(("127.0.0.1", HANG_SERVER_PORT)) == 0:
                        break
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f"snowflake-sdk's hang web server did not start; see {log_path}")
                time.sleep(0.1)
            yield
        finally:
            kill(process)
            process.wait()


def schema_names(cursor, database: str) -> set[str]:
    return {row[1] for row in cursor.execute(f'SHOW TERSE SCHEMAS IN DATABASE "{database}"').fetchall()}


def tail(path: pathlib.Path, lines: int = 15) -> str:
    return "\n".join(path.read_text().splitlines()[-lines:])
