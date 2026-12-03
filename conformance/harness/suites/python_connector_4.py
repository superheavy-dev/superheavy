"""snowflake-connector-python 4.x: the last release line before the Rust core, run from its own tests.

The published 4.7.5 wheel is installed with its development extras into a Python 3.12 venv, and
pytest runs test/integ from the v4.7.5 tag the way the connector's integ CI environment does: the
marker filter "integ and not sso and not pandas and not lambda and not aio", the asyncio tests
ignored, pytest-xdist workers, and the expectations its public CI sets for a public deployment. Failing tests are not rerun, including those the connector marks
flaky, so flakiness stays visible. Tests marked for one cloud run only on the account's cloud.

Excluded: tests that only talk to WireMock or a local MITM proxy (they never reach the endpoint),
and tests that create databases or users. superheavy_selection.py names them exactly. Tests that
need an admin connection, AWS keys or Snowflake's internal deployment skip themselves.
"""

import collections
import contextlib
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import threading
import xml.etree.ElementTree as ET

from harness import account as accounts
from harness import results

VERSION = "4.7.5"
REPOSITORY = "https://github.com/snowflakedb/snowflake-connector-python"
PYTHON = "3.12"
WORKERS = 8
MARKERS = "integ and not sso and not pandas and not lambda and not aio"
TEST_TIMEOUT_SECONDS = 300
DEADLINE_SECONDS = 16 * 60
PLUGIN_DIR = pathlib.Path(__file__).resolve().parent / "python_connector_4_plugin"
INFRASTRUCTURE_ENV = ("SNOWFLAKE_", "SF_", "GITHUB_", "JENKINS_", "RUN_AUTH_TESTS", "RUN_WIF_TESTS", "USE_PASSWORD",
                      "PYTEST_", "REQUESTS_CA_BUNDLE", "SSL_CERT_FILE", "cloud_provider", "AWS_")
CLIENT_SCHEMA_PATTERNS = (r"python_connector_tests_\w+", r"GH_JOB_\w+")
OTHER_RUNS = re.compile(r"(?!CONFORMANCE_PYTHON_CONNECTOR_4_)(CONFORMANCE|GOSNOWFLAKE)_\w*\d{14}")

PREFLIGHT = """
import json, sys
import snowflake.connector
params = json.load(open(sys.argv[1]))
with snowflake.connector.connect(**params, login_timeout=60) as connection:
    print(connection.cursor().execute("SELECT CURRENT_REGION()").fetchone()[0])
"""


def run(ctx) -> dict[str, str]:
    source = checkout(ctx.cache / f"snowflake-connector-python-{VERSION}")
    python = venv(ctx.cache / f"python-connector-{VERSION}-venv")
    schema = f"CONFORMANCE_PYTHON_CONNECTOR_4_{ctx.run_id}"
    redact = accounts.redactor(ctx.account.private_key_path)
    env = {k: v for k, v in os.environ.items() if not k.startswith(INFRASTRUCTURE_ENV)}
    env.update(PYTHONPATH=str(PLUGIN_DIR), TZ="UTC", SUPERHEAVY_CONFORMANCE_SCHEMA=schema)
    # snowflake-connector-python's tests take a public deployment's expectations only when GITHUB_ACTIONS is set.
    env["GITHUB_ACTIONS"] = "true"
    if ctx.endpoint.ca_file:
        env["REQUESTS_CA_BUNDLE"] = ctx.endpoint.ca_file
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        before = schema_names(cursor, ctx.account.database)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp = pathlib.Path(tmp)
                parameters = tmp / "parameters.json"
                parameters.write_text(json.dumps(connection_parameters(ctx, schema)))
                (tmp / "connector-log").mkdir()
                env.update(SUPERHEAVY_CONFORMANCE_PARAMETERS=str(parameters), CLIENT_LOG_DIR_PATH_DOCKER=str(tmp / "connector-log"))
                region = preflight(ctx, python, parameters, env, redact)
                env["cloud_provider"] = region.split("_", 1)[0].lower()
                command = [
                    str(python), "-m", "pytest", "test/integ", "--ignore=test/integ/aio_it", "-m", MARKERS,
                    "-p", "superheavy_selection", "-p", "no:cacheprovider", "-n", str(WORKERS), "--reruns", "0",
                    "-o", f"timeout={TEST_TIMEOUT_SECONDS}",
                ]
                return execute(command, source, env, ctx.out, tmp, redact, DEADLINE_SECONDS)
        finally:
            cleanup(cursor, ctx.account.database, schema, before, ctx.out)


def connection_parameters(ctx, schema: str) -> dict[str, str]:
    account, endpoint = ctx.account, ctx.endpoint
    return {
        "account": account.account,
        "user": account.user,
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": account.private_key_path,
        "role": account.role,
        "warehouse": account.warehouse,
        "database": account.database,
        "schema": schema,
        "host": endpoint.host,
        "port": str(endpoint.port),
        "protocol": endpoint.protocol,
    }


def checkout(path: pathlib.Path) -> pathlib.Path:
    if not (path / ".git").exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", f"v{VERSION}", REPOSITORY, str(path)], check=True)
    head = subprocess.run(["git", "-C", path, "describe", "--tags", "--exact-match"], capture_output=True, text=True).stdout.strip()
    if head != f"v{VERSION}":
        raise RuntimeError(f"{path} is not checked out at v{VERSION}")
    return path


def venv(path: pathlib.Path) -> pathlib.Path:
    python = path / "bin" / "python"
    if not python.exists():
        subprocess.run(["uv", "venv", "--quiet", "--python", PYTHON, path], check=True)
    subprocess.run(
        ["uv", "pip", "install", "--quiet", "--python", python, f"snowflake-connector-python[development]=={VERSION}"],
        check=True,
    )
    return python



def preflight(ctx, python: pathlib.Path, parameters: pathlib.Path, env, redact) -> str:
    try:
        done = subprocess.run([str(python), "-c", PREFLIGHT, str(parameters)], env=env, capture_output=True, text=True, timeout=180)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"cannot connect through {ctx.endpoint.label}: no answer within 180 seconds") from None
    output = redact(done.stdout + done.stderr)
    (ctx.out / "preflight.log").write_text(output)
    if done.returncode:
        lines = redact(done.stderr).strip().splitlines()
        errors = [line for line in lines if "Error:" in line] or lines or [f"exit {done.returncode}"]
        raise RuntimeError(f"cannot connect through {ctx.endpoint.label}: {errors[-1]}")
    return done.stdout.strip().splitlines()[-1]


def junit_id(nodeid: str) -> str:
    address, bracket, parameters = nodeid.partition("[")
    path, *names = address.split("::")
    return ".".join([path.removesuffix(".py").replace("/", "."), *names[:-1]]) + "::" + names[-1] + bracket + parameters


def execute(command, cwd, env, out: pathlib.Path, tmp: pathlib.Path, redact, deadline: float) -> dict[str, str]:
    junit, selected = tmp / "junit.xml", tmp / "selected.txt"
    os.mkfifo(junit)
    report = {}

    def read_report():
        with open(junit) as fifo:
            report["xml"] = redact(fifo.read())

    reader = threading.Thread(target=read_report, daemon=True)
    reader.start()
    env = dict(env, SUPERHEAVY_CONFORMANCE_SELECTED=str(selected))
    process = subprocess.Popen([*command, f"--junitxml={junit}"], cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               text=True, errors="replace", start_new_session=True)
    try:
        with open(out / "pytest.log", "w") as log:
            copier = threading.Thread(target=lambda: log.writelines(redact(line) for line in process.stdout), daemon=True)
            copier.start()
            try:
                code = process.wait(timeout=deadline)
            except subprocess.TimeoutExpired:
                raise RuntimeError(f"pytest was still running at the {deadline / 60:.0f} minute deadline; see {out / 'pytest.log'}") from None
            finally:
                stop(process)
                copier.join(timeout=10)
                if not copier.is_alive():
                    process.stdout.close()
    finally:
        if reader.is_alive():
            with contextlib.suppress(OSError):
                os.close(os.open(junit, os.O_WRONLY | os.O_NONBLOCK))
        reader.join(timeout=10)
    if code not in (0, 1) or not report.get("xml"):
        raise RuntimeError(f"pytest exited with {code} {'and' if report.get('xml') else 'without'} a JUnit report; see {out / 'pytest.log'}")
    (out / "junit.xml").write_text(report["xml"])
    crashed = re.findall(r"worker '?(gw\d+)'? crashed", (out / "pytest.log").read_text())
    if crashed:
        raise RuntimeError(f"pytest-xdist workers crashed: {', '.join(sorted(set(crashed)))}; see {out / 'pytest.log'}")
    if not selected.exists():
        raise RuntimeError(f"pytest did not list the tests it selected; see {out / 'pytest.log'}")
    expected = collections.Counter(junit_id(line) for line in selected.read_text().splitlines() if line)
    reported = collections.Counter(
        f"{case.get('classname')}::{case.get('name')}" if case.get("classname") else case.get("name", "")
        for case in ET.fromstring(report["xml"]).iter("testcase")
    )
    shared = sorted(test for test, n in (expected + reported).items() if expected[test] > 1 or reported[test] > 1)
    if shared:
        raise RuntimeError(f"two results share one test id: {', '.join(shared[:10])}")
    missing = sorted(set(expected) - set(reported))
    if missing:
        raise RuntimeError(f"{len(missing)} selected tests never reported, among them {', '.join(missing[:10])}; see {out / 'pytest.log'}")
    return results.from_junit([out / "junit.xml"])


def failure_text(out: pathlib.Path) -> dict[str, str]:
    return results.junit_failure_text([out / "junit.xml"])


def stop(process: subprocess.Popen) -> None:
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def schema_names(cursor, database: str) -> set[str]:
    return {row[1] for row in cursor.execute(f'SHOW TERSE SCHEMAS IN DATABASE "{database}"').fetchall()}


def cleanup(cursor, database: str, schema: str, before: set[str], out: pathlib.Path) -> None:
    client = re.compile("|".join(CLIENT_SCHEMA_PATTERNS), re.I)
    for name in sorted(schema_names(cursor, database) - before):
        if name.upper().startswith(schema) or client.fullmatch(name):
            cursor.execute(f'DROP SCHEMA IF EXISTS "{database}"."{name}" CASCADE')
    leftover = sorted(name for name in schema_names(cursor, database) - before if not OTHER_RUNS.match(name))
    (out / "leftover-schemas.txt").write_text("".join(f"{name}\n" for name in leftover))
    if leftover:
        print(f"python-connector-4: schemas that appeared in {database} during the run and remain: {', '.join(leftover)}", file=sys.stderr)
