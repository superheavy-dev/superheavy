"""snowflake-connector-python: the connector's own live tests, run from its source tree.

Since 5.0 the connector is built from the snowflakedb/drivers repository on a Rust core, and its
tests live under python/tests there. The published wheel is installed with its test and pandas
extras into a Python 3.12 venv, and pytest runs tests/integ and tests/e2e from the release tag with
the connector's own defaults (markers "not flaky and not requires_no_mfa and not slow", a
120-second timeout per test) except that failing tests are not rerun, so flakiness stays visible.

Excluded: unit tests and tests that only talk to WireMock or a mocked core (they never reach the
endpoint), and tests that create databases. superheavy_selection.py names them exactly.
"""

import datetime
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

from harness import account as accounts
from harness import results

VERSION = "5.2.0"
REPOSITORY = "https://github.com/snowflakedb/drivers"
TAG = f"snowflake-connector-python/{VERSION}"
SPARSE_PATHS = ("/python/", "/scripts/", "/tests/test_data/")
PYTHON = "3.12"
TEST_PATHS = ("tests/integ", "tests/e2e")
WORKERS = 8
PLUGIN_DIR = pathlib.Path(__file__).resolve().parent / "python_connector_plugin"
CLIENT_SCHEMA_PATTERNS = (r"TEST_SCHEMA_[0-9A-F]{32}", r"TEST_SCHEMA_\d{13}", r"test-dashed-schema.*")

CREATE_SCHEMA = """
import json, sys
import snowflake.connector
params = json.load(open(sys.argv[1]))["testconnection"]
connect = dict(
    account=params["SNOWFLAKE_TEST_ACCOUNT"], user=params["SNOWFLAKE_TEST_USER"],
    host=params["SNOWFLAKE_TEST_HOST"], port=params["SNOWFLAKE_TEST_PORT"], protocol=params["SNOWFLAKE_TEST_PROTOCOL"],
    authenticator="SNOWFLAKE_JWT", private_key_file=params["SNOWFLAKE_TEST_PRIVATE_KEY_FILE"],
    role=params["SNOWFLAKE_TEST_ROLE"], warehouse=params["SNOWFLAKE_TEST_WAREHOUSE"], database=params["SNOWFLAKE_TEST_DATABASE"],
)
if len(sys.argv) > 2:
    connect["extra_root_store_path"] = sys.argv[2]
with snowflake.connector.connect(**connect) as connection:
    connection.cursor().execute(f'CREATE SCHEMA "{params["SNOWFLAKE_TEST_SCHEMA"]}"')
"""


def run(ctx) -> dict[str, str]:
    source = checkout(ctx.cache / f"snowflake-drivers-{VERSION}")
    python = venv(ctx.cache / f"python-connector-{VERSION}-venv")
    schema = f"CONFORMANCE_PYTHON_CONNECTOR_{ctx.run_id}"
    junit = ctx.out / "junit.xml"
    env = {k: v for k, v in os.environ.items() if not k.startswith("SNOWFLAKE_")}
    env["PYTHONPATH"] = str(PLUGIN_DIR)
    if ctx.endpoint.ca_file:
        env["SUPERHEAVY_CONFORMANCE_CA_FILE"] = ctx.endpoint.ca_file
    with tempfile.TemporaryDirectory() as tmp:
        parameters = pathlib.Path(tmp) / "parameters.json"
        parameters.write_text(json.dumps({"testconnection": test_parameters(ctx, schema)}))
        env["PARAMETER_PATH"] = str(parameters)
        started = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1)
        try:
            preflight = subprocess.run(
                [python, "-c", CREATE_SCHEMA, parameters, *([ctx.endpoint.ca_file] if ctx.endpoint.ca_file else [])],
                env=env, capture_output=True, text=True,
            )
            (ctx.out / "preflight.log").write_text(preflight.stdout + preflight.stderr)
            if preflight.returncode:
                reason = preflight.stderr.strip().splitlines()[-1] if preflight.stderr.strip() else f"exit {preflight.returncode}"
                raise RuntimeError(f"cannot connect through {ctx.endpoint.label}: {reason}")
            with open(ctx.out / "pytest.log", "w") as log:
                code = subprocess.run(
                    [python, "-m", "pytest", *TEST_PATHS, "-p", "superheavy_selection", "-n", str(WORKERS),
                     "--reruns", "0", f"--junitxml={junit}"],
                    cwd=source / "python", env=env, stdout=log, stderr=subprocess.STDOUT,
                ).returncode
        finally:
            drop_schemas(ctx.account, schema, started)
    if code not in (0, 1) or not junit.exists():
        raise RuntimeError(f"pytest exited with {code}; see {ctx.out / 'pytest.log'}")
    return results.from_junit([junit])


def failure_text(out: pathlib.Path) -> dict[str, str]:
    return results.junit_failure_text([out / "junit.xml"])


def test_parameters(ctx, schema: str) -> dict[str, str]:
    return {
        "SNOWFLAKE_TEST_ACCOUNT": ctx.account.account,
        "SNOWFLAKE_TEST_USER": ctx.account.user,
        "SNOWFLAKE_TEST_PRIVATE_KEY_FILE": ctx.account.private_key_path,
        "SNOWFLAKE_TEST_ROLE": ctx.account.role,
        "SNOWFLAKE_TEST_WAREHOUSE": ctx.account.warehouse,
        "SNOWFLAKE_TEST_DATABASE": ctx.account.database,
        "SNOWFLAKE_TEST_SCHEMA": schema,
        "SNOWFLAKE_TEST_HOST": ctx.endpoint.host,
        "SNOWFLAKE_TEST_PORT": str(ctx.endpoint.port),
        "SNOWFLAKE_TEST_PROTOCOL": ctx.endpoint.protocol,
    }


def checkout(path: pathlib.Path) -> pathlib.Path:
    if not (path / ".git").exists():
        subprocess.run(["git", "clone", "--quiet", "--filter=blob:none", "--no-checkout", REPOSITORY, path], check=True)
        subprocess.run(["git", "-C", path, "sparse-checkout", "set", "--no-cone", *SPARSE_PATHS], check=True)
    git = ["git", "-C", path]
    tag = f"refs/tags/{TAG}"
    if subprocess.run([*git, "rev-parse", "--verify", "--quiet", f"{tag}^{{commit}}"], capture_output=True).returncode:
        subprocess.run([*git, "fetch", "--quiet", "origin", f"{tag}:{tag}"], check=True)
    subprocess.run([*git, "checkout", "--quiet", "--detach", tag], check=True)
    return path


def venv(path: pathlib.Path) -> pathlib.Path:
    python = path / "bin" / "python"
    if not python.exists():
        subprocess.run(["uv", "venv", "--quiet", "--python", PYTHON, path], check=True)
    subprocess.run(
        ["uv", "pip", "install", "--quiet", "--python", python, f"snowflake-connector-python[test,pandas]=={VERSION}"],
        check=True,
    )
    return python


def drop_schemas(account: accounts.Account, schema: str, since) -> None:
    leftover = re.compile("|".join(CLIENT_SCHEMA_PATTERNS))
    with accounts.connect(account) as connection:
        cursor = connection.cursor()
        cursor.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        for row in cursor.execute(f'SHOW SCHEMAS IN DATABASE "{account.database}"').fetchall():
            name, created_on = row[1], row[0]
            if created_on >= since and leftover.fullmatch(name):
                print(f"dropping {name}, left by a client test", file=sys.stderr)
                cursor.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
