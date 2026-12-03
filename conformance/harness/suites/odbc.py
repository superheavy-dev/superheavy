"""Snowflake's ODBC driver for Linux, driven through pyodbc in Docker and checked against the Python connector.

Snowflake does not publish the ODBC driver's own test suite, so these are named checks over the
generated TESTDATA tables. The driver's DEB comes from Snowflake's client repository and is pinned
by its SHA-256. The image build checks the DEB's signature against Snowflake's ODBC 4.x signing key,
which odbc_probe/ carries and SIGNING_KEY_FINGERPRINT pins, and extracts the driver only from the
verified package, without running its install scripts. It runs on unixODBC with pyodbc in the python image named in odbc_probe/Dockerfile, with
the key mounted read-only. odbc_probe/probe.py runs each check's SQL and records what the driver
returned. Expected values come from the Python connector reading the same rows directly, never
through ODBC, and the comparison happens here.

Every check runs; the whole suite finishes in about two minutes, so nothing is excluded.

Values follow the driver's conversions to ODBC C types: TIMESTAMP_LTZ in the session
time zone (UTC here), TIMESTAMP_TZ as its UTC instant with the offset dropped, VARIANT, OBJECT and
ARRAY as JSON text, and NUMBER as a decimal carrying the column's scale. Both clients see
fractional seconds to the microsecond, Python's limit.
"""

import datetime
import decimal
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import urllib.request

from harness import account as accounts
from harness import endpoint as endpoints
from harness.suites.odbc_probe import probe

VERSION = "4.4.0"
DRIVER_URL = f"https://sfc-repo.snowflakecomputing.com/odbc/linuxaarch64/{VERSION}/snowflake-odbc-{VERSION}.aarch64.deb"
DRIVER_SHA256 = "4c1ed37de9c800dd9d405d4ca31c5522f25f9e5043b13ad14532d899610f59db"
PROBE_DIR = pathlib.Path(__file__).resolve().parent / "odbc_probe"
SIGNING_KEY = PROBE_DIR / "snowflake-odbc-signing-key.asc"
SIGNING_KEY_FINGERPRINT = "6C983AB7AFE2E5951C6C47B13C98F63C9292CE02"
IMAGE = f"superheavy-conformance-odbc:{VERSION}"
KEY_IN_CONTAINER = "/run/secrets/snowflake_key.p8"
CA_IN_CONTAINER = "/run/secrets/endpoint_ca.pem"
TABLES = ("PRECISION_PAIRS", "SEMI_STRUCTURED", "TYPE_MATRIX")
PREFLIGHT_SECONDS = 180
CHECKS_SECONDS = 15 * 60
BATCH_ROWS = 200_000
BATCH_SIZE = 5_000
BATCH_SQL = (
    "SELECT ROW_NUMBER() OVER (ORDER BY SEQ8()) AS N, RANDSTR(64, N) AS S"
    f" FROM TABLE(GENERATOR(ROWCOUNT => {BATCH_ROWS})) ORDER BY N"
)
DML_ROWS = (
    (1, "Austin", decimal.Decimal("10.25"), datetime.datetime(2024, 2, 29, 12, 0, 0, 123456)),
    (2, "São Paulo", decimal.Decimal("-0.01"), datetime.datetime(1999, 12, 31, 23, 59, 59, 999999)),
    (3, "Zürich", decimal.Decimal("999999999.99"), datetime.datetime(1970, 1, 1)),
)
DML_FINAL = (
    (1, "Austin", decimal.Decimal("20.50"), DML_ROWS[0][3]),
    (3, "Zürich", decimal.Decimal("999999999.99"), DML_ROWS[2][3]),
)

FAMILIES = {
    "FIXED": ({2, 3}, {"Decimal"}),
    "REAL": ({6, 7, 8}, {"float"}),
    "TEXT": ({12, -1, -9, -10}, {"str"}),
    "BINARY": ({-2, -3, -4}, {"bytes", "bytearray"}),
    "BOOLEAN": ({-7}, {"bool"}),
    "DATE": ({91}, {"date"}),
    "TIME": ({92}, {"time"}),
    "TIMESTAMP_NTZ": ({93}, {"datetime"}),
    "TIMESTAMP_LTZ": ({93}, {"datetime"}),
    "TIMESTAMP_TZ": ({93}, {"datetime"}),
    "VARIANT": ({12, -1, -9, -10}, {"str"}),
    "OBJECT": ({12, -1, -9, -10}, {"str"}),
    "ARRAY": ({12, -1, -9, -10}, {"str"}),
}


def run(ctx) -> dict[str, str]:
    package = driver_package(ctx.cache / "odbc")
    build_image(package, ctx.out / "build.log")
    schema = f"CONFORMANCE_ODBC_{ctx.run_id}"
    preflight = probe_run(ctx, "preflight", {"connection": connection(ctx, "TESTDATA"), "items": []}, PREFLIGHT_SECONDS)
    (ctx.out / "driver.json").write_text(json.dumps(dict(preflight["driver"], package=DRIVER_URL), indent=2) + "\n")
    with accounts.connect(ctx.account) as session:
        cursor = session.cursor()
        try:
            cursor.execute(f'CREATE SCHEMA "{ctx.account.database}"."{schema}"')
            truth = read_truth(cursor, ctx.account.database)
            items = plan(ctx.account.database, schema, truth)
            observed = probe_run(ctx, "checks", {"connection": connection(ctx, "TESTDATA"), "items": items}, CHECKS_SECONDS)
            truth["after"] = read_after(cursor, ctx.account.database, schema)
            evidence: dict[str, str] = {}
            tests = judge(truth, observed["results"], evidence)
            (ctx.out / "checks.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
            return tests
        finally:
            cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}" CASCADE')


def driver_package(home: pathlib.Path) -> pathlib.Path:
    home.mkdir(parents=True, exist_ok=True)
    package = home / DRIVER_URL.rsplit("/", 1)[1]
    if not package.exists():
        partial = package.with_suffix(".part")
        with urllib.request.urlopen(DRIVER_URL, timeout=300) as response, partial.open("wb") as out:
            shutil.copyfileobj(response, out)
        partial.rename(package)
    actual = hashlib.sha256(package.read_bytes()).hexdigest()
    if actual != DRIVER_SHA256:
        package.unlink()
        raise RuntimeError(f"{DRIVER_URL} has SHA-256 {actual}, expected {DRIVER_SHA256}")
    return package


def build_image(package: pathlib.Path, log: pathlib.Path) -> None:
    """Builds the probe image; its first stage checks Snowflake's signature on the DEB before extracting the driver."""
    shutil.copy(SIGNING_KEY, package.parent / SIGNING_KEY.name)
    command = [
        "docker", "build", "-t", IMAGE,
        "--build-arg", f"DRIVER_PACKAGE={package.name}",
        "--build-arg", f"SIGNING_KEY={SIGNING_KEY.name}",
        "--build-arg", f"SIGNING_KEY_FINGERPRINT={SIGNING_KEY_FINGERPRINT}",
        "-f", str(PROBE_DIR / "Dockerfile"), str(package.parent),
    ]
    with log.open("w") as out:
        done = subprocess.run(command, stdout=out, stderr=subprocess.STDOUT)
    if done.returncode:
        raise RuntimeError(f"the ODBC image failed to build or the driver package's signature did not verify; see {log}")


def connection(ctx, schema: str) -> dict[str, str]:
    a, e = ctx.account, ctx.endpoint
    parameters = {
        "DRIVER": "Snowflake ODBC",
        "SERVER": endpoints.container_host(e),
        "PORT": str(e.port),
        "PROTOCOL": e.protocol,
        "ACCOUNT": a.account,
        "UID": a.user,
        "AUTHENTICATOR": "SNOWFLAKE_JWT",
        "PRIV_KEY_FILE": KEY_IN_CONTAINER,
        "ROLE": a.role,
        "WAREHOUSE": a.warehouse,
        "DATABASE": a.database,
        "SCHEMA": schema,
        "TIMEZONE": "UTC",
        "QUERY_TAG": "superheavy-conformance",
    }
    if e.ca_file:
        parameters["CUSTOM_ROOT_STORE_PATH"] = CA_IN_CONTAINER
    return parameters


def trust_mount(endpoint) -> list[str]:
    return ["-v", f"{pathlib.Path(endpoint.ca_file).resolve()}:{CA_IN_CONTAINER}:ro"] if endpoint.ca_file else []


def probe_run(ctx, name: str, plan_body: dict, timeout: float) -> dict:
    (ctx.out / name).mkdir()
    (ctx.out / name / "plan.json").write_text(json.dumps(plan_body))
    container = f"superheavy-conformance-odbc-{ctx.run_id}-{name}"
    ids = [item["id"] for item in plan_body["items"]]
    with tempfile.TemporaryDirectory(prefix="superheavy-odbc-") as work:
        shutil.copy(ctx.out / name / "plan.json", pathlib.Path(work) / "plan.json")
        command = [
            "docker", "run", "--rm", "--log-driver", "none", "--name", container,
            "-v", f"{PROBE_DIR}:/probe:ro",
            "-v", f"{work}:/work",
            "-v", f"{ctx.account.private_key_path}:{KEY_IN_CONTAINER}:ro",
            *endpoints.docker_args(ctx.endpoint),
            *trust_mount(ctx.endpoint),
            IMAGE, "python", "-I", "/probe/probe.py", "/work/plan.json", "/work/observed.json",
        ]
        try:
            return execute(command, pathlib.Path(work), ids, timeout, accounts.redactor(ctx.account.private_key_path), ctx.out / f"{name}.log", ["docker", "rm", "-f", container])
        except ConnectionError as error:
            raise RuntimeError(f"cannot connect through {ctx.endpoint.label}: {error}") from None


def execute(command, work: pathlib.Path, ids, timeout: float, redact, log: pathlib.Path, stop=()) -> dict:
    """Run one probe and return its observations, or raise if it did not run every planned check."""
    if len(set(ids)) != len(ids):
        raise RuntimeError(f"two checks share an id: {sorted(i for i in set(ids) if ids.count(i) > 1)}")
    process = None
    timed_out = False
    output = b""
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
        output, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
    finally:
        if stop:
            subprocess.run(stop, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if process:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            if process.returncode is None:
                output += process.communicate()[0] or b""
    raw = work / "observed.json"
    try:
        text = redact(output.decode(errors="replace"))
        log.write_text(text)
        last = text.strip().splitlines()[-1] if text.strip() else ""
        if timed_out:
            raise RuntimeError(f"the ODBC probe was still running after {timeout:.0f}s; see {log}")
        if process.returncode == 3:
            raise ConnectionError(last)
        if process.returncode:
            raise RuntimeError(f"the ODBC probe exited with {process.returncode}: {last}; see {log}")
        observed = redacted(json.loads(raw.read_text(), object_pairs_hook=unique_keys), redact)
    finally:
        raw.unlink(missing_ok=True)
    reported = set(observed["results"])
    if reported != set(ids):
        missing, extra = sorted(set(ids) - reported), sorted(reported - set(ids))
        raise RuntimeError(f"the ODBC probe did not report {missing} and reported unplanned {extra}; see {log}")
    return observed


def redacted(value, redact):
    """The probe's observations with the private key removed from every string, keys included."""
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, list):
        return [redacted(item, redact) for item in value]
    if isinstance(value, dict):
        return {redact(key): redacted(item, redact) for key, item in value.items()}
    return value


def unique_keys(pairs):
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise RuntimeError(f"the ODBC probe reported one id twice: {sorted(k for k in set(keys) if keys.count(k) > 1)}")
    return dict(pairs)



def read_truth(cursor, database: str) -> dict:
    tables = {
        row["name"]: row["rows"]
        for row in dict_rows(cursor.execute(f'SHOW TABLES IN SCHEMA "{database}"."TESTDATA"'))
    }
    columns, rows = {}, {}
    for table in TABLES:
        types = {row["column_name"]: json.loads(row["data_type"]) for row in dict_rows(cursor.execute(f'SHOW COLUMNS IN TABLE "{database}"."TESTDATA"."{table}"'))}
        order = [row["name"] for row in dict_rows(cursor.execute(f'DESCRIBE TABLE "{database}"."TESTDATA"."{table}"'))]
        columns[table] = [(name, types[name]) for name in order]
        names = ", ".join(f'"{name}"' for name, _ in columns[table])
        rows[table] = cursor.execute(f'SELECT {names} FROM "{database}"."TESTDATA"."{table}" ORDER BY "ID"').fetchall()
    batch = probe.digest(cursor.execute(BATCH_SQL))
    return {"tables": tables, "columns": columns, "rows": rows, "batch": batch}


def dict_rows(cursor) -> list[dict]:
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def read_after(cursor, database: str, schema: str) -> dict:
    qualified = f'"{database}"."{schema}"'
    tables = sorted(row["name"] for row in dict_rows(cursor.execute(f"SHOW TABLES IN SCHEMA {qualified}")))
    dml = cursor.execute(f'SELECT ID, NAME, AMOUNT, AT FROM {qualified}."ODBC_DML" ORDER BY ID').fetchall() if "ODBC_DML" in tables else None
    txn = [row[0] for row in cursor.execute(f'SELECT ID FROM {qualified}."ODBC_TXN" ORDER BY ID').fetchall()] if "ODBC_TXN" in tables else None
    return {"tables": tables, "dml": dml, "txn": txn}


def filter_values(truth) -> dict[str, object]:
    table = truth["rows"]["TYPE_MATRIX"]
    names = [name for name, _ in truth["columns"]["TYPE_MATRIX"]]

    def first(column):
        index = names.index(column)
        return next(row[index] for row in table if row[index] not in (None, "", b""))

    return {"S": first("S"), "D": first("D"), "NTZ6": first("NTZ6"), "BIN": first("BIN"), "N10_2": decimal.Decimal("0")}


def plan(database: str, schema: str, truth) -> list[dict]:
    testdata = f'"{database}"."TESTDATA"'
    items = []
    for table in TABLES:
        items.append({"id": f"row_count::{table}", "kind": "query", "sql": f'SELECT COUNT(*) FROM {testdata}."{table}"'})
        items.append({"id": f"columns::{table}", "kind": "columns", "catalog": database, "schema": "TESTDATA", "table": table})
        items.append({"id": f"description::{table}", "kind": "query", "sql": f'SELECT * FROM {testdata}."{table}" LIMIT 0'})
        for name, _ in truth["columns"][table][1:]:
            for check, predicate in (("values", "IS NOT NULL"), ("nulls", "IS NULL")):
                sql = f'SELECT "ID", "{name}" FROM {testdata}."{table}" WHERE "{name}" {predicate} ORDER BY "ID"'
                items.append({"id": f"{check}::{table}::{name}", "kind": "query", "sql": sql})
    for column, value in filter_values(truth).items():
        op = ">" if column == "N10_2" else "="
        sql = f'SELECT "ID" FROM {testdata}."TYPE_MATRIX" WHERE "{column}" {op} ? ORDER BY "ID"'
        items.append({"id": f"bind::{column}", "kind": "query", "sql": sql, "params": [probe.encode(value)]})
    sql = f'SELECT "ID" FROM {testdata}."TYPE_MATRIX" WHERE "N38_0" IS NOT DISTINCT FROM ? ORDER BY "ID"'
    items.append({"id": "bind::null", "kind": "query", "sql": sql, "params": [None]})
    items.append({"id": "fetch::multi_batch", "kind": "query", "sql": BATCH_SQL, "fetch": f"digest:{BATCH_SIZE}"})
    target = f'"{database}"."{schema}"'
    items.append({"id": "ddl_dml", "kind": "script", "steps": [
        {"sql": f'CREATE TABLE {target}."ODBC_DML" (ID NUMBER(10,0), NAME VARCHAR, AMOUNT NUMBER(12,2), AT TIMESTAMP_NTZ(6))'},
        {"sql": f'INSERT INTO {target}."ODBC_DML" VALUES (?, ?, ?, ?)', "many": [[probe.encode(v) for v in row] for row in DML_ROWS]},
        {"sql": f'UPDATE {target}."ODBC_DML" SET AMOUNT = AMOUNT * 2 WHERE ID = ?', "params": [probe.encode(1)]},
        {"sql": f'DELETE FROM {target}."ODBC_DML" WHERE ID = ?', "params": [probe.encode(2)]},
        {"sql": f'SELECT ID, NAME, AMOUNT, AT FROM {target}."ODBC_DML" ORDER BY ID', "fetch": "all"},
        {"sql": f'CREATE TABLE {target}."ODBC_DROPPED" (ID NUMBER)'},
        {"sql": f'DROP TABLE {target}."ODBC_DROPPED"'},
        {"sql": f'CREATE TABLE {target}."ODBC_TXN" (ID NUMBER)'},
    ]})
    items.append({"id": "transaction", "kind": "script", "autocommit": False, "steps": [
        {"sql": f'INSERT INTO {target}."ODBC_TXN" VALUES (1)'},
        {"call": "rollback"},
        {"sql": f'SELECT COUNT(*) FROM {target}."ODBC_TXN"', "fetch": "all"},
        {"sql": f'INSERT INTO {target}."ODBC_TXN" VALUES (2)'},
        {"call": "commit"},
    ]})
    return items


def expected_value(value, family: str):
    if family in ("TIMESTAMP_LTZ", "TIMESTAMP_TZ") and value is not None:
        return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


def same(observed, expected, family: str, scale: int | None) -> bool:
    if expected is None or observed is None:
        return observed is None and expected is None
    if family == "FIXED":
        if not isinstance(observed, decimal.Decimal) or observed != decimal.Decimal(expected):
            return False
        return scale is None or observed.as_tuple().exponent == -scale
    if family == "REAL":
        return isinstance(observed, float) and (observed.hex() == expected.hex() or (observed != observed and expected != expected))
    if family == "BINARY":
        return isinstance(observed, (bytes, bytearray)) and bytes(observed) == bytes(expected)
    if family == "BOOLEAN":
        return isinstance(observed, bool) and observed == expected
    return type(observed) is type(expected) and observed == expected


def judge(truth, results: dict, evidence: dict) -> dict[str, str]:
    checks = {}
    for table in TABLES:
        columns = truth["columns"][table]
        checks[f"row_count::{table}"] = lambda r, t=table: expect_equal(rows_of(r), [[truth["tables"][t]]])
        checks[f"columns::{table}"] = lambda r, c=columns: check_columns(r["columns"], c)
        checks[f"description::{table}"] = lambda r, c=columns: check_description(r["description"], c)
        for index, (name, data_type) in enumerate(columns[1:], start=1):
            family, scale = data_type["type"], data_type.get("scale")
            column_rows = [(row[0], expected_value(row[index], family)) for row in truth["rows"][table]]
            values = [(i, v) for i, v in column_rows if v is not None]
            nulls = [(i, None) for i, v in column_rows if v is None]
            checks[f"values::{table}::{name}"] = lambda r, e=values, f=family, s=scale: check_rows(rows_of(r), e, f, s)
            checks[f"nulls::{table}::{name}"] = lambda r, e=nulls, f=family: check_rows(rows_of(r), e, f, None)
    matrix = truth["rows"]["TYPE_MATRIX"]
    names = [name for name, _ in truth["columns"]["TYPE_MATRIX"]]
    for column, value in filter_values(truth).items():
        index = names.index(column)
        wanted = [[row[0]] for row in matrix if row[index] is not None and (row[index] > value if column == "N10_2" else row[index] == value)]
        checks[f"bind::{column}"] = lambda r, w=wanted: expect_equal(ids_of(r), w)
    null_ids = [[row[0]] for row in matrix if row[names.index("N38_0")] is None]
    checks["bind::null"] = lambda r: expect_equal(ids_of(r), null_ids)
    checks["fetch::multi_batch"] = lambda r: expect_equal({"rows": r["rows"], "sha256": r["sha256"]}, truth["batch"])
    checks["ddl_dml"] = lambda r: check_ddl_dml(r["steps"], truth["after"])
    checks["transaction"] = lambda r: check_transaction(r["steps"], truth["after"])
    outcomes = {}
    for test, check in checks.items():
        result = results[test]
        if "error" in result:
            outcomes[test] = "error"
            evidence[test] = result["error"][:2000]
            continue
        try:
            check(result)
            outcomes[test] = "passed"
        except AssertionError as failure:
            outcomes[test] = "failed"
            evidence[test] = str(failure)[:2000]
    if set(outcomes) != set(results):
        raise RuntimeError(f"checks and probe results differ: {sorted(set(outcomes) ^ set(results))}")
    return outcomes


def rows_of(result) -> list[list]:
    return [[probe.decode(v) for v in row] for row in result["rows"]]


def ids_of(result) -> list[list]:
    return [[int(row[0])] for row in rows_of(result)]


def expect_equal(observed, expected) -> None:
    assert observed == expected, f"observed {short(observed)}, expected {short(expected)}"


def short(value) -> str:
    text = repr(value)
    return text if len(text) <= 300 else text[:300] + "..."


def check_rows(observed, expected, family: str, scale: int | None) -> None:
    assert len(observed) == len(expected), f"{len(observed)} rows, expected {len(expected)}"
    wrong = [
        (row_id, got, want)
        for (got_id, got), (row_id, want) in zip(observed, expected)
        if got_id != row_id or not same(got, want, family, scale)
    ]
    assert not wrong, f"{len(wrong)} of {len(expected)} rows differ; first (id, observed, expected): {short(wrong[0])}"


def check_columns(observed, expected) -> None:
    assert [row[0] for row in observed] == [name for name, _ in expected], f"columns {[row[0] for row in observed]}"
    problems = []
    for (name, data_type, type_name, size, digits, nullable, position), (_, want) in zip(observed, expected):
        sql_types, _ = FAMILIES[want["type"]]
        if data_type not in sql_types:
            problems.append(f"{name}: SQL type {data_type} ({type_name}) for {want['type']}")
        if want["type"] == "FIXED" and (size, digits) != (want["precision"], want["scale"]):
            problems.append(f"{name}: size {size} digits {digits} for NUMBER({want['precision']},{want['scale']})")
        if want["type"] in ("TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ") and digits != want["scale"]:
            problems.append(f"{name}: {digits} fractional digits for {want['type']}({want['scale']})")
    assert not problems, "; ".join(problems)


def check_description(observed, expected) -> None:
    assert [d[0] for d in observed] == [name for name, _ in expected], f"columns {[d[0] for d in observed]}"
    problems = []
    for (name, python_type, _size, precision, scale, _nullable), (_, want) in zip(observed, expected):
        _, python_types = FAMILIES[want["type"]]
        if python_type not in python_types:
            problems.append(f"{name}: {python_type} for {want['type']}")
        if want["type"] == "FIXED" and (precision, scale) != (want["precision"], want["scale"]):
            problems.append(f"{name}: precision {precision} scale {scale} for NUMBER({want['precision']},{want['scale']})")
    assert not problems, "; ".join(problems)


def check_ddl_dml(steps, after) -> None:
    rowcounts = [steps[2]["rowcount"], steps[3]["rowcount"]]
    assert rowcounts == [1, 1], f"update and delete row counts {rowcounts}"
    assert after["dml"] is not None, f"ODBC_DML is missing; tables {after['tables']}"
    stored = [tuple(row) for row in after["dml"]]
    assert stored == list(DML_FINAL), f"Snowflake holds {short(stored)}, expected {short(list(DML_FINAL))}"
    read = [tuple(row) for row in rows_of(steps[4])]
    assert read == [(decimal.Decimal(r[0]), r[1], r[2], r[3]) for r in stored], f"ODBC read {short(read)}"
    assert after["tables"] == ["ODBC_DML", "ODBC_TXN"], f"tables after DDL {after['tables']}"


def check_transaction(steps, after) -> None:
    after_rollback = rows_of(steps[2])
    assert after_rollback == [[decimal.Decimal(0)]], f"rows visible after rollback {after_rollback}"
    assert after["txn"] == [2], f"Snowflake holds {after['txn']} after commit, expected [2]"
