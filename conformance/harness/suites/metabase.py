"""Metabase OSS in Docker: connect to Snowflake with key-pair auth, sync TESTDATA, run native and MBQL questions."""

import json
import secrets
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

from harness import account as accounts
from harness import endpoint as endpoints

VERSION = "v0.65.8.1"
IMAGE = f"metabase/metabase:{VERSION}"
KEY_IN_CONTAINER = "/run/secrets/snowflake_key.p8"
TRUSTSTORE_IN_CONTAINER = "/run/secrets/truststore.p12"
KEYTOOL = "/opt/homebrew/opt/openjdk@21/bin/keytool"
TABLES = ("PRECISION_PAIRS", "SEMI_STRUCTURED", "TYPE_MATRIX")


class Api:
    def __init__(self, base: str):
        self.base = base
        self.session: str | None = None

    def call(self, method: str, path: str, body=None, timeout: float = 60):
        request = urllib.request.Request(self.base + path, method=method)
        request.add_header("Content-Type", "application/json")
        if self.session:
            request.add_header("X-Metabase-Session", self.session)
        data = None if body is None else json.dumps(body).encode()
        try:
            with urllib.request.urlopen(request, data, timeout=timeout) as response:
                return json.loads(response.read() or b"null")
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"{method} {path}: HTTP {error.code}: {error.read()[:2000].decode(errors='replace')}") from None


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def expected_rows(account: accounts.Account) -> dict[str, int]:
    with accounts.connect(account) as connection:
        cursor = connection.cursor().execute(f'SHOW TABLES IN SCHEMA "{account.database}"."TESTDATA"')
        names = [c[0] for c in cursor.description]
        return {row[names.index("name")]: row[names.index("rows")] for row in cursor.fetchall()}


def wait_until(what: str, timeout: float, probe):
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = probe()
            if value:
                return value
        except (OSError, RuntimeError):
            pass
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} did not happen within {timeout:.0f}s")
        time.sleep(3)


def setup(api: Api) -> None:
    token = api.call("GET", "/api/session/properties")["setup-token"]
    password = secrets.token_urlsafe(18) + "aA1!"
    user = {"first_name": "Conformance", "last_name": "Run", "email": "conformance@example.com", "password": password}
    prefs = {"site_name": "Superheavy conformance", "allow_tracking": False}
    api.session = api.call("POST", "/api/setup", {"token": token, "user": user, "prefs": prefs})["id"]


def add_database(api: Api, ctx) -> int:
    a = ctx.account
    details = {
        "use-hostname": True,
        "host": f"{endpoints.container_host(ctx.endpoint)}:{ctx.endpoint.port}",
        "account": a.account,
        "user": a.user,
        "auth-mode": "key-pair",
        "use-password": False,
        "private-key-options": "local",
        "private-key-path": KEY_IN_CONTAINER,
        "warehouse": a.warehouse,
        "db": a.database,
        "role": a.role,
        "schema-filters-type": "inclusion",
        "schema-filters-patterns": "TESTDATA",
    }
    body = {"engine": "snowflake", "name": "Superheavy", "details": details, "is_full_sync": False}
    return api.call("POST", "/api/database", body, timeout=300)["id"]


def query(api: Api, database: int, body: dict) -> dict:
    result = api.call("POST", "/api/dataset", dict(body, database=database), timeout=300)
    assert result.get("status") == "completed", result.get("error")
    return result["data"]


def docker_command(ctx, name: str, port: int) -> list[str]:
    store = ctx.out / "truststore.p12"
    trust = endpoints.java_trust_options(ctx.endpoint, store, KEYTOOL)
    trust_args = []
    if trust:
        store.chmod(0o644)
        options = [option.replace(str(store), TRUSTSTORE_IN_CONTAINER) for option in trust]
        trust_args = ["-v", f"{store}:{TRUSTSTORE_IN_CONTAINER}:ro", "-e", "JAVA_TOOL_OPTIONS=" + " ".join(options)]
    return [
        "docker", "run", "--rm", "--log-driver", "none", "--name", name, "-p", f"127.0.0.1:{port}:3000",
        *endpoints.docker_args(ctx.endpoint),
        "-v", f"{ctx.account.private_key_path}:{KEY_IN_CONTAINER}:ro",
        *trust_args,
        "-e", "MB_CHECK_FOR_UPDATES=false", "-e", "MB_ANON_TRACKING_ENABLED=false", IMAGE,
    ]


def run(ctx) -> dict[str, str]:
    expected = expected_rows(ctx.account)
    name = f"superheavy-conformance-metabase-{ctx.run_id}"
    port = free_port()
    redact = accounts.redactor(ctx.account.private_key_path)
    server = copier = None
    try:
        server = subprocess.Popen(docker_command(ctx, name, port), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        copier = threading.Thread(target=copy_redacted, args=(server.stdout, ctx.out / "metabase.log", redact))
        copier.start()
        api = Api(f"http://127.0.0.1:{port}")

        def healthy():
            if server.poll() is not None:
                raise subprocess.CalledProcessError(server.returncode, "docker run (Metabase)")
            return api.call("GET", "/api/health", timeout=5).get("status") == "ok"

        wait_until("Metabase startup", 600, healthy)
        setup(api)
        database = add_database(api, ctx)
        wait_until(
            "the initial schema sync", 900,
            lambda: api.call("GET", f"/api/database/{database}").get("initial_sync_status") == "complete",
        )
        tables = {
            t["name"]: t["id"]
            for t in api.call("GET", f"/api/database/{database}?include=tables")["tables"]
            if t["schema"] == "TESTDATA"
        }
        evidence = {}

        def sync_found_testdata_tables():
            evidence["tables"] = sorted(tables)
            assert set(TABLES) <= set(tables), sorted(tables)

        def native_sql_row_count():
            data = query(api, database, {"type": "native", "native": {"query": "SELECT * FROM TESTDATA.PRECISION_PAIRS"}})
            evidence["native_rows"] = len(data["rows"])
            assert len(data["rows"]) == expected["PRECISION_PAIRS"], (len(data["rows"]), expected["PRECISION_PAIRS"])

        def mbql_count_type_matrix():
            data = query(api, database, {"type": "query", "query": {"source-table": tables["TYPE_MATRIX"], "aggregation": [["count"]]}})
            evidence["mbql_count"] = data["rows"]
            assert data["rows"] == [[expected["TYPE_MATRIX"]]], (data["rows"], expected["TYPE_MATRIX"])

        def mbql_filtered_grouped():
            fields = {
                f["name"]: f["id"]
                for f in api.call("GET", f"/api/table/{tables['TYPE_MATRIX']}/query_metadata")["fields"]
            }
            data = query(api, database, {"type": "query", "query": {
                "source-table": tables["TYPE_MATRIX"],
                "aggregation": [["count"]],
                "breakout": [["field", fields["BOOL"], None]],
                "filter": [">", ["field", fields["N10_2"], None], 0],
            }})
            evidence["mbql_grouped"] = data["rows"]
            groups = {row[0] for row in data["rows"]}
            total = sum(row[1] for row in data["rows"])
            assert groups and groups <= {True, False, None}, groups
            assert 0 < total < expected["TYPE_MATRIX"], total

        tests = {}
        for check in (sync_found_testdata_tables, native_sql_row_count, mbql_count_type_matrix, mbql_filtered_grouped):
            try:
                check()
                tests[check.__name__] = "passed"
            except AssertionError as failure:
                tests[check.__name__] = "failed"
                evidence[check.__name__] = repr(failure)
            except Exception as error:
                tests[check.__name__] = "error"
                evidence[check.__name__] = repr(error)
        (ctx.out / "checks.json").write_text(json.dumps(evidence, indent=2, default=str) + "\n")
        return tests
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        if server:
            server.terminate()
            try:
                server.wait(timeout=60)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
            if copier:
                copier.join()
            else:
                server.stdout.close()


def copy_redacted(stream, path, redact) -> None:
    """Writes the container's output to the log with the key removed; the container itself keeps no log."""
    with stream, open(path, "w") as log:
        for line in stream:
            log.write(redact(line))
            log.flush()
