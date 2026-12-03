# /// script
# requires-python = ">=3.10"
# dependencies = ["snowflake-connector-python==5.2.0"]
# ///
"""Checks the front door's session map against Snowflake's own answers.

Starts two front doors that share one session store behind a small load balancer that sends
each request to the other front door in turn, then runs scripted sessions through the Python
connector. After every statement it reads the session map, then asks Snowflake for the same facts
(CURRENT_ROLE(), CURRENT_TRANSACTION(), SHOW PARAMETERS, SHOW TABLES ...) and compares.

    uv run crates/frontdoor/tests/live/session_map.py target/debug/superheavy

Reads SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH, SNOWFLAKE_ROLE,
SNOWFLAKE_WAREHOUSE and SNOWFLAKE_DATABASE. Creates and drops tables in the PUBLIC schema of
that database. Exits non-zero on any disagreement.
"""

import http.client
import http.server
import itertools
import json
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time

import snowflake.connector
from cryptography.hazmat.primitives import serialization


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_front_doors(binary, workdir, count):
    ports, processes = [], []
    for i in range(count):
        port = free_port()
        config = workdir / f"front-door-{i}.toml"
        config.write_text(
            f'listen = "127.0.0.1:{port}"\n'
            f'snowflake = "https://{os.environ["SNOWFLAKE_ACCOUNT"].lower()}.snowflakecomputing.com"\n'
            f'audit_log = "audit-{i}.jsonl"\n'
            'session_store = "sessions"\n'
            "[clients]\n"
            'allow = ["127.0.0.1/32"]\n'
        )
        processes.append(subprocess.Popen([binary, "front-door", str(config)], stdout=subprocess.DEVNULL))
        ports.append(port)
    for port in ports:
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.1)
    return ports, processes


def start_balancer(ports):
    """A load balancer that sends every request to the next front door, whatever connection it
    arrived on, so one session's requests alternate between front doors."""
    turns = itertools.cycle(ports)
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            with lock:
                port = next(turns)
            upstream = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("connection", "keep-alive")}
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
            data = response.read()
            self.send_response(response.status)
            for k, v in response.getheaders():
                if k.lower() not in ("connection", "keep-alive", "transfer-encoding", "content-length"):
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_PUT = do_DELETE = forward

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server.server_address[1]


class Session:
    def __init__(self, port, workdir):
        key = serialization.load_pem_private_key(
            pathlib.Path(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]).read_bytes(), password=None
        )
        self.workdir = workdir
        self.connection = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            private_key=key,
            role=os.environ["SNOWFLAKE_ROLE"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            schema="PUBLIC",
            host="127.0.0.1",
            port=port,
            protocol="http",
        )
        self.cursor = self.connection.cursor()

    def execute(self, sql):
        try:
            self.cursor.execute(sql)
            return self.cursor.fetchall() if self.cursor.description else None
        except snowflake.connector.errors.ProgrammingError as e:
            return e

    def map(self):
        path = self.workdir / "sessions/objects/front-door/sessions" / f"{self.connection.session_id}.json"
        return json.loads(path.read_text())


def check(session):
    """Compares the session map, read before asking, with Snowflake's answers."""
    expected = session.map()
    role, warehouse, database, schema, transaction, secondary = session.execute(
        "select current_role(), current_warehouse(), current_database(), current_schema(),"
        " current_transaction(), current_secondary_roles()"
    )[0]
    problems = []
    context = expected["context"]
    names = [("role", context["role"], role)]
    if not expected["names_unknown"]:
        names += [
            ("warehouse", context["warehouse"], warehouse),
            ("database", context["database"], database),
            ("schema", context["schema"], schema),
        ]
    for name, ours, theirs in names:
        if ours != theirs:
            problems.append(f"{name}: map {ours!r}, Snowflake {theirs!r}")
    open_in_snowflake = transaction is not None
    if expected["transaction"] != ("open" if open_in_snowflake else "closed"):
        problems.append(f"transaction: map {expected['transaction']}, Snowflake {'open' if open_in_snowflake else 'closed'}")
    declared = expected["secondary_roles"]
    if declared is not None:
        value = json.loads(secondary)["value"]
        ours = {"all": "ALL", "none": ""}.get(declared) if isinstance(declared, str) else ",".join(declared["roles"])
        if ours != value:
            problems.append(f"secondary roles: map {declared!r}, Snowflake {value!r}")
    for name, value in expected["parameters"].items():
        if name not in ("AUTOCOMMIT", "TIMEZONE"):
            continue
        rows = session.execute(f"show parameters like '{name}' in session")
        theirs = rows[0][1]
        ours = str(value).lower() if isinstance(value, bool) else str(value)
        if ours.lower() != theirs.lower():
            problems.append(f"parameter {name}: map {ours!r}, Snowflake {theirs!r}")
    tables = session.execute(f"show terse tables in database {os.environ['SNOWFLAKE_DATABASE']}")
    has_temporary = isinstance(tables, list) and any(row[2] == "TEMPORARY" for row in tables)
    if has_temporary and "temporary_object" not in expected["pins"]:
        problems.append("temporary table exists but the session is not pinned")
    return problems


SCRIPTS = {
    "use": [
        "use schema TESTDATA",
        "use database SUPERHEAVY_TEST",
        "use schema PUBLIC",
        "use role PUBLIC",
        "use role {role}",
        "use warehouse {warehouse}",
        "use secondary roles none",
        "use secondary roles all",
        "use schema NO_SUCH_SCHEMA",
    ],
    "alter session": [
        "alter session set timezone = 'America/New_York'",
        "alter session set autocommit = false",
        "alter session unset timezone",
        "alter session set week_start = 1",
        "alter session unset autocommit",
    ],
    "transactions": [
        "create or replace table fd_probe (a int)",
        "begin",
        "insert into fd_probe values (1)",
        "commit",
        "begin transaction",
        "insert into fd_probe values (2)",
        "rollback",
        "begin",
        "insert into fd_probe values (3)",
        "create table fd_probe (a int)",
        "create or replace table fd_probe_2 (a int)",
        "alter session set autocommit = false",
        "select count(*) from fd_probe",
        "insert into fd_probe values (4)",
        "grant select on table fd_probe to role {role}",
        "alter session set autocommit = true",
        "begin",
        "truncate table fd_probe",
        "commit",
        "drop table fd_probe_2",
        "drop table fd_probe",
    ],
    "temporary tables": [
        "create temporary table fd_temp (a int)",
        "insert into fd_temp values (1)",
        "begin",
        "create or replace temp table fd_temp_2 as select 1 a",
        "drop table fd_temp_2",
        "drop table fd_temp",
    ],
}


def main():
    binary = os.path.abspath(sys.argv[1])
    with tempfile.TemporaryDirectory() as tmp:
        workdir = pathlib.Path(tmp)
        os.chdir(workdir)
        ports, processes = start_front_doors(binary, workdir, 2)
        balancer = start_balancer(ports)
        failures = 0
        checks = 0
        try:
            for name, script in SCRIPTS.items():
                session = Session(balancer, workdir)
                problems = check(session)
                checks += 1
                for problem in problems:
                    failures += 1
                    print(f"FAIL {name} / login: {problem}")
                for template in script:
                    statement = template.format(role=os.environ["SNOWFLAKE_ROLE"], warehouse=os.environ["SNOWFLAKE_WAREHOUSE"])
                    result = session.execute(statement)
                    outcome = "error" if isinstance(result, Exception) else "ok"
                    problems = check(session)
                    checks += 1
                    status = "FAIL" if problems else "pass"
                    print(f"{status} {name} / {statement} ({outcome})")
                    for problem in problems:
                        failures += 1
                        print(f"     {problem}")
                session.connection.close()
            audit = [json.loads(line) for i in range(2) for line in (workdir / f"audit-{i}.jsonl").read_text().splitlines()]
            statements = {r["request_id"] for r in audit if r["event"] == "statement"}
            results = {r["request_id"] for r in audit if r["event"] == "result"}
            doors = {r["front_door"] for r in audit if r["event"] == "statement"}
            print(f"audit: {len(statements)} statements, {len(results)} results, written by {len(doors)} front doors")
            if statements != results or len(doors) != 2:
                failures += 1
                print("FAIL audit log does not pair every statement with its result across both front doors")
        finally:
            for p in processes:
                p.terminate()
        print(f"{checks} checks, {failures} disagreements")
        sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
