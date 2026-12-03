# /// script
# requires-python = ">=3.10"
# dependencies = ["snowflake-connector-python==5.2.0", "pyjwt", "cryptography"]
# ///
"""Adversarial checks of one front door against a Snowflake account.

Sends driver requests the way an attacker or an unusual client would: paths Snowflake routes
after normalising them, Authorization header variants, two tokens at once, the SQL API, the REST
API inside a driver session, failing statements inside transactions, and token renewal. For every statement Snowflake ran, the audit
log must hold a record in the right session, and the session map must agree with Snowflake's
CURRENT_TRANSACTION() or say "unknown". No token may appear in the audit log or on stderr.

    uv run crates/frontdoor/tests/live/adversarial.py target/debug/superheavy <workdir>

Reads the same SNOWFLAKE_* variables as session_map.py. Creates and drops the tables FD_ADV and
FD_ADV_2 in the PUBLIC schema of SNOWFLAKE_DATABASE, and the schema FD_ADV_REST. Exits non-zero on any failed check.
"""

import base64
import hashlib
import http.client
import json
import os
import pathlib
import socket
import subprocess
import sys
import time
import uuid

import jwt
import snowflake.connector
from cryptography.hazmat.primitives import serialization

binary, work = os.path.abspath(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve()
work.mkdir(parents=True, exist_ok=True)
env = os.environ
account, user, role = env["SNOWFLAKE_ACCOUNT"], env["SNOWFLAKE_USER"], env["SNOWFLAKE_ROLE"]
key = serialization.load_pem_private_key(pathlib.Path(env["SNOWFLAKE_PRIVATE_KEY_PATH"]).read_bytes(), password=None)
key_der = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())

with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
(work / "fd.toml").write_text(
    f'listen = "127.0.0.1:{port}"\nsnowflake = "https://{account.lower()}.snowflakecomputing.com"\n'
    'audit_log = "audit.jsonl"\nsession_store = "sessions"\n[clients]\nallow = ["127.0.0.1/32"]\n'
)
stderr = open(work / "front-door.stderr", "w")
proc = subprocess.Popen([binary, "front-door", str(work / "fd.toml")], stdout=subprocess.DEVNULL, stderr=stderr)
for _ in range(100):
    try:
        socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
        break
    except OSError:
        time.sleep(0.1)

failures = []


def audit():
    p = work / "audit.jsonl"
    return [json.loads(line) for line in p.read_text().splitlines()] if p.exists() else []


def audited_sessions(sql):
    h = hashlib.sha256(sql.encode()).hexdigest()
    return [e.get("session") for e in audit() if e.get("event") == "statement" and e.get("statement_sha256") == h]


def connect():
    return snowflake.connector.connect(
        account=account, user=user, private_key=key_der, role=role, warehouse=env["SNOWFLAKE_WAREHOUSE"],
        database=env["SNOWFLAKE_DATABASE"], schema="PUBLIC", host="127.0.0.1", port=port, protocol="http",
    )


def session_map(conn):
    p = work / "sessions/objects/front-door/sessions" / f"{conn.session_id}.json"
    return json.loads(p.read_text()) if p.exists() else None


def raw(target, headers, body, method="POST"):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    c.putrequest(method, target, skip_host=True, skip_accept_encoding=True)
    c.putheader("Host", f"127.0.0.1:{port}")
    for k, v in headers:
        c.putheader(k, v)
    data = b"" if body is None else json.dumps(body).encode()
    c.putheader("Content-Length", str(len(data)))
    c.endheaders()
    c.send(data)
    r = c.getresponse()
    text = r.read()
    try:
        return r.status, json.loads(text)
    except ValueError:
        return r.status, {}


seq = [100]


def query_body(sql):
    seq[0] += 1
    return {"sqlText": sql, "asyncExec": False, "sequenceId": seq[0], "querySubmissionTime": int(time.time() * 1000)}


def show(label, ok, **kw):
    print(json.dumps({"probe": label, "ok": ok, **kw}), flush=True)
    if not ok:
        failures.append(label)


conn = connect()
other = connect()
for c in (conn, other):
    c.cursor().execute("alter session set python_connector_query_result_format = 'json'")
token = conn.rest.token
try:
    base = [("Content-Type", "application/json"), ("Accept", "application/snowflake")]

    def probe(label, target, headers):
        sql = f"select 'probe-{label}-{uuid.uuid4().hex[:6]}' as marker, current_session() as s"
        status, j = raw(target, headers, query_body(sql))
        row = (j.get("data") or {}).get("rowset")
        ran_in = str(row[0][1]) if row else None
        sessions = audited_sessions(sql)
        ok = not j.get("success") or sessions == [ran_in]
        show(label, ok, target=target, http=status, snowflake_ran=bool(j.get("success")), ran_in=ran_in, audited=sessions)

    auth = ("Authorization", f'Snowflake Token="{token}"')
    probe("control", f"/queries/v1/query-request?requestId={uuid.uuid4()}", base + [auth])
    for label, path in [
        ("dot", "/queries/v1/./query-request"),
        ("dot-encoded", "/queries/v1/%2e/query-request"),
        ("dotdot", "/queries/x/../v1/query-request"),
        ("trailing-slash", "/queries/v1/query-request/"),
        ("double-slash", "//queries/v1/query-request"),
        ("encoded-dash", "/queries/v1/query%2Drequest"),
        ("upper", "/QUERIES/V1/QUERY-REQUEST"),
        ("semicolon", "/queries/v1/query-request;x=1"),
    ]:
        probe(label, f"{path}?requestId={uuid.uuid4()}", base + [auth])
    for label, value in [
        ("auth-lower-scheme", f'snowflake Token="{token}"'),
        ("auth-lower-token", f'Snowflake token="{token}"'),
        ("auth-two-spaces", f'Snowflake  Token="{token}"'),
        ("auth-unquoted", f"Snowflake Token={token}"),
        ("auth-trailing", f'Snowflake Token="{token}", x="y"'),
    ]:
        probe(label, f"/queries/v1/query-request?requestId={uuid.uuid4()}", base + [("Authorization", value)])
    other_token = other.rest.token
    for label, order in [("two-tokens-own-first", [token, other_token]), ("two-tokens-other-first", [other_token, token])]:
        probe(label, f"/queries/v1/query-request?requestId={uuid.uuid4()}",
              base + [("Authorization", f'Snowflake Token="{t}"') for t in order])

    public = key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(public).digest()).decode()
    qualified = f"{account.upper()}.{user.upper()}"
    now = int(time.time())
    token_jwt = jwt.encode({"iss": f"{qualified}.{fingerprint}", "sub": qualified, "iat": now, "exp": now + 300}, key, algorithm="RS256")
    sql = f"select 'probe-sql-api-{uuid.uuid4().hex[:6]}' as marker"
    status, j = raw("/api/v2/statements", [("Content-Type", "application/json"), ("Accept", "application/json"),
                    ("Authorization", f"Bearer {token_jwt}"), ("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT"),
                    ("User-Agent", "front-door-adversarial/1")],
                    {"statement": sql, "role": role, "timeout": 60})
    h = hashlib.sha256(sql.encode()).hexdigest()
    records = [e for e in audit() if e.get("statement_sha256") == h and e.get("interface") == "sql_api"]
    show("sql-api", status == 200 and len(records) == 1, http=status, handle=j.get("statementHandle"), audited=len(records))

    jwt_headers = [("Content-Type", "application/json"), ("Accept", "application/json"),
                   ("Authorization", f"Bearer {token_jwt}"), ("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT"),
                   ("User-Agent", "front-door-adversarial/1")]
    for label, path in [
        ("sql-api-trailing-slash", "/api/v2/statements/"),
        ("sql-api-two-trailing-slashes", "/api/v2/statements//"),
        ("sql-api-double-slash", "/api/v2//statements"),
    ]:
        sql = f"select 'probe-{label}-{uuid.uuid4().hex[:6]}' as marker"
        status, j = raw(path, jwt_headers, {"statement": sql, "role": role, "timeout": 60})
        h = hashlib.sha256(sql.encode()).hexdigest()
        records = [e for e in audit() if e.get("statement_sha256") == h and e.get("interface") == "sql_api"]
        ran = j.get("statementHandle") is not None
        show(label, not ran or len(records) == 1, target=path, http=status, snowflake_ran=ran, audited=len(records))

    rest_headers = [auth, ("Accept", "application/json"), ("User-Agent", "front-door-adversarial/1")]
    cur = conn.cursor()
    cur.execute("select 1")
    status, j = raw(f"/monitoring/queries//{cur.sfqid}", rest_headers, None, method="GET")
    show("monitoring-double-slash", status == 200 and j.get("success") is True, http=status)

    def rest_statements():
        cur.execute("select query_text from table(information_schema.query_history_by_session()) "
                    "where query_text ilike 'show as resource%' or query_text ilike 'create%fd_adv_rest%'")
        return len(cur.fetchall())

    def rest_records(method, path):
        return [e for e in audit() if e.get("event") == "rest_api" and e.get("method") == method and e.get("path") == path]

    before = rest_statements()
    status, j = raw("/api/v2/databases/", rest_headers, None, method="GET")
    ran = rest_statements() - before
    records = rest_records("GET", "/api/v2/databases/")
    show("rest-api-trailing-slash", status == 200 and ran > 0 and [r.get("session") for r in records] == [str(conn.session_id)],
         http=status, statements_in_session=ran, audited=[r.get("session") for r in records])

    cur.execute("begin")
    schemas = f"/api/v2/databases/{env['SNOWFLAKE_DATABASE']}/schemas"
    status, j = raw(schemas, rest_headers + [("Content-Type", "application/json")], {"name": "FD_ADV_REST"})
    mapped = session_map(conn)
    cur.execute("select current_transaction()")
    theirs = "open" if cur.fetchone()[0] else "closed"
    records = rest_records("POST", schemas)
    show("rest-api-ddl-in-transaction", [r.get("session") for r in records] == [str(conn.session_id)]
         and mapped["transaction"] in (theirs, "unknown"), http=status, map=mapped["transaction"], snowflake=theirs)
    cur.execute("rollback")
    raw(f"{schemas}/FD_ADV_REST", rest_headers, None, method="DELETE")

    cur = conn.cursor()

    def step(label, sql, **kw):
        error = None
        try:
            cur.execute(sql, **kw)
        except snowflake.connector.errors.Error as e:
            error = e.errno
        mapped = session_map(conn)
        cur.execute("select current_transaction()")
        theirs = "open" if cur.fetchone()[0] else "closed"
        ours = mapped["transaction"] if mapped else None
        show(label, ours in (theirs, "unknown"), sql=sql, error=error, map=ours, snowflake=theirs)

    step("autocommit-off", "alter session set autocommit = false")
    step("create", "create or replace table fd_adv (a int not null)")
    step("failed-dml-runtime", "insert into fd_adv select 1/0")
    step("rollback-1", "rollback")
    step("failed-dml-not-null", "insert into fd_adv values (null)")
    step("rollback-2", "rollback")
    step("begin", "begin")
    step("dml-in-transaction", "insert into fd_adv values (1)")
    step("failed-ctas-runtime", "create or replace table fd_adv_2 as select 1/0 as a")
    step("rollback-3", "rollback")
    step("begin-2", "begin")
    step("failed-ddl-compile", "create table fd_adv (a int)")
    step("rollback-4", "rollback")
    step("autocommit-unset", "alter session unset autocommit")
    step("dml-after-unset", "insert into fd_adv values (2)")
    step("multi-statement", "select 1; begin", num_statements=2)
    step("rollback-5", "rollback")
    step("drop", "drop table if exists fd_adv")
    step("drop-2", "drop table if exists fd_adv_2")

    try:
        conn.rest._token_request("RENEW")
        sql = f"select 'probe-renewed-{uuid.uuid4().hex[:6]}'"
        cur.execute(sql)
        sessions = audited_sessions(sql)
        show("after-renewal", sessions == [str(conn.session_id)], audited=sessions, token_changed=conn.rest.token != token)
    except AttributeError as e:
        show("after-renewal", True, skipped=f"this connector cannot renew on demand: {e}")

    secrets = {"session_token": conn.rest.token, "old_token": token, "master_token": conn.rest.master_token,
               "other_token": other_token, "jwt": token_jwt}
    logs = (work / "front-door.stderr").read_text() + (work / "audit.jsonl").read_text()
    for name, value in secrets.items():
        if value:
            show(f"secret-not-logged-{name}", value not in logs)
finally:
    try:
        other.cursor().execute(f"alter warehouse {env['SNOWFLAKE_WAREHOUSE']} suspend")
    except snowflake.connector.errors.Error:
        pass
    conn.close()
    other.close()
    proc.terminate()
    proc.wait()

print(f"{len(failures)} failed checks: {failures}")
sys.exit(1 if failures else 0)
