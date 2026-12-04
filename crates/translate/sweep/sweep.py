"""Runs the translator's compositional corpus on Snowflake and compares every answer with DuckDB's.

The corpus, the comparison and the per-construct report live in the Rust suite
crates/translate/tests/composition.rs. This runner executes a batch on Snowflake, fetching
results in Arrow format, and records each answer in the canonical text the golden files use.
"""

import argparse
import concurrent.futures
import datetime
import decimal
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
NULL = "\\N"
GATE = "SUPERHEAVY_SNOWFLAKE_SWEEP"
SESSIONS = 8
QUERY_TAG = "superheavy-composition-sweep"
CREDITS_PER_HOUR_XS = 1.0
DOLLARS_PER_CREDIT = 4.05
SECONDS_PER_STATEMENT = 1.17
MINIMUM_BILLED_SECONDS = 60
CLOUD_SERVICES_SHARE = 0.10
VARIABLES = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH", "SNOWFLAKE_ROLE", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE")


def cargo_test(test: str, env: dict) -> None:
    command = ["cargo", "test", "--quiet", "-p", "superheavy-translate", "--test", "composition", test, "--", "--ignored", "--exact", "--nocapture"]
    subprocess.run(command, cwd=ROOT, env={**os.environ, **env}, check=True)


def export(start: int, count: int, path: pathlib.Path) -> dict:
    cargo_test("export_batch", {"SUPERHEAVY_COMPOSE_EXPORT": str(path), "SUPERHEAVY_COMPOSE_START": str(start), "SUPERHEAVY_COMPOSE_COUNT": str(count)})
    return json.loads(path.read_text())


def estimate(statements: int) -> dict:
    """An upper bound on the credits and dollars one sweep costs on an X-Small warehouse.

    SECONDS_PER_STATEMENT is the warehouse time the golden-file recording metered per statement:
    0.154 compute credits for 472 statements run one at a time, including table setup and idle
    time before auto-suspend. The sweep runs SESSIONS sessions at once, which an X-Small
    warehouse serves concurrently, and Snowflake bills cloud services above 10% of daily compute.
    """

    def priced(seconds: float) -> dict:
        compute = max(seconds, MINIMUM_BILLED_SECONDS) / 3600 * CREDITS_PER_HOUR_XS
        credits = compute * (1 + CLOUD_SERVICES_SHARE)
        return {"credits": round(credits, 3), "dollars": round(credits * DOLLARS_PER_CREDIT, 2), "hours": round(seconds / 3600, 2)}

    serial = statements * SECONDS_PER_STATEMENT
    return {"statements": statements, "concurrent": priced(serial / SESSIONS), "serial": priced(serial)}


def rowtype(type_name: str, precision, scale) -> str:
    if type_name == "FIXED":
        return f"NUMBER({precision},{scale})"
    if type_name == "REAL":
        return "FLOAT"
    if type_name == "TEXT":
        return "VARCHAR"
    if type_name in ("TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ", "TIME"):
        return f"{type_name}({scale})"
    return type_name


def value(v, ty: str) -> str:
    if v is None:
        return NULL
    if ty.startswith("NUMBER("):
        scale = int(ty.split(",")[1].rstrip(")"))
        d = decimal.Decimal(v)
        text = format(d.quantize(decimal.Decimal(1).scaleb(-scale)) if scale else d, "f")
        return text[1:] if text.startswith("-") and set(text) <= set("-0.") else text
    if ty == "FLOAT":
        return repr(float(v))
    if ty == "DATE":
        return v.isoformat()
    if ty.startswith("TIMESTAMP_NTZ"):
        return v.strftime("%Y-%m-%d %H:%M:%S.%f") + "000"
    if ty == "BOOLEAN":
        return "true" if v else "false"
    return str(v)


def literal(v: str) -> str:
    return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"


def connect(session: dict, schema=None):
    import snowflake.connector

    parameters = {"QUERY_TAG": QUERY_TAG, "PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": "ARROW", **session}
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.path.expanduser(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=schema,
        session_parameters=parameters,
    )


def create_tables(cur, tables: list) -> None:
    for t in tables:
        columns = ", ".join(f'"{name}" {ty}' for name, ty in t["columns"])
        cur.execute(f'CREATE TABLE "{t["name"]}" ({columns})')
        rows = " UNION ALL ".join(
            "SELECT " + ", ".join("NULL" if v is None else f"{literal(v)}::{ty}" for v, (_, ty) in zip(row, t["columns"]))
            for row in t["rows"]
        )
        cur.execute(f'INSERT INTO "{t["name"]}" {rows}')


def run_group(schema: str, session: dict, queries: list) -> list:
    from snowflake.connector.constants import FIELD_ID_TO_NAME

    conn = connect(session, schema)
    out = []
    try:
        cur = conn.cursor()
        for q in queries:
            record = {"id": q["id"], "seed": q["seed"], "index": q["index"], "sql": q["sql"]}
            try:
                cur.execute(q["sql"])
                types = [rowtype(FIELD_ID_TO_NAME[m.type_code], m.precision, m.scale) for m in cur.description]
                record["columns"] = [[m.name, t] for m, t in zip(cur.description, types)]
                record["rows"] = [[value(v, t) for v, t in zip(row, types)] for row in cur.fetchall()]
            except Exception as e:
                record["error"] = f"{getattr(e, 'errno', '')} ({getattr(e, 'sqlstate', '')}): {getattr(e, 'raw_msg', str(e))}".strip()
            out.append(record)
    finally:
        conn.close()
    return out


def groups(queries: list) -> list:
    """The queries in work units of one session variant each, small enough to keep every session busy."""
    by_variant = {}
    for q in queries:
        by_variant.setdefault(q["variant"], []).append(q)
    size = max(1, -(-len(queries) // (SESSIONS * 4)))
    units = []
    for _, qs in sorted(by_variant.items()):
        units.extend((qs[0]["session"], qs[i : i + size]) for i in range(0, len(qs), size))
    return units


def print_estimate(statements: int) -> None:
    e = estimate(statements)
    print(f"{statements} statements on an X-Small warehouse at {DOLLARS_PER_CREDIT} USD per credit, at most:")
    print(f"  {SESSIONS} sessions at once: {e['concurrent']['credits']} credits, {e['concurrent']['dollars']} USD, {e['concurrent']['hours']} h")
    print(f"  one session: {e['serial']['credits']} credits, {e['serial']['dollars']} USD, {e['serial']['hours']} h")


def plan(args) -> int:
    with tempfile.TemporaryDirectory() as d:
        corpus = export(args.start, args.count, pathlib.Path(d) / "batch.json")
    variants = {}
    for q in corpus["queries"]:
        variants[q["variant"]] = variants.get(q["variant"], 0) + 1
    for name, n in sorted(variants.items()):
        print(f"  {n:6} {name}")
    print_estimate(len(corpus["queries"]))
    return 0


def sweep(args) -> int:
    if os.environ.get(GATE) != "1":
        print(f"error: a sweep runs statements on Snowflake and spends credits; set {GATE}=1 to run it", file=sys.stderr)
        return 2
    missing = [v for v in VARIABLES if not os.environ.get(v)]
    if missing:
        print(f"error: set {', '.join(missing)}", file=sys.stderr)
        return 2
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    corpus = export(args.start, args.count, out / "batch.json")
    print_estimate(len(corpus["queries"]))
    schema = "COMPOSITION_" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")
    started = datetime.datetime.now(datetime.timezone.utc)
    admin = connect({})
    cur = admin.cursor()
    try:
        cur.execute(f'CREATE SCHEMA "{schema}"')
        cur.execute(f'USE SCHEMA "{schema}"')
        create_tables(cur, corpus["tables"])
        results = []
        with concurrent.futures.ThreadPoolExecutor(SESSIONS) as pool:
            futures = [pool.submit(run_group, schema, session, qs) for session, qs in groups(corpus["queries"])]
            for f in concurrent.futures.as_completed(futures):
                results.extend(f.result())
    finally:
        cur.execute(f'DROP SCHEMA IF EXISTS "{schema}"')
        cur.execute(f'ALTER WAREHOUSE "{os.environ["SNOWFLAKE_WAREHOUSE"]}" SUSPEND')
        admin.close()
    results.sort(key=lambda r: (r["seed"], r["index"]))
    path = out / "snowflake.jsonl"
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in results))
    elapsed = datetime.datetime.now(datetime.timezone.utc) - started
    print(f"{len(results)} answers in {elapsed.total_seconds():.0f} s written to {path}")
    print(f"metered credits: conformance/run credits --since {started:%Y-%m-%dT%H:%M:%SZ}")
    cargo_test("compare_with_snowflake", {"SUPERHEAVY_COMPOSE_RESULTS": str(path.resolve())})
    return 0


def compare(args) -> int:
    cargo_test("compare_with_snowflake", {"SUPERHEAVY_COMPOSE_RESULTS": str(pathlib.Path(args.results).resolve())})
    return 0


def main(argv) -> int:
    parser = argparse.ArgumentParser(prog="crates/translate/sweep/run", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, handler, summary in (
        ("plan", plan, "count a batch and estimate its cost, offline"),
        ("sweep", sweep, f"run a batch on Snowflake and compare it with DuckDB (needs {GATE}=1)"),
    ):
        p = commands.add_parser(name, help=summary)
        p.add_argument("--start", type=int, default=0, help="first query index of every seed")
        p.add_argument("--count", type=int, default=3400, help="queries per seed")
        if name == "sweep":
            p.add_argument("--out", required=True, help="directory for the batch and Snowflake's answers")
        p.set_defaults(handler=handler)
    c = commands.add_parser("compare", help="compare recorded answers with DuckDB, offline")
    c.add_argument("results", help="a snowflake.jsonl that a sweep wrote")
    c.set_defaults(handler=compare)
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except subprocess.CalledProcessError as e:
        return e.returncode or 1
