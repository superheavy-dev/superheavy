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
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[3]
GATE = "SUPERHEAVY_SNOWFLAKE_SWEEP"
SESSIONS = 8
QUERY_TAG = "superheavy-composition-sweep"
VARIABLES = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH", "SNOWFLAKE_ROLE", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE")


def cargo_test(test: str, env: dict) -> None:
    command = ["cargo", "test", "--quiet", "-p", "superheavy-translate", "--test", "composition", test, "--", "--ignored", "--exact", "--nocapture"]
    subprocess.run(command, cwd=ROOT, env={**os.environ, **env}, check=True)


def export(start: int, count: int, path: pathlib.Path) -> dict:
    cargo_test("export_batch", {"SUPERHEAVY_COMPOSE_EXPORT": str(path), "SUPERHEAVY_COMPOSE_START": str(start), "SUPERHEAVY_COMPOSE_COUNT": str(count)})
    return json.loads(path.read_text())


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


EPOCH = datetime.date(1970, 1, 1)
UNIT_NANOS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}


class HarnessError(Exception):
    """A failure of the runner or the connector, never recorded as Snowflake's answer."""


def number(v, scale: int) -> str:
    if isinstance(v, float):
        raise HarnessError(f"NUMBER value {v!r} arrived as a float")
    with decimal.localcontext() as context:
        context.prec = 80
        context.traps[decimal.Inexact] = True
        d = decimal.Decimal(v)
        text = format(d.quantize(decimal.Decimal(1).scaleb(-scale)) if scale else d, "f")
    return text[1:] if text.startswith("-") and set(text) <= set("-0.") else text


def ntz(nanos: int) -> str:
    days, rest = divmod(nanos, 86_400 * 10**9)
    seconds, fraction = divmod(rest, 10**9)
    day = EPOCH + datetime.timedelta(days=days)
    return f"{day.isoformat()} {seconds // 3600:02}:{seconds // 60 % 60:02}:{seconds % 60:02}.{fraction:09}"


def column_values(column, ty: str) -> list:
    """One Arrow column of a result in the golden-file text of its Snowflake type, None for NULL."""
    import pyarrow as pa

    if ty.startswith("TIMESTAMP_NTZ"):
        if not pa.types.is_timestamp(column.type):
            raise HarnessError(f"{ty} arrived as {column.type}")
        unit = UNIT_NANOS[column.type.unit]
        return [None if v is None else ntz(v * unit) for v in column.cast(pa.int64()).to_pylist()]
    if ty == "DATE" and pa.types.is_integer(column.type):
        return [None if v is None else (EPOCH + datetime.timedelta(days=v)).isoformat() for v in column.to_pylist()]
    out = []
    for v in column.to_pylist():
        if v is None:
            out.append(None)
        elif ty.startswith("NUMBER("):
            out.append(number(v, int(ty.split(",")[1].rstrip(")"))))
        elif ty == "FLOAT":
            out.append(repr(float(v)))
        elif ty == "DATE":
            out.append(v.isoformat())
        elif ty == "BOOLEAN":
            out.append("true" if v else "false")
        elif ty == "VARCHAR":
            out.append(str(v))
        else:
            raise HarnessError(f"no golden text for {ty}")
    return out


def answer(table, types: list) -> list:
    if table.num_columns != len(types):
        raise HarnessError(f"{table.num_columns} Arrow columns for {len(types)} result columns")
    columns = [column_values(table.column(i), ty) for i, ty in enumerate(types)]
    return [list(row) for row in zip(*columns)] if columns else []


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
        arrow_number_to_decimal=True,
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
    from snowflake.connector.errors import ProgrammingError

    conn = connect(session, schema)
    out = []
    try:
        cur = conn.cursor()
        for q in queries:
            record = {"id": q["id"], "seed": q["seed"], "index": q["index"], "sql": q["sql"]}
            try:
                cur.execute(q["sql"])
            except ProgrammingError as e:
                if not e.errno or not e.sqlstate:
                    raise HarnessError(f"{q['id']}: {e}") from e
                record["error"] = f"{e.errno} ({e.sqlstate}): {e.raw_msg}"
                out.append(record)
                continue
            types = [rowtype(FIELD_ID_TO_NAME[m.type_code], m.precision, m.scale) for m in cur.description]
            record["columns"] = [[m.name, t] for m, t in zip(cur.description, types)]
            record["rows"] = answer(cur.fetch_arrow_all(force_return_table=True), types)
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


def plan(args) -> int:
    with tempfile.TemporaryDirectory() as d:
        corpus = export(args.start, args.count, pathlib.Path(d) / "batch.json")
    variants = {}
    for q in corpus["queries"]:
        variants[q["variant"]] = variants.get(q["variant"], 0) + 1
    for name, n in sorted(variants.items()):
        print(f"  {n:6} {name}")
    print(f"{len(corpus['queries'])} statements")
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
    schema = "COMPOSITION_" + uuid.uuid4().hex.upper()
    started = datetime.datetime.now(datetime.timezone.utc)
    results = []
    admin = connect({})
    try:
        cur = admin.cursor()
        created = False
        try:
            cur.execute(f'CREATE SCHEMA "{schema}"')
            created = True
            cur.execute(f'USE SCHEMA "{schema}"')
            create_tables(cur, corpus["tables"])
            with concurrent.futures.ThreadPoolExecutor(SESSIONS) as pool:
                futures = [pool.submit(run_group, schema, session, qs) for session, qs in groups(corpus["queries"])]
                try:
                    for f in concurrent.futures.as_completed(futures):
                        results.extend(f.result())
                except BaseException:
                    pool.shutdown(wait=True, cancel_futures=True)
                    raise
            check_complete(corpus["queries"], results)
            results.sort(key=lambda r: (r["seed"], r["index"]))
            path = out / "snowflake.jsonl"
            path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in results))
        finally:
            cleanup(cur, schema if created else None, os.environ["SNOWFLAKE_WAREHOUSE"])
    finally:
        admin.close()
    elapsed = datetime.datetime.now(datetime.timezone.utc) - started
    print(f"{len(results)} answers in {elapsed.total_seconds():.0f} s written to {path}")
    print(f"metered credits: conformance/run credits --since {started:%Y-%m-%dT%H:%M:%SZ}")
    run_compare(path, out / "batch.json")
    return 0


def cleanup(cur, schema, warehouse: str) -> None:
    """Drops the sweep's own schema and suspends the warehouse, attempting both even when one fails.

    A refused suspend is a warning: the warehouse's AUTO_SUSPEND still stops it, and a role
    without OPERATE on the warehouse can run a sweep.
    """
    failure = None
    if schema is not None:
        try:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}"')
        except Exception as e:
            failure = e
    try:
        cur.execute(f'ALTER WAREHOUSE "{warehouse}" SUSPEND')
    except Exception as e:
        if "already suspended" not in str(e) and "cannot be suspended" not in str(e):
            print(f"warning: {warehouse} was not suspended, AUTO_SUSPEND will stop it: {e}", file=sys.stderr)
    if failure is not None:
        raise HarnessError(f"cleanup failed: {failure}") from failure


def check_complete(queries: list, results: list) -> None:
    ids = [r["id"] for r in results]
    if len(set(ids)) != len(ids):
        raise HarnessError("a statement was answered twice")
    if set(ids) != {q["id"] for q in queries}:
        raise HarnessError(f"{len(ids)} answers for {len(queries)} statements")


def run_compare(results: pathlib.Path, batch: pathlib.Path) -> None:
    cargo_test("compare_with_snowflake", {"SUPERHEAVY_COMPOSE_RESULTS": str(results.resolve()), "SUPERHEAVY_COMPOSE_BATCH": str(batch.resolve())})


def compare(args) -> int:
    results = pathlib.Path(args.results)
    run_compare(results, pathlib.Path(args.batch) if args.batch else results.with_name("batch.json"))
    return 0


def main(argv) -> int:
    parser = argparse.ArgumentParser(prog="crates/translate/sweep/run", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, handler, summary in (
        ("plan", plan, "count a batch per session variant, offline"),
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
    c.add_argument("--batch", help="the batch.json it answers (default: next to the results)")
    c.set_defaults(handler=compare)
    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except subprocess.CalledProcessError as e:
        return e.returncode or 1
    except HarnessError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
