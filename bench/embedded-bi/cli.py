# /// script
# requires-python = ">=3.10,<3.14"
# dependencies = [
#   "snowflake-connector-python==4.1.0",
#   "psycopg[binary]==3.2.10",
#   "pyjwt[crypto]==2.10.1",
#   "psutil==7.0.0",
#   "matplotlib==3.10.3",
# ]
# ///
"""Command line for the embedded analytics benchmark."""

import argparse
import datetime
import decimal
import json
import math
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import account as accounts  # noqa: E402
import targets  # noqa: E402
import workload  # noqa: E402

CHECK_TENANTS = ("T0001", "T0002", "T0010", "T0100", "T0250", "T0500")
CHECK_VARIANTS = ("", "~check")


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def setup(args) -> int:
    account = accounts.from_env()
    connection = accounts.connect(account, args.warehouse)
    cursor = connection.cursor()
    cursor.execute("set schema = %s", (args.schema,))
    statements = [s for s in (HERE / "setup.sql").read_text().split(";\n") if s.strip()]
    for sql in statements:
        cursor.execute(sql)
    print(cursor.fetchall())
    return 0


def teardown(args) -> int:
    account = accounts.from_env()
    connection = accounts.connect(account)
    connection.cursor().execute(f"drop schema if exists identifier('{args.schema}')")
    print(f"dropped schema {args.schema}")
    return 0


def normalize(value):
    if isinstance(value, (decimal.Decimal, float, int)) and not isinstance(value, bool):
        return float(value)
    if isinstance(value, datetime.datetime):
        return value.replace(tzinfo=None).isoformat()
    if isinstance(value, datetime.date):
        return datetime.datetime.combine(value, datetime.time()).isoformat()
    return value


def same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6)
    return a == b


def compare(answers, reference):
    """Compares every answer, keyed (target, tenant, tile, variant), with `reference`'s warm answer."""
    mismatches, compared, rows_compared = [], 0, 0
    for (target, tenant, tile, variant), got in answers.items():
        if (target, variant) == (reference, ""):
            continue
        want = answers[(reference, tenant, tile, "")]
        compared += 1
        rows_compared += len(want[1])
        equal = want[0] == got[0] and len(want[1]) == len(got[1]) and all(
            len(w) == len(g) and all(same(x, y) for x, y in zip(w, g)) for w, g in zip(want[1], got[1])
        )
        if not equal:
            mismatches.append({"target": target, "tenant": tenant, "tile": tile, "variant": variant, "want": want, "got": got})
    return mismatches, compared, rows_compared


def check(args) -> int:
    """Runs every tile for a spread of tenants on each target, as the warm text and with the cold
    predicate, and compares every answer with the first target's warm answer."""
    account = accounts.from_env()
    parsed = [targets.parse(t) for t in args.targets]
    answers = {}
    for target in parsed:
        for tenant in CHECK_TENANTS:
            session = targets.open_session(target, account, tenant, "embedded-bi-check", False)
            for step, tile in enumerate(workload.TILES):
                for variant in CHECK_VARIANTS:
                    sql = workload.statement(tile, args.schema, tenant, step, variant)
                    columns, rows = session.run(sql)
                    answers[(target.label, tenant, tile.name, variant)] = (columns, [[normalize(v) for v in row] for row in rows])
            session.close()
    reference = parsed[0].label
    mismatches, compared, rows_compared = compare(answers, reference)
    empty = [key for key, value in answers.items() if not value[1]]
    report = {"reference": reference, "compared": compared, "rows_compared": rows_compared, "mismatches": mismatches, "empty": [list(k) for k in empty]}
    pathlib.Path(args.out).write_text(json.dumps(report, indent=1, default=str))
    print(f"{compared} answers ({rows_compared} rows) compared with {reference}: {len(mismatches)} mismatches, {len(empty)} empty answers")
    for m in mismatches[:5]:
        print(json.dumps(m, default=str)[:600])
    return 1 if mismatches or empty else 0


def matrix(args) -> int:
    """Runs every target and cache mode at every viewer count, `--reps` times, rotating the target order each repetition."""
    import load

    account = accounts.from_env()
    parsed = [targets.parse(t) for t in args.targets]
    out = pathlib.Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    run_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S")
    for rep in range(args.reps):
        for viewers in args.viewers:
            cells = [(target, mode) for target in parsed for mode in args.cache]
            shift = rep % len(cells)
            for target, mode in cells[shift:] + cells[:shift]:
                label = f"{target.label}:{mode}"
                tag = f"embedded-bi:{run_id}:{label}:{viewers}:{rep}"
                server_pid = args.server_pid if isinstance(target, targets.Pgwire) else None
                summary = load.run_cell(
                    target, account, args.schema, viewers, mode == "warm", args.warmup, args.duration, tag, server_pid, args.processes
                )
                summary.update({"target": label, "rep": rep, "run_id": run_id, "tag": tag})
                with out.open("a") as f:
                    f.write(json.dumps(summary) + "\n")
                print(
                    f"{utc_now()} rep {rep} {label:40s} viewers {viewers:4d}: {summary['qps']:8.1f} qps "
                    f"p50 {summary['p50_ms']:8.1f} p95 {summary['p95_ms']:8.1f} p99 {summary['p99_ms']:8.1f} ms "
                    f"errors {summary['errors']} gen {summary['generator_cores_mean']:.1f} cores",
                    flush=True,
                )
    return 0


def report(args) -> int:
    import report as reports

    return reports.main(args)


def main(argv) -> int:
    parser = argparse.ArgumentParser(prog="bench/embedded-bi/run", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("setup", help="generate the dataset in SNOWFLAKE_DATABASE.<schema>")
    p.add_argument("--schema", required=True)
    p.add_argument("--warehouse", required=True)
    p.set_defaults(func=setup)

    p = sub.add_parser("check", help="compare every tile's answer across targets before timing anything")
    p.add_argument("--schema", required=True)
    p.add_argument("--out", default="check.json")
    p.add_argument("targets", nargs="+")
    p.set_defaults(func=check)

    p = sub.add_parser("matrix", help="run the load matrix and append one JSON line per cell")
    p.add_argument("--schema", required=True)
    p.add_argument("--viewers", type=lambda s: [int(v) for v in s.split(",")], default=[10, 50, 100, 200])
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--cache", type=lambda s: s.split(","), default=["cold", "warm"], help="cold: every statement text is new; warm: dashboard texts repeat and result caches answer them")
    p.add_argument("--warmup", type=float, default=10)
    p.add_argument("--duration", type=float, default=30)
    p.add_argument("--processes", type=int, default=8)
    p.add_argument("--server-pid", type=int, help="process to sample CPU and RSS for on pgwire targets")
    p.add_argument("--out", default="results.jsonl")
    p.add_argument("targets", nargs="+")
    p.set_defaults(func=matrix)


    p = sub.add_parser("report", help="summary table and chart from a results file")
    p.add_argument("results")
    p.add_argument("--rate", action="append", default=[], metavar="TARGET=DOLLARS_PER_HOUR[+DOLLARS_PER_QUERY]", help="price of a target: hourly, plus any per-query charge")
    p.add_argument("--name", action="append", default=[], metavar="TARGET=LABEL", help="display name of a target")
    p.add_argument("--out", default="report")
    p.set_defaults(func=report)

    p = sub.add_parser("teardown", help="drop the benchmark schema")
    p.add_argument("--schema", required=True)
    p.set_defaults(func=teardown)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
