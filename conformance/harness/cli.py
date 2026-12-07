"""Command line: run driver and client suites against an endpoint and summarise each run."""

import argparse
import dataclasses
import datetime
import importlib
import json
import os
import pathlib
import signal

from harness import account as accounts
from harness import endpoint as endpoints
from harness import results

SUITES = ("python-connector", "python-connector-4", "jdbc", "gosnowflake", "nodejs", "dotnet", "odbc", "dbt", "metabase")
BASELINE_DIR = pathlib.Path(__file__).resolve().parent.parent / "baseline"


@dataclasses.dataclass(frozen=True)
class Context:
    endpoint: endpoints.Endpoint
    account: accounts.Account
    cache: pathlib.Path
    out: pathlib.Path
    run_id: str


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def suite_module(name: str):
    return importlib.import_module(f"harness.suites.{name.replace('-', '_')}")


def run(args) -> int:
    account = accounts.from_env()
    endpoint = endpoints.parse(args.endpoint, account.account, args.ca_file)
    run_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")
    out_root = pathlib.Path(args.out or f"conformance-runs/{run_id}").resolve()
    cache = pathlib.Path(os.environ.get("SUPERHEAVY_CONFORMANCE_CACHE", "~/.cache/superheavy-conformance")).expanduser()
    cache.mkdir(parents=True, exist_ok=True)
    taken = [name for name in args.suites if (out_root / name).exists()]
    if taken:
        raise SystemExit(f"error: {out_root} already holds results for {', '.join(taken)}; use a new --out")
    regressions = 0
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        for name in args.suites:
            module = suite_module(name)
            out = out_root / name
            out.mkdir(parents=True)
            started = now()
            tests = module.run(Context(endpoint, account, cache, out, run_id))
            summary = {
                "suite": name,
                "version": module.VERSION,
                "endpoint": endpoint.label,
                "ca_file": endpoint.ca_file is not None,
                "started_at": started,
                "finished_at": now(),
                "tests": tests,
            }
            known = results.known_differences(summary)
            if known and hasattr(module, "failures"):
                summary["evidence"] = results.evidence(known, tests, module.failures(out))
            results.write_summary(out / "summary.json", summary)
            written = json.loads((out / "summary.json").read_text())
            print(f"{name} {module.VERSION} via {endpoint.label}: " + ", ".join(f"{v} {k}" for k, v in written["counts"].items()))
            if args.compare:
                baseline_path = BASELINE_DIR / f"{name}.json"
                diff = results.compare(json.loads(baseline_path.read_text()), written, results.known_differences(written))
                (out / "compare.json").write_text(json.dumps(diff, indent=2) + "\n")
                print_diff(diff)
                regressions += len(diff["regressed"])
    finally:
        suspend(account)
    print(f"logs and summaries: {out_root}")
    return 1 if regressions else 0


def print_diff(diff: dict) -> None:
    print("  against the direct baseline: " + ", ".join(f"{len(v)} {k}" for k, v in diff.items()))
    for test in diff["regressed"]:
        print(f"  regressed: {test}")
    for test, reason in diff["known"].items():
        print(f"  known setup difference: {test} ({reason})")
    for test, reason in diff["stale"].items():
        print(f"  stale known difference, no longer regresses: {test} ({reason})")


def suspend(account: accounts.Account) -> None:
    with accounts.connect(account) as connection:
        try:
            connection.cursor().execute(f'ALTER WAREHOUSE "{account.warehouse}" SUSPEND')
        except Exception as error:
            if "cannot be suspended" not in str(error) and "not running" not in str(error):
                raise


def credits(args) -> int:
    account = accounts.from_env()
    with accounts.connect(account) as connection:
        rows = connection.cursor().execute(
            "SELECT start_time, end_time, credits_used_compute, credits_used_cloud_services, credits_used"
            " FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY"
            " WHERE warehouse_name = %s AND end_time > %s AND start_time < %s ORDER BY start_time",
            (account.warehouse, args.since, args.until or now()),
        ).fetchall()
    total = 0.0
    for start, end, compute, cloud, used in rows:
        total += float(used)
        print(f"{start:%Y-%m-%dT%H:%M}Z..{end:%H:%M}Z compute {compute} cloud services {cloud} total {used}")
    print(f"{account.warehouse}: {total:.6f} credits between {args.since} and {args.until or 'now'}")
    print("WAREHOUSE_METERING_HISTORY lags by up to three hours, and counts every client of the warehouse.")
    return 0


def compare(args) -> int:
    run_summary = json.loads(pathlib.Path(args.run).read_text())
    diff = results.compare(json.loads(pathlib.Path(args.baseline).read_text()), run_summary, results.known_differences(run_summary))
    print(json.dumps(diff, indent=2))
    return 1 if diff["regressed"] else 0


def main(argv) -> int:
    parser = argparse.ArgumentParser(prog="conformance/run", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    suites = commands.add_parser("suite", help="run suites against an endpoint")
    suites.add_argument("suites", nargs="+", choices=SUITES)
    suites.add_argument("--endpoint", default="direct", help="'direct' for Snowflake itself, or a Superheavy server as https://host:port")
    suites.add_argument("--ca-file", help="PEM bundle that signs the Superheavy server's certificate, when it is not publicly trusted")
    suites.add_argument("--out", help="directory for logs and summaries (default conformance-runs/<time>)")
    suites.add_argument("--compare", action="store_true", help="compare each summary with conformance/baseline/<suite>.json")
    suites.set_defaults(handler=run)

    diff = commands.add_parser("compare", help="compare a summary with a baseline summary")
    diff.add_argument("baseline")
    diff.add_argument("run")
    diff.set_defaults(handler=compare)

    metering = commands.add_parser("credits", help="print the warehouse's metered credits over a time window")
    metering.add_argument("--since", required=True, help="UTC start, e.g. 2026-12-03T13:00:00Z")
    metering.add_argument("--until", help="UTC end (default now)")
    metering.set_defaults(handler=credits)

    args = parser.parse_args(argv)
    return args.handler(args)
