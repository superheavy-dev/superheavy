"""dbt-core with dbt-snowflake: build a small project over TESTDATA twice, so the incremental model also merges."""

import json
import os
import pathlib
import shutil
import subprocess

from harness import account as accounts

VERSION = "dbt-core 1.12.8, dbt-snowflake 1.12.6"
PACKAGES = ("dbt-core==1.12.8", "dbt-snowflake==1.12.6")
PYTHON = "3.12"
PROJECT = pathlib.Path(__file__).resolve().parents[2] / "dbt"
PASSES = ("build1", "build2")
SITECUSTOMIZE = pathlib.Path(__file__).resolve().parent / "dbt_sitecustomize"
OUTCOMES = {
    "success": "passed",
    "pass": "passed",
    "warn": "failed",
    "fail": "failed",
    "error": "error",
    "runtime error": "error",
    "skipped": "skipped",
    "no-op": "skipped",
}


def venv(cache: pathlib.Path) -> pathlib.Path:
    root = cache / "dbt-venv"
    marker = root / "packages.txt"
    if marker.exists() and marker.read_text() == "\n".join(PACKAGES):
        return root / "bin" / "dbt"
    shutil.rmtree(root, ignore_errors=True)
    subprocess.run(["uv", "venv", "--quiet", "--python", PYTHON, str(root)], check=True)
    subprocess.run(["uv", "pip", "install", "--quiet", "--python", str(root / "bin" / "python"), *PACKAGES], check=True)
    marker.write_text("\n".join(PACKAGES))
    return root / "bin" / "dbt"


def write_profile(ctx, schema: str) -> pathlib.Path:
    a = ctx.account
    output = {
        "type": "snowflake",
        "account": a.account,
        "user": a.user,
        "private_key_path": a.private_key_path,
        "role": a.role,
        "warehouse": a.warehouse,
        "database": a.database,
        "schema": schema,
        "host": ctx.endpoint.host,
        "port": ctx.endpoint.port,
        "protocol": ctx.endpoint.protocol,
        "threads": 4,
        "connect_retries": 0,
        "connect_timeout": 30,
        "query_tag": "superheavy-conformance",
    }
    profiles = ctx.out / "profiles"
    profiles.mkdir(exist_ok=True)
    profile = {"superheavy_conformance": {"target": "conformance", "outputs": {"conformance": output}}}
    (profiles / "profiles.yml").write_text(json.dumps(profile, indent=2) + "\n")
    return profiles


def build(ctx, dbt: pathlib.Path, profiles: pathlib.Path, name: str) -> dict[str, str]:
    target = ctx.out / name
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false", DO_NOT_TRACK="1")
    env.pop("SUPERHEAVY_CONFORMANCE_CA_FILE", None)
    if ctx.endpoint.ca_file:
        env.update(PYTHONPATH=str(SITECUSTOMIZE), SUPERHEAVY_CONFORMANCE_CA_FILE=ctx.endpoint.ca_file)
    with open(ctx.out / f"{name}.log", "w") as log:
        code = subprocess.run(
            [str(dbt), "build", "--project-dir", str(PROJECT), "--profiles-dir", str(profiles),
             "--target-path", str(target), "--log-path", str(target), "--no-use-colors"],
            stdout=log, stderr=subprocess.STDOUT, env=env, cwd=PROJECT,
        ).returncode
    path = target / "run_results.json"
    if code not in (0, 1) or not path.exists():
        error = (ctx.out / f"{name}.log").read_text().partition("Encountered an error:")[2].strip()
        raise RuntimeError(f"dbt {name} exited with {code}: {error or 'see the log'}")
    results = json.loads(path.read_text())["results"]
    if not any(r["status"] in ("success", "pass") for r in results):
        raise RuntimeError(f"dbt {name}: no node succeeded, so dbt could not use the endpoint; see {ctx.out / f'{name}.log'}")
    return {f"{name}::{r['unique_id']}": OUTCOMES[r["status"]] for r in results}


def run(ctx) -> dict[str, str]:
    dbt = venv(ctx.cache)
    schema = f"CONFORMANCE_DBT_{ctx.run_id}"
    profiles = write_profile(ctx, schema)
    tests: dict[str, str] = {}
    try:
        for name in PASSES:
            tests.update(build(ctx, dbt, profiles, name))
    finally:
        with accounts.connect(ctx.account) as connection:
            connection.cursor().execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}"')
    return tests
