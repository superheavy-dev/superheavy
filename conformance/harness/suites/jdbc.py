"""snowflake-jdbc's own integration tests, run category by category against an endpoint.

Every server-backed test category runs, each in its own copy of the checkout and its own schema,
all at once. Excluded: Authentication and WIF, which need identity providers, browsers and cloud
workload identities that a key-pair service user does not have; ArcReactor, which targets a
restricted government region; FIPS, a separate module that tests the FIPS build of the driver;
and the unit tests, which never contact a server. Tests that snowflake-jdbc marks as needing its
vendor test deployment are skipped the way its public CI skips them.
"""

import os
import pathlib
import shutil
import signal
import subprocess
import time

from harness import account as accounts
from harness import endpoint as endpoints
from harness import results

VERSION = "4.4.1"
REPOSITORY = "https://github.com/snowflakedb/snowflake-jdbc"
JAVA_HOME = "/opt/homebrew/opt/openjdk@21"
CATEGORIES = ("Arrow", "Connection", "Core", "DatabaseMetaData", "Diagnostic", "Loader", "Others", "ResultSet", "Statement")
PREFLIGHT = "ConnectionIT#testSimpleConnection"
DEADLINE_SECONDS = 25 * 60


def run(ctx) -> dict[str, str]:
    home = ctx.cache / "jdbc"
    source = checkout(home / f"snowflake-jdbc-{VERSION}")
    env = base_env(ctx, home)
    build(source, env, ctx.out / "build.log")
    jobs = {"preflight": PREFLIGHT, **{category: f"{category}TestSuite" for category in CATEGORIES}}
    schemas = {job: f"CONFORMANCE_JDBC_{ctx.run_id}_{job.upper()}" for job in jobs}
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        region = cursor.execute("SELECT CURRENT_REGION()").fetchone()[0]
        before = schema_names(cursor, ctx.account.database)
        try:
            for schema in schemas.values():
                cursor.execute(f'CREATE SCHEMA "{ctx.account.database}"."{schema}"')
            env["CLOUD_PROVIDER"] = region.split("_", 1)[0]
            preflight = run_jobs(ctx, source, env, {"preflight": jobs.pop("preflight")}, schemas, DEADLINE_SECONDS)
            if preflight.get(f"net.snowflake.client.internal.jdbc.{PREFLIGHT.replace('#', '::')}") != "passed":
                raise RuntimeError(f"snowflake-jdbc cannot connect to {ctx.endpoint.label}; see {ctx.out / 'preflight'}")
            return run_jobs(ctx, source, env, jobs, schemas, DEADLINE_SECONDS)
        finally:
            for schema in schemas.values():
                cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{schema}"')
            leftover = sorted(schema_names(cursor, ctx.account.database) - before)
            (ctx.out / "leftover-schemas.txt").write_text("".join(f"{name}\n" for name in leftover))
            if leftover:
                print(f"jdbc: schemas that appeared in {ctx.account.database} during the run and remain: {', '.join(leftover)}")


def checkout(source: pathlib.Path) -> pathlib.Path:
    if not source.exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", f"v{VERSION}", REPOSITORY, str(source)], check=True)
    return source


def base_env(ctx, home: pathlib.Path) -> dict[str, str]:
    account, endpoint = ctx.account, ctx.endpoint
    env = {name: value for name, value in os.environ.items() if not name.startswith("SNOWFLAKE_")}
    env.update(
        JAVA_HOME=JAVA_HOME,
        MAVEN_USER_HOME=str(home / "maven-home"),
        XDG_CACHE_HOME=str(home / "xdg-cache"),
        SF_OCSP_RESPONSE_CACHE_DIR=str(home / "ocsp-cache"),
        SNOWFLAKE_TEST_ACCOUNT=account.account,
        SNOWFLAKE_TEST_USER=account.user,
        SNOWFLAKE_TEST_PRIVATE_KEY_FILE=account.private_key_path,
        SNOWFLAKE_TEST_ROLE=account.role,
        SNOWFLAKE_TEST_WAREHOUSE=account.warehouse,
        SNOWFLAKE_TEST_DATABASE=account.database,
        SNOWFLAKE_TEST_HOST=endpoint.host,
        SNOWFLAKE_TEST_PORT=str(endpoint.port),
        SNOWFLAKE_TEST_PROTOCOL=endpoint.protocol,
        # snowflake-jdbc skips the tests that need its vendor test deployment when GITHUB_ACTIONS is set.
        GITHUB_ACTIONS="true",
        TZ="UTC",
    )
    env.pop("WORKSPACE", None)
    trust = endpoints.java_trust_options(endpoint, home / "truststore.p12", f"{JAVA_HOME}/bin/keytool")
    if trust:
        env["JAVA_TOOL_OPTIONS"] = " ".join(trust)
    return env


def maven(home: pathlib.Path, *args: str) -> list[str]:
    return ["./mvnw", "--batch-mode", f"-Dmaven.repo.local={home / 'm2'}", "-DjenkinsIT", "-Dnot-self-contained-jar", *args]


def build(source: pathlib.Path, env, log: pathlib.Path) -> None:
    home = source.parent
    with log.open("w") as out:
        done = subprocess.run(maven(home, "-T", "6", "-DskipTests", "-Dskip.unitTests=true", "package"), cwd=source, env=env, stdout=out, stderr=subprocess.STDOUT)
    if done.returncode:
        raise RuntimeError(f"snowflake-jdbc {VERSION} failed to build; see {log}")


def run_jobs(ctx, source: pathlib.Path, env, jobs: dict[str, str], schemas: dict[str, str], timeout: float) -> dict[str, str]:
    home = source.parent
    running = {}
    try:
        for job, selection in jobs.items():
            tree = home / "runs" / job
            shutil.rmtree(tree, ignore_errors=True)
            shutil.copytree(source, tree, symlinks=True, ignore=shutil.ignore_patterns(".git"))
            shutil.rmtree(tree / "target" / "failsafe-reports", ignore_errors=True)
            log = (ctx.out / f"{job}.log").open("w")
            command = maven(
                home,
                "-Dskip.unitTests=true",
                "-Dmaven.test.failure.ignore=true",
                f"-DintegrationTestSuites={selection}",
                "failsafe:integration-test@DefaultIT",
            )
            job_env = dict(env, SNOWFLAKE_TEST_SCHEMA=schemas[job])
            running[job] = (tree, log, subprocess.Popen(command, cwd=tree, env=job_env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True))
        deadline = time.monotonic() + timeout
        outcomes: dict[str, str] = {}
        failures = []
        for job, (tree, log, process) in running.items():
            try:
                process.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                failures.append(f"{job} (still running at the {timeout // 60:.0f} minute deadline)")
                continue
            reports = ctx.out / job
            if (tree / "target" / "failsafe-reports").exists():
                shutil.copytree(tree / "target" / "failsafe-reports", reports)
            found = results.from_junit(sorted(reports.glob("TEST-*.xml")))
            if process.returncode or not found:
                failures.append(f"{job} (exit {process.returncode}, {len(found)} tests reported)")
            for test, outcome in found.items():
                outcomes[test] = results.worse(outcomes.get(test), outcome)
        if failures:
            raise RuntimeError(f"snowflake-jdbc did not finish {', '.join(failures)}; see the job logs in {ctx.out}")
        return outcomes
    finally:
        for tree, log, process in running.values():
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            log.close()
            shutil.rmtree(tree, ignore_errors=True)


def failure_text(out: pathlib.Path) -> dict[str, str]:
    return results.junit_failure_text(sorted(out.glob("*/TEST-*.xml")))


def schema_names(cursor, database: str) -> set[str]:
    return {row[1] for row in cursor.execute(f'SHOW TERSE SCHEMAS IN DATABASE "{database}"').fetchall()}
