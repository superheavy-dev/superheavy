"""snowflake-connector-net's own integration tests, built and run in the .NET SDK container.

Snowflake.Data.Tests is built from the release tag for net10.0 inside the official SDK image, with
the checkout and a NuGet cache mounted and the private key mounted read-only where the tests look
for it. The classes in CLASSES run with xunit's defaults (collections in parallel, one thread per
container CPU) and keep the connector's own single retry of a failed test. CI is set, as in the
connector's public CI, and the cloud is taken from the account's region. The tests create their own
schema, named from SNOWFLAKE_TEST_SCHEMA plus a GUID, so every schema that starts with the run's
prefix is dropped afterwards.

The other integration classes are not run, so that a run stays under about seven minutes of
warehouse time; on a 4-CPU, 6 GiB Docker VM the whole namespace's test process was killed (exit
137) after seven minutes, before it finished. Not run: the connection-pool classes and SFConnectionITAsync, which wait out session expiry,
pool queues and login timeouts; SFDbCommandITAsync and SFDbCommandITSlow, which wait on
SYSTEM$WAIT for up to a minute or insert billions of rows; SFPutGetTest, SFPutFromMemoryIT and
FileUploadDownloadLargeFilesIT, which move files through stages; ChunkDownloadCancellationTest,
MaxLobSizeIT and SFMaxLobSizeSwitchIT, which fetch large results and LOBs; EasyLoggingIT and
SFConnectionWithTomlIT, which test client-side configuration files; and CertificateRevocationIT,
which the connector skips.
"""

import os
import pathlib
import signal
import subprocess
import xml.etree.ElementTree as ET

from harness import account as accounts
from harness import endpoint as endpoints

VERSION = "6.5.0"
REPOSITORY = "https://github.com/snowflakedb/snowflake-connector-net"
IMAGE = "mcr.microsoft.com/dotnet/sdk:10.0.404"
FRAMEWORK = "net10.0"
NAMESPACE = "Snowflake.Data.Tests.IntegrationTests"
SOURCE_IN_CONTAINER = "/work/src"
BIN_IN_CONTAINER = f"{SOURCE_IN_CONTAINER}/Snowflake.Data.Tests/bin/Debug/{FRAMEWORK}"
KEY_IN_CONTAINER = "/work/rsa_key_dotnet_conformance.p8"
CA_IN_CONTAINER = "/usr/local/share/ca-certificates/superheavy-endpoint.crt"
PREFLIGHT = f"{NAMESPACE}.SFConnectionITAsync.TestBasicConnection"
PREFLIGHT_SECONDS = 5 * 60
RUN_SECONDS = 12 * 60
CLASSES = (
    "SFConnectionIT", "SFConnectionManualIT", "SFDbCommandIT", "SFDbDataReaderIT*", "SFDbDataReaderGetEnumeratorIT*",
    "SFBindTestIT", "SFMultiStatementsIT*", "SFDbTransactionIT", "SFDbAdaptorIT", "SFDbFactoryIT", "SFStatementTypeTest",
    "SFReusableChunkTest", "VectorTypesIT*", "DecfloatIT*", "NumberOverflowAsStringIT*", "Structured*",
)
SELECTION = [arg for name in CLASSES for arg in ("-class", f"{NAMESPACE}.{name}")]
OUTCOMES = {"Passed": "passed", "Failed": "failed", "NotExecuted": "skipped"}
TRX = "{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}"


def run(ctx) -> dict[str, str]:
    source = checkout(ctx.cache / "dotnet" / f"snowflake-connector-net-{VERSION}")
    nuget = ctx.cache / "dotnet" / "nuget"
    nuget.mkdir(parents=True, exist_ok=True)
    redact = accounts.redactor(ctx.account.private_key_path)
    container = f"superheavy-conformance-dotnet-{ctx.run_id}"
    prefix = f"CONFORMANCE_DOTNET_{ctx.run_id}"
    with accounts.connect(ctx.account) as connection:
        cursor = connection.cursor()
        cloud = cursor.execute("SELECT CURRENT_REGION()").fetchone()[0].split("_", 1)[0]
        try:
            try:
                subprocess.run(
                    ["docker", "run", "-d", "--log-driver", "none", "--name", container, *endpoints.docker_args(ctx.endpoint), *trust_mount(ctx.endpoint),
                     "-v", f"{source}:{SOURCE_IN_CONTAINER}", "-v", f"{nuget}:/root/.nuget/packages",
                     "-v", f"{ctx.account.private_key_path}:{KEY_IN_CONTAINER}:ro", "--tmpfs", "/results",
                     "-e", "DOTNET_CLI_TELEMETRY_OPTOUT=1", "-e", "DOTNET_NOLOGO=1", IMAGE, "sleep", "infinity"],
                    check=True, capture_output=True,
                )
                return run_in_container(ctx, container, prefix, cloud, redact)
            finally:
                subprocess.run(["docker", "rm", "-f", container], capture_output=True)
        finally:
            for (name,) in cursor.execute(
                f'SELECT schema_name FROM "{ctx.account.database}".INFORMATION_SCHEMA.SCHEMATA WHERE STARTSWITH(schema_name, %s)', (prefix,),
            ).fetchall():
                cursor.execute(f'DROP SCHEMA IF EXISTS "{ctx.account.database}"."{name}" CASCADE')


def trust_mount(endpoint) -> list[str]:
    return ["-v", f"{pathlib.Path(endpoint.ca_file).resolve()}:{CA_IN_CONTAINER}:ro"] if endpoint.ca_file else []


def run_in_container(ctx, container: str, prefix: str, cloud: str, redact) -> dict[str, str]:
    in_container = ["docker", "exec", "-w", BIN_IN_CONTAINER, container]
    steps = (
        ("trust", ["docker", "exec", container, "update-ca-certificates"]),
        ("build", ["docker", "exec", "-w", SOURCE_IN_CONTAINER, container, "dotnet", "build",
                   "Snowflake.Data.Tests/Snowflake.Data.Tests.csproj", "-f", FRAMEWORK, "-m:6",
                   "-p:DefineAdditionalConstants=SF_PUBLIC_ENVIRONMENT"]),
        ("clean-parameters", [*in_container, "rm", "-f", "parameters.json"]),
    )
    for name, command in steps:
        done = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        (ctx.out / f"{name}.log").write_text(redact(done.stdout.decode(errors="replace")))
        if done.returncode:
            raise RuntimeError(f"{name} failed in the {IMAGE} container (exit {done.returncode}); see {ctx.out / (name + '.log')}")
    listing = subprocess.run([*in_container, "./Snowflake.Data.Tests", *SELECTION, "-list", "methods", "-noLogo"], capture_output=True, text=True)
    selected = {line.strip() for line in listing.stdout.splitlines() if line.startswith(NAMESPACE + ".")}
    if listing.returncode or not selected:
        raise RuntimeError(f"listing the tests failed (exit {listing.returncode}): {redact(listing.stderr)[-2000:]}")

    def job(name: str, filters: list[str], expected: set[str], timeout: float) -> dict[str, str]:
        env = test_env(ctx, f"{prefix}_{name.upper()}", cloud)
        command = ["docker", "exec", "-w", BIN_IN_CONTAINER, *(arg for item in env.items() for arg in ("-e", "=".join(item))), container,
                   "./Snowflake.Data.Tests", *filters, "-noLogo", "-noColor", "-trx", f"/results/{name}.trx"]
        return execute(ctx.out, name, command, [*in_container, "cat", f"/results/{name}.trx"], expected, redact, timeout)

    if set(job("preflight", ["-method", PREFLIGHT], {PREFLIGHT}, PREFLIGHT_SECONDS).values()) != {"passed"}:
        raise RuntimeError(f"snowflake-connector-net cannot connect through {ctx.endpoint.label}; see {ctx.out / 'preflight.log'}")
    return job("tests", SELECTION, selected, RUN_SECONDS)


def test_env(ctx, schema: str, cloud: str) -> dict[str, str]:
    return {
        "SNOWFLAKE_TEST_ACCOUNT": ctx.account.account,
        "SNOWFLAKE_TEST_USER": ctx.account.user,
        "SNOWFLAKE_TEST_ROLE": ctx.account.role,
        "SNOWFLAKE_TEST_WAREHOUSE": ctx.account.warehouse,
        "SNOWFLAKE_TEST_DATABASE": ctx.account.database,
        "SNOWFLAKE_TEST_SCHEMA": schema,
        "SNOWFLAKE_TEST_HOST": endpoints.container_host(ctx.endpoint),
        "SNOWFLAKE_TEST_PORT": str(ctx.endpoint.port),
        "SNOWFLAKE_TEST_PROTOCOL": ctx.endpoint.protocol,
        "snowflake_cloud_env": cloud,
        "CI": "true",
        "TZ": "UTC",
    }


def checkout(source: pathlib.Path) -> pathlib.Path:
    if not (source / ".git").exists():
        subprocess.run(["git", "clone", "--quiet", "--depth", "1", "--branch", f"v{VERSION}", REPOSITORY, str(source)], check=True)
    return source



def test_id(class_name: str, display_name: str) -> str:
    return class_name.removeprefix(NAMESPACE + ".") + "::" + display_name.removeprefix(class_name + ".")


def execute(out: pathlib.Path, name: str, command: list[str], read_trx: list[str], expected: set[str], redact, timeout: float) -> dict[str, str]:
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
    try:
        try:
            output, _ = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{name} was still running after {timeout / 60:.0f} minutes") from None
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
    log = out / f"{name}.log"
    log.write_text(redact(output.decode(errors="replace")))
    if process.returncode not in (0, 1):
        raise RuntimeError(f"{name}: the xunit runner exited with {process.returncode}; see {log}")
    trx = subprocess.run(read_trx, capture_output=True)
    if trx.returncode:
        raise RuntimeError(f"{name}: no TRX results (exit {trx.returncode}); see {log}")
    text = redact(trx.stdout.decode(errors="replace"))
    (out / f"{name}.trx").write_text(text)
    outcomes, reported = parse_trx(text)
    missing = sorted(expected - reported)
    if missing:
        raise RuntimeError(f"{name}: {len(missing)} selected tests never reported, among them {', '.join(missing[:5])}; see {log}")
    failing = sum(outcome in ("failed", "error") for outcome in outcomes.values())
    counters = ET.fromstring(text).find(f"{TRX}ResultSummary/{TRX}Counters")
    errors = int(counters.get("error", "0")) if counters is not None else 0
    # xUnit v3 counts only cleanup failures and fatal errors as TRX errors, never a failed test.
    if errors:
        raise RuntimeError(f"{name}: the xunit runner counted {errors} errors outside any test result, such as a fixture's cleanup; see {log}")
    if process.returncode != (1 if failing else 0):
        raise RuntimeError(f"{name}: the xunit runner exited with {process.returncode}, but {failing} tests failed; see {log}")
    return outcomes


def parse_trx(text: str) -> tuple[dict[str, str], set[str]]:
    root = ET.fromstring(text)
    methods = {
        test.get("id"): test.find(f"{TRX}TestMethod")
        for test in root.iter(f"{TRX}UnitTest")
    }
    outcomes: dict[str, str] = {}
    reported: set[str] = set()
    for result in root.iter(f"{TRX}UnitTestResult"):
        method = methods[result.get("testId")]
        identifier = test_id(method.get("className"), result.get("testName"))
        if identifier in outcomes:
            raise RuntimeError(f"two results share the id {identifier}")
        outcomes[identifier] = OUTCOMES.get(result.get("outcome"), "error")
        reported.add(f"{method.get('className')}.{method.get('name')}")
    if not outcomes:
        raise RuntimeError("the TRX file holds no results")
    return outcomes, reported
