# Client conformance

Superheavy must work with Snowflake's own clients unchanged. This directory runs those clients' own
test suites, plus dbt and Metabase, against an endpoint: Snowflake itself, or a Superheavy
server. Each run writes a pass, fail, error and skip summary per suite. A run through Superheavy is
judged against the direct baseline in `baseline/`, not against zero failures, because some upstream
tests fail or skip on any customer account.

## Running

Prerequisites: [uv](https://docs.astral.sh/uv/), git, and network access to GitHub, PyPI and Maven
Central on first use. Each suite lists what else it needs below. Every suite connects as a key-pair
user whose role can create schemas in the target database:

```sh
export SNOWFLAKE_ACCOUNT=<org>-<account> SNOWFLAKE_USER=<user> \
  SNOWFLAKE_PRIVATE_KEY_PATH=<unencrypted PKCS#8 PEM> SNOWFLAKE_ROLE=<role> \
  SNOWFLAKE_WAREHOUSE=<warehouse> SNOWFLAKE_DATABASE=<database>
```

dbt and Metabase read the generated tables in schema `TESTDATA`. Load them first with
`cargo run -p superheavy-testdata -- snowflake`.

```sh
conformance/run suite python-connector python-connector-4 jdbc gosnowflake nodejs dotnet odbc dbt metabase  # direct to Snowflake
conformance/run suite jdbc --endpoint https://<account>.localtest.me:8443 --ca-file bundle.pem --compare   # through Superheavy
conformance/run compare conformance/baseline/jdbc.json conformance-runs/<time>/jdbc/summary.json
conformance/run credits --since 2026-12-03T13:00:00Z                                  # metered warehouse credits
```

`--endpoint` takes `direct` (the default) or a Superheavy server as `https://host:port`; plain HTTP and
credentials in the URL are refused.
`--ca-file` is a PEM bundle for a Superheavy server whose certificate is not publicly trusted. Go and Java clients
trust only that bundle, and result chunks come straight from cloud storage, so it must also hold
the public roots. Drivers fall back to the host's first label for the account, so give a local
Superheavy server a name that starts with the account and resolves to it, such as
`<account>.localtest.me`, and a certificate for that name. Containers
reach a host name that resolves to loopback through Docker's host gateway under the same name, so
TLS verification still checks it. Each suite
writes its raw logs, `summary.json` and, with `--compare`, `compare.json` under `--out` (default
`conformance-runs/<time>/`). `--compare` exits non-zero when a test that passes in the baseline does
not pass. The runner suspends the warehouse when it finishes, and on Ctrl-C or SIGTERM it first
stops the suite's processes and containers and then suspends it. Containers keep no log of their
own; the runner captures their output and removes the private key before writing it. Clones, virtual environments and
build caches go to `SUPERHEAVY_CONFORMANCE_CACHE` (default `~/.cache/superheavy-conformance`).

A run fails, and `--compare` exits non-zero whatever the baseline says, when a suite cannot
finish: a build, launcher or connection failure, a crash or timeout, a test runner exit other than
its ordinary "some tests failed" status, a "some tests failed" exit that no failed test explains
(such as a Mocha hook or an xUnit fixture failing after every test it covers reported), or a
selected test that never reports a result. An ordinary
test failure does not fail the run by itself; `--compare` fails it only when that test passes in the
baseline.

A Superheavy server whose certificate comes from a private test CA breaks a few upstream tests for reasons
outside Superheavy: the CA publishes no CRL or OCSP responder, a test starts a child process that
does not get the bundle, or a test assumes a `snowflakecomputing.com` host.
`known-differences.json` lists them per suite, by test id, with the outcome the setup causes
(`failed` or `error`), a regular expression for the failure text that shows the cause, and the
reason. They apply only to a run through Superheavy with `--ca-file`, and only until a publicly trusted
certificate replaces the test CA. The runner reads each listed test's failures from the suite's
retained output (each JUnit failure or error, or each Go `file.go:line:` message and panic, the
subtests' included) and, when every one of them matches the cause, records the matched texts in
`summary.json` under `evidence`. `--compare` and `conformance/run compare` report a regression
under `known`, not `regressed`, only when the test has the listed outcome and that evidence; a
listed test that is missing, skipped, fails another way, or fails for the listed cause and another
one as well is a regression. A listed test that no longer regresses, because it passes
or is gone, is reported under `stale` so its entry can be removed.

To record a new baseline, run a suite with `--endpoint direct` and copy its `summary.json` to
`baseline/<suite>.json`.

## Suites

**python-connector** runs snowflake-connector-python 5.2.0's own live tests from the
snowflakedb/drivers repository (tag `snowflake-connector-python/5.2.0`, `python/tests/integ` and
`python/tests/e2e`). It installs the published wheel with its test and pandas extras into a cached
Python 3.12 venv, points the tests at the endpoint's host, port and protocol, and runs them with
8 pytest-xdist workers and no reruns. It keeps the connector's default marker filter and its
120-second per-test timeout. Excluded: unit tests, tests that only talk to WireMock or a mocked
driver core, and tests that create databases (`harness/suites/python_connector_plugin/` lists them).

**python-connector-4** runs snowflake-connector-python 4.7.5's live tests, the last 4.x patch line
that checks OCSP on every connection by default, from snowflakedb/snowflake-connector-python (tag
`v4.7.5`, `test/integ`). It installs the published wheel with its development extras into a
cached Python 3.12 venv, supplies the tests' `parameters.py` with the endpoint's host, port and
protocol and key-pair authentication, and runs them with 8 pytest-xdist workers, the connector's
integ marker filter (no SSO, pandas, Lambda or asyncio tests), the public-CI expectations, a
300-second per-test timeout and no reruns, including for tests marked flaky. Each worker's schema
is named after the run. Tests marked for one cloud run only on the account's cloud. Excluded: tests
that only talk to WireMock or a local MITM proxy, and tests that create databases or users
(`harness/suites/python_connector_4_plugin/` lists them). A run that exceeds 16 minutes, an xdist
worker crash, or two results for one test id fail the run. `--ca-file` is passed to the connector
as `REQUESTS_CA_BUNDLE`, which replaces its public roots.

**jdbc** runs snowflake-jdbc 4.4.1's integration tests. It needs JDK 21 at
`/opt/homebrew/opt/openjdk@21`. It builds the tagged release with the Maven wrapper, checks one
connection, then runs the Arrow, Connection, Core, DatabaseMetaData, Diagnostic, Loader, Others,
ResultSet and Statement categories in parallel, each in its own schema. Excluded: Authentication
and WIF (identity providers and cloud workload identities), ArcReactor (restricted region), FIPS and
the offline unit tests. Tests that need Snowflake's internal test deployment skip, as in the
driver's public CI.

**gosnowflake** needs Docker. It builds gosnowflake v2.4.0's test binaries and runs them in
`golang:1.27.3-bookworm` containers on the host's architecture, using key-pair (JWT)
authentication, so direct runs and runs through Superheavy share one platform; the macOS keychain tests do not
exist there. Each container copies the checkout and binaries from read-only mounts, and reads the
key from a read-only mount. With `--ca-file` the bundle is mounted and set as `SSL_CERT_FILE`. The
root package runs in parallel shards, each in its own container and schema. Excluded: tests that
only talk to WireMock, tests that set structured-type parameters only Snowflake's own accounts
accept (they fail or hang), tests that create databases, warehouses or users or switch to
SYSADMIN, one test that writes to the user's credential store, one offline unit test whose subtest
names embed the current time, and offline tests that call `authenticate()` with stubbed HTTP
functions, which wait forever unless an earlier test in the same process opened a connection. A
shard that exits without finishing, or two tests that report the same id, fail the run. Password,
MFA, OAuth, Okta, PAT and workload-identity tests skip themselves.

**nodejs** runs snowflake-sdk 3.4.1's integration tests (`test/integration` at tag `v3.4.1`). It
needs Node.js 22 at `/opt/homebrew/opt/node@22`. It installs the driver's development dependencies
with npm as they resolved on the release day, lists the tests with mocha's dry run, checks one
connection, then runs each test file in its own process and its own schema, six at a time, with the
driver's 180-second per-test timeout and no retries. The driver's hang web server, which some HTTP
client and OCSP tests expect on port 12345, runs beside them. `--ca-file` reaches the driver as
`NODE_EXTRA_CA_CERTS`. Tests under a failed mocha hook count as errors. Excluded:
`test/integration/wiremock` and other tests that only talk to a local WireMock server, one suite that
creates databases, and two pairs of tests that share a title, so their results cannot be told apart
(`harness/suites/nodejs.py` lists them). A runner exit that does not match its failure count, a
test that never reports, or a result for a test that was not selected fails the run.

**dotnet** needs Docker. It runs snowflake-connector-net 6.5.0's integration tests (tag `v6.5.0`,
`Snowflake.Data.Tests.IntegrationTests`) for net10.0 in `mcr.microsoft.com/dotnet/sdk:10.0.404`,
with the checkout and a NuGet cache mounted and the key mounted read-only. It checks one connection,
then runs the command, data reader, binding, multi-statement, transaction, adapter, factory, vector,
DECFLOAT, number-overflow and structured-type classes, plus SFConnectionIT, with xunit's default
parallelism and the connector's own single retry; outcomes come from xunit's TRX report. Excluded,
to keep a run to a few minutes of warehouse time: the connection-pool and async connection classes
(they wait out session expiry and login timeouts), SFDbCommandITAsync and SFDbCommandITSlow
(long `SYSTEM$WAIT` calls and a multi-billion-row insert), stage transfers, large results and LOBs,
client configuration file tests, and CertificateRevocationIT, which the connector skips. The
structured-type tests and two multi-statement tests fail on customer accounts because they set
session parameters that only Snowflake's own accounts accept. `--ca-file` is installed into the
container's trust store.

**dbt** installs dbt-core 1.12.8 and dbt-snowflake 1.12.6 into a cached venv, writes a key-pair
profile that takes host, port and protocol from the endpoint, and runs `dbt build` twice on the
project in `dbt/`: a seed, a view, a table and an incremental merge model over the generated tables,
with generic tests and one singular test on timestamp precision. Nodes are reported per pass
(`build1::`, `build2::`); the second pass runs the incremental merge. dbt-snowflake's profile has no
CA setting, so with `--ca-file` a `sitecustomize` module (`harness/suites/dbt_sitecustomize/`)
passes the bundle to every connection as the connector's `extra_root_store_path`.

**metabase** needs Docker. It starts `metabase/metabase:v0.65.8.1` on a free local port, completes
setup through the API and adds Snowflake with key-pair auth, the key mounted read-only and the host
as the container sees it (`localhost` and loopback addresses become `host.docker.internal`). With
`--ca-file` the bundle becomes a PKCS12 truststore, mounted read-only and named in
`JAVA_TOOL_OPTIONS`; this needs `keytool` from JDK 21 at `/opt/homebrew/opt/openjdk@21`. After the
first schema sync it checks that the three generated tables are found and that a native SQL row count, an MBQL count
and a filtered, grouped MBQL question return Snowflake's counts.

**odbc** needs Docker on an arm64 host. It downloads Snowflake's ODBC driver 4.4.0 for Linux
aarch64 as a DEB from Snowflake's client repository, checks its pinned SHA-256, and builds an image
from `python:3.13.18-slim-trixie` with unixODBC and pyodbc 5.5.0 (`harness/suites/odbc_probe/`).
The build's first stage verifies the DEB's signature with GnuPG against Snowflake's ODBC 4.x signing
key, which `odbc_probe/` carries and `odbc.SIGNING_KEY_FINGERPRINT` pins, and fails unless the
signature is valid and made by that key; the driver files are extracted only from the verified
package and its install scripts never run. Nothing is installed on the host; `docker image rm
superheavy-conformance-odbc:4.4.0` and deleting `odbc/` in the cache remove everything.
The key and any `--ca-file` bundle are mounted read-only, and the driver trusts the bundle through
its `CUSTOM_ROOT_STORE_PATH` setting. Snowflake does not publish the driver's own tests, so the suite runs named checks over the generated tables:
row counts, column metadata from `SQLColumns` and the result description for every type family,
each TYPE_MATRIX, PRECISION_PAIRS and SEMI_STRUCTURED column's values and NULLs, parameter binding,
a 200,000-row fetch in batches, DDL and DML in a throwaway schema, and commit and rollback. Expected
values come from the Python connector reading the same rows, not from ODBC.
