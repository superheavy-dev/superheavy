# Client conformance

Superheavy must work with Snowflake's own clients unchanged. This directory runs those clients' own
test suites, plus dbt and Metabase, against an endpoint: Snowflake itself, or a Superheavy front
door. Each run writes a pass, fail, error and skip summary per suite. A run through the front door is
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
conformance/run suite python-connector jdbc gosnowflake dbt metabase              # direct to Snowflake
conformance/run suite jdbc --endpoint https://<account>.localtest.me:8443 --ca-file bundle.pem --compare   # through a front door
conformance/run compare conformance/baseline/jdbc.json conformance-runs/<time>/jdbc/summary.json
conformance/run credits --since 2026-12-03T13:00:00Z                                  # metered warehouse credits
```

`--endpoint` takes `direct` (the default) or the front door as `https://host:port`; plain HTTP and
credentials in the URL are refused.
`--ca-file` is a PEM bundle for a front door whose certificate is not publicly trusted. Go and Java clients
trust only that bundle, and result chunks come straight from cloud storage, so it must also hold
the public roots. Drivers fall back to the host's first label for the account, so give a local
front door a name that starts with the account and resolves to it, such as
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
its ordinary "some tests failed" status, or a selected test that never reports a result. An ordinary
test failure does not fail the run by itself; `--compare` fails it only when that test passes in the
baseline.

A front door whose certificate comes from a private test CA breaks a few upstream tests for reasons
outside Superheavy: the CA publishes no CRL or OCSP responder, a test starts a child process that
does not get the bundle, or a test assumes a `snowflakecomputing.com` host.
`known-differences.json` lists them per suite, by test id, with the outcome the setup causes
(`failed` or `error`), a regular expression for the failure text that shows the cause, and the
reason. They apply only to a front-door run with `--ca-file`, and only until a publicly trusted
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

**jdbc** runs snowflake-jdbc 4.4.1's integration tests. It needs JDK 21 at
`/opt/homebrew/opt/openjdk@21`. It builds the tagged release with the Maven wrapper, checks one
connection, then runs the Arrow, Connection, Core, DatabaseMetaData, Diagnostic, Loader, Others,
ResultSet and Statement categories in parallel, each in its own schema. Excluded: Authentication
and WIF (identity providers and cloud workload identities), ArcReactor (restricted region), FIPS and
the offline unit tests. Tests that need Snowflake's internal test deployment skip, as in the
driver's public CI.

**gosnowflake** needs Docker. It builds gosnowflake v2.4.0's test binaries and runs them in
`golang:1.27.3-bookworm` containers on the host's architecture, using key-pair (JWT)
authentication, so direct and front-door runs share one platform; the macOS keychain tests do not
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
