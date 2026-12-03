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
conformance/run suite jdbc --endpoint https://localhost:8443 --ca-file ca.pem --compare   # through a front door
conformance/run compare conformance/baseline/jdbc.json conformance-runs/<time>/jdbc/summary.json
conformance/run credits --since 2026-12-03T13:00:00Z                                  # metered warehouse credits
```

`--endpoint` takes `direct` (the default) or the front door as `https://host:port`; plain HTTP and
credentials in the URL are refused.
`--ca-file` is a PEM bundle for a front door whose certificate is not publicly trusted. Each suite
writes its raw logs, `summary.json` and, with `--compare`, `compare.json` under `--out` (default
`conformance-runs/<time>/`). `--compare` exits non-zero when a test that passes in the baseline does
not pass. The runner suspends the warehouse when it finishes. Clones, virtual environments and
build caches go to `SUPERHEAVY_CONFORMANCE_CACHE` (default `~/.cache/superheavy-conformance`).

A run fails, and `--compare` exits non-zero whatever the baseline says, when a suite cannot
finish: a build, launcher or connection failure, a crash or timeout, a test runner exit other than
its ordinary "some tests failed" status, or a selected test that never reports a result. An ordinary
test failure does not fail the run by itself; `--compare` fails it only when that test passes in the
baseline.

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

**gosnowflake** runs gosnowflake v2.4.0's tests with Go 1.27, using key-pair (JWT) authentication.
The root package runs in parallel shards, each in its own schema. Excluded: tests that only talk to WireMock, tests that set
structured-type parameters only Snowflake's own accounts accept (they fail or hang), tests that
create databases, warehouses or users or switch to SYSADMIN, one test that writes to the macOS
keychain, and one offline unit test whose subtest names embed the current time. A shard that exits
without finishing, or two tests that report the same id, fail the run. Password, MFA, OAuth, Okta, PAT and workload-identity tests skip themselves. On macOS,
`--ca-file` is refused because Go there ignores `SSL_CERT_FILE`.

**dbt** installs dbt-core 1.12.8 and dbt-snowflake 1.12.6 into a cached venv, writes a key-pair
profile that takes host, port and protocol from the endpoint, and runs `dbt build` twice on the
project in `dbt/`: a seed, a view, a table and an incremental merge model over the generated tables,
with generic tests and one singular test on timestamp precision. Nodes are reported per pass
(`build1::`, `build2::`); the second pass runs the incremental merge.

**metabase** needs Docker. It starts `metabase/metabase:v0.65.8.1` on a free local port, completes
setup through the API and adds Snowflake with key-pair auth, the key mounted read-only and the host
as the container sees it (`localhost` becomes `host.docker.internal`). After the first schema sync
it checks that the three generated tables are found and that a native SQL row count, an MBQL count
and a filtered, grouped MBQL question return Snowflake's counts.

dbt and Metabase do not support `--ca-file` yet: dbt-snowflake has no CA-bundle setting and the
Metabase JVM needs a truststore inside the container.
