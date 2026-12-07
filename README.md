# Superheavy

Superheavy answers Snowflake reads from Apache Iceberg copies in your cloud and sends every other
statement to Snowflake. Its `estimate` command reads your account's usage views and prints what
that split would save a month:

```sh
uvx superheavy estimate --html superheavy-estimate.html
```

`--html` also writes a report that opens offline. Its top shows net savings a month and a year and
the share of read spend the mirror answers, here for a generated sample account:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/estimate-report-dark.png">
  <img alt="Superheavy savings estimate HTML report for a sample account: net savings of $2,277 to $3,379 a month, 58% of read spend answered from the mirror" src="docs/assets/estimate-report.png" width="760">
</picture>

## What the estimate reads

The estimate signs in with a connection from the Snowflake CLI's `~/.snowflake/connections.toml`
and runs only `SELECT`s on `SNOWFLAKE.ACCOUNT_USAGE` and `SHOW WAREHOUSES`. Its role needs two
database roles and a warehouse:

```sql
create role superheavy_estimate;
grant database role snowflake.usage_viewer to role superheavy_estimate;
grant database role snowflake.governance_viewer to role superheavy_estimate;
grant usage on warehouse my_xsmall_wh to role superheavy_estimate;
grant role superheavy_estimate to user my_user;
```

It reads the last 30 days (`--days`) and leaves out the newest 8 hours, which the usage views have
not filled yet. Credits are priced at $3.00 unless `--credit-price` sets yours. Every figure and its
formula go to `superheavy-estimate.csv`, and `--show-sql` prints each statement without
connecting. [Estimate your savings](docs/estimate.mdx) has every flag and how the numbers are built.

## How it works

```mermaid
flowchart LR
  BI["Snowflake drivers, dbt and BI tools"] --> FD["superheavy front-door"]
  APP["Postgres clients"] --> PG["superheavy pgwire"]
  FD -- "eligible reads" --> M[("Iceberg mirror in S3")]
  FD -- "everything else" --> SF["Snowflake"]
  PG --> M
  SYNC["superheavy sync run"] -- "copies and commits" --> M
  SYNC -- "polls changes and policies" --> SF
```

`superheavy sync` picks the tables whose copies cost less than the reads they take off Snowflake,
copies them into an S3 bucket in your cloud as Iceberg tables, and keeps them fresh. `superheavy front-door`
serves the Snowflake driver protocol: clients keep their drivers, account name and credentials,
and change the host, port and protocol. It answers a statement from the mirror with DuckDB only when
every construct in it is on an allowlist tested against Snowflake, every table it reads has a copy
equal to Snowflake within the table's freshness tolerance, and its policies and session state are
known. `superheavy pgwire` answers Postgres clients from the same mirror, scoped per tenant by
signed tokens. [How Superheavy works](docs/how-it-works.mdx) has the full rules.

## What stays on Snowflake

The front door sends these to Snowflake and counts the reason:

| Stays on Snowflake | Why |
| --- | --- |
| Writes, DDL, procedure calls and multi-statement requests | The mirror only serves reads. |
| Tables not in the approved plan | They are not mirrored. |
| SQL outside the allowlist | Its results are not tested against Snowflake's. The reason names the construct, such as `not_allowlisted:fn:FLOOR`. |
| A table past its freshness tolerance, or written through the front door since its copy | Its copy is older than the answer may be. |
| Columns under masking or projection policies, and row access policies that depend on more than the role | The mirror cannot reproduce the values or rows Snowflake returns. |
| Sessions with an open transaction or unknown state | The mirror cannot see the transaction's writes. |

`superheavy pgwire` has no Snowflake session behind it, so it fails these statements with a
SQLSTATE. `superheavy bypass` sends every statement to Snowflake from the next one.

Status: v0.1.0, the first release. CI runs Snowflake's Python connector and JDBC driver through a
front door on every code change.

## Benchmarks

[`bench/embedded-bi`](bench/embedded-bi/) loads a customer-facing dashboard of eight tiles over 20
million orders and 500 tenants. Each viewer sees one tenant's rows and reloads with no pause. At 200
concurrent viewers:

| Target | Queries per second | p95 latency | Queries per dollar |
| --- | ---: | ---: | ---: |
| Superheavy pgwire, cold | 662 | 507 ms | 582,645 |
| Snowflake XS, cold | 132 | 1,815 ms | 18,672 |
| Snowflake XS, warm (result cache) | 2,204 | 255 ms | 49,974 |
| Snowflake Interactive XS, cold | 170 | 1,249 ms | 61,172 |

Cold statements carry a unique predicate, so no result cache answers them. pgwire matched
Snowflake value by value on all 48 checked tile queries.

The server and the load generator shared one Mac mini (Apple M5 Pro, 18 cores), where pgwire was
CPU-bound at 16 cores. Snowflake ran in AWS ap-northeast-2, where a constant `SELECT` took 46 ms. Figures are medians of 3 to
4 runs of 20 s. Queries per dollar use $3.00 a credit; the pgwire row prices a c8g.4xlarge at $0.638
an hour, at a throughput not measured on that instance, plus the sync warehouse at 1.15 credits an hour.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/superheavy-dev/superheavy/main/install.sh | sh
```

The script installs the latest release for macOS 11 or later and Linux, on arm64 and x86_64, to
`~/.local/bin` after checking its SHA-256. The same command is on Homebrew
(`brew install superheavy-dev/tap/superheavy`) and PyPI (`uvx superheavy`), and releases publish
`ghcr.io/superheavy-dev/superheavy:<version>` for linux/amd64 and linux/arm64.

## Quickstart

With a key-pair role from the [quickstart's setup SQL](docs/quickstart.mdx#3-plan-and-approve-the-mirror)
in the `SNOWFLAKE_*` variables, plan the mirror, approve its tables and keep them fresh:

```sh
superheavy sync plan
superheavy sync approve --revision <revision> SALES.PUBLIC.ORDERS
superheavy sync run --root sync
```

Then start a front door on the mirror and point a driver's host, port and protocol at it:

```sh
superheavy front-door front-door.toml
```

[Quickstart](docs/quickstart.mdx) has the configuration file and a Python driver example.

## Documentation

| Guide | What it covers |
| --- | --- |
| [Quickstart](docs/quickstart.mdx) | From an estimate to a driver reading from the mirror, on one machine. |
| [Estimate your savings](docs/estimate.mdx) | The read-only role, every flag, how the numbers are built, and the HTML report. |
| [How Superheavy works](docs/how-it-works.mdx) | The mirror, Snowflake-managed Iceberg tables served in place, and what stays on Snowflake. |
| [Security model](docs/security.mdx) | Credentials, network access, the audit log and the fail-closed checks. |
| [Policy-protected tables](docs/policies.mdx) | Masking, projection and row access policies, and the grants they need. |
| [Deploy](docs/deploy.mdx) | The binary, Docker, Helm and Terraform. [`deploy/`](deploy/README.md) has the files. |
| [Run a front door](docs/front-door.mdx) | Every configuration key, the audit log and request limits. |
| [Connect clients](docs/connect.mdx) | Python, JDBC, dbt, Looker, Metabase, Sigma and Hex. |
| [Serve Postgres clients](docs/postgres.mdx) | `superheavy pgwire` and JWT tenant isolation. |
| [Monitoring](docs/monitoring.mdx) | The dashboard, `/metrics`, `/healthz`, Prometheus alerts and Grafana. |
| [Roll back to Snowflake](docs/rollback.mdx) | The bypass switch and repointing clients. |
| [Troubleshooting](docs/troubleshooting.mdx) | Why statements go to Snowflake, and common errors. |
| [Development](docs/development.mdx) | Building, checks, live tests against Snowflake and driver tests. |

## Telemetry

`superheavy estimate`, `sync` and `front-door` send anonymous usage data: commands, flag names,
durations, error kinds, counts, the reasons statements went to Snowflake and the estimate's savings
figures. [TELEMETRY.md](TELEMETRY.md) lists every field. `DO_NOT_TRACK=1`,
`SUPERHEAVY_TELEMETRY=off` or `superheavy telemetry disable` turns it off, and it is off in CI.

## License

Apache-2.0. See [LICENSE](LICENSE).
