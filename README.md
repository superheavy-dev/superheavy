# Superheavy

Superheavy is an open-source read layer in front of Snowflake. It keeps Apache Iceberg copies of the
tables your reads touch in an S3 bucket in your cloud, answers eligible read queries from those
copies with DuckDB, and sends every other query to Snowflake. Clients keep their Snowflake drivers,
account name and credentials; only the host and port change.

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

The front door answers a statement from the mirror only when every construct in it is on an
allowlist tested against Snowflake, every table it reads has a copy equal to Snowflake within the
table's freshness tolerance, and its policies and session state are known. Otherwise, it goes to
Snowflake. [How Superheavy works](docs/how-it-works.mdx) has the full rules.

## Benchmarks

[`bench/embedded-bi`](bench/embedded-bi/) loads a customer-facing dashboard of eight tiles over 20
million orders and 500 tenants. Each viewer sees one tenant's rows and reloads the dashboard with no
pause, from 10 to 200 concurrent viewers. Answers from `superheavy pgwire` matched Snowflake's value
by value on all 48 checked tile queries.

![Throughput, p95 latency and queries per dollar from 10 to 200 concurrent viewers for Superheavy pgwire, Snowflake XS and Snowflake Interactive XS](docs/assets/embedded-bi-benchmark.png)

At 200 concurrent viewers:

| Target | Queries per second | p95 latency | Queries per dollar |
| --- | ---: | ---: | ---: |
| Superheavy pgwire, cold | 662 | 507 ms | 582,645 |
| Snowflake XS, cold | 132 | 1,815 ms | 18,672 |
| Snowflake XS, warm (result cache) | 2,204 | 255 ms | 49,974 |
| Snowflake Interactive XS, cold | 170 | 1,249 ms | 61,172 |

At 10 viewers, pgwire's p95 is 28 ms, against 96 ms on Interactive XS and 244 ms on XS cold. pgwire
ran on the load generator's host; Snowflake ran in AWS ap-northeast-2, 46 ms away for a constant
`SELECT`.
Queries per dollar use $3.00 a credit (Enterprise, US). Snowflake pays warehouse credits plus the
gross cloud-services credits measured per statement, 4.5 to 15 per million queries, before the
daily allowance that waives up to 10% of warehouse credits. pgwire pays a
c8g.4xlarge at $0.638 an hour plus the sync daemon's warehouse at 1.15 credits an hour.

The server and the load generator shared one Mac mini (Apple M5 Pro, 18 cores, 64 GB), where pgwire
was CPU-bound at 16 cores; the c8g.4xlarge price assumes the same throughput on its 16 vCPUs, which
was not measured. Figures are medians of 3 runs for Snowflake and 4 for pgwire, 20 s each. pgwire
refused 2.4% of statements with `0A000:no_common_instant` while the sync daemon re-copied a table;
the 200-viewer row had no refusals.

## Install

Superheavy is one command, `superheavy`, for macOS 11 or later and Linux, on arm64 and x86_64:

```sh
curl -fsSL https://raw.githubusercontent.com/superheavy-dev/superheavy/main/install.sh | sh
```

The script installs the latest release to `~/.local/bin` after checking its SHA-256. The same
binary is on Homebrew (`brew install superheavy-dev/tap/superheavy`) and PyPI, so
`uvx superheavy estimate` runs it with nothing installed. Tagged releases also publish
`ghcr.io/superheavy-dev/superheavy:<version>` for linux/amd64 and linux/arm64.

| Command | What it does |
| --- | --- |
| `superheavy estimate` | Reads your account's usage logs and prints what Superheavy would save a month; `--html` also writes a report that opens offline. |
| `superheavy sync plan`, `approve`, `run` | Picks the tables worth mirroring, records their approval, and keeps the mirror fresh. |
| `superheavy front-door <config.toml>` | Serves the Snowflake driver protocol, answers eligible statements from the mirror and forwards the rest. |
| `superheavy pgwire <config.toml>` | Answers Postgres clients from the mirror, scoped per tenant by signed tokens. |
| `superheavy bypass on\|off\|status <config.toml>` | Sends every query live to Snowflake from the next statement, or serves from the mirror again. |
| `superheavy telemetry status\|enable\|disable\|show` | Shows or changes whether anonymous usage data is sent. |

## Quickstart

Estimate the savings with a read-only role ([setup SQL](docs/estimate.mdx)):

```sh
superheavy estimate --credit-price 2.60 --html superheavy-estimate.html
```

`--html` writes a report that opens offline. The top of it, for a sample account, shows net savings
a month and a year and the reads the mirror answers; the rest lists why reads stay on Snowflake and
what each warehouse saves once the served reads move.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/estimate-report-dark.png">
  <img alt="Superheavy savings estimate HTML report for a sample account: net savings of $2,277 to $3,379 a month, 58% of read spend answered from the mirror" src="docs/assets/estimate-report.png" width="760">
</picture>

Plan and approve the tables to mirror, and keep them fresh, with the role from the
[quickstart's setup SQL](docs/quickstart.mdx#3-plan-and-approve-the-mirror) and `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_PATH`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`,
`SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA` set:

```sh
superheavy sync plan --credit-price 2.60
superheavy sync approve --revision <revision> SALES.PUBLIC.ORDERS
superheavy sync run --root sync
```

Start a front door that reads the mirror, with a dashboard:

```toml
listen = "127.0.0.1:8085"
snowflake = "https://myorg-myaccount.snowflakecomputing.com"
audit_log = "audit.jsonl"

[clients]
allow = ["127.0.0.1/32", "::1/128"]

[mirror]
source = "MYORG-MYACCOUNT"
store = "sync/store"
work_dir = "worker"

[ui]
listen = "127.0.0.1:8086"
estimate = "superheavy-estimate.csv"
```

```sh
superheavy front-door front-door.toml
```

Then point a driver's host, port and protocol at it, keeping the account name:

```python
import snowflake.connector

conn = snowflake.connector.connect(
    account="myorg-myaccount", user="analyst",
    authenticator="SNOWFLAKE_JWT", private_key_file="/path/to/analyst.p8",
    host="127.0.0.1", port=8085, protocol="http",
)
```

[Quickstart](docs/quickstart.mdx) walks through each step.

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
| [Development](docs/development.mdx) | Checks, live tests and driver tests. |

## Telemetry

`superheavy estimate`, `superheavy sync` and `superheavy front-door` send anonymous usage data:
commands, flag names, durations, error kinds, counts, the reasons statements went to Snowflake and
the estimate's savings figures, never data, SQL, names or credentials. [TELEMETRY.md](TELEMETRY.md)
lists every field. `DO_NOT_TRACK=1`, `SUPERHEAVY_TELEMETRY=off` or `superheavy telemetry disable`
turns it off, and it is off in CI.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

[Development](docs/development.mdx) has the live checks against Snowflake and the driver tests.

## License

Apache-2.0. See [LICENSE](LICENSE).
