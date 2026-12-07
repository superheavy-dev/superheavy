<p align="center">
  <br>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo/dark.svg">
    <img alt="Superheavy" src="docs/logo/light.svg" width="270" height="48">
  </picture>
</p>

<h3 align="center">A Snowflake cache in your own cloud.</h3>

<p align="center">
  Superheavy is an open-source read cache for Snowflake. It copies the tables your tools read most into object storage in your cloud and answers eligible queries there with DuckDB.
  <br>
  <br>
  <a href="https://superheavy.dev/docs/quickstart">Quickstart</a>
  ·
  <a href="https://superheavy.dev/docs">Docs</a>
  ·
  <a href="#benchmarks">Benchmarks</a>
  ·
  <a href="https://superheavy.dev">Website</a>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/estimate-terminal-dark.png">
    <img alt="superheavy estimate in a terminal, for a generated sample account: 30 days of usage at $3.00 a credit, net savings of $2,605 to $3,707 a month after sync and infrastructure costs" src="docs/assets/estimate-terminal-light.png" width="760">
  </picture>
</p>

## Estimate your savings

Superheavy provides an estimate command that reads your query history with read-only access, works
out which queries it could answer, and prints the net saving after its own running cost:

```sh
uvx superheavy estimate
```

Want a report to share? Run this:

```sh
uvx superheavy estimate --pdf
```

It writes `superheavy-estimate.pdf` with the same figures.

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

The newest 8 hours are left out, because the usage views have not filled them yet. Credits are
priced at $3.00 unless `--credit-price` sets yours. Every figure and its formula go to
`superheavy-estimate.csv`, and `--show-sql` prints each statement without connecting. See
[Estimate your savings](https://superheavy.dev/docs/estimate) for every flag and how the numbers are built.

## How it works

```mermaid
flowchart LR
  BI["Snowflake drivers, dbt and BI tools"] --> FD["superheavy serve"]
  APP["Postgres clients"] --> PG["superheavy serve, [pgwire]"]
  FD -- "eligible reads" --> M[("Iceberg copy in S3")]
  FD -- "everything else" --> SF["Snowflake"]
  PG --> M
  SYNC["superheavy serve, [sync]"] -- "copies and commits" --> M
  SYNC -- "polls changes and policies" --> SF
```

Superheavy keeps a copy of the tables those tools read most, stored as Iceberg in object storage in
your cloud and kept in sync with Snowflake. Superheavy picks the tables to copy from your query
history. Superheavy answers eligible queries on its own servers. Otherwise, including on an engine
error, it forwards the query to Snowflake. Snowflake keeps every table and remains the source of
truth.

- With `[sync]` in `superheavy.toml`, `superheavy serve` picks the tables whose copies cost less
  than the reads they take off Snowflake, within a daily cap, copies them into an S3 bucket as
  Iceberg tables, and keeps them in sync.
- `superheavy serve` serves the Snowflake driver protocol. Clients keep their drivers,
  account name and credentials, and change the host, port and protocol.
- Superheavy answers a statement with DuckDB only when every construct in it is on an
  allowlist tested against Snowflake, every table it reads has a copy equal to Snowflake within
  the table's freshness tolerance, and its policies and session state are known.
- With `[pgwire]` in `superheavy.toml`, `superheavy serve` also answers Postgres clients from
  the same copies, scoped per tenant by signed tokens.

See [How Superheavy works](https://superheavy.dev/docs/how-it-works) for the full rules.

## What stays on Snowflake

Superheavy sends these to Snowflake and counts the reason:

| Stays on Snowflake | Why |
| --- | --- |
| Writes, DDL, procedure calls and multi-statement requests | The copy only serves reads. |
| Tables outside `[sync]`, or whose reads do not pay for their copies | They are not copied. |
| SQL outside the allowlist | Its results are not tested against Snowflake's. The reason names the construct, such as `not_allowlisted:fn:FLOOR`. |
| A table past its freshness tolerance, or written through Superheavy since its copy | Its copy is older than the answer may be. |
| Columns under masking or projection policies, and row access policies that depend on more than the role | The copy cannot reproduce the values or rows Snowflake returns. |
| Sessions with an open transaction or unknown state | The copy cannot see the transaction's writes. |

The Postgres listener has no Snowflake session behind it, so it fails these statements with a
SQLSTATE. `bypass = true` in `superheavy.toml` sends every statement from Snowflake drivers to
Snowflake, with no restart.

Status: v0.1.0, the first release. CI runs Snowflake's Python connector and JDBC driver through
Superheavy on every code change.

## Benchmarks

A customer-facing dashboard of eight tiles over 20 million orders and 500 tenants, with each viewer
seeing one tenant's rows and reloading with no pause. At 200 concurrent viewers:

| Target | Queries per second | p95 latency | Queries per dollar |
| --- | ---: | ---: | ---: |
| Superheavy pgwire, cold | 662 | 507 ms | 582,645 |
| Snowflake XS, cold | 132 | 1,815 ms | 18,672 |
| Snowflake XS, warm (result cache) | 2,204 | 255 ms | 49,974 |
| Snowflake Interactive XS, cold | 170 | 1,249 ms | 61,172 |

<p>
  <i>Cold statements carry a unique predicate, so no result cache answers them. pgwire matched Snowflake value by value on all 48 checked tile queries. The server and the load generator shared one Mac mini (Apple M5 Pro, 18 cores), where pgwire was CPU-bound at 16 cores; Snowflake ran in AWS ap-northeast-2, where a constant <code>SELECT</code> took 46 ms. Medians of 3 to 4 runs of 20 s. Queries per dollar use $3.00 a credit; the pgwire row prices a c8g.4xlarge at $0.638 an hour, at a throughput not measured on that instance, plus the sync warehouse at 1.15 credits an hour.<br><a href="bench/embedded-bi/">Run it yourself</a></i>
</p>

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/superheavy-dev/superheavy/main/install.sh | sh
```

The script installs the latest release for macOS 11 or later and Linux, on arm64 and x86_64, to
`~/.local/bin` after checking its SHA-256. The same command is on Homebrew
(`brew install superheavy-dev/tap/superheavy`) and PyPI (`uvx superheavy`), and releases publish
`ghcr.io/superheavy-dev/superheavy:<version>` for linux/amd64 and linux/arm64.

## Serve reads from the copy

With a key-pair role from the [quickstart's setup SQL](https://superheavy.dev/docs/quickstart#3-create-the-sync-role),
name the databases sync may copy and its daily cap under `[sync]` in `superheavy.toml`, preview
what it would copy and spend, then start the server and sync together and point a driver's host,
port and protocol at it:

```sh
superheavy serve superheavy.toml --dry-run
superheavy serve superheavy.toml
```

See the [quickstart](https://superheavy.dev/docs/quickstart) for the configuration file and a Python driver example.

On a server with `[tls]` on port 443, Superheavy needs only the host changed in each client, plus
the account in Go connection strings; [Connect clients](https://superheavy.dev/docs/connect) has the
settings.

## Documentation

- [Quickstart](https://superheavy.dev/docs/quickstart), [Estimate your savings](https://superheavy.dev/docs/estimate) and [How Superheavy works](https://superheavy.dev/docs/how-it-works)
- Run: [Deploy](https://superheavy.dev/docs/deploy) (the binary, Docker, Helm and Terraform; files in [`deploy/`](deploy/README.md)), [Run Superheavy's servers](https://superheavy.dev/docs/servers), [Connect clients](https://superheavy.dev/docs/connect), [Serve Postgres clients](https://superheavy.dev/docs/postgres)
- Operate: [Monitoring](https://superheavy.dev/docs/monitoring), [Roll back to Snowflake](https://superheavy.dev/docs/rollback), [Troubleshooting](https://superheavy.dev/docs/troubleshooting)
- Concepts: [Security model](https://superheavy.dev/docs/security) and [Policy-protected tables](https://superheavy.dev/docs/policies)
- [Development](https://superheavy.dev/docs/development): building, checks, live tests against Snowflake and driver tests

## Telemetry

`superheavy estimate` and `superheavy serve` send anonymous usage data: commands, flag names,
durations, error kinds, counts, the reasons statements went to Snowflake and the estimate's savings
figures. [superheavy.dev/docs/telemetry](https://superheavy.dev/docs/telemetry) lists every field. `DO_NOT_TRACK=1`,
`SUPERHEAVY_TELEMETRY=off` or `superheavy telemetry disable` turns it off, and it is off in CI.

## License

Superheavy is licensed under the [Apache License 2.0](LICENSE).
