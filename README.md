# Superheavy

Superheavy is a read layer in front of Snowflake. It keeps open Iceberg copies of the tables your
reads touch in your own S3 bucket and answers eligible read queries from DuckDB, sending everything
else to Snowflake.

It is in early development and not usable yet.

## Install

Superheavy is one command, `superheavy`, for macOS 11 or later and Linux, on arm64 and x86_64:

```sh
curl -fsSL https://raw.githubusercontent.com/superheavy-dev/superheavy/main/install.sh | sh
```

The script installs the latest release to `~/.local/bin` after checking its SHA-256. The same
binary is on Homebrew (`brew install superheavy-dev/tap/superheavy`) and PyPI, so
`uvx superheavy estimate` runs it with nothing installed. `superheavy --help` lists the commands:

| Command | What it does |
| --- | --- |
| `superheavy estimate` | Estimates what Superheavy would save on your Snowflake bill. |
| `superheavy sync plan`, `approve`, `run` | Picks the tables to mirror, records their approval, and keeps the mirror fresh. |
| `superheavy front-door <config.toml>` | Serves the Snowflake driver protocol and forwards to your account. |
| `superheavy pgwire <config.toml>` | Answers Postgres clients from the mirror, scoped per tenant by signed tokens. |

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Estimate your savings

`superheavy estimate` reads your account's usage logs with a read-only role and prints what
Superheavy would save a month, as a conservative range, with every figure's formula in a CSV file.
See [docs/estimate.mdx](docs/estimate.mdx) for the setup SQL, how the numbers are built and a worked
example.

## Telemetry

`superheavy estimate` and `superheavy sync` send anonymous usage data: commands, flag names,
durations, error kinds, counts and the estimate's savings figures, never data, SQL, names or
credentials. [TELEMETRY.md](TELEMETRY.md) lists every field. `DO_NOT_TRACK=1`,
`SUPERHEAVY_TELEMETRY=off` or `superheavy telemetry disable` turns it off, and it is off
in CI.

## Run a front door

The front door speaks the Snowflake driver protocol on its own address and forwards every request
to your Snowflake account unchanged. Write a configuration file:

```toml
listen = "127.0.0.1:8085"
snowflake = "https://myorg-myaccount.snowflakecomputing.com"
audit_log = "audit.jsonl"

[clients]
allow = ["127.0.0.1/32", "::1/128"]
```

Start it, then point a driver's host, port and protocol at it, keeping your account name:

```sh
superheavy front-door front-door.toml
```

```python
snowflake.connector.connect(account="myorg-myaccount", host="127.0.0.1", port=8085, protocol="http", ...)
```

Plain HTTP is accepted only on a loopback address. On any other address, add a `[tls]` table with
the certificate and key for the front door's host name, or list the load balancer that terminates
TLS under `clients.trusted_proxies`. Several front doors on one host share session state when they
name the same `session_store` directory. The configuration options are documented on
`superheavy_frontdoor::config::Config`.

The audit log has one JSON line per login, per refused request, per statement (from drivers and
from the SQL API), per REST API request with the session it ran in, and per result, and records
any other request with a body by the SHA-256 of that body. Statements are recorded by SHA-256,
never by text. Nothing is forwarded when its record cannot be written.

Request bodies of up to 256 MiB are accepted, enough for a statement that binds a value of
Snowflake's 128 MB maximum. A body larger than 8 MiB, one sent without a declared length, or one
whose JSON decodes to more than 8 MiB takes one of three large-body slots, and a client holds at
most one. A slot holds the body, its decoded JSON and any unescaped copy of its text within
256 MiB together. Smaller bodies share 512 MiB, charged as their bytes arrive and while they are
decoded, of which one client holds at most a quarter. A client is an IPv4 address or an IPv6
/64. A request that finds no slot free is refused with HTTP 503 before its body is read, and one
that finds no share free is refused with 503 as soon as its body would pass it; the drivers
retry. A body is refused with HTTP 408 when it stops arriving for 30 seconds, sends less than
7.5 MiB in a 30-second period, or is not both received and passed to Snowflake within 2 minutes.
A large body's connection to Snowflake is closed at that point unless Snowflake has started
answering. A request Snowflake does not start answering within 10 minutes is answered with HTTP
504 and recorded as unknown.

The minimum rate is checked over consecutive 30-second periods, so a body that sends a burst at
the end of each period can stay open until its 2-minute deadline. Clients from many addresses
that keep sending at the minimum rate can still fill the slots and the small-body memory, and
other clients get 503 while they do.

### Live checks against Snowflake

These checks need a Snowflake account, so they run by hand, not in CI. Set `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_PATH`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE` and
`SNOWFLAKE_DATABASE`, load the generated tables with `superheavy-testdata snowflake`, then run:

```sh
cargo build -p superheavy
uv run crates/frontdoor/tests/live/session_map.py target/debug/superheavy
uv run crates/frontdoor/tests/live/results.py 127.0.0.1 8085 http
uv run crates/frontdoor/tests/live/adversarial.py target/debug/superheavy /tmp/front-door-adversarial
```

`crates/frontdoor/tests/drivers.rs` needs no account either. It starts a front door that answers
from a local mirror, with a local stand-in for Snowflake behind it, and drives Snowflake's Python
connector and JDBC driver through it in both result formats: login, plain and prepared statements,
zero-row schema probes, `SHOW`, `DESCRIBE` and `INFORMATION_SCHEMA` queries, `ALTER SESSION`, and
Arrow and pandas fetches. The stand-in refuses to run any read of the mirrored table, so a read
the mirror does not answer fails in the driver. CI runs it; locally it needs
[uv](https://docs.astral.sh/uv/), Java 17 or later and network access to PyPI and Maven Central:

```sh
cargo test -p superheavy-frontdoor --test drivers -- --ignored
```

Metabase, dbt and the drivers' own test suites run against a real account; see
`conformance/README.md`.

`crates/frontdoor/tests/budget.py` needs no account: it runs a front door against a local
stand-in and checks that a client holding its bodies back delays no other client and that memory
stays within the budgets above.

`session_map.py` starts two front doors itself. `results.py` compares the Python connector's
results directly and through a front door you have started on the given host and port.
`adversarial.py` starts its own front door and checks that unusual paths, header variants, the
SQL API and failing statements cannot run a statement without an audit record or leave the
session map wrong.

## License

Apache-2.0. See [LICENSE](LICENSE).
