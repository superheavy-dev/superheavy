# Superheavy

Superheavy is a read layer in front of Snowflake. It keeps open Iceberg copies of the tables your
reads touch in your own S3 bucket and answers eligible read queries from DuckDB, sending everything
else to Snowflake.

It is in early development and not usable yet.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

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
cargo run --release -p superheavy-frontdoor -- front-door front-door.toml
```

```python
snowflake.connector.connect(account="myorg-myaccount", host="127.0.0.1", port=8085, protocol="http", ...)
```

Plain HTTP is accepted only on a loopback address. On any other address, add a `[tls]` table with
the certificate and key for the front door's host name, or list the load balancer that terminates
TLS under `clients.trusted_proxies`. Several front doors on one host share session state when they
name the same `session_store` directory. The configuration options are documented on
`superheavy_frontdoor::config::Config`.

The audit log has one JSON line per login, per refused client and per statement with its result.
Statements are recorded by SHA-256, never by text.

### Live checks against Snowflake

These checks need a Snowflake account, so they run by hand, not in CI. Set `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_PATH`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE` and
`SNOWFLAKE_DATABASE`, load the generated tables with `superheavy-testdata snowflake`, then run:

```sh
cargo build -p superheavy-frontdoor
uv run crates/frontdoor/tests/live/session_map.py target/debug/superheavy
uv run crates/frontdoor/tests/live/results.py 127.0.0.1 8085 http
```

`session_map.py` starts two front doors itself. `results.py` compares the Python connector's
results directly and through a front door you have started on the given host and port.

## License

Apache-2.0. See [LICENSE](LICENSE).
