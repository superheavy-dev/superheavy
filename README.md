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

## License

Apache-2.0. See [LICENSE](LICENSE).
