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

## License

Apache-2.0. See [LICENSE](LICENSE).
