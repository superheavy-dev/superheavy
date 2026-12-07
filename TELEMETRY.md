# Telemetry

`superheavy estimate`, `superheavy sync` and `superheavy serve` send anonymous usage data to
the Superheavy project: which commands run and with which flags, how long each stage takes, which
kinds of error occur, counts of tables, query shapes and queries and why they can or cannot be
served, and the savings each estimate finds. It shows which features are used, where runs are slow and what keeps queries on
Snowflake, so that work goes where it saves the most. It never sends your data, your SQL, the names
of anything in your account, or your credentials.

Telemetry is on by default. This page lists every field that can be sent. The list is the schema
in [crates/telemetry/schema.json](crates/telemetry/schema.json): the CLI drops any batch that does not match
it before sending, and the collector rejects any batch that does not match it.

## Turn it off

Any one of these turns telemetry off:

- Run `superheavy telemetry disable`. It writes `enabled = false` to the settings file, which
  every command reads.
- Set `SUPERHEAVY_TELEMETRY=off` (`0` and `false` work too).
- Set `DO_NOT_TRACK=1` (any value other than empty, `0` or `false`).
- Put `enabled = false` in the settings file, `$XDG_CONFIG_HOME/superheavy/telemetry.toml`, or
  `~/.config/superheavy/telemetry.toml` when `XDG_CONFIG_HOME` is not set
  (`%APPDATA%\superheavy\telemetry.toml` on Windows).
- For `superheavy sync run` only, put `enabled = false` in `telemetry.toml` in its `--root`
  directory; for `superheavy serve`, in the `work_dir` of its `[copy]` table.
- For `superheavy serve`, put `telemetry = false` in its `superheavy.toml`.

Telemetry is also off in CI: when `CI`, `GITHUB_ACTIONS`, `GITLAB_CI`, `BUILDKITE`, `CIRCLECI`,
`JENKINS_URL`, `TF_BUILD`, `TEAMCITY_VERSION`, `CODEBUILD_BUILD_ID`, `BITBUCKET_BUILD_NUMBER`,
`TRAVIS` or `DRONE` is set to anything but an empty value. It is off when neither `HOME` nor
`XDG_CONFIG_HOME` is set, except for `superheavy sync run` and `superheavy serve`, and when
a settings file cannot be read or is not a regular file.

`superheavy sync run` keeps its install id in `telemetry.toml` in its `--root` directory, and
`superheavy serve` in the `work_dir` of its `[copy]` table, so a container whose home directory does not persist keeps one install id across restarts. The first
run in a root directory that exists prints the notice and sends nothing, unless the user's
settings file shows the notice was already printed; its install id is then reused. A run whose
root directory does not exist yet sends nothing and writes nothing.

The environment is checked first. When it turns telemetry off, the settings file is neither read
nor written, and nothing is sent, not even a record that telemetry is off.

`superheavy telemetry status` prints whether telemetry is on, why, and the install id.
`superheavy telemetry enable` turns it back on.

## See what is sent

- The first run prints a notice to stderr, never to stdout, so `--json` output stays clean. That
  run sends nothing.
- `superheavy telemetry show` prints the last 10 batches the collector accepted from your
  user account. They are kept in `telemetry-sent.jsonl` next to the settings file, or in the
  `--root` directory for `superheavy sync run` (the `work_dir` for `superheavy serve`)
  without a home directory.
- `SUPERHEAVY_TELEMETRY_DEBUG=1` prints each batch to stderr instead of sending it.

## How it is sent

- Each batch is one HTTPS POST of JSON to `https://tel.superheavy.dev/v1/batch`, at most
  16 KB and 64 events. `HTTPS_PROXY` is honoured. `SUPERHEAVY_TELEMETRY_ENDPOINT` sends to another
  URL instead, such as a collector of your own.
- `superheavy serve` with a `[copy]` table sends the counts of the queries it routed once a day and when it stops,
  each in a batch of its own, and nothing for a day in which it routed none.
- A command sends one batch when it ends. `superheavy sync run` also sends a heartbeat when it
  starts, once a day and when it stops, each in a batch of its own. A detached copy of the binary
  sends each batch, so no command waits for the network, not even while the daemon shuts down.
  Before each batch, and again in that copy just before it posts, the settings files are read
  again and the batch is checked against the schema, so nothing more is sent once
  `telemetry disable` has run, even by a daemon that is still running. A change to
  `SUPERHEAVY_TELEMETRY` or `DO_NOT_TRACK` applies from the next start, since a running
  process cannot see it.
- Each request times out after 3 seconds and is never retried. A failure, including a name that
  does not resolve or a network with no route out, is dropped without a message and never changes
  how the command ends.

## What the collector keeps

The collector is the Cloudflare Worker. It reads the country from the
request's IP address and drops the address. It keeps each accepted batch, with the country and the
time it arrived, for 13 months, and the numbers in it in Workers Analytics Engine, which keeps them
for 3 months.

## Fields

### Every batch

| Field | Type | What it is |
|---|---|---|
| `schema` | the integer 1 | Version of this schema. Always 1. |
| `install_id` | uuid | A random UUID v4 made on the first run and kept in telemetry.toml. It is not derived from anything about you, your machine or your account. |
| `session_id` | uuid | A random UUID v4 made for each process, so the events of one run can be grouped. |
| `product` | one of `estimate`, `sync`, `serve` | Which command sent the batch: `superheavy estimate`, `superheavy sync` or `superheavy serve`. |
| `version` | a version number such as 1.2.3 or 1.2.3-rc.1 | The Superheavy version of the CLI, such as 1.2.3 or 1.2.3-rc.1. |
| `os` | one of `linux`, `macos`, `windows`, `other` | Operating system. |
| `arch` | one of `x86_64`, `aarch64`, `other` | CPU architecture. |
| `cpu_count` | integer | Number of logical CPUs. |
| `tty` | boolean | Whether stderr is a terminal (an interactive run) or not (a script). |
| `agent` | one of `none`, `claude_code`, `codex`, `cursor`, `gemini` | The coding agent that ran the command, detected from that agent's own environment variable, or none. |
| `events` | events | The events of this batch, at most 64. |

The collector adds:

| Field | What it is |
|---|---|
| `country` | Two-letter country code that the collector reads from the request's IP address. The IP address itself is not stored. |

### `command`

One per command run, when it ends.

| Field | Type | What it is |
|---|---|---|
| `command` | one of `estimate`, `sync_plan`, `sync_approve`, `sync_run` | The command. |
| `flags` | list of `connection`, `credit_price`, `days`, `commitment`, `commitment_end`, `out`, `json`, `yes`, `show_sql`, `include`, `exclude`, `plan`, `revision`, `root` | Names of the flags given on the command line. Never their values. |
| `days` | integer (optional) | The --days value, a whole number of days. |
| `duration_ms` | integer | Wall time of the command in milliseconds. |
| `exit` | one of `ok`, `usage_error`, `failed`, `interrupted` | How the command ended. |
| `error_kind` | one of a fixed list of error kinds (see `crates/telemetry/schema.json`), optional | The kind of error from a fixed list, such as http_timeout, statement:002003 (a Snowflake error code), response:503 (response:other when a response has no HTTP status) or io_permission_denied. Never the error message. |

### `estimate`

One per estimate that finishes, with where its time went and what it found.

| Field | Type | What it is |
|---|---|---|
| `auth` | one of `key_pair`, `programmatic_access_token`, `oauth`, `browser` | How the estimate signed in to Snowflake. |
| `stage_ms` | map from `sign_in`, `connect`, `lookback`, `metering`, `workload`, `families`, `tables`, `replay` to integer | Milliseconds spent in each stage. |
| `queries` | integer | Number of read queries in the lookback window. |
| `read_families` | integer | Number of distinct read query shapes. |
| `tables` | integer | Number of tables those reads touch. |
| `warehouses` | integer | Number of warehouses that metered compute. |
| `share_pct` | map from `policy`, `not_base_table`, `construct`, `unlisted`, `too_large`, `below_ratio`, `served` to number | Percent of read credits in each eligibility class. |
| `constructs` | map from a fixed list of construct names (see `crates/telemetry/schema.json`) to integer | For the 20 SQL constructs outside the allowlist that cost the most credits, the number of query shapes that use each. A construct is a kind (such as window function or QUALIFY) or a built-in Snowflake function name, both from the fixed list; any other function name, such as a user-defined function, is sent as function other, and any other construct as other. |
| `hot_set_bytes` | integer | Bytes of the tables Superheavy would copy. |
| `spend_usd_per_month` | number | The account's Snowflake spend in US dollars a month, as the estimate computed it. |
| `net_low_usd_per_month` | number | Low end of the estimated net saving, in US dollars a month. |
| `net_high_usd_per_month` | number | High end of the estimated net saving, in US dollars a month. |
| `savings_low_pct` | number | Low end of the net saving as a percent of spend. |
| `savings_high_pct` | number | High end of the net saving as a percent of spend. |
| `credit_price_usd` | number | The price per credit the estimate used. |
| `credit_price_assumed` | boolean | Whether that price is the list price because --credit-price was not given. |
| `commitment` | boolean | Whether a capacity commitment was given. |
| `snowflake_cloud` | one of `aws`, `azure`, `gcp`, `other` | The cloud the Snowflake account runs on. |
| `snowflake_region` | one of a fixed list of Snowflake regions, or other | The Snowflake region, such as aws_us_east_1. Any region not in the list is sent as other. |

### `sync_plan`

One per sync plan that finishes.

| Field | Type | What it is |
|---|---|---|
| `days` | integer | Days of access logs read. |
| `tables_listed` | integer | Tables the plan looked at. |
| `tables_selected` | integer | Tables selected for copying. |
| `tables_not_selected` | integer | Tables not worth copying. |
| `tables_blocked` | integer | Tables that cannot be copied. |
| `block_reasons` | map from a fixed list of reasons to integer | Number of blocked tables per reason, such as policy_protected, unsupported_type:geography or unsupported_object:view. Type and object names not in the fixed list are sent as other. |
| `families` | integer | Distinct read query shapes. |
| `family_outcomes` | map from `picked`, `below_ratio`, `blocked`, `unsupported` to integer | Query shapes per outcome. |
| `incomplete_sibling_census` | boolean | Whether the check for tables sharing a creation time could not finish. |

### `sync_approve`

One per approval that is recorded.

| Field | Type | What it is |
|---|---|---|
| `tables` | integer | Number of tables approved. |

### `sync_heartbeat`

Sent by sync run when it starts, once a day while it runs, and when it stops.

| Field | Type | What it is |
|---|---|---|
| `reason` | one of `start`, `daily`, `stop` | Why the heartbeat was sent. |
| `uptime_s` | integer | Seconds since the daemon started. |
| `tables` | integer | Number of approved tables it copies. |

### `serve_statements`

Sent by `superheavy serve` once a day while it runs and when it stops, when it routed at least one query in
that time. The reasons show which SQL Superheavy should learn to serve next.

| Field | Type | What it is |
|---|---|---|
| `period_s` | integer | Seconds the counts cover. |
| `served` | integer | Queries Superheavy answered. |
| `live` | integer | Queries sent to Snowflake. |
| `fallbacks` | map from a fixed list of reasons (see `crates/telemetry/schema.json`) to integer | For the 32 most frequent reasons a query went to Snowflake, the number of queries sent for each. A reason is a kind from the fixed list, such as `bind_var`, `session:transaction`, `unsupported:clause:QUALIFY` or `not_allowlisted:fn:FLOOR`, with built-in Snowflake function names and SQL clauses from the fixed list. Any other function name, such as a user-defined function, is sent as `udf`, a statement that does not parse as `parse_error`, and any other reason as `other`. Table, column, policy and parameter names, literals and error text are never part of a reason. |

## Never sent

- Rows or any value read from a table.
- SQL text, query hashes, query ids and Snowflake session ids.
- Account names or locators, organization, user, role, warehouse, database, schema, table, column, policy and user-defined function names.
- Host names, IP addresses and file paths. The collector reads the country from the IP address and drops the address.
- Credentials, keys, tokens and the values of environment variables.
- Error messages.
- The values of command-line flags, other than --days and the estimate's credit price.

No data, query history or SQL text leaves your account. Telemetry carries counts, durations,
kinds and the savings figures the estimate computes, never anything it read.
