# Telemetry

`superheavy-estimate` and `superheavy-sync` send anonymous usage data to the Superheavy project:
which commands run and with which flags, how long each stage takes, which kinds of error occur,
counts of tables and query shapes and why they can or cannot be served, and the savings each
estimate finds. It shows which features are used, where runs are slow and what keeps queries on
Snowflake, so that work goes where it saves the most. It never sends your data, your SQL, the names
of anything in your account, or your credentials.

Telemetry is on by default. This page lists every field that can be sent. The list is the schema
in [collector/schema.json](collector/schema.json): the binaries drop any batch that does not match
it before sending, and the collector rejects any batch that does not match it.

## Turn it off

Any one of these turns telemetry off:

- Run `superheavy-estimate telemetry disable` or `superheavy-sync telemetry disable`. Both write
  `enabled = false` to the same settings file, so one command covers both binaries.
- Set `SUPERHEAVY_TELEMETRY=off` (`0` and `false` work too).
- Set `DO_NOT_TRACK=1` (any value other than empty, `0` or `false`).
- Put `enabled = false` in the settings file, `$XDG_CONFIG_HOME/superheavy/telemetry.toml`, or
  `~/.config/superheavy/telemetry.toml` when `XDG_CONFIG_HOME` is not set
  (`%APPDATA%\superheavy\telemetry.toml` on Windows).

Telemetry is also off in CI: when `CI`, `GITHUB_ACTIONS`, `GITLAB_CI`, `BUILDKITE`, `CIRCLECI`,
`JENKINS_URL`, `TF_BUILD`, `TEAMCITY_VERSION`, `CODEBUILD_BUILD_ID`, `BITBUCKET_BUILD_NUMBER`,
`TRAVIS` or `DRONE` is set to anything but an empty value. It is off when neither `HOME` nor
`XDG_CONFIG_HOME` is set, and when the settings file cannot be read.

The environment is checked first. When it turns telemetry off, the settings file is neither read
nor written, and nothing is sent, not even a record that telemetry is off.

`superheavy-estimate telemetry status` prints whether telemetry is on, why, and the install id.
`superheavy-estimate telemetry enable` turns it back on.

## See what is sent

- The first run prints a notice to stderr, never to stdout, so `--json` output stays clean. That
  run sends nothing.
- `superheavy-estimate telemetry show` prints the last 10 batches the collector accepted from your
  user account. They are kept in `telemetry-sent.jsonl` next to the settings file.
- `SUPERHEAVY_TELEMETRY_DEBUG=1` prints each batch to stderr instead of sending it.

## How it is sent

- Each batch is one HTTPS POST of JSON to `https://telemetry.superheavy.dev/v1/batch`, at most
  16 KB and 64 events. `HTTPS_PROXY` is honoured. `SUPERHEAVY_TELEMETRY_ENDPOINT` sends to another
  URL instead, such as a collector of your own.
- A command sends one batch when it ends. A detached copy of the binary sends it, so the command
  never waits for the network. `superheavy-sync run` sends its batch when the daemon stops.
  Just before it sends, that copy checks the environment and the settings file again and checks
  the batch against the schema, so a batch is not sent when `telemetry disable` has run since
  the command started.
- Each request times out after 3 seconds and is never retried. A failure, including a name that
  does not resolve or a network with no route out, is dropped without a message and never changes
  how the command ends.

## What the collector keeps

The collector is the Cloudflare Worker in [collector/](collector/). It reads the country from the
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
| `product` | one of `estimate`, `sync` | Which binary sent the batch. |
| `version` | a version number such as 1.2.3 or 1.2.3-rc.1 | The Superheavy version of the binary, such as 1.2.3 or 1.2.3-rc.1. |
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
| `error_kind` | one of a fixed list of error kinds (see `collector/schema.json`), optional | The kind of error from a fixed list, such as http_timeout, statement:002003 (a Snowflake error code), response:503 or io_permission_denied. Never the error message. |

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
| `constructs` | map from a fixed list of construct names (see `collector/schema.json`) to integer | For the 20 SQL constructs outside the allowlist that cost the most credits, the number of query shapes that use each. A construct is a kind (such as window function or QUALIFY) or a built-in Snowflake function name, both from the fixed list; any other function name, such as a user-defined function, is sent as function other, and any other construct as other. |
| `hot_set_bytes` | integer | Bytes of the tables Superheavy would mirror. |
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
| `tables_selected` | integer | Tables selected for mirroring. |
| `tables_not_selected` | integer | Tables not worth mirroring. |
| `tables_blocked` | integer | Tables that cannot be mirrored. |
| `block_reasons` | map from a fixed list of reasons to integer | Number of blocked tables per reason, such as policy_protected, unsupported_type:geography or unsupported_object:view. Type and object names not in the fixed list are sent as other. |
| `families` | integer | Distinct read query shapes. |
| `family_outcomes` | map from `picked`, `below_ratio`, `blocked`, `unsupported` to integer | Query shapes per outcome. |
| `incomplete_sibling_census` | boolean | Whether the check for tables sharing a creation time could not finish. |

### `sync_approve`

One per approval that is recorded.

| Field | Type | What it is |
|---|---|---|
| `tables` | integer | Number of tables approved. |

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
