# Estimate your savings

`superheavy-estimate` reads your Snowflake account's own usage logs and prints what Superheavy would
save on your bill, in dollars a month, as a conservative range. It changes nothing in the account,
and writes no SQL text or literal to its output: the text of one query per query shape is checked
in memory and dropped. It connects only to your account's `snowflakecomputing.com` host and, unless
telemetry is off, to `telemetry.superheavy.dev`, which receives anonymous usage data and nothing
read from the account: the flags given (not their values), how long each stage took, error kinds,
counts and the savings figures. [TELEMETRY.md](../TELEMETRY.md) lists every field. Turn it off with
`superheavy-estimate telemetry disable` or `DO_NOT_TRACK=1`.

## Set up a read-only role

Run this once as a role that can grant database roles in the `SNOWFLAKE` database (for example
`ACCOUNTADMIN`). Replace the user and warehouse names with yours.

```sql
create role superheavy_estimate;
grant database role snowflake.usage_viewer to role superheavy_estimate;
grant database role snowflake.governance_viewer to role superheavy_estimate;
grant usage on warehouse my_xsmall_wh to role superheavy_estimate;
grant role superheavy_estimate to user my_user;

-- Optional: client tools in the read breakdown, and each warehouse's AUTO_SUSPEND.
grant database role snowflake.security_viewer to role superheavy_estimate;
grant monitor on warehouse analytics_wh to role superheavy_estimate;
```

The role uses the `SNOWFLAKE` database roles rather than `IMPORTED PRIVILEGES` on the `SNOWFLAKE`
database, so it reads usage and governance views rather than all of `ACCOUNT_USAGE` (the database
roles also grant views the estimate does not read). `USAGE_VIEWER` alone is not enough, because the
views that describe individual queries belong to the other roles:

| View in `SNOWFLAKE.ACCOUNT_USAGE` | Database role that grants it |
| --- | --- |
| `WAREHOUSE_METERING_HISTORY`, `METERING_HISTORY`, `TABLE_STORAGE_METRICS`, `WAREHOUSE_EVENTS_HISTORY` | `USAGE_VIEWER` |
| `QUERY_ATTRIBUTION_HISTORY`, `TAG_REFERENCES` | `USAGE_VIEWER` or `GOVERNANCE_VIEWER` |
| `QUERY_HISTORY`, `ACCESS_HISTORY` | `GOVERNANCE_VIEWER` |
| `POLICY_REFERENCES` | `GOVERNANCE_VIEWER` or `SECURITY_VIEWER` |
| `SESSIONS` (optional, client tools) | `SECURITY_VIEWER` |

Without `MONITOR` on a warehouse the estimate cannot read its `AUTO_SUSPEND`. It then assumes
Snowflake's default of 600 seconds and marks that warehouse's line as assumed; grant `MONITOR` for
a figure based on the real setting. The estimate's own queries run on the warehouse you name; an X-Small one is enough.

## Run it

```sh
cargo build --release -p superheavy-estimate
target/release/superheavy-estimate --credit-price 2.60
```

The estimate signs in with a connection from the Snowflake CLI's `~/.snowflake/connections.toml`
(or `$SNOWFLAKE_HOME/connections.toml`), so a first run needs no new key pair. On a terminal it lets
you pick a connection, asks before it runs anything, and shows each stage as it goes. Add the role
above to a connection:

```toml
[estimate]
account = "myorg-myaccount"
user = "alice@example.com"
role = "superheavy_estimate"
warehouse = "my_xsmall_wh"
authenticator = "externalbrowser"
```

`authenticator = "externalbrowser"` (or `"oauth_authorization_code"`) opens your browser and signs in
through the account's built-in `SNOWFLAKE$LOCAL_APPLICATION` OAuth integration, which follows your
single sign-on. The browser returns to a listener on `127.0.0.1`, and every request the estimate
makes still goes only to your account's host and, unless telemetry is off, the telemetry endpoint. A key pair (`private_key_file`, an unencrypted PKCS#8
key only you can read) and a programmatic access token (`authenticator =
"programmatic_access_token"` with `token` or `token_file_path`) work too. Passwords do not: the
estimate uses Snowflake's SQL API, which does not accept them. A `host` in the connection (for
example a PrivateLink host under `privatelink.snowflakecomputing.com`) replaces the public host, and
the estimate then talks only to that host and, unless telemetry is off, the telemetry endpoint.

Browser sign-in needs a person at a terminal. With `--yes` or `--json`, or when stdin or stderr is
not a terminal, a connection that signs in through the browser fails at once and says which
setting to use instead; use a key pair or a programmatic access token for unattended runs.

`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_HOST`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`,
`SNOWFLAKE_AUTHENTICATOR` and `SNOWFLAKE_PRIVATE_KEY_PATH` override the connection's fields, and set
alone they replace the file.

| Flag | Meaning |
| --- | --- |
| `-c, --connection <name>` | Connection to use. Defaults to `SNOWFLAKE_DEFAULT_CONNECTION_NAME`, then `default_connection_name`, then one named `default`, then the only one defined. |
| `--credit-price <usd>` | Your price per credit. Defaults to the on-demand Enterprise list price in AWS us-east-1 ($3). |
| `--days <n>` | Lookback, default 30. The newest 8 hours are always left out, because `QUERY_ATTRIBUTION_HISTORY` and the other views lag by up to 8 hours. |
| `--commitment <usd a year>` and `--commitment-end <YYYY-MM-DD>` | Adds what the savings do inside a prepaid capacity commitment and at renewal. |
| `--out <file>` | Where to write every figure with its formula, default `superheavy-estimate.csv`. |
| `--json` | Prints every figure with its formula as JSON on stdout instead of the report, and writes no CSV unless `--out` is given. |
| `-y, --yes` | Asks nothing: no connection picker, no confirmation, no browser sign-in. The estimate also asks nothing with `--json` or when stdin or stderr is not a terminal. |
| `--show-sql` | Prints every statement the estimate runs, with the figure it feeds, and exits without connecting. |

`NO_COLOR` turns colour off. `HTTPS_PROXY` and `ALL_PROXY` are honoured; TLS still runs end to end to
the account's host, so a proxy sees only that host name. The estimate follows no redirects.

The estimate tags its session with `QUERY_TAG = '{"app":"superheavy","purpose":"estimate"}'`, so you
can find its queries in `QUERY_HISTORY`. Any `ALTER WAREHOUSE` statement in the output is a
suggestion for you to review; the estimate never runs one.

## How the numbers are built

**Lookback.** The window ends at the last full hour at least 8 hours old (earlier if an attribution
view lags further) and starts at a UTC midnight, or at the account's first metering if that is
later. When it ends during a UTC day, that day's cloud-services allowance is not final, so its
figure is shown on a separate provisional line. Under 7 days of history the report warns that its
monthly figures are scaled up from little data.

**Current spend.** Over the lookback the bill is split into lines that add up to what you were
billed, then scaled to a 30.44-day month:

- reads: `QUERY_ATTRIBUTION_HISTORY` compute of successful `SELECT`s that ran on a warehouse;
- other queries: the rest of the attributed compute;
- reconciliation: `WAREHOUSE_METERING_HISTORY.credits_attributed_compute_queries` minus the
  per-query attribution. It comes from queries that straddle the window's edges and from lag
  between the two views, can have either sign, and is kept visible rather than hidden in either side;
- not split: warehouses whose metering reports no attribution (such as adaptive warehouses), less
  their queries' compute, which cannot be divided into idle time and work;
- idle: `credits_used_compute` minus `credits_attributed_compute_queries`, Snowflake's own definition;
- cloud services above the daily 10% allowance, day by day from `METERING_HISTORY`, with the day
  still in progress on its own provisional line;
- serverless and other services.

The same views give spend by warehouse, by role and user (and client tool with `SECURITY_VIEWER`),
and by day.

**Eligible share.** A read is eligible only if it ran on a warehouse, read base tables only,
touched no table under a row access or masking policy, and used only constructs on a short
allowlist. Reads the result cache answered cost nothing today and are not counted. Eligible reads
are served only when they save at least twice the sync cost of the tables they need, and only while
those tables fit in 500 GB.

**Savings per warehouse hour, not per query.** A read moved off Snowflake saves money only if the
warehouse it ran on then stops sooner, shrinks to fewer clusters, or never resumes. For each
warehouse the estimate replays its uptime from the query log twice, with and without the served
reads, using a 60-second minimum per resume and the warehouse's `AUTO_SUSPEND`. The uptime the
served reads alone keep running is the gross saving, never more than the warehouse was metered;
metering the replay cannot explain, such as manual resumes, stays on the bill. It can be negative:
when `AUTO_SUSPEND` is short, reads that bridged other work can save that work from extra resumes,
each billed at the 60-second minimum, and the warehouse is then marked as costing more. A warehouse
whose remaining queries never need as many clusters at once is reported as such, but the replay
keeps every query on the cluster it ran on, so no cluster-count change is proposed or counted.
A warehouse resized during the window, in size or in clusters, is marked "not estimated: resized
during the window" and counts nothing as saved, because uptime across a resize cannot be priced
from the query log alone. A resize is taken from `WAREHOUSE_EVENTS_HISTORY` (readable with
`USAGE_VIEWER`) or from queries that ran at more than one size. Snowflake checks for suspension about every 30 seconds, so a warehouse stops
somewhere between 0 and 30 seconds after `AUTO_SUSPEND`. The range is the least and the most avoided
compute over that whole interval, found exactly at the delays where runs merge or reach the resume
minimum rather than by sampling.

**Net range.** The low end takes the least avoided warehouse time, counts no cloud-services saving,
and doubles the sync cost. It also subtracts the largest rise in billed cloud services that the
removed compute could cause: the 10% daily allowance shrinks with each day's compute, so each UTC
day is bounded on its own as if it lost the whole metered compute of every warehouse the served
reads run on (a bound on what their removal takes off before any it adds elsewhere), and the days
are summed. Compute added on one day never
offsets a rise on another. The high end takes the most avoided time, the
cloud-services saving net of polling and the allowance, and the sync cost once. Infrastructure
(two instances and a load balancer at AWS us-east-1 on-demand prices, plus S3 for the copies) is
subtracted from both. A negative result is printed as negative, never rounded to zero.

## Worked example

An illustration with round numbers, not an account's real figures. Credits cost $3.

1. **Eligible share.** `ANALYTICS_WH` (Medium, 4 credits an hour) answers dashboard reads with
   $2,000 a month of attributed compute. $1,200 of it (60%) is eligible and worth serving.
2. **Gross avoided warehouse hours.** Replayed without those reads, `ANALYTICS_WH` is up 80 to 90
   fewer hours a month: 320 to 360 credits, or $960 to $1,080. This is less than the $1,200 of
   eligible read compute, because the warehouse still resumes for the reads that stay.
3. **Cloud services.** Fewer queries lower cloud services by 10 credits at the high end. The low end
   counts no saving, and checks the daily 10% allowance: this account's cloud services stay under it
   on every day even if all the avoided compute came off one day, so the low end adds no rise.
4. **Minus sync.** Keeping the copies current costs 15 credits a month, doubled to 30 at the low end.
   Snowflake saving: 320 - 30 = 290 credits ($870) to 360 + 10 - 15 = 355 credits ($1,065).
5. **Minus infrastructure.** Two c8gd.xlarge instances and a load balancer cost
   (2 x $0.196 + $0.0225) x 730 h = $303, plus 120 GB in S3 at $0.023, for $305 a month.
6. **Net per month:** $870 - $305 = **$565** to $1,065 - $305 = **$760**.

The CSV holds every one of these steps with its formula, for example:

```text
savings,snowflake_saved_low_credits_per_month,...,avoided_compute_low + min(0, cloud_services_saved) - 2 x sync
savings,snowflake_saved_high_credits_per_month,...,avoided_compute_high + cloud_services_saved - sync
savings,net_low_usd_per_month,...,snowflake_saved_low x credit_price - infrastructure
savings,net_high_usd_per_month,...,snowflake_saved_high x credit_price - infrastructure
```

## Sample report

From a development account, with names changed. Its reads are mostly generated test queries
(`GENERATOR`, views and shared sample data), so nothing is eligible and the savings are zero.

```text
Superheavy savings estimate

Lookback: 2026-12-03T09:00:00.000Z to 2026-12-03T23:00:00.000Z UTC (0.6 days), scaled to a 30.44-day month. Region AWS_AP_NORTHEAST_2.
The newest 8 hours are left out because the attribution views lag by up to 8 hours.
Warning: only 0.6 days of history, so every monthly figure is that history scaled 52x. Run again once the account has a week or more.
Credit price: $3.00 (assumed: on-demand Enterprise list price in us-east-1; pass --credit-price with yours).
All dollar figures are per month unless marked.

1. Current Snowflake spend
   Dashboard and agent reads (successful SELECTs)             $265   20%
   Other queries (loads, transforms, DML)                     $272   21%
   Metering vs per-query attribution (edges, lag)               $1    0%
   Warehouses without an idle split (e.g. adaptive)             $0    0%
   Idle warehouse time                                        $315   24%
   Cloud services above the daily 10% allowance                 $0    0%
   Cloud services, partly covered last day (estimate)         $467   35%
   Serverless and other services                                $0    0%
   Total                                                    $1,319
   26657 successful SELECTs were answered without a warehouse (result cache or metadata) and cost nothing.

   Reads by role, user:
     ANALYST / APP_SVC                                              $254     36123 queries
     ACCOUNTADMIN / APP_SVC                                           $9        28 queries
     ACCOUNTADMIN / ALICE                                             $0         2 queries
     SNOWFLAKE / SYSTEM                                               $0      2087 queries
     Client tools need the optional SNOWFLAKE.SECURITY_VIEWER database role.

2. Spend by warehouse, role and day
   Warehouse                             compute         idle   cloud services
   TRANSFORM_WH                             $353          $78             $358
   ANALYTICS_WH                             $307          $95             $138
   DASHBOARD_IWH                             $94          $82              $18
   ADHOC_WH                                  $62          $25              $35
   COMPUTE_WH                                $35          $35               $0
   CLOUD_SERVICES_ONLY                        $0           $0               $3
   Cloud services here are before the daily allowance.
   Role / user, compute attributed to all their queries:
     ANALYST / APP_SVC                                              $525
     ACCOUNTADMIN / APP_SVC                                           $9
     ACCOUNTADMIN / ALICE                                             $0
     SNOWFLAKE / SYSTEM                                               $0
   Billed by day (not scaled to a month):
     2026-12-03       8.425 credits         $25  (partly covered; allowance provisional)

3. Eligible share (estimate)
   A read is eligible only if it is a successful SELECT that ran on a warehouse, reads base tables
   only, touches no table or data under a row or column policy, and uses only constructs on a
   conservative allowlist. Served reads are the eligible ones that save at least twice the sync
   cost of their tables while the mirror stays within 500 GB. Reads answered by the result cache
   are already free and are not counted.
   reads a view or other non-table object, or has no lineage          $172   65%
   uses a construct outside the allowlist                              $33   12%
   reads a table of unknown size (shared database or dropped)          $60   23%
   eligible, but saves less than twice its sync cost                    $0    0%
   Eligible: $0 of $265 attributed read spend (0%).
   Constructs keeping the most read spend on Snowflake: TableFunction in FROM ($141), function argument kind ($140), function GENERATOR ($134), function RANDSTR ($51), literal kind ($37).

4. Net savings (conservative range)
   Served reads, attributed compute                                                   $0
   Gross: warehouse time that stops (0.0 to 0.0 X-Small hours)                  $0 to $0
   Cloud services saved, net of polling and allowance                           $0 to $0
   Minus sync (0.0 credits of full copies, doubled at the low end)              $0 to $0
   Minus infrastructure (no deployment needed)                                        $0
   Net                                                                          $0 to $0
   Mirroring 0 tables. Infrastructure uses AWS us-east-1 on-demand prices and leaves out the
   sync controller, NAT, CloudWatch and data transfer.

5. Warehouses
   Warehouse                        billed       idle              saved  Outcome
   TRANSFORM_WH                       $353        $78           $0 to $0  unchanged: no served reads
   ANALYTICS_WH                       $307        $95           $0 to $0  unchanged: no served reads
   DASHBOARD_IWH                       $94        $82           $0 to $0  not estimated: interactive warehouse
   ADHOC_WH                            $62        $25           $0 to $0  unchanged: no served reads
   COMPUTE_WH                          $35        $35           $0 to $0  unchanged: no served reads
   Idle is billed time with no query running. Statements are for you to review and run; the
   estimate changes nothing. Smaller sizes are not estimated: a size change alters runtimes the
   logs cannot predict.

6. Capacity commitment ($120,000 a year, ends 2027-06-30, 6.9 months left), at the low end of the savings
   Unused capacity now / after cutover                               $8,681 / $8,681
   Spend above the commitment now / after                                    $0 / $0
   Until the end date: capacity freed but still paid (total)                      $0
   Until the end date: change in cash (total)                                     $0
   Renewal sized to spend after cutover (a year)                             $15,826
   Cash a year from renewal, after infrastructure                           $104,174
   Rollover of unused capacity and discount-tier changes depend on your contract and are not modelled.

Every figure and its formula: superheavy-estimate.csv
```
