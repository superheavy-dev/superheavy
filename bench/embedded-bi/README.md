# Embedded analytics benchmark

A reproducible load test for the workload Superheavy is built for: a customer-facing dashboard
embedded in a multi-tenant SaaS product, where every viewer sees only their own tenant's rows. It
runs the same dashboard SQL against Superheavy's Postgres listener and against Snowflake
warehouses, at a range of concurrent viewers, and reports latency percentiles, throughput, errors,
the server's CPU and memory, and queries per dollar.

## Workload

`setup.sql` generates the data inside Snowflake, so nothing is downloaded and every run produces
the same rows:

- `ORDERS`: 20 million orders over calendar year 2025 across 500 tenants. Tenant sizes follow a
  power law: the largest tenant has 1.19 million orders, the median tenant about 1,800.
- `CUSTOMERS`: 2,000 customers per tenant (1 million rows).

Each viewer opens one dashboard of eight tiles and reloads it continuously (a closed loop with no
think time, so the number of viewers is the number of statements in flight):

| Tile | Kind |
| --- | --- |
| `kpi_month` | KPI rollup: orders, revenue, average order, distinct customers this month |
| `daily_revenue_90d` | time series: revenue per day, last 90 days |
| `monthly_by_region` | time series: revenue per month and region, whole year |
| `top_categories_30d` | top-N group-by: ten best categories, last 30 days |
| `top_customers_90d` | top-N join: ten best customers with segment and country |
| `segment_mix_90d` | join group-by: distinct customers and revenue by segment and channel |
| `status_funnel_qtd` | KPI rollup: orders and amount by status, this quarter |
| `drilldown_7d` | filtered drill-down: 50 largest orders for one region and channel, last 7 days |

Every statement filters on the viewer's tenant. Through `pgwire` the viewer also signs in with a
JWT carrying its tenant, so the listener scopes every table to that tenant as well. Viewers are
assigned to tenants at evenly spaced quantiles of the same power law as the data, so large tenants
get more viewers and every run with the same viewer count asks for the same tenants.

Both systems receive identical SQL. Two cache modes make result caching explicit:

- `cold`: every statement carries a predicate that no row fails and whose text is unique, so no
  result cache on either side can answer it; Snowflake sessions also set `USE_CACHED_RESULT =
  FALSE`. This measures the engine.
- `warm`: a viewer's statements repeat on every reload, and Snowflake sessions keep
  `USE_CACHED_RESULT = TRUE`. This measures what a dashboard whose data does not change between
  reloads sees.

## Running

Prerequisites: [uv](https://docs.astral.sh/uv/), a Snowflake key-pair user whose role can create a
schema, and for `pgwire` targets a running `superheavy sync run` and a `superheavy serve` whose
`superheavy.toml` sets `[pgwire]` with `[pgwire.tenancy]` (claim `tenant_id`, column `TENANT_ID`,
algorithm `RS256`) covering the two tables. See [Serve Postgres clients](../../docs/postgres.mdx).

```sh
export SNOWFLAKE_ACCOUNT=<org>-<account> SNOWFLAKE_USER=<user> \
  SNOWFLAKE_PRIVATE_KEY_PATH=<unencrypted PKCS#8 PEM> SNOWFLAKE_ROLE=<role> \
  SNOWFLAKE_DATABASE=<database>
export SUPERHEAVY_TENANT_KEY=<RS256 private key whose public key the listener verifies>

bench/embedded-bi/run setup --schema EMBEDDED_BI --warehouse <warehouse>
bench/embedded-bi/run check --schema EMBEDDED_BI snowflake:<warehouse> pgwire:127.0.0.1:5433
bench/embedded-bi/run matrix --schema EMBEDDED_BI --server-pid <pgwire pid> \
  pgwire:127.0.0.1:5433 snowflake:<warehouse> snowflake:<interactive warehouse>
bench/embedded-bi/run report results.jsonl --out report \
  --rate superheavy:pgwire:cold=<dollars per hour> --rate snowflake:<warehouse>:cold=<dollars per hour> ...
bench/embedded-bi/run teardown --schema EMBEDDED_BI
```

- `check` runs every tile for six tenants of different sizes on each target, both as the warm
  statement and with the cold predicate, and compares every answer with the first target's warm
  answer, value by value. Run it before `matrix`: a fast wrong answer is not a result.
- `matrix` runs every target in both cache modes at 10, 50, 100 and 200 viewers, five times,
  rotating the order of the cells on every repetition so warm-up and drift favor no side. Each cell
  connects its viewers first, runs 10 s of load that is not measured, then measures 30 s
  (`--warmup`, `--duration`), so three targets take at least 80 minutes plus connection time;
  `--reps`, `--warmup` and `--duration` shorten it. Cold statements carry the cell's tag, so no
  statement text repeats across cells or repetitions. It appends one JSON line per cell to
  `results.jsonl`: completed requests, statement errors by SQLSTATE or Snowflake error code,
  viewers that failed to connect or dropped out after a failed reconnect, p50/p95/p99, per-tile p50/p95, the server's
  CPU cores and RSS (sampled every second with `--server-pid`), the load generator's own CPU and
  the host's load average.
- `report` writes the median and range across repetitions as Markdown and CSV, and a chart as SVG
  and PNG. A cell that lost viewers ran with fewer than its nominal concurrency; the table shows
  how many. `--rate` sets each target's price for queries per dollar: an hourly price, plus an optional
  per-query charge after `+` (Snowflake bills cloud services per statement; see below).

Latency is measured by the client, from sending a statement to holding every row, so it includes
the network between the load generator and each system. Run the load generator in the same region
as both, or report the round-trip time next to the results.

`pgwire` answers only while `superheavy sync run` is running: the listener serves a table only
while the sync daemon has confirmed it and its policies recently, and refuses otherwise. Keep the
daemon running for the whole matrix and count its warehouse in Superheavy's price. Refused
statements are recorded with their reason, for example `55000:policy_unknown` or
`0A000:no_common_instant`.

## Pricing

Queries per dollar divide completed queries by what the run would cost per hour. A per-query
charge applies to every statement sent, failed ones included:

- Superheavy: the machine that runs `pgwire`, plus the warehouse the sync daemon uses to confirm
  and refresh the copy. The sync warehouse is a fixed cost that does not grow with viewers.
- Snowflake: the warehouse's credits per hour, plus cloud services. Snowflake bills cloud services
  (compilation, result-cache lookups) per statement and waives them only up to 10% of the day's
  warehouse credits, so at dashboard query rates they are most of the bill. Measure the per-query
  charge from your own run instead of assuming it:

```sql
select warehouse_name, split_part(query_tag, ':', 2) as run_id,
       split_part(query_tag, ':', 5) as cache_mode, count(*) as statements,
       sum(credits_used_cloud_services) / count(*) as cloud_services_credits_per_statement
from snowflake.account_usage.query_history
where query_tag like 'embedded-bi:%'
group by 1, 2, 3;
```

Every statement a cell sends carries the tag 
`embedded-bi:<run id>:snowflake:<warehouse>:<cache mode>:<viewers>:<repetition>`, so grouping by the run id keeps other runs out; warm-up statements are included, which is right
for a per-statement price. This is gross usage before Snowflake's daily waiver (cloud services up
to 10% of the day's warehouse credits are free), so it is an upper bound on the per-statement
charge. `ACCOUNT_USAGE` views lag by up to three hours. For the warehouse term, use the
warehouse's credits per hour from Snowflake's pricing, or `CREDITS_USED_COMPUTE` from
`warehouse_metering_history` over the hours the warehouse ran. Pass both to `report` as
`--rate snowflake:<warehouse>:<mode>=<dollars per hour>+<dollars per query>`.

An Interactive warehouse bills at least an hour each time it resumes, and its statements time out
after five seconds; budget a matrix that includes one to fit inside the hour.
