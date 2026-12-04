# Telemetry collector

A Cloudflare Worker that receives the telemetry batches `superheavy-estimate` and `superheavy-sync`
send, as described in [TELEMETRY.md](../TELEMETRY.md). It accepts `POST /v1/batch` only, rejects
any batch that does not match [schema.json](schema.json) (an unknown field, an unknown value, a
missing field or a batch over 16 KB), and answers `204` to a batch it keeps.

For each accepted batch it:

- reads the country from `request.cf.country` and never stores the IP address;
- writes the batch, the country and the time it arrived to the R2 bucket `superheavy-telemetry`
  under `batches/YYYY/MM/DD/<random id>.json`;
- writes one Workers Analytics Engine data point per number in each event to the dataset
  `superheavy_telemetry`: `blob1` is the event, `blob2` the metric (a field name, or
  `field.key` for a map entry and `flags.<name>` for a flag), `blob3` to `blob8` the product,
  version, OS, architecture, country and agent, and `blob9` onwards the event's enum, text and
  boolean fields in schema order. `double1` is the value and `index1` the install id. Every
  event also writes an `events` metric of 1, so counting events is a sum over that metric.

When the `POSTHOG_KEY` secret is set, it then sends the batch's events to PostHog's `/batch/`
endpoint at `POSTHOG_HOST` in one request, once, with a 5 s timeout and no retry. Each event keeps
its name, uses the install id as `distinct_id`, and carries the envelope fields, its own fields and
the country as properties, with `$process_person_profile: false` (no person profiles) and
`$geoip_disable: true`. The client's IP address and request headers are never forwarded, so the
only address PostHog sees is Cloudflare's. The client gets its `204` whether PostHog answers or
not. Without the secret, nothing is sent.

Worker logs are off in [wrangler.toml](wrangler.toml), so request metadata is not kept there
either.

## Test

```sh
cd collector
node --test
```

The tests need Node.js 22 or later and nothing else. The Rust tests in `crates/telemetry` check
the same fixtures in `test/fixtures` against the client's own copy of the rules, so the client and
the collector cannot disagree about what is valid.

## Deploy

These steps need a Cloudflare account that holds the `superheavy.dev` zone. Everything fits the
Workers Free plan at the volumes below.

1. Sign in: `npx wrangler login`.
2. Create the bucket: `npx wrangler r2 bucket create superheavy-telemetry`.
3. Expire old batches: in the Cloudflare dashboard, open R2, the `superheavy-telemetry` bucket,
   Settings, Object lifecycle rules, and add a rule that deletes objects 395 days after upload.
4. Deploy from this directory: `npx wrangler deploy`. The first deploy creates the Analytics
   Engine dataset and the `tel.superheavy.dev` custom domain with its certificate.
5. Set the PostHog project API key, read from stdin: `npx wrangler secret put POSTHOG_KEY <
   /path/to/key`.
6. Check it: `curl -si -X POST https://tel.superheavy.dev/v1/batch -H 'content-type:
   application/json' --data @test/fixtures/accepted.json` answers `204`, and
   `--data @test/fixtures/rejected/ip-address.json` answers `400`.

## Query

Analytics Engine has a SQL API at
`https://api.cloudflare.com/client/v4/accounts/<account id>/analytics_engine/sql`, which takes an
API token with the Account Analytics read permission. Analytics Engine may sample, so weight each
row by `_sample_interval`. For example, the number of estimates in the last 30 days and their mean
and highest net saving a month:

```sql
SELECT SUM(_sample_interval) AS estimates,
       SUM(_sample_interval * double1) / SUM(_sample_interval) AS mean_usd,
       MAX(double1) AS max_usd
FROM superheavy_telemetry
WHERE blob1 = 'estimate' AND blob2 = 'net_high_usd_per_month'
  AND timestamp > NOW() - INTERVAL '30' DAY
```

The R2 batches are JSON files that DuckDB reads directly for anything older than three months.

## Free plan limits

| Resource | Workers Free | Source |
|---|---|---|
| Worker requests | 100,000 a day, 10 ms CPU each | https://developers.cloudflare.com/workers/platform/pricing/ |
| Analytics Engine | 100,000 data points written and 10,000 read queries a day; 250 data points per request; kept 3 months | https://developers.cloudflare.com/analytics/analytics-engine/pricing/ and /limits/ |
| R2 | 10 GB-month of storage and 1 million writes a month | https://developers.cloudflare.com/r2/pricing/ |

A command sends one batch, and a daemon sends about one a day, so each batch is one request and
one R2 write. A batch with an estimate writes about 50 data points, and other batches write 5 to 25.
