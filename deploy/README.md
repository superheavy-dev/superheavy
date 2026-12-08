# Deploy Superheavy

This directory takes Superheavy from a laptop to a staging or production cluster on AWS:

| Path | What it is |
| --- | --- |
| [`../Dockerfile`](../Dockerfile) | A static `superheavy` binary on a distroless, non-root base, for linux/amd64 and linux/arm64. |
| [`docker-compose.yml`](docker-compose.yml) | Superheavy and the sync daemon on one host with Docker Compose. |
| [`terraform/aws`](terraform/aws) | The bucket for the copy, a read-only role for the servers that answer queries, a read-write role for sync, and, if you use one, the role a Snowflake storage integration assumes. |
| [`helm/superheavy`](helm/superheavy) | Superheavy and the sync daemon on Kubernetes. |
| [`observability`](observability) | Prometheus scrape config and alerts, and a Grafana dashboard. |

## 1. Build or pull the image

Tagged releases publish `ghcr.io/superheavy-dev/superheavy:<version>` for both architectures. To
build your own:

```sh
docker buildx build --platform linux/amd64,linux/arm64 -t <registry>/superheavy:<tag> --push .
```

Each platform compiles natively, so a platform other than the build machine's runs under emulation
and takes much longer; build each one on a machine of its architecture when that matters.

## 2. Create the bucket and roles

```hcl
module "superheavy" {
  source                = "github.com/superheavy-dev/superheavy//deploy/terraform/aws?ref=v<version>"
  eks_oidc_provider_arn = module.eks.oidc_provider_arn
  kubernetes_namespace  = "superheavy"
}
```

Use `eks_pod_identity_cluster_name` instead for EKS Pod Identity, or `ecs_tasks = true` for ECS
task roles. The bucket blocks public access, refuses plain HTTP, encrypts with SSE-S3, keeps
overwritten and deleted versions for `noncurrent_version_days` (7 by default) and aborts
incomplete uploads after a day. Lifecycle rules never expire current objects, because the copy
removes the files it no longer needs itself.

Without a storage integration, the sync daemon unloads through an internal stage and
downloads the files into the bucket, and one apply is enough. To unload straight into the bucket
through an external stage instead, create the integration with the `snowflake_role_arn` output
once the role exists, so apply twice:

1. Apply once, then create the integration with a role ARN of
   `arn:aws:iam::<account>:role/superheavy-snowflake-stage` and the `copy_url` output as its
   allowed location:

   ```sql
   CREATE STORAGE INTEGRATION SUPERHEAVY_COPY
     TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
     STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account>:role/superheavy-snowflake-stage'
     STORAGE_ALLOWED_LOCATIONS = ('<copy_url>');
   DESC INTEGRATION SUPERHEAVY_COPY;
   ```

2. Set `snowflake_iam_user_arn` and `snowflake_external_id` to `STORAGE_AWS_IAM_USER_ARN` and
   `STORAGE_AWS_EXTERNAL_ID` from `DESC INTEGRATION`, and apply again.

## 3. Choose what sync copies

The chart's `sync` values become the `[sync]` table of the sync daemon's `superheavy.toml`:
`sync.databases` and `sync.schemas` are the tables sync may copy, `sync.exclude` keeps tables,
schemas or databases out, `sync.include` pins tables in, and `sync.maxUsdPerDay` caps what copies
cost per day at `sync.creditPrice` per credit. Sync copies the tables whose reads save more than
their copies cost, and stops copying a table once it no longer pays for itself. To see what it
would copy and spend before you install, run the same file with `--dry-run` where the key is:

```sh
superheavy serve superheavy.toml --dry-run
```

It prints the copied tables, what the next pass would copy and stop copying and why, and the
estimated daily cost, and changes nothing.

## 4. Install the chart

```sh
kubectl create namespace superheavy
kubectl -n superheavy create secret generic superheavy-snowflake-key --from-file=rsa_key.p8=<key.p8>
helm install superheavy oci://ghcr.io/superheavy-dev/charts/superheavy --version <version> \
  -n superheavy -f values.yaml
```

[`helm/superheavy/ci/eks-values.yaml`](helm/superheavy/ci/eks-values.yaml) is a complete example.
Put the `reader_role_arn` and `writer_role_arn` outputs on Superheavy's and sync's
service accounts for IRSA.

Superheavy needs TLS on its own address: set `server.tls.secretName` to a
`kubernetes.io/tls` Secret for the host name drivers connect to, or terminate TLS at a load
balancer listed under `server.trustedProxies`. `server.allow` lists the client networks.
Drivers keep their account name and point their host and port at Superheavy's Service.

Superheavy writes its audit log to standard output, one JSON line per event, for the
cluster's log pipeline, and keeps cached data files and spill on an `emptyDir` sized by
`server.workDir.sizeLimit`. The sync Deployment runs `superheavy serve --role sync` as exactly
one replica. It keeps its list of copied tables in the bucket, at `state/copied.json` under the
copy's prefix, so its `emptyDir` holds only working files and a restarted pod picks up where the
last one stopped.

To send every query live to Snowflake, set `bypass`. Every server pod, including pods that start
later, picks it up from the mounted ConfigMap once the kubelet delivers the change, with no
restart and no dropped connection:

```sh
helm upgrade superheavy oci://ghcr.io/superheavy-dev/charts/superheavy --version <version> \
  -n superheavy --reuse-values --set bypass=true
```

## 5. Watch it

Superheavy serves Prometheus metrics at `:9090/metrics` and a health check at
`:9090/healthz`, which the chart uses for its probes. Set `metrics.serviceMonitor.enabled` for
the Prometheus Operator, or copy [`observability/prometheus/scrape.yml`](observability/prometheus/scrape.yml)
into a plain Prometheus. Keep the job name `superheavy`; the alerts select on it.

| Metric | Type | Meaning |
| --- | --- | --- |
| `superheavy_statements_total{answered}` | counter | Routed statements answered by `superheavy` or by `snowflake`. |
| `superheavy_snowflake_statements_total{reason}` | counter | Routed statements sent to Snowflake, by reason. Reasons are a fixed list of keys that never carry names, SQL or data. |
| `superheavy_bypass` | gauge | 1 while the bypass sends every query live. |
| `superheavy_build_info{version}` | gauge | The running version. |

Load [`observability/prometheus/rules.yml`](observability/prometheus/rules.yml) for the alerts:
a Superheavy server down for 5 minutes, the bypass on for an hour, and less than 20% of statements served
from the copy for two hours. The thresholds are starting points; tune them to your traffic.
Import [`observability/grafana/superheavy.json`](observability/grafana/superheavy.json) into
Grafana and pick the Prometheus data source.
