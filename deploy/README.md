# Deploy Superheavy

This directory takes Superheavy from a laptop to a staging or production cluster on AWS:

| Path | What it is |
| --- | --- |
| [`../Dockerfile`](../Dockerfile) | A static `superheavy` binary on a distroless, non-root base, for linux/amd64 and linux/arm64. |
| [`aws`](aws) | The CloudFormation template `superheavy deploy aws` creates for a trial in your own account: one VM running sync and Superheavy's server, the bucket for the copy and two roles, with no inbound port. `deployer-policy.json` is the least privilege that deploys and removes it. |
| [`terraform/aws`](terraform/aws) | The mirror bucket, a read-only role for the front door, a read-write role for sync, and the role a Snowflake storage integration assumes. |
| [`helm/superheavy`](helm/superheavy) | The front door and the sync daemon on Kubernetes. |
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
  source                = "github.com/superheavy-dev/superheavy//deploy/terraform/aws"
  eks_oidc_provider_arn = module.eks.oidc_provider_arn
  kubernetes_namespace  = "superheavy"
}
```

Use `eks_pod_identity_cluster_name` instead for EKS Pod Identity, or `ecs_tasks = true` for ECS
task roles. The bucket blocks public access, refuses plain HTTP, encrypts with SSE-S3, keeps
overwritten and deleted versions for `noncurrent_version_days` (7 by default) and aborts
incomplete uploads after a day. Lifecycle rules never expire current objects, because the mirror
removes the files it no longer needs itself.

`superheavy sync run` unloads through a Snowflake external stage, which needs a storage
integration. Create it with the `snowflake_role_arn` output once the role exists, so apply twice:

1. Apply once, then create the integration with a role ARN of
   `arn:aws:iam::<account>:role/superheavy-snowflake-stage` and the `mirror_url` output as its
   allowed location:

   ```sql
   CREATE STORAGE INTEGRATION SUPERHEAVY_MIRROR
     TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'S3' ENABLED = TRUE
     STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account>:role/superheavy-snowflake-stage'
     STORAGE_ALLOWED_LOCATIONS = ('<mirror_url>');
   DESC INTEGRATION SUPERHEAVY_MIRROR;
   ```

2. Set `snowflake_iam_user_arn` and `snowflake_external_id` to `STORAGE_AWS_IAM_USER_ARN` and
   `STORAGE_AWS_EXTERNAL_ID` from `DESC INTEGRATION`, and apply again.

## 3. Approve the plan

Run `superheavy sync plan` and `superheavy sync approve` where you can review the result, as
`superheavy sync --help` describes. The approved plan file goes into the chart's `sync.plan`.

## 4. Install the chart

```sh
kubectl create namespace superheavy
kubectl -n superheavy create secret generic superheavy-snowflake-key --from-file=rsa_key.p8=<key.p8>
helm install superheavy deploy/helm/superheavy -n superheavy -f values.yaml \
  --set-file sync.plan=superheavy-plan.json
```

[`helm/superheavy/ci/eks-values.yaml`](helm/superheavy/ci/eks-values.yaml) is a complete example.
Put the `reader_role_arn` and `writer_role_arn` outputs on the front door's and sync's
service accounts for IRSA.

The front door needs TLS on its own address: set `frontDoor.tls.secretName` to a
`kubernetes.io/tls` Secret for the host name drivers connect to, or terminate TLS at a load
balancer listed under `frontDoor.trustedProxies`. `frontDoor.allow` lists the client networks.
Drivers keep their account name and point their host and port at the front door's Service.

The front door writes its audit log to standard output, one JSON line per event, for the
cluster's log pipeline, and keeps cached data files and spill on an `emptyDir` sized by
`frontDoor.workDir.sizeLimit`. Sync keeps its state on a persistent volume and runs as exactly
one replica.

To send every query live to Snowflake, run the bypass in every front-door pod. Each pod keeps the
switch in its own `emptyDir`, so a pod that starts later serves from the mirror until you run it
there too:

```sh
for pod in $(kubectl -n superheavy get pods -o name \
    -l app.kubernetes.io/instance=superheavy,app.kubernetes.io/component=front-door); do
  kubectl -n superheavy exec "$pod" -- /usr/local/bin/superheavy bypass on /etc/superheavy/front-door.toml
done
```

## 5. Watch it

The front door serves Prometheus metrics at `:9090/metrics` and a health check at
`:9090/healthz`, which the chart uses for its probes. Set `metrics.serviceMonitor.enabled` for
the Prometheus Operator, or copy [`observability/prometheus/scrape.yml`](observability/prometheus/scrape.yml)
into a plain Prometheus. Keep the job name `superheavy`; the alerts select on it.

| Metric | Type | Meaning |
| --- | --- | --- |
| `superheavy_frontdoor_statements_total{answered}` | counter | Routed statements answered from the `mirror` or by `snowflake`. |
| `superheavy_frontdoor_snowflake_statements_total{reason}` | counter | Routed statements sent to Snowflake, by reason. Reasons are a fixed list of keys that never carry names, SQL or data. |
| `superheavy_frontdoor_bypass` | gauge | 1 while the bypass sends every query live. |
| `superheavy_build_info{version}` | gauge | The running version. |

Load [`observability/prometheus/rules.yml`](observability/prometheus/rules.yml) for the alerts:
a front door down for 5 minutes, the bypass on for an hour, and less than 20% of statements served
from the mirror for two hours. The thresholds are starting points; tune them to your traffic.
Import [`observability/grafana/superheavy.json`](observability/grafana/superheavy.json) into
Grafana and pick the Prometheus data source.
