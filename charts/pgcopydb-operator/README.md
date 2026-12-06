# pgcopydb-operator Helm chart

Installs the pgcopydb-operator: the `Migration` CRD, the controller manager Deployment, its ServiceAccount and RBAC, and an HTTPS metrics Service.
The manager creates one worker Job per Migration from the runner image.

## Install

```sh
helm install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator
```

CRDs install as regular templates, annotated `helm.sh/resource-policy: keep`, so `helm upgrade` updates them and `helm uninstall` leaves them (and your Migration CRs) in place.

## Values

| Key | Default | Description |
|-----|---------|-------------|
| `image.repository` | `ghcr.io/ydixken/pgcopydb-operator` | Manager image. |
| `image.tag` | `""` | Manager tag; empty uses the chart appVersion. |
| `image.pullPolicy` | `IfNotPresent` | The pull policy of the manager and of the relay. |
| `runner.image.repository` | `ghcr.io/ydixken/pgcopydb-operator/runner` | Worker Job image, passed as `--runner-image`. |
| `runner.image.tag` | `""` | Runner tag; empty uses the chart appVersion. |
| `runner.progressPollVersions` | `["0.18.396.g9dce9c8", ...]` | The twenty-eight pgcopydb builds allowed to run the progress poll; `[]` disables it. |
| `imagePullSecrets` | `[]` | The pull secrets for the manager pod and the relay pod. |
| `nameOverride` | `""` | Overrides the chart name in resource names. |
| `fullnameOverride` | `""` | Overrides the full resource name. |
| `serviceAccount.create` | `true` | Create the manager ServiceAccount. |
| `serviceAccount.name` | `""` | Manager ServiceAccount name; empty uses the fullname if created, otherwise `default`. |
| `rbac.create` | `true` | Create the manager's ClusterRoles, bindings, and leader-election Role. When `relay.enabled` is `true`, also create the relay Role. |
| `watchNamespaces` | `[]` | Namespaces the manager watches (`--watch-namespaces`); empty is cluster-wide, and RBAC stays cluster-scoped either way. |
| `replicaCount` | `1` | Manager replicas; extras are leader-election standbys. |
| `leaderElection.enabled` | `true` | Pass `--leader-elect` and create the election Role. |
| `crds.install` | `true` | Render the Migration CRD. |
| `crds.keep` | `true` | Annotate the CRD so uninstall keeps it. |
| `resources` | requests 100m/128Mi, limit 256Mi | Manager resources; no cpu limit by design. |
| `metrics.enabled` | `true` | Serve HTTPS metrics on :8443 and create the Service; see [Metrics](#metrics). |
| `metrics.serviceMonitor.enabled` | `false` | Create a ServiceMonitor; needs the Prometheus Operator CRDs. |
| `metrics.serviceMonitor.additionalLabels` | `{}` | Extra ServiceMonitor labels, for a Prometheus that selects monitors by label. |
| `metrics.serviceMonitor.interval` | `"5s"` | Scrape interval, matched to the operator's size sampling during a copy so no sample is scraped over. |
| `metrics.serviceMonitor.scrapeTimeout` | `""` | Scrape timeout; empty leaves the Prometheus default, which Prometheus clamps to the interval. |
| `metrics.serviceMonitor.relabelings` | `[]` | Target relabelings, verbatim ServiceMonitor syntax. |
| `metrics.serviceMonitor.metricRelabelings` | `[]` | Sample relabelings applied before ingestion. |
| `metrics.prometheusRule.enabled` | `false` | Install the bundled alert rules as a PrometheusRule; see [Alerts](#alerts). |
| `metrics.prometheusRule.additionalLabels` | `{}` | Extra PrometheusRule labels, for a Prometheus that selects rules by label. |
| `grafana.dashboards.enabled` | `false` | Ship the Grafana dashboards as sidecar ConfigMaps; see [Dashboards](#dashboards). |
| `grafana.dashboards.namespace` | `""` | Namespace for the dashboard ConfigMaps; empty uses the release namespace. |
| `grafana.dashboards.folder` | `"pgcopydb"` | Grafana folder via the `grafana_folder` annotation; empty skips it. |
| `grafana.dashboards.additionalLabels` | `{}` | Extra labels on the dashboard ConfigMaps. |
| `grafana.dashboards.additionalAnnotations` | `{}` | Extra annotations on the dashboard ConfigMaps. |
| `networkPolicy.enabled` | `false` | Reserved for a manager NetworkPolicy; no policy template ships, and the exec-based control plane opens no inbound port. |
| `otel.enabled` | `false` | Export metrics over OTLP, see [OpenTelemetry](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/operations/opentelemetry.md). |
| `otel.endpoint` | `""` | OTLP endpoint, e.g. `http://otel-collector.observability:4317` without TLS. Required when enabled. |
| `otel.protocol` | `grpc` | `grpc` or `http/protobuf`. |
| `otel.signals.metrics` | `true` | Export metrics. |
| `otel.metricsIntervalSeconds` | `30` | Seconds between metric pushes. |
| `otel.resourceAttributes` | `""` | Extra `key=value,key2=value2` resource attributes. |
| `otel.tls.insecure` | `false` | Turn TLS off, for a scheme-less grpc endpoint. Also overrides `https://`. |
| `otel.tls.caSecret.name` | `""` | Secret with the collector CA bundle. |
| `otel.tls.caSecret.key` | `ca.crt` | Key of the CA bundle in that Secret. |
| `otel.tls.clientCertSecret.name` | `""` | `kubernetes.io/tls` Secret for mutual TLS. |
| `otel.headersSecret.name` | `""` | Secret holding the OTLP headers. |
| `otel.headersSecret.key` | `headers` | Key of the headers in that Secret. |
| `proxy.enabled` | `false` | Enable proxy mode in the manager. See [Proxy mode](#proxy-mode). |
| `proxy.image.repository` | `""` | The image of the helper Jobs. An empty value uses the manager image. |
| `proxy.image.tag` | `""` | The tag of that image. An empty value uses the manager tag. |
| `relay.enabled` | `false` | Run the relay of proxy mode. |
| `relay.image.repository` | `""` | The relay image. An empty value uses the manager image. |
| `relay.image.tag` | `""` | The relay tag. An empty value uses the manager tag. |
| `relay.resources` | `{}` | The resources of the relay. |
| `relay.service.type` | `ClusterIP` | The type of the Service for the data port. |
| `relay.service.port` | `5432` | The data port of that Service. |
| `relay.service.annotations` | `{}` | The annotations on that Service. |
| `relay.service.loadBalancerSourceRanges` | `[]` | The source ranges that the Service permits. This value is valid only with the type `LoadBalancer`. |
| `relay.admin.port` | `8080` | The port of the admin endpoint of the relay and of its ClusterIP Service. |
| `relay.journal.size` | `1Gi` | The size of the journal volume of the relay. |
| `relay.journal.storageClassName` | `""` | The StorageClass of that volume. An empty value uses the default class. |
| `extraEnv` | `[]` | Extra env vars for the manager container. |
| `nodeSelector` / `tolerations` / `affinity` | `{}` / `[]` / `{}` | Manager pod scheduling. |

## RBAC and ServiceAccounts

`rbac.create` and `serviceAccount.*` configure the controller manager, not the external CI runner that installs the chart and creates E2E fixtures.
With `rbac.create=false`, supply the manager's permissions and bindings outside Helm.
With `serviceAccount.create=false`, set `serviceAccount.name` to an existing manager ServiceAccount in the release namespace, or leave it empty to use `default`.
The manager does not use CNPG Poolers, so its ClusterRole grants no CNPG fixture permissions.
E2E runner permissions belong in the runner's own RBAC; see the [E2E guide](https://github.com/ydixken/pgcopydb-operator/blob/main/CONTRIBUTING.md#e2e-tests).

## Metrics

The manager serves metrics over HTTPS and authenticates the scraper itself, sending each caller's token to the API server as a TokenReview and its access as a SubjectAccessReview.
`metrics.enabled` therefore also grants the manager `create` on `tokenreviews` and `subjectaccessreviews`, because without those it cannot check anyone and rejects every scrape.
An anonymous scrape is refused with 401 before any of that, so the ServiceMonitor points Prometheus at its own ServiceAccount token file.

The chart does not grant the scraper's side: whichever ServiceAccount does the scraping needs `get` on the `/metrics` nonResourceURL.
kube-prometheus-stack already binds that rule to its own Prometheus, so `metrics.serviceMonitor.enabled=true` is enough there.
On another stack, bind it yourself.

The ServiceMonitor sets `honorLabels: true` so the `namespace` label on the per-Migration metrics stays the Migration's own; without it Prometheus renames the label to `exported_namespace` and the bundled alerts and dashboards group on the operator's namespace instead.

With `rbac.create=false` you supply the manager's RBAC, which includes the two review permissions above.

## Alerts

`metrics.prometheusRule.enabled=true` installs the alert rules from [rules/migrations.yaml](rules/migrations.yaml) as a PrometheusRule: failed and verification-failed migrations, retry churn, a stalled clone, commits blocked on synchronous replication or a held retry, high replication lag, and a stalled cutover drain.
If your Prometheus selects rules by label (kube-prometheus-stack does), add its matching label via `metrics.prometheusRule.additionalLabels`.
Thresholds and windows are starting points; promtool unit tests in the repository pin each one, so check there before retuning.

## Dashboards

![Migration Detail, on a follow migration a minute after its cutover](https://ydixken.github.io/pgcopydb-operator/assets/migration-detail-dashboard.png)

`grafana.dashboards.enabled=true` ships the three dashboards in [dashboards/](dashboards/) (migration detail, fleet overview, operator health) as ConfigMaps labeled `grafana_dashboard: "1"` for Grafana's dashboard sidecar.
The sidecar usually watches only Grafana's own namespace, so set `grafana.dashboards.namespace` to it.
The `grafana_folder` annotation takes effect only when the sidecar's `folderAnnotation` setting names it.
Migration detail carries two timeline tables: phases, sampled from `pgcopydb_migration_phase`, and condition transitions, read from `pgcopydb_migration_condition_transition_timestamp_seconds`.
Only the second is exact, because a phase shorter than the scrape interval is never sampled while a transition timestamp keeps standing for as long as the condition holds.
The [monitoring guide](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/operations/monitoring.md) covers the panels, the metric reference, and manual import.

## Proxy mode

> [!warning]
> Proxy mode is experimental.
> Its values, its objects and its wire format can change in any release.

Proxy mode copies the data directories of a source database to a target database, for a Migration that has `spec.proxy`.
The chart values `proxy.enabled` and `relay.enabled` are disabled by default.
An install that keeps them disabled renders the same objects as before.

`proxy.enabled=true` sets `PGCOPYDB_PROXY_MODE=enabled` and `PGCOPYDB_PROXY_IMAGE` on the manager.
While this value is disabled, the manager refuses a Migration that has `spec.proxy`.
The helper Jobs run `/manager` from that image, so an override must be a build of the manager image.
With `rbac.create`, it also adds the ClusterRole `<fullname>-proxy` and its binding to the manager.
The platforms `crunchy-pgo` and `percona-pg` use this role to stop, freeze and start the database clusters: it gives `get` and `patch` on the cluster objects of Crunchy PGO and of the Percona operator, on StatefulSets and on Endpoints, and `create` on `PerconaPGBackup`.
An install with `rbac.create=false` must give the manager the rules of `config/rbac/proxy_role.yaml`.

`relay.enabled=true` adds the relay, for a sender and a receiver that cannot connect to each other.
For the relay, the chart creates these objects:

- a StatefulSet with one replica
- a Service for the data port
- a ClusterIP Service for the admin endpoint
- a journal volume
- a PodDisruptionBudget

With both values enabled, the manager gets the address of the admin endpoint and the admin token.
The manager registers the sessions there.
A relay Migration must be in the namespace of the operator.

- The relay ServiceAccount learns the name of a session Secret only at runtime.
  Thus it gets `get` on every Secret in the namespace of the operator.
  Do not keep unrelated Secrets in that namespace.
- With `rbac.create=false`, the chart also does not create the relay Role and its binding.
  In that case, bind `get` on `secrets` to the ServiceAccount `<fullname>-relay` yourself.
- The chart creates the admin token once.
  To keep the admin token across upgrades, the chart reads the Secret `<fullname>-relay-admin` from the cluster.
  A render without access to the cluster (`helm template`, and GitOps tools that use it) writes a new admin token each time.
  Then the calls of the manager to the relay can fail until the manager and the relay read the new admin token.
- The PodDisruptionBudget permits no eviction, because an eviction interrupts every copy that runs.
  To let a node drain continue, delete the relay pod yourself.
- The relay pod sets `fsGroup: 65532`, so that the user of the image can write to the journal volume.

## First Migration

```yaml
apiVersion: pgcopydb-operator.io/v1beta1
kind: Migration
metadata:
  name: app-to-new-cluster
spec:
  source:
    host: old-postgres.example.com
    username: postgres
    database: app
    passwordSecretRef:
      name: old-postgres-credentials
      key: password
  target:
    host: new-postgres.db.svc
    username: postgres
    database: app
    passwordSecretRef:
      name: new-postgres-credentials
      key: password
```

The operator spawns a worker Job that runs `pgcopydb clone` from source to target, resumable across retries through a work PVC (10Gi by default).
Passwords come from the referenced Secrets and are written to a libpq passfile, never to the command line.
Progress appears in `kubectl get migrations` (phase, attempts, completion).

Endpoint requirements (privileges, WAL settings) are in the [prerequisites](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/reference/prerequisites.md).
The walkthrough starts at the [quickstart](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/quickstart.md), live migrations with cutover at the [live-migration runbook](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/operations/live-migration.md).
