#!/bin/sh
# Renders the chart in the value combinations that decide what proxy mode
# ships. helm lint renders only the defaults, and a default that grew a relay
# or manager settings would change every existing install on upgrade.
set -eu

chart=charts/pgcopydb-operator
fail=0

render() { helm template rel "$chart" --namespace ns "$@"; }
manager() { render --show-only templates/deployment.yaml "$@"; }
# Only the relay templates: the CRD describes the relay role in its own words.
relay() {
  render --set relay.enabled=true --show-only templates/relay-secret.yaml --show-only templates/relay-serviceaccount.yaml \
    --show-only templates/relay-statefulset.yaml --show-only templates/relay-service.yaml --show-only templates/relay-pdb.yaml "$@"
}
norelay='# Source: pgcopydb-operator/templates/relay-'
has() { printf '%s\n' "$out" | grep -q -- "$1" || { echo "missing '$1' for: $label" >&2; fail=1; }; }
lacks() { if printf '%s\n' "$out" | grep -q -- "$1"; then echo "unexpected '$1' for: $label" >&2; fail=1; fi; }
# Kubernetes keeps the last of two env entries with one name, and warns.
once() { [ "$(printf '%s\n' "$out" | grep -c -- "$1")" -eq 1 ] || { echo "'$1' is not there exactly once for: $label" >&2; fail=1; }; }

label=defaults; out=$(render)
lacks 'PGCOPYDB_PROXY'; lacks 'PGCOPYDB_RELAY'; lacks "$norelay"; lacks 'kind: StatefulSet'; lacks 'kind: PodDisruptionBudget'

label='proxy'; out=$(render --set proxy.enabled=true)
has 'name: PGCOPYDB_PROXY_MODE'; has 'value: enabled$'; once 'name: POD_NAMESPACE$'
has 'value: "ghcr.io/ydixken/pgcopydb-operator:0.1.0"'; lacks 'PGCOPYDB_RELAY'; lacks "$norelay"

# The connectors patch database clusters, StatefulSets and Endpoints. Only an
# install with proxy mode gets that, in a ClusterRole of its own.
proxyrbac='name: rel-pgcopydb-operator-proxy$'
label=defaults; out=$(render)
lacks 'upstream.pgv2.percona.com'; lacks 'postgres-operator.crunchydata.com'; lacks "$proxyrbac"
label='proxy rbac'
out=$(render --set proxy.enabled=true --show-only templates/proxy-clusterrole.yaml --show-only templates/proxy-clusterrolebinding.yaml)
has '^kind: ClusterRole$'; has '^kind: ClusterRoleBinding$'; has "$proxyrbac"; has 'name: rel-pgcopydb-operator$'
for resource in postgresclusters perconapgclusters perconapgbackups statefulsets endpoints; do has "  - $resource\$"; done
[ "$(printf '%s\n' "$out" | grep -c -- "$proxyrbac")" -eq 3 ] || { echo "role, binding and roleRef do not share one name for: $label" >&2; fail=1; }
lacks 'secrets'; lacks '  - watch$'; lacks '  - delete$'
label='proxy without rbac'; out=$(render --set proxy.enabled=true --set rbac.create=false)
lacks "$proxyrbac"; lacks 'upstream.pgv2.percona.com'; lacks 'postgres-operator.crunchydata.com'
label='manager role'; out=$(cat "$chart/templates/clusterrole.yaml")
lacks 'postgres-operator.crunchydata.com'; lacks 'pgv2.percona.com'

label='proxy with otel'; out=$(manager --set proxy.enabled=true --set otel.enabled=true --set otel.endpoint=c:4317)
has 'name: PGCOPYDB_PROXY_MODE'; once 'name: POD_NAMESPACE$'

label='proxy image'; out=$(manager --set proxy.enabled=true --set proxy.image.repository=example.test/helper --set image.tag=v9)
has 'value: "example.test/helper:v9"'
out=$(manager --set proxy.enabled=true --set proxy.image.tag=v7)
has 'value: "ghcr.io/ydixken/pgcopydb-operator:v7"'

# A relay without proxy mode is a relay the manager must not talk to.
label='relay without proxy'; out=$(manager --set relay.enabled=true)
[ "$out" = "$(manager)" ] || { echo "manager differs from the default render for: $label" >&2; fail=1; }

label='proxy and relay'; out=$(manager --set proxy.enabled=true --set relay.enabled=true --set relay.admin.port=9090)
has 'value: "http://rel-pgcopydb-operator-relay-admin.ns.svc:9090"'; has 'value: /etc/relay-admin/token$'
has 'mountPath: /etc/relay-admin$'; has 'secretName: rel-pgcopydb-operator-relay-admin$'; once 'name: POD_NAMESPACE$'
# The manager selector is immutable: a changed one fails every upgrade.
[ "$(printf '%s\n' "$out" | grep -c -- 'app.kubernetes.io/name: pgcopydb-operator$')" -eq 3 ] ||
  { echo "manager labels or selector changed for: $label" >&2; fail=1; }
lacks 'component: relay'

label='relay'; out=$(relay --show-only templates/relay-rbac.yaml --set relay.admin.port=9090 --set relay.journal.size=2Gi \
  --set relay.journal.storageClassName=fast --set relay.image.tag=v7 --set relay.resources.limits.memory=64Mi \
  --set relay.service.type=LoadBalancer --set 'relay.service.loadBalancerSourceRanges[0]=192.0.2.0/24' \
  --set relay.service.port=6432 --set relay.service.annotations.example=yes)
has 'kind: StatefulSet'; has '^  replicas: 1$'; has 'image: "ghcr.io/ydixken/pgcopydb-operator:v7"'
has '- proxy$'; has '- relay$'; has '- ":5432"$'; has '- /meta$'; has '- ":9090"$'
has '- /etc/relay-admin/token$'; has '- [$](POD_NAMESPACE)$'; has 'fieldPath: metadata.namespace'
has 'path: /healthz'; has 'port: admin$'; has 'readOnlyRootFilesystem: true'; has 'runAsNonRoot: true'
has 'mountPath: /meta$'; has 'storage: 2Gi$'; has 'storageClassName: fast$'; has 'memory: 64Mi$'
has 'type: LoadBalancer$'; has '192.0.2.0/24'; has 'port: 6432$'; has 'example: "\{0,1\}yes'; has 'port: 9090$'
has 'kind: PodDisruptionBudget'; has 'maxUnavailable: 0$'; has 'kind: ServiceAccount'
has 'kind: Role$'; has 'kind: RoleBinding$'; has '      - secrets$'
has '^  token: "[A-Za-z0-9+/=]\{64\}"$'

# The manager selects on name and instance alone, so a relay pod that carried
# the manager's name would be scraped as a manager and counted as its replica.
label='relay labels'; out=$(render --set relay.enabled=true --show-only templates/relay-statefulset.yaml)
has 'app.kubernetes.io/name: pgcopydb-operator-relay$'; has 'app.kubernetes.io/component: relay$'
lacks 'app.kubernetes.io/name: pgcopydb-operator$'
out=$(render --set relay.enabled=true --show-only templates/metrics-service.yaml)
has 'app.kubernetes.io/name: pgcopydb-operator$'; lacks 'relay'
out=$(render --set relay.enabled=true --set metrics.serviceMonitor.enabled=true --api-versions monitoring.coreos.com/v1 \
  --show-only templates/servicemonitor.yaml)
has 'app.kubernetes.io/name: pgcopydb-operator$'; lacks 'relay'

# rbac.create=false means the installer may not create RBAC at all.
label='relay without rbac'; out=$(relay --set rbac.create=false)
has 'kind: StatefulSet'
if render --set relay.enabled=true --set rbac.create=false --show-only templates/relay-rbac.yaml >/dev/null 2>&1; then
  echo "relay Role rendered for: $label" >&2; fail=1
fi

# helm upgrade --reuse-values from an older release renders with that release's
# values, which have no proxy or relay key at all.
label='values without proxy or relay'
old=$(mktemp -d); trap 'rm -rf "$old"' EXIT
cp -R "$chart" "$old/"
awk '/^[^ #]/ { skip = ($0 ~ /^(proxy|relay):/) } !skip' "$chart/values.yaml" >"$old/pgcopydb-operator/values.yaml"
if grep -Eq '^(proxy|relay):' "$old/pgcopydb-operator/values.yaml"; then echo "strip left proxy or relay for: $label" >&2; fail=1; fi
if out=$(chart="$old/pgcopydb-operator" render); then
  [ "$out" = "$(render)" ] || { echo "differs from the default render for: $label" >&2; fail=1; }
else
  echo "render failed for: $label" >&2; fail=1
fi

exit "$fail"
