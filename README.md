<p align="center">
  <img src="docs/assets/social-preview.png" alt="pgcopydb-operator" width="640">
</p>

# pgcopydb-operator

<p align="center">
  <a href="https://github.com/ydixken/pgcopydb-operator/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/ydixken/pgcopydb-operator/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/ydixken/pgcopydb-operator/actions/workflows/e2e.yml"><img alt="E2E" src="https://github.com/ydixken/pgcopydb-operator/actions/workflows/e2e.yml/badge.svg?event=push"></a>
  <a href="https://codecov.io/gh/ydixken/pgcopydb-operator"><img alt="Coverage" src="https://codecov.io/gh/ydixken/pgcopydb-operator/branch/main/graph/badge.svg"></a>
  <a href="https://github.com/ydixken/pgcopydb-operator/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/ydixken/pgcopydb-operator?sort=semver"></a>
  <a href="https://artifacthub.io/packages/search?repo=pgcopydb-operator"><img alt="Artifact Hub" src="https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/pgcopydb-operator"></a>
  <a href="go.mod"><img alt="Go version" src="https://img.shields.io/github/go-mod/go-version/ydixken/pgcopydb-operator"></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

A Kubernetes operator that runs [pgcopydb](https://github.com/dimitri/pgcopydb) migrations: declare a `Migration` resource, get a supervised bulk clone, optional logical-replication follow with controlled cutover, verification, and cleanup.
Source and target are plain libpq endpoints, managed, operator-run, or self-hosted, within the [prerequisites](docs/reference/prerequisites.md) each mode requires.

**Documentation:** [ydixken.github.io/pgcopydb-operator](https://ydixken.github.io/pgcopydb-operator/)

> [!important]
> In development, pre-1.0.
> One-shot clone, live migration with follow and controlled cutover, and verification have E2E specs in [test/e2e/](test/e2e/), which a release candidate runs against a cluster at `E2E_SCALE=0.1`.

## Install

```sh
helm install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
  --namespace pgcopydb-system --create-namespace
```

The chart is also listed on [Artifact Hub](https://artifacthub.io/packages/helm/pgcopydb-operator/pgcopydb-operator), with the values reference, the `Migration` CRD and example resources.

Then create a `Migration` (full examples with explanations in [docs/examples/](docs/examples/)):

```sh
kubectl apply -f docs/examples/01-clone-minimal.yaml
kubectl get pgm -w
```

The [quickstart](docs/quickstart.md) walks through the first clone; [live migration](docs/operations/live-migration.md) covers follow, cutover, and the runbook.

## Structure

```sh
api/                       # Migration CRD types, v1beta1 storage + deprecated v1alpha1 (CEL validation, no webhooks)
charts/pgcopydb-operator/  # Helm chart (published as OCI to ghcr.io)
cmd/, internal/            # manager and controller (kubebuilder go/v4)
config/                    # kubebuilder-generated kustomize tree
docs/                      # user docs, rendered to a site by mkdocs (mkdocs.yml)
docs/examples/             # Migration resources with short explanations
images/pgcopydb-builder/   # publishes the pgcopydb binary the runner image copies in, keyed on its source commit
images/runner/             # worker image: pgcopydb + PostgreSQL 16/18 client tools, stripped of what it never runs
test/e2e/                  # e2e suite: local runs and release candidate CI
.claude/skills/            # vendored skills (ponytail, humanizer, brainstorming), mandatory per AGENTS.md
.github/workflows/         # CI, weekly candidate and manual promotion, ghcr publish, docs deploy, GitLab mirror, Artifact Hub metadata
Taskfile.yml               # task help | lint | test | e2e
```

## Developing

```sh
task help   # list tasks
task lint   # the pre-commit gate (YAML, generated manifests, chart, docs links, alert rules, Go)
task test   # unit and envtest suites
task e2e    # e2e against your CURRENT kubectl context (local only; prompts first)
            # E2E_SCALE sizes the seeded fixtures (default 1 = ~12GB); task e2e:stress runs the ~120GB tier
            # task e2e:matrix runs the PG version combos 14->18, 18->18, 15->17 at scale 0.1
            # task e2e:external runs it against an existing database pair (docs/operations/e2e-external.md)

```

## Documentation

- [Quickstart](docs/quickstart.md), [installation](docs/installation.md), [configuration](docs/configuration.md): getting a Migration running and tuned.
- [Live migration](docs/operations/live-migration.md), [verification](docs/operations/verification.md), [lifecycle](docs/operations/lifecycle.md): the operations runbooks.
- [Physical copy](docs/operations/physical-copy.md), with its [operator runbook](docs/operations/proxy-operator-runbook.md) and [migration runbook](docs/operations/proxy-migration-runbook.md): the experimental proxy mode, a file copy of a stopped database through a relay.
- [Monitoring](docs/operations/monitoring.md): the metric reference, Grafana dashboards, and alert rules.
- [Troubleshooting](docs/troubleshooting.md): symptoms mapped to causes and fixes.
- [Prerequisites](docs/reference/prerequisites.md): what your PostgreSQL endpoints and cluster must provide before a Migration can run.
- [docs/examples/](docs/examples/): Migration resources for common scenarios.
- [CRD reference](docs/reference/api.md): every `Migration` field with defaults and validation, generated from the Go types (`task docs`).
- [Authors](AUTHORS.md): who wrote this.
- [Option coverage](docs/reference/coverage.md): every pgcopydb clone/follow option mapped to the Migration spec.
- [Chart README](charts/pgcopydb-operator/README.md): values reference.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to work here.
- [AGENTS.md](AGENTS.md): rules for AI agents, including the mandatory skills.
- [LICENSE](LICENSE): Apache-2.0.
