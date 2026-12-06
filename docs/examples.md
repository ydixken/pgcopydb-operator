# Examples

Every example is a complete resource that applies as-is after you swap in your hosts and Secrets.
The proxy examples 11 to 13 belong to one copy on the platform `manual`, and the [migration runbook](operations/proxy-migration-runbook.md) gives their sequence.
The proxy examples 14 to 16 are the sender and the receiver for the platforms `crunchy-pgo` and `percona-pg`.
On these platforms, the operator stops and starts the databases.
One copy uses the relay Migration of example 11, the receiver of example 16, and the sender of example 14 or of example 15.
The migration runbook gives their sequence and their approvals in [From Crunchy PGO to Percona](operations/proxy-migration-runbook.md#from-crunchy-pgo-to-percona).

| Example | Shows | Start here when |
|---|---|---|
| [01-clone-minimal](examples/01-clone-minimal.yaml) | The shortest correct clone | You are migrating for the first time |
| [02-clone-dsn-secret](examples/02-clone-dsn-secret.yaml) | A Secret holding one complete connection URI | Your provider hands you a DSN (RDS, Neon, ...) |
| [03-clone-platform-secret](examples/03-clone-platform-secret.yaml) | One Secret with DB/PW/URL/URL_EXTERNAL/USER keys, remappable | Your platform provisions per-database credential Secrets |
| [04-clone-tuned](examples/04-clone-tuned.yaml) | Parallelism, filters, placement, lifecycle | The default clone is too slow or copies too much |
| [05-live-migration](examples/05-live-migration.yaml) | Follow mode with a Manual cutover | Downtime must stay in seconds, not hours |
| [06-live-superuser](examples/06-live-superuser.yaml) | Preflight applies the missing grants itself | You have superuser credentials and no grants applied yet |
| [07-verified](examples/07-verified.yaml) | Post-migration `pgcopydb compare` checks | You must prove the target matches the source |
| [08-reference](examples/08-reference.yaml) | Every spec field, annotated | You are looking for a specific field |
| [09-all-databases](examples/09-all-databases.yaml) | Clone-only whole-instance copy, roles implied | Both endpoints permit superuser access and target schemas are empty |
| [10-live-rehearsal](examples/10-live-rehearsal.yaml) | A timed `compare data` run while a live migration streams | You must size the write-downtime window of the cutover |
| [11-proxy-relay](examples/11-proxy-relay.yaml) | Proxy mode, the relay Migration of a session | You copy the files of a stopped database (experimental) |
| [12-proxy-sender](examples/12-proxy-sender.yaml) | Proxy mode, the sender that reads the data directory and the WAL directory of the source | You have the relay Migration and the receiver of the session |
| [13-proxy-receiver](examples/13-proxy-receiver.yaml) | Proxy mode, the receiver with one writer for each instance | You have the relay Migration of the session |
| [14-proxy-sender-crunchy](examples/14-proxy-sender-crunchy.yaml) | Proxy mode, a sender that stops a Crunchy PGO cluster and copies its primary | The source is a `PostgresCluster` of Crunchy PGO (experimental) |
| [15-proxy-sender-crunchy-replica](examples/15-proxy-sender-crunchy-replica.yaml) | Proxy mode, a sender that stops one replica while the primary runs | The source is read-only and must continue to run |
| [16-proxy-receiver-percona](examples/16-proxy-receiver-percona.yaml) | Proxy mode, a receiver that stops, empties and starts a Percona cluster | The target is a `PerconaPGCluster` that exists already |

Alert rules ship in the Helm chart, not as an example here: set `metrics.prometheusRule.enabled=true` to install them.
The [monitoring guide](operations/monitoring.md) documents them alongside the metrics and dashboards.
