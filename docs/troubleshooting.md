# Troubleshooting

First, run `kubectl describe migration <name>`.
Read the conditions and the events.
Then read the worker pod logs with `kubectl logs job/<name>-run-<N>`.
The worker pod writes these logs as structured JSON.
The `Failed` condition carries the last pgcopydb ERROR from the failed pod, after Kubernetes' own "Job has reached the specified backoff limit".
When the pod is already gone, the condition carries only the Job message.

| Symptom | Section |
|---|---|
| [`describe` shows no phase, no conditions, no events](#migration-has-no-status-and-the-log-repeats-is-immutable) | Spec and admission |
| [An update fails with `<field> is immutable`, for `dryRun`, `allDatabases`, `deferIndexes`, `ownerAfterRestore`, `source`, `target` or `follow`](#an-update-fails-with-field-is-immutable) | Spec and admission |
| [Phase `Failed` at `Validating`, reason `PreflightFailed`](#phase-failed-at-validating) | Preflight failures |
| [`PreflightFailed` names the all-databases superuser requirement](#all-databases-superuser-requirement) | Preflight failures |
| [`PreflightFailed` names unavailable selected extensions](#unavailable-selected-extensions) | Preflight failures |
| [`Validated` is `Unknown` with reason `PreflightRunning`](#preflight-pod-cannot-start) | Preflight failures |
| [`PreflightFailed` and the Job shows `DeadlineExceeded`](#preflight-deadline-exceeded) | Preflight failures |
| [`PreflightFailed` with `the check output was not readable`](#preflight-output-not-readable) | Preflight failures |
| [`applying ... via superuserSecretRef failed`](#superusersecretref-cannot-apply-the-grants) | Preflight failures |
| [`PreflightFailed` with `still lacks ... after remediation`](#a-grant-is-still-missing-after-remediation) | Preflight failures |
| [`no replica identity usable for UPDATE/DELETE`](#no-replica-identity-usable-for-updatedelete) | Preflight failures |
| [`row-level security hides rows of these tables`](#row-level-security-hides-rows) | Preflight failures |
| [`follow cannot replicate unlogged tables`](#follow-cannot-replicate-unlogged-tables) | Preflight failures |
| [`... connection goes through a connection pooler such as PgBouncer`](#a-connection-goes-through-pgbouncer) | Preflight failures |
| [`spec.target.synchronousCommit is local but the target connection reports ...`](#target-synchronous_commit-is-not-local) | Preflight failures |
| [`the runner's pg_restore ... cannot restore into the target's PostgreSQL ...`](#the-runners-pg_restore-cannot-restore-into-the-target) | Preflight failures |
| [`must be owner of extension ...`, or `target extension ownership required`](#extension-ownership-failures) | Extension ownership failures |
| [Slot creation fails with `could not access file "wal2json"`](#wal2json-is-not-installed-on-the-source) | Replication and follow |
| [Slot creation fails with `may not be used as an output plugin`](#wal2json-is-not-trusted-by-the-source) | Replication and follow |
| [`permission denied for function pg_replication_origin_drop`](#permission-denied-for-function-pg_replication_origin_drop) | Replication and follow |
| [The migration completes, but changes from the window are missing](#changes-from-the-window-are-missing-on-the-target) | Replication and follow |
| [`permission denied to start WAL sender`](#permission-denied-to-start-wal-sender) | Replication and follow |
| [The stream keeps dropping and attempts burn](#the-stream-keeps-dropping) | Replication and follow |
| [`CaughtUp` stays False](#caughtup-stays-false) | Replication and follow |
| [`CommitsBlocked` is True, or `PgcopydbMigrationCommitsBlocked` fires](#commits-blocked-on-synchronous-replication) | Synchronous replication and retries |
| [`RetryHeld` is True and no new attempt starts](#retryheld-is-true) | Synchronous replication and retries |
| [`publication ... already exists` or `publication retry refused`](#publication-retry-failures) | Publication retry failures |
| [The worker pod runs and logs, but the phase never moves](#the-worker-pod-runs-but-the-phase-never-moves) | Clone progress |
| [`Finalizing` runs long and the worker pod is still running](#finalizing-takes-a-long-time) | Clone progress |
| [`Streaming` and `CaughtUp` stay unset during the clone](#streaming-and-caughtup-stay-unset-during-the-clone) | Clone progress |
| [`CloneCompleted` stays False with reason `CloneMarkerSeen`](#clonecompleted-stays-false-with-reason-clonemarkerseen) | Clone progress |
| [`status.progress` stands still while a large table copies](#progress-stops-moving-while-a-large-table-copies) | Clone progress |
| [`CloneCompleted` is `False` with reason `TablesEmptyOnTarget`](#clonecompleted-is-false-with-reason-tablesemptyontarget) | Clone progress |
| [Phase `Failed`, reason `CloneIncomplete`](#phase-failed-with-reason-cloneincomplete) | Clone progress |
| [`CutoverStalled` is True](#cutoverstalled-is-true) | Cutover and verification |
| [`CutoverCompleted` is Unknown with reason `RehearsalPodRemains`](#cutovercompleted-is-unknown-with-reason-rehearsalpodremains) | Cutover and verification |
| [The `<name>-verify` pod runs for a long time](#the-verify-pod-runs-for-a-long-time) | Cutover and verification |
| [Phase `Failed`, reason `DrainIncomplete`](#phase-failed-with-reason-drainincomplete) | Cutover and verification |
| [Phase `CutoverPending` and nothing happens](#phase-cutoverpending-and-nothing-happens) | Cutover and verification |
| [Phase `Failed`, reason `OwnershipFailed`](#ownership-handover-failures) | Ownership handover failures |
| [Event `... exists but belongs to another owner`](#exists-but-belongs-to-another-owner) | Workers and cluster objects |
| [`pg_dump: error: server version mismatch`](#pg_dump-reports-a-server-version-mismatch) | Workers and cluster objects |
| [No worker pod, PVC `Pending`](#no-worker-pod-and-the-pvc-stays-pending) | Workers and cluster objects |
| [Phase `Failed`, "retry budget exhausted"](#phase-failed-with-retry-budget-exhausted) | Workers and cluster objects |
| [Phase `Failed`, reason `PermissionDenied`, after one attempt](#phase-failed-with-reason-permissiondenied) | Workers and cluster objects |
| [Phase `Failed`, reason `DiskFull`, after one attempt](#phase-failed-with-reason-diskfull) | Workers and cluster objects |
| [Phase `Failed`, reason `SchemaDrift`, after one attempt](#phase-failed-with-reason-schemadrift) | Workers and cluster objects |
| [Phase `Failed`, reason `SnapshotLost`](#phase-failed-with-reason-snapshotlost) | Workers and cluster objects |
| [Phase `Failed`, reason `WorkDirLayoutRefused`](#phase-failed-with-reason-workdirlayoutrefused) | Workers and cluster objects |
| [Status and metrics lag behind the worker](#status-updates-lag-behind-the-worker) | Workers and cluster objects |
| [Scrapes return 401](#scrapes-return-401) | Metrics and dashboards |
| [Scrapes return 403](#scrapes-return-403) | Metrics and dashboards |
| [Scrapes return 500 and the manager logs `Authentication failed`](#scrapes-return-500) | Metrics and dashboards |
| [`status.progress` and the clone metrics stop at the estimate](#progress-metrics-stop-at-the-estimate) | Metrics and dashboards |
| [Grafana never shows the installed dashboards](#dashboards-never-appear-in-grafana) | Metrics and dashboards |
| [The installed PrometheusRule alerts never appear](#prometheusrule-alerts-never-appear-in-prometheus) | Metrics and dashboards |
| [`Validated` is `False` with reason `UnsupportedMode`](#proxy-mode-is-not-enabled) | Proxy mode |
| [Phase `Failed` with reason `PlatformUnsupported`](#phase-failed-with-reason-platformunsupported) | Proxy mode |
| [Phase `Failed` with reason `TakeoverUnsupported`](#phase-failed-with-reason-takeoverunsupported) | Proxy mode |
| [A proxy Migration stays in `Cloning` and `bytesDone` does not increase](#a-proxy-copy-waits-for-its-peer) | Proxy mode |
| [The attempt number of a proxy Job increases during the step `verify`](#the-attempt-number-increases-during-the-step-verify) | Proxy mode |
| [A proxy Job fails with `names no heartbeat interval`](#the-attempt-number-increases-during-the-step-verify) | Proxy mode |
| [A sender is `Failed` and the message starts with `send:`](#the-sender-refuses-the-source) | Proxy mode |
| [A receiver is `Failed` and the message contains `write:`](#a-writer-refuses-the-target) | Proxy mode |
| [`Approved` is `False` with a reason that ends with `ApprovalRequired`](#a-proxy-migration-waits-for-an-approval) | Proxy mode |
| [`Validated` is `False` with `ClusterNotFound`, `PlatformNotInstalled`, `ClaimedByOtherSession` or `ClusterNotInitialized`](#a-proxy-migration-waits-for-its-cluster-object) | Proxy mode |
| [Phase `Failed` with `VolumesUnsupported`, `SessionAlreadyCompleted`, `ClusterReplaced` or a different refusal of the cluster object](#a-proxy-platform-refuses-the-cluster-object) | Proxy mode |
| [`SourceStopped` stays `False` on a `crunchy-pgo` sender](#a-proxy-sender-does-not-stop-the-source) | Proxy mode |
| [`TargetStopped` stays `False` on a `percona-pg` receiver](#a-proxy-receiver-does-not-stop-the-target) | Proxy mode |
| [A receiver is `Failed` and the message contains `empty:`](#an-empty-job-fails) | Proxy mode |
| [`TargetStarted` stays `False` on a `percona-pg` receiver](#the-target-does-not-start-after-the-copy) | Proxy mode |
| [`PostCopyDone` stays `False` on a `percona-pg` receiver](#the-steps-after-the-copy-wait) | Proxy mode |
| [A sender or a receiver of a proxy platform stays after `kubectl delete`](#a-migration-of-a-proxy-platform-stays-when-you-delete-it) | Proxy mode |

## Spec and admission

### Migration has no status and the log repeats `is immutable`

`kubectl describe` on a follow migration shows nothing at all: no phase, no conditions, no events.
The operator log repeats `follow is immutable`, or `source is immutable`, or `target is immutable`.

The spec gives an explicit zero value to an optional field of an immutable block.
The immutable blocks are `follow`, `source`, and `target`, apart from `target.synchronousCommit`.
The typical case is `allowMissingReplicaIdentity: []` from a template that renders an empty list.
Operators up to v0.8.1 rejected that spelling before they could set any status.

Upgrade the operator to a version after v0.8.1.
Both spellings work in those versions.
On an older version, omit the field or set it to `null` instead of `[]`, `""`, or `false`.

### An update fails with `<field> is immutable`

Admission rejects the changes below to an existing Migration, each with its message:

- `dryRun is immutable: create a separate Migration for the real run`: a dry run stops before the first worker attempt.
  Turning it on mid-run would therefore stop the migration between attempts.
  Turning it off after completion would change nothing.
- `allDatabases is immutable: create a separate Migration`: retries and compares reuse the work directory, which has the layout of that mode.
  Dropping the field or the whole `clone` block from a Migration created with `allDatabases: true` is such a change.
- `clone.deferIndexes is immutable: create a separate Migration`: preflight tests the runner for `--defer-indexes` only before the first attempt.
  Every attempt therefore keeps the mode that preflight saw.
  Dropping the field or the whole `clone` block from a Migration created with `deferIndexes: true` is such a change.
- `ownerAfterRestore is immutable: the preflight probes the target role before the first attempt, and the handover Job is built once`.
- `source is immutable`, `target is immutable except synchronousCommit` or `follow is immutable`: admission rejects any change to an endpoint, apart from `target.synchronousCommit`.
  It also rejects any change inside a `follow` block that the Migration already has.
  If the Migration also shows no status at all, see [Migration has no status and the log repeats `is immutable`](#migration-has-no-status-and-the-log-repeats-is-immutable).

Create a new Migration with the spec you want.

## Preflight failures

### Phase `Failed` at `Validating`

Phase `Failed` at `Validating` with reason `PreflightFailed` means that one preflight test failed.
The possible causes are:

- connectivity
- PgBouncer in a connection
- the target's `synchronous_commit`
- the major version gate
- the runner's `pg_restore` against the target major
- selected extension availability or ownership
- a clone privilege
- a source table audit
- an all-databases probe
- a follow prerequisite

Do the recovery action that the condition gives.
Then create a new Migration.
No worker attempt has started.

### All-databases superuser requirement

`PreflightFailed` names the all-databases superuser requirement when a migration connection lacks `rolsuper`.

Use superuser migration credentials on both sides.
Then recreate the Migration.
`superuserSecretRef` and managed admin roles without `rolsuper` do not satisfy [this contract](reference/prerequisites.md#all-databases).

### Unavailable selected extensions

`PreflightFailed` names unavailable selected extensions when the target lacks both an installed extension and its default package.
It also names them when `dropIfExists` or `allDatabases` needs a missing default version.

Install the missing extension package on the target, or choose a target that provides it.
Then create a new Migration.
Preflight does not install extensions.
The source and target versions do not have to match.

### Preflight pod cannot start

The Migration stays in `Validating`, and `Validated` is `Unknown` with reason `PreflightRunning`.
The preflight pod cannot start.
The condition message carries the kubelet reason verbatim: `CreateContainerConfigError`, `Unschedulable`, or a pull error.
A misnamed credentials Secret is the typical cause.

Fix the object that the message names.
The gate then resumes on its own.
The preflight Job has a limit of 30 minutes.
After that time, the Migration fails.

### Preflight deadline exceeded

`PreflightFailed` with `DeadlineExceeded` on the Job means that a test hung past the 30-minute preflight deadline, or that the pod never started in time.
Each connection attempt times out after 10 seconds, and preflight retries it six times.
The condition carries the server's line for a permanent error, such as a wrong password, an unknown role, or an unknown database.

Read the condition message and the preflight Job logs to find the last test that ran.
Fix the endpoint or the object that it names.
Then create a new Migration.

### Preflight output not readable

`PreflightFailed` with `the check output was not readable (...)` means that the operator could not read the log of the preflight pod.
The text in parentheses is the read error, such as an API server timeout or a pod that no longer exists.
The operator retries the read for two minutes after the Job fails.
Until then, the Migration stays in `Validating`.
`Job <name>-preflight printed no check output` is different: the read worked and the log was empty.
In that case, examine the events of the pod.

Read the verdict with `kubectl logs job/<name>-preflight`.
Fix what it names.
Then create a new Migration.

### `superuserSecretRef` cannot apply the grants

The preflight log shows `warn: ... lacks rolsuper` and later `applying ... via superuserSecretRef failed`.
The `superuserSecretRef` role is not a superuser, and it does not have the rights to apply the grants.
A missing `rolsuper` alone is only a `PreflightWarning` event, because managed admin roles work without it.

Point the Secret at a role that can run the printed statements: a superuser, or the provider's admin role.
If no such role is available, drop `superuserSecretRef`.
Then apply the grants by hand.

### A grant is still missing after remediation

`PreflightFailed` with `still lacks ... after remediation` means that preflight applied a grant, but the grant had no effect.
On a target older than PostgreSQL 15, the `session_replication_role` GRANT does not exist.

Find the major version of the target.
If it is older than PostgreSQL 15, connect the migration as a superuser-capable role.

### No replica identity usable for UPDATE/DELETE

`PreflightFailed` with `no replica identity usable for UPDATE/DELETE` and a table list names the tables at risk.
After a publication includes such a table, an UPDATE or a DELETE on it fails on the source.
The audit covers all user tables.
`clone.filters` does not exclude a table from the audit.

Give each table a primary key, `REPLICA IDENTITY USING INDEX`, or `REPLICA IDENTITY FULL`.
If a table is read-only or insert-only, acknowledge it in `spec.follow.allowMissingReplicaIdentity` in a new Migration.
The value `["*"]` acknowledges all of them.
Acknowledgement does not suppress UPDATE or DELETE.
For deliberate INSERT-only replication, use [`spec.follow.insertOnlyTables`](configuration.md#partial-table-policies).
The target then retains rows and values that later DELETE and UPDATE operations change on the source.

### Row-level security hides rows

`PreflightFailed` with `row-level security hides rows of these tables` names tables whose policies apply to the source migration role.
The bundled runner would fail the copy on them with SQLSTATE 42501.
A runner before `0.18.34.g7fddd6f` would copy only the rows that the role can see.
Its comparison would agree, so the loss would go unnoticed.

Give the role `BYPASSRLS`, disable row-level security on those tables for the migration, or exclude the tables with `clone.filters`.
Then create a new Migration.
See [Row-level security](reference/prerequisites.md#row-level-security) for when policies apply and how the audit scopes tables.

### Follow cannot replicate unlogged tables

`PreflightFailed` with `follow cannot replicate unlogged tables` names unlogged tables in a follow Migration's scope.
Changes to these tables never reach the WAL.
So pgcopydb cannot decode them, and its publication refuses them.

Run `ALTER TABLE ... SET LOGGED` on the source, or exclude the tables with `excludeTables` or `excludeSchemas`.
The list can name tables outside `includeOnlySchemas`.
Without `includeOnlyTables`, pgcopydb still publishes those tables, so exclude them with `excludeTables`.
Then create a new Migration.

For an empty table or an initial copy without follow, use [`spec.follow.unloggedTables`](configuration.md#partial-table-policies).
Each table needs an explicit `SchemaOnly` or `CopyOnce` mode.
The operator reports these partial policies separately from full content verification.

### A connection goes through PgBouncer

`PreflightFailed` with `the <side> connection goes through a connection pooler such as PgBouncer (the server's backend PID is <n>, the connection reported <m>)` means that a connection pooler, such as PgBouncer, sits between the runner and PostgreSQL on that side.
On one session, the test compares the backend PID in the `\conninfo` output of psql 18 with `pg_backend_pid()`.
PgBouncer issues a cancel key of its own, so the two values differ in every pool mode.
A direct connection or a TCP proxy forwards the server's key.
pgpool-II also forwards it, so the test does not detect pgpool-II.

`cannot tell whether the <side> connection goes through a connection pooler such as PgBouncer` also fails, because we never read a missing answer as a direct connection.
The text after it names the reason: the probe connection failed, psql printed no `Backend PID` in `\conninfo`, or `select pg_backend_pid()` returned no PID.
A custom runner image with psql older than 18 prints no `Backend PID`.

Point that side of the Migration at PostgreSQL directly, for example at the database's primary Service instead of the pooler's.
With a custom `spec.runner.image`, use one that ships psql 18 or later.
Then create a new Migration.

### Target `synchronous_commit` is not local

`PreflightFailed` with `spec.target.synchronousCommit is local but the target connection reports synchronous_commit=<value>` means that the libpq startup option did not reach the server.
A connection pooler or a proxy on the way dropped it.
A CloudNativePG Pooler does this, and so does a PgBouncer with `options` in `ignore_startup_parameters`.
Listing `synchronous_commit` in PgBouncer's `track_extra_parameters` does not change that.
In session mode, PgBouncer 1.25.2 accepts the option at connect, but it never sends the option to the server.
Behind PgBouncer, the [PgBouncer test](#a-connection-goes-through-pgbouncer) also fails.
A PgBouncer that refuses the option fails the connectivity test instead.
That failure message names `spec.target.synchronousCommit`.

Connect the target directly, or leave `synchronousCommit` unset.
Then create a new Migration.
See [Synchronous commit on the target](configuration.md#synchronous-commit-on-the-target).

### The runner's `pg_restore` cannot restore into the target

`PreflightFailed` with `the runner's pg_restore <n> cannot restore into the target's PostgreSQL <m>` means that the actual `pg_restore` is version 17 or later, and that the target runs PostgreSQL 16 or older.
`pg_restore` 17 and later send `SET transaction_timeout = 0`.
Those servers reject it with `unrecognized configuration parameter "transaction_timeout"`, so every worker attempt would fail at the pre-data restore.
The default runner selects `pg_restore` 16 for targets through PostgreSQL 16, so this message usually means a custom runner or `PG_CONFIG` selected newer tools.

The default runner already supports targets through PostgreSQL 16.
For a custom runner, use `pg_restore` 16 or older for those targets.
See [Client tool versions](reference/prerequisites.md#client-tool-versions).
Then create a new Migration.

`cannot read the major version of the runner's pg_restore` also fails, because we never read an unknown version as a compatible one.
The message names the binary that preflight ran.
A custom image produces this message when its `pg_restore` is missing at that path or prints an unexpected `--version` line.
`cannot read the target major version for the pg_restore check` means that the target's `server_version_num` query failed after the connectivity test passed.
`the runner's pg_dump <n> is older than source PostgreSQL <m>` or `the runner's pg_restore <n> is older than target PostgreSQL <m>` means a custom image's tools cannot support those server versions.
Use a runner with tools at least as new as both endpoints.

## Extension ownership failures

`must be owner of extension ...` in the worker log and `target extension ownership required` from preflight have the same meaning.
The target migration role lacks the privileges of a selected extension's owner.
The worker-side error has two causes with identical text.
If this error is the terminal cause in attempt 1, the Migration ends at once as `Failed` with reason `PermissionDenied`.

Read the `Command was:` line that follows the error in the worker log:

- `Command was: COMMENT ON EXTENSION ...` identifies comment restoration.
  This error can occur with the minimal spec `spec.clone: {}`, because `CREATE EXTENSION IF NOT EXISTS` keeps the target's existing owner.
  Without `dropIfExists`, set `clone.skip: [extensionComments]` to keep other comments, or `clone.noComments: true` to suppress all comments.
- `Command was: DROP EXTENSION IF EXISTS ...` identifies the clean phase that `clone.dropIfExists: true` enables.
  `IF EXISTS` suppresses a missing-object error, but not an ownership error.
  A suppressed comment cannot fix this route.
  Use `clone.skip: [extensions]` or an authorised migration role.

The `selected extension ownership` preflight test reports the extension, its target owner, the migration role, and the remedy.
The migration role can own the extension, inherit the owner role's privileges, or be a superuser.
Database ownership and `clone.noOwner` do not satisfy an extension ownership test.
`superuserSecretRef` does not change extension ownership.
Fix a terminal preflight failure.
Then create a new Migration.
A skipped extension also bypasses the availability gate.
In that case, provide the target extensions yourself.

## Replication and follow

### `wal2json` is not installed on the source

The first follow attempt fails at slot creation with `could not access file "wal2json"`.
The spec sets `spec.follow.plugin: wal2json`, but the source does not have the plugin installed.
Preflight cannot detect this, because an output plugin has no catalog entry to query.

Install the wal2json package on the source, or stay on the built-in `pgoutput`.

### `wal2json` is not trusted by the source

The first follow attempt fails at slot creation with `library "wal2json" may not be used as an output plugin`.
The spec sets `spec.follow.plugin: wal2json`, but the source does not trust it.
Since the 2026-08-13 minor releases, PostgreSQL loads only the output plugins that `output_plugin_libraries` names.
That parameter defaults to `pgoutput, test_decoding`.

Add `wal2json` to `output_plugin_libraries` on the source.
Then reload the configuration without a restart.
Alternatively, stay on the built-in `pgoutput`.
See the [prerequisites](reference/prerequisites.md).

### permission denied for function pg_replication_origin_drop

The first follow attempt fails before any data moves.
The logs show `permission denied for function pg_replication_origin_drop`.
The target role does not have EXECUTE on the `pg_replication_origin_*` functions.
The error appears in pgcopydb's setup cleanup, which runs first.
The attempt fails terminally as `PermissionDenied`.

Apply the grant block from the [prerequisites](reference/prerequisites.md).
Then create a new Migration.
Preflight detects this error, so someone revoked the grants after preflight ran.

### Changes from the window are missing on the target

The live migration streams and reports completion, and `replayLSN` advanced normally.
But changes from the window are missing on the target.
The target role cannot `SET session_replication_role`, and pgcopydb 0.18 hides the failure.
It applies nothing, and it still reports progress.

Run `GRANT SET ON PARAMETER session_replication_role TO <role>` on PostgreSQL 15 and above.
On an older target, connect as a superuser instead.
Alternatively, set `superuserSecretRef` and let preflight apply the grant.
Examine the row counts before you trust any re-run.
Preflight probes this before the first attempt.

### permission denied to start WAL sender

`permission denied to start WAL sender` in the logs means the source role lacks the REPLICATION attribute.
Only a role with that attribute can start a write-ahead log (WAL) sender.

Run `ALTER ROLE <role> REPLICATION`, or set `superuserSecretRef`.
Preflight also tests this attribute.

### The stream keeps dropping

The stream keeps dropping, and the source logs show walsender terminations.
Failures during catchup or drain consume attempts.
Or the follow stops advancing while the worker keeps running.
A low `wal_sender_timeout` on the source kills the logical walsender.
The CloudNativePG (CNPG) default is 5s.
A `PreflightWarning` event names the value that preflight read.

Raise `wal_sender_timeout` to 60s or more for the migration window.
On CNPG, set it in `spec.postgresql.parameters`.
On PostgreSQL 12 and later, you can instead append `options=-c%20wal_sender_timeout%3D60s` to the source URI query (after `?` or `&`).
This raises the timeout only for the connections of the migration.
The option works in a `uriSecretRef` URI, and in a `secretRef` DB key that holds a URI.
Keep the percent-encoding, because libpq rejects the plain form.

Runners older than `0.18.72.g2aa91e7` can also abort receive with `free(): double free detected in tcache 2` when the source closes the stream near endpos.
This can occur, for example, with `wal_sender_timeout=5s`.
The retry recovers, but each abort uses one attempt of `spec.backoffLimit` ([#362](https://github.com/ydixken/pgcopydb-operator/issues/362)).

Runners older than `0.18.74.gc682dce` abort receive with `free(): invalid pointer` or `double free or corruption` after `Failed to IDENTIFY_SYSTEM`.
This occurs when the source ends the walsender while receive reconnects.
Version `0.18.74.gc682dce` exits receive with the source error instead.
That attempt still uses one retry ([#364](https://github.com/ydixken/pgcopydb-operator/issues/364)).

Runners older than `0.18.76.gf9b328b` send receive status only every 10 seconds.
So with a timeout below 10s, the source can end every session before receive reports a flush position.
Then the slot's `confirmed_flush_lsn` stops moving while the worker keeps running ([#369](https://github.com/ydixken/pgcopydb-operator/issues/369)).
Version `0.18.76.gf9b328b` sends status within half of `wal_sender_timeout`.

Attempts that fail in apply setup with `replication origin with ID 1 is already active for PID ...` have a target-side cause.
The apply backend of the previous attempt is still on the target, and it holds the replication origin.
Typically, the backend remains because a proxy cut it while its commit waited for a synchronous standby.
The [retry gate](#retryheld-is-true) holds the next attempt while that backend remains, with reason `SessionsRemain`.
The attempt starts when the origin is free.

### `CaughtUp` stays False

`CaughtUp` stays False in four cases:

- The lag is above `follow.maxCatchupLag`.
- Only one below-threshold sample has arrived.
- No replication sample exists yet.
- With `spec.follow.walWorkers` above 1, the base copy finished, and the source has the slots of some WAL workers, but not of all of them.
  Before the base copy finishes, a missing slot gives no sample.

With one below-threshold sample, the reason is `ConfirmingCatchUp`.
That reason clears on the next sample.
With missing WAL worker slots, the reason is `WorkerSlotMissing`, and the message names the missing slots.
When the source has none of the WAL worker slots, the operator gets no sample, and `CaughtUp` keeps its value.

Read `status.replication.lagBytes`.
If heavy write traffic keeps the lag high, throttle the traffic or raise the threshold.

## Synchronous replication and retries

### Commits blocked on synchronous replication

`CommitsBlocked` is True with reason `SyncRepWait`, and a `CommitsBlocked` Warning event names the waiting sessions.
After 15 minutes, the `PgcopydbMigrationCommitsBlocked` alert fires.
Two progress samples in a row found a target session of the migration role with a waiting commit.
That commit waited 30 seconds or more in wait event `SyncRep`.

Under strict synchronous replication, a commit waits until a synchronous standby acknowledges it.
Examples are Patroni `synchronous_mode_strict` and CloudNativePG `dataDurability: required`.
Without a standby, the commit keeps waiting.
While it waits, the session sends nothing.

Healthy standbys can also cause this condition.
After a bulk load, the first commits that wait for a standby can wait while it catches up on the load's WAL ([measured](https://github.com/ydixken/pgcopydb-operator/blob/main/docs/research/measurements.md#catch-up-waits-followed-a-bulk-load-with-both-standbys-attached)).
While samples come every 5 seconds, such a wait sets `CommitsBlocked` and emits its event after it lasts roughly 40 seconds.
After the table copy, samples come every 10 seconds, and then the same occurs after roughly 50 seconds.
The next sample that finds no wait of 30 seconds or more clears the condition.

Examine the standbys of the target in `pg_stat_replication` on the primary.
Also examine the `synchronous_standby_names` of the target.
The waiting commits finish on their own when a synchronous standby acknowledges them.

A proxy or a load balancer with an idle timeout cuts a connection that sends nothing for that long.
The backend behind that connection keeps waiting on the target.
The attempt then fails, and the [retry gate](#retryheld-is-true) holds the next one until those backends are gone and a test commit returns.
With a 900-second proxy timeout, the proxy cuts the worker at about the time when the alert fires.
The alert can therefore fire just when the retry gate becomes active.
The alert keeps firing while `RetryHeld` is True, because the rule reads both conditions on one 15-minute clock.

So that the commits of the copy do not wait for a standby, set [`spec.target.synchronousCommit: local`](configuration.md#synchronous-commit-on-the-target).
Apply still waits for a standby, because a lost apply commit would lose source changes permanently.

When a sample cannot read the count, the operator logs `progress sample lost the SyncRep count; until it answers again, CommitsBlocked stays True or turns Unknown`.
A True condition stays True until a sample shows no wait of 30 seconds or more, or until the worker succeeds.
No sampler runs between attempts, during a suspension, or after the Migration ends.
In these states, the condition keeps its last value.
For that reason, the alert skips `Failed`, `Completed`, and `Suspended`.

### `RetryHeld` is True

`RetryHeld` is True, and no new attempt starts.
The [retry gate](operations/lifecycle.md#the-retry-gate) holds the next attempt.
The reason names the first test that did not pass.
The gate probes again every 30 seconds.
When a probe passes, the gate starts the attempt.

A hold spends no attempt.
The operator never ends, cancels, or kills a session.
A `RetryHeld` Warning event records the first result of a hold and each change of reason.
`kubectl logs job/<name>-gate-<n>` shows the probe's `gate:` result lines.
The operator keeps a failed probe Job for 30 seconds.

To stop a hold, set `spec.suspend: true`.
This deletes the probe Job.
The resume runs the gate again.

`GateProbing` means that the hold has no probe result yet.
The probe Job is pending or running, or the operator did not create it yet.
Every retry passes through this reason.
When the log of the failed worker was readable, the retry passes through it within seconds.

After a worker pod vanished, `GateProbing` can last several minutes.
The reason is that the operator first waits up to 2 minutes for the log.
Then it requeues with backoff before it creates `<name>-gate-<n>`.
If a probe pod cannot start, the reason changes to `ProbeFailed` with the kubelet reason.

`WorkerPodRemains` means that a pod of the previous attempt's worker, or of a canceled verification rehearsal, has not ended.
The message names the pod and its node.
A pod on a lost node holds the retry until the pod object is gone.
The drain verify waits for a rehearsal pod the same way, with [`RehearsalPodRemains`](#cutovercompleted-is-unknown-with-reason-rehearsalpodremains).

> [!warning]
> Force-delete the pod only after you make sure that its node is down.
> On a node that is only unreachable, the old worker can still write to the target.

To delete the pod of a node that is down:

```sh
kubectl delete pod <pod> --grace-period=0 --force
```

`SessionsRemain` means that the probe's census found sessions of the migration role on the target under pgcopydb's name.
The message lists up to ten of these sessions.
For each session, it shows the pid, state, wait event, age, backend start (`started=`), and name.
On a direct connection, a session that started before the failed attempt is not a leftover of that attempt.
It belongs to another workload under the same role, which the [prerequisites](reference/prerequisites.md#retries-and-snapshot-consistency) rule out.
List the sessions yourself on the target, connected as the migration role, a superuser, or a member of `pg_read_all_stats`:

```sql
SELECT pid, state, wait_event, backend_start,
       clock_timestamp() - coalesce(query_start, backend_start) AS age,
       application_name
  FROM pg_stat_activity
 WHERE usename = '<migration role>'
   AND datname = '<target database>'
   AND application_name LIKE 'pgcopydb[%'
 ORDER BY coalesce(query_start, backend_start);
```

The query only reads `pg_stat_activity`.
For an all-databases Migration, delete the `datname` line from the query.
When the target URI sets `application_name`, delete the `application_name` line.
The reason is that the gate then counts every session of the role, and its message says so.

A session that waits in `SyncRep` ends when a synchronous standby acknowledges its commit.
See [Commits blocked on synchronous replication](#commits-blocked-on-synchronous-replication).
A session busy in a long statement stays until the statement ends.
A session in state `idle` holds no transaction, so it is safe to end it by hand with `SELECT pg_terminate_backend(<pid>);`.
We count idle sessions too, because an idle backend can still hold the replication origin of apply.
Neither `pg_locks` nor `pg_stat_activity` shows that.

Preflight fails a target behind PgBouncer.
So a pooler holds a retry here only when preflight did not see it.
An example is a pooler that joined the target path later.

Through a transaction-mode pooler, idle server connections keep the name of the last client that they served.
So connections that last served pgcopydb hold the retry until the pooler closes them.
PgBouncer closes them after `server_idle_timeout` (600 seconds by default).
When the idle timeout is off, PgBouncer closes them after `server_lifetime` (3600 seconds by default).
When every listed session is `idle`, the message adds that a pooler can keep them and that ending them is safe.

`SyncCommitNotLocal` means that with `spec.target.synchronousCommit: local`, the probe's target connection reports another `synchronous_commit`.
A pooler or proxy on the way dropped the startup option.
The preflight tests the same thing.
So either the path changed after the preflight, or someone set `synchronousCommit` after the preflight ran.

Unset `synchronousCommit`, and the next probe reads the change.
Alternatively, connect the target directly, as the [preflight entry](#target-synchronous_commit-is-not-local) describes.
The endpoint fields of the target are immutable, so a direct connection needs a new Migration.

`CommitBlocked` means that the test commit waited for a synchronous standby until the probe cancelled it after 5 seconds.
The probe runs the test commit with `synchronous_commit=on`.
The next worker's commits would wait the same way.
It also appears when the probe skipped the test commit because a session, or an earlier probe's commit, still waits in `SyncRep`.
We skip it then, so that the gate never adds waiting commits of its own.

Restore a synchronous standby.
After that, the gate passes when a probe also finds no sessions left.
A cancelled test commit still commits locally, and it only created a temporary table that its own commit dropped.

`SnapshotHolderStarting` means that the attempt waits for the snapshot holder of `spec.follow.holdSnapshot`.
The holder creates the replication slot, and slot creation waits until the transactions that run on the source end.
So a long transaction on the source keeps this reason.
`kubectl logs job/<name>-snapshot-<n>` shows what the holder does.
When the holder pod cannot start, the message carries the kubelet reason.

`SnapshotHolderFailed` means that the holder Job ended before the worker started.
The message carries its last error, for example a slot of the same name that still exists.
The operator deletes the Job after 30 seconds and starts a new holder.
No copy uses the snapshot of the failed holder, so no data is lost.

`StartOverApprovalRequired` means that the copy snapshot is lost and that `spec.clone.startOver` is `Manual`.
The next attempt can only start the copy over: it drops the slot and copies every table again.
To approve, set `spec.clone.startOverApprovedAttempt` to the attempt number in the message:

```sh
kubectl patch pgm <name> --type=merge -p '{"spec":{"clone":{"startOverApprovedAttempt":<n>}}}'
```

To abort, delete the Migration.
The deletion drops the slot.

`ProbeFailed` means that a test gave no result, because of one of these:

- a failed connection
- an SQL error
- a deadline
- a probe pod that cannot start
- an unreadable log
- a log without the expected lines

The message carries the server's error.
For a failed connection, it shows the server's `FATAL:` line, such as a failed password or an unknown database.
Any other client-side error, such as a host name that does not resolve, reads `client-side error withheld`.
The reason is that libpq can echo a connection URI with its password.
Examine the target connection settings.
When the test commit fails for lack of `TEMPORARY` on the target database, the message includes the `GRANT TEMPORARY ON DATABASE` statement that fixes it.

## Publication retry failures

A retry can fail with `publication ... already exists` or `publication retry refused`.
Examine the publication and the resume state on the source.

For `pgoutput` with an automatic publication, a retry preserves the publication whenever its source slot exists.
The operator drops only an orphan that has no source slot, and pgcopydb then retries the incomplete setup.
An explicit `spec.follow.publication` value bypasses this guard, and so does any plugin other than `pgoutput`, such as `wal2json` and `test_decoding`.
A retry that [starts over](#phase-failed-with-reason-snapshotlost) runs `pgcopydb stream cleanup` before the guard, so it finds neither the slot nor the automatic publication.

With `spec.follow.walWorkers` above 1, pgcopydb creates one publication for each table, with the name `<slot>_t<table oid>`.
No publication has the name of the slot.
A retry keeps these publications when the source slot exists.
When the source slot does not exist and no WAL worker slot (`<slot>_w<k>`) exists, the retry drops these publications as orphans.
A retry that starts over also drops the WAL worker objects before the guard.
On the source, it drops the WAL worker slots and the per-table publications.
On the target, it drops the WAL worker origins.
The operator finds these objects from the slot name, so it also drops them when the work volume is lost.

The bundled runner also fixes an interrupted setup when the retry creates a fresh slot and the work catalog has no sentinel row.
Not every runner version has this bootstrap recovery.
See [client tool versions](reference/prerequisites.md#client-tool-versions).
If a retained slot has missing or unreadable sentinel state, the setup fails closed and does not rebuild established progress.

`publication retry refused: source slot "..." exists but auto publication "..." is missing` means that the source state is inconsistent.
With WAL workers, two other messages also show an inconsistent source state:

- `publication retry refused: source slot "..." exists but no WAL worker publication "..._t<table oid>" exists`
- `publication retry refused: WAL worker slots "..._w<k>" exist but source slot "..." is missing`

The attempt fails before pgcopydb starts.
A catalog-query error or a publication-drop error also stops it.
Read the worker log.
Then examine `pg_replication_slots` and `pg_publication` on the source.
A `publication ... already exists` error that remains can show an interrupted setup beyond the guard's recovery window, and not a user-owned publication.

> [!warning]
> Do not drop an established publication to force a retry.
> Do not assume that the stream recovers when you create a missing publication again.
> Keep the applications on the source.
> Resolve the cause.
> When you cannot trust the resume state, use a fresh Migration.
> Until cleanup, the retained slot can continue to accumulate WAL.

## Clone progress

### The worker pod runs but the phase never moves

The Migration stays in `Cloning` or `CuttingOver` with `attempts: 1`, and the phase never moves.
The worker pod runs and still logs log sequence number (LSN) positions.
Earlier in its log, pid 1 logged FATAL `Terminating all processes in our process group`.
This is a pgcopydb 0.18 zombie.
A child process survives and keeps the pod alive, so the Job never fails.

The operator detects this and recovers on its own.
It emits a `WorkerZombie` warning event and deletes the pod.
Then the normal retry starts the next attempt.
On an operator version without that recovery, delete the worker pod by hand.

### `Finalizing` takes a long time

The Migration stays in `Finalizing` for a long time, and the worker pod is still running.
Without `clone.deferIndexes`, the target database size is flat.
At the end of a clone, only a single `VACUUM ANALYZE` on the largest table runs, and the target stops growing during it.
With `clone.deferIndexes`, `Finalizing` holds every index build, and the target grows while the builds run.
The pass is healthy while the worker pod log advances.
A log that stops advancing shows a stall.

Look at `CommitsBlocked` first.
When it is True, the tail waits for a synchronous standby to acknowledge its commits.
See [Commits blocked on synchronous replication](#commits-blocked-on-synchronous-replication).
Otherwise, watch the worker pod log, not the target size.

If the tail is too long, set `skip: [vacuum]`.
This setting leaves the target without statistics.
Then run `ANALYZE` yourself before you send traffic.
See [The VACUUM tail](operations/performance.md#the-vacuum-tail), [Deferring index builds](operations/performance.md#deferring-index-builds) and the [phase table](reference/conditions.md#phases).

### `Streaming` and `CaughtUp` stay unset during the clone

The live migration stays in `Cloning` with `Streaming` and `CaughtUp` unset.
At the same time, the worker log shows healthy `STEP` progress, and `status.replication` gets values.
The operator samples the stream on every pass, but it does not act on that sample until the copy completes.
`Streaming`, `CaughtUp`, and cutover all wait for `CloneCompleted`.
The copy-phase status comes from the worker log and a psql size sample, because a read of pgcopydb's own catalogs kills workers.
The pass is healthy while the `STEP` lines advance.

Wait for the worker to print `All step are now done`.
Then `CloneCompleted` becomes True on the next pass, and the stream conditions become active.

### `CloneCompleted` stays False with reason `CloneMarkerSeen`

`CloneMarkerSeen` means the operator read pgcopydb's clone-end marker, but a fresh database sample is still needed.
The operator stores the marker and timestamp cursor in Migration status.
The status keeps the completion signal across a controller restart and more than 1,000 later log lines.
The condition stays False until a fresh sample shows that the copy finished.
Read the operator log for `database sample failed`.
Make sure the target is available.
If Kubernetes replaces the pod, the operator starts scanning its logs from the beginning.
Kubernetes does not return lines that rotated away before the operator first read them.

### Progress stops moving while a large table copies

`status.progress` and the target size gauge stand still for minutes while the worker log shows a large table copying.
This does not affect the copy itself.

Operator v0.16.0 and earlier read the table during its copy.
The sample probed the table for a row and read every uncommitted page of the open copy.
Or it waited on the exclusive lock of a table copied whole.
Either case ran the target query past its 5-second timeout.
Then status kept its last figures, without a log line, until a copy into the table committed.

Later versions skip the tables that a copy worker holds locked, on any target.
On a PostgreSQL 14 or later target, they also skip every open copy.
They log `progress sample lost a side` with the server's error when a sample side fails.
`status.progress.observedAt` shows how old the figures are.
It stops while samples are lost, and it moves again with the next sample that answers.
On an older target, the probe still reads an open part, and that log line shows the statement timeout.

Upgrade the operator.
Also make the parts smaller on a target before PostgreSQL 14.
Raise `spec.clone.splitMaxParts` or lower `spec.clone.splitTablesLargerThan`, so each copy is a smaller part that commits sooner.
See [Same-table concurrency](operations/performance.md#same-table-concurrency).

### `CloneCompleted` is False with reason `TablesEmptyOnTarget`

The live migration stays in `Cloning`, and `CloneCompleted` is `False` with reason `TablesEmptyOnTarget`.
At the same time, the worker log shows that the base copy finished and that the stream is applying.
The operator's sample found tables that hold rows on the source and no rows on the target.
The condition message names these tables.
The operator therefore does not trust the worker's clone-completion line.
See [#277](https://github.com/ydixken/pgcopydb-operator/issues/277).

The sample tests whether each table holds a row, not how many rows it holds.
The reason is that the source runs ahead of the copy's snapshot until the stream catches up.
A table that got its first source rows after that snapshot reads this way until the stream delivers one of them.

The sample does not count a table when the Migration tells the clone not to copy its rows.
This applies to a `SchemaOnly` table in `follow.unloggedTables` and to a table that `clone.filters.excludeTableData` names exactly.
A `~/regex/` pattern or a quoted name does not make a table exempt.
To exempt such a table, also put its exact `schema.table` name in `excludeTableData`.

Determine when the named tables got their rows on the source.
Rows written after the base copy's snapshot arrive through the stream.
The condition clears on the first sample that finds one of these rows on the target.
Rows that predate the snapshot are missing from the copy.
In that case, delete the Migration and run a fresh one.
pgcopydb does not re-copy a table that its catalog calls done.

### Phase `Failed` with reason `CloneIncomplete`

Phase `Failed` with reason `CloneIncomplete` means that a clone-only worker exited 0, but pgcopydb's own catalog counted tables that are not done.

Do not use the target as a complete copy.
Read `status.progress` and the worker log.
Then run a fresh Migration.

### Phase `Failed` with reason `ForeignKeyNotCreated`

Phase `Failed` with reason `ForeignKeyNotCreated` means that rows already on the target violate a foreign key of the source, and PostgreSQL refused `NOT VALID` for that foreign key.
PostgreSQL 13 to 17 refuse the statement for a partitioned table, and PostgreSQL 18 accepts it.
pgcopydb finished the rest of its work and then exited with an error.
The data is on the target, and that foreign key is not.

A retry cannot change the result on its own.
The source still holds the rows that violate the foreign key, so the next attempt copies them again.
A start-over with `spec.clone.dropIfExists` copies them again too.
Thus the operator keeps the retry budget and fails the Migration.
Read the report file on the work volume, then the condition message, which carries the same line:

```sh
kubectl logs -n <namespace> job/<migration>-run-<attempt> -c pgcopydb | grep "Foreign key not created"
```

[Foreign keys that the target violates](operations/live-migration.md#foreign-keys-that-the-target-violates) has the three routes out.
Two of them keep the data that is already on the target: fix the rows there and create the constraint by hand.
The third fixes the rows on the source, or migrates to a target on PostgreSQL 18 or later, which accepts the foreign key `NOT VALID`.

### Unvalidated foreign keys on the target

With `spec.clone.skip: [foreignKeyValidation]`, pgcopydb creates every foreign key `NOT VALID`.
The target enforces new writes and it does not prove the copied rows.
The `ForeignKeysUnvalidated` condition reports what one attempt logged, and `status.foreignKeysUnvalidated` keeps its counts.
`notValid` counts what stands on the target, the keys an earlier attempt left included.
`validated` counts one attempt's own work alone.
Neither is the catalog, and a run on a fresh work directory knows nothing of an earlier one.

Ask the target, which is the only honest answer:

```sh
kubectl exec -n <namespace> <target-pod> -- psql -At -c \
  "select conrelid::regclass, conname from pg_constraint where contype = 'f' and not convalidated"
```

An empty result means no foreign key waits.
A row means that foreign key holds for new writes alone.
Finish each one when the load permits it:

```sql
ALTER TABLE public.child VALIDATE CONSTRAINT child_parent_fk;
```

The statement takes `SHARE UPDATE EXCLUSIVE` on the table and `ROW SHARE` on the referenced table, so reads and writes go on while it runs.
When it fails, rows of the target do not hold the foreign key.
[Foreign keys that the target violates](operations/live-migration.md#foreign-keys-that-the-target-violates) has the routes out, and they are the same ones.

## Cutover and verification

### `CutoverStalled` is True

`CutoverStalled=True` means pgcopydb logged that follow reached endpos, but the worker did not exit within 15 minutes.
`Streaming=False` with reason `FollowDone` replaces `Replaying` while pgcopydb finishes its post-drain work, including sequence synchronization.
With multiple WAL workers, the operator waits for the message that all workers reached endpos, not the message from one worker.
Once `CloneCompleted` is True, the operator stops sentinel reads and endpos nudges when it sees this marker.

Read the worker log.
Make sure the worker pod still runs.

```sh
kubectl get pods -n <namespace> -l job-name=<migration>-run-<attempt>
kubectl logs -n <namespace> job/<migration>-run-<attempt> -c pgcopydb --tail=100
```

Inspect database activity for blocked or long-running sequence operations.
The operator does not stop or signal the worker when this condition is True.

> [!warning]
> Stopping pgcopydb can interrupt sequence synchronization.
> The drain verifier compares replicated data. It does not compare sequence values.
> `CutoverCompleted=True` does not prove that the sequence values match after the worker stops early.

### `CutoverCompleted` is Unknown with reason `RehearsalPodRemains`

The worker has drained, and no `<name>-verify` Job exists yet.
The cutover canceled a [verification rehearsal](operations/verification.md#rehearsal).
The drain verify waits until the rehearsal pod ends, because the scans of that pod would make the write-downtime window longer.
The condition message names the pod and its node, and a `RehearsalPodRemains` Warning event marks the start of the wait.
On a healthy node, the pod ends seconds after the cancel.
A pod on a lost node holds the drain verify until the pod object is gone, and nothing ends that wait.

> [!warning]
> Force-delete the pod only after you make sure that its node is down.
> On a node that is only unreachable, the pod's checksum queries can still run beside the drain verify.

To delete the pod of a node that is down:

```sh
kubectl delete pod <pod> --grace-period=0 --force
```

### The verify pod runs for a long time

The Migration stays in `CuttingOver`, and the `<name>-verify` pod runs for a long time.
With one WAL stream, an exact landing on the cutover LSN needs a quiet source.
The target's origin lands there only when nothing wrote on the source between the last applied commit and the approval.
WAL that the source writes after the approval is beyond endpos.
Nearly every such cutover therefore proves the drain by content instead.
With `spec.follow.walWorkers` above 1, each worker moves its origin to the cutover LSN when it finishes.
In that case, a long verify means that at least one worker origin is not on the cutover LSN.
`pgcopydb compare data` checksums every migrated table.
The database size sets how long that scan takes, not the remaining lag.
The Job logs `endpos`, `replay_lsn`, and `origin_progress` before the compare starts, so its log names the path that it took.
With `spec.follow.walWorkers` above 1, the Job logs one such line for each WAL worker, and the `origin` field names its replication origin.
A line with an `origin_gap_bytes` other than 0 names an origin that is not on the cutover LSN.

Wait for the scan.
Plan the write-downtime window around it.
A [verification rehearsal](operations/verification.md#rehearsal) times the same scan before a cutover.
A verify Job that fails runs once more before the Migration fails, so a refusal costs the time of two scans.

### Phase `Failed` with reason `DrainIncomplete`

Phase `Failed` with reason `DrainIncomplete` has two causes:

- The verify Job found changes below the cutover LSN that the target does not have.
- With `spec.follow.walWorkers` above 1, a WAL worker has no replication origin on the target, and the Job compares no data.

For a missing origin, the Job stops before the compare, and its log shows the `psql` error that names the origin.
For missing changes, `pgcopydb compare data` reported differing tables.
The typical cause is a crash inside the drain window.
In [`sqlite` mode](configuration.md#follow-mode), pgcopydb `--resume` exits 0 after such a crash without replaying.
In `performance` mode, the bundled runner records the drain as done only at its end, and a resume without that record continues to the cutover LSN.
With a runner older than `0.18.98.g944abcc`, apply in `sqlite` mode that fell behind receive across an `output.db` rotation while streaming can also have skipped committed changes ([#376](https://github.com/ydixken/pgcopydb-operator/issues/376)).

Do NOT switch applications to the target.
No data is lost at the source: the slot stays and retains WAL.
The verify Job logs name the differing tables.
They also print `endpos`, `replay_lsn`, and `origin_progress`.
A `replay_lsn` below `endpos` means that the stream was never consumed to the cutover LSN.
The simplest recovery is:

1. Keep running on the source.
2. Delete the Migration, so that cleanup drops the slot.
3. Run a fresh live migration.

### Phase `CutoverPending` and nothing happens

Phase `CutoverPending` means that manual mode waits for `spec.cutover.approved: true`.

Stop the writes on the source.
Then set `spec.cutover.approved: true`.

## Ownership handover failures

Phase `Failed` with reason `OwnershipFailed` means that the `<name>-reown` Job could not hand the restored objects to `clone.ownerAfterRestore`.
The role does not exist on the target, or a `CREATE` grant or an inherited-membership grant is missing.
A lock wait can also time out on all three pod attempts.
The log prints the exact `GRANT` that is missing.

The data is on the target, and only some or all of the `ALTER ... OWNER TO` statements are missing.
Finish the handover by hand.
`Failed` is absorbing, so a new Migration would run the whole clone again.

1. Read the handover Job's log: `kubectl logs job/<migration>-reown`.
   It names the preliminary test that refused, if any.
   Otherwise, it lists the first 200 statements that it generated and stops at the first one that failed.
2. Apply what the log names.
   Create the missing role on the target, or run the `GRANT` that it printed verbatim.
   The preliminary tests cover `CREATE` on the database, `CREATE` on the schemas that stay behind, and inherited membership in the new owner.
   They all run before any `ALTER`.
   So `permission denied for schema <schema>` mid-handover means that someone revoked a grant that passed preflight.
   All three cases are in [Ownership after restore](reference/prerequisites.md#ownership-after-restore-cloneownerafterrestore).
3. Replay the `ALTER ... OWNER TO` statements from the log against the target, connected as the migration role.
   Each statement commits on its own, so a replay is safe.
   `ALTER ... OWNER TO` does nothing when the object already has that owner.
4. Run the query below against the target, connected as the migration role.
   The query MUST return no rows.
5. On a live migration, delete the Migration after you finish the handover.
   The finalizer runs the cleanup Job, which drops the replication slot and ends the WAL retention on the source.
   A terminal failure does not release the slot on its own.

The query is the set that the Job itself examines again before it reports success:

```sql
WITH me AS (
  SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user
),
ext_member AS (
  SELECT classid, objid FROM pg_catalog.pg_depend WHERE deptype = 'e'
),
user_schema AS (
  SELECT oid, nspname, nspowner FROM pg_catalog.pg_namespace
   WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'
)
SELECT 'schema' AS kind, n.nspname AS name
  FROM user_schema n, me
 WHERE n.nspowner = me.oid AND n.oid >= 16384
   AND NOT EXISTS (SELECT 1 FROM ext_member e
                    WHERE e.classid = 'pg_catalog.pg_namespace'::regclass AND e.objid = n.oid)
UNION ALL
SELECT 'relation', c.oid::regclass::text
  FROM pg_catalog.pg_class c JOIN user_schema n ON n.oid = c.relnamespace, me
 WHERE c.relowner = me.oid AND c.oid >= 16384
   AND c.relkind IN ('r', 'p', 'S', 'v', 'm', 'f')
   AND NOT EXISTS (SELECT 1 FROM ext_member e
                    WHERE e.classid = 'pg_catalog.pg_class'::regclass AND e.objid = c.oid)
UNION ALL
SELECT 'routine', p.oid::regprocedure::text
  FROM pg_catalog.pg_proc p JOIN user_schema n ON n.oid = p.pronamespace, me
 WHERE p.proowner = me.oid AND p.oid >= 16384
   AND NOT EXISTS (SELECT 1 FROM ext_member e
                    WHERE e.classid = 'pg_catalog.pg_proc'::regclass AND e.objid = p.oid)
UNION ALL
SELECT 'type', t.oid::regtype::text
  FROM pg_catalog.pg_type t JOIN user_schema n ON n.oid = t.typnamespace, me
 WHERE t.typowner = me.oid AND t.oid >= 16384
   AND NOT EXISTS (SELECT 1 FROM ext_member e
                    WHERE e.classid = 'pg_catalog.pg_type'::regclass AND e.objid = t.oid)
ORDER BY 1, 2;
```

The migration role still owns every row that the query returns.
Also run the query before step 3 to see what is outstanding.
An array type and a row type appear beside the type or relation that they belong to.
They need no statement of their own.

A `canceling statement due to lock timeout` in the log is not a privilege problem.
The Job caps each `ALTER` and its lock wait at 60 seconds, and a session on the target holds a conflicting lock.
The Job sets both caps with `SET LOCAL` inside that statement's own transaction.
Clear that session.
Then replay the statements.

## Workers and cluster objects

### exists but belongs to another owner

The Migration stays at attempt 1 with the event `... exists but belongs to another owner`.
The work PVC or ConfigMap of a just-deleted Migration with the same name still waits for garbage collection.

Wait for garbage collection to finish, or delete the leftover objects.

### `pg_dump` reports a server version mismatch

`pg_dump: error: server version mismatch` in the logs means that the client tools in the runner image are older than the source or target major.
`pg_dump`/`pg_restore` must be at least the newest major on either side.
The default runner selects tools by target. Preflight compares the selected client with both endpoint versions.

If you pinned `spec.runner.image`, point it at an image with client tools at least as new as both endpoints.

### No worker pod and the PVC stays Pending

When no StorageClass can provision the work volume, no worker pod appears and the PVC stays `Pending`.

Set `spec.workVolume.storageClassName`, or fix the cluster default.

### Phase `Failed` with retry budget exhausted

Phase `Failed` with "retry budget exhausted" means that the counted attempts reached `backoffLimit + 1`.
Each of them failed on a cause that the operator cannot classify as deterministic.
The message reads `retry budget exhausted after N attempts (M exempt)`.
When a failed attempt spent the last of the budget, `: attempt K failed:` and that attempt's error follow.
Exempt attempts are the attempts that the retry gate found cut during a synchronous standby outage.
They do not count, so `N` can be more than `backoffLimit + 1`.
See [Exempt attempts](operations/lifecycle.md#exempt-attempts).

The gate decides at its first census after the failure.
When no probe gets a census within 15 minutes of the failure, the attempt counts.
An example is a probe that cannot connect.
If that spends the budget, the Migration fails then.

The first attempt's logs almost always name the cause.
A permission error mostly stops early as `PermissionDenied`.
A full work volume mostly stops early as `DiskFull`.
A change that names a column the target lacks mostly stops early as `SchemaDrift`.
Such an error lands here when it is outside the last 40 log lines that the classifier reads.

A work volume that became full then shows `database or disk is full` or `No space left on device` in the first attempt's logs.
A live migration that kept starting over shows a `SnapshotLost` event for each start-over.

`the pod log was not readable (...)` in the message means that the operator could not read the worker log for two minutes after the Job failed.
As a result, the operator could not classify the cause.
The text in parentheses is the read error.
Read the cause with `kubectl logs job/<name>-run-<attempt>` while the Job still exists.

Fix the cause.
Then create a new Migration.
A terminal state is absorbing, so this Migration cannot resume.

### Phase `Failed` with reason `PermissionDenied`

Phase `Failed` with reason `PermissionDenied` after a single attempt means that the worker got a permission error that no retry can fix.
The log contains `permission denied`, `must be owner of extension`, or SQLSTATE 42501.
The condition message carries the matched line.

Grant what the message names.
Then create a new Migration.
A missing source-side SELECT or USAGE is the usual cause, because preflight covers the target CREATE rights.
For the grantable target rights, set `superuserSecretRef`.

### Phase `Failed` with reason `DiskFull`

Phase `Failed` with reason `DiskFull` after a single attempt means that the work volume is full.
The condition message carries the matched line.
`database or disk is full` comes from pgcopydb's SQLite catalogs.
`No space left on device` comes from a file that pgcopydb or pg_dump writes under the work directory.
In [`performance` mode](configuration.md#follow-mode), a spool write that runs out of space gives the same `No space left on device` text.
The worker then exits with an error, and the ERROR or FATAL line that carries the text names the `.seg` file that it could not write.

Increase `spec.workVolume.size`.
Then create a new Migration.
A terminal state is absorbing (see [Retries and resume](operations/lifecycle.md#retries-and-resume)), so this Migration cannot resume.
On a live migration, the change spool grows with source writes until cutover.
So size the work volume for the writes that the migration has to carry.
In `performance` mode, that spool is the raw pgoutput stream in segment files, and pgcopydb deletes a segment only after apply moved past its changes.

When the target has no more disk space (`could not extend file`) or shared memory (`could not resize shared memory segment`), the reason is not `DiskFull`.
Those attempts keep normal retries, because space or load on the target can change between attempts.

### Phase `Failed` with reason `SchemaDrift`

Phase `Failed` with reason `SchemaDrift` after a single attempt means that apply got a change that names a column the target lacks.
Usually, DDL ran on the source during the migration window, and replication does not carry DDL.
A `DROP COLUMN` or `RENAME COLUMN` on the target gives the same error.
The condition message carries the matched line, `[TARGET <pid>] [42703] ERROR:  column ... does not exist`.

Create a new Migration.
It copies the schema from the source again, so the target needs no manual DDL.
A terminal state is absorbing (see [Retries and resume](operations/lifecycle.md#retries-and-resume)), so this Migration cannot resume.
Do not run DDL on either side until the cutover, as the [live migration prerequisites](reference/prerequisites.md#live-migration-specfollowenabled-true) require.

The operator classifies only SQLSTATE 42703 on the target connection of apply.
A missing table (42P01) or any other schema error keeps normal retries and ends as `BackoffLimitExceeded`.

### Phase `Failed` with reason `SnapshotLost`

Phase `Failed` with reason `SnapshotLost` means that a live migration's retry could not resume its table copy, and that `spec.clone.dropIfExists` is false.
The replication slot outlived the attempt that created it, and its snapshot did not.
Tables copied without that snapshot would hold rows that the slot then replays again, so pgcopydb refused the resume.
The condition message carries its `Refusing to resume the copy: ...` line.
That line names the slot, its snapshot and LSN, and how many tables are still to copy.

Starting over needs `--drop-if-exists`, because the target holds the objects and rows of the earlier attempts.
First, delete the failed Migration.
A terminal failure keeps the slot, which retains WAL on the source, and the deletion drops the slot.
Then create a new Migration with `spec.clone.dropIfExists: true`, or one against an empty target.

Keep that order when the new Migration reuses a fixed `spec.follow.slotName`.
The failed Migration's cleanup drops the slot and the origin of that name.
In the other order, that slot and origin would then belong to the new Migration.

With `dropIfExists: true`, the operator starts over on its own and emits a `SnapshotLost` warning event.
That attempt runs `pgcopydb stream cleanup` to drop the slot, the automatic publication, and the target origin.
Then it runs `pgcopydb clone --follow --restart --drop-if-exists`.
With `spec.clone.startOver: Manual`, the operator holds the start-over until you approve it.
See [`RetryHeld` is True](#retryheld-is-true).

With `spec.follow.holdSnapshot`, the same failure means that the snapshot holder pod ended before the base copy ended.
The worker that ran then could not import the snapshot, or a resume found no holder.
A start-over starts a new holder, which drops the slot, the publication, and the target origin, and empties the work directory.
Then the worker runs `pgcopydb clone --follow --drop-if-exists --snapshot <id>`.
Find out why the holder pod ended, for example an eviction or a node drain, before the next attempt depends on a new holder.

### Phase `Failed` with reason `WorkDirLayoutRefused`

Phase `Failed` with reason `WorkDirLayoutRefused` means that pgcopydb refused the work volume before it wrote to it.
The volume records the [follow mode](configuration.md#follow-mode) of the run that started it, and this attempt brought the other mode.
The condition message carries the `Refusing the work directory: ...` line.
That line names both modes.
It also names the two ways that pgcopydb offers: a resume in the recorded mode, or a `pgcopydb stream cleanup` and a start from the beginning.

The operator takes neither way, because `spec.follow` is immutable.
Every attempt of the Migration sends the mode of its spec, so every attempt meets the same refusal.
The Migration fails on the first attempt that meets it, and the retry budget stays unspent.

The operator creates one work volume per Migration, and deletes it with the Migration.
A volume with no recorded mode counts as `sqlite`.
A Migration that starts on a new volume therefore does not meet this refusal.
The reason reports a volume that holds the data of a run in the other mode.
An example is a volume that a restore put back into the claim `<migration>-work`.

Delete the failed Migration, which deletes its work volume.
Then create a new Migration.
To keep the data of the refused volume, give the new Migration a `spec.follow.mode` that is equal to the mode that the refusal names first.

### Status updates lag behind the worker

The worker makes progress, but `status` updates later than the 10-second poll interval.
Or, during a copy, the size gauges update later than their 5-second sample interval.

A reconcile pass that runs longer than the poll interval logs `active worker observation` at the info level.
This log entry is a sanitized duration summary of the operations that the pass reached.
Set `--zap-log-level=debug` on the manager to see the same summary for every pass.
The summary records only timing: no credentials, no SQL, and no raw command output.
It shows where a slow pass spent its time.
It does not establish the cause of a past delay, and it does not guarantee a wall-clock poll interval.

The size gauges come from a sampler that does not wait for the pass.
A sample that takes longer than its own interval logs `progress sample took longer than its interval`.

## Metrics and dashboards

### Scrapes return 401

The Prometheus target for the operator is down, and scrapes return 401 because the scrape carried no credential.
The manager refuses an anonymous caller before it examines any access rights.

Send a token.
The chart's ServiceMonitor sets `bearerTokenFile: /var/run/secrets/kubernetes.io/serviceaccount/token`, and a hand-written ServiceMonitor needs the same line.

### Scrapes return 403

The Prometheus target for the operator is down, and scrapes return 403.
The manager identified the scraper, but the scraper has no `get` on the `/metrics` nonResourceURL.
That permission belongs to the scraper's own role-based access control (RBAC), so the chart cannot grant it.

Bind a ClusterRole with `nonResourceURLs: ["/metrics"], verbs: ["get"]` to the ServiceAccount that Prometheus runs as.
kube-prometheus-stack already binds one to its own Prometheus.

### Scrapes return 500

Scrapes return 500, and the manager logs `Authentication failed`.
The manager cannot create TokenReviews, so it cannot review the caller's token at all.

Grant its ServiceAccount `create` on `tokenreviews` (authentication.k8s.io) and `subjectaccessreviews` (authorization.k8s.io).
The chart renders both whenever `rbac.create` and `metrics.enabled` are on.
This failure therefore means `rbac.create=false` and RBAC that you supply yourself.

### Progress metrics stop at the estimate

`status.progress` and the `_tables_*`/`_indexes_*`/`_clone_*_bytes` metrics stop at the estimate.
They move during the copy.
But pgcopydb's exact count never replaces them, not at the clone's completion and not at the drain verification.
An exact runner-version allowlist gates the progress poll, and this runner's pgcopydb is not on it.
The flag is `--progress-poll-versions`, and the chart value is `runner.progressPollVersions`.

For stock pgcopydb 0.18 the gate stays closed on purpose.
Its `list progress` returns no data (`no such column: bytes`).
Against a filtered work dir, it also corrupts the stored filters and kills the clone.

Use the bundled runner, whose patched pgcopydb is on the allowlist by default.
Extend the allowlist only for a runner image whose pgcopydb carries the upstream fixes.
The database-size metrics, the phase metrics, and the counters themselves flow on any runner.

### Dashboards never appear in Grafana

Dashboards installed with `grafana.dashboards.enabled=true` never appear in Grafana.
The sidecar watches ConfigMaps only in Grafana's own namespace and in the namespaces its `searchNamespace` names.
The chart rendered the dashboards into the release namespace instead.

Set `grafana.dashboards.namespace` to Grafana's namespace, or widen the sidecar's `searchNamespace`.
See [Monitoring](operations/monitoring.md).

### PrometheusRule alerts never appear in Prometheus

A PrometheusRule installed with `metrics.prometheusRule.enabled=true` never shows its alerts in Prometheus.
Prometheus selects rules by label, and kube-prometheus-stack matches its release label by default.
The rule object carries none of the selected labels.

Add the matching label with `metrics.prometheusRule.additionalLabels`.
For kube-prometheus-stack that label is `release: <its release name>`.
Alternatively, widen the Prometheus `ruleSelector`.

## Proxy mode

These sections apply to a Migration with `spec.clone.mode: proxy`.
See [Physical copy](operations/physical-copy.md) for the mode and its limits.

### Proxy mode is not enabled

`Validated` is `False` with the reason `UnsupportedMode`.
The Migration has no phase, no Job and no `Failed` condition.
One event has the message `proxy mode is not enabled in this operator`.
Proxy mode is disabled in this install.

Set the chart value `proxy.enabled` to `true`.
The manager restarts and then runs the Migration.
See the [operator runbook](operations/proxy-operator-runbook.md#install).

### Phase `Failed` with reason `PlatformUnsupported`

`spec.proxy.platform` does not run for the role of the Migration.
`crunchy-pgo` runs only for a sender, and `percona-pg` runs only for a receiver.
`manual` runs for a sender and for a receiver.
The result is terminal, and `platform` is immutable.

Delete the Migration.
Create the Migration again with a platform that runs for its role.
With `platform: manual`, add a `manual` block that names the volumes, and stop the database yourself before you create the Migration.

### Phase `Failed` with reason `TakeoverUnsupported`

The Migration sets `spec.proxy.link.takeover`.
This release cannot listen behind a Service of the stopped database.
The result is terminal.

Delete the Migration.
Create the Migration again without `takeover`.
With `link.mode: listen`, the operator creates the Service `<name>-proxy`, and `link.service` configures that Service.
Then give the address of that Service to the relay leg.

### A proxy copy waits for its peer

A sender or a receiver stays in `Cloning`, and `status.proxy.bytesDone` does not increase.
The relay Migration shows `PeersConnected` with the status `False` and the reason `NotPaired`.
The relay pairs a channel only when the two sides are present with the same session and the same relay key.
The Jobs connect again for 24 hours, and then they fail.

A side that waits for its peer sends no heartbeat, because the relay did not pair its connections.
A load balancer between that side and the relay closes these connections after its idle timeout.
A Job with `link.mode: dial` then connects again, and `attempt` in its progress lines increases.
The send Job writes a line with the step `connect` for each attempt.
The receive Job writes no line while it waits, and its first line can show an `attempt` larger than 1.
This increase is not a fault of the copy.
For a verification that starts again and again, see [The attempt number increases during the step `verify`](#the-attempt-number-increases-during-the-step-verify).

Compare the state of the copy with these points:

- The three Migrations exist, and `spec.proxy.session.id` is the same on each.
- The three session Secrets come from one call of `manager proxy keygen`.
  A second call for the same session id creates key material that does not agree with the key material of the first call.
- The directions agree.
  A side with `link.mode: dial` needs `mode: listen` on its leg of the relay.
  A side with `link.mode: listen` needs `mode: dial` and its address on that leg.
- `link.address` is the address and the data port of the relay Service, and the network permits the connection.
- `transfer.channels` of the relay is not less than `transfer.channels` of the sender.
- The pod of the Job runs.
  `status.proxy.lastError` gives the cause of a pod that cannot start, for example a claim that a different pod uses.
- The certificates are not older than 7 days.

A relay Migration with `PeersConnected` at `Unknown` and the reason `RelayUnreachable` has a different cause.
The manager cannot connect to the admin endpoint of the relay, or the relay cannot read the session Secret.
`status.proxy.lastError` contains the answer of the relay.
The reason `RelayNotConfigured` means that the install has no relay.
In that case, set `relay.enabled`.
The reason `RelayNamespaceMismatch` means that the relay Migration is not in the namespace of the operator.

The log of the Job shows each attempt:

```sh
kubectl logs job/<name>-proxy-send --tail=5
kubectl logs job/<name>-proxy-receive --tail=5
```

### The attempt number increases during the step `verify`

A sender and a receiver stay in `Cloning`, `status.proxy.step` is `verify`, and the copy does not complete.
In the progress lines of the send Job and of the receive Job, `attempt` increases again and again.
The time between two attempts is approximately the idle timeout of a load balancer between a Job and the relay.

```sh
kubectl logs job/<name>-proxy-receive --tail=5
```

`attempt` also increases while a side with `link.mode: dial` waits for its peer behind a load balancer.
In that case, the progress lines of the send Job have the step `connect`, and the receive Job writes no progress line.
The copy has no fault.
See [A proxy copy waits for its peer](#a-proxy-copy-waits-for-its-peer).

A load balancer closes a connection when no byte goes through it for its idle timeout.
While the writers verify the copy, the sender and the receiver have no data to send.
Operators up to v0.31.0-rc.2 sent nothing in that time, so the load balancer closed the connections.
The Jobs then connected again, and the writers started the verification again from the first chunk.
A verification that took longer than the idle timeout did not complete.

Later versions send heartbeats.
A heartbeat is a small message that contains no data of the copy.
The send Job and the receive Job send one heartbeat on each connection every 15 seconds, in the two directions.
The writer Jobs and the receive Job do the same on the connections between them.

Do these steps:

1. Read [Upgrade and restart during a copy](operations/proxy-operator-runbook.md#upgrade-and-restart-during-a-copy).
2. Upgrade the operator in the source cluster and in the target cluster to a version after v0.31.0-rc.2.
3. Create the Migrations of the copy again.

The heartbeat interval must be one third of the smallest idle timeout on the path, or less.
The path contains each load balancer and each proxy between a Job and the relay, and between the receive Job and a writer Job.
In the step `copy`, a Job sends a heartbeat only between two chunks.
A slow writer can hold a chunk, so the time between two bytes can be longer than the heartbeat interval.
With the default interval of 15 seconds, each idle timeout must be 45 seconds or more.

If an idle timeout is less than 45 seconds, increase that idle timeout to 45 seconds or more.
The chart value `relay.service.annotations` sets the annotations of the relay Service.
The name of the annotation for the idle timeout depends on your cloud provider.
For a side with `link.mode: listen`, `spec.proxy.link.service.annotations` sets the annotations of the Service `<name>-proxy`.

`manager proxy send` and `manager proxy receive` have the flag `--heartbeat-interval`, with the default `15s`.
If you start these commands yourself and you cannot increase an idle timeout, set this flag to one third of that idle timeout, or less.
The writer Jobs use the interval of the receive Job.
The operator does not set this flag, and the API has no field for it.

A Job that gets no byte from its peer for 45 seconds ends its attempt and connects again.
So `attempt` also increases when a peer stops without a closed connection.

The Jobs of one copy must have the same version.
If the peer of a Job sends no heartbeats, that Job fails.
Its message contains `names no heartbeat interval, so it has another version`.
Upgrade the operator on the side with the older version, and create the Migrations of the copy again.

### The sender refuses the source

A sender is `Failed` with the reason `ProxyJobFailed`.
The message and `status.proxy.lastError` contain the last log line of the send Job, and that line contains `send:`.
The sender verifies the source before it connects, so no file goes to the target.

```sh
kubectl logs job/<name>-proxy-send --tail=5
```

Find the message in this list:

- `cluster state "<state>" is not accepted`
    - Cause: the source database did not stop cleanly, or it runs.
      The sender reads the cluster state from `global/pg_control`.
      It accepts only `shut down` and `shut down in recovery`.
    - Fix: start the source database, and then stop it with a clean stop.
- `global/pg_control:` and an error
    - Cause: the sender cannot read the control file.
      `volumes.pgdata.directory` is not the data directory, or the file is damaged.
      The sender reads the control file of PostgreSQL 13 to 18, from a 64-bit build with little-endian byte order.
    - Fix: set `volumes.pgdata.directory` to the data directory, relative to the root of the volume.
- `the data directory:` or `the WAL directory:` and an error
    - Cause: `directory` of that volume does not exist in the volume, or it is not a directory.
      The sender does not accept a symbolic link there.
    - Fix: set `directory` to the path of that directory, relative to the root of the volume.
- `pg_wal in the data directory is a symbolic link: name the WAL volume`
    - Cause: the source has its WAL in a WAL volume, and the Migration has no `volumes.pgwal`.
    - Fix: set `volumes.pgwal` to the claim and the directory of the WAL.
- `the data directory has no pg_wal directory`
    - Cause: the Migration has no `volumes.pgwal`, and the data directory has no entry `pg_wal`.
    - Fix: verify `volumes.pgdata.directory`.
      If the WAL is in a different volume, set `volumes.pgwal`.
- `pg_wal in the data directory is a directory, but a WAL volume is named: the WAL is in one place only`
    - Cause: the Migration has `volumes.pgwal`, but the WAL of the source is in `pg_wal` in the data directory.
    - Fix: do not set `volumes.pgwal`.
- `the WAL directory holds no segment <file>: the REDO segment of the latest checkpoint is missing`
    - Cause: the files of the copy do not contain the REDO segment.
      The REDO segment is the WAL segment file that contains the REDO location of the latest checkpoint.
      PostgreSQL reads the WAL from that location when it starts.
      `volumes.pgwal` names a different directory, or a `manual.exclude` pattern excludes the file, or the file is not on the volume.
      A file with the same segment number on an earlier timeline is not sufficient.
    - Fix: verify `volumes.pgwal.directory`, and delete the `pgwal:` pattern that excludes the file.
      If the file is not on the volume, PostgreSQL cannot start on a copy of this source.
- `the WAL directory holds no segment <file>: the segment of the minimum recovery point is missing`
    - Cause: the cluster state is `shut down in recovery`, and the files of the copy do not contain the segment of the minimum recovery point.
      A standby must replay the WAL to that point before it accepts connections.
    - Fix: use the fix for the REDO segment.
- `<file> in the WAL directory is not a regular file`
    - Cause: an entry has the name of a WAL segment file or of a `*.history` file.
      But the entry is a directory, a symbolic link or a special file.
    - Fix: examine that entry on the source volume.
      If the copy does not need it, add the pattern `pgwal:<file>` to `manual.exclude` and set `manual.walFiles: all`.
- `the data directory holds backup_label`
    - Cause: with a file `backup_label`, PostgreSQL starts at an older checkpoint than the latest checkpoint.
      The selection of `manual.walFiles: required` starts at the latest checkpoint.
    - Fix: set `manual.walFiles: all`.
- `is neither a directory nor a regular file` and `exclude it`
    - Cause: a directory of the copy contains a symbolic link or a special file.
      An example is a symbolic link for a tablespace in `pg_tblspc`.
    - Fix: add a `manual.exclude` pattern for the entry, relative to the directory.
      The copy does not contain a tablespace that is on a different volume.
- `held path pgdata:<path> is not a file of the copy`
    - Cause: a `manual.exclude` pattern excludes `global/pg_control` or `PG_VERSION`.
    - Fix: delete that pattern.

`manual` is immutable.
So after the fix, delete the sender Migration and create it again.
The receiver waits for the new sender.

### A writer refuses the target

A receiver is `Failed` with the reason `ProxyJobFailed`, and `status.proxy.lastError` contains a message with `write:`.
A writer verifies its volumes when the sender connects, and before it writes a file.
A writer that refuses its volumes sends the message to the receive Job, and writes no line to its own log.
The message is the last line of the log of the receive Job.

```sh
kubectl logs job/<name>-proxy-receive --tail=5
```

Before the message, that line shows the address of the writer: `<name>-proxy-write-<instance>.<namespace>.svc:7000`.
The address contains the name of the instance.

Find the message in this list:

- `the WAL directory of the target is not empty: the target has no record and must be pruned`
    - Cause: the WAL directory of this instance contains an entry.
      A WAL segment file or a `*.history` file from the time before the copy can change what PostgreSQL does when it starts.
    - Fix: empty the WAL directory of this instance.
- `<path> exists in <volume>: the target has no record and must be pruned`
    - Cause: a file of the copy exists on the target, or the directory `.pgcopydb-proxy` exists without a complete record.
    - Fix: empty the data directory and the WAL directory of this instance, and delete `.pgcopydb-proxy` in the root of the data volume.
- `the target holds the record of another copy and must be pruned`
    - Cause: the directory `.pgcopydb-proxy` in the root of the data volume contains the record of a different copy.
      A changed source and a copy of an earlier release candidate are examples.
    - Fix: empty the two directories of this instance, and delete `.pgcopydb-proxy`.
- `pg_wal in the data directory of the target is a directory, but a WAL volume is named`
    - Cause: the instance has `volumes.pgwal`, but `pg_wal` in its data directory is a directory.
    - Fix: if the instance has a WAL volume, replace the directory `pg_wal` with a symbolic link to the WAL directory.
      If it has no WAL volume, do not set `volumes.pgwal` for this instance.
- `pg_wal in the data directory of the target is a symbolic link: name the WAL volume of this instance`
    - Cause: the instance has no `volumes.pgwal`, but `pg_wal` in its data directory is a symbolic link.
    - Fix: set `volumes.pgwal` of this instance to the claim and the directory that the symbolic link shows.

On the platform `percona-pg`, the empty Jobs of the receiver empty the target, and these messages show a volume that changed after that step.
On the platform `manual`, a writer deletes no file, so you empty the target with the procedure of your platform.
If the instance has a WAL volume, keep the symbolic link `pg_wal` in its data directory.
Then delete the receiver Migration and the sender Migration, and create them again.
See [Empty the target volumes](operations/proxy-migration-runbook.md#empty-the-target-volumes).

### A proxy Migration waits for an approval

The Migration has `platform: crunchy-pgo` or `platform: percona-pg`, and its phase stays `Validating`.
`Approved` is `False` with one of these reasons:

- `DowntimeApprovalRequired`
- `ReplicaLossApprovalRequired`
- `StopTargetApprovalRequired`
- `DataLossApprovalRequired`

This is not a failure.
The operator stops nothing and deletes nothing until you give the approval.
The message of the condition gives the field, the value and the effect.

```sh
kubectl get migration <name> -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}'
```

Set the field in `spec.proxy.approvals` to the value in the message.
The value is the `metadata.uid` of the cluster object in `spec.proxy.clusterRef`.
A value that is wrong has the same effect as no value.
If the message does not change after your patch, compare the value with the UID in the message.

`Approved` can also be `False` with the reason `SourceNotRunning` or `NoReplica`.
See [A proxy sender does not stop the source](#a-proxy-sender-does-not-stop-the-source).

### A proxy Migration waits for its cluster object

`status.proxy.step` is `validate`, and `Validated` is `False` with one of these reasons.
The operator examines the cause again after 10 seconds.

- `ClusterNotFound`: the object in `spec.proxy.clusterRef` does not exist in the namespace of the Migration.
  `clusterRef.name` is the name of the `PostgresCluster` or of the `PerconaPGCluster`.
  `clusterRef` is immutable, so delete the Migration and create it again for a different name.
- `PlatformNotInstalled`: the Kubernetes cluster does not have the CRD of the database operator.
  Make sure that you created the Migration in the Kubernetes cluster of that database.
- `ClaimedByOtherSession`: the cluster object has the annotation `pgcopydb-operator.io/proxy-claim` with a different session id.
  Let that session end.
  If no Migration of that session exists, delete the annotation.
- `SessionBusy`: a different Migration with the same role and the same session id uses the cluster object.
  The message gives its name.
  Only one Migration of a session uses a cluster object at a time.
  This Migration continues when that Migration fails, completes or is deleted.
- `ClusterNotInitialized`: the target has no system identifier in its status.
  The target must run one time before a copy.

If the manager cannot read the cluster object, the log of the manager shows a `forbidden` error.
See [The permissions of the platforms](operations/proxy-operator-runbook.md#the-permissions-of-the-platforms).

### A proxy platform refuses the cluster object

The Migration is `Failed`, and `Validated` is `False` with the same reason.
The operator did not stop or change the cluster.

- `PostgresVersionUnsupported`: `spec.postgresVersion` of the cluster object is not 17.
- `StandbyClusterUnsupported`: the cluster object has `spec.standby.enabled`.
- `VolumesUnsupported`: the message names the instance and the claim.
  An instance has no WAL volume, or it has a tablespace volume.
  A claim can also be absent, not `Bound`, or without the labels of its instance.
- `InstanceNotFound`: the cluster object controls no instance StatefulSet.
- `UpstreamNotOwned`: the `PerconaPGCluster` does not control the `PostgresCluster` of the same name in the group `upstream.pgv2.percona.com`.
- `InvalidSpec` with `is longer than 63 characters`: use a shorter name for the Migration.
- `SessionAlreadyCompleted`: the cluster object has the annotation `pgcopydb-operator.io/proxy-completed` with the session id of this Migration.
  A copy of this session completed on the cluster.
  For a new copy, create new key material with a new session id.
- `ClusterReplaced`: the cluster object has a different UID than at the start of the run.
  The approvals were for the old object.
  This reason can occur in each step, and the operator then releases nothing.

Fix the cause, delete the Migration, and create it again.
After the first stop or change, the reasons of the first five items do not end a run.
`SessionAlreadyCompleted` ends a run only in the step `validate`.
In a later step up to `copy`, the Migration waits with that reason: a different Migration of the session completed the copy.
Delete the Migration that waits.
The step then waits with that reason.

### A proxy sender does not stop the source

The sender has `platform: crunchy-pgo`.
Its step is `approve-downtime`, `stop-source` or `copy`, and the condition of the step is `False`.

With `sourceInstance: primary`, `SourceStopped` gives these reasons:

- `SourcePaused`: the `PostgresCluster` has `spec.paused: true`, and a paused Crunchy PGO does not stop the cluster.
  Set `spec.paused` to `false`.
- `StoppingSource`: the message names each cause.
  A cause can be an empty `status.startupInstance`, a StatefulSet that is not at zero replicas, or a pod that exists.
  If the message does not change, read the log of Crunchy PGO.

With `sourceInstance: replica`, `Approved` or `SourceStopped` gives these reasons:

- `SourceNotRunning`: the `PostgresCluster` has `spec.shutdown: true`.
- `NoReplica`: the operator did not find one primary and one replica that streams.
  The operator asks only a pod that is ready.
- `SourceAlreadyPaused`: `spec.paused` is `true`, and the cluster does not have the claim of this session.
  The person who set the pause must set `spec.paused` to `false`.
- `FreezingSource`: Crunchy PGO did not report the pause.
  Make sure that the pod of Crunchy PGO runs.
- `WaitingForTransactions`: the primary has an open transaction or a prepared transaction that has a transaction id.
  End that transaction, and make sure that the source is read-only.
- `WaitingForReplay`: the operator waits for its second read of the primary, or the replica did not replay the flush position.
  If the transaction counter of the primary changes between the two reads, the operator starts the two reads again.
  A source that is not read-only can keep the run in this state.
- `StoppingReplica`: the pod of the replica is not gone.

`ExecUnavailable` in one of these conditions shows that the manager cannot run a command in a pod.
`StatementFailed` shows that an SQL statement failed in a database pod, or that the operator does not know the form of its answer.
The message gives the pod, the database, the statement and the error.
A cause can be a database that does not accept connections, or a name with a line break.
`InstanceNotFound` in the condition `CloneCompleted` shows that the operator did not find the stopped instance.
For a copy of the primary, `status.startupInstance` then names no StatefulSet of the cluster.
For a copy of a replica, no StatefulSet has the annotation `pgcopydb-operator.io/proxy-held` of the session.

A sender that is `Failed` with `cluster state` in its message is in [The sender refuses the source](#the-sender-refuses-the-source).
On this platform, the send Job of a copy of the primary accepts only `shut down`.
The send Job of a copy of a replica accepts only `shut down in recovery`.
[Crunchy PGO as the source](operations/proxy-crunchy-source.md#refusals-and-failures) and [A replica as the source](operations/proxy-replica-source.md#failure-and-deletion) give the recovery.

### A proxy receiver does not stop the target

The receiver has `platform: percona-pg`.
Its step is `stop-target` or `freeze-target`, and `TargetStopped` is `False` with one of these reasons:

- `SynchronousModeUnsupported`: the object `Endpoints/<cluster>-ha-sync` exists, so Patroni is in synchronous mode.
  The receiver does not copy into such a target.
- `TargetUnmanaged`: `spec.unmanaged` is `true`, and the database is not stopped.
  Set `spec.unmanaged` to `false`.
- `BackupRunning`: a `PerconaPGBackup` of the cluster has the state `Starting` or `Running`.
  Wait for that backup.
- `StoppingTarget`: the message lists what is not stopped.
  If the annotation `leader` stays on `Endpoints/<cluster>-ha` after the last pod is gone, the leader pod did not stop correctly.
  Read the log of that pod, and then delete the annotation.

    ```sh
    kubectl annotate endpoints <cluster>-ha leader-
    ```

- `FreezingTarget`: the Percona operator did not report the freeze.
  Make sure that the pod of the Percona operator runs.

[A Percona cluster as the target](operations/proxy-percona-target.md#the-wait-reasons) gives more details.

### An empty Job fails

A receiver with `platform: percona-pg` is `Failed` with the reason `ProxyJobFailed`.
The message names a Job `<name>-proxy-empty-<instance>` and contains `empty:`.
The command examines the volumes before it deletes the first file.
A message that ends with `nothing was deleted` shows that the volumes of this instance did not change.

- `points to "<path>", want "<path>"`, or `must be a symbolic link to`: `pg_wal` in the data directory is not a symbolic link to the WAL directory of the instance.
- `postmaster.pid exists`: a PostgreSQL process runs on the volume, or it did not stop cleanly.
- `the volume holds another database`: `global/pg_control` has a system identifier that is not the identifier of the target at the start of the Migration.
  A possible cause is a volume that got a different database after the start of the Migration.
- `is not a directory`: the data directory or the WAL directory is not in the volume.

The target stays stopped, and the Percona operator does not reconcile it.
Fix the cause on the volume.
Then delete the receiver Migration, and create a receiver Migration with a new name, the same `session.id` and the approvals.
An instance whose empty Job succeeded keeps the marker file `.pgcopydb-proxy-emptied`, so the new Job deletes nothing there.

### The target does not start after the copy

The receiver has `platform: percona-pg`, and its phase stays `Finalizing`.
`TargetStarted` is `False`, and the reason gives the cause.
The copy is complete and verified on the volumes of each instance.

- `IdentifierUnknown`, in the condition `CloneCompleted`: the receive Job succeeded, and the manager did not find the system identifier of the copy in its log.
  Make sure that the manager can read the log of the Job `<name>-proxy-receive`.
- `RemovingHelpers`: a pod has a volume of a target instance.
  The message names the pods.
  The operator deletes the writer Jobs and the empty Jobs of this Migration.
  A pod of a different Migration goes when you delete that Migration.
  The operator examines the pods in the step `remove-helpers`, and again in the steps `patroni-state` and `start-target`.
- `TargetNotStopped`: the target is not stopped and frozen, or `Endpoints/<cluster>-ha` has the annotation `leader`.
  The operator does not change the Patroni state of a cluster that can run.
  Make sure that no database pod exists, and then delete the annotation `leader`.
- `PatroniStateMissing`: the target has no system identifier in its status, or `Endpoints/<cluster>-ha-config` does not exist.
- `PatroniStateForeign`: one of the two Endpoints does not have the labels of the cluster.
  The operator does not change such an object.
- `SameSystemIdentifier`: the target had the system identifier of the source before the copy.
  The operator does not start this target.
  See [The target has the system identifier of the source](operations/proxy-crunchy-to-percona.md#the-target-has-the-system-identifier-of-the-source).
- `Unfreezing`: the Percona operator did not apply `spec.unmanaged: false`.
  Make sure that the pod of the Percona operator runs.
- `WaitingForLeader`: the cluster does not have one leader.
  The message gives one of these causes:
    - A pod of an instance is not ready.
    - The cluster does not have the state `ready`.
    - A pod does not answer SQL.
    - The number of instances that are not in recovery is not one.

  Read the log of the container `database` of a pod that the message names.

    ```sh
    kubectl logs <instance>-0 -c database
    ```

- `WaitingForReplicas`: the leader has fewer streaming replicas than the other instances.
- `IdentifierMismatch`: an instance reports a system identifier that is not the identifier of the copy.
  Do not use the target until you know the cause.

A wait has no time limit.
If you delete the receiver in these steps, the operator does not start the target, and you finish the start by hand.

### The steps after the copy wait

The target runs with the copied data, and `PostCopyDone` is `False`.

- `RepoHostNotReady`: the target has no repository host pod that runs.
- `UpgradingStanza`: `pgbackrest stanza-upgrade` or `pgbackrest check` failed, and the message contains the output.
  The operator runs the two commands again after 10 seconds.
  Until they succeed, the archive of the target does not operate.
- `WaitingForStatus`: the Percona operator did not write `status.usersRevision` or `status.databaseInitSQL` again.
  A possible cause is a database in `spec.users[].databases` of the target manifest that the copied data does not have.
  Read the events of the `PostgresCluster` object in the group `upstream.pgv2.percona.com`.
- `BackupRunning`: the full backup is not done.
- `FullBackupFailed`: the message gives one of these causes:
    - The `PerconaPGBackup` `<name>-proxy-full` failed.
      Read the log of the backup Job, and then delete the object.
      The operator creates it again.
    - An object with that name is the backup of a different cluster.
      Delete that object.
    - An object with that name does not have the label `pgcopydb-operator.io/proxy-session` with the session id of this Migration.
      It is the backup of an earlier copy, and it does not contain the copied data.
      Delete that object.
      The operator creates it again.
    - The target manifest names no repository in `spec.backups.pgbackrest.repos`.
- `ExecUnavailable`: the manager cannot run a command in a pod.

### A Migration of a proxy platform stays when you delete it

A sender or a receiver with `platform: crunchy-pgo` or `platform: percona-pg` has the finalizer `pgcopydb-operator.io/proxy-release`.
The operator deletes this finalizer after these steps:

1. It deletes the Jobs and the Services of the Migration.
2. It waits until no helper pod of the Migration exists.
3. It deletes the claim annotation from the cluster object.

Find the step that does not end:

- A helper pod that does not end.
  The log of the manager has the line `proxy release waits for the helper pods`, with the names of the pods.
- Proxy mode is disabled in the install.
  A manager without `proxy.enabled` does not release the cluster object.
  Enable `proxy.enabled` again.
- The manager cannot patch the cluster object.
  The log of the manager shows the error.

If the cluster object or the CRD of the database operator does not exist, the operator deletes the finalizer without a release.
