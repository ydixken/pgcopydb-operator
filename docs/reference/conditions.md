# Conditions and reasons

This page lists the condition types and reason strings that the controller writes to `status.conditions`.
They are API contract: stable identifiers that `kubectl wait`, GitOps health assessments, and alerts can match on without reading messages.
Every condition is a `metav1.Condition` and carries `observedGeneration`, so a stale condition is detectable after a spec change.

`status.phase` summarizes conditions and worker progress for the printer column.
Its `Pending` value records the first observation of the controller, before conditions exist.
The API server does not initialize status when it creates the object.
Conditions stay authoritative for every outcome after that.

```sh
kubectl wait --for=condition=Complete migration/shop --timeout=1h
```

## Phases

`status.phase` is the printer column: one word for what the migration is doing now.
After the first `Pending` observation, it reflects conditions and what the worker is doing.
Automation should wait on conditions, not on phase strings.

| Phase | The operator is | Next |
|---|---|---|
| `Pending` | Persisted its first observation, before validation or provisioning | `Validating`, `Failed`, or `Suspended` |
| `Validating` | Materializing the spec and running the preflight Job | `Cloning`, `Completed` (a passed dry run), or `Failed` |
| `Cloning` | Running the worker: schema, then table data | `Finalizing`, `Streaming`, `Completed`, or `Failed` |
| `Finalizing` | Past the data copy, finishing indexes, constraints and vacuum. On a clone with `clone.ownerAfterRestore`, also running the handover of the restored objects after the worker exits | `Streaming`, `Verifying`, `Completed`, or `Failed` |
| `Streaming` | Applying changes from the replication slot (live migrations) | `CutoverPending`, or `Failed` |
| `CutoverPending` | Caught up and waiting for approval (`cutover.mode: Manual`) | `CuttingOver` |
| `CuttingOver` | Setting the end position, draining, proving the drain | `Verifying`, `Completed`, or `Failed` |
| `Verifying` | Running each requested `pgcopydb compare` | `Completed` |
| `Completed` | Finished, or a `spec.dryRun` preflight passed (terminal) | |
| `Failed` | Finished badly (terminal) | |
| `Suspended` | Holding, because `spec.suspend` is true | whatever it was doing |

No phase stands for the [retry gate](../operations/lifecycle.md#the-retry-gate).
A held retry keeps the phase that the failed attempt left, and `RetryHeld` reports the hold.
The one exception is a resumed Migration.
While the gate holds its next attempt, the phase moves from `Suspended` to the phase where that attempt resumes.
Thus the phase no longer reads as suspended.

A Migration with `spec.clone.mode: proxy` uses four of these phases.
It is `Validating` until its Jobs and Services exist, and it is `Cloning` while its Job runs.
Then it is `Completed` or `Failed`.
A relay Migration stays in `Cloning` until you delete it.
A sender or a receiver on the platform `crunchy-pgo` or `percona-pg` also uses `Finalizing`.
[The steps of the proxy platforms](#the-steps-of-the-proxy-platforms) gives the phase of each step.

### Inside `Cloning` and `Finalizing`

pgcopydb does not run its steps in sequence.
When the schema is in place, it starts the table copy, index builds, constraint creation, large-object copy and vacuum **all at once**.
The exception is `clone.deferIndexes`, which holds the index builds, constraints and vacuum until every table copy finishes.
pgcopydb then prints nothing until they finish, so the operator reports the copy and its tail as separate phases.

| Sub-state | Phase | What is running | How it looks |
|---|---|---|---|
| Catalog and schema | `Cloning` | Source catalog queries, `pg_dump`, pre-data `pg_restore` | Seconds. The target barely grows |
| Table data | `Cloning` | `tableJobs` COPY workers, plus, without `clone.deferIndexes`, index, constraint and vacuum workers on whatever has already finished | The bulk of the run. The target grows steadily |
| The tail | `Finalizing` | Index builds, constraints, and vacuum on the tables that finished last, or on every table with `clone.deferIndexes` | **The target stops growing** while work continues, unless `clone.deferIndexes` moved every index build here |
| Post-data | `Finalizing` | Post-data `pg_restore`: foreign keys and the rest | Seconds |

A table's vacuum cannot start until that table's own copy finishes, and the largest table finishes last.
Without `clone.deferIndexes`, a clone therefore routinely ends with one `VACUUM ANALYZE` still running while every other worker is idle.
With it, no vacuum starts before every table copy finishes.
The vacuum of each table follows the index builds and constraints of that table.
Post-data creates the foreign keys, and the `ForeignKeysViolated` condition reports the ones that rows of the target violate.
[The VACUUM tail](../operations/performance.md#the-vacuum-tail) has the measurement.

> [!important]
> During `Finalizing`, the target database stops growing, unless `clone.deferIndexes` moved every index build there.
> Thus anything that comes from its size can read as finished while real work continues.
> This is why `PgcopydbMigrationCloneStalled` matches `Cloning` alone: a long tail is not a stall.
> [Performance tuning](../operations/performance.md) explains how to trade the vacuum for that time.

The phase comes from a `pg_stat_activity` query on the target that touches no pgcopydb catalog.
If a client reads that catalog while the copy writes it, the workers die.
The query counts copy workers, other active pgcopydb backends, and index or vacuum workers separately.
Zero on both counts is the unknown answer, not the tail, so the phase stays where the last answered sample left it.

## Condition types

We named each type for what `True` means.
Fifteen are normal-true: True is the desired state.
Six are abnormal-true: True reports a problem.
`Failed` means the migration ended in failure.
`CommitsBlocked`, `RetryHeld`, and `CutoverStalled` report a wait that clears once its cause is gone.
`ForeignKeysViolated` and `ForeignKeysUnvalidated` report a target that stays as it is until you act on it.

| Type | Polarity | True means |
|---|---|---|
| `Validated` | normal-true | The spec materializes cleanly and the preflight passed. |
| `CloneCompleted` | normal-true | The base copy finished. |
| `Streaming` | normal-true | Logical replication is applying changes (live migrations only). |
| `CaughtUp` | normal-true | Two consecutive samples measured the replication lag at or below `spec.follow.maxCatchupLag`. |
| `CutoverCompleted` | normal-true | The drain is proven: a clean data compare, or origin progress exactly at the cutover LSN. With one WAL stream, the two coincide only on rare cutovers. With `spec.follow.walWorkers` above 1, every worker origin must be on the cutover LSN, which is usual after a clean finish. With `clone.ownerAfterRestore` set, the handover finished first. |
| `CutoverStalled` | abnormal-true | pgcopydb reached endpos, but the follow worker did not exit within 15 minutes. |
| `OwnershipApplied` | normal-true | The restored objects belong to `clone.ownerAfterRestore`. The condition is present only when the spec sets that field. |
| `Verified` | normal-true | Every requested `pgcopydb compare` found source and target matching. |
| `PeersConnected` | normal-true | The relay pairs the sender and the receiver of a proxy session. The condition is present only on a Migration with `spec.proxy.role: relay`. |
| `Approved` | normal-true | A human gave every approval that the current step of a proxy Migration needs. Proxy platforms `crunchy-pgo` and `percona-pg` only. |
| `SourceStopped` | normal-true | The source instance that a proxy sender copies is stopped, and its volumes are free. Platform `crunchy-pgo` only. |
| `TargetStopped` | normal-true | The target of a proxy receiver is stopped, and its operator does not reconcile it. Platform `percona-pg` only. |
| `TargetEmptied` | normal-true | The data and WAL volumes of every target instance are empty. Platform `percona-pg` only. |
| `TargetStarted` | normal-true | The target runs with the copied data: one leader, and every other instance streams. Platform `percona-pg` only. |
| `PostCopyDone` | normal-true | The steps after the copy are done: the backup stanza, the roles and passwords of the target manifest, and the full backup. Platform `percona-pg` only. |
| `Complete` | normal-true | The migration finished. Terminal and absorbing. |
| `Failed` | abnormal-true | The migration failed for good. Terminal and absorbing. |
| `CommitsBlocked` | abnormal-true | Two progress samples in a row found a target session of the migration role whose commit waits for a synchronous standby. That wait is 30 seconds or more. The condition is present from the first sample on. |
| `RetryHeld` | abnormal-true | The [retry gate](../operations/lifecycle.md#the-retry-gate) holds the next attempt. The condition is present from the first retry or resume on. |
| `ForeignKeysViolated` | abnormal-true | Rows of the target violate a foreign key of the source. pgcopydb created that foreign key `NOT VALID`, and the run can still succeed. Or PostgreSQL refused `NOT VALID` for it, and then the attempt fails with `ForeignKeyNotCreated`. True stays, because a later attempt reports nothing about a foreign key that is already on the target. |
| `ForeignKeysUnvalidated` | abnormal-true | `spec.clone.skip: [foreignKeyValidation]` asked for the foreign keys without the validation scan, and an attempt reported what it left. True stays, because no attempt runs that scan later, so none can clear it. The condition is absent on a Migration without the entry, and that absence reads as "not requested". Thus a dashboard shows this tile for the Migrations that asked for the mode, and for no others. |
| `ForeignKeysReady` | normal-true | The [foreign key step](../operations/foreign-keys.md) finished, and every foreign key is valid on the target, or `spec.foreignKeys.acceptNotValid` accepts the rest. The cutover waits for it. The condition is present only with `spec.foreignKeys.mode: Operator`.

## Reasons

This table lists every reason that the controller sets, spelled exactly as it appears on the wire.

| Condition | Status | Reason | Appears when |
|---|---|---|---|
| `Validated` | `True` | `SpecValid` | The connections and clone options materialize cleanly and the preflight passed. The controller refreshes it on every reconcile of an active Migration. |
| `Validated` | `Unknown` | `PreflightRunning` | The preflight Job is running. When its pod cannot start, the message carries the kubelet reason verbatim (misnamed Secret, unschedulable). |
| `Validated` | `False` | `InvalidSpec` | The controller cannot render the spec into a worker Job. The Migration fails terminally with the same reason. |
| `Validated` | `False` | `PreflightFailed` | A preflight test failed. The failed test can be connectivity, a PgBouncer in the source or target connection, the `synchronousCommit` test, or selected extension availability or ownership. It can also be a target clone privilege, a source table that row-level security would filter, or an all-databases superuser or database-listing probe. Or it can be a follow prerequisite, including unlogged tables in scope. The message names the failed test and the recovery action. A `superuserSecretRef` hint applies only to grant remediation. When the preflight log stays unreadable for two minutes after the Job fails, the message carries the read error and the Job name instead. Terminal. |
| `Validated` | `False` | `UnsupportedMode` | The Migration has `spec.clone.mode: proxy`, and proxy mode is disabled in this install. The operator creates nothing and does not set `Failed`, because a different install of the operator can own the copy. See [Proxy mode](../configuration.md#proxy-mode). |
| `Validated` | `False` | `PlatformUnsupported` | A proxy Migration names a `spec.proxy.platform` that the operator cannot run for the role. `manual` runs for a sender and for a receiver, `crunchy-pgo` runs only for a sender, and `percona-pg` runs only for a receiver. The result is terminal. |
| `Validated` | `False` | `TakeoverUnsupported` | A proxy Migration sets `spec.proxy.link.takeover`, and the operator cannot do the takeover of an address. Use `spec.proxy.link.service`. The result is terminal. |
| `Validated` | `False` | `ProxyImageUnset` | Proxy mode is enabled, but the install names no image for the helper Jobs (`PGCOPYDB_PROXY_IMAGE` on the manager). The operator creates nothing and does not set `Failed`. |
| `Validated` | `False` | `RelayNamespaceMismatch` | A relay Migration is not in the namespace of the operator. The relay reads the session Secret only there. The operator registers nothing and does not set `Failed`. |
| `Validated` | `False` | `RelayNotConfigured` | A relay Migration is in an install that has no relay (`PGCOPYDB_RELAY_URL` on the manager). The operator does not set `Failed`. |
| `PeersConnected` | `True` | `Paired` | The relay pairs the sender and the receiver. The message counts the paired channels. |
| `PeersConnected` | `False` | `NotPaired` | The relay has the session, and it waits for the sender, the receiver or both. |
| `PeersConnected` | `Unknown` | `RelayUnreachable` | The relay did not answer, or it refused the session. The message and `status.proxy.lastError` contain the error. The operator asks again on the next pass. |
| `CloneCompleted` | `False` | `CloneRunning` | A worker attempt is running the base copy. |
| `CloneCompleted` | `False` | `CopyingData` | The probe saw copy, index or vacuum workers of this attempt connected to the target. This reason replaces `CloneRunning` for the rest of the attempt. The phase cannot reach `Finalizing` before the controller sets this reason. |
| `CloneCompleted` | `False` | `CloneMarkerSeen` | Live migration: pgcopydb logged that the base copy finished, but a fresh database sample is not yet available. The reason remains until a sample shows that the copy finished. |
| `CloneCompleted` | `False` | `CloneFailed` | The final attempt failed. The message carries the Job failure and the last pgcopydb error line. |
| `CloneCompleted` | `False` | `SnapshotLost` | Live migration with `spec.clone.dropIfExists`: pgcopydb refused to resume the copy without the replication slot's snapshot. With `spec.follow.holdSnapshot`, the snapshot holder ended before the base copy ended. Thus the next attempt starts from the beginning. The message carries the cause. The next attempt's `CloneRunning` replaces it. |
| `CloneCompleted` | `False` | `TablesEmptyOnTarget` | Live migration: the worker logged that the base copy finished. But the pass's own sample found tables that hold rows on the source and none on the target. A `--resume` after killed attempts can produce this. The message names them. A table that `clone.filters.excludeTableData` names exactly, or a `SchemaOnly` table, does not count. The controller does not trust the marker, and it reports the stream but does not drive it. The reason stands until a sample finds a row in each of these tables. |
| `CloneCompleted` | `False` | `CloneIncomplete` | Clone-only migration: the worker exited 0, but pgcopydb's own catalog counts tables that are not done. A Job that mounts the same work dir reads that catalog after the worker is gone. The Migration fails with the same reason. |
| `CloneCompleted` | `True` | `CloneSucceeded` | Clone-only migration: the worker Job finished, and pgcopydb's catalog, where it could be read, counted every table done. |
| `CloneCompleted` | `True` | `BaseCopyDone` | Live migration: the worker logged that the base copy finished. The pass's own sample found no table that holds rows on the source and none on the target. The tables that `TablesEmptyOnTarget` does not count do not count here either. Change replay also took control. |
| `Streaming` | `True` | `Replaying` | The worker's apply process is replaying changes to the target. |
| `Streaming` | `False` | `FollowDone` | pgcopydb reached endpos and is completing post-drain work, including sequence synchronization. |
| `CaughtUp` | `True` | `LagBelowThreshold` | Two consecutive samples measured the replication lag at or below `spec.follow.maxCatchupLag`. |
| `CaughtUp` | `False` | `Lagging` | Lag is above the threshold, or no replication sample is available yet. With `spec.follow.walWorkers` above 1, the lag is the lag of the slowest WAL worker slot. A sample that does not measure the replay position of each slot also sets this reason. |
| `CaughtUp` | `False` | `ConfirmingCatchUp` | One sample measured the lag at or below `spec.follow.maxCatchupLag`, and the operator needs a second consecutive one before it sets `CaughtUp` True. A single sample can land while the worker still acknowledges its raw receive position. At that point, the lag reads near zero, whatever the apply backlog is. A sample above the threshold returns the condition to `Lagging`, and the count restarts. |
| `CaughtUp` | `False` | `WorkerSlotMissing` | `spec.follow.walWorkers` is above 1, the base copy finished, and the source has the replication slots of some WAL workers, but not of all of them. The message names the missing slots. When the source has none of the WAL worker slots, the operator gets no sample, and `CaughtUp` keeps its value. The operator does not start the cutover. When a sample finds all the slots again, the count of consecutive samples restarts. |
| `CutoverCompleted` | `Unknown` | `RehearsalPodRemains` | The worker drained, and the drain verify waits until the pod of a canceled verification rehearsal ends. The message names the pod and its node. The controller deletes the condition after the pod ends, and the result of the verify then sets it. |
| `CutoverCompleted` | `True` | `DrainVerified` | The verify Job proved the drain: the target's origin progress sits exactly on the cutover LSN, or `pgcopydb compare data` found every migrated table matching. For any other reading, the verify decides by content. With one WAL stream, nearly every cutover takes this path, because publication-filtered WAL and unapplied commits measure alike. With `spec.follow.walWorkers` above 1, the origin of each WAL worker must sit on the cutover LSN. Each worker moves its origin there when it finishes cleanly, so a clean cutover passes without the compare. In other cases, the verify runs `pgcopydb compare data`. The worker applies changes and syncs sequences. |
| `CutoverCompleted` | `False` | `DrainIncomplete` | Drain verification did not show the target holding every change: `pgcopydb compare data` found a difference or gave no verdict. A WAL worker without its replication origin on the target also fails the verify Job. The Migration fails with the same reason. |
| `CutoverStalled` | `True` | `FollowWorkerNotExited` | pgcopydb logged that follow reached endpos, but the worker stayed active for 15 minutes. See [CutoverStalled is True](../troubleshooting.md#cutoverstalled-is-true). |
| `CutoverStalled` | `False` | `FollowWorkerExited` | A stalled follow worker exited. The drain verification now verifies the replicated data. |
| `CutoverStalled` | `False` | `FollowWorkerRestarted` | A new follow worker attempt or pod replaced the worker that reached endpos. |
| `CutoverStalled` | `False` | `FollowWorkerSuspended` | `spec.suspend` stopped the worker. |
| `OwnershipApplied` | `Unknown` | `OwnershipRunning` | The `<name>-reown` Job is running: after the worker exited on a clone, after the drain is proven on a live migration. No worker restarts while it exists. |
| `OwnershipApplied` | `Unknown` | `OwnershipSuspended` | `spec.suspend` deleted a running handover Job. The Job runs again on resume and runs the statements that remain. Each `ALTER` commits on its own. |
| `OwnershipApplied` | `True` | `OwnershipApplied` | Every schema, relation, routine and type the migration role owned in the target database now belongs to `clone.ownerAfterRestore`. |
| `OwnershipApplied` | `False` | `OwnershipFailed` | The handover Job failed after its retries, and the data is on the target. The Migration fails with the same reason. |
| `Verified` | `Unknown` | `VerificationRunning` | A `pgcopydb compare` Job is running. |
| `Verified` | `True` | `ComparePassed` | Every requested compare found source and target matching. |
| `Verified` | `False` | `SchemaMismatch` | `pgcopydb compare schema` reported differences. |
| `Verified` | `False` | `DataMismatch` | `pgcopydb compare data` reported differences while the schema matched (or was not compared). |
| `Complete` | `True` | `MigrationSucceeded` | The migration finished. On live migrations, the controller sets it after cleanup and verification. |
| `Complete` | `True` | `DryRunSucceeded` | A `spec.dryRun` Migration's preflight passed. The controller created no worker Job, and no data moved. |
| `CommitsBlocked` | `True` | `SyncRepWait` | Two samples in a row found a target session of the migration role that waits for a synchronous standby to acknowledge its commit. That wait is 30 seconds or more. The message gives the waiting sessions, how many of them are pgcopydb's, and the oldest wait. It stands until a sample shows no such wait or the worker succeeds. A sample that cannot read the count leaves it `True`. |
| `CommitsBlocked` | `False` | `NoSyncRepWait` | A sample read the count and found no session whose wait is 30 seconds or more. One such sample clears `True`. |
| `CommitsBlocked` | `False` | `WorkerSucceeded` | The worker Job completed, so every commit that it sent returned. No sampler runs on the finish path, so this reason prevents a stale `True` on that path. |
| `CommitsBlocked` | `Unknown` | `SyncRepUnobserved` | A sample could not read the count: the exec or the count query failed, or no worker pod was running. It replaces `False`, never `True`. |
| `RetryHeld` | `True` | `GateProbing` | The first probe of a hold is pending or running, or it does not exist yet. Every retry passes through it. |
| `RetryHeld` | `True` | `WorkerPodRemains` | A pod of the previous attempt's worker, or of a verification rehearsal, has not ended. The message names the pod and its node. No probe runs meanwhile. |
| `RetryHeld` | `True` | `SessionsRemain` | The probe's census found sessions of the migration role left on the target. The message lists up to ten with pid, state, wait event, age, backend start, and name. The operator never ends them. |
| `RetryHeld` | `True` | `SyncCommitNotLocal` | With `spec.target.synchronousCommit: local`, the probe's target connection reports another `synchronous_commit`: a pooler or proxy dropped the startup option. |
| `RetryHeld` | `True` | `CommitBlocked` | The test commit waited for a synchronous standby until the probe cancelled it at 5 seconds. Or the test commit did not run, because a session, or an earlier probe, still waits for one. |
| `RetryHeld` | `True` | `ProbeFailed` | One of the probe tests gave no result. The cause can be a failed connection, an SQL error, a deadline, or a probe pod that cannot start. It can also be an unreadable log, or a log without the expected lines. The message carries the server's error. For a missing `TEMPORARY` grant, it also carries the `GRANT` that fixes it. |
| `RetryHeld` | `True` | `SnapshotHolderStarting` | With `spec.follow.holdSnapshot`, the attempt waits until its snapshot holder Job exports the copy snapshot, or until an earlier holder ends. When the holder pod cannot start, the message carries the kubelet reason. |
| `RetryHeld` | `True` | `SnapshotHolderFailed` | The snapshot holder Job ended before the worker started. No copy uses its snapshot yet. The message carries the last error. The operator deletes the Job after 30 seconds and starts a new holder. |
| `RetryHeld` | `True` | `StartOverApprovalRequired` | With `spec.clone.startOver: Manual`, the copy snapshot is lost, so the next attempt can only start the copy over. The message names that attempt. Set `spec.clone.startOverApprovedAttempt` to its number to approve the start-over, or delete the Migration to abort. |
| `RetryHeld` | `False` | `GatePassed` | The probe passed, and the next attempt's worker Job exists. |
| `RetryHeld` | `False` | `Suspended` | `spec.suspend` stopped the hold. The resume runs the gate again. |
| `RetryHeld` | `False` | `MigrationFailed` | The Migration failed instead of retrying. |
| `ForeignKeysViolated` | `True` | `TargetRowsViolate` | An attempt reported foreign keys that rows of the target violate. The message gives the counts, the report file on the work volume, and the fix for each outcome. `status.foreignKeysViolated` keeps the attempt that reported the counts. The reason stays. See [Foreign keys that the target violates](../operations/live-migration.md#foreign-keys-that-the-target-violates). |
| `ForeignKeysViolated` | `False` | `NoViolationReported` | The attempt's log holds no such summary. This reports the log, not the target: an attempt that finds such a foreign key already on the target logs nothing. |
| `ForeignKeysUnvalidated` | `True` | `ForeignKeyValidationSkipped` | An attempt created foreign keys without the validation scan. The message gives the counts, the report file on the work volume, and the statement that finishes each one. `status.foreignKeysUnvalidated` keeps the attempt that reported the counts. The reason stays. See [Unvalidated foreign keys on the target](../troubleshooting.md#unvalidated-foreign-keys-on-the-target). |
| `ForeignKeysUnvalidated` | `False` | `NoUnvalidatedReported` | The attempt's log holds no such summary, which pgcopydb writes whenever the mode left a foreign key `NOT VALID`, a resume included. This reports the log, not the catalog: read `pg_constraint` on the target to be sure. A runner without `--skip-fk-validation` never gets this far, because preflight refuses it. |
| `ForeignKeysReady` | `False` | `WaitingForBaseCopy` | The step starts after the base copy. The cutover waits. |
| `ForeignKeysReady` | `False` | `StepRunning` | The step runs as the Job `<name>-fkeys-<run>`. The cutover waits. |
| `ForeignKeysReady` | `False` | `RetryPending` | `spec.foreignKeys.retry` changed. The next run starts while the Migration streams. |
| `ForeignKeysReady` | `False` | `StepFailed` | The run wrote no summary, or the cutover canceled it. The message gives the cause. Change `spec.foreignKeys.retry` to run the step again. |
| `ForeignKeysReady` | `False` | `ForeignKeysNotValid` | Foreign keys stay `NOT VALID` or are not on the target. `status.foreignKeyStep.problems` names them. Fix the rows and change `spec.foreignKeys.retry`, or set `spec.foreignKeys.acceptNotValid`. |
| `ForeignKeysReady` | `True` | `AllValid` | Every foreign key that the step found is valid on the target. |
| `ForeignKeysReady` | `True` | `NotValidAccepted` | Some foreign keys are not valid, and `spec.foreignKeys.acceptNotValid` lets the cutover start. |
| `Failed` | `True` | `InvalidSpec` | Spec validation failed. A retry cannot help (source and target are immutable, except `target.synchronousCommit`). |
| `Failed` | `True` | `PreflightFailed` | The preflight failed before any data moved. |
| `Failed` | `True` | `BackoffLimitExceeded` | The Migration has no retry budget left: `backoffLimit` + 1 counted attempts. Attempts that the retry gate exempted (`status.exemptAttempts`) do not count. The message reads `retry budget exhausted after N attempts (M exempt)`, followed by the last failed attempt's error when the gate recorded one. |
| `Failed` | `True` | `PermissionDenied` | An attempt hit a permission error that retries cannot fix. The classification of the log tail is best-effort, and a miss keeps normal retries. The message carries the matched log line, and the remaining retry budget stays unspent. When the worker log is unreadable, the controller tries to read it again for two minutes after the Job fails. After that, the attempt retries unclassified, with the read error in its message. |
| `Failed` | `True` | `DiskFull` | An attempt filled the work volume. The controller classifies it like `PermissionDenied`, and the message carries the matched log line. A full target retries. |
| `Failed` | `True` | `SchemaDrift` | The apply hit a change that names a column that the target lacks (SQLSTATE 42703). This is usually because DDL ran on the source. The controller classifies it like `PermissionDenied`. The message carries the matched log line and the remedy. Other schema errors retry. |
| `Failed` | `True` | `SnapshotLost` | pgcopydb refused to resume a live migration's copy without the replication slot's snapshot, or the snapshot holder of `spec.follow.holdSnapshot` ended before the base copy ended. In both cases, `spec.clone.dropIfExists` is false. Thus the attempt cannot start from the beginning on a target that holds the objects of the earlier attempts. The message carries the refusal and the remedy. |
| `Failed` | `True` | `WorkDirLayoutRefused` | pgcopydb refused the work volume, because the volume records the other follow mode. The message carries the refusal and the remedy. `spec.follow` is immutable, so every attempt sends the same mode to the same volume, and the remaining retry budget stays unspent. |
| `Failed` | `True` | `ForeignKeyNotCreated` | Rows of the target violate a foreign key, and PostgreSQL refuses `NOT VALID` for it (a partitioned table before PostgreSQL 18). pgcopydb finished its work and then exited with an error. A retry alone changes nothing, because the source still holds the rows that violate the foreign key, so the remaining retry budget stays unspent. A start-over copies the same rows again. The message carries the report line and the remedy. See [Phase `Failed` with reason `ForeignKeyNotCreated`](../troubleshooting.md#phase-failed-with-reason-foreignkeynotcreated). |
| `Failed` | `True` | `CloneIncomplete` | A clone-only worker exited 0 while pgcopydb's catalog counted tables that were not done. Do not use the target as a complete copy. |
| `Failed` | `True` | `DrainIncomplete` | Cutover drain verification refuted completeness. |
| `Failed` | `True` | `OwnershipFailed` | The ownership handover failed. The data is on the target. |
| `Failed` | `True` | `PlatformUnsupported` | A proxy Migration names a platform that the operator cannot run. See the `Validated` reason. |
| `Failed` | `True` | `TakeoverUnsupported` | A proxy Migration sets `spec.proxy.link.takeover`. See the `Validated` reason. |
| `Failed` | `True` | `ProxyJobFailed` | The send Job, the receive Job, a writer Job or an empty Job of a proxy Migration failed. The message names the Job. For a writer Job, it contains the failure message of the Job. For each other Job, it contains the last log line, or the failure message of the Job if the manager cannot read the log. The operator does not start the Job again. On the platforms `crunchy-pgo` and `percona-pg`, the operator releases nothing: a stopped instance stays stopped. |
| `Failed` | `True` | `SessionAlreadyCompleted` | The cluster object has the annotation `pgcopydb-operator.io/proxy-completed` with the session id of this proxy Migration. A new copy needs a new session id. `Validated` is `False` with the same reason. |
| `Failed` | `True` | `ClusterReplaced` | The cluster object in `spec.proxy.clusterRef` has a different `metadata.uid` than at the start of the run. The approvals were for the old object. `Validated` is `False` with the same reason. |
| `Failed` | `True` | `PostgresVersionUnsupported`, `StandbyClusterUnsupported`, `VolumesUnsupported`, `InstanceNotFound`, `UpstreamNotOwned` | A proxy platform refused the cluster object before it stopped or changed anything. The message gives the cause. `Validated` is `False` with the same reason. See [The steps of the proxy platforms](#the-steps-of-the-proxy-platforms). |

Two of those terminal reasons need a recovery step rather than a new Migration.
On `DrainIncomplete`, do not switch applications to the target.
[Phase Failed with reason DrainIncomplete](../troubleshooting.md#phase-failed-with-reason-drainincomplete) covers what the verify Job logs say and how to recover.
The operator keeps the replication slot, so the data stays recoverable.
On `OwnershipFailed`, finish the handover by hand with the statements in the Job log.
Follow [Ownership handover failures](../troubleshooting.md#ownership-handover-failures).
On a live migration, the operator keeps the slot until you delete the Migration.
The condition message carries the Job's last lines: the missing role, or the exact `GRANT`.

A mismatch on `Verified` does not fail the Migration, because the transfer itself finished.
The controller sets `Complete` either way.
See [Verification](../operations/verification.md).

The `RetryHeld` reason names the first test that did not pass, in this order: census, `synchronous_commit`, test commit.
The message lists every test that did not pass.
A new probe every 30 seconds keeps the reason until its own result differs.

## The steps of the proxy platforms

A proxy sender on the platform `crunchy-pgo` and a proxy receiver on the platform `percona-pg` do their work in steps.
`status.proxy.step` names the step that the run is in.
Each step reports a wait in one condition: the condition is `False`, and its reason and message give the cause.
The run continues when the cause is gone.
After the first stop or change, only two events end a run: a helper Job that failed, and a cluster object that was replaced.

The steps of a sender, in sequence:

| Step | Phase | Condition | `True` reason |
|---|---|---|---|
| `validate` | `Validating` | `Validated` | `SpecValid` |
| `approve-downtime` | `Validating` | `Approved` | `Approved` |
| `stop-source` | `Validating` | `SourceStopped` | `Stopped` |
| `copy` | `Cloning` | `CloneCompleted` | `CloneSucceeded` |
| `release-source` | `Finalizing` | `Complete` | none |
| `completed` | `Completed` | `Complete` | `MigrationSucceeded` |

The steps of a receiver, in sequence:

| Step | Phase | Condition | `True` reason |
|---|---|---|---|
| `validate` | `Validating` | `Validated` | `SpecValid` |
| `approve-stop-target` | `Validating` | `Approved` | `Approved` |
| `stop-target` | `Validating` | `TargetStopped` | none |
| `freeze-target` | `Validating` | `TargetStopped` | `StoppedAndFrozen` |
| `approve-data-loss` | `Validating` | `Approved` | `Approved` |
| `empty-target` | `Validating` | `TargetEmptied` | `Emptied` |
| `copy` | `Cloning` | `CloneCompleted` | `CloneSucceeded` |
| `remove-helpers` | `Finalizing` | `TargetStarted` | none |
| `patroni-state` | `Finalizing` | `TargetStarted` | none |
| `start-target` | `Finalizing` | `TargetStarted` | none |
| `wait-healthy` | `Finalizing` | `TargetStarted` | `Healthy` |
| `upgrade-stanza` | `Finalizing` | `PostCopyDone` | none |
| `reset-status` | `Finalizing` | `PostCopyDone` | none |
| `wait-status` | `Finalizing` | `PostCopyDone` | none |
| `full-backup` | `Finalizing` | `PostCopyDone` | `PostCopyDone` |
| `release-target` | `Finalizing` | `Complete` | none |
| `completed` | `Completed` | `Complete` | `MigrationSucceeded` |

The operator skips the work of `full-backup` when `spec.proxy.postCopy.fullBackup` is not set.
While the send Job or the receive Job runs, `status.proxy.step` stays `copy`.
The message of `CloneCompleted` then gives the step of the helper, for example `verify`.
The steps `release-source` and `release-target` delete the claim annotation from the cluster object.
In these two steps, `Complete` is `False` with the reason of the wait until the release is done.
On the platform `manual`, `status.proxy.step` is the step of the helper, and the run has none of these steps.

Each pass of the operator does one step.
The operator writes the name of a step to the status before it does the first change of that step.
A run does not go back to an earlier step.

### The approvals

An approval is a value in `spec.proxy.approvals`.
The operator accepts it only when the value is the `metadata.uid` of the cluster object in `spec.proxy.clusterRef`.
A value that is absent and a value that is wrong have the same result: the run waits.
While the run waits, the operator stops nothing, empties nothing and changes no object of the database operator.
`status.proxy.gates` lists the open approvals of the current step, and the message of `Approved` gives the UID and the effect of each approval.
For each open approval, the message has one line of this form: `spec.proxy.approvals.<name> must be "<uid>": it allows <effect>`.
The operator examines an approval only in its step, and it does not examine the approval again in a later step.
While the run waits for an approval, the operator does not examine the Migration at intervals.
A change of the spec starts the next pass.

| Reason of `Approved=False` | Field | Step |
|---|---|---|
| `DowntimeApprovalRequired` | `approvals.downtime` | `approve-downtime` |
| `ReplicaLossApprovalRequired` | `approvals.replicaLoss` | `approve-downtime`, with `sourceInstance: replica` |
| `StopTargetApprovalRequired` | `approvals.stopTarget` | `approve-stop-target` |
| `DataLossApprovalRequired` | `approvals.dataLoss` | `approve-data-loss` |

### The wait reasons

These reasons are waits.
They do not end the run, and the operator examines the cause again after 10 seconds.
A wait has no time limit.

| Reason | Condition | The run waits because |
|---|---|---|
| `ClusterNotFound` | of the step | The cluster object in `spec.proxy.clusterRef` does not exist. |
| `PlatformNotInstalled` | of the step | The cluster does not have the API of the database operator. |
| `ClaimedByOtherSession` | of the step | The cluster object has the claim annotation of a different session. This applies to each step. |
| `SessionAlreadyCompleted` | of the step | A different Migration of the session completed the copy on the cluster object. This Migration stops nothing and copies nothing. Delete it. |
| `SessionBusy` | `Validated` | A different Migration with the same role and the same session id uses the cluster object. Only one Migration of a session uses a cluster object at a time. The run continues when that Migration fails, completes or is deleted. Of two Migrations that are in the step `validate`, the older one goes first. |
| `ClusterNotInitialized` | `Validated` | The target has no system identifier in its status. |
| `ExecUnavailable` | of the step | The step runs a command in a database pod, and the manager has no pod exec. |
| `StatementFailed` | of the step | An SQL statement failed in a database pod, or its answer has a form that the operator does not know. The message gives the pod, the database, the statement and the error. |
| `SourcePaused`, `StoppingSource` | `SourceStopped` | The source does not stop, or it is not fully stopped. |
| `SourceNotRunning`, `NoReplica` | `Approved`, `SourceStopped` | A copy from a replica needs a primary that runs and a replica that streams. |
| `SourceAlreadyPaused`, `FreezingSource` | `SourceStopped` | The operator of the source does not reconcile the cluster, or the freeze is not in effect. |
| `WaitingForTransactions`, `WaitingForReplay` | `SourceStopped` | The primary has an open transaction, or the replica did not replay the last commit. |
| `StoppingReplica` | `SourceStopped` | The pod of the replica is not gone. |
| `SynchronousModeUnsupported`, `TargetUnmanaged`, `BackupRunning` | `TargetStopped` | The target is in a state in which the stop does not work. |
| `TargetAlreadyStarted` | `TargetStopped` | The target has the claim of this session and is not stopped. A receiver of this session started it with the copied data, or a person started it. The operator does not stop it again. |
| `StoppingTarget`, `FreezingTarget` | `TargetStopped` | The target is not fully stopped, or the freeze is not in effect. |
| `Emptying` | `TargetEmptied` | The empty Jobs run. |
| `CloneRunning` | `CloneCompleted` | The send Job or the receive Job runs. The message gives the step of the helper. |
| `IdentifierUnknown` | `CloneCompleted` | The receive Job succeeded, and its log does not give the system identifier of the copy. |
| `RemovingHelpers` | `TargetStarted` | A pod has a volume of a target instance. The operator deletes only the helpers of this Migration. A pod of a different Migration goes when you delete that Migration. The operator examines the pods in the step `remove-helpers`, and again in the steps `patroni-state` and `start-target`. |
| `TargetNotStopped`, `PatroniStateMissing`, `PatroniStateForeign`, `SameSystemIdentifier` | `TargetStarted` | The operator cannot write the Patroni state for the copied data. |
| `Unfreezing`, `WaitingForLeader`, `WaitingForReplicas`, `IdentifierMismatch` | `TargetStarted` | The target is not healthy with the copied data. |
| `RepoHostNotReady`, `UpgradingStanza` | `PostCopyDone` | The backup stanza does not accept the copied cluster. |
| `WaitingForStatus` | `PostCopyDone` | The operator of the target did not apply the roles and the init SQL again. |
| `BackupRunning`, `FullBackupFailed` | `PostCopyDone` | The full backup runs, it failed, or the operator cannot create it. An object with its name from a different session is not the backup of this copy. |

`InstanceNotFound` in the condition `CloneCompleted` is a wait of the sender.
The operator did not find the stopped instance, and it creates no send Job while this is the case.

### The reasons that end a run

These reasons end a run with `Failed=True`:

- `PlatformUnsupported`, `TakeoverUnsupported` and `InvalidSpec`: the spec cannot run.
  `InvalidSpec` also applies when the name of a helper Job or of the full backup is longer than 63 characters.
- `SessionAlreadyCompleted`: only in the step `validate`.
  In a later step up to `copy`, it is a wait.
- `PostgresVersionUnsupported`, `StandbyClusterUnsupported`, `VolumesUnsupported`, `InstanceNotFound` and `UpstreamNotOwned`: only in the steps `validate` and `approve-downtime`.
  The operator stopped and changed nothing at that time.
- `ClusterReplaced`: in each step after `validate`.
- `ProxyJobFailed`: in the steps `empty-target` and `copy`.

A reason that ends a run before its first stop is also a wait when it occurs later.
Then the condition of the step is `False` with that reason, and `Failed` is not set.
The operator releases nothing when a run ends.
[Physical copy](../operations/physical-copy.md#after-a-failure-and-after-a-deletion) gives the state after a failure and after a deletion.

## Event reasons

Events record each transition.
Reasons are stable.
Messages are not.
Terminal failures also emit a Warning event whose reason equals the `Failed` condition reason above.

| Reason | Type | Appears when |
|---|---|---|
| `AttemptStarted` | Normal | The controller created a worker attempt's Job. After a hold, the message says how long the retry gate held the attempt. For an exempt attempt, the message also says that the failed attempt did not count against `backoffLimit`. |
| `AttemptFailed` | Warning | An attempt failed. A retry waits for the retry gate, then resumes from the work-dir catalogs. If no retry budget remains, a retry follows only when the gate exempts the failed attempt. |
| `SnapshotLost` | Warning | pgcopydb refused to resume a live migration's copy, or the snapshot holder of `spec.follow.holdSnapshot` ended before the base copy ended. With `spec.clone.dropIfExists` (action `Retry`), a retry waits for the retry gate. Then it drops the slot and starts from the beginning with `--restart --drop-if-exists`, or with a new snapshot holder and `--drop-if-exists`. If no retry budget remains, a retry follows only when the gate exempts the failed attempt. Without `dropIfExists`, this is the terminal failure event (action `Fail`), and no attempt follows. |
| `TablesEmptyOnTarget` | Warning | The worker logged that the base copy finished, while a sample showed tables that hold rows on the source and none on the target. The message names them. The event occurs once per refusal. See the condition reason of the same name. |
| `CommitsBlocked` | Warning | `CommitsBlocked` turned `True` (action `Sample`): once on each entry into `True`, with the condition's message. |
| `CutoverStalled` | Warning | `CutoverStalled` turned `True` (action `ObserveFollow`): once on each entry into `True`. |
| `RetryHeld` | Warning | The retry gate holds the next attempt (action `Retry`): when a hold gets its first result, and whenever its reason changes. `GateProbing` emits none, because every retry passes through it. |
| `WorkerZombie` | Warning | The pgcopydb supervisor died, but a child process kept the worker pod alive (upstream pgcopydb 0.18 defect). The operator deleted the pod so that the normal retry could run. |
| `UnsupportedMode` | Warning | A Migration has `spec.clone.mode: proxy`, and proxy mode is disabled in this install. The action is `Validate`. The operator emits this event once for each refusal. |
| `ProxyImageUnset` | Warning | Proxy mode is enabled, but the install names no image for the helper Jobs. The action is `Validate`. The operator emits this event once for each refusal. |
| `RelayNamespaceMismatch` | Warning | A relay Migration is not in the namespace of the operator. The action is `Validate`. The operator emits this event once for each refusal. |
| `RelayNotConfigured` | Warning | A relay Migration is in an install that has no relay. The action is `Validate`. The operator emits this event once for each refusal. |
| `DowntimeApprovalRequired`, `ReplicaLossApprovalRequired`, `StopTargetApprovalRequired`, `DataLossApprovalRequired` | Warning | A proxy Migration waits for an approval. The action is `Approve`. The operator emits one event for each reason, with the message of the condition `Approved`. |
| `SourceWroteAfterStop` | Warning | A proxy sender copied a replica, and the primary of the source used transaction ids after the replica stopped. The action is `Release`. The message gives the number. The changes of those transactions are not in the copy. |
| `PreflightStarted` | Normal | The controller created the preflight Job. |
| `PreflightPassed` | Normal | Every preflight test passed. The message counts the tests and the applied grants. In a dry run, it counts the grants that would be applied, in place of the applied grants. |
| `PreflightRemediated` | Normal | The preflight applied missing grants through `superuserSecretRef`. There is one event per tier (clone, follow), and each message lists the exact statements of that tier. |
| `PreflightWarning` | Warning | A passing preflight logged findings that do not block. A finding can be a `superuserSecretRef` role without `rolsuper`, or a source `wal_sender_timeout` below 60s (or unreadable). A finding can also be a migration role without `TEMPORARY` on the target database (or unreadable). The test commit of the retry gate needs that grant. One event lists them all. |
| `PreflightWouldRemediate` | Normal | A dry run found grants that `superuserSecretRef` would apply, and applied none. There is one event per tier, and each message lists the statements of that tier. |
| `DryRunSucceeded` | Normal | A dry run's preflight passed. The Migration completed without a worker Job. |
| `CutoverStarted` | Normal | The controller set the cutover LSN. The stream is frozen and draining. |
| `CutoverRetry` | Warning | Setting the cutover LSN failed transiently. The controller tries again on the next pass. |
| `RehearsalPodRemains` | Warning | The drain verify waits for the pod of a canceled verification rehearsal (action `Cutover`): once when the wait starts, with the condition's message. |
| `CleanupStarted` | Normal | The controller created the cleanup Job (slot, publication, origin). |
| `CleanupFailed` | Warning | Cleanup exhausted its retries. The named slot may still hold WAL on the source, and it needs manual removal. With `spec.follow.walWorkers` above 1, the message also names each WAL worker slot. |
| `OwnershipStarted` | Normal | The controller created the `<name>-reown` handover Job. |
| `OwnershipApplied` | Normal | The handover finished. The restored objects belong to `clone.ownerAfterRestore`. |
| `Suspended` | Normal | `spec.suspend` deleted the worker, and a running handover Job with it. The work volume stays. When the worker still ran, a second event says that its attempt does not count against `backoffLimit`. |
| `SlotRetained` | Warning | A suspended live migration keeps its replication slot, which holds WAL on the source. |
| `SnapshotRetained` | Warning | A suspended live migration with `spec.follow.holdSnapshot` keeps its snapshot holder, so `VACUUM` on the source cannot delete the old row versions that the snapshot can still see. |
| `SnapshotHeld` | Normal | The snapshot holder exported the copy snapshot. The message names the holder Job, the snapshot, the node, and the first attempt that copies under it. |
| `SnapshotHolderLost` | Warning | The snapshot holder pod ended before the base copy ended. The running worker continues, but a suspend or a failed worker now starts the copy over. |
| `SnapshotReleased` | Normal | The base copy ended, and the operator stopped the snapshot holder. |
| `VerificationStarted` | Normal | The controller created a compare Job. |
| `Verified` | Normal | Compare found source and target matching. |
| `VerificationMismatch` | Warning | Compare reported differences. The details are in the compare Job logs. |
| `Completed` | Normal | The migration finished. |
