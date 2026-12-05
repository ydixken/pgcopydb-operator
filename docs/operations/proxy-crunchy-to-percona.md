# Proxy mode: from Crunchy PGO to Percona

A copy from a Crunchy PGO cluster gives a Percona cluster the data and the system identifier of the source.
The target `PerconaPGCluster` exists before the copy, and it keeps its name, its manifest and its volumes.
This page gives the work that the operator does on that target, and the checks that stay with you.

These pages give the other parts of the procedure:

- [Crunchy PGO as the source](proxy-crunchy-source.md)
- [A replica as the source](proxy-replica-source.md)
- [A Percona cluster as the target](proxy-percona-target.md)
- [The steps of the proxy platforms](../reference/conditions.md#the-steps-of-the-proxy-platforms)

> [!important]
> Proxy mode is experimental.
> The two platforms run only PostgreSQL 17.
> Each target instance must have a WAL volume, and the target must have a repository host for pgBackRest.
> The operator has no check that compares the two clusters before the downtime.
> Do the checks of [Before the downtime](#before-the-downtime) yourself.

## What the operator does on the target

The receiver Migration does these steps in sequence.
`status.proxy.step` gives the name of the step.

1. `approve-stop-target`, `stop-target`, `freeze-target`: it waits for `approvals.stopTarget`, then it stops the cluster, and then the Percona operator does not reconcile the cluster.
2. `approve-data-loss`: it waits for `approvals.dataLoss`.
3. `empty-target`: one Job for each instance deletes the old database from the data volume and from the WAL volume.
4. `copy`: the writers get the copy, and each writer verifies each chunk of it.
5. `remove-helpers`: it deletes the helper Jobs, and it waits until no helper pod has a target volume.
6. `patroni-state`: it writes the system identifier of the copy into the Patroni state of the target.
7. `start-target`, `wait-healthy`: it starts the cluster, and it waits for one leader and for replication to each other instance.
8. `upgrade-stanza`: it makes the pgBackRest stanza accept the new system identifier.
9. `reset-status`, `wait-status`: it makes the Percona operator apply the roles, the passwords and the init SQL of the target manifest again.
10. `full-backup`: with `postCopy.fullBackup`, it makes one full backup.
11. `release-target`: it deletes its claim annotation from the `PerconaPGCluster`.

Each instance gets the same files.
Thus no instance needs a base backup or a restore when the cluster starts.

## Before the downtime

The operator refuses a target that it cannot copy into, but it does not compare the source with the target.
Do these checks some days before the date.

1. Make sure that the two clusters have different system identifiers.
   Create the two Migrations without approvals.
   Then read the identifier that each Migration found, in the cluster of the source and in the cluster of the target:

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.proxy.facts.clusterSystemIdentifier}'
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.facts.clusterSystemIdentifier}'
    ```

    If the two values are equal, see [The target has the system identifier of the source](#the-target-has-the-system-identifier-of-the-source).

2. Make sure that the target image has each library that the source databases use.
   This applies to `shared_preload_libraries` and to each extension.
   A library that is not there does not stop the start: the first statement that uses it fails.

3. Enable, in the target manifest, each built-in extension of the Percona operator that a source database uses.
   The Percona operator can drop a built-in extension that its manifest does not enable.

4. Make sure that the two images have the same locales and the same collation versions.

5. Make sure that these parameters of the target are not lower than those of the source: `max_connections`, `max_worker_processes`, `max_wal_senders`, `max_prepared_transactions`, `max_locks_per_transaction`.
   PostgreSQL can refuse to start the copy with a lower value.

6. Put each setting of `postgresql.auto.conf` of the source that you need into the target manifest.
   The copy does not contain that file.

7. Make sure that each database in `spec.users[].databases` of the target manifest exists on the source.
   The Percona operator does not create it after the copy, and the step `wait-status` then waits.

8. Write down the passwords of the roles that only the source has.
   Those roles keep their passwords, and the Secrets of the source do not go to the target.

9. Disable each subscription of the source that must not start on the target.
   The copy contains the subscriptions, and it does not contain replication slots.

10. Suspend the GitOps tool for the two cluster objects.
    The operator changes `spec.pause` and `spec.unmanaged` of the `PerconaPGCluster`, and a tool that reverts them starts the target too early.

## The approvals of the receiver

Each approval is the `metadata.uid` of the `PerconaPGCluster`:

```sh
kubectl -n billing get perconapgcluster billing -o jsonpath='{.metadata.uid}'
```

- `approvals.stopTarget` permits the stop of the target.
  The operator sets `spec.pause` and `spec.unmanaged` to `true`.
- `approvals.dataLoss` permits the emptying step.
  The operator deletes the database of the target from each instance volume.
  It does not delete a backup: the backups of the old database stay in the repository.

While a value is absent or wrong, the condition `Approved` is `False`, and its message gives the UID and the effect.
Give `approvals.dataLoss` only when you do not need the data of the target.
After the emptying step, only a backup can bring that data back.

## What the emptying step keeps and deletes

The Job `<migration>-proxy-empty-<instance>` runs `manager proxy empty` with the two volumes of one instance.

It keeps these entries of the data directory, because Patroni and the Percona operator own them:

- `postgresql.conf`, `postgresql.base.conf`, `postgresql.auto.conf`, and each other file that matches `postgresql*.conf*`
- Each file that matches `pg_hba*` or `pg_ident*`
- `patroni.dynamic.json`, `postmaster.opts`, `standby.signal`
- The directory `log` and the file `current_logfiles`
- The symbolic link `pg_wal`

It keeps the WAL directory, with no content.
It does not change the other entries in the root of each volume, for example `lost+found` and the directories of pgBackRest.
The next list has the two exceptions.

It deletes these entries:

- Each other entry of the data directory
- Each entry of the WAL directory
- The file `latest_commit_timestamp.txt` in the root of the data volume
- The directory `.pgcopydb-proxy` of an earlier copy, in the root of each volume

The command examines the volumes before it deletes the first file.
It deletes nothing in these cases:

- `pg_wal` in the data directory is not a symbolic link to the WAL directory of the instance.
- The data directory contains `postmaster.pid`.
- `global/pg_control` exists, and its system identifier is not the identifier of the target at the start of the Migration.
  The message is `the volume holds another database`.

### The emptying step runs one time for each session

When the command is done, it writes the session id into the file `.pgcopydb-proxy-emptied` in the root of the data volume.
If that file contains its own session id, the command deletes nothing, and it prints `{"role":"empty","step":"skipped"}`.
Thus a copy that you resume keeps each file that the writers have.
A copy with a new session id empties the volumes again.

## What the sender does not copy

The send Job of a `crunchy-pgo` sender excludes these entries of the data directory of the source:

- Each entry that the emptying step keeps on the target, because a writer refuses a file that exists
- `postmaster.pid`, `recovery.signal`, `backup_label.old`
- `skip-wal-recovery`, because the restore command of the Percona image fails while this file exists
- The content of `pg_replslot`

The target thus keeps its own PostgreSQL configuration.
The parameters of the Crunchy PGO manifest do not go to the target.

## The Patroni state

Patroni keeps its state in annotations of the Endpoints `<cluster>-ha` and `<cluster>-ha-config`.
The annotation `initialize` of `<cluster>-ha-config` is the system identifier of the cluster.
Patroni stops with `system ID mismatch` when that value is different from the data directory.

In the step `patroni-state`, the operator does two things:

- It sets `initialize` to `status.proxy.systemIdentifier` of the receiver Migration.
- It deletes the annotation `optime` of `<cluster>-ha`.
  If that position is higher than the position of the copy, no member becomes the leader.

The operator changes no other annotation, and it deletes no object.
Each patch contains the resource version that the operator read, so a write of Patroni after that read makes the patch fail.

The step waits in these cases, with `TargetStarted` at `False`.
It writes nothing while it waits.

- `TargetNotStopped`: `spec.pause` or `spec.unmanaged` is not `true`, or a database pod exists, or `<cluster>-ha` has the annotation `leader`.
  The annotation `leader` stays when a pod was killed before Patroni released the leader key.
  Make sure that the pod is gone, and then delete the annotation.
- `PatroniStateMissing`: the cluster has no system identifier in its status, or `<cluster>-ha-config` does not exist.
- `PatroniStateForeign`: one of the two Endpoints does not have the labels of the cluster.
- `SameSystemIdentifier`: see the next section.

### The target has the system identifier of the source

This occurs when the target got a copy of the same source before, for example in a rehearsal.
The stanza of the target then matches the copied data.
pgBackRest can then give WAL files and timeline files of the earlier database to the new one.

The operator does not start such a target.
The copy is complete on the volumes, and the receiver waits with the reason `SameSystemIdentifier`.
You have two options:

- Use a target that has a different system identifier, and start a new copy with a new session id.
- Finish by hand: delete the stanza and create it again, set `initialize`, and start the cluster.

You can find this condition before the downtime, with check 1 of [Before the downtime](#before-the-downtime).

## After the start

### The stanza

The stanza of the target contains the system identifier of the old database.
Until the stanza accepts the new identifier, each archive push fails.
`pg_stat_archiver`, `pgbackrest info` and the conditions of the cluster do not show that failure.
For this reason, a `percona-pg` receiver requires `postCopy.recreateStanza`, and the step runs immediately after the target is healthy.

The operator runs these two commands in the container `pgbackrest` of the repository host:

```sh
pgbackrest --stanza=db stanza-upgrade
pgbackrest --stanza=db check
```

`stanza-upgrade` deletes nothing.
The backups of the old database stay in the repository, as backups of a prior database.
Only the result of `check` tells the operator that the archive works.

- `RepoHostNotReady`: the cluster has no repository host pod that runs.
- `UpgradingStanza`: one of the two commands failed, and the message contains its output.
  The operator runs the two commands again after 10 seconds.
- `ExecUnavailable`: the manager cannot run a command in a pod.

### The roles, the passwords and the init SQL

The Percona operator does not examine the database to find its work.
It compares hashes in the status of its `PostgresCluster` object, and the copy does not change those hashes.
After the copy, a role of the target manifest does not exist, or it has the password of the source.

In the step `reset-status`, the operator deletes `usersRevision` and `databaseInitSQL` from that status.
It also deletes the hashes of pgBouncer and of the exporter when they are there.
The Percona operator then does this work one time:

- It creates each role of `spec.users` that is not there.
- It sets the password of each of those roles to the password in the Secret of the target.
- It runs the init SQL of the target manifest.

The step `wait-status` waits, with the reason `WaitingForStatus`, until the Percona operator wrote the hashes again.
If it waits for more than some minutes, read the events of the `PostgresCluster` object in the group `upstream.pgv2.percona.com`.

### The full backup

The first backup after `stanza-upgrade` must be a full backup.
With `postCopy.fullBackup`, the operator creates the `PerconaPGBackup` `<migration>-proxy-full` with the first repository of the target manifest and the option `--type=full`.
The object has no owner, so it stays when you delete the Migration.

- `BackupRunning`: the backup is not done.
- `FullBackupFailed`: the backup failed.
  The target runs with the copied data.
  Read the log of the backup Job, and then delete the `PerconaPGBackup`.
  The operator creates it again.
  The same reason shows a `PerconaPGBackup` with that name from an earlier copy.
  Its label `pgcopydb-operator.io/proxy-session` does not have the session id of this Migration.
  Delete it, and the operator creates the backup of this copy.

The Percona operator writes `spec.backups.pgbackrest.manual` into the `PerconaPGCluster` when a backup starts.
A GitOps tool shows this as drift.

## Resume a copy that failed

A helper Job that failed ends the Migration, and the target stays stopped and frozen.
To resume the copy on the target side:

1. Delete the receiver Migration that failed.
   The target stays stopped, and its volumes keep their files.
2. Create a receiver Migration with a new name, the same `session.id` and the same approvals.

The empty Jobs of the new Migration delete nothing, and the writers continue with the chunks that they do not have.
[The sender](proxy-crunchy-source.md) has its own sequence for this.

You can resume a copy only until the step `copy` is done.
After that step, the sender is complete.
The steps after `copy` do not end the Migration on an error: they wait, and they continue when the cause is gone.

## Checks after the copy

1. Make sure that each instance has the system identifier of the source:

    ```sh
    kubectl -n billing get perconapgcluster billing -o jsonpath='{.status.patroni.status.systemIdentifier}'
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.systemIdentifier}'
    ```

    The two commands print the same value.

2. Make sure that the full backup is there:

    ```sh
    kubectl -n billing get perconapgbackup billing-target-proxy-full -o jsonpath='{.status.state} {.status.backupType}'
    ```

    The command prints `Succeeded full`.

3. Log in with each role of the target manifest and the password in its Secret.
4. Log in with a role that only the source had, and its source password.
5. Make sure that the rows that you wrote last on the source are on the target.

After a copy from a replica, an unlogged table is empty, and a sequence can be higher than on the source.
[A replica as the source](proxy-replica-source.md) gives the details.

## What the operator does not do

- It does not create a database of the target manifest that the source does not have.
- It does not change the password of a role that only the source has.
- It does not install a library, and it does not update an extension.
- It does not run `REINDEX` after a change of the collation version.
- It does not delete the old backups or the old stanza.
- It does not empty the spool directory of pgBackRest on the WAL volume.
- It does not make sure that pgBouncer or a monitoring agent works after the copy.
- It does not start the target when you delete the receiver Migration before the step `start-target`.
  `spec.pause` and `spec.unmanaged` stay `true`, and you decide what to do with the volumes.
