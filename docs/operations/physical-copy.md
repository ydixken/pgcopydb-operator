# Physical copy (proxy mode)

`spec.clone.mode: proxy` copies the files of a stopped PostgreSQL database to the volumes of a second database.
The copy goes through a relay, so the two Kubernetes clusters do not need a route to each other.
This page explains the mode.
The [operator runbook](proxy-operator-runbook.md) is for the person who installs the operator.
The [migration runbook](proxy-migration-runbook.md) is for the person who migrates one database.
[Configuration](../configuration.md#proxy-mode) lists the fields of `spec.proxy`.

> [!important]
> Proxy mode is experimental and disabled by default.
> Its fields, its objects and its wire format can change in any release.
> Read [the limits of this release](#the-limits-of-this-release) before you plan a migration.

## When to use it

The default mode, `pgcopydb`, is a logical copy.
It reads rows through a database connection.
With follow mode, it keeps the downtime short.
Proxy mode is a physical copy.
It reads files from a volume.
The two databases stay stopped during the full copy.

Use proxy mode when all of these conditions apply:

- You can stop the source database for the full time of the copy.
- The target runs the same PostgreSQL major version as the source.
- The target runs on the same CPU architecture as the source.
- The target runs PostgreSQL with the same build options as the source.
- You want the target to be the same as the source byte for byte, with all the databases, roles and settings of the source.
- The source and the target have no network route to each other, or a logical copy is too slow.

Do not use proxy mode in these cases:

- The downtime must stay short.
  Use a [live migration](live-migration.md).
- The target has a different major version, or you want only some of the tables.
- The source is not in Kubernetes, or you cannot mount its volumes in a pod.

## The three roles

One copy has three Migrations with the same `spec.proxy.session.id`.
Each Migration has one role.

| Role | Where it is | What it does |
|---|---|---|
| `sender` | It is next to the source volumes. | It reads the files and sends them. |
| `receiver` | It is next to the target volumes. | It receives the files and writes them. |
| `relay` | It is in the namespace of an operator install with a relay. | It registers the session at the relay. |

The sender is one Job, `<name>-proxy-send`.
It mounts the source volumes read-only and sets no `fsGroup`.
So it changes no file of the source.
The source has a data volume, `pgdata`.
It can also have a WAL volume, `pgwal`.
Each target instance has the same two volumes.

The receiver is one receive Job, `<name>-proxy-receive`, and one writer Job for each target instance, `<name>-proxy-write-<instance>`.
The receive Job gets each chunk from the sender and sends it to every writer.
A chunk is one piece of a file.
Each writer writes the chunk to its volumes and syncs it.
So if a target has three instances, one copy writes the same files to all three instances.

The relay is a StatefulSet that the Helm chart installs.
It has one data port, and it uses that port for all sessions.
A relay Migration creates no Job.
The operator registers the session at the relay and reports the state of the session.

## Connection directions

A sender or a receiver connects to the relay in one of two directions.
`spec.proxy.link.mode` sets the direction on that side, and `spec.proxy.peers` sets it on the relay.
The two settings of one side must agree.

| `link.mode` of the side | Leg mode on the relay | Who opens the connection |
|---|---|---|
| `dial` | `listen` | The side dials the relay at `link.address`. |
| `listen` | `dial` | The relay dials the side at the `address` of the leg. |

With `link.mode: listen`, the operator creates the Service `<name>-proxy` on port 5432 for the Job.
`link.service` sets its type, its annotations and its source ranges.

The sender and the receiver never connect to each other directly.
Each of them needs a route only to the relay, or the relay needs a route to it.

The sender opens one control channel and `transfer.channels` data channels.
The relay pairs each channel of the sender with the same channel of the receiver.
Then it forwards bytes in the two directions and does not read them.

The sender and the receiver send a heartbeat on each channel every 15 seconds, in the two directions.
A heartbeat is a small message that contains no data of the copy.
So each connection carries bytes during the verification too.
A load balancer closes a connection when no byte goes through it for its idle timeout.
The idle timeout of each load balancer on the path must be three times this interval or more, thus 45 seconds or more.
The [operator runbook](proxy-operator-runbook.md#install) shows how to increase the idle timeout of the relay Service.

## Encryption and key material

`manager proxy keygen` creates the key material of one session.
It writes one directory for each role.
Each directory becomes one session Secret.

| Directory | Files | Who has it |
|---|---|---|
| `relay/` | `relay.key` | The relay install |
| `sender/` | `relay.key`, `ca.crt`, `tls.crt`, `tls.key` | The source cluster |
| `receiver/` | `relay.key`, `ca.crt`, `tls.crt`, `tls.key`, `writer.crt`, `writer.key` | The target cluster |

The key material has two functions:

- The **relay key** identifies a connection to the relay.
  Each side proves with an HMAC that it has the relay key of the session.
  The relay pairs only the channels for which this check succeeds.
- The **certificates** protect the data.
  The sender and the receiver open a TLS 1.3 connection through the relay.
  Each side checks the certificate of the other side.
  The receive Job and its writers use TLS 1.3 in the same way.

The relay has only the relay key.
It has no certificate and no private key, so it cannot read or change the data that it forwards.
`keygen` signs the certificates with a session CA and does not write the CA key.
So nobody can create a new certificate for the session later.

> [!warning]
> Create the key material shortly before the copy.
> The certificates are valid for 7 days from the time of `keygen`.
> After that time, a new connection attempt fails.
> For a later migration, create new key material with a new session id.

## What the copy contains

The copy contains two directories of the source database: the data directory and the WAL directory.
`directory` of each volume names the directory, relative to the root of the volume.
The sender reads no file outside these two directories.
A writer writes the files of the copy only into the two directories of its instance.
The directory names can be different on the two sides.

Before the sender connects, it reads `global/pg_control` in the data directory.
It accepts only these two cluster states:

- `shut down`: a primary that stopped cleanly.
- `shut down in recovery`: a standby that stopped cleanly.

For any other cluster state, the send Job fails, and no file goes to the target.

From the data directory, the sender copies each directory and each file, with these exceptions:

- The entry `pg_wal`, because the WAL goes with the WAL directory.
- Each entry that a `manual.exclude` pattern excludes.

From the WAL directory, the sender copies only the files that PostgreSQL needs when it starts on the copy:

- The REDO segment of the latest checkpoint, and each WAL segment file with a higher number, on every timeline.
- Each `*.history` file.

The REDO segment is the WAL segment file that contains the REDO location of the latest checkpoint.
PostgreSQL reads the WAL from that location when it starts.
`global/pg_control` contains the REDO location and the size of a WAL segment file.
The sender does not copy the older WAL segment files, the directory `archive_status`, or any other entry of the WAL directory.
PostgreSQL renames old WAL segment files for later use.
Those files have higher numbers than the REDO segment, so they are in the copy.
`manual.walFiles: all` copies the full WAL directory.

The send Job fails if the files of the copy do not contain the REDO segment.
For the cluster state `shut down in recovery`, the send Job also fails if they do not contain the segment of the minimum recovery point.
The sender does not check that all segments between these two segments are there.

The WAL directory can be in a WAL volume, or it can be the directory `pg_wal` in the data directory.
The two sides can be different in this.
The sender does not follow a symbolic link `pg_wal`, and a writer creates no symbolic link.

## Resume and verification

The sender reads the directory tree one time and creates a list of all files.
It divides each file into chunks of the size `transfer.chunkSize`.
The default size is `64Mi`.
Each chunk has a SHA-256 checksum.

A writer does these steps for each chunk:

1. It calculates the checksum and compares it with the checksum from the sender.
2. It writes the chunk and syncs the file.
3. It adds the chunk to a record on the volume and syncs the record.
4. It sends the acknowledgement.

The record is in the directory `.pgcopydb-proxy` in the root of the data volume of the instance.
The record is outside the data directory, so a backup of the data directory does not contain it.

When an interruption of a connection occurs, the Jobs connect again for up to 24 hours.
A Job that gets no byte from its peer for 45 seconds also connects again.
The receiver then tells the sender which chunks every writer has in its record.
The sender sends only the other chunks, so an interruption does not start the copy from zero.

When all chunks are there, the copy does three checks before it ends:

1. Each writer reads every file from its volume again and compares each chunk with its record.
   The sender sends a bad or missing chunk again.
2. The sender checks that each source file still has the size and the modification time of the first read.
   A changed file means that something wrote to the source.
   The copy then fails.
3. Each writer moves `global/pg_control` and `PG_VERSION` into position and writes a marker.
   Before this step, these two files do not exist in the data directory of the target.
   PostgreSQL does not start without them.

The sender Migration and the receiver Migration get the phase `Completed` only after these three checks.

## The platforms that stop and start the databases

On the platform `manual`, you stop the two databases, you empty the target volumes, and you start the target.
On the platforms `crunchy-pgo` and `percona-pg`, the operator does these steps through the operator of each database.

| Platform | Role | Cluster object | What the operator does |
|---|---|---|---|
| `crunchy-pgo` | `sender` | A `PostgresCluster` of Crunchy PGO | It stops the source, or one replica of the source. Then it copies the volumes of that instance. |
| `percona-pg` | `receiver` | A `PerconaPGCluster` of the Percona operator | It stops the target and empties its volumes. Then it writes the copy and starts the target with the copied data. |

`spec.proxy.clusterRef.name` names the cluster object in the namespace of the Migration.
The Migration names no volume, because the operator finds the data volume and the WAL volume of each instance.
The target cluster must exist before the copy, and the operator does not create it.
The target keeps its name, its manifest and its volumes.
After the copy, the target has the data and the system identifier of the source.

The [migration runbook](proxy-migration-runbook.md#from-crunchy-pgo-to-percona) gives the procedure for one copy.
These pages give the details of each side:

- [Crunchy PGO as the source](proxy-crunchy-source.md)
- [A replica as the source](proxy-replica-source.md)
- [A Percona cluster as the target](proxy-percona-target.md)
- [From Crunchy PGO to Percona](proxy-crunchy-to-percona.md)

### The primary as the source

`spec.proxy.sourceInstance: primary` is the default of a `crunchy-pgo` sender.
The sender then does these steps:

1. It sets `spec.shutdown` of the `PostgresCluster` to `true`.
   Crunchy PGO then stops each instance of the source.
2. It waits until Crunchy PGO wrote the name of the last primary to `status.startupInstance`, and until no instance pod exists.
3. It creates the send Job with the data volume and the WAL volume of that instance.
   The send Job accepts only the cluster state `shut down`.
   Thus it refuses the volume of a replica.

The full source stays stopped during the copy and after the copy.
The operator does not start the source again.
To start the source is your decision.

### A replica as the source

With `spec.proxy.sourceInstance: replica`, the sender stops one replica, and the primary continues to run.
The sender then does these steps:

1. It sets `spec.paused` of the `PostgresCluster` to `true`.
   Crunchy PGO then does not reconcile the source.
2. It finds the primary and the replicas with SQL in the database pods.
   It selects the first replica by name that streams from the primary.
3. It reads the flush position of the primary two times, with a minimum of 2 seconds between the two reads.
   It waits until the replica replayed that position.
4. It sets the StatefulSet of that replica to zero replicas.
5. It creates the send Job with the data volume and the WAL volume of that replica.
   The send Job accepts only the cluster state `shut down in recovery`.

When the send Job succeeds, the sender sets `spec.paused` to `false`.
It does the same when you delete the sender Migration and no other sender of the session exists.
Crunchy PGO then starts the replica again.

> [!warning]
> The operator does not make the source read-only, and it does not check that the source is read-only.
> Make the source read-only before you create the sender Migration.
> The comparison of the two positions applies only to the time of the stop.

A copy from a replica does not contain these items:

- Each change that the primary commits after the replica stopped.
- The rows of each unlogged table.
  An unlogged table is empty on the target, and an unlogged sequence starts again.
- The position of each enabled subscription.
  An enabled subscription starts on the target and reads the replication slot of the source.
- The exact value of each sequence.
  A sequence on the target can be 32 values or less ahead of the source.
- The statistics of the primary.
  The target has the statistics of the replica.

During the copy, the source has one replica less.
You accept these items with the approval `replicaLoss`.
When the copy ends, `status.proxy.facts.primaryXidsAfterStop` gives the number of transaction ids that the primary used after the stop.
A number that is not `0` shows that the primary wrote, and the copy does not contain those changes.

### The approvals

The operator stops no database and deletes no file before you give the approval for that effect.
An approval is a field in `spec.proxy.approvals`.
Its value must be the `metadata.uid` of the cluster object in `clusterRef`.

| Approval | Role | It permits |
|---|---|---|
| `downtime` | sender | The stop of the source, or the stop of one replica of the source. |
| `replicaLoss` | sender, with `sourceInstance: replica` | A copy that does not contain the items of the list above. |
| `stopTarget` | receiver | The stop of the target. The operator sets `spec.pause` and `spec.unmanaged` of the `PerconaPGCluster` to `true`. |
| `dataLoss` | receiver | The deletion of the target database from the data volume and the WAL volume of each instance. |

A value that is absent and a value that is wrong have the same result: the run waits, and the operator changes nothing.
While the run waits, the condition `Approved` is `False`.
Its message gives the UID of the cluster object and the effect of the approval.
The operator examines an approval only in the step of that approval.
If you delete the value later, the run continues.

Give `downtime` when the receiver is in the step `copy`.
The downtime of the source then starts when the target is ready.
The operator does not enforce this sequence.

### What the receiver does on the target

A `percona-pg` receiver does these steps in sequence:

1. It waits for `stopTarget`.
   Then it sets `spec.pause` to `true` and waits until no database pod exists.
   Then it sets `spec.unmanaged` to `true`, and the Percona operator does not reconcile the target.
2. It waits for `dataLoss`.
   Then one empty Job for each instance deletes the target database from the two volumes of that instance.
   The Job keeps the configuration files that Patroni owns, and the symbolic link `pg_wal`.
3. It creates the writer Jobs and the receive Job, and the copy runs as on the platform `manual`.
4. It deletes the writer Jobs and the empty Jobs, and it waits until no helper pod has a target volume.
5. It writes the system identifier of the copy into the Patroni state of the target.
   It also deletes the last position that the old leader reported.
6. It sets `spec.unmanaged` and then `spec.pause` to `false`, and the Percona operator starts the target.
7. It waits until each instance pod is ready and each instance reports the system identifier of the copy.
   It also waits for one leader and for replication to each other instance.
8. It runs `pgbackrest stanza-upgrade` and `pgbackrest check` on the repository host of the target.
   The backups of the old database stay in the repository.
9. It deletes the hashes in the status of the target that record the roles and the init SQL.
   The Percona operator then applies the roles, the passwords and the init SQL of the target manifest again.
10. With `postCopy.fullBackup`, it creates one full backup and waits for it.

Each instance gets the same files, so no instance needs a base backup when the target starts.
The receiver does no step after the copy until the receive Job succeeded.
Thus the target does not start before each writer verified the copy.

### After a failure, and after a deletion

After the first stop or change, only two events end a run on these platforms:

- A helper Job failed.
- A different object replaced the cluster object.

For each other cause, the run waits, and it continues when the cause is gone.
A wait has no time limit.

A run that ended releases nothing.
A stopped instance stays stopped, and a stopped target stays stopped.
To resume the copy, create a Migration with a new name, the same `session.id` and the same approvals.
The new Migration finds the stop of its session, and its empty Jobs delete nothing.

When you delete a sender Migration or a receiver Migration, the operator first deletes its helper Jobs.
Then it deletes the claim annotation of the session from the cluster object.
If a different Migration of the session continues the copy, that Migration keeps the claim, and the operator releases the cluster when you delete it.
A Migration that failed in its step `validate` does not continue a copy.

When you delete a sender or a receiver after its step `copy`, the operator also adds the annotation `pgcopydb-operator.io/proxy-completed`.
The target has the copied data then, so no Migration of that session stops the target or the source again.
The operator does not change these states when you delete a Migration:

- `spec.shutdown` of the source stays as it is.
  The operator never sets `spec.shutdown` to `false`.
- `spec.pause` and `spec.unmanaged` of the target stay as they are.
  Only the step `start-target` sets them to `false`, after a verified copy.

## The limits of this release

These limits apply to each platform:

- The mode is experimental and disabled by default.
  If you do not enable the chart value `proxy.enabled`, the operator refuses a Migration in proxy mode with the reason `UnsupportedMode`.
- `spec.proxy.platform: manual` runs for a sender and for a receiver.
  `crunchy-pgo` runs only for a sender, and `percona-pg` runs only for a receiver.
  Each other pairing fails with the reason `PlatformUnsupported`.
- The operator does no address takeover.
  `spec.proxy.link.takeover` fails with the reason `TakeoverUnsupported`.
- The operator ignores `spec.proxy.peerFacts`, and it does not write `status.proxy.writers`, `takeover`, `held` or `resumes`.
- The operator does not compare the two databases before the copy.
  It does not compare the PostgreSQL versions, the CPU architectures, the libraries, the locales or the settings of the two sides.
- The sender copies only a database that stopped cleanly.
  The cluster state in `global/pg_control` must be `shut down` or `shut down in recovery`.
- A writer creates no symbolic link.
  If a target instance has a WAL volume, its data directory must keep its symbolic link `pg_wal`.
- A writer creates a directory of the target that does not exist with the mode `0700`.
  The mode of the data directory and the mode of the WAL directory of the source do not go to the target.
  A directory of the target that exists keeps its mode.
  PostgreSQL starts only if the mode of the data directory is `0700` or `0750`.
- A writer sets only the permission bits of a file or of a directory.
  It does not copy the owner, the setuid bit, the setgid bit or the sticky bit.
  The files on the target belong to the uid of `spec.proxy.runAsUser`.
- A symbolic link in the data directory stops the sender, unless an exclude pattern excludes it.
  This applies to a symbolic link to a tablespace.
  It does not apply to the entry `pg_wal`.
  The copy does not contain a tablespace that is on a different volume.
- A failed Job does not start again.
  A new Migration with the same session resumes the copy from the record.
- The certificates of a session are valid for 7 days.

These limits apply only to the platform `manual`:

- The operator stops no database and starts no database.
  You stop the source and the target before the copy.
  You start the target after the copy.
- The operator has no approvals and no steps after the copy.
  It ignores `spec.proxy.approvals`, `spec.proxy.postCopy` and `spec.proxy.clusterRef`.
  It does not write `status.proxy.gates`, `facts` or `claim`.
- The operator does not empty the target volumes.
  A writer refuses a target that has no record of this copy in these cases:
    - The WAL directory of the target is not empty.
    - A file of the copy exists on the target.
- If the symbolic link `pg_wal` of a target instance is not there, create it before you start the target database.

The platforms `crunchy-pgo` and `percona-pg` do not have the limits of the platform `manual`.
They have these limits:

- The two platforms run only PostgreSQL 17.
  The operator refuses a cluster object with a different `spec.postgresVersion`.
- The operator refuses a standby cluster, which has `spec.standby.enabled`.
- Each instance must have a data volume and a WAL volume of its own.
  The operator refuses a cluster without a WAL volume, and it refuses a cluster with a tablespace volume.
- The receiver does not stop a target whose Patroni is in synchronous mode.
- The target must have a repository host for pgBackRest, and a `percona-pg` receiver requires `postCopy.recreateStanza`.
- The receiver does not start a target that had the system identifier of the source before the copy.
  It waits with the reason `SameSystemIdentifier`.
  This occurs when the target got a copy of the same source before.
- The operator does not make the source read-only for a copy from a replica.
- The operator does not create a database of the target manifest that the source does not have.
  It does not delete the old backups of the target.
- A wait has no time limit.
- A copy can resume only until the step `copy` of the receiver is done.
  After that step, the sender is complete.
- The connectors use a ClusterRole, so the manager can patch the cluster objects in each namespace.
- While `proxy.enabled` is off, you cannot delete a sender Migration or a receiver Migration of these platforms.
  The Migration has a finalizer, and only a manager with proxy mode deletes it.
