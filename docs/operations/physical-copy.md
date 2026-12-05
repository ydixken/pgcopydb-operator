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

On the platforms `crunchy-pgo` and `percona-pg`, the operator does the steps that you do by hand on the platform `manual`.
It stops the source through Crunchy PGO.
It stops the target through the Percona operator, empties the target volumes, and starts the target with the copied data.
Each of these effects waits for an approval in `spec.proxy.approvals`.
See [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).

## The limits of this release

- The mode is experimental and disabled by default.
  If you do not enable the chart value `proxy.enabled`, the operator refuses a Migration in proxy mode with the reason `UnsupportedMode`.
- `spec.proxy.platform: manual` runs for a sender and for a receiver.
  `crunchy-pgo` runs only for a sender, and `percona-pg` runs only for a receiver.
  Each other pairing fails with the reason `PlatformUnsupported`.
- On the platform `manual`, the operator stops no database and starts no database.
  You stop the source and the target before the copy.
  You start the target after the copy.
- The operator does no address takeover.
  `spec.proxy.link.takeover` fails with the reason `TakeoverUnsupported`.
- On the platform `manual`, the operator has no gates.
  There it ignores `spec.proxy.approvals`, `spec.proxy.postCopy` and `spec.proxy.clusterRef`, and it does not write `status.proxy.gates`, `facts` or `claim`.
  On each platform, it ignores `spec.proxy.peerFacts`, and it does not write `status.proxy.writers`, `takeover` or `resumes`.
- On the platform `manual`, the operator does not empty the target volumes.
  A writer refuses a target that has no record of this copy in these cases:
    - The WAL directory of the target is not empty.
    - A file of the copy exists on the target.
- The sender copies only a database that stopped cleanly.
  The cluster state in `global/pg_control` must be `shut down` or `shut down in recovery`.
- A writer creates no symbolic link.
  If a target instance has a WAL volume, its data directory must keep its symbolic link `pg_wal`.
  If that symbolic link is not there, create it before you start the target database.
- A writer creates a directory of the target that does not exist with the mode `0700`.
  The mode of the data directory and the mode of the WAL directory of the source do not go to the target.
- The operator does not compare the PostgreSQL versions of the two sides.
- A writer sets only the permission bits of a file or of a directory.
  It does not copy the owner, the setuid bit, the setgid bit or the sticky bit.
  The files on the target belong to the uid of `spec.proxy.runAsUser`.
- A symbolic link in the data directory stops the sender, unless a `manual.exclude` pattern excludes it.
  This applies to a symbolic link to a tablespace.
  It does not apply to the entry `pg_wal`.
  The copy does not contain a tablespace that is on a different volume.
- A failed Job does not start again.
  You delete the Migration and create it again.
  The copy then resumes from the record.
- The certificates of a session are valid for 7 days.
