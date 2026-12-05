# Physical copy (proxy mode)

`spec.clone.mode: proxy` copies the files of a stopped PostgreSQL database to the volumes of a second database.
The copy goes through a relay, so the two Kubernetes clusters do not need a route to each other.
This page explains the mode.
The [operator runbook](proxy-operator-runbook.md) is for the person who installs the operator.
The [migration runbook](proxy-migration-runbook.md) is for the person who moves one database.
[Configuration](../configuration.md#proxy-mode) lists the fields of `spec.proxy`.

> [!important]
> Proxy mode is experimental, and it is off by default.
> Its fields, its objects and its wire format can change in any release.
> Read [the limits of this release](#the-limits-of-this-release) before you plan a move.

## When to use it

The default mode, `pgcopydb`, is a logical copy.
It reads rows through a database connection, and with follow mode it keeps the downtime short.
Proxy mode is a physical copy.
It reads files from a volume, and the two databases stay stopped during the full copy.

Use proxy mode when all of these conditions apply:

- You can stop the source database for the full time of the copy.
- The target runs the same PostgreSQL major version, on the same CPU architecture, with the same build options.
- You want the target to be a byte-for-byte copy of the source, with all databases, roles and settings.
- The source and the target have no network route to each other, or a logical copy is too slow.

Do not use proxy mode in these cases:

- The downtime must stay short.
  Use a [live migration](live-migration.md).
- The target has a different major version, or you want only some of the tables.
- The source is not in Kubernetes, or you cannot mount its volumes in a pod.

## The three roles

One run has three `Migration` objects that carry the same `spec.proxy.session.id`.
Each object has one role.

| Role | Where it lives | What it does |
|---|---|---|
| `sender` | Next to the source volumes | Reads the files and sends them. |
| `receiver` | Next to the target volumes | Receives the files and writes them. |
| `relay` | In the namespace of an operator install with a relay | Registers the session at the relay. |

The sender is one Job, `<name>-proxy-send`.
It mounts the source volumes read-only and sets no `fsGroup`, so it changes no file of the source.

The receiver is one Job, `<name>-proxy-receive`, and one writer Job for each target instance, `<name>-proxy-write-<instance>`.
The receive Job gets each piece of a file from the sender and passes it to every writer.
Each writer writes the piece to its volumes and syncs it.
So a target with three instances gets three identical copies in one run.

The relay is a StatefulSet that the Helm chart installs.
It has one data port, and it serves all sessions on that port.
A relay Migration creates no Job.
The operator registers the session at the relay and reports its state.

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
The relay connects each channel of the sender to the same channel of the receiver.
Then it forwards bytes in the two directions and does not read them.

## Encryption and keys

`manager proxy keygen` creates the key material of one session.
It writes one directory for each role, and each directory becomes one Secret.

| Directory | Files | Holder |
|---|---|---|
| `relay/` | `relay.key` | The relay install |
| `sender/` | `relay.key`, `ca.crt`, `tls.crt`, `tls.key` | The source cluster |
| `receiver/` | `relay.key`, `ca.crt`, `tls.crt`, `tls.key`, `writer.crt`, `writer.key` | The target cluster |

The keys have two functions:

- The **relay key** identifies a connection to the relay.
  Each side proves with an HMAC that it holds the key of the session.
  The relay connects only channels that pass this check.
- The **certificates** protect the data.
  The sender and the receiver open a TLS 1.3 connection through the relay, and each side verifies the certificate of the other.
  The receive Job and its writers use TLS 1.3 in the same way.

The relay holds only the relay key.
It has no certificate and no private key, so it cannot read or change the data that it forwards.
`keygen` signs the certificates with a session CA and does not write the CA key.
So nobody can make a new certificate for the session later.

> [!warning]
> The certificates are valid for 7 days from the time of `keygen`.
> After that time, a new connection attempt fails.
> Create the keys shortly before the copy, and create new keys with a new session id for a later move.

## Resume and verification

The sender reads the directory tree one time and makes a list of all files.
It divides each file into pieces of `transfer.chunkSize` (default `64Mi`).
Each piece has a SHA-256 checksum.

A writer does these steps for each piece:

1. It calculates the checksum and compares it with the checksum from the sender.
2. It writes the piece and syncs the file.
3. It adds the piece to a record on the volume and syncs the record.
4. It sends the acknowledgement.

The record is in the directory `.pgcopydb-proxy` at the top of the first volume of the instance.
When a connection breaks, the Jobs connect again for up to 24 hours.
The receiver then tells the sender which pieces every writer has in its record.
The sender sends only the other pieces, so an interruption does not start the copy from zero.

When all pieces are there, the run does three checks before it ends:

1. Each writer reads every file from its volume again and compares each piece with its record.
   The sender sends a bad or missing piece again.
2. The sender checks that each source file still has the size and the modification time of the first read.
   A changed file means that something wrote to the source, and the run fails.
3. Each writer moves the files of `manual.hold` into position and writes a marker.
   Before this step, a held file does not exist at its path on the target.

The Migrations of the sender and the receiver go to `Completed` only after these three checks.

## The limits of this release

- The mode is experimental and off by default.
  Without the chart value `proxy.enabled`, the operator rejects a proxy Migration with reason `UnsupportedMode`.
- Only `spec.proxy.platform: manual` runs.
  `crunchy-pgo` and `percona-pg` fail with reason `PlatformUnsupported`.
- The operator stops no database and starts no database.
  You stop the source and the target before the copy, and you start the target after it.
- The operator does no address takeover.
  `spec.proxy.link.takeover` fails with reason `TakeoverUnsupported`.
- The operator has no gates.
  It ignores `spec.proxy.approvals`, `spec.proxy.postCopy`, `spec.proxy.peerFacts` and `spec.proxy.clusterRef`.
  It does not write `status.proxy.gates`, `facts`, `writers`, `takeover`, `claim` or `resumes`.
- The operator does not empty the target volumes.
  A writer refuses a volume that holds a file of the copy.
- The operator does not compare the PostgreSQL versions of the two sides.
- A symbolic link in a source volume stops the sender, unless a `manual.exclude` pattern matches it.
  This applies to a tablespace link and to a WAL directory link.
- A failed Job does not start again.
  You delete the Migration and create it again, and the copy continues from the record.
- The certificates of a session are valid for 7 days.
