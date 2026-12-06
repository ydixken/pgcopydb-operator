# Proxy mode: migration runbook

This runbook gives two procedures for the migration of one stopped PostgreSQL database to new volumes.
The two procedures use [proxy mode](physical-copy.md).
This runbook is for the person who does the migration.

- The first procedure is for the platform `manual`.
  It starts with [Before the date](#before-the-date).
- The second procedure is for a source in Crunchy PGO and a target in the Percona operator.
  It is in [From Crunchy PGO to Percona](#from-crunchy-pgo-to-percona).

The [operator runbook](proxy-operator-runbook.md) describes these subjects:

- The installs
- The session Secrets
- The recovery from a lost component

> [!important]
> Proxy mode is experimental.
> On the platform `manual`, the operator does not stop a database.
> On that platform, the operator does not start a database.
> On that platform, the operator does not empty a volume.
> You do these steps with the tools of your platform.
> The first procedure tells you when to do each step.
> On the platforms `crunchy-pgo` and `percona-pg`, the operator does these steps after your approval.

The sections from [Before the date](#before-the-date) to [Cleanup](#cleanup) are the procedure for the platform `manual`.

The steps use these names:

- The session id is `move-01`.
- The source cluster uses these names:
    - The namespace is `billing`.
    - The claim of the data volume is `billing-source-data`.
    - The claim of the WAL volume is `billing-source-wal`.
    - The session Secret of the sender is `move-01-sender`.
- The target cluster uses these names:
    - The namespace is `billing`.
    - The claim of the data volume is `billing-target-data`.
    - The claim of the WAL volume is `billing-target-wal`.
    - The session Secret of the receiver is `move-01-receiver`.
- On the two sides, the data directory is `pg17` in the data volume, and the WAL directory is `pg17_wal` in the WAL volume.
- The relay install uses these names:
    - The namespace is `pgcopydb-system`.
    - The session Secret of the relay is `move-01-relay`.

The YAML on this page is the content of these examples:

- Example [11](../examples/11-proxy-relay.yaml)
- Example [12](../examples/12-proxy-sender.yaml)
- Example [13](../examples/13-proxy-receiver.yaml)

## Before the date

Do these checks some days before the date.

1. Check that proxy mode is enabled in the three installs.

    ```sh
    kubectl -n pgcopydb-system get deployment pgcopydb-operator \
      -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PGCOPYDB_PROXY_MODE")].value}'
    ```

    The command prints `enabled`.
    Do this check in each of the three clusters, with the namespace and the Deployment name of that install.

2. Check that the source database and the target database have the same PostgreSQL major version.
   Check that they have the same CPU architecture.
   The operator does not compare the versions or the architectures.

3. Find the claims of the source and of every target instance.

    ```sh
    kubectl -n billing get persistentvolumeclaims
    ```

    Each target claim must be as large as its source claim or larger.
    An instance has a data volume, `pgdata`.
    If its WAL is not in `pg_wal` in the data directory, it also has a WAL volume, `pgwal`.

4. Find the PostgreSQL directory in each volume, while the database runs.
   Replace `<source-pod>` with the name of the pod of the source database.

    ```sh
    kubectl -n billing exec <source-pod> -- psql -Atc 'SHOW data_directory'
    ```

    The command prints the path of the data directory in the pod.
    Replace `<data-directory>` in the next command with that path.

    ```sh
    kubectl -n billing exec <source-pod> -- ls -ld <data-directory>/pg_wal
    ```

    If `pg_wal` is a symbolic link, the output shows the path of the WAL directory, and the instance has a WAL volume.
    If the WAL directory is on the data volume, set `pgwal` with the claim of `pgdata`.
    If `pg_wal` is a directory, do not set `pgwal` for this instance.
    `directory` of a volume is the path without the mount path of that volume in the pod, for example `pg17`.
    Do these checks for the source and for every target instance.
    The directory names can be different on the two sides.

5. Find the uid that owns the database files.
   `spec.proxy.runAsUser` must be this uid.
   The default of this field is `26`.

6. Search the data directory of the source for symbolic links.

    ```sh
    kubectl -n billing exec <source-pod> -- find <data-directory> -type l
    ```

    The sender does not copy the entry `pg_wal`, so a symbolic link `pg_wal` is not a problem.
    The sender stops at any other symbolic link, for example a symbolic link for a tablespace.
    The copy does not contain a tablespace that is on a different volume.
    Add a `manual.exclude` pattern for each of these symbolic links.
    The pattern is relative to the data directory, for example `pgdata:pg_tblspc/*`.
    Plan how you create each excluded symbolic link again on the target.

7. If a target instance has a WAL volume, record the path that its symbolic link `pg_wal` shows.
   A writer does not create, change or delete this symbolic link.
   PostgreSQL does not start on the target without it.

8. Decide the relay address together with the person who operates the relay.
   Check that the source cluster and the target cluster can connect to that address on its port.

9. Decide the time of the downtime together with the persons who must accept that time.
   The two databases stay stopped during the full copy.

10. Find out if the namespace of the source or of the target has a memory quota.

    ```sh
    kubectl -n billing get resourcequotas
    ```

    If it has one, set `spec.runner.resources.requests.memory` in the Migration of that side.
    Such a quota refuses a helper pod that requests no memory.

> [!warning]
> Request the session Secrets shortly before the date.
> Do not request them when you do the other checks.
> The session certificates are valid for 7 days.

## Stop the two databases

1. Stop the source database with the procedure of your platform.
   Do a clean stop, so that the files are consistent.
   The sender reads `global/pg_control` and refuses a source database that did not stop cleanly.

2. Stop the target database with the procedure of your platform.

3. Check that no pod uses the source claims.

    ```sh
    kubectl -n billing describe persistentvolumeclaim billing-source-data billing-source-wal
    ```

    For each claim, the line `Used By` shows `<none>`.

4. Do the same check for the claims of every target instance.

    ```sh
    kubectl -n billing describe persistentvolumeclaim billing-target-data billing-target-wal
    ```

> [!caution]
> Do not start the source database while the copy runs.
> The sender checks its files at the end of the copy.
> If a file changed, the copy fails.
> If a database starts on a volume while a writer writes to that volume, the database damages the copy.

## Empty the target volumes

A writer does not delete a file.
A file in the data directory of the target that is not in the source stays there.
That file becomes a part of the target database.
A WAL file from the time before the copy can change what PostgreSQL does when it starts.
Therefore, the data directory and the WAL directory of each target instance must be empty before the copy starts.

1. Empty the data directory and the WAL directory of each target instance with the procedure of your platform.
   Keep the two directories.
   If you make a directory again, give the data directory the mode `0700`, because PostgreSQL starts only with `0700` or `0750`.
   If the instance has a WAL volume, keep the symbolic link `pg_wal` in its data directory.

2. If the root of a data volume contains a directory `.pgcopydb-proxy` from an earlier copy, delete that directory.

3. You get the proof in [the next section](#create-the-three-migrations), when the sender connects.
   Each writer then does these checks:

    - The root of the data volume contains no directory `.pgcopydb-proxy`.
    - The WAL directory is empty.
    - No file of the copy exists in the two directories.

    If one check fails, the receiver and the sender fail.
    `status.proxy.lastError` then contains `must be pruned`.
    [A writer refuses the target](../troubleshooting.md#a-writer-refuses-the-target) lists each message.

A directory `lost+found` in the root of a volume can stay.
The copy uses only the two directories, so this directory needs no `manual.exclude` pattern.

## Create the three Migrations

Create the three Migrations in this sequence:

1. The relay Migration
2. The receiver Migration
3. The sender Migration

The sender reads the full directory tree when it starts.
Therefore, the sender must start last.

1. Check that each cluster has its session Secret.

    ```sh
    kubectl -n pgcopydb-system get secret move-01-relay
    kubectl -n billing get secret move-01-sender
    kubectl -n billing get secret move-01-receiver
    ```

2. Create the relay Migration in the relay install, in the namespace of the operator.

    ```yaml
    apiVersion: pgcopydb-operator.io/v1beta1
    kind: Migration
    metadata:
      name: billing-relay
      namespace: pgcopydb-system
    spec:
      clone:
        mode: proxy
      proxy:
        role: relay
        session:
          id: move-01
          secretRef: {name: move-01-relay}
        transfer:
          channels: 4
        peers:
          sender: {mode: listen}
          receiver: {mode: listen}
    ```

    ```sh
    kubectl apply -f docs/examples/11-proxy-relay.yaml
    kubectl -n pgcopydb-system get migration billing-relay \
      -o jsonpath='{.status.conditions[?(@.type=="PeersConnected")].reason}'
    ```

    The second command prints `NotPaired`.
    `NotPaired` means that the relay has the session and waits for the two sides.

3. Create the receiver Migration in the target cluster.

    ```yaml
    apiVersion: pgcopydb-operator.io/v1beta1
    kind: Migration
    metadata:
      name: billing-target
      namespace: billing
    spec:
      clone:
        mode: proxy
      proxy:
        role: receiver
        session:
          id: move-01
          secretRef: {name: move-01-receiver}
        platform: manual
        runAsUser: 26
        link:
          mode: dial
          address: "relay.example.com:5432"
        manual:
          instances:
            - name: a
              volumes:
                pgdata: {claimName: billing-target-data, directory: pg17}
                pgwal: {claimName: billing-target-wal, directory: pg17_wal}
    ```

    Do not set `pgwal` for an instance that has its WAL in `pg_wal` in the data directory.

    ```sh
    kubectl apply -f docs/examples/13-proxy-receiver.yaml
    kubectl -n billing get jobs -l pgcopydb-operator.io/migration=billing-target
    kubectl -n billing get migration billing-target -o jsonpath='{.status.phase}'
    ```

    The list shows the Jobs `billing-target-proxy-write-a` and `billing-target-proxy-receive`.
    The phase is `Validating` at first.
    The phase becomes `Cloning` in some seconds.

4. Create the sender Migration in the source cluster.

    ```yaml
    apiVersion: pgcopydb-operator.io/v1beta1
    kind: Migration
    metadata:
      name: billing-source
      namespace: billing
    spec:
      clone:
        mode: proxy
      proxy:
        role: sender
        session:
          id: move-01
          secretRef: {name: move-01-sender}
        platform: manual
        runAsUser: 26
        link:
          mode: dial
          address: "relay.example.com:5432"
        transfer:
          channels: 4
          chunkSize: 64Mi
        manual:
          volumes:
            pgdata: {claimName: billing-source-data, directory: pg17}
            pgwal: {claimName: billing-source-wal, directory: pg17_wal}
          exclude:
            - "pgdata:postmaster.opts"
    ```

    Do not set `pgwal` if the source has its WAL in `pg_wal` in the data directory.
    From the WAL directory, the sender copies the REDO segment of the latest checkpoint, each later WAL segment file, and each `*.history` file.
    The REDO segment is the WAL segment file that contains the position from which PostgreSQL reads the WAL when it starts.
    The sender reads this position from `global/pg_control`, so the YAML does not name the file.
    `manual.walFiles: all` copies the full WAL directory.

    ```sh
    kubectl apply -f docs/examples/12-proxy-sender.yaml
    kubectl -n billing get migration billing-source -o jsonpath='{.status.phase}'
    ```

    The phase becomes `Cloning`.

5. Check what the sender read from `global/pg_control`.

    ```sh
    kubectl -n billing get migration billing-source \
      -o jsonpath='{.status.proxy.clusterState}{" "}{.status.proxy.systemIdentifier}{"\n"}'
    ```

    The command prints the cluster state and the system identifier of the source database.
    The cluster state is `shut down` for a primary and `shut down in recovery` for a standby.
    If the phase becomes `Failed`, read [The sender refuses the source](../troubleshooting.md#the-sender-refuses-the-source).

6. Check that the relay pairs the two sides.

    ```sh
    kubectl -n pgcopydb-system get migration billing-relay \
      -o jsonpath='{.status.conditions[?(@.type=="PeersConnected")].reason}'
    ```

    The command prints `Paired`.
    If the command does not print `Paired`, read [A proxy copy waits for its peer](../troubleshooting.md#a-proxy-copy-waits-for-its-peer).

The values of the two sides must agree:

- `session.id` is the same on the three Migrations.
- A side with `link.mode: dial` needs `mode: listen` on its leg of the relay.
- `transfer.channels` of the relay must not be less than `transfer.channels` of the sender.
- `directory` of a volume can be different on the sender and in each instance of the receiver.

## Watch the progress

Watch the receiver, because the numbers of the receiver count only the data that every writer has on its volumes.

```sh
kubectl -n billing get migration billing-target \
  -o jsonpath='{.status.proxy.step}{" "}{.status.proxy.bytesDone}{" of "}{.status.proxy.bytesTotal}{"\n"}'
```

The receiver has these steps:

- `ready`
- `copy`
- `verify`
- `attest`
- `commit`
- `done`

In the step `verify`, the numbers count the data that every writer verified.
So they start again from zero in this step.

`status.proxy.systemIdentifier` and `status.proxy.clusterState` of the receiver show the values of the source database.
The receiver has them after it gets the list of files from the sender.

The log of the receive Job shows the same data as JSON lines:

```sh
kubectl -n billing logs job/billing-target-proxy-receive --tail=3
```

Wait until the two sides complete:

```sh
kubectl -n billing wait --for=condition=Complete migration/billing-target --timeout=24h
kubectl -n billing wait --for=condition=Complete migration/billing-source --timeout=24h
```

If the phase of one side becomes `Failed`, read `status.proxy.lastError`.
Then use [When a component is lost](proxy-operator-runbook.md#when-a-component-is-lost).
A new Migration with the same session resumes the copy.

## What Completed means

The phase `Completed` on the receiver and on the sender proves these facts:

- Every writer wrote every chunk of every file.
  A chunk is one piece of a file.
  Each chunk agreed with the SHA-256 checksum of the sender.
  Every writer synced each chunk.
- Every writer read every file from its volume again.
  Each chunk agreed with the record of its writer.
- The source files had the same size and the same modification time at the end as at the start.
- Every writer moved `global/pg_control` and `PG_VERSION` into position.
  Before that step, PostgreSQL cannot start on the target.

`Completed` does not prove that these statements are true:

- PostgreSQL starts on the target volumes.
- The configuration in the data directory is correct for the target.
- A file that you excluded is on the target.

When the receiver completes, the operator deletes the writer Jobs and their Services.
Then no pod of the operator uses the target claims.

The relay Migration does not complete.
The relay Migration stays in `Cloning` until you delete it.

## Start the target database

On the platform `manual`, the operator does not start the target database.

1. Check that the operator deleted the writer Jobs.
   Check that no pod uses a target claim.

    ```sh
    kubectl -n billing get jobs -l pgcopydb-operator.io/proxy-role=writer
    kubectl -n billing describe persistentvolumeclaim billing-target-data
    ```

    The first command lists no Job of `billing-target`.
    In the output of the second command, the line `Used By` shows `<none>`.

2. Create each excluded symbolic link again with the tools of your platform.
   Adjust the configuration files for the target with the tools of your platform.

3. For each target instance that has a WAL volume, check the symbolic link `pg_wal` in its data directory.
   The symbolic link must show the WAL directory of that instance.
   If the symbolic link is not there, create it with the tools of your platform.
   The writer did not create it.

4. Start the target database with the procedure of your platform.
   Do not let a client connect to the target database before the end of the checks.

The directory `.pgcopydb-proxy` stays in the root of the data volume of each instance, outside the data directory.
This directory contains the record of the copy.
When you accept the copy, delete this directory.

## Checks after the start

Do these checks before a client writes to the target.
Replace `<target-pod>` with the name of the pod of the target database.

1. Check that the target database accepts connections.

    ```sh
    kubectl -n billing exec <target-pod> -- pg_isready
    ```

2. Check that each database in the source is in the target database.

    ```sh
    kubectl -n billing exec <target-pod> -- psql -Atc 'SELECT datname FROM pg_database ORDER BY 1'
    ```

3. If you expect a primary, check that the instance is not in recovery.

    ```sh
    kubectl -n billing exec <target-pod> -- psql -Atc 'SELECT pg_is_in_recovery()'
    ```

    The command prints `f`.

4. Search the PostgreSQL log of the target for errors from the start of the database.

    ```sh
    kubectl -n billing logs <target-pod> --tail=100
    ```

5. Do the checks for your clients.
   For example, count the rows of important tables.

## Rollback before the target accepts writes

The sender mounts the source volumes read-only.
Therefore, the copy changes nothing on the source.
Until a client writes to the target, the rollback loses no data.

1. If you started the target database, stop it.

2. Start the source database with the procedure of your platform.

3. Check that the source database accepts connections.
   Replace `<source-pod>` with the name of the pod of the source database.

    ```sh
    kubectl -n billing exec <source-pod> -- pg_isready
    ```

4. Delete the three Migrations, as [Cleanup](#cleanup) shows.

> [!caution]
> After a client wrote to the target, you lose those writes when you start the source database.
> This runbook has no rollback for that case.

## Cleanup

1. Delete the three Migrations.

    ```sh
    kubectl -n billing delete migration billing-source
    kubectl -n billing delete migration billing-target
    kubectl -n pgcopydb-system delete migration billing-relay
    ```

2. Check that no Job of the session stays in the source cluster or in the target cluster.

    ```sh
    kubectl -n billing get jobs -l pgcopydb-operator.io/proxy-role
    ```

3. Tell the person who operates the installs that the session ended.
   That person deletes the session Secrets.
   The operator runbook gives this procedure in [Cleanup](proxy-operator-runbook.md#cleanup).

4. Keep the source volumes until you are sure that you do not need a rollback.

## From Crunchy PGO to Percona

This procedure copies a `PostgresCluster` of Crunchy PGO into a `PerconaPGCluster` that exists.
The sender has `platform: crunchy-pgo`, and the receiver has `platform: percona-pg`.
The operator stops the source, stops and empties the target, and starts the target with the copied data.
You give the approvals, and you do the checks that the operator does not do.

The steps use these names:

- The session id is `move-01`.
- In the source cluster, the namespace is `billing`, and the `PostgresCluster` is `billing`.
- In the target cluster, the namespace is `billing`, and the `PerconaPGCluster` is `billing`.
- The Migrations are `billing-relay`, `billing-source` and `billing-target`.

The Migrations are these examples:

- Example [11](../examples/11-proxy-relay.yaml) is the relay Migration.
- Example [14](../examples/14-proxy-sender-crunchy.yaml) is the sender for a copy of the primary.
- Example [15](../examples/15-proxy-sender-crunchy-replica.yaml) is the sender for a copy of a replica.
- Example [16](../examples/16-proxy-receiver-percona.yaml) is the receiver.

Run each command in the Kubernetes cluster of its object.

> [!caution]
> The receiver deletes the database of the target cluster.
> After the copy, the target has the data and the system identifier of the source.
> With a copy of the primary, the source stays stopped until you start it.

### Checks before the date

Do these checks some days before the date.

1. Check that proxy mode is enabled in the three installs, as in step 1 of [Before the date](#before-the-date).

2. Check that the install in the source cluster and the install in the target cluster have the ClusterRole of the connectors.

    ```sh
    kubectl get clusterrole pgcopydb-operator-proxy
    ```

    The name is the full name of the release with `-proxy`.

3. Check the source.

    ```sh
    kubectl -n billing get postgrescluster billing \
      -o jsonpath='{.spec.postgresVersion}{" "}{.spec.standby.enabled}{" "}{.spec.paused}{" "}{.spec.shutdown}{"\n"}'
    kubectl -n billing get persistentvolumeclaims -l postgres-operator.crunchydata.com/cluster=billing
    ```

    The first command prints `17`, and it prints `true` for no other field.
    The list shows one data claim and one WAL claim for each instance.
    The operator refuses a source without a WAL volume and a source with a tablespace volume.

4. Check the target.

    ```sh
    kubectl -n billing get perconapgcluster billing \
      -o jsonpath='{.spec.postgresVersion}{" "}{.spec.standby.enabled}{" "}{.status.state}{"\n"}'
    kubectl -n billing get persistentvolumeclaims -l postgres-operator.crunchydata.com/cluster=billing
    kubectl -n billing get pods \
      -l postgres-operator.crunchydata.com/cluster=billing,postgres-operator.crunchydata.com/pgbackrest-dedicated
    kubectl -n billing get endpoints billing-ha-sync
    ```

    The first command prints `17` and `ready`, and it does not print `true`.
    The second list shows one data claim and one WAL claim for each instance.
    The third list shows the repository host pod, and the pod runs.
    The last command finds no object.
    If the object `billing-ha-sync` exists, Patroni is in synchronous mode, and the receiver does not stop that target.

5. Do the checks of [Before the downtime](proxy-crunchy-to-percona.md#before-the-downtime).
   The operator does not compare the two clusters.
   Those checks include the libraries, the locales, the settings, the databases of the target manifest and the subscriptions.

6. Decide the source mode together with the owner of the source.
   A copy of the primary stops the full source.
   A copy of a replica stops one replica, and it does not contain each item of the primary.
   [Physical copy](physical-copy.md#a-replica-as-the-source) lists those items.

7. Find out if the two namespaces have a memory quota, as in step 10 of [Before the date](#before-the-date).

8. Decide the time of the downtime together with the persons who must accept that time.

> [!warning]
> Request the session Secrets shortly before the date.
> The session certificates are valid for 7 days.

### Before a copy of a replica

Skip this section for a copy of the primary.
The owner of the source must make these statements true before you create the sender Migration.
The operator does not make them true, and it does not check the first two statements.

1. The source is read-only.
   Set the parameter through the `PostgresCluster`, because Crunchy PGO applies no change of that object during the copy.

    ```sh
    kubectl -n billing patch postgrescluster billing --type merge \
      -p '{"spec":{"patroni":{"dynamicConfiguration":{"postgresql":{"parameters":{"default_transaction_read_only":"on"}}}}}}'
    ```

2. No application writes to the source.
   A session can set the parameter off for itself, so also stop the applications that write.

3. The source has one primary and a minimum of one replica that streams from the primary.

    ```sh
    kubectl -n billing get pods -l postgres-operator.crunchydata.com/cluster=billing,postgres-operator.crunchydata.com/instance
    ```

4. `spec.paused` and `spec.shutdown` of the `PostgresCluster` are not `true`.
   The operator sets `spec.paused`, and it does not use a pause that a different person set.

5. The primary has no open transaction and no prepared transaction that has a transaction id.
   The sender waits with the reason `WaitingForTransactions` while there is one.

6. The owner accepts the items that the copy does not contain.
   The message of the condition `Approved` lists them for this source.

### Suspend the tools that write the cluster objects

1. Suspend the GitOps tool for the `PostgresCluster` and for the `PerconaPGCluster`.
   The operator changes `spec.shutdown` or `spec.paused` of the source, and `spec.pause` and `spec.unmanaged` of the target.
   A tool that sets these fields back starts a database during the copy.

2. Make sure that no backup of the target runs.

    ```sh
    kubectl -n billing get perconapgbackups
    ```

    The receiver waits with the reason `BackupRunning` while a backup has the state `Starting` or `Running`.

### Create the Migrations without approvals

Create the Migrations with empty approvals.
Until you give an approval, the operator stops nothing and changes no cluster object.

1. Check that each cluster has its session Secret, as in step 1 of [Create the three Migrations](#create-the-three-migrations).

2. Create the relay Migration in the relay install.

    ```sh
    kubectl apply -f docs/examples/11-proxy-relay.yaml
    ```

3. Create the receiver Migration in the target cluster.

    ```sh
    kubectl apply -f docs/examples/16-proxy-receiver-percona.yaml
    ```

4. Create the sender Migration in the source cluster.
   Use example 15 for a copy of a replica.

    ```sh
    kubectl apply -f docs/examples/14-proxy-sender-crunchy.yaml
    ```

5. Read the approval that each side waits for.

    ```sh
    kubectl -n billing get migration billing-target \
      -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}{"\n"}'
    kubectl -n billing get migration billing-source \
      -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}{"\n"}'
    ```

    Each message names the cluster object, its UID and the effect of the approval.
    If a Migration does not show this condition, read the condition `Validated`.

6. Compare the system identifiers of the two clusters.

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.proxy.facts.clusterSystemIdentifier}{"\n"}'
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.facts.clusterSystemIdentifier}{"\n"}'
    ```

    The two values must be different.
    If they are equal, stop here and read [The target has the system identifier of the source](proxy-crunchy-to-percona.md#the-target-has-the-system-identifier-of-the-source).

You can do this section before the date.
A Migration that waits for an approval has no Job and no time limit.

### Give the approvals

The value of each approval is the `metadata.uid` of the cluster object of that side.

1. Read the UID of the `PerconaPGCluster`, in the target cluster.

    ```sh
    TARGET_UID=$(kubectl -n billing get perconapgcluster billing -o jsonpath='{.metadata.uid}')
    echo "$TARGET_UID"
    ```

2. Approve the stop of the target.
   The downtime of the target starts here.

    ```sh
    kubectl -n billing patch migration billing-target --type merge \
      -p '{"spec":{"proxy":{"approvals":{"stopTarget":"'"$TARGET_UID"'"}}}}'
    ```

3. Wait until the operator stopped the target and the Percona operator does not reconcile it.

    ```sh
    kubectl -n billing wait migration billing-target --for=condition=TargetStopped --timeout=10m
    ```

4. Approve the deletion of the target database.
   Before this step, you can start the target again with its own data.
   After this step, only a backup can bring that data back.

    ```sh
    kubectl -n billing patch migration billing-target --type merge \
      -p '{"spec":{"proxy":{"approvals":{"dataLoss":"'"$TARGET_UID"'"}}}}'
    ```

5. Wait until the receiver is in the step `copy`.

    ```sh
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.step}{"\n"}'
    ```

    The target is then empty, and the writers wait for the sender.

6. Read the UID of the `PostgresCluster`, in the source cluster.

    ```sh
    SOURCE_UID=$(kubectl -n billing get postgrescluster billing -o jsonpath='{.metadata.uid}')
    echo "$SOURCE_UID"
    ```

7. Stop the clients of the source.
   Then approve the downtime of the source.
   The downtime of the source starts here.

    ```sh
    kubectl -n billing patch migration billing-source --type merge \
      -p '{"spec":{"proxy":{"approvals":{"downtime":"'"$SOURCE_UID"'"}}}}'
    ```

    For a copy of a replica, give the two approvals of the sender together.

    ```sh
    kubectl -n billing patch migration billing-source --type merge \
      -p '{"spec":{"proxy":{"approvals":{"downtime":"'"$SOURCE_UID"'","replicaLoss":"'"$SOURCE_UID"'"}}}}'
    ```

An approval with a value that is not the UID has the same effect as no approval: the run waits.
The operator does not enforce the sequence of the two sides.
If you approve the sender first, the source stops, and the send Job waits for the receiver.

### What to watch

Watch the step and the conditions of the two sides.

```sh
kubectl -n billing get migration billing-source -o jsonpath='{.status.phase}{" "}{.status.proxy.step}{"\n"}'
kubectl -n billing get migration billing-target \
  -o jsonpath='{.status.phase}{" "}{.status.proxy.step}{" "}{.status.proxy.bytesDone}{" of "}{.status.proxy.bytesTotal}{"\n"}'
kubectl -n billing describe migration billing-target
```

The sender has these steps:

1. `validate`
2. `approve-downtime`
3. `stop-source`
4. `copy`
5. `release-source`
6. `completed`

The receiver has these steps:

1. `validate`, `approve-stop-target`, `stop-target`, `freeze-target`
2. `approve-data-loss`, `empty-target`
3. `copy`
4. `remove-helpers`, `patroni-state`, `start-target`, `wait-healthy`
5. `upgrade-stanza`, `reset-status`, `wait-status`, `full-backup`
6. `release-target`, `completed`

Watch these items:

- A step that does not change.
  The condition of that step is `False`, and its reason and message give the cause.
  [The wait reasons](../reference/conditions.md#the-wait-reasons) lists each reason.
  A wait has no time limit, and the run continues when the cause is gone.
- The sender in the step `copy`.
  `status.proxy.clusterState` is `shut down` for a copy of the primary and `shut down in recovery` for a copy of a replica.
- The phase `Failed`.
  Read `status.proxy.lastError`, and then read [Proxy mode](../troubleshooting.md#proxy-mode) in the troubleshooting page.
- The pods of the target after the step `start-target`.

    ```sh
    kubectl -n billing get pods -l postgres-operator.crunchydata.com/cluster=billing,postgres-operator.crunchydata.com/instance
    ```

Wait until the two sides complete.

```sh
kubectl -n billing wait --for=condition=Complete migration/billing-source --timeout=24h
kubectl -n billing wait --for=condition=Complete migration/billing-target --timeout=24h
```

The sender completes when the copy ends.
The receiver completes later, after the target started and the steps after the copy are done.

### Checks after the target started

Do these checks before a client writes to the target.
Replace `<leader-pod>` with the name of the pod of the leader, and `<repo-host-pod>` with the name of the repository host pod.

1. Check that the target runs and that the operator released it.

    ```sh
    kubectl -n billing get perconapgcluster billing \
      -o jsonpath='{.status.state} {.spec.pause} {.spec.unmanaged} {.metadata.annotations}{"\n"}'
    ```

    The command prints `ready`, `false`, `false` and the annotation `pgcopydb-operator.io/proxy-completed`.
    It does not print the annotation `pgcopydb-operator.io/proxy-claim`.

2. Check that the target has the system identifier of the source.

    ```sh
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.systemIdentifier}{"\n"}'
    kubectl -n billing exec <leader-pod> -c database -- \
      psql -Atc 'select system_identifier from pg_control_system()'
    ```

    The two commands print the same value.

3. Check that the leader has a streaming replica for each other instance.

    ```sh
    kubectl -n billing exec <leader-pod> -c database -- \
      psql -Atc "select count(*) from pg_stat_replication where state = 'streaming'"
    ```

4. Check that the archive of the target operates.

    ```sh
    kubectl -n billing exec <repo-host-pod> -c pgbackrest -- pgbackrest --stanza=db check
    ```

5. Check the full backup, if the receiver has `postCopy.fullBackup`.

    ```sh
    kubectl -n billing get perconapgbackup billing-target-proxy-full -o jsonpath='{.status.state}{"\n"}'
    ```

    The command prints `Succeeded`.

6. Log in with each role of the target manifest and the password in its Secret.
   Log in with a role that only the source had, and its source password.

7. Check that the rows that you wrote last on the source are on the target.

8. After a copy of a replica, read the number of transaction ids that the primary used after the stop.

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.proxy.facts.primaryXidsAfterStop}{"\n"}'
    ```

    `0` shows that no transaction got an id after the replica stopped.
    A different number shows that the primary wrote, and the copy does not contain those changes.

9. After a copy of a replica, set the source to read-write again if the source must continue to operate.

    ```sh
    kubectl -n billing patch postgrescluster billing --type merge \
      -p '{"spec":{"patroni":{"dynamicConfiguration":{"postgresql":{"parameters":{"default_transaction_read_only":null}}}}}}'
    ```

10. Start the GitOps tool again for the two cluster objects.
    First make sure that its manifests do not set `spec.shutdown` of a source that must stay stopped to `false`.

### Rollback of this procedure

The sender mounts the source volumes read-only, so the copy changes no file of the source.
The rollback depends on the step of the receiver.

Before you give `dataLoss`, the target has its own data:

1. Delete the receiver Migration and the sender Migration.

    ```sh
    kubectl -n billing delete migration billing-target
    kubectl -n billing delete migration billing-source
    ```

2. If the receiver stopped the target, start the target again.
   Set `spec.unmanaged` to `false` first, and then `spec.pause`.

    ```sh
    kubectl -n billing patch perconapgcluster billing --type merge -p '{"spec":{"unmanaged":false}}'
    kubectl -n billing patch perconapgcluster billing --type merge -p '{"spec":{"pause":false}}'
    ```

3. If the sender stopped the full source, start the source again with step 2 of the next list.

After you give `dataLoss`, the target does not have its own data.
Until a client writes to the target, the source has all the data:

1. Delete the sender Migration.
   For a copy of a replica, the operator then lets Crunchy PGO start the replica again.

    ```sh
    kubectl -n billing delete migration billing-source
    ```

2. For a copy of the primary, start the source again.
   The operator does not do this step.

    ```sh
    kubectl -n billing patch postgrescluster billing --type merge -p '{"spec":{"shutdown":false}}'
    ```

3. Decide what you do with the target.
   You can do the copy again with a new session id, or you can restore the target from a backup.
   Do not start a target by hand whose receiver did not complete the step `copy`.

> [!caution]
> After a client wrote to the target, you lose those writes when you go back to the source.
> This runbook has no rollback for that case.
> Do not start a stopped source after the target accepts writes, because clients can then write to the two databases.

### Cleanup of this procedure

1. Delete the three Migrations, as in [Cleanup](#cleanup).
   The operator deletes its claim annotation from each cluster object before a Migration goes.

2. Keep or delete the full backup.
   The `PerconaPGBackup` `billing-target-proxy-full` stays when you delete the receiver Migration.

3. Tell the person who operates the installs that the session ended.

The annotation `pgcopydb-operator.io/proxy-completed` stays on the two cluster objects.
A Migration with the session id `move-01` then fails with the reason `SessionAlreadyCompleted`, and it stops nothing.
A new copy needs a new session id and new session Secrets.
