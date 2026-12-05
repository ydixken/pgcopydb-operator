# Proxy mode: migration runbook

This runbook gives the procedure for the migration of one stopped PostgreSQL database to new volumes.
The migration uses [proxy mode](physical-copy.md) and the `manual` platform.
This runbook is for the person who does the migration.
The [operator runbook](proxy-operator-runbook.md) describes these subjects:

- The installs
- The session Secrets
- The recovery from a lost component

> [!important]
> Proxy mode is experimental.
> The operator does not stop a database.
> The operator does not start a database.
> The operator does not empty a volume.
> You do these steps with the tools of your platform.
> This runbook tells you when to do each step.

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

The operator does not start the target database.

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
