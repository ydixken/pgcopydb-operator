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
> This runbook is for `spec.proxy.platform: manual`.
> On that platform, the operator does not stop a database.
> On that platform, the operator does not start a database.
> On that platform, the operator does not empty a volume.
> You do these steps with the tools of your platform.
> This runbook tells you when to do each step.

The steps use these names:

- The session id is `move-01`.
- The source cluster uses these names:
    - The namespace is `billing`.
    - The claim is `billing-source-data`.
    - The session Secret of the sender is `move-01-sender`.
- The target cluster uses these names:
    - The namespace is `billing`.
    - The claim is `billing-target-data`.
    - The session Secret of the receiver is `move-01-receiver`.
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
    Use the same volume `name` for the same volume on the two sides.

4. Find the uid that owns the database files.
   `spec.proxy.runAsUser` must be this uid.
   The default of this field is `26`.

5. Search the source volumes for symbolic links.
   Examples are a symbolic link for a tablespace and a symbolic link for the WAL directory.
   The sender stops at a symbolic link.
   Add a `manual.exclude` pattern for each symbolic link.
   Plan how you create each symbolic link again on the target.

6. Decide the relay address together with the person who operates the relay.
   Check that the source cluster and the target cluster can connect to that address on its port.

7. Decide the time of the downtime together with the persons who must accept that time.
   The two databases stay stopped during the full copy.

8. Find out if the namespace of the source or of the target has a memory quota.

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

2. Stop the target database with the procedure of your platform.

3. Check that no pod uses the source claim.

    ```sh
    kubectl -n billing describe persistentvolumeclaim billing-source-data
    ```

    The line `Used By` shows `<none>`.

4. Do the same check for every target claim.

    ```sh
    kubectl -n billing describe persistentvolumeclaim billing-target-data
    ```

> [!caution]
> Do not start the source database while the copy runs.
> The sender checks its files at the end of the copy.
> If a file changed, the copy fails.
> If a database starts on a volume while a writer writes to that volume, the database damages the copy.

## Empty the target volumes

A writer refuses a volume that contains a file of the copy.
A writer does not delete a file.
A file on the target that is not in the source stays on the target.
That file becomes a part of the target database.
Therefore, each target volume must be empty before the copy starts.

1. Empty each target volume with the procedure of your platform.
   Keep the root of the volume.

2. You get the proof in [the next section](#create-the-three-migrations), when the sender connects.
   Each writer then searches its volumes for every file of the copy.
   If a writer finds one of these files, the receiver and the sender fail.
   `status.proxy.lastError` then contains `exists in`.

A directory `lost+found` on the target can stay.
Exclude this directory on the sender with the pattern `pgdata:lost+found`.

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
                - {name: pgdata, claimName: billing-target-data}
    ```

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
            - {name: pgdata, claimName: billing-source-data}
          exclude:
            - "pgdata:lost+found"
    ```

    ```sh
    kubectl apply -f docs/examples/12-proxy-sender.yaml
    kubectl -n billing get migration billing-source -o jsonpath='{.status.phase}'
    ```

    The phase becomes `Cloning`.

5. Check that the relay pairs the two sides.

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
- A volume has the same `name` on the sender and in every instance of the receiver.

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
- Every writer moved the files that `manual.hold` names into position.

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

3. Start the target database with the procedure of your platform.
   Do not let a client connect to the target database before the end of the checks.

The directory `.pgcopydb-proxy` stays in the root of the first volume of each instance.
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
