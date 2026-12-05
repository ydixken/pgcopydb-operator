# Proxy mode: migration runbook

This runbook moves one stopped PostgreSQL database to new volumes with [proxy mode](physical-copy.md) and the `manual` platform.
It is for the person who does the move.
The [operator runbook](proxy-operator-runbook.md) covers the installs, the session Secrets and the recovery from a lost component.

> [!important]
> Proxy mode is experimental.
> The operator stops no database, starts no database and empties no volume.
> You do these steps with the tools of your platform, and this runbook tells you when.

The steps use these names:

- Session id `move-01`.
- Source cluster: namespace `billing`, claim `billing-source-data`, Secret `move-01-sender`.
- Target cluster: namespace `billing`, claim `billing-target-data`, Secret `move-01-receiver`.
- Relay install: namespace `pgcopydb-system`, Secret `move-01-relay`.

The YAML on this page is the content of the examples [11](../examples/11-proxy-relay.yaml), [12](../examples/12-proxy-sender.yaml) and [13](../examples/13-proxy-receiver.yaml).

## Before the date

Do these checks some days before the move.

1. Check that proxy mode is on in the three installs.

    ```sh
    kubectl -n pgcopydb-system get deployment pgcopydb-operator \
      -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PGCOPYDB_PROXY_MODE")].value}'
    ```

    The command prints `enabled`.

2. Check that the two databases have the same PostgreSQL major version and the same CPU architecture.
   The operator does not compare them.

3. Find the claims of the source and of every target instance.

    ```sh
    kubectl -n billing get persistentvolumeclaims
    ```

    Each target claim must be as large as its source claim or larger.
    Use the same volume `name` for the same volume on the two sides.

4. Find the uid that owns the database files.
   `spec.proxy.runAsUser` must be this uid, and its default is `26`.

5. Look for symbolic links in the source volumes, for example for a tablespace or for the WAL directory.
   The sender stops at a link.
   Add a `manual.exclude` pattern for each link, and plan how you make the link again on the target.

6. Agree the relay address with the person who operates the relay.
   Check that the source cluster and the target cluster can connect to that address on its port.

7. Agree the time of the downtime.
   The two databases stay stopped during the full copy.

> [!warning]
> The session certificates are valid for 7 days.
> Ask for the session Secrets shortly before the date, not with the other checks.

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
> The sender checks its files at the end, and a changed file fails the run.
> A database that starts on a volume while a writer writes to it damages the copy.

## Empty the target volumes

A writer refuses a volume that holds a file of the copy.
It does not delete a file.
A file on the target that is not in the source stays there and becomes part of the new database.
So each target volume must be empty before the first run.

1. Delete the content of each target volume with the procedure of your platform.
   Keep the top directory of the volume.

2. The proof comes in [the next section](#create-the-three-objects), when the sender connects.
   Each writer then looks for every file of the copy on its volumes.
   A file in the way fails the receiver and the sender, and `status.proxy.lastError` contains `exists in`.

A directory `lost+found` on the target can stay.
Exclude it on the sender with the pattern `pgdata:lost+found`.

## Create the three objects

Create the relay object first, then the receiver, then the sender.
The sender reads the full directory tree at its start, so it must start last.

1. Check the session Secret in each cluster.

    ```sh
    kubectl -n pgcopydb-system get secret move-01-relay
    kubectl -n billing get secret move-01-sender
    kubectl -n billing get secret move-01-receiver
    ```

2. Create the relay object in the relay install, in the namespace of the operator.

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

    The command prints `NotPaired`: the relay has the session and waits for the two sides.

3. Create the receiver object in the target cluster.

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
    The phase is `Validating` at first, and it becomes `Cloning` in some seconds.

4. Create the sender object in the source cluster.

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

5. Check that the relay connects the two sides.

    ```sh
    kubectl -n pgcopydb-system get migration billing-relay \
      -o jsonpath='{.status.conditions[?(@.type=="PeersConnected")].reason}'
    ```

    The command prints `Paired`.
    If it does not, see [A proxy copy waits for its peer](../troubleshooting.md#a-proxy-copy-waits-for-its-peer).

The values of the two sides must agree:

- `session.id` is the same on the three objects.
- A side with `link.mode: dial` needs `mode: listen` on its leg of the relay.
- `transfer.channels` of the relay must not be less than that of the sender.
- A volume has the same `name` on the sender and in every instance of the receiver.

## Watch the progress

Look at the receiver, because its numbers count only what every writer has on disk.

```sh
kubectl -n billing get migration billing-target \
  -o jsonpath='{.status.proxy.step}{" "}{.status.proxy.bytesDone}{" of "}{.status.proxy.bytesTotal}{"\n"}'
```

The steps of the receiver are `ready`, `copy`, `verify`, `attest`, `commit` and `done`.
The log of the Job shows the same data as JSON lines:

```sh
kubectl -n billing logs job/billing-target-proxy-receive --tail=3
```

Wait for the end of the two sides:

```sh
kubectl -n billing wait --for=condition=Complete migration/billing-target --timeout=24h
kubectl -n billing wait --for=condition=Complete migration/billing-source --timeout=24h
```

If the phase of one side becomes `Failed`, read `status.proxy.lastError`.
Then use [When a component is lost](proxy-operator-runbook.md#when-a-component-is-lost).
A new Migration with the same session continues the copy.

## What Completed means

The phase `Completed` on the receiver and on the sender proves these facts:

- Every writer wrote every piece of every file, with the SHA-256 checksum of the sender, and synced it.
- Every writer read every file from its volume again, and each piece agreed with its record.
- The source files had the same size and modification time at the end as at the start.
- Every writer moved the files of `manual.hold` into position.

`Completed` does not prove these facts:

- That PostgreSQL starts on the target volumes.
- That the configuration in the data directory is correct for the target.
- That a file that you excluded is there.

When the receiver completes, the operator deletes the writer Jobs and their Services.
Then no pod of the operator uses the target claims.
The relay Migration does not complete.
It stays in `Cloning` until you delete it.

## Start the target database

The operator does not start the target database.

1. Check that the writers are gone and that no pod uses a target claim.

    ```sh
    kubectl -n billing get jobs -l pgcopydb-operator.io/proxy-role=writer
    kubectl -n billing describe persistentvolumeclaim billing-target-data
    ```

    The first command lists no Job of `billing-target`.
    The line `Used By` shows `<none>`.

2. Make each excluded symbolic link again, and adjust the configuration files for the target, with the tools of your platform.

3. Start the target database with the procedure of your platform.
   Keep the applications away from it until you complete the checks.

The directory `.pgcopydb-proxy` stays at the top of the first volume of each instance.
It holds the record of the copy.
Delete it when you accept the copy.

## Checks after the start

Do these checks before an application writes to the target.
Replace `<target-pod>` with the pod of the target database.

1. Check that the database accepts connections.

    ```sh
    kubectl -n billing exec <target-pod> -- pg_isready
    ```

2. Check that the databases of the source are there.

    ```sh
    kubectl -n billing exec <target-pod> -- psql -Atc 'SELECT datname FROM pg_database ORDER BY 1'
    ```

3. Check that the instance is not in recovery, if you expect a primary.

    ```sh
    kubectl -n billing exec <target-pod> -- psql -Atc 'SELECT pg_is_in_recovery()'
    ```

    The command prints `f`.

4. Read the PostgreSQL log of the target for errors from the start.

    ```sh
    kubectl -n billing logs <target-pod> --tail=100
    ```

5. Do the checks of your application, for example row counts of important tables.

## Rollback before the target accepts writes

The sender mounts the source volumes read-only, so the copy changes nothing on the source.
Until an application writes to the target, the rollback loses no data.

1. Stop the target database, if you started it.

2. Start the source database with the procedure of your platform.

3. Check that the source accepts connections.
   Replace `<source-pod>` with the pod of the source database.

    ```sh
    kubectl -n billing exec <source-pod> -- pg_isready
    ```

4. Delete the three Migrations, as in [Clean up](#clean-up).

> [!caution]
> After an application wrote to the target, a start of the source loses those writes.
> This runbook has no rollback for that case.

## Clean up

1. Delete the three Migrations.

    ```sh
    kubectl -n billing delete migration billing-source
    kubectl -n billing delete migration billing-target
    kubectl -n pgcopydb-system delete migration billing-relay
    ```

2. Check that no Job of the session remains in the source cluster and in the target cluster.

    ```sh
    kubectl -n billing get jobs -l pgcopydb-operator.io/proxy-role
    ```

3. Tell the person who operates the installs that the session ended.
   That person deletes the session Secrets ([Clean up](proxy-operator-runbook.md#clean-up)).

4. Keep the source volumes until you are sure that you do not need a rollback.
