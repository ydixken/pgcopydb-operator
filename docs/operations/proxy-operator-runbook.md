# Proxy mode: operator runbook

This runbook is for the person who installs and operates the operator for [proxy mode](physical-copy.md).
The [migration runbook](proxy-migration-runbook.md) is for the person who moves one database.

> [!important]
> Proxy mode is experimental, and it is off by default.
> This release runs only `spec.proxy.platform: manual`.
> It stops no database, starts no database, takes over no address and has no gates.

The commands on this page use the release name `pgcopydb-operator` and the namespace `pgcopydb-system`.
With a different release name, the names of the relay objects change with it.
The session id on this page is `move-01`, and the Migration names are those of the [examples](../examples.md).

## Install

A run needs three operator installs, and one install can have more than one of these functions:

- The install in the source cluster runs the sender.
- The install in the target cluster runs the receiver.
- The install with the relay connects the two.
  Put it where the two clusters can connect to it, or where it can connect to them.

1. Install the operator with the relay.

    ```sh
    helm upgrade --install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --create-namespace \
      --set proxy.enabled=true --set relay.enabled=true --set relay.service.type=LoadBalancer
    ```

    `relay.enabled` adds the relay.
    `proxy.enabled` lets the manager of this install register sessions at the relay.
    The relay needs the two values.

2. Check the relay objects.

    ```sh
    kubectl -n pgcopydb-system get statefulset,service,poddisruptionbudget -l app.kubernetes.io/component=relay
    kubectl -n pgcopydb-system rollout status statefulset/pgcopydb-operator-relay
    ```

    The list shows the StatefulSet `pgcopydb-operator-relay`, two Services and one PodDisruptionBudget.

3. Read the address of the relay Service.

    ```sh
    kubectl -n pgcopydb-system get service pgcopydb-operator-relay
    ```

    The Service `pgcopydb-operator-relay` is the data port, `5432` by default.
    The senders and the receivers use this address as `spec.proxy.link.address`.
    `relay.service.type`, `relay.service.port`, `relay.service.annotations` and `relay.service.loadBalancerSourceRanges` configure it.

4. Install the operator in the source cluster and in the target cluster.

    ```sh
    helm upgrade --install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --create-namespace \
      --set proxy.enabled=true
    ```

5. Check that proxy mode is on in each install.

    ```sh
    kubectl -n pgcopydb-system get deployment pgcopydb-operator \
      -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PGCOPYDB_PROXY_MODE")].value}'
    ```

    The command prints `enabled`.

> [!warning]
> The Service `pgcopydb-operator-relay-admin` is the admin endpoint of the relay.
> The manager registers sessions there with a token from the Secret `pgcopydb-operator-relay-admin`.
> Do not make this Service available outside the cluster.

The relay pod reads the Secrets of its namespace, because it learns the name of a session Secret only at runtime.
So keep only Secrets that the relay may read in that namespace.
The helper Jobs run `/manager` from the manager image.
`proxy.image` and `relay.image` select a different image, and that image must be a build of the manager image.

## Create the session Secrets

One session has one set of keys.
`manager proxy keygen` creates it, and each of the three installs gets one part.

1. Create the keys on a trusted workstation, from a checkout of the operator at your release.

    ```sh
    go run ./cmd proxy keygen --session move-01 --out keys
    ```

    The session id is a DNS label of 32 characters or less.
    The command fails if a file of `keys` is there already.
    In the manager image, the same command is `/manager proxy keygen`.

2. Check the result.

    ```sh
    ls keys/relay keys/sender keys/receiver
    ```

    `keys/relay` holds `relay.key`.
    `keys/sender` holds `relay.key`, `ca.crt`, `tls.crt` and `tls.key`.
    `keys/receiver` holds those four files and `writer.crt` and `writer.key`.

3. Load the relay directory into the relay install, in the namespace of the operator.

    ```sh
    kubectl -n pgcopydb-system create secret generic move-01-relay --from-file=keys/relay
    ```

4. Load the sender directory into the source cluster, in the namespace of the source volumes.

    ```sh
    kubectl -n billing create secret generic move-01-sender --from-file=keys/sender
    ```

5. Load the receiver directory into the target cluster, in the namespace of the target volumes.

    ```sh
    kubectl -n billing create secret generic move-01-receiver --from-file=keys/receiver
    ```

6. Check the keys of each Secret, then delete the local files.

    ```sh
    kubectl -n billing describe secret move-01-receiver
    rm -r keys
    ```

    `describe` lists the key names and their sizes, and it does not print the values.

> [!warning]
> Load each directory only into its cluster.
> The relay refuses a relay key directory that holds `ca.crt`, `tls.key` or `writer.key`.
> The certificates are valid for 7 days from the time of `keygen`, so create the keys shortly before the copy.

## Observe

The phase and the `Complete` condition of each Migration are in the list:

```sh
kubectl get migrations --all-namespaces
```

`status.proxy` holds the progress of one Migration:

```sh
kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy}'
```

The operator writes these fields of `status.proxy`:

| Field | Role | Meaning |
|---|---|---|
| `sessionID` | all | The session id of the object. |
| `step` | sender, receiver | The step of the last progress line. |
| `bytesTotal`, `bytesDone` | sender, receiver | The bytes of the copy, and the bytes that every writer acknowledged. |
| `chunksTotal`, `chunksDone` | sender, receiver | The same for the pieces of the files. |
| `peers` | relay | `connected` for the sender leg and for the receiver leg. |
| `bytesDone` | relay | The bytes that the relay process forwarded to the receiver. |
| `lastError` | all | The last error, or the cause of a pod that cannot start. |

The steps of a sender are `send` and `verify`.
The steps of a receiver are `ready`, `copy`, `verify`, `attest`, `commit` and `done`.
`status.progress` shows the same bytes as the other clone modes do.

The conditions show the state of the run:

```sh
kubectl -n billing describe migration billing-target
```

| Condition | Status and reason | Meaning |
|---|---|---|
| `Validated` | `True`, `SpecValid` | The operator accepted the proxy settings. |
| `CloneCompleted` | `False`, `CloneRunning` | The Job runs. |
| `CloneCompleted` | `True`, `CloneSucceeded` | The Job ended without an error. |
| `Complete` | `True`, `MigrationSucceeded` | The copy is complete on this side. |
| `Failed` | `True`, `ProxyJobFailed` | A Job failed. The message has the last line of its log. |
| `PeersConnected` | `True`, `Paired` | Relay only. The relay connects the two sides. |
| `PeersConnected` | `False`, `NotPaired` | Relay only. The relay waits for one side or for the two sides. |
| `PeersConnected` | `Unknown`, `RelayUnreachable` | Relay only. The manager cannot connect to the admin endpoint. |

[Conditions and reasons](../reference/conditions.md) lists all reasons.

Each helper Job writes one JSON line of progress at a time to its log.
An error is the last line, and it starts with `manager proxy`.

```sh
kubectl -n billing logs job/billing-source-proxy-send --tail=5
kubectl -n billing logs job/billing-target-proxy-receive --tail=5
kubectl -n billing logs job/billing-target-proxy-write-a --tail=5
```

A progress line has the fields `role`, `step`, `attempt`, `chunksTotal`, `chunksDone`, `bytesTotal` and `bytesDone`.
An `attempt` larger than 1 shows that the Job connected again after an interruption.

The relay keeps a journal for each session in the file `/meta/<session id>.journal` on its volume.
Each line is JSON with `time`, `event`, `channel`, `bytesToReceiver` and `bytesToSender`.
`event` is `paired` when the relay connects a channel, and `closed` when that connection ends.
The relay image has no shell, so `kubectl exec` cannot print the file.
To read it, mount the claim `meta-pgcopydb-operator-relay-0` in a pod of your own.
The relay prints nothing to its log while it operates correctly.

## When a component is lost

The record on the target volumes makes every recovery a continuation.
A new Job sends only the pieces that are not in the record of every writer.
The source must not change between the attempts.

### The relay pod restarts

The StatefulSet starts the pod again.
The relay reads its registered sessions from the journal volume and loads each relay key from its Secret again.
The manager also registers each session again on every pass.
The send Job and the receive Job connect again, for up to 24 hours after their start.
No manual step is necessary.

### The manager restarts

The Jobs and the relay continue without the manager.
The status of the Migrations does not change while the manager is away.
No manual step is necessary.

### The pod of the send Job is lost

The Job has `backoffLimit: 0`, so it does not start again.
The sender Migration goes to `Failed` with reason `ProxyJobFailed`.
The receive Job waits for a new sender.

1. Delete the sender Migration and wait for its Job to go away.

    ```sh
    kubectl -n billing delete migration billing-source
    kubectl -n billing wait --for=delete job/billing-source-proxy-send --timeout=120s
    ```

2. Create the sender Migration again, with the same session id and the same Secret.

    ```sh
    kubectl apply -f docs/examples/12-proxy-sender.yaml
    ```

### The pod of the receive Job or of a writer Job is lost

The receiver Migration goes to `Failed` with reason `ProxyJobFailed`.
The writer Jobs that remain continue to run, and they keep the target volumes mounted.
The send Job waits for a new receiver.

1. Delete the receiver Migration and wait for its Jobs to go away.

    ```sh
    kubectl -n billing delete migration billing-target
    kubectl -n billing wait --for=delete job -l pgcopydb-operator.io/migration=billing-target --timeout=120s
    ```

2. Create the receiver Migration again, with the same session id, the same Secret and the same volumes.

    ```sh
    kubectl apply -f docs/examples/13-proxy-receiver.yaml
    ```

A Job that waited for more than 24 hours fails too.
Then create the Migration of that side again in the same way.

## Abort a copy

To abort, delete the Migration objects of the session.

```sh
kubectl -n billing delete migration billing-source
kubectl -n billing delete migration billing-target
kubectl -n pgcopydb-system delete migration billing-relay
```

The delete of a sender or a receiver also deletes its Jobs and Services.
The delete of a relay Migration first deletes the session at the relay.
So it waits while the manager cannot connect to the relay.

These things stay after an abort:

- The source volumes, unchanged.
- The target volumes with the files that the writers wrote, and the directory `.pgcopydb-proxy`.
  The target is not a usable database.
  Empty the target volumes before a copy from a changed source.
- The session Secrets in the three clusters.
- The journal file of the session on the relay volume.

## Upgrade and restart during a copy

- A `helm upgrade` can restart the manager.
  That has no effect on a running copy.
- A `helm upgrade` that changes the relay pod restarts the relay.
  That cuts every running copy, and each copy continues when the relay is ready again.
- The chart keeps the admin token across an upgrade.
- A running helper Job keeps the image of its start.
- The PodDisruptionBudget of the relay permits no eviction.
  So a node drain waits until you delete the relay pod yourself.

    ```sh
    kubectl -n pgcopydb-system delete pod pgcopydb-operator-relay-0
    ```

- A change of `peers` or `transfer.channels` on a relay Migration closes the connections of that session.

> [!caution]
> Do not set `proxy.enabled` to `false` while a relay Migration exists.
> A manager without proxy mode does not delete the session at the relay, so the delete of that Migration does not end.
> Delete the relay Migrations first.

## Clean up

1. Delete the Migrations of the session, as in [Abort a copy](#abort-a-copy).
   Check that none remains.

    ```sh
    kubectl get migrations --all-namespaces
    ```

2. Delete the session Secret in each cluster.

    ```sh
    kubectl -n pgcopydb-system delete secret move-01-relay
    kubectl -n billing delete secret move-01-sender
    kubectl -n billing delete secret move-01-receiver
    ```

3. When no session remains, uninstall the relay if you do not need it.

    ```sh
    helm upgrade pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --reuse-values --set relay.enabled=false
    ```

4. Delete the journal volume of the relay.
   Helm does not delete the claim of a StatefulSet.

    ```sh
    kubectl -n pgcopydb-system delete persistentvolumeclaim meta-pgcopydb-operator-relay-0
    ```
