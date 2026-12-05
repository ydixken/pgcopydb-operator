# Proxy mode: operator runbook

This runbook is for the person who installs and operates the operator for [proxy mode](physical-copy.md).
The [migration runbook](proxy-migration-runbook.md) is for the person who migrates one database.

> [!important]
> Proxy mode is experimental.
> Proxy mode is disabled by default.
> The operator does no address takeover.
> On the platform `manual`, the operator has these limits:
>
> - It stops no database.
> - It starts no database.
> - It has no approvals.
>
> On the platforms `crunchy-pgo` and `percona-pg`, the operator stops and starts the databases after an approval.
> Those platforms need more permissions.
> See [The permissions of the platforms](#the-permissions-of-the-platforms).

The commands on this page use the release name `pgcopydb-operator` and the namespace `pgcopydb-system`.
If you use a different release name, the names of the objects of the relay also change.
The session id on this page is `move-01`.
The names of the three Migrations are those of the [examples](../examples.md).

## Install

A copy needs these three functions of the operator.
One install can have more than one of these functions:

- The install in the source cluster runs the sender.
- The install in the target cluster runs the receiver.
- The install with the relay pairs the sender and the receiver.
  Put this install where the two clusters can connect to it, or where it can connect to them.

1. Install the operator with the relay.

    ```sh
    helm upgrade --install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --create-namespace \
      --set proxy.enabled=true --set relay.enabled=true --set relay.service.type=LoadBalancer
    ```

    `relay.enabled` adds the relay.
    `proxy.enabled` lets the manager of this install register sessions at the relay.
    The relay needs the two values.

2. Check the objects of the relay.

    ```sh
    kubectl -n pgcopydb-system get statefulset,service,poddisruptionbudget -l app.kubernetes.io/component=relay
    kubectl -n pgcopydb-system rollout status statefulset/pgcopydb-operator-relay
    ```

    The list shows these objects:

    - the StatefulSet `pgcopydb-operator-relay`
    - two Services
    - one PodDisruptionBudget

3. Read the address of the relay Service.

    ```sh
    kubectl -n pgcopydb-system get service pgcopydb-operator-relay
    ```

    The Service `pgcopydb-operator-relay` is the data port.
    By default, the data port is `5432`.
    The senders and the receivers use this address as `spec.proxy.link.address`.
    These values configure the Service:

    - `relay.service.type`
    - `relay.service.port`
    - `relay.service.annotations`
    - `relay.service.loadBalancerSourceRanges`

    The helper Jobs send a heartbeat on each connection through the relay every 15 seconds.
    The idle timeout of the load balancer of this Service must be three times this interval or more.
    If that idle timeout is less than 45 seconds, increase it to 45 seconds or more with `relay.service.annotations`.

4. Install the operator in the source cluster and in the target cluster.

    ```sh
    helm upgrade --install pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --create-namespace \
      --set proxy.enabled=true
    ```

5. Check that proxy mode is enabled in each install.

    ```sh
    kubectl -n pgcopydb-system get deployment pgcopydb-operator \
      -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PGCOPYDB_PROXY_MODE")].value}'
    ```

    The command prints `enabled`.

> [!warning]
> Do not make the Service `pgcopydb-operator-relay-admin` available outside the cluster.
> This Service is the admin endpoint of the relay.
> The manager registers sessions at this endpoint with the admin token from the Secret `pgcopydb-operator-relay-admin`.

The relay pod reads the Secrets of its namespace, because it learns the name of a session Secret only at runtime.
So keep in that namespace only the Secrets that the relay is permitted to read.

The helper Jobs run `/manager` from the manager image.
`proxy.image` and `relay.image` select a different image.
That image must be a manager image.

### The permissions of the platforms

The platforms `crunchy-pgo` and `percona-pg` read and patch objects of the database operators.
With `proxy.enabled` and `rbac.create`, the chart adds the ClusterRole `<fullname>-proxy` and binds it to the ServiceAccount of the manager.
An install without `proxy.enabled` does not get this ClusterRole.
The ClusterRole has these rules:

| API group | Resource | Verbs | Why the operator needs it |
|---|---|---|---|
| `postgres-operator.crunchydata.com` | `postgresclusters` | `get`, `patch` | It sets `spec.shutdown` or `spec.paused` of the source, and its annotations. |
| `pgv2.percona.com` | `perconapgclusters` | `get`, `patch` | It sets `spec.pause` and `spec.unmanaged` of the target, and its annotations. |
| `upstream.pgv2.percona.com` | `postgresclusters` | `get` | It reads the stop, the freeze and the system identifier of the target. |
| `upstream.pgv2.percona.com` | `postgresclusters/status` | `patch` | It deletes the hashes of the roles and of the init SQL after the copy. |
| `pgv2.percona.com` | `perconapgbackups` | `get`, `list`, `create` | It finds a backup that runs, and it creates the full backup after the copy. |
| `apps` | `statefulsets` | `get`, `list`, `patch` | It finds the instances, and it sets the StatefulSet of one replica to zero replicas. |
| core | `endpoints` | `get`, `patch` | It reads and writes the Patroni state of the target. |

The ClusterRole has no `delete` verb, no `watch` verb and no rule for Secrets.
The manager starts in a cluster that does not have the CRDs of the two database operators.
The connectors also use these rules of the usual ClusterRole of the manager:

- `pods`: `get` and `list`
- `pods/exec`: `create`
- `persistentvolumeclaims`: `get`
- `jobs` and `services`

The manager uses `pods/exec` to run `psql` in the container `database` of the database pods.
It also runs `pgbackrest` in the container `pgbackrest` of the repository host pod of the target.
The ClusterRole applies to all namespaces.
An install with `rbac.create=false` must give the manager the rules of `config/rbac/proxy_role.yaml`.

Check the result in the source cluster and in the target cluster:

```sh
kubectl get clusterrole,clusterrolebinding pgcopydb-operator-proxy
kubectl auth can-i patch postgresclusters.postgres-operator.crunchydata.com \
  --as system:serviceaccount:pgcopydb-system:pgcopydb-operator -n billing
kubectl auth can-i patch perconapgclusters.pgv2.percona.com \
  --as system:serviceaccount:pgcopydb-system:pgcopydb-operator -n billing
```

The last two commands print `yes`.
Run the second command in the source cluster and the third command in the target cluster.
If a permission is absent, a Migration of these platforms does not go to its next step.
The log of the manager then shows a `forbidden` error.

## Create the session Secrets

Each session has its own key material.
`manager proxy keygen` creates the key material.
Each of the three installs gets one part of it.

1. Create the key material on a trusted workstation, from a checkout of the operator at your release.

    ```sh
    go run ./cmd proxy keygen --session move-01 --out keys
    ```

    The session id is a DNS label of 32 characters or less.
    If one of the files that the command writes exists already, the command fails.
    In the manager image, the same command is `/manager proxy keygen`.

2. Check the result.

    ```sh
    ls keys/relay keys/sender keys/receiver
    ```

    `keys/relay` contains `relay.key`.
    `keys/sender` contains these files:

    - `relay.key`
    - `ca.crt`
    - `tls.crt`
    - `tls.key`

    `keys/receiver` contains those four files, and also `writer.crt` and `writer.key`.

3. In the relay install, create the session Secret of the relay from the directory `keys/relay`.
   Use the namespace of the operator.

    ```sh
    kubectl -n pgcopydb-system create secret generic move-01-relay --from-file=keys/relay
    ```

4. In the source cluster, create the session Secret of the sender from the directory `keys/sender`.
   Use the namespace of the source volumes.

    ```sh
    kubectl -n billing create secret generic move-01-sender --from-file=keys/sender
    ```

5. In the target cluster, create the session Secret of the receiver from the directory `keys/receiver`.
   Use the namespace of the target volumes.

    ```sh
    kubectl -n billing create secret generic move-01-receiver --from-file=keys/receiver
    ```

6. Check the keys of each session Secret.
   Then delete the local files.

    ```sh
    kubectl -n billing describe secret move-01-receiver
    rm -r keys
    ```

    `describe` lists the key names and their sizes.
    It does not print the values.

> [!warning]
> Create a session Secret from each directory only in the cluster of that directory.
> The relay refuses a relay key directory that contains one or more of these files:
>
> - `ca.crt`
> - `tls.key`
> - `writer.key`
>
> Create the key material shortly before the copy.
> The certificates are valid for 7 days from the time of `keygen`.

## Observe

This command shows the phase and the `Complete` condition of each Migration:

```sh
kubectl get migrations --all-namespaces
```

`status.proxy` contains the progress of one Migration:

```sh
kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy}'
```

The operator writes these fields of `status.proxy`:

| Field | Role | Meaning |
|---|---|---|
| `sessionID` | all | This field shows the session id of the Migration. |
| `step` | sender, receiver | On the platform `manual`, this field shows the step of the last progress line. On the platforms `crunchy-pgo` and `percona-pg`, it shows the step of the run. |
| `bytesTotal`, `bytesDone` | sender, receiver | These fields show the bytes of the copy, and the bytes that every writer acknowledged. |
| `chunksTotal`, `chunksDone` | sender, receiver | These fields show the chunks of the copy, and the chunks that every writer acknowledged. A chunk is one piece of a file. |
| `systemIdentifier` | sender, receiver | This field shows the system identifier of the source database, from `global/pg_control`. |
| `clusterState` | sender, receiver | This field shows the cluster state of the source database: `shut down` or `shut down in recovery`. |
| `peers` | relay | This field contains `connected` for the sender leg and for the receiver leg. |
| `bytesDone` | relay | This field shows the bytes that the relay process forwarded to the receiver. |
| `lastError` | all | This field shows the last error, or the cause if a pod cannot start. |
| `facts` | sender, receiver | Platforms `crunchy-pgo` and `percona-pg` only. This field shows what the operator found about the cluster object and its database. |
| `gates` | sender, receiver | Platforms `crunchy-pgo` and `percona-pg` only. This field lists the approvals that the run waits for. |
| `claim` | sender, receiver | Platforms `crunchy-pgo` and `percona-pg` only. This field shows the session id while the cluster object has the claim annotation of this session. |

On the platform `manual`, a sender has these steps:

- `walk`
- `send`
- `verify`

The sender writes the `walk` line after it reads the source volumes and before its peer connects.
So a sender Migration shows `systemIdentifier` and `clusterState` while it waits for the receiver.
A receiver shows these two fields after it gets the list of files from the sender.
On the platform `manual`, a receiver has these steps:

- `ready`
- `copy`
- `verify`
- `attest`
- `commit`
- `done`

In the step `verify`, `bytesDone` and `chunksDone` of a receiver show the bytes and the chunks that every writer verified.
So these two fields start again from zero in this step, and they increase during the verification.

On the platforms `crunchy-pgo` and `percona-pg`, the step is a step of the run, and the helper steps are in the message of `CloneCompleted`.
[The steps of the proxy platforms](../reference/conditions.md#the-steps-of-the-proxy-platforms) lists the steps of a run.

`status.progress` shows the same bytes, as it does in the other clone modes.

The conditions show the state of the copy:

```sh
kubectl -n billing describe migration billing-target
```

| Condition | Status and reason | Meaning |
|---|---|---|
| `Validated` | `True`, `SpecValid` | The operator accepted the settings of proxy mode. |
| `CloneCompleted` | `False`, `CloneRunning` | The Job runs. |
| `CloneCompleted` | `True`, `CloneSucceeded` | The Job ended without an error. |
| `Complete` | `True`, `MigrationSucceeded` | The copy is complete on this side. |
| `Failed` | `True`, `ProxyJobFailed` | A Job failed, and the message names it. For a writer Job, the message contains the failure message of the Job. For each other Job, it contains the last line of the log of that Job. If the manager cannot read that log, it contains the failure message of the Job. |
| `Approved` | `False`, for example `DowntimeApprovalRequired` | Platforms `crunchy-pgo` and `percona-pg` only. The run waits for an approval, and the message gives the value and the effect. |
| `SourceStopped`, `TargetStopped`, `TargetEmptied`, `TargetStarted`, `PostCopyDone` | `False` | Platforms `crunchy-pgo` and `percona-pg` only. The step of that condition waits, and the reason and the message give the cause. |
| `PeersConnected` | `True`, `Paired` | Only a relay Migration has this condition. The relay pairs the two sides. |
| `PeersConnected` | `False`, `NotPaired` | Only a relay Migration has this condition. The relay waits for one side or for the two sides. |
| `PeersConnected` | `Unknown`, `RelayUnreachable` | Only a relay Migration has this condition. The manager cannot connect to the admin endpoint. |

[Conditions and reasons](../reference/conditions.md) lists all reasons.

Each helper Job writes one JSON line of progress at a time to its log.
An error is the last line of the log.
The first words of that line are `manager proxy`.

```sh
kubectl -n billing logs job/billing-source-proxy-send --tail=5
kubectl -n billing logs job/billing-target-proxy-receive --tail=5
kubectl -n billing logs job/billing-target-proxy-write-a --tail=5
```

A progress line has these fields:

- `role`
- `step`
- `attempt`
- `chunksTotal`
- `chunksDone`
- `bytesTotal`
- `bytesDone`
- `systemIdentifier`
- `clusterState`

A line of a writer Job does not have the last two fields.
An `attempt` larger than 1 shows that the Job connected again after an interruption.

The relay writes a journal for each session.
The journal is the file `/meta/<session id>.journal` on the journal volume.
Each line is JSON with these fields:

- `time`
- `event`
- `channel`
- `bytesToReceiver`
- `bytesToSender`

`event` is `paired` when the relay pairs a channel.
`event` is `closed` when that connection ends.

The relay image has no shell, so `kubectl exec` cannot print the file.
To read the journal, mount the claim `meta-pgcopydb-operator-relay-0` in a pod of your own.
The relay prints nothing to its log while it operates correctly.

## When a component is lost

Because of the records on the target volumes, every recovery resumes the copy.
A new Job sends only the chunks that are not in the record of every writer.
The source must not change between the attempts.

### The relay pod restarts

The StatefulSet starts the pod again.
The relay reads its registered sessions from the journal volume.
The relay also reads each relay key from its session Secret again.
The manager also registers each session again on every pass.
The send Job and the receive Job connect again, for up to 24 hours after their start.
No manual step is necessary.

### The manager restarts

The Jobs and the relay continue without the manager.
The status of the Migrations does not change while the manager does not run.
No manual step is necessary.

### The pod of the send Job is lost

The Job has `backoffLimit: 0`, so it does not start again.
The sender Migration gets the phase `Failed` with the reason `ProxyJobFailed`.
The receive Job waits for a new sender.

1. Delete the sender Migration.
   Then wait until its Job no longer exists.

    ```sh
    kubectl -n billing delete migration billing-source
    kubectl -n billing wait --for=delete job/billing-source-proxy-send --timeout=120s
    ```

2. Create the sender Migration again, with the same session id and the same session Secret.

    ```sh
    kubectl apply -f docs/examples/12-proxy-sender.yaml
    ```

### The pod of the receive Job or of a writer Job is lost

The receiver Migration gets the phase `Failed` with the reason `ProxyJobFailed`.
The writer Jobs that are not lost continue to run.
These writer Jobs keep the target volumes mounted.
The send Job waits for a new receiver.

1. Delete the receiver Migration.
   Then wait until its Jobs no longer exist.

    ```sh
    kubectl -n billing delete migration billing-target
    kubectl -n billing wait --for=delete job -l pgcopydb-operator.io/migration=billing-target --timeout=120s
    ```

2. Create the receiver Migration again, with these items:

    - the same session id
    - the same session Secret
    - the same volumes

    ```sh
    kubectl apply -f docs/examples/13-proxy-receiver.yaml
    ```

A Job also fails when an attempt fails later than 24 hours after the start of the Job.
A Job that waits at the relay for its peer has no time limit.
In that case, create the Migration of that side again in the same way.

### A Migration of the platforms `crunchy-pgo` and `percona-pg` fails

On these platforms, a failed helper Job also ends the Migration with the reason `ProxyJobFailed`.
The operator releases nothing: a stopped source instance stays stopped, and the target stays stopped.
A new Migration with a new name, the same `session.id` and the same approvals resumes the copy.
The sequence of the deletion and of the new Migration depends on the role:

- Receiver: delete the failed Migration first, and then create the new Migration.
  The writer pods of the failed Migration have the target volumes.
- Sender with `sourceInstance: replica`: create the new Migration first, and then delete the failed Migration.
  If no other sender of the session exists at the deletion, the operator lets Crunchy PGO start the replica again.
  The replica then changes its files, and the writers refuse the remaining part of the copy.
- Sender with `sourceInstance: primary`: the sequence has no effect.
  The source stays stopped.

The empty Jobs of the new receiver delete nothing, because the volumes have the marker of the session.
You can resume a copy only until the step `copy` of the receiver is done.

### The send Job refuses the source

The sender reads `global/pg_control` and the WAL directory before it connects.
If a check fails, the send Job fails at once, and no file goes to the target.
The sender Migration gets the phase `Failed` with the reason `ProxyJobFailed`.
The message contains the last log line of the send Job.
These two refusals are the most important:

- `cluster state "<state>" is not accepted`: the source database did not stop cleanly, or it runs.
  The sender accepts only the cluster states `shut down` and `shut down in recovery`.
  Start the source database, and then stop it with a clean stop.
- `the REDO segment of the latest checkpoint is missing`: the files of the copy do not contain the REDO segment.
  The REDO segment is the WAL segment file that contains the REDO location of the latest checkpoint.
  PostgreSQL cannot start on the copy without this file.
  Check `volumes.pgwal` and the `manual.exclude` patterns of the sender Migration.

`manual` is immutable.
So after the correction, delete the sender Migration and create it again.
[The sender refuses the source](../troubleshooting.md#the-sender-refuses-the-source) lists all messages of the sender.
[A writer refuses the target](../troubleshooting.md#a-writer-refuses-the-target) lists the messages of a writer.

## Abort a copy

To abort a copy, delete the three Migrations of the session.

```sh
kubectl -n billing delete migration billing-source
kubectl -n billing delete migration billing-target
kubectl -n pgcopydb-system delete migration billing-relay
```

When you delete a sender Migration or a receiver Migration, its Jobs and Services are also deleted.
On the platforms `crunchy-pgo` and `percona-pg`, the Migration has the finalizer `pgcopydb-operator.io/proxy-release`.
The manager first deletes the Jobs and the Services, and it waits until their pods are gone.
Then it deletes the claim annotation of the session from the cluster object.
For a sender with `sourceInstance: replica`, it also sets `spec.paused` of the source to `false`, and Crunchy PGO starts the replica again.
The manager does not start a stopped source, and it does not start the target.
When you delete a relay Migration, the manager first deletes the session at the relay.
So the relay Migration stays while the manager cannot connect to the relay.

These things stay after you abort a copy:

- The source volumes stay without a change.
- The target volumes stay with the files that the writers wrote.
  The directory `.pgcopydb-proxy` stays in the root of each data volume.
  The target is not a usable database.
  Before you copy from a changed source, empty the target volumes.
- The session Secrets stay in the three clusters.
- The journal of the session stays on the journal volume.

## Upgrade and restart during a copy

> [!warning]
> An earlier release candidate had a list in `spec.proxy.manual.volumes`.
> This release does not convert a Migration of that form, and the manager cannot read it.
> One such Migration can stop the manager for every Migration in the namespaces that the manager watches.
> Before you upgrade the CRD and the manager to this release, delete every Migration that has `spec.clone.mode: proxy`.
> A helper Job of the earlier release candidate and a helper Job of this release cannot do one copy together.

The items below apply to an upgrade that does not change the form of `spec.proxy`:

- A `helm upgrade` can restart the manager.
  This restart has no effect on a running copy.
- A `helm upgrade` that changes the relay pod restarts the relay.
  This restart interrupts every running copy.
  Each copy resumes when the relay is ready again.
- The chart keeps the admin token across an upgrade.
- A running helper Job keeps the image that it used at its start.
  The helper Jobs of one copy must have the same version.
  If they do not, a Job fails with a message that contains `so it has another version`.
- The PodDisruptionBudget of the relay permits no eviction.
  So a node drain waits until you delete the relay pod yourself.

    ```sh
    kubectl -n pgcopydb-system delete pod pgcopydb-operator-relay-0
    ```

- A change of `peers` or `transfer.channels` on a relay Migration closes the connections of that session.

> [!caution]
> Do not set `proxy.enabled` to `false` while a relay Migration exists.
> A manager without proxy mode does not delete the session at the relay.
> As a result, that Migration stays when you delete it.
> Delete the relay Migrations first.
> The same applies to a sender Migration and a receiver Migration of the platforms `crunchy-pgo` and `percona-pg`.
> A manager without proxy mode does not release the cluster object, so those Migrations also stay.

## Cleanup

1. Delete the three Migrations of the session, as in [Abort a copy](#abort-a-copy).
   Check that no Migration of the session stays.

    ```sh
    kubectl get migrations --all-namespaces
    ```

2. Delete the session Secret in each cluster.

    ```sh
    kubectl -n pgcopydb-system delete secret move-01-relay
    kubectl -n billing delete secret move-01-sender
    kubectl -n billing delete secret move-01-receiver
    ```

3. If no session stays and you do not need the relay, uninstall the relay.

    ```sh
    helm upgrade pgcopydb-operator oci://ghcr.io/ydixken/pgcopydb-operator/charts/pgcopydb-operator \
      --namespace pgcopydb-system --reuse-values --set relay.enabled=false
    ```

4. Delete the journal volume of the relay.
   Helm does not delete the claim of a StatefulSet.

    ```sh
    kubectl -n pgcopydb-system delete persistentvolumeclaim meta-pgcopydb-operator-relay-0
    ```
