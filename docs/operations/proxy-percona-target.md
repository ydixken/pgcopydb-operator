# Proxy mode: a Percona cluster as the target

A proxy receiver with `spec.proxy.platform: percona-pg` stops a `PerconaPGCluster`, empties the volumes of each instance, writes the copy, and starts the cluster again.
This page gives the conditions for the target, the procedure with the two approvals, the wait reasons, and the state after a deletion.
For the fields, see [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).
For the sequence of the steps, see [The steps of the proxy platforms](../reference/conditions.md#the-steps-of-the-proxy-platforms).
For the Patroni state and the steps after the copy, see [From Crunchy PGO to Percona](proxy-crunchy-to-percona.md).

> [!caution]
> Proxy mode is experimental.
> The receiver deletes the database of the target cluster.
> After the copy, the target has the data and the system identifier of the source.

The examples on this page use these names:

- The namespace is `billing`.
- The `PerconaPGCluster` is `billing`.
- The Migration of the receiver is `billing-target`.
- The session id is `move-01`.

The Migration is example [16](../examples/16-proxy-receiver-percona.yaml).

## The conditions for the target

The operator does not create the target cluster.
The cluster must exist, and it must have run one time, because the receiver reads its system identifier from the status.

The receiver refuses a cluster that does not obey these conditions, before it stops the cluster:

- `spec.postgresVersion` is `17`.
- The cluster is not a standby cluster.
- Each instance has one data volume and one WAL volume.
  The receiver refuses a cluster without a WAL volume, and it refuses a cluster with a tablespace volume.

The receiver waits, and stops nothing, while one of these conditions is true:

- Patroni is in synchronous mode.
- `spec.unmanaged` is `true` and the database runs.
- A `PerconaPGBackup` of the cluster has the state `Starting` or `Running`.

Do these tasks before you create the Migration:

- Suspend each tool that writes the `PerconaPGCluster` from a repository.
  The operator sets `spec.pause` and `spec.unmanaged`, and such a tool sets them back.
- Make sure that the install has `proxy.enabled`.
  The chart then adds the ClusterRole that lets the manager read and patch the cluster object.
- Make sure that no backup of the cluster runs at the time of the stop.

## What the receiver changes on the cluster

The receiver changes only the `PerconaPGCluster`.
It does not change the StatefulSets, the pods or the claims.

- In step `stop-target` it sets `spec.pause` to `true` and adds the annotation `pgcopydb-operator.io/proxy-claim` with the session id.
- In step `freeze-target` it sets `spec.unmanaged` to `true`.
- In step `start-target` it sets `spec.unmanaged` to `false`.
  Then it waits until the Percona operator applied that change, and sets `spec.pause` to `false`.
- In step `release-target` it deletes the claim annotation and adds the annotation `pgcopydb-operator.io/proxy-completed` with the session id.
  It does the same when you delete the receiver after step `copy`.

The receiver sets the freeze only after it saw the stop.
If the two fields change together, the Percona operator does not stop the database.

The receiver uses the two claims of each instance StatefulSet: the volume `postgres-data` with the directory `pg17`, and the volume `postgres-wal` with the directory `pg17_wal`.
`status.proxy.facts.instances` lists the instances.

## The procedure

1. Get the UID of the cluster object.
   Each approval must have this value.

    ```sh
    kubectl -n billing get perconapgcluster billing -o jsonpath='{.metadata.uid}'
    ```

2. Create the Migration with empty approvals.

    ```sh
    kubectl apply -f docs/examples/16-proxy-receiver-percona.yaml
    ```

3. Read the approval that the receiver waits for.
   The message gives the cluster object, its UID and the effect of the approval.

    ```sh
    kubectl -n billing get migration billing-target \
      -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}'
    ```

4. Approve the stop of the target.
   Replace `UID` with the value from step 1.

    ```sh
    kubectl -n billing patch migration billing-target --type merge \
      -p '{"spec":{"proxy":{"approvals":{"stopTarget":"UID"}}}}'
    ```

5. Wait until the receiver stopped and froze the target.

    ```sh
    kubectl -n billing wait migration billing-target --for=condition=TargetStopped --timeout=10m
    ```

6. Approve the deletion of the target database.
   This is the last step before the receiver deletes files.

    ```sh
    kubectl -n billing patch migration billing-target --type merge \
      -p '{"spec":{"proxy":{"approvals":{"dataLoss":"UID"}}}}'
    ```

7. Wait until the receiver is in step `copy`.
   Then approve the downtime on the sender.
   See [Crunchy PGO as the source](proxy-crunchy-source.md).

    ```sh
    kubectl -n billing get migration billing-target -o jsonpath='{.status.proxy.step}'
    ```

8. Wait until the Migration is complete.
   The receiver has no time limit for a step.

    ```sh
    kubectl -n billing wait migration billing-target --for=condition=Complete --timeout=2h
    ```

9. Make sure that the cluster runs and that the claim is gone.

    ```sh
    kubectl -n billing get perconapgcluster billing \
      -o jsonpath='{.status.state} {.spec.pause} {.spec.unmanaged} {.metadata.annotations}'
    ```

    The command prints `ready`, `false`, `false` and the annotation `pgcopydb-operator.io/proxy-completed`.

## The wait reasons

A wait does not end the run.
The condition of the step is `False`, and its reason and message give the cause.
The receiver examines the cause again after 10 seconds.

### Before and during the stop

`SynchronousModeUnsupported`: the object `Endpoints/billing-ha-sync` exists.
The receiver does not copy into a cluster in synchronous mode.
Use a target without synchronous mode.

`TargetUnmanaged`: `spec.unmanaged` is `true` and the database is not stopped.
The Percona operator does not stop an unmanaged cluster.
Set `spec.unmanaged` to `false`.

`BackupRunning`: a backup of the cluster runs.
The Percona operator ignores a stop during a backup.
Wait for the backup, or delete the `PerconaPGBackup` that the message names.

`TargetAlreadyStarted`: the cluster has the claim annotation of this session, and `spec.pause` is not `true`.
This session stopped the cluster before.
Then a receiver of this session started the target with the copied data, or a person set `spec.pause` back.
The operator does not stop that target again.
Delete this Migration, and use a new session id for a new copy.

`StoppingTarget`: the message lists what is not stopped.
The list can contain the upstream `PostgresCluster` without `spec.shutdown`, a StatefulSet with replicas, a pod, and the annotation `leader` on `Endpoints/billing-ha`.
Patroni deletes that annotation when the leader stops correctly.
If the annotation stays after the last pod is gone, the leader pod did not stop correctly.
Examine the log of that pod.
Then delete the annotation:

```sh
kubectl -n billing annotate endpoints billing-ha leader-
```

`FreezingTarget`: the upstream `PostgresCluster` does not report the condition `Progressing=False` with the reason `Paused`.
Make sure that the Percona operator runs.

`ClaimedByOtherSession`: the cluster object has the claim annotation of a different session.
This reason can occur in each step.
Wait until that session ends.
Delete the annotation `pgcopydb-operator.io/proxy-claim` only if no Migration of that session exists.
A Migration of that session can stop the cluster and write to its volumes.

### During the start

`Unfreezing`: the upstream `PostgresCluster` has `spec.paused`.
The receiver sets `spec.pause` to `false` only after the Percona operator set `spec.paused` to `false`.
Make sure that the Percona operator runs.

`WaitingForLeader`: the cluster does not have one leader.
The message gives one of these causes:

- A pod of an instance is not ready.
- The cluster does not have the state `ready`.
- The number of instances that are not in recovery is not one.

Read the log of the container `database` of a pod that the message names:

```sh
kubectl -n billing logs billing-instance1-abcd-0 -c database
```

`WaitingForReplicas`: the leader has fewer streaming replicas than the other instances.

`IdentifierMismatch`: an instance reports a system identifier that is not the identifier of the copy.
That instance does not run the copied data.
Do not use the cluster until you know the cause.

`ExecUnavailable`: the manager cannot run a command in a database pod.
The health check runs SQL in the container `database` of each instance.

### Reasons that end a run in step `validate`

`VolumesUnsupported`, `InstanceNotFound`, `UpstreamNotOwned`, `PostgresVersionUnsupported` and `StandbyClusterUnsupported` end the run when they occur in step `validate`.
The receiver changed nothing at that time.
In a later step the same reason is a wait.

## Deletion and a new Migration

If you delete the Migration before it is complete, the receiver deletes its helper Jobs and the claim annotation.
It does not start the target, and it does not stop the target.
`spec.pause` and `spec.unmanaged` stay as they are.

If you delete the Migration after step `copy`, the receiver also adds the annotation `pgcopydb-operator.io/proxy-completed`.
The copy is complete on the volumes then, and the session cannot continue.
Thus a Migration with the same session id does not stop the target again, also after you started it by hand.

> [!warning]
> After step `empty-target` the volumes of the target do not contain a complete database.
> Do not start the target by hand after that step.
> Do the copy again, or restore the target from a backup.

Before step `empty-target` the target has its own data, and you can start it again:

1. Set `spec.unmanaged` to `false`.

    ```sh
    kubectl -n billing patch perconapgcluster billing --type merge -p '{"spec":{"unmanaged":false}}'
    ```

2. Set `spec.pause` to `false`.

    ```sh
    kubectl -n billing patch perconapgcluster billing --type merge -p '{"spec":{"pause":false}}'
    ```

To continue a copy after a helper Job failed, delete the failed Migration first.
Then create a Migration with a new name, the same `session.id` and the approvals.
The new Migration finds the stopped and frozen cluster, adds its claim, and does not empty the volumes again.

A session that is complete leaves the annotation `pgcopydb-operator.io/proxy-completed` on the cluster object.
A new Migration with that session id fails with `SessionAlreadyCompleted` and stops nothing.
A Migration of that session that is in a step up to `copy` waits with the same reason, and it stops nothing.
A second copy into the same cluster needs a new session id.
