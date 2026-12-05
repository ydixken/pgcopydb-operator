# Proxy mode: Crunchy PGO as the source

A proxy sender with `spec.proxy.platform: crunchy-pgo` stops a `PostgresCluster` of Crunchy PGO and copies the volumes of its primary.
This page is for the person who migrates one database from such a cluster.
It gives the conditions for the source, the procedure, the approval and the wait reasons.

The sender stops the full cluster, which is the default, `sourceInstance: primary`.
For a copy from a replica while the primary runs, see [A replica as the source](proxy-replica-source.md).
For the fields, see [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).

> [!important]
> Proxy mode is experimental.
> The operator stops the source, and it does not start the source again.
> To start the source is your decision.

The commands on this page use the namespace `billing`, the `PostgresCluster` `billing` and the Migration `billing-source`.
These are the names of the example [`14-proxy-sender-crunchy.yaml`](../examples.md).

## What the source must have

The operator refuses a source that does not have these properties.
It refuses before the approval, so it stops nothing.

- `spec.postgresVersion` is 17.
- The cluster is not a standby cluster: `spec.standby.enabled` is not `true`.
- Each instance has a data volume and a WAL volume of its own.
  The instance sets of the `PostgresCluster` must have `walVolumeClaimSpec`.
- No instance has a tablespace volume.
- The `PostgresCluster` controls each instance StatefulSet and each claim.

The install of the operator must have `proxy.enabled`, which adds the ClusterRole for the `PostgresCluster`.
See the [operator runbook](proxy-operator-runbook.md).

> [!warning]
> A GitOps tool that owns the manifest of the `PostgresCluster` can set `spec.shutdown` back to `false`.
> Crunchy PGO then starts the source during the copy.
> Suspend that tool for the `PostgresCluster` before you create the Migration.

## What the operator does

The sender does its work in these steps.
`status.proxy.step` names the step that the run is in.

1. `validate`: the operator reads the `PostgresCluster` and writes its UID to `status.proxy.facts.clusterUID`.
2. `approve-downtime`: the operator examines the volumes of each instance, and then waits for `approvals.downtime`.
3. `stop-source`: the operator sets `spec.shutdown` to `true` on the `PostgresCluster`.
   The same patch adds the annotation `pgcopydb-operator.io/proxy-claim` with the session id.
   Crunchy PGO then stops each instance.
4. `copy`: the send Job mounts the data volume and the WAL volume of the last primary, read-only.
5. `release-source`: the operator deletes the claim annotation.
   It adds the annotation `pgcopydb-operator.io/proxy-completed` with the session id.

The operator does not scale a StatefulSet, and it does not set `spec.paused`.
Crunchy PGO stops the instances, and the operator only observes them.

The step `stop-source` is complete when these three conditions are true:

- Crunchy PGO wrote the name of the last primary to `status.startupInstance`, and the cluster controls a StatefulSet with that name.
- Each instance StatefulSet has zero replicas in its spec and in its status.
- No instance pod of the cluster exists.

The sender proves that the volume is the volume of the primary.
It reads `global/pg_control` and refuses a data directory whose state is not `shut down`.

## Procedure

1. Read the UID of the `PostgresCluster`.

    ```sh
    kubectl -n billing get postgrescluster billing -o jsonpath='{.metadata.uid}'
    ```

2. Create the sender Migration with an empty `approvals.downtime`.
   Use the example [`14-proxy-sender-crunchy.yaml`](../examples.md).

    ```sh
    kubectl apply -f docs/examples/14-proxy-sender-crunchy.yaml
    ```

3. Read the condition `Approved`.
   Its message gives the UID and the effect of the approval.

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}'
    ```

4. Wait until the receiver Migration is in the step `copy`.
   The downtime of the source then starts when the target is ready.
   The operator does not enforce this sequence.

5. Give the approval.
   Replace `<uid>` with the UID from step 1.

    ```sh
    kubectl -n billing patch migration billing-source --type merge \
      -p '{"spec":{"proxy":{"approvals":{"downtime":"<uid>"}}}}'
    ```

6. Monitor the step and the facts.

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.proxy.step}{"\n"}{.status.proxy.facts}{"\n"}'
    ```

    After the stop, `sourceMode` is `primary` and `sourceInstanceName` is the instance that the sender copies.

7. Wait for the phase `Completed`.

    ```sh
    kubectl -n billing wait migration billing-source --for=jsonpath='{.status.phase}'=Completed --timeout=24h
    ```

An approval with a value that is not the UID has the same effect as no approval: the run waits.

## The source after the copy

The source stays stopped: `spec.shutdown` is `true`, and no instance pod exists.
The annotation `pgcopydb-operator.io/proxy-completed` stays on the `PostgresCluster`.
A Migration with the same session id then fails with the reason `SessionAlreadyCompleted`.
Thus a tool that creates the Migration again does not stop a database.
A new copy from the same cluster needs a new session id.

To start the source again, set `spec.shutdown` to `false`.

```sh
kubectl -n billing patch postgrescluster billing --type merge -p '{"spec":{"shutdown":false}}'
```

> [!caution]
> Do not start the source after the target accepts writes.
> The two databases then have different data, and clients can write to the two of them.

## Wait reasons

A wait does not end the run.
Correct the cause, and the run continues.
For all reasons, see [The steps of the proxy platforms](../reference/conditions.md#the-steps-of-the-proxy-platforms).

`SourcePaused`, in the condition `SourceStopped`:
the `PostgresCluster` has `spec.paused: true`, and a paused Crunchy PGO does not stop the cluster.
Set `spec.paused` to `false`.

`StoppingSource`, in the condition `SourceStopped`:
the cluster is not fully stopped.
The message names each cause: an empty `status.startupInstance`, a StatefulSet that is not at zero replicas, or a pod that exists.
If the message does not change, read the log of Crunchy PGO.

`ClaimedByOtherSession`, in the condition of the step:
the `PostgresCluster` has the claim annotation of a different session.
Let that session end.
Delete the annotation `pgcopydb-operator.io/proxy-claim` only if no Migration of that session exists.

`InstanceNotFound`, in the condition `CloneCompleted`:
the cluster controls no StatefulSet with the name in `status.startupInstance`.
The operator creates no send Job while this is the case.

## Refusals and failures

These reasons end the run with `Failed=True`.

`PostgresVersionUnsupported`, `StandbyClusterUnsupported`, `VolumesUnsupported`, `InstanceNotFound` before the approval:
the source does not have a property from [What the source must have](#what-the-source-must-have).
The operator did not stop or change the cluster.

`ClusterReplaced`:
the `PostgresCluster` has a different UID than at the start of the run.
The approval was for the old object, and the operator does not write to the new object.

`ProxyJobFailed`:
the send Job failed, and the message gives the last line of its log.
The source stays stopped, and the claim annotation stays.
To resume the copy, create a new sender Migration with a new name, the same `session.id` and the approval.
You can delete the failed Migration before or after you create the new one.

A send Job that refuses the cluster state did not find `shut down` in `global/pg_control`.
A possible cause is a stop of PostgreSQL that the kubelet ended after the termination grace period of the pod.
PostgreSQL must then start and stop again before a copy is possible:

1. Set `spec.shutdown` of the `PostgresCluster` to `false`, and wait until the primary is ready.
2. Create a new sender Migration with a new name, the same `session.id` and the approval.
   This Migration stops the source again.

## Delete the Migration

When you delete a sender Migration, the operator does these steps before the Migration goes:

1. It deletes the send Job and the Service, and waits until their pods are gone.
2. It deletes the claim annotation from the `PostgresCluster`, unless a different sender Migration of the same session continues the copy.
   A Migration that failed in its step `validate` does not continue a copy.
   If the send Job succeeded, the copy is complete on the target.
   The operator then also adds the annotation `pgcopydb-operator.io/proxy-completed`, and no sender Migration continues the copy.

The operator does not change `spec.shutdown` when you delete the Migration.
A stopped source stays stopped, and a source that runs continues to run.
