# Proxy mode: a replica as the source

A proxy sender with `spec.proxy.sourceInstance: replica` stops one replica of a `PostgresCluster` of Crunchy PGO and copies its volumes.
The primary and the other replicas continue to run.
This page gives the conditions, the two approvals, the procedure and the recovery from a failure.
For the fields, see [The platforms `crunchy-pgo` and `percona-pg`](../configuration.md#the-platforms-crunchy-pgo-and-percona-pg).
For the copy of the primary of a stopped source, see [Crunchy PGO as the source](proxy-crunchy-source.md).

> [!important]
> Proxy mode is experimental.
> The operator does not make the source read-only, and it does not check that the source is read-only.
> A change that the primary commits after the replica stopped is not in the copy.

## What the copy does not contain

A replica does not hold each item that the primary holds.
You accept these items with `spec.proxy.approvals.replicaLoss`.
The message of the condition `Approved` lists the items for your source.

- Each change that the primary commits after the replica stopped.
- The rows of each unlogged table.
  An unlogged table is empty on the target, and an unlogged sequence starts again.
  The message gives the number of unlogged relations and the names of the first 10.
- The position of each enabled subscription.
  An enabled subscription starts on the target and reads the replication slot of the source.
  The message gives the names of the subscriptions.
- The exact value of each sequence.
  A sequence on the target can be 32 values or less ahead of the source.
- The statistics of the primary.
  The target has the statistics of the replica.

During the copy, the source has one replica less, and Crunchy PGO does not reconcile the `PostgresCluster`.

## Before you start

- The source is a `PostgresCluster` of Crunchy PGO with PostgreSQL 17.
- Each instance has a data volume and a WAL volume, and no tablespace volume.
- The source has a primary and a minimum of one replica that streams from the primary.
- The source is not a standby cluster, and `spec.shutdown` is not `true`.
- `spec.paused` of the `PostgresCluster` is not `true`.
  The operator sets this field, and the operator sets it back.
  The operator does not use a pause that a different person set.
- No GitOps tool reconciles the `PostgresCluster` during the copy.
  Suspend the tool for this object before you start.
- The install of the operator has `proxy.enabled`, and the manager can run commands in the database pods.

## The procedure

The examples use the `PostgresCluster` `billing` in the namespace `billing`, and the Migration of [example 15](../examples/15-proxy-sender-crunchy-replica.yaml).

1. Make the source read-only.
   Do this before you create the Migration, because Crunchy PGO applies no change of the `PostgresCluster` during the copy.

    ```sh
    kubectl -n billing patch postgrescluster billing --type merge \
      -p '{"spec":{"patroni":{"dynamicConfiguration":{"postgresql":{"parameters":{"default_transaction_read_only":"on"}}}}}}'
    ```

    This parameter stops the usual clients.
    A session can set the parameter off for itself, thus also stop the applications that write.

2. Create the Migration of the sender.

    ```sh
    kubectl apply -f docs/examples/15-proxy-sender-crunchy-replica.yaml
    ```

3. Read what the two approvals permit.

    ```sh
    kubectl -n billing get migration billing-source \
      -o jsonpath='{.status.conditions[?(@.type=="Approved")].message}'
    ```

    The message gives the UID of the `PostgresCluster` and the items that the copy does not contain.
    Until you give the approvals, the operator changes nothing on the source.

4. Give the approvals when the receiver is in the step `copy`.
   The value of each approval is the UID of the `PostgresCluster`.

    ```sh
    UID_OF_CLUSTER=$(kubectl -n billing get postgrescluster billing -o jsonpath='{.metadata.uid}')
    kubectl -n billing patch migration billing-source --type merge \
      -p '{"spec":{"proxy":{"approvals":{"downtime":"'"$UID_OF_CLUSTER"'","replicaLoss":"'"$UID_OF_CLUSTER"'"}}}}'
    ```

5. Wait for the end of the copy.

    ```sh
    kubectl -n billing wait --for=condition=Complete migration/billing-source --timeout=24h
    ```

6. Read how many transaction ids the primary used after the replica stopped.

    ```sh
    kubectl -n billing get migration billing-source -o jsonpath='{.status.proxy.facts.primaryXidsAfterStop}'
    ```

    `0` shows that no transaction got an id after the replica stopped.
    A different number shows that the primary wrote, and the copy does not contain those changes.
    The operator also emits the event `SourceWroteAfterStop` with the number.
    The number is not a full proof: a background task of PostgreSQL can also use a transaction id.

7. Set the source to read-write again, if the source must continue to operate.

    ```sh
    kubectl -n billing patch postgrescluster billing --type merge \
      -p '{"spec":{"patroni":{"dynamicConfiguration":{"postgresql":{"parameters":{"default_transaction_read_only":null}}}}}}'
    ```

## What the operator does

The sender goes through the steps in [The steps of the proxy platforms](../reference/conditions.md#the-steps-of-the-proxy-platforms).
In the step `approve-downtime`, the operator reads the source and changes nothing.
In the step `stop-source`, the operator does these actions in this sequence:

1. The operator sets `spec.paused` of the `PostgresCluster` to `true` and adds the annotation `pgcopydb-operator.io/proxy-claim` with the session id.
   Then it waits until Crunchy PGO reports the condition `Progressing=False` with the reason `Paused`.
2. The operator finds the primary and the replicas with SQL in the database pods.
   The replica that it stops is the first replica by name that streams from the primary.
3. The operator reads the flush position and the transaction counters of the primary 2 times, with a minimum of 2 seconds between the reads.
   The two reads must show no open transaction and the same counters.
   If not, the operator starts this action again.
4. The operator compares the replay position of the replica with the flush position of the primary.
   It continues only when the replica replayed that position.
5. The operator sets the StatefulSet of that replica to zero replicas and adds the annotation `pgcopydb-operator.io/proxy-held` with the session id.
   The same patch adds the annotation `pgcopydb-operator.io/proxy-capture` with the two positions and the transaction counter of the primary.
6. The operator waits until the pod of the replica is gone.

The send Job then copies the volumes of that replica.
It accepts only a data directory in the state `shut down in recovery`.

When the send Job succeeds, the operator deletes the annotations `proxy-held` and `proxy-capture`, sets `spec.paused` to `false` and deletes its claim annotation.
Crunchy PGO then sets the StatefulSet back to one replica, and the replica starts from its own data directory and streams again.

`status.proxy.facts` records what the operator found:

- `sourceInstanceName` is the instance that the operator stopped.
- `primaryFlushLSN` and `replicaReplayLSN` are the two positions at the stop.
- `unloggedRelations` and `enabledSubscriptions` are the counts from the step `approve-downtime`.
- `primaryXidsAfterStop` is the number of transaction ids that the primary used between the stop and the release.

> [!note]
> The operator does not write `spec.shutdown`, and it does not increase the replicas of a StatefulSet.
> It sets `spec.paused` back only on a `PostgresCluster` that has the claim of its session.

## While the run waits

The condition `SourceStopped` gives the reason and the cause.

- `SourceAlreadyPaused`: `spec.paused` is `true`, and the `PostgresCluster` does not have the claim of this session.
  The person who set the pause must set `spec.paused` to `false`.
- `FreezingSource`: Crunchy PGO did not report the pause.
  Make sure that the pod of Crunchy PGO runs.
- `NoReplica`: the operator did not find one primary and one replica that streams.
  The message gives the number of pods that answered as the primary and as a replica.
- `WaitingForTransactions`: the primary has an open transaction or a prepared transaction that has a transaction id.
  End that transaction, and make sure that the source is read-only.
- `WaitingForReplay`: the operator waits for the second read of the primary, or the replica did not replay the flush position.
  For a replica that is behind, the message gives the two positions.
- `StoppingReplica`: the pod of the replica is not gone.
  The operator does not set a StatefulSet to zero replicas a second time.
- `StatementFailed`: an SQL statement failed in a database pod.
  The message gives the pod, the database, the statement and the error.
  This reason can also be in the condition `Approved`.

In the step `approve-downtime`, the condition `Approved` gives `SourceNotRunning` for a source with `spec.shutdown: true`, and `NoReplica` for a source without a replica.

## When the replica starts again

While the source is read-only, Patroni on the replica writes an error with the text `session is read-only` to its log.
This is not a failure: the replica starts and streams.
Set the source to read-write immediately after the sender is `Completed`, because a replica that needs `pg_rewind` cannot rewind on a read-only source.

## Failure and deletion

- A send Job that fails ends the Migration with `Failed=True` and the reason `ProxyJobFailed`.
  The replica stays stopped, and the pause and the claim stay.
- To continue the copy, create a new Migration with a new name, the same `session.id` and the two approvals.
  Create the new Migration first, and then delete the failed Migration.
  The new Migration finds the stopped replica of its session and does not stop a replica again.
  It reads the positions and the transaction counter of the stop from the annotation `proxy-capture`, so it also records `primaryXidsAfterStop`.
- If you delete a sender and no other sender of that session with `sourceInstance: replica` exists, the operator gives the replica back.
  A sender that failed in its step `validate` does not count.
  The replica starts and changes its files, and the target then refuses the remaining part of that copy.
- If you delete a sender after its send Job succeeded, the operator always gives the replica back.
  It also adds the annotation `pgcopydb-operator.io/proxy-completed`, because the copy is complete on the target.
- If the kubelet stopped the replica with force, its data directory has the state `in archive recovery`, and the send Job refuses it.
  Delete the failed sender without a new one.
  The operator gives the replica back.
  Then create a new sender with the same `session.id`.
- If a person deleted the annotation `pgcopydb-operator.io/proxy-claim` from the `PostgresCluster`, the operator adds it again.
  It does this only while the StatefulSet of the replica has the annotation `proxy-held` of the session.
  If that annotation is gone too, the operator does not set `spec.paused` back.
  Then set `spec.paused` to `false` yourself.
- A sender with the session id of a completed copy ends with `SessionAlreadyCompleted`, and it changes nothing.
  A new copy needs a new session id.
