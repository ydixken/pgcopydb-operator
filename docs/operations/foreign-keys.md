# Foreign key step

A large live migration can spend most of its write downtime on foreign keys.
PostgreSQL scans the referencing table to validate a foreign key, and pgcopydb validates one key after the other.
The foreign key step moves this work before the cutover.
After the base copy, the operator validates the foreign keys on the target.
It works on several tables at the same time, while the stream keeps the target current.
The cutover waits until the step ends.

```yaml
spec:
  follow:
    enabled: true
  clone:
    skip: [foreignKeyValidation]   # pgcopydb creates the keys NOT VALID
  foreignKeys:
    mode: Operator                 # the operator validates them before the cutover
    jobs: 8                        # tables at the same time
```

## When to use it

Use the step when the validation of the foreign keys takes long, for example on tables of several hundred gigabytes.
For a small database, the default (`mode: Pgcopydb`) is sufficient.

The step needs a live migration (`follow.enabled`).
It works in two ways, and the WAL workers decide which:

| `follow.walWorkers` | What pgcopydb does | What the step does | Required fields |
|---|---|---|---|
| 1 (default) | Post-data creates every key `NOT VALID`, before the stream applies changes. | It validates each key. | `clone.skip: [foreignKeyValidation]` |
| 2 or more | pgcopydb creates no key until endpos. | It creates each key `NOT VALID` and validates it. At endpos, pgcopydb finds the key valid and skips it. | `foreignKeys.createWhileStreaming: true` |

Admission rejects a combination that leaves the step nothing to do.
It also rejects `clone.failOnForeignKeyViolation`: with it, pgcopydb drops and creates every key again at endpos.

### Partitioned tables

Before PostgreSQL 18, PostgreSQL refuses `NOT VALID` on a partitioned table.
Thus with one WAL stream, pgcopydb still validates the keys of partitioned tables in post-data, one after the other.

With `createWhileStreaming`, the step does not need `NOT VALID` on the parent.
It creates the key on each leaf partition `NOT VALID` and validates each leaf.
Then it adds the key on the parent table.
PostgreSQL adopts the valid leaf keys and does not scan again.
If one leaf has a key that is not valid, the step does not add the key on the parent.
PostgreSQL would then add a second key and scan the full table.

### The TRUNCATE limit

With more than one WAL worker, pgcopydb assigns the tables to the workers, and two tables of one foreign key can go to different workers.
A worker replays a `TRUNCATE` of its own tables only.
When a foreign key references the truncated table, PostgreSQL refuses this `TRUNCATE`, and the apply stops.
Thus pgcopydb keeps the keys back until endpos.

Set `createWhileStreaming` only when the source truncates no referenced table until the cutover.

## How the step runs

The step starts when the base copy is complete (`CloneCompleted` is True) and the Migration is in `Streaming` or `CutoverPending`.
It runs as the Job `<name>-fkeys-<run>` in the runner image and uses `psql` only.

1. It reads the validated foreign keys of the source (top level only).
   A key that the source holds `NOT VALID` stays with pgcopydb.
2. It keeps the keys whose two tables are on the target.
3. It plans units of work on the target, one group per table or leaf partition:
    - a key that is valid on the target: nothing to do,
    - a key that is `NOT VALID`: `VALIDATE CONSTRAINT`,
    - a missing key, with `createWhileStreaming`: `ADD CONSTRAINT ... NOT VALID`, then `VALIDATE CONSTRAINT`,
    - a missing key, without `createWhileStreaming`: nothing, pgcopydb creates it at endpos.
4. It runs `foreignKeys.jobs` groups at the same time, the largest first.
   The units of one group run one after the other, because `VALIDATE` locks its table against a second `VALIDATE`.
5. It adds the keys of partitioned tables on their parents.

Each statement runs in its own session and transaction, with `lock_timeout` set to `foreignKeys.lockTimeout` (default `5s`).
A statement that does not get its lock in this time starts again after a pause, up to 30 times.
Thus the step does not hold the apply for long.
`VALIDATE CONSTRAINT` blocks no writes of the apply.
The sessions use `application_name = operator-fkeys-step`, so you can find them in `pg_stat_activity`.

### Plan of the validation query

When the referenced table is partitioned, a hash join or a merge join can read all its partitions for each validation.
`foreignKeys.nestedLoop: Auto` (the default) sets `enable_hashjoin` and `enable_mergejoin` to `off` for these keys.
The validation then reads one partition for each row.
`Always` does this for every key, and `Never` for no key.

### Statistics of partitioned tables

Autovacuum never analyzes a partitioned table.
After a migration, the planner thus has no statistics for the parent tables, in the validation and in the queries of the application.
`foreignKeys.analyzePartitionedTables: true` runs `ANALYZE` on each partitioned table of the target before the step validates.
`ANALYZE` and `VALIDATE` lock the same partitions, so the step runs all `ANALYZE` statements first.
Before PostgreSQL 18, the `ANALYZE` of a parent also reads all its partitions, so it can take some minutes on a large table.
The step runs it while the Migration streams, so it adds no write downtime.
`status.foreignKeyStep.analyzedTables` gives the count.
The statistics of the parents become old after the cutover, because autovacuum does not refresh them.
Thus run `ANALYZE` on the partitioned tables again at regular intervals.

## Gate and status

The condition `ForeignKeysReady` controls the cutover.
While it is False, the Migration stays in `Streaming`, also when it is caught up and approved.

```shell
kubectl get migration billing -o jsonpath='{.status.foreignKeyStep}'
```

`status.foreignKeyStep` shows the counts of the latest run: `keys`, `validated`, `violated`, `failed`, and `deferred` (left to pgcopydb at endpos).
`problems` lists up to 10 keys that are not valid, with the PostgreSQL detail, for example the key value of one row that violates the key.

### A key that rows of the target violate

A violation does not stop the run.
The key stays `NOT VALID`, the other keys go on, and `ForeignKeysReady` is False with the reason `ForeignKeysNotValid`.
You have two options:

1. Repair the rows on the source.
   The stream applies the repair to the target.
   Then increase `spec.foreignKeys.retry`.
   The next run skips the valid keys and validates the others again.
2. Set `spec.foreignKeys.acceptNotValid: true`.
   The cutover starts, and the key stays `NOT VALID` on the target.
   A key on a partitioned table is then not on the target, and pgcopydb tries to create it at endpos with a full scan.
   This scan finds the same rows, and the cutover fails with `ForeignKeyNotCreated` after the drain.
   Thus accept only keys of tables that are not partitioned.

```yaml
spec:
  foreignKeys:
    mode: Operator
    retry: 1   # any change starts a new run
```

The fields `jobs`, `lockTimeout`, `nestedLoop`, `analyzePartitionedTables`, `acceptNotValid` and `retry` can change while the Migration runs.
The next run uses the new values.
