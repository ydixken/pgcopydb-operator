# Runner image

Image for the migration Jobs the operator spawns.
It contains pgcopydb 0.18, patched and copied in from a separate image (see below), and PostgreSQL 16 and 18 client tools from the PGDG apt repo on `debian:trixie-slim`.
The wrappers select client 16 for targets through PostgreSQL 16, and client 18 for targets 17 and 18.
`psql` remains version 18 in both tool directories so pgcopydb's discovery and the operator's PgBouncer check use the required client.
Preflight checks that the selected `pg_dump`/`pg_restore` version is at least both the source and target major.
Targets newer than PostgreSQL 18, or sources newer than the selected client, need a custom runner image.
`pg_restore` 17 and later MUST NOT restore into a target older than PostgreSQL 17, because they send `SET transaction_timeout = 0` on every target connection and those servers reject it.
See [client tool versions](../../docs/reference/prerequisites.md#client-tool-versions) and [`pg_restore` and the target major](../../docs/reference/prerequisites.md#pg_restore-and-the-target-major).

## Why pgcopydb comes from a fork

Stock pgcopydb 0.18 cannot report progress: `pgcopydb list progress` always fails on a broken SQL query ([dimitri/pgcopydb#1036](https://github.com/dimitri/pgcopydb/issues/1036)) and corrupts the stored filtering of a filtered catalog along the way ([#1038](https://github.com/dimitri/pgcopydb/issues/1038)), which kills concurrent or resumed `clone --filters` runs.
The operator needs that command, so this image `COPY --from`s the binary out of [images/pgcopydb-builder](../pgcopydb-builder/README.md), which compiles it from [ydixken/pgcopydb](https://github.com/ydixken/pgcopydb) branch `v0.18-fixes`, pinned to commit [`9dce9c85bd937ec703fa1d193f53cd8a286ae5f2`](https://github.com/ydixken/pgcopydb/commit/9dce9c85bd937ec703fa1d193f53cd8a286ae5f2).
The version string is `0.18.396.g9dce9c8`, derived from `git describe` (`v0.18-396-g9dce9c8`) by removing the leading `v` and replacing dashes with dots; the build canary and release smoke test both assert it.
The Git distance from upstream v0.18 is three hundred and ninety-six commits, including merge commits.
The runner pins the builder's multi-platform index `sha256:be39f753a553af8a478ce77cd5c9c59e975f974eff4c9a86b82c72489cdb3a36`, published by [builder run `47365542039`](https://github.com/ydixken/pgcopydb-operator/actions/runs/47365542039).

The five patches inherited from `e37d2bd` are:

1. [`82aa566`](https://github.com/ydixken/pgcopydb/commit/82aa566): count table bytes from `s_table_size` in `list progress` (upstream [#1041](https://github.com/dimitri/pgcopydb/pull/1041)).
2. [`ea87951`](https://github.com/ydixken/pgcopydb/commit/ea87951): keep adopted filters in memory without overwriting the stored filtering (upstream [#1042](https://github.com/dimitri/pgcopydb/pull/1042)).
3. [`ed62eec`](https://github.com/ydixken/pgcopydb/commit/ed62eec): make single-database `compare data` exit nonzero when data differs.
4. [`1393b60`](https://github.com/ydixken/pgcopydb/commit/1393b60): stop overwriting `replay_lsn` with cutover endpos.
5. [`e37d2bd`](https://github.com/ydixken/pgcopydb/commit/e37d2bd): keep keepalives off the apply cursor and drain committed spool work before completion or rotation.

[Fork PR #7](https://github.com/ydixken/pgcopydb/pull/7) adds five commits, closing fork issue #5 and addressing fork issue #6:

1. [`01bfe16`](https://github.com/ydixken/pgcopydb/commit/01bfe16): batch receive writes in SQLite transactions, committed at source COMMIT, flush, and close/rotation, with `synchronous=FULL` unchanged.
2. [`92e9209`](https://github.com/ydixken/pgcopydb/commit/92e9209): pin the Pagila test fixture to its pre-v4 commit.
3. [`58abca7`](https://github.com/ydixken/pgcopydb/commit/58abca7): confirm target COMMIT results before publishing apply progress.
4. [`6277199`](https://github.com/ydixken/pgcopydb/commit/6277199): add receive SIGKILL/resume and flush-order regressions.
5. [`aadc4bf`](https://github.com/ydixken/pgcopydb/commit/aadc4bf): stop follow cleanly after confirmed apply, use `synchronous_commit=on` for SQLite-apply transactions, and cover shutdown and pre-COMMIT apply termination/resume.

[Fork PR #9](https://github.com/ydixken/pgcopydb/pull/9), merged as `4873c18`, adds certified keepalive feedback and CDC regression fixes.
The receiver can advance network replay and flush feedback to a genuine primary keepalive only after initialized durable apply covers every stored, non-skipped COMMIT, including retained spool, with no receive transaction open and endpos unset.
The certified feedback floor is monotonic and leaves the data apply cursor, target replication origin, and sentinel replay position unchanged.
This keeps the confirmed-COMMIT and `synchronous_commit=on` guarantees from `aadc4bf`; it does not replace post-cutover drain verification.

[Fork PR #11](https://github.com/ydixken/pgcopydb/pull/11), merged as `ea2dc96`, lets a retry initialize a missing sentinel only when that invocation created a fresh replication slot.
Setup preserves every existing sentinel field, including startpos, endpos, apply mode, and receive/apply positions.
A retained slot without valid sentinel state, or a catalog SQL error, fails closed rather than resetting established progress.
The merged tree matches feature `5d10b14`, tested by [Run Tests `35150666775`](https://github.com/ydixken/pgcopydb/actions/runs/35150666775) and [Nightly Tests `35150664335`](https://github.com/ydixken/pgcopydb/actions/runs/35150664335).
This bootstrap recovery does not repair interrupted index builds, eviction damage, lost established-stream CDC files, or arbitrary corrupt metadata.

[Fork PR #12](https://github.com/ydixken/pgcopydb/pull/12), merged as `22e29c3`, adds partition topology checks to schema and data comparison.
Data comparison scans each selected storage leaf once; see [Partitioned tables](../../docs/operations/verification.md#partitioned-tables) for supported topologies and filter scope.
The merged commit passed [Run Tests `37177374540`](https://github.com/ydixken/pgcopydb/actions/runs/37177374540) and [Nightly Tests `37177376486`](https://github.com/ydixken/pgcopydb/actions/runs/37177376486).

Three more fork PRs, merged up to `7fddd6f`, fix cases where the target silently diverged from the source:

1. [Fork PR #15](https://github.com/ydixken/pgcopydb/pull/15) sets `row_security` to `off` on source, target, apply and `compare data` sessions, as pg_dump does.
   A table whose policies apply to the migration role now fails the copy with SQLSTATE 42501 instead of copying only the visible rows.
2. [Fork PR #16](https://github.com/ydixken/pgcopydb/pull/16) restores `REPLICA IDENTITY USING INDEX` on the target after post-data; before, those tables arrived with `REPLICA IDENTITY DEFAULT`.
   It also adds the new catalog column when it opens a work directory written by an older pgcopydb, so a retry on an upgraded runner resumes instead of failing with `no such column: i.isreplident`.
   Such a resumed run still leaves those tables at `REPLICA IDENTITY DEFAULT`.
3. [Fork PR #14](https://github.com/ydixken/pgcopydb/pull/14) applies each UPDATE or DELETE on a `REPLICA IDENTITY FULL` table without a key to one row, through `(tableoid, ctid)`.
   Before, a change to one of several identical rows changed all of them on the target.

The merged commit passed [Run Tests `37383701991`](https://github.com/ydixken/pgcopydb/actions/runs/37383701991) and [Nightly Tests `37383705906`](https://github.com/ydixken/pgcopydb/actions/runs/37383705906).

[Fork PR #17](https://github.com/ydixken/pgcopydb/pull/17), merged as `972e221`, fixes a misleading error on `--resume`.
When pgcopydb cannot read the previous run's catalog, for example `[SQLite] disk I/O error` on a full work volume, it used to exit with `Option --resume requires option --not-consistent`, although the retry passes that flag.
It now exits with `Failed to check options against the previous run, see above for details`, after the line that names the read error.
The merged commit passed [Run Tests `37409560033`](https://github.com/ydixken/pgcopydb/actions/runs/37409560033) and [Nightly Tests `37409562393`](https://github.com/ydixken/pgcopydb/actions/runs/37409562393).

[Fork PR #18](https://github.com/ydixken/pgcopydb/pull/18), merged as `93eda1d`, fixes two cases on a `REPLICA IDENTITY FULL` table without a key.
With `test_decoding`, the old row of an UPDATE or DELETE leaves out its NULL columns, so the one-row match from #14 compared fewer columns than the row has and could change a row that differs only in a NULL column.
pgcopydb now adds each missing column back as NULL and matches it with `IS NULL`; generated columns stay out of the match.
Under every plugin, a change whose old row is all NULL became a statement without parameters, which apply skipped, so the target kept the row; apply now runs it.
The merged commit passed [Run Tests `37476971179`](https://github.com/ydixken/pgcopydb/actions/runs/37476971179) and [Nightly Tests `37476976824`](https://github.com/ydixken/pgcopydb/actions/runs/37476976824).

Four fork PRs on top of `93eda1d` fix follow cases where the target lost committed source changes without an error, while the target replication origin still reached endpos:

1. [Fork PR #19](https://github.com/ydixken/pgcopydb/pull/19) transforms transactions in commit order.
   Before, a transaction that began on the source before another one committed was skipped, or apply stopped with exit 12 when it was the last commit before endpos ([#356](https://github.com/ydixken/pgcopydb-operator/issues/356)).
   After a restart, apply now takes the unapplied transactions in replay.db in commit order, where it skipped one of them before, and it drops the part of a transaction that a killed apply left there, where the resumed run failed on a duplicate key.
2. [Fork PR #20](https://github.com/ydixken/pgcopydb/pull/20) replays every table of a multi-table `TRUNCATE` in one statement, with `RESTART IDENTITY` when the source used it.
   Before, `pgoutput` truncated only the first table ([#358](https://github.com/ydixken/pgcopydb-operator/issues/358)), and a `TRUNCATE` of tables linked by a foreign key stopped apply with exit 12.
   With `wal2json`, pgcopydb still truncates only the last table of the statement and never restarts identity.
3. [Fork PR #21](https://github.com/ydixken/pgcopydb/pull/21) keeps every row of a multi-insert record in output.db, under every plugin.
   A source `COPY` writes one such record per heap page, and all its rows share one LSN, so receive kept only the last row of each page ([#357](https://github.com/ydixken/pgcopydb-operator/issues/357)).
4. [Fork PR #23](https://github.com/ydixken/pgcopydb/pull/23) sends the origin setup and the `COMMIT` of each data transaction as one query, and moves the origin back when the target refuses that `COMMIT` and the connection stays up.
   On PostgreSQL 16 and later, a transaction that aborts after the setup still advances the origin, so the next run skipped a transaction the target never committed.
   A target backend terminated after the origin setup and before the `COMMIT` record is written can still leave the origin advanced, as can a `COMMIT` that breaks the connection.

[Fork PR #22](https://github.com/ydixken/pgcopydb/pull/22) changes a fork test only: it waits for the follow snapshot instead of sleeping one second.
The merge of #23, `bb8dbfc`, passed [Run Tests `37852957788`](https://github.com/ydixken/pgcopydb/actions/runs/37852957788) and [Nightly Tests `37852960601`](https://github.com/ydixken/pgcopydb/actions/runs/37852960601).

[Fork PR #24](https://github.com/ydixken/pgcopydb/pull/24), merged as `2aa91e7`, stops receive from freeing the `COPY_OUT` result twice ([#362](https://github.com/ydixken/pgcopydb-operator/issues/362)).
When the walsender closed the connection after receive reached endpos and before it sent CopyDone, for example through `wal_sender_timeout`, receive aborted with `free(): double free detected in tcache 2` and follow exited 12.
Receive now reconnects and stops at endpos.
The merged commit passed [Run Tests `37886654042`](https://github.com/ydixken/pgcopydb/actions/runs/37886654042) and [Nightly Tests `37886656126`](https://github.com/ydixken/pgcopydb/actions/runs/37886656126).

[Fork PR #25](https://github.com/ydixken/pgcopydb/pull/25), merged as `c682dce`, stops a failed `IDENTIFY_SYSTEM` from finishing the source connection twice ([#364](https://github.com/ydixken/pgcopydb-operator/issues/364)).
When the source ended the walsender while receive reconnected, receive aborted with `free(): invalid pointer` and follow ended the attempt.
Receive now exits with the source error (code 6), and the next attempt resumes.
The PR also clears two leaked results on the replication path.
The merged commit passed [Run Tests `37893940302`](https://github.com/ydixken/pgcopydb/actions/runs/37893940302) and [Nightly Tests `37893942845`](https://github.com/ydixken/pgcopydb/actions/runs/37893942845).

[Fork PR #26](https://github.com/ydixken/pgcopydb/pull/26), merged as `f9b328b`, sends receive status within half of the source `wal_sender_timeout` ([#369](https://github.com/ydixken/pgcopydb-operator/issues/369)).
Receive used to send status every 10 seconds, so with a timeout below that a receive that fell behind lost every session before it reported a flush position, and follow resent the same WAL from a frozen `confirmed_flush_lsn`.
The default timeout of 60s keeps the 10 second interval.
The PR head passed [Run Tests `38066109887`](https://github.com/ydixken/pgcopydb/actions/runs/38066109887) and [Nightly Tests `38066111693`](https://github.com/ydixken/pgcopydb/actions/runs/38066111693).

Fork PRs [#27](https://github.com/ydixken/pgcopydb/pull/27), [#28](https://github.com/ydixken/pgcopydb/pull/28), [#29](https://github.com/ydixken/pgcopydb/pull/29) and [#30](https://github.com/ydixken/pgcopydb/pull/30), merged as `d87541f`, `9c6f96b`, `2ec35f3` and `baa94ee`, raise follow throughput.
#27 wakes apply without waiting on the receive pipe after a pass that made progress.
#28 runs the replay database at SQLite `synchronous=NORMAL` with indexes for its lookups, and writes the sentinel `replay_lsn` at most once a second.
#29 commits receive output in groups.
#30 commits up to 100 source transactions in one target transaction, which `spec.follow.applyGroupTransactions` sets through `PGCOPYDB_APPLY_GROUP_TXNS`.
[Performance tuning](../../docs/operations/performance.md#follow-receive-and-apply) has the measurements.
The merged commit `baa94ee` passed [Run Tests `38163150329`](https://github.com/ydixken/pgcopydb/actions/runs/38163150329) and [Nightly Tests `38163152578`](https://github.com/ydixken/pgcopydb/actions/runs/38163152578).

> [!warning]
> Each apply group waits for target WAL durability before apply progress advances.
> With `applyGroupTransactions: 1` that is every source transaction, which raises latency for workloads with many small transactions.
> A shutdown request does not guarantee that all received work was applied; interrupted work may need resume from the target replication origin.

[Fork PR #31](https://github.com/ydixken/pgcopydb/pull/31), merged as `944abcc`, keeps apply on a closed `output.db` while it still holds committed work ([#376](https://github.com/ydixken/pgcopydb-operator/issues/376)).
While streaming without endpos, apply took a pass that handed over only a keepalive for a drained file, and when receive had already closed that file, apply moved to the next one and never applied the transactions after the keepalive.
It takes apply falling behind receive across a file rotation, as with a backlog after a long clone.
Apply now moves to the next file only when the current one holds no complete transaction left to apply, with or without endpos.
The PR head `6163b21`, whose tree the merge commit shares, passed [Run Tests `38575795318`](https://github.com/ydixken/pgcopydb/actions/runs/38575795318), and `d1f9b96`, which differs from it only in a test script, passed [Nightly Tests `38571943138`](https://github.com/ydixken/pgcopydb/actions/runs/38571943138).

[Fork PR #32](https://github.com/ydixken/pgcopydb/pull/32), merged as `362a559`, keeps `clone --follow` from copying tables without the replication slot's snapshot ([#378](https://github.com/ydixken/pgcopydb-operator/issues/378)).
Apply replays every change since the slot LSN, but a `--resume --not-consistent` retry copied the tables a failed run left behind under a newer snapshot, so rows written after the slot was created arrived twice and apply stopped on a duplicate key.
A retry that creates the slot now copies under that slot's snapshot, even with `--not-consistent`.
A retry that re-uses a retained slot while tables are still to copy exits with code 3 before it copies any, and its FATAL line starts with `Refusing to resume the copy:`, the prefix the operator matches.
The PR head `51e93c8`, whose tree the merge commit shares, passed [Run Tests `38812705240`](https://github.com/ydixken/pgcopydb/actions/runs/38812705240), and `682c046`, which differs from it only in the wording of an INFO line, the docs and a test script, passed [Nightly Tests `38805141011`](https://github.com/ydixken/pgcopydb/actions/runs/38805141011) on a rerun after `cdc-resend-after-reconnect` failed once on PG 16.

[Fork PR #33](https://github.com/ydixken/pgcopydb/pull/33), merged as `bec4ebb`, sets server-side TCP keepalives on the target sessions pgcopydb opens itself ([#381](https://github.com/ydixken/pgcopydb-operator/issues/381)).
When a runner died and its connection close never reached the target, as when its pod and the pod's network went away together, the target backends kept waiting on it with their table locks for about two hours, until the kernel keepalive defaults ended them.
A start-over's `DROP TABLE ... CASCADE` waited behind them for that long and logged nothing.
Each target connection now sets `tcp_keepalives_idle` and `tcp_keepalives_interval` to 10 and `tcp_keepalives_count` to 6 with `SET`, so the target ends such a session within about 70 seconds, the bound the operator's own connections use.
The `pg_dump` and `pg_restore` sessions and the session in which `pgcopydb compare` reads the target's catalogs do not get these settings, and behind a connection pooler they cover only the hop from the pooler to the target.
The PR head `56b3998`, whose tree the merge commit shares, passed [Run Tests `38843103198`](https://github.com/ydixken/pgcopydb/actions/runs/38843103198), and `2301ce6`, which differs from it only in the docs and a test script, passed [Nightly Tests `38838202341`](https://github.com/ydixken/pgcopydb/actions/runs/38838202341) on a rerun after `cdc-copy-multi-insert` failed once on PG 17 while building its source image.

[Fork PR #34](https://github.com/ydixken/pgcopydb/pull/34), merged as `4c61e97`, keeps every row of a split table across a `--resume` without `--all-databases`.
A resume truncated every split table and then skipped the parts an earlier attempt had recorded done, so the retry exited 0 without the rows of those parts.
A resume now keeps a split table whose parts were all copied and builds its indexes once.
When only some parts were copied, it truncates the table and copies every part again.
It runs a table's `VACUUM` at most once across resumes, where a table without indexes whose `VACUUM` a killed run had started failed the next resume with exit code 12.
If the failed one had built every index, the resume after it skipped the data phase and exited 0, so a table whose `VACUUM` the killed run had not finished was never analyzed.
It also drops the index rows a killed run left unfinished, so a resume in a fresh pod, where process IDs start over, no longer refuses an index that one of those rows names.
The `--all-databases` resume never truncated split tables, and #34 left it so: it copied again only the parts not recorded done, and copied a part twice when the run died between its `COPY` and that record.
The PR head `4c2e8e3`, whose tree the merge commit shares, passed [Run Tests `39636487051`](https://github.com/ydixken/pgcopydb/actions/runs/39636487051) and [Nightly Tests `39636520942`](https://github.com/ydixken/pgcopydb/actions/runs/39636520942).

[Fork PR #35](https://github.com/ydixken/pgcopydb/pull/35), merged as `587a2bb`, resets each database's resume state before an `--all-databases` copy, as a single-database resume does.
A retry after a kill during a split table's index or constraint build now builds them, where every retry failed with exit code 12 on `relation "..." already exists`; a constraint that the killed run had added without recording it still stopped every retry until #38 (below).
A retry after a kill during a split table's copy truncates it and copies every part again, where it could copy a part twice or keep rows that the source had changed since.
It also drops the `COPY` and index rows that a killed run left unfinished in each database, so a retry in a fresh pod, where process IDs start over, no longer refuses a table or index that one of those rows names.
A resume also builds the constraints of a table whose constraint builder died, with or without `--all-databases`, unless the target already held one of them that the killed run had added without recording it.
The merge commit passed [Run Tests `39718723530`](https://github.com/ydixken/pgcopydb/actions/runs/39718723530) and [Nightly Tests `39718726071`](https://github.com/ydixken/pgcopydb/actions/runs/39718726071).

[Fork PR #36](https://github.com/ydixken/pgcopydb/pull/36), merged as `ab522c1`, copies large objects and the user rows of extension configuration tables under `--all-databases`, which never copied them.
The `postgres` database's rows are copied too, which with `pg_cron` are its jobs in `cron.job` and their history in `cron.job_run_details`.
A single-database resume now finishes a large-object or extension-data step that an earlier run started, where it skipped both when the tables, indexes and sequences were already done, and then exited 0.
It creates a large object missing on the target on every server version, cuts a re-copied object to its source length, and stops the large-object supervisor when a worker fails, where the run hung once every worker had failed with more objects left than the queue holds.
It raises pgcopydb's limit of SysV slots from 16 to 32, because the large-object supervisor's queue did not fit in 16 on an `--all-databases` resume.
The merge commit passed [Run Tests `39780666342`](https://github.com/ydixken/pgcopydb/actions/runs/39780666342) and [Nightly Tests `39780670337`](https://github.com/ydixken/pgcopydb/actions/runs/39780670337).

[Fork PR #37](https://github.com/ydixken/pgcopydb/pull/37), merged as `d7547b5`, formats a JSON log message of any length, where one over 2047 bytes aborted the process with `stack smashing detected` and left its SysV objects behind.
Under `--all-databases` it frees a SysV slot when its queue or semaphore is removed, where each Phase I worker kept 5 slots for every database it handled.
`0.18.112.g4c61e97` failed every attempt in Phase I from five databases on at `--table-jobs 4`, counting `postgres`, and #36's limit of 32 moved that point without removing it: a clone of 28 databases still failed on both attempts.
It finds an existing role whose name needs quoting, where a run that copies roles failed on `role "..." already exists` whenever the target already had that role, every retry included.
It no longer cuts a role's quoted name of 64 bytes or more, whose `CREATE ROLE` arrived broken even at a target without the role.
The merge commit passed [Run Tests `39832973214`](https://github.com/ydixken/pgcopydb/actions/runs/39832973214) and [Nightly Tests `39832977832`](https://github.com/ydixken/pgcopydb/actions/runs/39832977832).

[Fork PR #38](https://github.com/ydixken/pgcopydb/pull/38), merged as `d4a2db1`, asks the target before it adds a constraint that has no done time.
When the table already has a constraint of that name with the same `pg_get_constraintdef()` text as the source's, the resume skips the `ALTER TABLE` and records the constraint as done, where every resume failed with exit code 12 on `relation "..." already exists` or `index "..." is already associated with a constraint`.
A killed run's `ALTER TABLE` keeps running on the target and commits with the server default `client_connection_check_interval`, so that failure followed a kill at any point of the `ALTER TABLE`, not only one between its commit and its record.
When the two texts differ, the resume stops with an error that prints both.
The merge commit passed [Run Tests `39909400610`](https://github.com/ydixken/pgcopydb/actions/runs/39909400610) and [Nightly Tests `39909403376`](https://github.com/ydixken/pgcopydb/actions/runs/39909403376).

[Fork PR #39](https://github.com/ydixken/pgcopydb/pull/39), merged as `b42f560`, adds `--defer-indexes`: with it, `pgcopydb clone` copies the data of every table before it builds any index or constraint or runs any `VACUUM ANALYZE`.
It then queues each table's indexes, or its `VACUUM` when it has none, largest table first.
No index build then competes with a `COPY` on the target, and an attempt whose `COPY` fails builds no index.
If the process that queues that work, or the index or `VACUUM` supervisor, dies while work is still queued, the run ends with an error instead of hanging.
Without `--all-databases`, when a run with the option is killed after every index and constraint is built, the deferred phase of its resume builds no index and runs only the `VACUUM ANALYZE` that the killed run had not finished.
With or without the option, an index or `VACUUM` supervisor that fails before its workers start now ends the run with an error instead of hanging it.
The merge commit passed [Run Tests `40050472559`](https://github.com/ydixken/pgcopydb/actions/runs/40050472559) and [Nightly Tests `40050474613`](https://github.com/ydixken/pgcopydb/actions/runs/40050474613).

[Fork PR #40](https://github.com/ydixken/pgcopydb/pull/40), merged as `86bf908`, makes `pgcopydb compare data` log its progress.
A separate process opens the catalog read-only and logs `compare progress: ` followed by one JSON object when the workers start and then every 10 seconds.
Once every worker has exited, the main process logs one last such line with `"final":true`.
The object counts the planned and compared tables and bytes, the compared rows, and the differing and failed tables, and lists up to 64 tables in flight, oldest first.
A failed checksum query no longer stops its worker: the worker records the table as an `error` row and goes on with the next one, where before the run printed no report at all.
Each `--json` report row gains `status` (`match`, `differ`, `error` or `unchecked`), `bytes` and `durationMs`, and an `error` or `unchecked` row has null checksums.
The command still exits with code 12 when a table differs, failed, or was not compared.
The build canary fails when the binary does not contain the `compare progress: ` text.
The branch head `ef8098e`, whose tree the merge commit keeps, passed [Run Tests `42213776981`](https://github.com/ydixken/pgcopydb/actions/runs/42213776981) and [Nightly Tests `42213780576`](https://github.com/ydixken/pgcopydb/actions/runs/42213780576).

[Fork PR #43](https://github.com/ydixken/pgcopydb/pull/43), merged as `523e489`, makes receive compile its SQLite insert statements once per connection, where it compiled them again for every change.
Apply's two reader statements use the same cache.
On a local drain of a 2.7 GB WAL backlog, receive finished in 79 to 81 seconds against 203 to 206 seconds before, about 2.5 times faster, and spooled the same rows.
The spool format, the SQLite pragmas and the durability do not change.
The PR head `dae371e`, whose tree the merge commit keeps, passed [Run Tests `45258421063`](https://github.com/ydixken/pgcopydb/actions/runs/45258421063) and [Nightly Tests `45258427085`](https://github.com/ydixken/pgcopydb/actions/runs/45258427085).

[Fork PR #44](https://github.com/ydixken/pgcopydb/pull/44), merged as `5fa0950`, adds `--wal-workers N` (`PGCOPYDB_WAL_WORKERS`, 1 to 16) to `pgcopydb clone --follow` and `pgcopydb follow`.
It splits change data capture over N apply streams: each worker has its own replication slot, replication origin and per-table publications, and replays only the tables assigned to it.
`--wal-high-traffic-tables` gives each listed table a worker of its own.
Every worker stops before the first transaction that commits past endpos, so a transaction that spans workers is applied by all of them or by none.
With more than one worker, the foreign keys are created and validated after every worker reaches endpos, and the source MUST run PostgreSQL 13 or later.
With one worker, the default, the behavior and the slot, origin and publication names stay as they were.
The build canary fails when `pgcopydb clone --help` does not list `--wal-workers`.
The PR head `145f09f`, whose tree the merge commit keeps, passed [Run Tests `45381889398`](https://github.com/ydixken/pgcopydb/actions/runs/45381889398) and [Nightly Tests `45381893767`](https://github.com/ydixken/pgcopydb/actions/runs/45381893767).

[Fork PR #45](https://github.com/ydixken/pgcopydb/pull/45), merged as `9d8b660`, makes the post-data restore of `pgcopydb clone --follow` skip the publications that pgcopydb creates on the source.
These are the automatic publication, or the per-table publications `<slot>_t<oid>` with more than one WAL worker.
Before, the restore copied them to the target, where nothing dropped them: the operator's release E2E found 18 `_t<oid>` publications on the target after the WAL workers spec.
The dump step reads these publications in the same snapshot and records their archive entries, and post-data leaves out those entries.
A publication that `--publication` names belongs to the user and is restored, as is every other publication of the source.
The PR head `49c2be0`, whose tree the merge commit keeps, passed [Run Tests `45413891697`](https://github.com/ydixken/pgcopydb/actions/runs/45413891697) on its third attempt, after two runner gdb failures in `cdc-pgoutput-resume`, and [Nightly Tests `45413899274`](https://github.com/ydixken/pgcopydb/actions/runs/45413899274).

[Fork PR #47](https://github.com/ydixken/pgcopydb/pull/47), merged as `e8eec0f`, makes apply compile its seven per-transaction SQLite statements one time for each database handle and reuse them.
Before, apply prepared them again for every transaction that it read, stored or replayed.
On the fork benchmark harness, apply on workload A went from 279.7 s to 136.3 s (median of five runs, 2.05x), and apply on workload B was 1.25x faster.
[Fork PR #46](https://github.com/ydixken/pgcopydb/pull/46) adds that harness under `tests/bench-cdc` and changes no product code.
The #47 PR head `203ab5f` passed [Run Tests `45705698285`](https://github.com/ydixken/pgcopydb/actions/runs/45705698285) and [Nightly Tests `45705702638`](https://github.com/ydixken/pgcopydb/actions/runs/45705702638) on their second attempt; the merge commit adds only the #46 harness to that tree.

[Fork PR #51](https://github.com/ydixken/pgcopydb/pull/51) adds `--follow-mode` (`PGCOPYDB_FOLLOW_MODE`, `sqlite` or `performance`) to `pgcopydb clone --follow`, `pgcopydb follow` and the `stream` commands.
In `sqlite` mode, the default, receive stores every change in `output.db` and the behavior stays as it was.
In `performance` mode, receive writes a raw change spool and one worker applies from it in commit order.
That mode needs `--plugin pgoutput` and one WAL worker.
We measured both modes with the published runner images of v0.26.0 and v0.29.0 on workload A of that harness.
Apply took 287.1 s in `sqlite` mode on v0.26.0, 139.9 s in `sqlite` mode on v0.29.0, and 23.7 s in `performance` mode on v0.29.0, each the median of five runs.
[Performance tuning](../../docs/operations/performance.md#what-we-measured-with-the-release-images) has the setup, the ranges and the conservative ratios.
A work directory records the mode that started it, and a run with the other mode is refused rather than resumed.
The build canary fails when `pgcopydb clone --help` does not list `--follow-mode`, and when the binary does not hold the refusal prefix that the operator matches.
The pin also carries [#48](https://github.com/ydixken/pgcopydb/pull/48), [#49](https://github.com/ydixken/pgcopydb/pull/49), [#50](https://github.com/ydixken/pgcopydb/pull/50) and [#54](https://github.com/ydixken/pgcopydb/pull/54), which landed on `v0.18-fixes` after `e8eec0f`.
[#57](https://github.com/ydixken/pgcopydb/pull/57) creates a foreign key that rows of the target violate `NOT VALID`, or leaves it out where Postgres refuses that, and reports it in `schema/fkeys-violated.json` instead of failing post-data; the build canary fails when the binary does not hold that file name.
[#58](https://github.com/ydixken/pgcopydb/pull/58) finishes that handling: only `42809` falls through to "not created", every other SQLSTATE fails the run, `--all-databases` reads its per-database reports, a constraint created by hand clears the report because the verdict reads `pg_constraint` rather than the report, a key the target holds `NOT VALID` no longer counts as present, and a key no pass created exits 122 after logging `Foreign key not created: `.
The build canary fails when the binary does not hold that prefix, which the operator matches to fail the run.
[#62](https://github.com/ydixken/pgcopydb/pull/62) adds `--skip-fk-validation`, which creates every foreign key `NOT VALID` rather than only the ones that rows of the target violate, and reports them in `schema/fkeys-unvalidated.json` with one summary line.
Where PostgreSQL refuses `NOT VALID`, as on a partitioned table before PostgreSQL 18, the key is created with its scan.
The build canary fails when `pgcopydb clone --help` does not list the option, and when the binary does not hold that file name.
This pin is what [`clone.skip: [foreignKeyValidation]`](../../docs/configuration.md#foreign-keys-without-the-validation-scan) needs: preflight refuses an image whose `clone --help` lacks the flag, so an older pin reports the gap instead of running the scan the entry asked it to drop.
#62 also adds the `fk-validation-skip` test, which covers both directions and passed on PostgreSQL 16 and 18 on the pinned head `9dce9c8`.

The manager and chart allow `0.18.396.g9dce9c8`, `0.18.379.g85d487d`, `0.18.363.g7e51038`, `0.18.357.gbed9234`, `0.18.168.ge8eec0f`, `0.18.159.g9d8b660`, `0.18.157.g5fa0950`, `0.18.144.g86bf908`, `0.18.136.gb42f560`, `0.18.132.gd4a2db1`, `0.18.129.gd7547b5`, `0.18.112.g4c61e97`, `0.18.109.gbec4ebb`, `0.18.104.g362a559`, `0.18.98.g944abcc`, `0.18.94.gbaa94ee`, `0.18.76.gf9b328b`, `0.18.74.gc682dce`, `0.18.72.g2aa91e7`, `0.18.70.gbb8dbfc`, `0.18.39.g93eda1d`, `0.18.36.g972e221`, `0.18.34.g7fddd6f`, `0.18.22.g22e29c3`, `0.18.15.gea2dc96`, `0.18.13.g4873c18`, `0.18.10.gaadc4bf`, and `0.18.5.ge37d2bd` to run the catalog progress poll.
We keep all twenty-seven older versions so upgrading the operator does not suppress counters for existing workers.
Version `0.18.168.ge8eec0f` has the #47 apply statement cache but not the #51 follow modes.
Version `0.18.379.g85d487d` has the #58 hardening but not the #62 `--skip-fk-validation` option.
Version `0.18.363.g7e51038` has the #57 foreign key handling but not the #58 hardening of it.
Version `0.18.357.gbed9234` has the #51 follow modes but fails post-data on a foreign key that rows of the target violate.
Version `0.18.159.g9d8b660` has the #45 publication skip but not the #47 apply statement cache.
Version `0.18.157.g5fa0950` has the #43 statement cache and the #44 WAL workers but not the #45 publication skip.
Version `0.18.144.g86bf908` has the #40 compare progress lines but neither the #43 statement cache nor the #44 WAL workers.
Version `0.18.136.gb42f560` has the #39 `--defer-indexes` option but not the #40 compare progress lines.
Version `0.18.132.gd4a2db1` has the #38 constraint fix but not the #39 `--defer-indexes` option.
Version `0.18.129.gd7547b5` has the fixes from #35, #36 and #37 but not the #38 constraint fix.
Version `0.18.112.g4c61e97` has the #34 split-table resume fix but none of the fixes from #35, #36 and #37.
Version `0.18.109.gbec4ebb` has the #33 target keepalives but not the #34 split-table resume fix.
Version `0.18.104.g362a559` has the #32 snapshot fix but not the #33 target keepalives.
Version `0.18.98.g944abcc` has the #31 `output.db` fix but not the #32 snapshot fix.
Version `0.18.94.gbaa94ee` has the throughput changes from #27 to #30 but not the #31 `output.db` fix.
Version `0.18.76.gf9b328b` has the #26 status interval fix but none of the throughput changes from #27 to #30.
Version `0.18.74.gc682dce` has the #25 reconnect fix but not the #26 status interval fix.
Version `0.18.72.g2aa91e7` has the #24 receive fix but not the #25 reconnect fix.
Version `0.18.70.gbb8dbfc` has the four follow fixes but not the #24 receive fix.
Version `0.18.39.g93eda1d` has the #18 fixes but not the four fixes from #19, #20, #21 and #23.
Version `0.18.36.g972e221` has the `--resume` error fix but not the #18 fixes.
Version `0.18.34.g7fddd6f` has the three fixes above but not the `--resume` error fix.
Version `0.18.22.g22e29c3` has partition comparison but none of the three fixes, and `0.18.15.gea2dc96` has neither.
Version `0.18.13.g4873c18` provides certified idle keepalive feedback but not the missing-sentinel bootstrap recovery.
Neither `0.18.10.gaadc4bf` nor `0.18.5.ge37d2bd` provides certified idle keepalive feedback.
This allowlist does not select or upgrade worker images.

Once an upstream release includes the required runtime fixes above, return to PGDG: swap `libgc1` for the `pgcopydb` package in the install line, drop the `COPY --from=pgcopydb` line, and update the version assertions and progress allowlists together.
`images/pgcopydb-builder` can then go away entirely.

The image runs as the non-root user `runner` (uid 65532) with `/work` as the working directory, where Jobs mount the migration work volume.
No credentials are baked in: pgcopydb reads `PGCOPYDB_SOURCE_PGURI`, `PGCOPYDB_TARGET_PGURI`, and `PGPASSFILE` from the Job's environment.
The entrypoint is empty, so the Job supplies the full command (`pgcopydb clone`, `pgcopydb follow`, and so on).

## Why it removes packages

Debian ships no fixed version for most of what a scanner reports here, so patching cannot help.
Removal can, for the parts a migration never executes:

| | findings | critical | high |
|---|---|---|---|
| stock trixie install | 241 | 16 | 30 |
| perl removed | 177 | 0 | 14 |
| plus util-linux, login, gzip | 92 | 0 | 3 |

perl accounted for every critical.
It arrives as a dependency of `postgresql-client-common`, whose only contribution is the pg_wrapper perl scripts in `/usr/bin`; `PATH` already prefers the real binaries in `/usr/lib/postgresql/18/bin`, so purging it removes a scripting language the image never runs.
util-linux, `login` and gzip are likewise untouched by any migration.

The three that stay are needed: `libacl1` because GNU sed links it, `libtinfo6` and `ncurses-base` because psql links readline.
An earlier attempt purged libacl1 as well and broke sed outright, which the build canary caught.

The removals happen inside the same `RUN` as the install.
Files deleted in a later layer still occupy the earlier one, so splitting them would leave the image the same size; done in one layer it drops from 176 MB to 122 MB.

`dpkg --purge --force-depends --force-remove-essential --force-remove-protected` leaves a package database that no longer satisfies its own dependencies.
In an image that never runs apt again this is inert, but anything added later that expects perl or util-linux will not work.

## Why not Alpine or Wolfi

Both were built, measured and rejected.

**Alpine** reported zero findings at 37 MB and does not work.
pgcopydb's CLI relies on GNU `getopt_long` permuting argv, which is what lets `pgcopydb clone --dir /work --not-consistent` parse options written after the subcommand.
musl's getopt does not permute; every worker Job died with `pgcopydb: unrecognized option: dir` and the migration burned its backoff limit without touching a database.
Upstream fixed the Alpine *build* in [dimitri/pgcopydb#193](https://github.com/dimitri/pgcopydb/pull/193), which says nothing about runtime argument handling.

**Wolfi** is glibc and worked correctly, at zero findings and 111 MB.
It was rejected because `cgr.dev` images sit behind Chainguard's catalog tiers, where the public tier serves only `:latest`, so the base would be a dependency on a vendor's pricing terms.
Wolfi's packages are Apache-2.0, but the images are a product.

Staying on Debian keeps glibc, a free base, and metadata for the retained packages, so a scanner can enumerate them despite the purged dependencies.
A `scratch` image assembled from copied binaries would also report near zero, while still containing openssl, krb5 and readline.

## Canary

The build-time canary checks the pinned pgcopydb build, client 18, GNU sed, GNU `timeout`, getopt argument permutation, and the absence of perl after package purging.
Progress sampling requires GNU `timeout` with `--signal=TERM --kill-after=1s 6s`; custom runners MUST provide this command as well as psql 18 or later, which the preflight's PgBouncer check needs.
A custom runner for `spec.follow.mode: performance` MUST list `--follow-mode` in `pgcopydb clone --help`, because preflight refuses the Migration otherwise.
The canary executes that `timeout` invocation after purging, because a missing timeout command would suppress all database progress readings.
The base image is pinned by tag and digest, and Renovate bumps both together.
