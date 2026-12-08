# API Reference

## Packages
- [pgcopydb-operator.io/v1beta1](#pgcopydb-operatoriov1beta1)


## pgcopydb-operator.io/v1beta1

Package v1beta1 contains API Schema definitions for the  v1beta1 API group.

### Resource Types
- [Migration](#migration)



#### CloneOptions



CloneOptions maps the pgcopydb clone surface. All fields are optional; a zero
value means the operator decides, which for most fields is pgcopydb's own default.
It overrides three: tableJobs follows the worker's CPU request, and
splitTablesLargerThan and splitMaxParts turn on same-table concurrency. See docs/configuration.md.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `mode` _string_ | mode selects how the base copy runs. Unset or pgcopydb is the logical copy<br />with pgcopydb. proxy copies the data directory of a stopped cluster through<br />a relay and takes its settings from spec.proxy. Immutable. |  | Enum: [pgcopydb proxy] <br />Optional: \{\} <br /> |
| `allDatabases` _boolean_ | allDatabases clones the whole instance, including postgres, and creates missing target databases; roles are implied.<br />Both connections must name a maintenance database and use superuser roles.<br />Filters and skips apply to every database; job counts are global across databases.<br />Immutable: retries and compares reuse the work directory this mode lays out. |  | Optional: \{\} <br /> |
| `tableJobs` _integer_ | tableJobs is the number of concurrent table COPY workers (pgcopydb<br />--table-jobs). Unset follows the worker's CPU request, minimum four. Each<br />job also gets a concurrent VACUUM ANALYZE backend on the target, so N<br />here means up to 2N target connections while the copy runs, unless<br />deferIndexes moves the vacuum pool after it. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `indexJobs` _integer_ | indexJobs is the number of concurrent CREATE INDEX workers (--index-jobs).<br />Unset leaves pgcopydb's default of four. Size it against the TARGET, not<br />the worker: pgcopydb sets maintenance_work_mem to 1GB per index worker,<br />overriding the server's own setting, so four jobs authorise 4GB there. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `restoreJobs` _integer_ | restoreJobs is pg_restore --jobs (--restore-jobs); 0 follows indexJobs. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `largeObjectsJobs` _integer_ | largeObjectsJobs is the number of concurrent large-object workers. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `splitTablesLargerThan` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | splitTablesLargerThan enables same-table concurrency for tables at or<br />above this size (--split-tables-larger-than), rendered to bytes. Unset<br />defaults to 512Mi. Splitting needs a single-column integer key, or it<br />falls back to ctid ranges. See docs/operations/performance.md. |  | Optional: \{\} <br /> |
| `splitMaxParts` _integer_ | splitMaxParts caps the number of parts per table (--split-max-parts).<br />Unset defaults to 8, so a very large table cannot fan out into hundreds<br />of parts and catalog rows. |  | Minimum: 0 <br />Optional: \{\} <br /> |
| `estimateTableSizes` _boolean_ | estimateTableSizes bases split decisions on pg_class page-count estimates<br />instead of exact size queries (--estimate-table-sizes). To refresh those,<br />pgcopydb first runs vacuumdb --analyze-only (with tableJobs workers) on<br />the SOURCE; add "analyze" to skip to leave the source untouched. |  | Optional: \{\} <br /> |
| `dropIfExists` _boolean_ | dropIfExists issues pg_restore --clean --if-exists on the target. A live<br />migration needs it to start over after pgcopydb refuses to resume its copy;<br />without it, the Migration fails terminally as SnapshotLost. |  | Optional: \{\} <br /> |
| `startOver` _string_ | startOver selects what happens when a live migration's copy snapshot is<br />lost and dropIfExists lets the next attempt start the copy over. Automatic,<br />the default when unset, starts over at once. Manual holds the next attempt<br />(RetryHeld, reason StartOverApprovalRequired) until startOverApprovedAttempt<br />names it, so a person decides between a start-over and deleting the Migration. |  | Enum: [Automatic Manual] <br />Optional: \{\} <br /> |
| `startOverApprovedAttempt` _integer_ | startOverApprovedAttempt approves one start-over under startOver Manual: the<br />attempt with this number may start the copy over. The RetryHeld message names<br />the number to set. Other attempts stay held. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `roles` _boolean_ | roles copies roles before the clone (--roles). Needs superuser on the<br />source unless noRolePasswords is also set. |  | Optional: \{\} <br /> |
| `noRolePasswords` _boolean_ | noRolePasswords dumps roles without passwords (--no-role-passwords),<br />avoiding the superuser requirement of roles, but not of allDatabases. |  | Optional: \{\} <br /> |
| `noOwner` _boolean_ | noOwner skips ALTER OWNER on restore (--no-owner). |  | Optional: \{\} <br /> |
| `ownerAfterRestore` _string_ | ownerAfterRestore hands the restored objects to this role once the worker<br />has finished. Needs noOwner: true, or pg_restore assigns the source owners<br />and the handover covers only part of the schema. Immutable.<br />The operator quotes the name as an identifier, so give it unquoted.<br />See docs/reference/prerequisites.md. |  | MaxLength: 63 <br />MinLength: 1 <br />Pattern: `^[^"\x00-\x1F\x7F]+$` <br />Optional: \{\} <br /> |
| `noACL` _boolean_ | noACL skips GRANT/REVOKE on restore (--no-acl). |  | Optional: \{\} <br /> |
| `noComments` _boolean_ | noComments skips COMMENT statements (--no-comments). |  | Optional: \{\} <br /> |
| `noTablespaces` _boolean_ | noTablespaces skips tablespace selection (--no-tablespaces). |  | Optional: \{\} <br /> |
| `useCopyBinary` _boolean_ | useCopyBinary uses COPY WITH (FORMAT BINARY) (--use-copy-binary), on by<br />default. pgcopydb falls back to text for any table with a column whose<br />binary encoding is not safe, so the choice is per table. Set it false to<br />force text everywhere. See docs/operations/performance.md. | true | Optional: \{\} <br /> |
| `failFast` _boolean_ | failFast stops the whole run on the first failed child (--fail-fast). |  | Optional: \{\} <br /> |
| `deferIndexes` _boolean_ | deferIndexes builds indexes, constraints and VACUUM ANALYZE once every table is<br />copied (--defer-indexes), so the copy runs without index builds on the target and<br />the clone takes longer. Immutable. Preflight checks the runner's pgcopydb help<br />for the flag. See docs/operations/performance.md. |  | Optional: \{\} <br /> |
| `failOnForeignKeyViolation` _boolean_ | failOnForeignKeyViolation fails the run on the first foreign key that<br />rows already on the target violate (PGCOPYDB_FAIL_ON_FK_VIOLATION).<br />By default pgcopydb goes on and lists every such foreign key in<br />schema/fkeys-violated.json on the work volume: one it can create<br />NOT VALID stays on the target and the run succeeds, and one that<br />PostgreSQL refuses NOT VALID for (a partitioned table before PostgreSQL<br />18) is left off the target and ends the run with an error that a retry<br />alone cannot fix, because the source still holds the rows that violate<br />the key. Either way the operator sets the ForeignKeysViolated condition.<br />Set this before the first attempt: a resume after a tolerated run passes<br />anyway, because pgcopydb skips a constraint that already exists.<br />Admission rejects it beside the foreignKeyValidation skip entry, which<br />refuses the scan this field reacts to. See docs/operations/live-migration.md. |  | Optional: \{\} <br /> |
| `skip` _[SkipOption](#skipoption) array_ | skip lists base-copy sections to skip. |  | Enum: [largeObjects extensions extensionComments collations vacuum analyze dbProperties ctidSplit foreignKeyValidation] <br />Optional: \{\} <br /> |
| `filters` _[Filters](#filters)_ | filters is rendered to the pgcopydb --filters INI file. |  | Optional: \{\} <br /> |


#### CloneProgress



CloneProgress carries how far the base copy has got. While the copy runs
the operator counts relations on both databases with psql; pgcopydb's own
`list progress` replaces that wherever it can be read.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `tablesTotal` _integer_ |  |  | Optional: \{\} <br /> |
| `tablesDone` _integer_ |  |  | Optional: \{\} <br /> |
| `indexesTotal` _integer_ |  |  | Optional: \{\} <br /> |
| `indexesDone` _integer_ |  |  | Optional: \{\} <br /> |
| `bytesTotal` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | bytesTotal is the total bytes to copy: the in-scope tables' size on the<br />source, or pgcopydb's own figure once it has answered. |  | Optional: \{\} <br /> |
| `bytesDone` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | bytesDone is the bytes copied so far. |  | Optional: \{\} <br /> |
| `observedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | observedAt is when a live sample last wrote these figures. A failed sample<br />leaves it and them unchanged; pgcopydb's own counts carry none. |  | Optional: \{\} <br /> |


#### ConnectionSecret



ConnectionSecret points at a Secret whose keys hold the parts of a
connection. Key names are remappable; defaults match the common platform
convention (DB, PW, URL, URL_EXTERNAL, USER).



_Appears in:_
- [PostgresConnection](#postgresconnection)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | name is the Secret in the Migration's namespace. |  | MinLength: 1 <br />Required: \{\} <br /> |
| `endpoint` _string_ | endpoint picks which URL key supplies the host when the database key<br />holds a bare name: internal (url key) or external (urlExternal key). | internal | Enum: [internal external] <br />Optional: \{\} <br /> |
| `keys` _[ConnectionSecretKeys](#connectionsecretkeys)_ | keys remaps the Secret key names. |  | Optional: \{\} <br /> |


#### ConnectionSecretKeys



ConnectionSecretKeys names the Secret keys the connection parts come from.



_Appears in:_
- [ConnectionSecret](#connectionsecret)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `database` _string_ | database is a bare database name or a libpq URI that MUST be<br />password-free (the password key carries it); a URI is authoritative for<br />user, host, port, and database name. Values are used literally: special<br />characters need uriSecretRef. | DB | Optional: \{\} <br /> |
| `password` _string_ | password holds the password; projected as a file, never env or argv.<br />The key MUST exist even when the database key holds a URI. | PW | Optional: \{\} <br /> |
| `url` _string_ | url holds the internal hostname, optionally host:port. | URL | Optional: \{\} <br /> |
| `urlExternal` _string_ | urlExternal holds the externally reachable hostname, optionally host:port. | URL_EXTERNAL | Optional: \{\} <br /> |
| `username` _string_ | username holds the role to connect as. | USER | Optional: \{\} <br /> |


#### CutoverMode

_Underlying type:_ _string_

CutoverMode picks who pulls the trigger.

_Validation:_
- Enum: [Manual Automatic]

_Appears in:_
- [CutoverSpec](#cutoverspec)

| Field | Description |
| --- | --- |
| `Manual` | CutoverManual waits for approval and confirmed catch-up.<br /> |
| `Automatic` | CutoverAutomatic cuts over as soon as the migration is caught up.<br /> |


#### CutoverSpec



CutoverSpec controls when replication stops and the migration finalizes.
Cutover means: writes to the source MUST already be stopped, the stream is
frozen at the source's current LSN, drained, and sequences re-synced.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `mode` _[CutoverMode](#cutovermode)_ | mode selects Manual (default) or Automatic cutover. | Manual | Enum: [Manual Automatic] <br />Optional: \{\} <br /> |
| `approved` _boolean_ | approved arms Manual cutover; confirmed catch-up starts it. Mutable.<br />Setting it back to false after cutover started has no effect. |  | Optional: \{\} <br /> |


#### Filters



Filters maps the pgcopydb --filters INI sections. pgcopydb rejects some
combinations (for example include-only-table with exclude-table); those are
enforced by CEL below and surfaced as validation errors.



_Appears in:_
- [CloneOptions](#cloneoptions)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `includeOnlyTables` _string array_ |  |  | Optional: \{\} <br /> |
| `excludeTables` _string array_ |  |  | Optional: \{\} <br /> |
| `includeOnlySchemas` _string array_ |  |  | Optional: \{\} <br /> |
| `excludeSchemas` _string array_ |  |  | Optional: \{\} <br /> |
| `excludeIndexes` _string array_ |  |  | Optional: \{\} <br /> |
| `excludeTableData` _string array_ |  |  | Optional: \{\} <br /> |
| `includeOnlyExtensions` _string array_ |  |  | Optional: \{\} <br /> |
| `excludeExtensions` _string array_ |  |  | Optional: \{\} <br /> |


#### FollowOptions



FollowOptions enables live migration: clone under a replication slot, then
stream and apply changes until cutover (pgcopydb clone --follow).



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `enabled` _boolean_ | enabled turns the migration into a live one. |  | Optional: \{\} <br /> |
| `plugin` _string_ | plugin is the logical decoding plugin (--plugin). | pgoutput | Enum: [pgoutput wal2json test_decoding] <br />Optional: \{\} <br /> |
| `slotName` _string_ | slotName overrides the replication slot name (--slot-name). Empty means a<br />generated name unique to this Migration; set it only when deliberately<br />fanning several migrations out of one source. The pattern is PostgreSQL's<br />own slot-name charset, which the operator relies on when it interpolates it into SQL. |  | MaxLength: 63 <br />Pattern: `^[a-z0-9_]+$` <br />Optional: \{\} <br /> |
| `publication` _string_ | publication names a pre-created publication (--publication); empty lets<br />pgcopydb create and drop its own. |  | Optional: \{\} <br /> |
| `wal2jsonNumericAsString` _boolean_ | wal2jsonNumericAsString makes wal2json emit numeric values as JSON<br />strings (--wal2json-numeric-as-string), preserving precision a JSON<br />number would lose. Only meaningful with plugin wal2json; admission<br />rejects it under any other plugin. |  | Optional: \{\} <br /> |
| `replayNoOpUpdates` _boolean_ | replayNoOpUpdates replays UPDATEs that change no columns<br />(--replay-no-op-updates), needed when target triggers must fire. |  | Optional: \{\} <br /> |
| `applyGroupTransactions` _integer_ | applyGroupTransactions caps how many source transactions apply commits<br />in one target transaction (PGCOPYDB_APPLY_GROUP_TXNS). Unset leaves<br />pgcopydb's default of 100; 1 commits every source transaction on its own. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `mode` _string_ | mode selects how pgcopydb follows changes (PGCOPYDB_FOLLOW_MODE). Unset or<br />sqlite keeps the SQLite spool, and one slot per worker above one worker.<br />performance spools pgoutput as received and applies it on one slot. |  | Enum: [sqlite performance] <br />Optional: \{\} <br /> |
| `holdSnapshot` _boolean_ | holdSnapshot keeps the copy snapshot open in a separate holder Job<br />(pgcopydb snapshot --follow) until the base copy is done. The holder<br />creates the replication slot and its publication, and every worker<br />attempt reads under that snapshot. A suspended or failed worker then<br />resumes the copy (--resume without --not-consistent) instead of starting<br />over. While the holder runs, VACUUM on the source cannot remove rows that<br />the snapshot can still see, also while the Migration is suspended. The<br />holder and the worker share the work volume, so the worker runs on the<br />holder's node. The holder creates the publication without the clone<br />filters, so table and schema filters are not allowed with it. Immutable<br />with follow. See docs/operations/live-migration.md. |  | Optional: \{\} <br /> |
| `walWorkers` _integer_ | walWorkers is the number of parallel CDC streams pgcopydb runs, each with<br />its own replication slot and target replication origin. Unset or 1 keeps<br />the single stream. It reaches pgcopydb as PGCOPYDB_WAL_WORKERS. |  | Maximum: 16 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `highTrafficTables` _string array_ | highTrafficTables lists schema-qualified tables that each get a WAL<br />worker of their own and never share one with each other. |  | MaxItems: 16 <br />items:Pattern: `^[a-z_][a-z0-9_]\{0,62\}\.[a-z_][a-z0-9_]\{0,62\}$` <br />Optional: \{\} <br /> |
| `allowMissingReplicaIdentity` _string array_ | allowMissingReplicaIdentity acknowledges tables the preflight replica-identity audit<br />would otherwise fail on, as schema-qualified names exactly as the preflight prints them<br />("*" covers every offender). UPDATE or DELETE on an acknowledged table still fails on the<br />source at write time, so acknowledge only read-only or insert-only ones. Immutable with follow. |  | Optional: \{\} <br /> |
| `unloggedTables` _[UnloggedTable](#unloggedtable) array_ | unloggedTables acknowledges tables that MUST NOT participate in follow<br />or content verification. SchemaOnly restores an empty table. CopyOnce<br />copies its initial rows, which can become stale before cutover.<br />Tables MUST be ordinary, non-partitioned UNLOGGED source tables.<br />Immutable with follow. See docs/configuration.md. |  | MaxItems: 64 <br />Optional: \{\} <br /> |
| `insertOnlyTables` _string array_ | insertOnlyTables copies the initial rows and follows INSERTs only.<br />UPDATE, DELETE and TRUNCATE are not replicated. The operator excludes<br />these tables from content verification and reports the partial policy.<br />Tables MUST be ordinary, non-partitioned LOGGED source tables.<br />This does not change allowMissingReplicaIdentity. |  | MaxItems: 64 <br />items:Pattern: `^[a-z_][a-z0-9_]\{0,62\}\.[a-z_][a-z0-9_]\{0,62\}$` <br />Optional: \{\} <br /> |
| `maxCatchupLag` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | maxCatchupLag is the replication lag under which the migration counts<br />as caught up (the CaughtUp condition and Automatic cutover trigger). | 16Mi | Optional: \{\} <br /> |


#### ForeignKeyProblem



ForeignKeyProblem is one foreign key that the step did not leave valid.



_Appears in:_
- [ForeignKeyStepStatus](#foreignkeystepstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `key` _string_ | key is the schema-qualified table and the constraint name. |  |  |
| `relation` _string_ | relation is the table or leaf partition of the unit that failed. |  | Optional: \{\} <br /> |
| `outcome` _string_ | outcome is violated (rows of the target violate it), failed (another<br />error or no lock), or deferred (left to pgcopydb at endpos). |  |  |
| `detail` _string_ | detail is the PostgreSQL DETAIL or ERROR line, for example the key value<br />of one violating row. |  | Optional: \{\} <br /> |


#### ForeignKeyStepOptions



ForeignKeyStepOptions configures the foreign key step: after the base copy
and before the cutover, the operator validates the foreign keys on the
target, several tables at the same time, while the stream keeps the target
current. The cutover waits for the step. See
docs/operations/foreign-keys.md.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `mode` _string_ | mode Operator runs the step. Pgcopydb (the default) runs none. |  | Enum: [Pgcopydb Operator] <br />Optional: \{\} <br /> |
| `jobs` _integer_ | jobs is how many tables (or leaf partitions) the step works on at the<br />same time. Each holds one session on the target. Default 4. |  | Maximum: 64 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `lockTimeout` _string_ | lockTimeout is the lock_timeout of each statement, as a PostgreSQL<br />interval. A statement that waits longer starts again after a pause, up<br />to 30 times. Default 5s. |  | Pattern: `^[1-9][0-9]*(ms\|s\|min)$` <br />Optional: \{\} <br /> |
| `nestedLoop` _string_ | nestedLoop sets enable_hashjoin and enable_mergejoin off in the<br />validating session. Auto (the default) does so when the referenced table<br />is partitioned: the check then reads one partition per row instead of<br />all of them. |  | Enum: [Auto Always Never] <br />Optional: \{\} <br /> |
| `createWhileStreaming` _boolean_ | createWhileStreaming lets the step create the foreign keys that pgcopydb<br />keeps back until endpos when follow.walWorkers is above 1. pgcopydb<br />then finds them validated and skips them. Set it only when the source<br />truncates no referenced table until the cutover: a WAL worker replays<br />such a TRUNCATE alone, and the key makes it fail. |  | Optional: \{\} <br /> |
| `analyzePartitionedTables` _boolean_ | analyzePartitionedTables runs ANALYZE on each partitioned table of the<br />target before the step validates. Autovacuum never analyzes a<br />partitioned table, so without this the planner has no statistics for it,<br />both in the validation and after the cutover. Before PostgreSQL 18 the<br />ANALYZE of a parent also reads all its partitions. |  | Optional: \{\} <br /> |
| `acceptNotValid` _boolean_ | acceptNotValid lets the cutover start although the step left foreign<br />keys NOT VALID or not created. Without it the cutover waits until a<br />retry finds them all valid. |  | Optional: \{\} <br /> |
| `retry` _integer_ | retry starts the step again when it changes, for example after the<br />rows that violate a key were repaired. The new run skips the keys that<br />are valid already. |  | Minimum: 0 <br />Optional: \{\} <br /> |


#### ForeignKeyStepStatus



ForeignKeyStepStatus records the latest run of the foreign key step.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `run` _integer_ | run counts the runs. Run n is the Job named after the Migration plus -fkeys-n. |  | Optional: \{\} <br /> |
| `retry` _integer_ | retry is the spec.foreignKeys.retry value that started this run. |  | Optional: \{\} <br /> |
| `jobName` _string_ |  |  | Optional: \{\} <br /> |
| `startedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ |  |  | Optional: \{\} <br /> |
| `completedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ |  |  | Optional: \{\} <br /> |
| `outcome` _string_ | outcome is Completed when the run wrote its summary, whatever the<br />summary says, and Failed when it wrote none. |  | Enum: [Running Completed Failed] <br />Optional: \{\} <br /> |
| `keys` _integer_ | keys is how many foreign keys of the source the run found with both<br />tables on the target. |  | Optional: \{\} <br /> |
| `validated` _integer_ | validated is how many of them are valid on the target. |  | Optional: \{\} <br /> |
| `violated` _integer_ | violated is how many stay NOT VALID or not created because rows of the<br />target violate them. |  | Optional: \{\} <br /> |
| `failed` _integer_ | failed is how many stay NOT VALID or not created for another reason. |  | Optional: \{\} <br /> |
| `deferred` _integer_ | deferred is how many the run left to pgcopydb at endpos. |  | Optional: \{\} <br /> |
| `analyzedTables` _integer_ | analyzedTables is how many partitioned tables the run analyzed. |  | Optional: \{\} <br /> |
| `problems` _[ForeignKeyProblem](#foreignkeyproblem) array_ | problems lists up to 10 keys that are violated or failed. |  | Optional: \{\} <br /> |
| `message` _string_ |  |  | Optional: \{\} <br /> |


#### ForeignKeysUnvalidatedStatus



ForeignKeysUnvalidatedStatus reports one attempt's summary under
spec.clone.skip: [foreignKeyValidation]. The two counts answer for different
things, so read them apart: see notValid and validated. Either way this is a
log read, and a run on a fresh work directory knows no earlier run. Only the
target is binding:

	select conrelid::regclass, conname from pg_constraint
	where contype = 'f' and not convalidated;



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `notValid` _integer_ | notValid is how many foreign keys stand on the target NOT VALID after the<br />attempt: they enforce new writes, not the rows already there. A resumed<br />attempt counts the ones an earlier attempt left as well as its own, so<br />this count describes the target rather than the work that attempt did. |  | Optional: \{\} <br /> |
| `validated` _integer_ | validated is how many this attempt created and validated anyway, because<br />PostgreSQL refuses NOT VALID for them (a partitioned table before<br />PostgreSQL 18, so normally none from 18 on). Each one is on the target and<br />valid, and each paid the scan the skip exists to avoid: this count is why<br />a run that asked to be quick still took long. Unlike notValid it counts<br />this attempt's work alone, so a resume reports zero for work it inherited. |  | Optional: \{\} <br /> |
| `attempt` _integer_ | attempt is the worker attempt whose log reported these counts. |  | Optional: \{\} <br /> |
| `report` _string_ | report is the file in the work volume where pgcopydb lists each of them. |  | Optional: \{\} <br /> |
| `observedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | observedAt is when the operator read that attempt's summary. |  | Optional: \{\} <br /> |


#### ForeignKeysViolatedStatus



ForeignKeysViolatedStatus records the foreign keys of one attempt that
pgcopydb could not create normally, because rows already on the target
violate them. It describes that attempt's log, not the target now: pgcopydb
appends to its report across attempts, and an attempt that finds such a
constraint already in place logs nothing, so a quiet attempt is no evidence
that the rows were fixed. The target itself answers, and nothing else does:

	select conrelid::regclass, conname from pg_constraint
	where contype = 'f' and not convalidated;



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `notValid` _integer_ | notValid is how many foreign keys the attempt created NOT VALID: they are<br />on the target and enforce new writes, not the rows already there. |  | Optional: \{\} <br /> |
| `notCreated` _integer_ | notCreated is how many it left out, because PostgreSQL refuses NOT VALID<br />for them (a partitioned table before PostgreSQL 18). Those enforce<br />nothing, and such a run ends in the ForeignKeyNotCreated failure. |  | Optional: \{\} <br /> |
| `attempt` _integer_ | attempt is the worker attempt whose log reported these counts. |  | Optional: \{\} <br /> |
| `report` _string_ | report is the file in the work volume where pgcopydb lists each of them. |  | Optional: \{\} <br /> |
| `observedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | observedAt is when the operator read that attempt's summary. |  | Optional: \{\} <br /> |


#### Migration



Migration copies PostgreSQL data from a source endpoint to a target,
optionally following changes until cutover.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `pgcopydb-operator.io/v1beta1` | | |
| `kind` _string_ | `Migration` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[MigrationSpec](#migrationspec)_ | spec is the migration to run; source and target are immutable, except<br />target.synchronousCommit. |  | Required: \{\} <br /> |
| `status` _[MigrationStatus](#migrationstatus)_ | status reports progress. Conditions are authoritative; phase summarizes them. |  | Optional: \{\} <br /> |


#### MigrationEngine

_Underlying type:_ _string_

MigrationEngine selects the migration implementation.

_Validation:_
- Enum: [pgcopydb rpgmigrate]

_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description |
| --- | --- |
| `pgcopydb` |  |
| `rpgmigrate` |  |


#### MigrationPhase

_Underlying type:_ _string_

MigrationPhase summarizes conditions and worker progress for the printer column.
Initial Pending records the controller's first observation, not an API-server default.
Conditions are authoritative after this bootstrap observation.

_Validation:_
- Enum: [Pending Validating Cloning Finalizing Streaming CutoverPending CuttingOver Verifying Completed Failed Suspended]

_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description |
| --- | --- |
| `Pending` | PhasePending is the first phase persisted by the controller for a new Migration.<br />API-server creation does not initialize status.<br /> |
| `Validating` |  |
| `Cloning` |  |
| `Finalizing` | PhaseFinalizing is the tail of a base copy: data across, worker building<br />indexes, applying constraints and vacuuming, and on a clone-only migration<br />the ownerAfterRestore handover. The target stops growing unless<br />clone.deferIndexes moved every index build here, so size-based estimates<br />read as finished early. See docs/operations/performance.md#the-vacuum-tail.<br /> |
| `Streaming` |  |
| `CutoverPending` |  |
| `CuttingOver` |  |
| `Verifying` |  |
| `Completed` |  |
| `Failed` |  |
| `Suspended` |  |


#### MigrationSpec



MigrationSpec is the desired state of a Migration. source and target are
immutable after creation (a migration is a one-shot job, like batch/v1 Job),
except target.synchronousCommit. With clone.mode proxy, spec.proxy replaces both.



_Appears in:_
- [Migration](#migration)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `engine` _[MigrationEngine](#migrationengine)_ | engine defaults to pgcopydb; rpgmigrate requires explicit selection.<br />The effective engine is immutable, including for existing Migrations that omit it. | pgcopydb | Enum: [pgcopydb rpgmigrate] <br />Optional: \{\} <br /> |
| `source` _[PostgresConnection](#postgresconnection)_ | source is the PostgreSQL endpoint to migrate from. Immutable.<br />Required unless clone.mode is proxy, which forbids it. |  | Optional: \{\} <br /> |
| `target` _[PostgresConnection](#postgresconnection)_ | target is the PostgreSQL endpoint to migrate to. Immutable except<br />synchronousCommit, which applies from the next attempt.<br />Required unless clone.mode is proxy, which forbids it. |  | Optional: \{\} <br /> |
| `clone` _[CloneOptions](#cloneoptions)_ | clone configures the base copy. |  | Optional: \{\} <br /> |
| `proxy` _[ProxySpec](#proxyspec)_ | proxy configures a Migration with clone.mode proxy, and is forbidden without it. |  | Optional: \{\} <br /> |
| `follow` _[FollowOptions](#followoptions)_ | follow enables live migration (CDC after the base copy). Immutable:<br />a one-shot clone cannot become a live migration after the fact. |  | Optional: \{\} <br /> |
| `cutover` _[CutoverSpec](#cutoverspec)_ | cutover controls how a live migration ends; ignored without follow. |  | Optional: \{\} <br /> |
| `verification` _[VerificationOptions](#verificationoptions)_ | verification runs pgcopydb compare checks. schema and data run once the<br />migration reaches its success path (clone: after the copy; follow: after<br />cutover drained and replication state is cleaned up); rehearsal runs a<br />data compare while a live migration streams. |  | Optional: \{\} <br /> |
| `foreignKeys` _[ForeignKeyStepOptions](#foreignkeystepoptions)_ | foreignKeys configures the foreign key step of a live migration. |  | Optional: \{\} <br /> |
| `workVolume` _[WorkVolume](#workvolume)_ | workVolume configures the work-directory PVC. |  | Optional: \{\} <br /> |
| `runner` _[RunnerSpec](#runnerspec)_ | runner configures the worker pod. |  | Optional: \{\} <br /> |
| `suspend` _boolean_ | suspend stops the worker while preserving the work volume. |  | Optional: \{\} <br /> |
| `dryRun` _boolean_ | dryRun runs the preflight checks and stops: no worker Job, no data<br />written, no replication slot, publication, or origin. A passed dry run<br />ends Completed with reason DryRunSucceeded. Grants a superuserSecretRef<br />would apply are reported, not applied. Unrelated to kubectl --dry-run.<br />Immutable: the real run is a separate Migration. |  | Optional: \{\} <br /> |
| `preflight` _[PreflightOptions](#preflightoptions)_ | preflight tunes optional preflight gates. |  | Optional: \{\} <br /> |
| `backoffLimit` _integer_ | backoffLimit is the operator-level retry budget: at most backoffLimit+1<br />counted attempts. An attempt the retry gate exempts (status.exemptAttempts)<br />does not count. Each attempt is a fresh Job (backoffLimit 0). A retry resumes<br />via the pgcopydb work directory, or, with clone.dropIfExists, starts over<br />when pgcopydb refuses to resume a live migration's copy. | 3 | Minimum: 0 <br />Optional: \{\} <br /> |
| `ttlSecondsAfterFinished` _integer_ | ttlSecondsAfterFinished deletes owned Jobs this long after completion. |  | Minimum: 0 <br />Optional: \{\} <br /> |


#### MigrationStatus



MigrationStatus is the observed state of a Migration.



_Appears in:_
- [Migration](#migration)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `observedGeneration` _integer_ | observedGeneration is the .metadata.generation last reconciled. |  | Optional: \{\} <br /> |
| `phase` _[MigrationPhase](#migrationphase)_ | phase summarizes conditions and worker progress after the controller's<br />initial Pending observation. |  | Enum: [Pending Validating Cloning Finalizing Streaming CutoverPending CuttingOver Verifying Completed Failed Suspended] <br />Optional: \{\} <br /> |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#condition-v1-meta) array_ | conditions represent the current state of the Migration. |  | Optional: \{\} <br /> |
| `attempts` _integer_ | attempts is the number of worker Jobs created so far. |  | Optional: \{\} <br /> |
| `exemptAttempts` _integer_ | exemptAttempts counts attempts that do not count against backoffLimit:<br />the retry gate found their sessions waiting for synchronous replication,<br />or spec.suspend stopped their worker. |  | Optional: \{\} <br /> |
| `retryGate` _[RetryGateStatus](#retrygatestatus)_ | retryGate records a failed attempt while the retry gate decides about the next. |  | Optional: \{\} <br /> |
| `snapshotHolder` _[SnapshotHolderStatus](#snapshotholderstatus)_ | snapshotHolder records the holder Job of spec.follow.holdSnapshot. |  | Optional: \{\} <br /> |
| `foreignKeysViolated` _[ForeignKeysViolatedStatus](#foreignkeysviolatedstatus)_ | foreignKeysViolated records the foreign keys an attempt could not create<br />normally. The operator never clears it, because a later attempt reports<br />nothing while the constraints stay as that attempt left them. |  | Optional: \{\} <br /> |
| `foreignKeysUnvalidated` _[ForeignKeysUnvalidatedStatus](#foreignkeysunvalidatedstatus)_ | foreignKeysUnvalidated records the foreign keys an attempt left NOT VALID<br />because spec.clone.skip asked for it. The operator never clears it: the<br />constraints stay as the attempts left them, and only the target says so. |  | Optional: \{\} <br /> |
| `foreignKeyStep` _[ForeignKeyStepStatus](#foreignkeystepstatus)_ | foreignKeyStep reports the latest run of the foreign key step<br />(spec.foreignKeys.mode Operator). |  | Optional: \{\} <br /> |
| `progress` _[CloneProgress](#cloneprogress)_ | progress reports base-copy progress. |  | Optional: \{\} <br /> |
| `proxy` _[ProxyStatus](#proxystatus)_ | proxy reports a run with clone.mode proxy. |  | Optional: \{\} <br /> |
| `replication` _[ReplicationStatus](#replicationstatus)_ | replication reports streaming state while following. |  | Optional: \{\} <br /> |
| `verification` _[VerificationResult](#verificationresult) array_ | verification reports each requested compare check separately, because<br />the Verified condition collapses them and its reason names only the<br />first mismatch. Re-derived from the compare Jobs every reconcile. |  | Optional: \{\} <br /> |
| `verificationRehearsal` _[VerificationRehearsalStatus](#verificationrehearsalstatus)_ | verificationRehearsal reports the latest spec.verification.rehearsal run. |  | Optional: \{\} <br /> |
| `verificationProgress` _[VerificationProgress](#verificationprogress) array_ | verificationProgress holds the latest compare data progress sample of each<br />kind of run. An item stays after its run ends, until the next run of that kind starts. |  | Optional: \{\} <br /> |
| `workerLogCursor` _[WorkerLogCursor](#workerlogcursor)_ | workerLogCursor stores the timestamped log position for the current follow worker. |  | Optional: \{\} <br /> |
| `jobName` _string_ | jobName is the current worker Job. |  | Optional: \{\} <br /> |
| `startedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ |  |  | Optional: \{\} <br /> |
| `completedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ |  |  | Optional: \{\} <br /> |


#### PostgresConnection



PostgresConnection describes how to reach one PostgreSQL endpoint. Provide
exactly one form: the inline fields (host/database/username plus a password
secret), uriSecretRef (a full libpq URI/DSN), or secretRef (one Secret
holding the parts as individual keys).



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `host` _string_ | host is the server hostname or IP, for the inline form. |  | Optional: \{\} <br /> |
| `port` _integer_ | port is the server port. | 5432 | Maximum: 65535 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `database` _string_ | database is the database name to connect to, for the inline form. |  | Optional: \{\} <br /> |
| `username` _string_ | username is the role to connect as, for the inline form. |  | Optional: \{\} <br /> |
| `passwordSecretRef` _[SecretKeySelector](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#secretkeyselector-v1-core)_ | passwordSecretRef selects the password. Rendered into a libpq passfile,<br />never into argv or CR status. |  | Optional: \{\} <br /> |
| `sslMode` _string_ | sslMode is the libpq sslmode. | prefer | Enum: [disable allow prefer require verify-ca verify-full] <br />Optional: \{\} <br /> |
| `tls` _[TLSSecretRefs](#tlssecretrefs)_ | tls references client certificate material, mounted 0600 for libpq. |  | Optional: \{\} <br /> |
| `uriSecretRef` _[SecretKeySelector](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#secretkeyselector-v1-core)_ | uriSecretRef selects a full libpq connection URI/DSN (with credentials).<br />Mutually exclusive with the inline fields; useful for DBaaS sources. |  | Optional: \{\} <br /> |
| `secretRef` _[ConnectionSecret](#connectionsecret)_ | secretRef references one Secret carrying the connection details as<br />individual keys, the way platform provisioners hand them out.<br />Mutually exclusive with the inline fields and uriSecretRef. |  | Optional: \{\} <br /> |
| `superuserSecretRef` _[ConnectionSecret](#connectionsecret)_ | superuserSecretRef names a superuser on this same endpoint, in the same<br />Secret convention (USER/PW; URL keys, when present, must match this<br />connection). The preflight uses it to verify and apply missing grants;<br />applied statements are logged and kept, never reverted. |  | Optional: \{\} <br /> |
| `synchronousCommit` _string_ | synchronousCommit, target only, starts every connection of the worker, the<br />preflight and the retry gate with this synchronous_commit through the libpq<br />startup option. CDC apply still SETs synchronous_commit=on. Applies from the<br />next attempt. |  | Enum: [local] <br />Optional: \{\} <br /> |


#### PreflightOptions



PreflightOptions enables preflight gates that are off by default. Mutable
until the preflight Job is created.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `requireSameMajorVersion` _boolean_ | requireSameMajorVersion fails preflight when the source and target<br />PostgreSQL major versions differ. Minor versions are ignored. Off by<br />default because a cross-major upgrade is a main use of pgcopydb.<br />Each server is asked for server_version_num, not the spec or image tag. |  | Optional: \{\} <br /> |


#### ProxyApprovals



ProxyApprovals carries the approvals of the gates in status.proxy.gates.
Each value MUST equal metadata.uid of the cluster object in clusterRef, so an
approval never applies to a cluster object that was created again.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `downtime` _string_ | downtime allows a sender to stop the source. |  | MaxLength: 128 <br />Optional: \{\} <br /> |
| `replicaLoss` _string_ | replicaLoss accepts what a copy from a replica does not hold. The condition<br />Approved lists it. |  | MaxLength: 128 <br />Optional: \{\} <br /> |
| `stopTarget` _string_ | stopTarget allows a receiver to stop the target and to keep it stopped until the copy is verified. |  | MaxLength: 128 <br />Optional: \{\} <br /> |
| `dataLoss` _string_ | dataLoss allows a receiver to empty the data and WAL volumes of the target. |  | MaxLength: 128 <br />Optional: \{\} <br /> |


#### ProxyGate



ProxyGate is one approval a run waits for. A human writes metadata.uid of
the cluster object into the field of spec.proxy.approvals that has the name of the gate.



_Appears in:_
- [ProxyStatus](#proxystatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | name is downtime, replicaLoss, stopTarget or dataLoss. |  |  |
| `token` _string_ | token is not used: it stays empty. |  | Optional: \{\} <br /> |
| `allows` _string_ | allows says what the approval permits. |  | Optional: \{\} <br /> |


#### ProxyInstance



ProxyInstance is one target instance. Each instance gets its own writer.



_Appears in:_
- [ProxyManual](#proxymanual)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | name becomes part of the names of the writer Job and of its Service. |  | MaxLength: 63 <br />Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` <br />Required: \{\} <br /> |
| `volumes` _[ProxyVolumes](#proxyvolumes)_ | volumes are the volumes of this instance. |  | Required: \{\} <br /> |


#### ProxyLink



ProxyLink configures the connection between a sender or receiver and the relay.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `mode` _string_ | mode is listen when the relay dials this side, and dial when this side<br />dials the relay at address. |  | Enum: [listen dial] <br />Required: \{\} <br /> |
| `takeover` _[ProxyTakeover](#proxytakeover)_ | takeover, with mode listen, listens behind the Service of the stopped cluster. |  | Optional: \{\} <br /> |
| `service` _[ProxyLinkService](#proxylinkservice)_ | service, with mode listen, configures the Service the operator creates. |  | Optional: \{\} <br /> |
| `address` _string_ | address, with mode dial, is the host:port of the relay. |  | MaxLength: 259 <br />Optional: \{\} <br /> |


#### ProxyLinkService



ProxyLinkService configures the Service the operator creates for a listening
helper. It takes no external or fixed address.



_Appears in:_
- [ProxyLink](#proxylink)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `type` _[ServiceType](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#servicetype-v1-core)_ | type is the Service type. Unset means ClusterIP. |  | Enum: [ClusterIP NodePort LoadBalancer] <br />Optional: \{\} <br /> |
| `annotations` _object (keys:string, values:string)_ | annotations are copied to the Service. |  | MaxProperties: 32 <br />Optional: \{\} <br /> |
| `loadBalancerSourceRanges` _string array_ | loadBalancerSourceRanges limits the clients of a LoadBalancer Service to these CIDRs. |  | MaxItems: 32 <br />items:MaxLength: 43 <br />Optional: \{\} <br /> |


#### ProxyLocalRef



ProxyLocalRef names an object in the namespace of the Migration.



_Appears in:_
- [ProxySession](#proxysession)
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ |  |  | MaxLength: 253 <br />MinLength: 1 <br />Required: \{\} <br /> |


#### ProxyManual



ProxyManual names the volumes for platform manual. The operator stops and
starts no database there, so the volumes MUST be unmounted.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `volumes` _[ProxyVolumes](#proxyvolumes)_ | volumes are the volumes a sender reads. |  | Optional: \{\} <br /> |
| `instances` _[ProxyInstance](#proxyinstance) array_ | instances are the target instances a receiver writes to. |  | MaxItems: 16 <br />MinItems: 1 <br />Optional: \{\} <br /> |
| `exclude` _string array_ | exclude drops from the copy of a sender the entries a "volume:glob" pattern matches, and all below them.<br />volume is pgdata or pgwal, and the glob is relative to the directory of that volume. |  | MaxItems: 64 <br />items:MaxLength: 512 <br />items:MinLength: 1 <br />items:Pattern: `^(pgdata\|pgwal):.+$` <br />Optional: \{\} <br /> |
| `walFiles` _string_ | walFiles selects what a sender takes from the WAL directory. required, the same as unset, takes the<br />segment files from the REDO segment of the latest checkpoint up and the history files. all takes the whole directory. |  | Enum: [required all] <br />Optional: \{\} <br /> |


#### ProxyPeer



ProxyPeer is one leg of a relay.



_Appears in:_
- [ProxyPeers](#proxypeers)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `mode` _string_ | mode is listen when the peer dials the relay, and dial when the relay<br />dials the peer at address. |  | Enum: [listen dial] <br />Required: \{\} <br /> |
| `address` _string_ | address, with mode dial, is the host:port of the peer. |  | MaxLength: 259 <br />Optional: \{\} <br /> |


#### ProxyPeerStatus



ProxyPeerStatus is the state of one leg of a relay.



_Appears in:_
- [ProxyStatus](#proxystatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `role` _string_ | role is sender or receiver. |  |  |
| `connected` _boolean_ | connected is true while this peer is connected to the relay.<br />Always written, so a wait for false can match. |  | Optional: \{\} <br /> |


#### ProxyPeers



ProxyPeers configures both legs of a relay.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `sender` _[ProxyPeer](#proxypeer)_ |  |  | Required: \{\} <br /> |
| `receiver` _[ProxyPeer](#proxypeer)_ |  |  | Required: \{\} <br /> |


#### ProxyPostCopy



ProxyPostCopy selects what a receiver does after the target has started.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `recreateStanza` _boolean_ | recreateStanza upgrades the backup stanza of the target for the copied cluster, right after<br />the target is healthy. The old backups stay. A percona-pg receiver requires it. |  | Optional: \{\} <br /> |
| `fullBackup` _boolean_ | fullBackup runs one full backup of the copied cluster, and waits for it. |  | Optional: \{\} <br /> |


#### ProxySession



ProxySession identifies one proxy run and its key material.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `id` _string_ | id names the run. The sender, the relay and the receiver object carry the same id. |  | MaxLength: 32 <br />MinLength: 1 <br />Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` <br />Required: \{\} <br /> |
| `secretRef` _[ProxyLocalRef](#proxylocalref)_ | secretRef names the Secret with the key material of this role, as<br />"manager proxy keygen" writes it for that role. |  | Required: \{\} <br /> |


#### ProxySpec



ProxySpec configures one role of a proxy run. Three Migrations with the same
session.id make one run: a sender at the source, a receiver at the target and
a relay between them. Every reference resolves in the namespace of the Migration.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `role` _string_ | role is what this Migration does in the run. Immutable. |  | Enum: [relay sender receiver] <br />Required: \{\} <br /> |
| `session` _[ProxySession](#proxysession)_ | session identifies the run and its key material. Immutable. |  | Required: \{\} <br /> |
| `platform` _string_ | platform names the operator that manages the database, or manual when<br />the Migration names the volumes itself. crunchy-pgo runs for a sender,<br />percona-pg for a receiver. Sender and receiver only. Immutable. |  | Enum: [crunchy-pgo percona-pg manual] <br />Optional: \{\} <br /> |
| `clusterRef` _[ProxyLocalRef](#proxylocalref)_ | clusterRef names the cluster object of the platform: the PostgresCluster of<br />crunchy-pgo or the PerconaPGCluster of percona-pg. Immutable. |  | Optional: \{\} <br /> |
| `sourceInstance` _string_ | sourceInstance selects the instance of a crunchy-pgo source that a sender<br />copies. primary stops the whole cluster. replica stops one replica and the<br />primary keeps running. Unset means primary. Sender only. Immutable. |  | Enum: [primary replica] <br />Optional: \{\} <br /> |
| `runAsUser` _integer_ | runAsUser is the uid, and on the writers the fsGroup, of the helper pods.<br />It MUST own the files of the database. | 26 | Minimum: 1 <br />Optional: \{\} <br /> |
| `link` _[ProxyLink](#proxylink)_ | link configures the connection to the relay. Sender and receiver only. |  | Optional: \{\} <br /> |
| `transfer` _[ProxyTransfer](#proxytransfer)_ | transfer tunes the copy. |  | Optional: \{\} <br /> |
| `approvals` _[ProxyApprovals](#proxyapprovals)_ | approvals carries the approvals of the gates in status.proxy.gates. Mutable. |  | Optional: \{\} <br /> |
| `postCopy` _[ProxyPostCopy](#proxypostcopy)_ | postCopy selects the steps of a receiver after the target has started. |  | Optional: \{\} <br /> |
| `peerFacts` _object (keys:string, values:string)_ | peerFacts are the facts the sender published in its status.proxy.facts,<br />for a receiver to compare before the relay connects both. Mutable. |  | MaxProperties: 64 <br />Optional: \{\} <br /> |
| `peers` _[ProxyPeers](#proxypeers)_ | peers configures both legs of a relay. Relay only. |  | Optional: \{\} <br /> |
| `manual` _[ProxyManual](#proxymanual)_ | manual names the volumes for platform manual. Immutable. |  | Optional: \{\} <br /> |


#### ProxyStatus



ProxyStatus is the observed state of a run with clone.mode proxy.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `step` _string_ | step is the step of the procedure the run is in. For platform manual it is the step of the helper. |  | Optional: \{\} <br /> |
| `sessionID` _string_ | sessionID is the spec.proxy.session.id this status belongs to. |  | Optional: \{\} <br /> |
| `systemIdentifier` _string_ | systemIdentifier is the database system identifier that the sender read from global/pg_control. |  | Optional: \{\} <br /> |
| `clusterState` _string_ | clusterState is the cluster state that the sender read: "shut down" or "shut down in recovery". |  | Optional: \{\} <br /> |
| `peers` _[ProxyPeerStatus](#proxypeerstatus) array_ | peers reports both legs of a relay. |  | Optional: \{\} <br /> |
| `facts` _object (keys:string, values:string)_ | facts are what this side found about its database and its cluster object. |  | Optional: \{\} <br /> |
| `gates` _[ProxyGate](#proxygate) array_ | gates lists the approvals the run waits for. |  | Optional: \{\} <br /> |
| `bytesTotal` _integer_ |  |  | Optional: \{\} <br /> |
| `bytesDone` _integer_ | bytesDone counts the bytes that every writer has acknowledged. In the step<br />verify of a receiver, it counts the bytes that every writer verified, so it<br />starts again from zero. The gauge pgcopydb_migration_clone_copied_bytes shows it. |  | Optional: \{\} <br /> |
| `chunksTotal` _integer_ |  |  | Optional: \{\} <br /> |
| `chunksDone` _integer_ | chunksDone counts the chunks as bytesDone counts the bytes, also in the step verify. |  | Optional: \{\} <br /> |
| `filesTotal` _integer_ |  |  | Optional: \{\} <br /> |
| `filesDone` _integer_ |  |  | Optional: \{\} <br /> |
| `writers` _[ProxyWriterStatus](#proxywriterstatus) array_ | writers holds one entry per target instance of a receiver. |  | Optional: \{\} <br /> |
| `takeover` _[ProxyTakeoverStatus](#proxytakeoverstatus)_ | takeover records the address takeover of a listening helper. |  | Optional: \{\} <br /> |
| `claim` _string_ | claim is the session id while the cluster object carries the claim of this<br />session, empty before the claim and after the release. |  | Optional: \{\} <br /> |
| `resumes` _integer_ | resumes counts how often the copy went on after an interruption. |  | Optional: \{\} <br /> |
| `held` _boolean_ | held is true while a failure after a gate keeps the run waiting. The run<br />continues by itself when the cause is gone. |  | Optional: \{\} <br /> |
| `heldReason` _string_ | heldReason is the cause of the hold. |  | Optional: \{\} <br /> |
| `lastError` _string_ | lastError is the last error a helper reported. |  | Optional: \{\} <br /> |


#### ProxyTakeover



ProxyTakeover makes the helper listen behind a Service that exists already.



_Appears in:_
- [ProxyLink](#proxylink)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `service` _string_ | service names a Service without selector that belongs to the cluster in clusterRef. |  | MaxLength: 63 <br />MinLength: 1 <br />Required: \{\} <br /> |


#### ProxyTakeoverStatus



ProxyTakeoverStatus records an address takeover, written before the takeover starts.



_Appears in:_
- [ProxyStatus](#proxystatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `service` _string_ | service is the Service the helper listens behind. |  | Optional: \{\} <br /> |
| `endpointSlice` _string_ | endpointSlice is the EndpointSlice the operator created for that Service. |  | Optional: \{\} <br /> |


#### ProxyTransfer



ProxyTransfer tunes the copy.



_Appears in:_
- [ProxySpec](#proxyspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `channels` _integer_ | channels is the number of parallel data connections of a sender, and how<br />many a relay serves: the relay MUST NOT carry less than the sender.<br />An absent transfer block means 4 too. | 4 | Maximum: 64 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `chunkSize` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | chunkSize is the size of one piece of a file that a sender transfers. Unset means 64Mi. |  | Optional: \{\} <br /> |


#### ProxyVolume



ProxyVolume is one volume of a database instance and the PostgreSQL directory in it.



_Appears in:_
- [ProxyVolumes](#proxyvolumes)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `claimName` _string_ | claimName is the PersistentVolumeClaim in the namespace of the Migration. |  | MaxLength: 253 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `directory` _string_ | directory is the PostgreSQL directory in the volume, relative to the root of<br />the volume, for example pg17 or pg17_wal. The copy reads and writes no file outside it. |  | MaxLength: 255 <br />MinLength: 1 <br />Pattern: `^[A-Za-z0-9_][A-Za-z0-9._-]*(/[A-Za-z0-9_][A-Za-z0-9._-]*)*$` <br />Required: \{\} <br /> |


#### ProxyVolumes



ProxyVolumes are the volumes of one database instance, by what they hold.



_Appears in:_
- [ProxyInstance](#proxyinstance)
- [ProxyManual](#proxymanual)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `pgdata` _[ProxyVolume](#proxyvolume)_ | pgdata holds the data directory. |  | Required: \{\} <br /> |
| `pgwal` _[ProxyVolume](#proxyvolume)_ | pgwal holds the WAL directory. Unset means that the WAL is in pg_wal in the data directory. |  | Optional: \{\} <br /> |


#### ProxyWriterStatus



ProxyWriterStatus is the state of the writer of one target instance.



_Appears in:_
- [ProxyStatus](#proxystatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `instance` _string_ | instance is the name of the target instance. |  |  |
| `pod` _string_ |  |  | Optional: \{\} <br /> |
| `node` _string_ |  |  | Optional: \{\} <br /> |
| `bytesDurable` _integer_ | bytesDurable counts the bytes this writer has synced to its volumes. |  | Optional: \{\} <br /> |
| `verified` _boolean_ | verified is true once the writer has read every file again and each checksum matched. |  | Optional: \{\} <br /> |


#### ReplicationStatus



ReplicationStatus records source-visible feedback and the operator's cutover LSN.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `slotName` _string_ |  |  | Optional: \{\} <br /> |
| `writeLSN` _string_ | writeLSN is the walsender's write position, with slot confirmed-flush fallback<br />when the migration role cannot read it. |  | Optional: \{\} <br /> |
| `replayLSN` _string_ | replayLSN is source-visible replay feedback, with slot confirmed-flush fallback.<br />It may include certified idle WAL beyond the last applied data transaction.<br />Post-cutover drain verification, not this position, proves target application. |  | Optional: \{\} <br /> |
| `endpos` _string_ | endpos is the cutover LSN once set. |  | Optional: \{\} <br /> |
| `lagBytes` _integer_ | lagBytes is the byte distance between the source WAL head and replayLSN. |  | Optional: \{\} <br /> |
| `workers` _[ReplicationWorkerStatus](#replicationworkerstatus) array_ | workers holds one entry per replication slot when walWorkers is above 1. |  | Optional: \{\} <br /> |


#### ReplicationWorkerStatus



ReplicationWorkerStatus is the replay position of one WAL worker slot when
walWorkers is above 1. The aggregate ReplicationStatus fields hold the
minimum over all slots.



_Appears in:_
- [ReplicationStatus](#replicationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `slotName` _string_ | slotName is the replication slot of this worker. |  | Required: \{\} <br /> |
| `replayLSN` _string_ | replayLSN is source-visible replay feedback for this slot. |  | Optional: \{\} <br /> |
| `lagBytes` _integer_ | lagBytes is the byte distance between the source WAL head and replayLSN. |  | Optional: \{\} <br /> |


#### RetryGateStatus



RetryGateStatus is the retry gate's record of one failed attempt.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `failedAttempt` _integer_ |  |  |  |
| `failedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | failedAt is when the attempt's Job failed; the exemption and the verdict<br />deadline are measured from it. |  |  |
| `failure` _string_ | failure is the attempt's failure text, capped at maxDetailLen; the budget<br />verdict can come much later, after the events expired. |  | Optional: \{\} <br /> |
| `exemption` _string_ | exemption is the first census's verdict; empty while undecided. |  | Enum: [Exempt Counted] <br />Optional: \{\} <br /> |
| `cloneDoneSeen` _boolean_ |  |  | Optional: \{\} <br /> |


#### RunnerSpec



RunnerSpec configures the migration worker pod.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `image` _string_ | image overrides the runner image (default: operator-configured). |  | Optional: \{\} <br /> |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#resourcerequirements-v1-core)_ | resources sets the runner container resource requirements. |  | Optional: \{\} <br /> |
| `nodeSelector` _object (keys:string, values:string)_ |  |  | Optional: \{\} <br /> |
| `tolerations` _[Toleration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#toleration-v1-core) array_ |  |  | Optional: \{\} <br /> |
| `affinity` _[Affinity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#affinity-v1-core)_ |  |  | Optional: \{\} <br /> |


#### SkipOption

_Underlying type:_ _string_

SkipOption names a section of the base copy to skip. Maps to pgcopydb
--skip-* flags; CDC (follow) is unaffected by these. extensionComments
(--skip-ext-comments) is already implied by extensions; list it alone to
install extensions but drop their COMMENT statements. foreignKeyValidation
(--skip-fk-validation) skips no section: post-data creates every foreign key
NOT VALID, so PostgreSQL never scans the rows the copy just wrote, and the
target enforces new writes alone. Preflight probes the runner for that flag,
and admission rejects the entry beside failOnForeignKeyViolation, which
reacts to the scan the entry refuses. See docs/operations/performance.md.

_Validation:_
- Enum: [largeObjects extensions extensionComments collations vacuum analyze dbProperties ctidSplit foreignKeyValidation]

_Appears in:_
- [CloneOptions](#cloneoptions)

| Field | Description |
| --- | --- |
| `foreignKeyValidation` |  |


#### SnapshotHolderStatus



SnapshotHolderStatus records the Job that holds the copy snapshot of
spec.follow.holdSnapshot. A new holder starts with the first attempt and with
every start-over; resumed attempts read under the snapshot it holds.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `jobName` _string_ | jobName is the holder Job. |  |  |
| `attempt` _integer_ | attempt is the first worker attempt that copies under this snapshot. |  |  |
| `podName` _string_ | podName is the holder pod that exported the snapshot. Only this pod holds<br />it: a replacement pod cannot hold the same snapshot. |  | Optional: \{\} <br /> |
| `nodeName` _string_ | nodeName is the node of the holder pod. The worker runs there, because<br />both mount the ReadWriteOnce work volume. |  | Optional: \{\} <br /> |
| `snapshot` _string_ | snapshot is the exported snapshot identifier, empty until the holder printed it. |  | Optional: \{\} <br /> |
| `lost` _boolean_ | lost is true once the holder ended before the base copy was done. The<br />next attempt cannot resume the copy and starts over. |  | Optional: \{\} <br /> |
| `released` _boolean_ | released is true once the base copy was done and the operator stopped the<br />holder. Later attempts resume without the snapshot, as without holdSnapshot. |  | Optional: \{\} <br /> |


#### TLSSecretRefs



TLSSecretRefs points at client certificate material for a connection.



_Appears in:_
- [PostgresConnection](#postgresconnection)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `rootCA` _[SecretKeySelector](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#secretkeyselector-v1-core)_ | rootCA is the server CA bundle (libpq sslrootcert). |  | Optional: \{\} <br /> |
| `cert` _[SecretKeySelector](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#secretkeyselector-v1-core)_ | cert is the client certificate (libpq sslcert). |  | Optional: \{\} <br /> |
| `key` _[SecretKeySelector](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#secretkeyselector-v1-core)_ | key is the client private key (libpq sslkey). |  | Optional: \{\} <br /> |


#### UnloggedTable



UnloggedTable selects one table that has no change stream.



_Appears in:_
- [FollowOptions](#followoptions)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `table` _string_ | table is an exact, lowercase schema-qualified name. Patterns are not supported. |  | Pattern: `^[a-z_][a-z0-9_]\{0,62\}\.[a-z_][a-z0-9_]\{0,62\}$` <br />Required: \{\} <br /> |
| `mode` _string_ | mode selects whether the initial copy includes rows. |  | Enum: [SchemaOnly CopyOnce] <br />Required: \{\} <br /> |


#### VerificationOptions



VerificationOptions selects pgcopydb compare checks, all off by default because
all are expensive. schema and data run on the success path, and their results
are information, not a gate: a mismatch sets Verified to False and emits a
warning event, but the Migration still completes. rehearsal runs while a live
migration streams and reports only its own run. Mutable until completion.
See docs/operations/verification.md.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `schema` _boolean_ | schema runs pgcopydb compare schema: tables, columns, indexes,<br />constraints, and sequence values as pgcopydb models them. Not a full<br />DDL diff (no functions, triggers, ACLs, defaults). |  | Optional: \{\} <br /> |
| `data` _boolean_ | data runs pgcopydb compare data: per-table row counts and full-table<br />checksums. Expensive: budget a sequential scan of every table on both<br />sides. |  | Optional: \{\} <br /> |
| `rehearsal` _boolean_ | rehearsal runs pgcopydb compare data once while a live migration streams,<br />to measure how long the compare in the cutover window takes. It needs<br />follow.enabled and cutover.mode Manual. Each change from false to true<br />starts one run; the run never sets Verified or the phase, and differing<br />tables are expected while the target still applies changes. |  | Optional: \{\} <br /> |
| `tableJobs` _integer_ | tableJobs is the number of tables pgcopydb compare data checks at the same<br />time (--table-jobs), in the drain verify of the cutover, in the data check,<br />and in the rehearsal. Unset keeps pgcopydb's default of four. Each job<br />holds one checksum query on the source and one on the target, so the<br />servers need a free core per job on each side. A change reaches the next<br />compare Job that starts, not one that runs. |  | Maximum: 64 <br />Minimum: 1 <br />Optional: \{\} <br /> |


#### VerificationProgress



VerificationProgress is the latest progress sample of one compare data run,
read from the compare progress lines its Job logs. Runners older than
0.18.144.g86bf908 log none, so they leave no item.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `kind` _string_ | kind is the run: rehearsal (spec.verification.rehearsal), drain (the<br />cutover's drain verify, only when it compares), or data (spec.verification.data). |  | Enum: [rehearsal drain data] <br /> |
| `jobName` _string_ | jobName is the Job that logged the sample. Creating the next Job of the<br />same kind removes the item, and that Job's first sample adds it back. |  |  |
| `observedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | observedAt is when the operator last read the sample from the Job's log. |  | Optional: \{\} <br /> |
| `final` _boolean_ | final is true for the line pgcopydb logs once every compare worker has<br />exited. A worker that stopped leaves the tables it never reached<br />uncompared, so comparedTables can be below plannedTables. false is a<br />sample from a running compare, or the last one of a run that ended<br />before that line. |  | Optional: \{\} <br /> |
| `plannedTables` _integer_ | plannedTables is the number of tables the run compares. |  | Optional: \{\} <br /> |
| `comparedTables` _integer_ | comparedTables counts the finished tables: matching, differing, and failed. |  | Optional: \{\} <br /> |
| `plannedBytes` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | plannedBytes is the size of the planned tables on the source. |  | Optional: \{\} <br /> |
| `comparedBytes` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | comparedBytes is the source size of the finished tables. |  | Optional: \{\} <br /> |
| `comparedRows` _integer_ | comparedRows sums the source rows of the tables that match or differ. |  | Optional: \{\} <br /> |
| `differingTables` _integer_ | differingTables counts the tables whose row count or checksum differs. |  | Optional: \{\} <br /> |
| `failedTables` _integer_ | failedTables counts the tables whose checksum query failed. |  | Optional: \{\} <br /> |
| `elapsed` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#duration-v1-meta)_ | elapsed is the time since compare data started, its schema read included. |  | Optional: \{\} <br /> |
| `inFlight` _[VerificationTableProgress](#verificationtableprogress) array_ | inFlight lists the tables being compared, oldest first, at most 64. |  | Optional: \{\} <br /> |


#### VerificationRehearsalStatus



VerificationRehearsalStatus records the latest spec.verification.rehearsal run.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `armed` _boolean_ | armed is true from the start of a run until rehearsal is set back to<br />false and no pod of the run is left. A run starts only while it is false.<br />Always written, so a wait for false can match. |  | Optional: \{\} <br /> |
| `run` _integer_ | run counts the runs. Run n is the Job named after the Migration plus -rehearsal-n. |  | Optional: \{\} <br /> |
| `jobName` _string_ |  |  | Optional: \{\} <br /> |
| `startedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ |  |  | Optional: \{\} <br /> |
| `completedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | completedAt is when the run completed, failed, or was canceled. |  | Optional: \{\} <br /> |
| `outcome` _string_ | outcome is Completed when compare data wrote a report, whatever the<br />report says: tables differ while the target still applies changes. |  | Enum: [Running Completed Canceled Failed] <br />Optional: \{\} <br /> |
| `message` _string_ |  |  | Optional: \{\} <br /> |


#### VerificationResult



VerificationResult is one compare check's outcome.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `check` _string_ | check is the pgcopydb compare subcommand: schema or data. |  | Enum: [schema data] <br /> |
| `passed` _boolean_ | passed is false when that compare reported differences. |  |  |
| `startedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | startedAt is when the check's Job started. |  | Optional: \{\} <br /> |
| `completedAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | completedAt is when the check's Job completed or failed. |  | Optional: \{\} <br /> |


#### VerificationTableProgress



VerificationTableProgress is one table a compare data run is on.



_Appears in:_
- [VerificationProgress](#verificationprogress)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `schema` _string_ |  |  |  |
| `name` _string_ |  |  |  |
| `bytes` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | bytes is the table's size on the source. |  | Optional: \{\} <br /> |
| `elapsed` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#duration-v1-meta)_ | elapsed is how long the table has been compared, in whole seconds. |  | Optional: \{\} <br /> |


#### WorkVolume



WorkVolume configures the PVC that holds the pgcopydb work directory. This
is the unit of resumability and MUST survive pod restarts.



_Appears in:_
- [MigrationSpec](#migrationspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `storageClassName` _string_ | storageClassName selects the StorageClass; empty uses the cluster default. |  | Optional: \{\} <br /> |
| `size` _[Quantity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#quantity-resource-api)_ | size is the requested volume size. | 10Gi | Optional: \{\} <br /> |


#### WorkerLogCursor



WorkerLogCursor records the worker log position that survives controller restarts.



_Appears in:_
- [MigrationStatus](#migrationstatus)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `jobUID` _string_ | jobUID identifies the worker attempt. |  |  |
| `podUID` _string_ | podUID identifies the worker pod whose logs the cursor addresses. |  |  |
| `lastTimestamp` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | lastTimestamp is the newest runtime timestamp the controller processed. |  | Optional: \{\} <br /> |
| `supervisorDeathAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | supervisorDeathAt remains set until the worker pod is reaped. |  | Optional: \{\} <br /> |
| `followDoneAt` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.36/#time-v1-meta)_ | followDoneAt is when pgcopydb logged that follow reached endpos. |  | Optional: \{\} <br /> |


