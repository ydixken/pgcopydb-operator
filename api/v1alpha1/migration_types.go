/*
Copyright 2026 pgcopydb-operator contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PostgresConnection describes how to reach one PostgreSQL endpoint. Provide
// exactly one form: the inline fields (host/database/username plus a password
// secret), uriSecretRef (a full libpq URI/DSN), or secretRef (one Secret
// holding the parts as individual keys).
// +kubebuilder:validation:XValidation:rule="(has(self.secretRef) ? 1 : 0) + (has(self.uriSecretRef) ? 1 : 0) + ((has(self.host) || has(self.username) || has(self.database) || has(self.passwordSecretRef)) ? 1 : 0) == 1",message="set exactly one of secretRef, uriSecretRef, or the inline connection fields"
// +kubebuilder:validation:XValidation:rule="has(self.secretRef) || has(self.uriSecretRef) || (has(self.host) && has(self.username))",message="inline form needs both host and username"
type PostgresConnection struct {
	// host is the server hostname or IP, for the inline form.
	// +optional
	Host string `json:"host,omitempty"`

	// port is the server port.
	// +kubebuilder:default=5432
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Port int32 `json:"port,omitempty"`

	// database is the database name to connect to, for the inline form.
	// +optional
	Database string `json:"database,omitempty"`

	// username is the role to connect as, for the inline form.
	// +optional
	Username string `json:"username,omitempty"`

	// passwordSecretRef selects the password. Rendered into a libpq passfile,
	// never into argv or CR status.
	// +optional
	PasswordSecretRef *corev1.SecretKeySelector `json:"passwordSecretRef,omitempty"`

	// sslMode is the libpq sslmode.
	// +kubebuilder:validation:Enum=disable;allow;prefer;require;verify-ca;verify-full
	// +kubebuilder:default=prefer
	// +optional
	SSLMode string `json:"sslMode,omitempty"`

	// tls references client certificate material, mounted 0600 for libpq.
	// +optional
	TLS *TLSSecretRefs `json:"tls,omitempty"`

	// uriSecretRef selects a full libpq connection URI/DSN (with credentials).
	// Mutually exclusive with the inline fields; useful for DBaaS sources.
	// +optional
	URISecretRef *corev1.SecretKeySelector `json:"uriSecretRef,omitempty"`

	// secretRef references one Secret carrying the connection details as
	// individual keys, the way platform provisioners hand them out.
	// Mutually exclusive with the inline fields and uriSecretRef.
	// +optional
	SecretRef *ConnectionSecret `json:"secretRef,omitempty"`

	// superuserSecretRef names a superuser on this same endpoint, in the same
	// Secret convention (USER/PW; URL keys, when present, must match this
	// connection). The preflight uses it to verify and apply missing grants;
	// applied statements are logged and kept, never reverted.
	// +optional
	SuperuserSecretRef *ConnectionSecret `json:"superuserSecretRef,omitempty"`

	// synchronousCommit, target only, starts every connection of the worker, the
	// preflight and the retry gate with this synchronous_commit through the libpq
	// startup option. CDC apply still SETs synchronous_commit=on. Applies from the
	// next attempt.
	// +kubebuilder:validation:Enum=local
	// +optional
	SynchronousCommit string `json:"synchronousCommit,omitempty"`
}

// SynchronousCommitLocal makes a commit wait for the local WAL flush only,
// never for a synchronous standby.
const SynchronousCommitLocal = "local"

// ConnectionSecret points at a Secret whose keys hold the parts of a
// connection. Key names are remappable; defaults match the common platform
// convention (DB, PW, URL, URL_EXTERNAL, USER).
type ConnectionSecret struct {
	// name is the Secret in the Migration's namespace.
	// +kubebuilder:validation:MinLength=1
	// +required
	Name string `json:"name"`

	// endpoint picks which URL key supplies the host when the database key
	// holds a bare name: internal (url key) or external (urlExternal key).
	// +kubebuilder:validation:Enum=internal;external
	// +kubebuilder:default=internal
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// keys remaps the Secret key names.
	// +optional
	Keys *ConnectionSecretKeys `json:"keys,omitempty"`
}

// ConnectionSecretKeys names the Secret keys the connection parts come from.
type ConnectionSecretKeys struct {
	// database is a bare database name or a libpq URI that MUST be
	// password-free (the password key carries it); a URI is authoritative for
	// user, host, port, and database name. Values are used literally: special
	// characters need uriSecretRef.
	// +kubebuilder:default=DB
	// +optional
	Database string `json:"database,omitempty"`

	// password holds the password; projected as a file, never env or argv.
	// The key MUST exist even when the database key holds a URI.
	// +kubebuilder:default=PW
	// +optional
	Password string `json:"password,omitempty"`

	// url holds the internal hostname, optionally host:port.
	// +kubebuilder:default=URL
	// +optional
	URL string `json:"url,omitempty"`

	// urlExternal holds the externally reachable hostname, optionally host:port.
	// +kubebuilder:default=URL_EXTERNAL
	// +optional
	URLExternal string `json:"urlExternal,omitempty"`

	// username holds the role to connect as.
	// +kubebuilder:default=USER
	// +optional
	Username string `json:"username,omitempty"`
}

// TLSSecretRefs points at client certificate material for a connection.
type TLSSecretRefs struct {
	// rootCA is the server CA bundle (libpq sslrootcert).
	// +optional
	RootCA *corev1.SecretKeySelector `json:"rootCA,omitempty"`
	// cert is the client certificate (libpq sslcert).
	// +optional
	Cert *corev1.SecretKeySelector `json:"cert,omitempty"`
	// key is the client private key (libpq sslkey).
	// +optional
	Key *corev1.SecretKeySelector `json:"key,omitempty"`
}

// SkipOption names a section of the base copy to skip. Maps to pgcopydb
// --skip-* flags; CDC (follow) is unaffected by these. extensionComments
// (--skip-ext-comments) is already implied by extensions; list it alone to
// install extensions but drop their COMMENT statements. foreignKeyValidation
// (--skip-fk-validation) skips no section: post-data creates every foreign key
// NOT VALID, so PostgreSQL never scans the rows the copy just wrote, and the
// target enforces new writes alone. Preflight probes the runner for that flag,
// and admission rejects the entry beside failOnForeignKeyViolation, which
// reacts to the scan the entry refuses. See docs/operations/performance.md.
// +kubebuilder:validation:Enum=largeObjects;extensions;extensionComments;collations;vacuum;analyze;dbProperties;ctidSplit;foreignKeyValidation
type SkipOption string

// SkipForeignKeyValidation is the entry the ForeignKeysUnvalidated condition
// reports on, and the one skip value that leaves its section copied.
const SkipForeignKeyValidation SkipOption = "foreignKeyValidation"

// The spec.clone.mode values. An empty value is pgcopydb.
const (
	CloneModePGCopyDB = "pgcopydb"
	CloneModeProxy    = "proxy"
)

// CloneOptions maps the pgcopydb clone surface. All fields are optional; a zero
// value means the operator decides, which for most fields is pgcopydb's own default.
// It overrides three: tableJobs follows the worker's CPU request, and
// splitTablesLargerThan and splitMaxParts turn on same-table concurrency. See docs/configuration.md.
// +kubebuilder:validation:XValidation:rule="!(has(self.allDatabases) && self.allDatabases && has(self.dropIfExists) && self.dropIfExists)",message="allDatabases cannot be combined with dropIfExists: the maintenance database cannot be dropped"
// +kubebuilder:validation:XValidation:rule="!(has(self.ownerAfterRestore) && !(has(self.noOwner) && self.noOwner))",message="ownerAfterRestore requires noOwner: true, or pg_restore assigns the source owners and the handover covers only part of the schema"
// +kubebuilder:validation:XValidation:rule="!(has(self.ownerAfterRestore) && has(self.allDatabases) && self.allDatabases)",message="ownerAfterRestore cannot be combined with allDatabases: the handover runs in the target connection's database only"
// +kubebuilder:validation:XValidation:rule="has(self.ownerAfterRestore) == has(oldSelf.ownerAfterRestore) && (!has(self.ownerAfterRestore) || self.ownerAfterRestore == oldSelf.ownerAfterRestore)",message="ownerAfterRestore is immutable: the preflight probes the target role before the first attempt, and the handover Job is built once"
// +kubebuilder:validation:XValidation:rule="!(has(self.failOnForeignKeyViolation) && self.failOnForeignKeyViolation && has(self.skip) && 'foreignKeyValidation' in self.skip)",message="failOnForeignKeyViolation cannot be combined with the foreignKeyValidation skip entry: the entry refuses the scan that finds a violated foreign key, so the field would have nothing to fail on and the run would succeed over violating rows"
type CloneOptions struct {
	// mode selects how the base copy runs. Unset or pgcopydb is the logical copy
	// with pgcopydb. proxy copies the data directory of a stopped cluster through
	// a relay and takes its settings from spec.proxy. Immutable.
	// +kubebuilder:validation:Enum=pgcopydb;proxy
	// +optional
	Mode string `json:"mode,omitempty"`

	// allDatabases clones the whole instance, including postgres, and creates missing target databases; roles are implied.
	// Both connections must name a maintenance database and use superuser roles.
	// Filters and skips apply to every database; job counts are global across databases.
	// Immutable: retries and compares reuse the work directory this mode lays out.
	// +optional
	AllDatabases bool `json:"allDatabases,omitempty"`

	// tableJobs is the number of concurrent table COPY workers (pgcopydb
	// --table-jobs). Unset follows the worker's CPU request, minimum four. Each
	// job also gets a concurrent VACUUM ANALYZE backend on the target, so N
	// here means up to 2N target connections while the copy runs, unless
	// deferIndexes moves the vacuum pool after it.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TableJobs int32 `json:"tableJobs,omitempty"`

	// indexJobs is the number of concurrent CREATE INDEX workers (--index-jobs).
	// Unset leaves pgcopydb's default of four. Size it against the TARGET, not
	// the worker: pgcopydb sets maintenance_work_mem to 1GB per index worker,
	// overriding the server's own setting, so four jobs authorise 4GB there.
	// +kubebuilder:validation:Minimum=1
	// +optional
	IndexJobs int32 `json:"indexJobs,omitempty"`

	// restoreJobs is pg_restore --jobs (--restore-jobs); 0 follows indexJobs.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RestoreJobs int32 `json:"restoreJobs,omitempty"`

	// largeObjectsJobs is the number of concurrent large-object workers.
	// +kubebuilder:validation:Minimum=1
	// +optional
	LargeObjectsJobs int32 `json:"largeObjectsJobs,omitempty"`

	// splitTablesLargerThan enables same-table concurrency for tables at or
	// above this size (--split-tables-larger-than), rendered to bytes. Unset
	// defaults to 512Mi. Splitting needs a single-column integer key, or it
	// falls back to ctid ranges. See docs/operations/performance.md.
	// +optional
	SplitTablesLargerThan *resource.Quantity `json:"splitTablesLargerThan,omitempty"`

	// splitMaxParts caps the number of parts per table (--split-max-parts).
	// Unset defaults to 8, so a very large table cannot fan out into hundreds
	// of parts and catalog rows.
	// +kubebuilder:validation:Minimum=0
	// +optional
	SplitMaxParts int32 `json:"splitMaxParts,omitempty"`

	// estimateTableSizes bases split decisions on pg_class page-count estimates
	// instead of exact size queries (--estimate-table-sizes). To refresh those,
	// pgcopydb first runs vacuumdb --analyze-only (with tableJobs workers) on
	// the SOURCE; add "analyze" to skip to leave the source untouched.
	// +optional
	EstimateTableSizes bool `json:"estimateTableSizes,omitempty"`

	// dropIfExists issues pg_restore --clean --if-exists on the target. A live
	// migration needs it to start over after pgcopydb refuses to resume its copy;
	// without it, the Migration fails terminally as SnapshotLost.
	// +optional
	DropIfExists bool `json:"dropIfExists,omitempty"`

	// startOver selects what happens when a live migration's copy snapshot is
	// lost and dropIfExists lets the next attempt start the copy over. Automatic,
	// the default when unset, starts over at once. Manual holds the next attempt
	// (RetryHeld, reason StartOverApprovalRequired) until startOverApprovedAttempt
	// names it, so a person decides between a start-over and deleting the Migration.
	// +kubebuilder:validation:Enum=Automatic;Manual
	// +optional
	StartOver string `json:"startOver,omitempty"`

	// startOverApprovedAttempt approves one start-over under startOver Manual: the
	// attempt with this number may start the copy over. The RetryHeld message names
	// the number to set. Other attempts stay held.
	// +kubebuilder:validation:Minimum=1
	// +optional
	StartOverApprovedAttempt int32 `json:"startOverApprovedAttempt,omitempty"`

	// roles copies roles before the clone (--roles). Needs superuser on the
	// source unless noRolePasswords is also set.
	// +optional
	Roles bool `json:"roles,omitempty"`

	// noRolePasswords dumps roles without passwords (--no-role-passwords),
	// avoiding the superuser requirement of roles, but not of allDatabases.
	// +optional
	NoRolePasswords bool `json:"noRolePasswords,omitempty"`

	// noOwner skips ALTER OWNER on restore (--no-owner).
	// +optional
	NoOwner bool `json:"noOwner,omitempty"`

	// ownerAfterRestore hands the restored objects to this role once the worker
	// has finished. Needs noOwner: true, or pg_restore assigns the source owners
	// and the handover covers only part of the schema. Immutable.
	// The operator quotes the name as an identifier, so give it unquoted.
	// See docs/reference/prerequisites.md.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[^"\x00-\x1F\x7F]+$`
	// +kubebuilder:validation:XValidation:rule="size(bytes(self)) <= 63",message="PostgreSQL role names are limited to 63 bytes (NAMEDATALEN); a longer name is truncated and can name a different role"
	// +optional
	OwnerAfterRestore string `json:"ownerAfterRestore,omitempty"`

	// noACL skips GRANT/REVOKE on restore (--no-acl).
	// +optional
	NoACL bool `json:"noACL,omitempty"`

	// noComments skips COMMENT statements (--no-comments).
	// +optional
	NoComments bool `json:"noComments,omitempty"`

	// noTablespaces skips tablespace selection (--no-tablespaces).
	// +optional
	NoTablespaces bool `json:"noTablespaces,omitempty"`

	// useCopyBinary uses COPY WITH (FORMAT BINARY) (--use-copy-binary), on by
	// default. pgcopydb falls back to text for any table with a column whose
	// binary encoding is not safe, so the choice is per table. Set it false to
	// force text everywhere. See docs/operations/performance.md.
	// +kubebuilder:default=true
	// +optional
	UseCopyBinary *bool `json:"useCopyBinary,omitempty"`

	// failFast stops the whole run on the first failed child (--fail-fast).
	// +optional
	FailFast bool `json:"failFast,omitempty"`

	// deferIndexes builds indexes, constraints and VACUUM ANALYZE once every table is
	// copied (--defer-indexes), so the copy runs without index builds on the target and
	// the clone takes longer. Immutable. Preflight checks the runner's pgcopydb help
	// for the flag. See docs/operations/performance.md.
	// +optional
	DeferIndexes bool `json:"deferIndexes,omitempty"`

	// failOnForeignKeyViolation fails the run on the first foreign key that
	// rows already on the target violate (PGCOPYDB_FAIL_ON_FK_VIOLATION).
	// By default pgcopydb goes on and lists every such foreign key in
	// schema/fkeys-violated.json on the work volume: one it can create
	// NOT VALID stays on the target and the run succeeds, and one that
	// PostgreSQL refuses NOT VALID for (a partitioned table before PostgreSQL
	// 18) is left off the target and ends the run with an error that a retry
	// alone cannot fix, because the source still holds the rows that violate
	// the key. Either way the operator sets the ForeignKeysViolated condition.
	// Set this before the first attempt: a resume after a tolerated run passes
	// anyway, because pgcopydb skips a constraint that already exists.
	// Admission rejects it beside the foreignKeyValidation skip entry, which
	// refuses the scan this field reacts to. See docs/operations/live-migration.md.
	// +optional
	FailOnForeignKeyViolation bool `json:"failOnForeignKeyViolation,omitempty"`

	// skip lists base-copy sections to skip.
	// +listType=set
	// +optional
	Skip []SkipOption `json:"skip,omitempty"`

	// filters is rendered to the pgcopydb --filters INI file.
	// +optional
	Filters *Filters `json:"filters,omitempty"`
}

// Filters maps the pgcopydb --filters INI sections. pgcopydb rejects some
// combinations (for example include-only-table with exclude-table); those are
// enforced by CEL below and surfaced as validation errors.
// +kubebuilder:validation:XValidation:rule="!(has(self.includeOnlyTables) && (has(self.excludeTables) || has(self.excludeSchemas)))",message="includeOnlyTables cannot be combined with excludeTables or excludeSchemas"
// +kubebuilder:validation:XValidation:rule="!(has(self.includeOnlySchemas) && has(self.excludeSchemas))",message="includeOnlySchemas cannot be combined with excludeSchemas"
// +kubebuilder:validation:XValidation:rule="!(has(self.includeOnlyExtensions) && has(self.excludeExtensions))",message="includeOnlyExtensions cannot be combined with excludeExtensions"
type Filters struct {
	// +optional
	IncludeOnlyTables []string `json:"includeOnlyTables,omitempty"`
	// +optional
	ExcludeTables []string `json:"excludeTables,omitempty"`
	// +optional
	IncludeOnlySchemas []string `json:"includeOnlySchemas,omitempty"`
	// +optional
	ExcludeSchemas []string `json:"excludeSchemas,omitempty"`
	// +optional
	ExcludeIndexes []string `json:"excludeIndexes,omitempty"`
	// +optional
	ExcludeTableData []string `json:"excludeTableData,omitempty"`
	// +optional
	IncludeOnlyExtensions []string `json:"includeOnlyExtensions,omitempty"`
	// +optional
	ExcludeExtensions []string `json:"excludeExtensions,omitempty"`
}

// WorkVolume configures the PVC that holds the pgcopydb work directory. This
// is the unit of resumability and MUST survive pod restarts.
type WorkVolume struct {
	// storageClassName selects the StorageClass; empty uses the cluster default.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// size is the requested volume size.
	// +kubebuilder:default="10Gi"
	// +optional
	Size resource.Quantity `json:"size,omitempty"`
}

// RunnerSpec configures the migration worker pod.
type RunnerSpec struct {
	// image overrides the runner image (default: operator-configured).
	// +optional
	Image string `json:"image,omitempty"`
	// resources sets the runner container resource requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
}

// PluginPGOutput names PostgreSQL's built-in logical decoding plugin.
const PluginPGOutput = "pgoutput"

// FollowModeSQLite and FollowModePerformance are the values of spec.follow.mode;
// an unset mode means sqlite.
const (
	FollowModeSQLite      = "sqlite"
	FollowModePerformance = "performance"
)

// PluginWal2json is the one decoding plugin the operator special-cases: it
// ships outside PostgreSQL, so it carries both the preflight's cannot-verify
// note and the numeric-as-string knob.
const PluginWal2json = "wal2json"

// FollowOptions enables live migration: clone under a replication slot, then
// stream and apply changes until cutover (pgcopydb clone --follow).
// +kubebuilder:validation:XValidation:rule="!(has(self.wal2jsonNumericAsString) && self.wal2jsonNumericAsString) || (has(self.plugin) && self.plugin == 'wal2json')",message="wal2jsonNumericAsString configures the wal2json plugin and does nothing under any other; set plugin: wal2json or drop the field"
// +kubebuilder:validation:XValidation:rule="!has(self.unloggedTables) || size(self.unloggedTables) == 0 || (has(self.enabled) && self.enabled && (!has(self.plugin) || self.plugin == 'pgoutput') && !has(self.publication) && !has(self.slotName))",message="unloggedTables requires pgoutput follow with an operator-managed slot and publication"
// +kubebuilder:validation:XValidation:rule="!has(self.insertOnlyTables) || size(self.insertOnlyTables) == 0 || (has(self.enabled) && self.enabled && (!has(self.plugin) || self.plugin == 'pgoutput') && !has(self.publication) && !has(self.slotName))",message="insertOnlyTables requires pgoutput follow with an operator-managed slot and publication"
// +kubebuilder:validation:XValidation:rule="!has(self.walWorkers) || self.walWorkers <= 1 || (has(self.enabled) && self.enabled && (!has(self.plugin) || self.plugin == 'pgoutput') && !has(self.publication) && (!has(self.unloggedTables) || size(self.unloggedTables) == 0) && (!has(self.insertOnlyTables) || size(self.insertOnlyTables) == 0))",message="walWorkers above 1 requires follow.enabled, plugin pgoutput, no publication, and no unloggedTables or insertOnlyTables"
// +kubebuilder:validation:XValidation:rule="!has(self.walWorkers) || self.walWorkers <= 1 || !has(self.slotName) || size(self.slotName) <= 51",message="walWorkers above 1 requires a slotName of at most 51 characters"
// +kubebuilder:validation:XValidation:rule="!has(self.highTrafficTables) || size(self.highTrafficTables) == 0 || (has(self.walWorkers) && self.walWorkers > 1 && size(self.highTrafficTables) <= self.walWorkers)",message="highTrafficTables requires walWorkers above 1 and at most walWorkers entries"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || self.mode != 'performance' || (has(self.enabled) && self.enabled && (!has(self.plugin) || self.plugin == 'pgoutput') && !has(self.publication) && (!has(self.unloggedTables) || size(self.unloggedTables) == 0) && (!has(self.highTrafficTables) || size(self.highTrafficTables) == 0))",message="mode performance requires follow.enabled, plugin pgoutput, no publication, and no unloggedTables or highTrafficTables"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || self.mode != 'performance' || !has(self.walWorkers) || self.walWorkers <= 1",message="mode performance requires walWorkers unset or 1; use mode sqlite for more than one WAL worker"
// +kubebuilder:validation:XValidation:rule="!has(self.slotName) || !self.slotName.matches('_[wt][0-9]+$')",message="slotName must not end in _w<digits> or _t<digits>, which WAL workers use for their slots and publications"
// +kubebuilder:validation:XValidation:rule="!has(self.holdSnapshot) || !self.holdSnapshot || (has(self.enabled) && self.enabled && !has(self.publication) && (!has(self.walWorkers) || self.walWorkers <= 1) && (!has(self.unloggedTables) || size(self.unloggedTables) == 0) && (!has(self.insertOnlyTables) || size(self.insertOnlyTables) == 0))",message="holdSnapshot requires follow.enabled, no publication, walWorkers unset or 1, and no unloggedTables or insertOnlyTables"
type FollowOptions struct {
	// enabled turns the migration into a live one.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// plugin is the logical decoding plugin (--plugin).
	// +kubebuilder:validation:Enum=pgoutput;wal2json;test_decoding
	// +kubebuilder:default=pgoutput
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// slotName overrides the replication slot name (--slot-name). Empty means a
	// generated name unique to this Migration; set it only when deliberately
	// fanning several migrations out of one source. The pattern is PostgreSQL's
	// own slot-name charset, which the operator relies on when it interpolates it into SQL.
	// +kubebuilder:validation:Pattern=`^[a-z0-9_]+$`
	// +kubebuilder:validation:MaxLength=63
	// +optional
	SlotName string `json:"slotName,omitempty"`

	// publication names a pre-created publication (--publication); empty lets
	// pgcopydb create and drop its own.
	// +optional
	Publication string `json:"publication,omitempty"`

	// wal2jsonNumericAsString makes wal2json emit numeric values as JSON
	// strings (--wal2json-numeric-as-string), preserving precision a JSON
	// number would lose. Only meaningful with plugin wal2json; admission
	// rejects it under any other plugin.
	// +optional
	Wal2jsonNumericAsString bool `json:"wal2jsonNumericAsString,omitempty"`

	// replayNoOpUpdates replays UPDATEs that change no columns
	// (--replay-no-op-updates), needed when target triggers must fire.
	// +optional
	ReplayNoOpUpdates bool `json:"replayNoOpUpdates,omitempty"`

	// applyGroupTransactions caps how many source transactions apply commits
	// in one target transaction (PGCOPYDB_APPLY_GROUP_TXNS). Unset leaves
	// pgcopydb's default of 100; 1 commits every source transaction on its own.
	// +kubebuilder:validation:Minimum=1
	// +optional
	ApplyGroupTransactions int32 `json:"applyGroupTransactions,omitempty"`

	// mode selects how pgcopydb follows changes (PGCOPYDB_FOLLOW_MODE). Unset or
	// sqlite keeps the SQLite spool, and one slot per worker above one worker.
	// performance spools pgoutput as received and applies it on one slot.
	// +kubebuilder:validation:Enum=sqlite;performance
	// +optional
	Mode string `json:"mode,omitempty"`

	// holdSnapshot keeps the copy snapshot open in a separate holder Job
	// (pgcopydb snapshot --follow) until the base copy is done. The holder
	// creates the replication slot and its publication, and every worker
	// attempt reads under that snapshot. A suspended or failed worker then
	// resumes the copy (--resume without --not-consistent) instead of starting
	// over. While the holder runs, VACUUM on the source cannot remove rows that
	// the snapshot can still see, also while the Migration is suspended. The
	// holder and the worker share the work volume, so the worker runs on the
	// holder's node. The holder creates the publication without the clone
	// filters, so table and schema filters are not allowed with it. Immutable
	// with follow. See docs/operations/live-migration.md.
	// +optional
	HoldSnapshot bool `json:"holdSnapshot,omitempty"`

	// walWorkers is the number of parallel CDC streams pgcopydb runs, each with
	// its own replication slot and target replication origin. Unset or 1 keeps
	// the single stream. It reaches pgcopydb as PGCOPYDB_WAL_WORKERS.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	// +optional
	WalWorkers int32 `json:"walWorkers,omitempty"`

	// highTrafficTables lists schema-qualified tables that each get a WAL
	// worker of their own and never share one with each other.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:Pattern=`^[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}$`
	// +listType=set
	// +optional
	HighTrafficTables []string `json:"highTrafficTables,omitempty"`

	// allowMissingReplicaIdentity acknowledges tables the preflight replica-identity audit
	// would otherwise fail on, as schema-qualified names exactly as the preflight prints them
	// ("*" covers every offender). UPDATE or DELETE on an acknowledged table still fails on the
	// source at write time, so acknowledge only read-only or insert-only ones. Immutable with follow.
	// +kubebuilder:validation:XValidation:rule="self.all(x, x != '')",message="entries must be non-empty table names (or \"*\")"
	// +listType=set
	// +optional
	AllowMissingReplicaIdentity []string `json:"allowMissingReplicaIdentity,omitempty"`

	// unloggedTables acknowledges tables that MUST NOT participate in follow
	// or content verification. SchemaOnly restores an empty table. CopyOnce
	// copies its initial rows, which can become stale before cutover.
	// Tables MUST be ordinary, non-partitioned UNLOGGED source tables.
	// Immutable with follow. See docs/configuration.md.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=table
	// +optional
	UnloggedTables []UnloggedTable `json:"unloggedTables,omitempty"`

	// insertOnlyTables copies the initial rows and follows INSERTs only.
	// UPDATE, DELETE and TRUNCATE are not replicated. The operator excludes
	// these tables from content verification and reports the partial policy.
	// Tables MUST be ordinary, non-partitioned LOGGED source tables.
	// This does not change allowMissingReplicaIdentity.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}$`
	// +listType=set
	// +optional
	InsertOnlyTables []string `json:"insertOnlyTables,omitempty"`

	// maxCatchupLag is the replication lag under which the migration counts
	// as caught up (the CaughtUp condition and Automatic cutover trigger).
	// +kubebuilder:default="16Mi"
	// +optional
	MaxCatchupLag *resource.Quantity `json:"maxCatchupLag,omitempty"`
}

// UnloggedSchemaOnly and UnloggedCopyOnce select the initial copy scope.
const (
	UnloggedSchemaOnly = "SchemaOnly"
	UnloggedCopyOnce   = "CopyOnce"
)

// UnloggedTable selects one table that has no change stream.
type UnloggedTable struct {
	// table is an exact, lowercase schema-qualified name. Patterns are not supported.
	// +kubebuilder:validation:Pattern=`^[a-z_][a-z0-9_]{0,62}\.[a-z_][a-z0-9_]{0,62}$`
	// +required
	Table string `json:"table"`
	// mode selects whether the initial copy includes rows.
	// +kubebuilder:validation:Enum=SchemaOnly;CopyOnce
	// +required
	Mode string `json:"mode"`
}

// PreflightOptions enables preflight gates that are off by default. Mutable
// until the preflight Job is created.
type PreflightOptions struct {
	// requireSameMajorVersion fails preflight when the source and target
	// PostgreSQL major versions differ. Minor versions are ignored. Off by
	// default because a cross-major upgrade is a main use of pgcopydb.
	// Each server is asked for server_version_num, not the spec or image tag.
	// +optional
	RequireSameMajorVersion bool `json:"requireSameMajorVersion,omitempty"`
}

// VerificationOptions selects pgcopydb compare checks, all off by default because
// all are expensive. schema and data run on the success path, and their results
// are information, not a gate: a mismatch sets Verified to False and emits a
// warning event, but the Migration still completes. rehearsal runs while a live
// migration streams and reports only its own run. Mutable until completion.
// See docs/operations/verification.md.
type VerificationOptions struct {
	// schema runs pgcopydb compare schema: tables, columns, indexes,
	// constraints, and sequence values as pgcopydb models them. Not a full
	// DDL diff (no functions, triggers, ACLs, defaults).
	// +optional
	Schema bool `json:"schema,omitempty"`

	// data runs pgcopydb compare data: per-table row counts and full-table
	// checksums. Expensive: budget a sequential scan of every table on both
	// sides.
	// +optional
	Data bool `json:"data,omitempty"`

	// rehearsal runs pgcopydb compare data once while a live migration streams,
	// to measure how long the compare in the cutover window takes. It needs
	// follow.enabled and cutover.mode Manual. Each change from false to true
	// starts one run; the run never sets Verified or the phase, and differing
	// tables are expected while the target still applies changes.
	// +optional
	Rehearsal bool `json:"rehearsal,omitempty"`

	// tableJobs is the number of tables pgcopydb compare data checks at the same
	// time (--table-jobs), in the drain verify of the cutover, in the data check,
	// and in the rehearsal. Unset keeps pgcopydb's default of four. Each job
	// holds one checksum query on the source and one on the target, so the
	// servers need a free core per job on each side. A change reaches the next
	// compare Job that starts, not one that runs.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	// +optional
	TableJobs int32 `json:"tableJobs,omitempty"`
}

// VerificationResult is one compare check's outcome.
type VerificationResult struct {
	// check is the pgcopydb compare subcommand: schema or data.
	// +kubebuilder:validation:Enum=schema;data
	Check string `json:"check"`

	// passed is false when that compare reported differences.
	Passed bool `json:"passed"`

	// startedAt is when the check's Job started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// completedAt is when the check's Job completed or failed.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// The outcomes of a verification rehearsal.
const (
	RehearsalRunning   = "Running"
	RehearsalCompleted = "Completed"
	RehearsalCanceled  = "Canceled"
	RehearsalFailed    = "Failed"
)

// Who validates the foreign keys of a live migration.
const (
	// ForeignKeysPgcopydb leaves the foreign keys to pgcopydb: post-data, or
	// with follow.walWorkers above 1 its pass at endpos.
	ForeignKeysPgcopydb = "Pgcopydb"
	// ForeignKeysOperator runs the foreign key step while the migration streams.
	ForeignKeysOperator = "Operator"
)

// ForeignKeyStepOptions configures the foreign key step: after the base copy
// and before the cutover, the operator validates the foreign keys on the
// target, several tables at the same time, while the stream keeps the target
// current. The cutover waits for the step. See
// docs/operations/foreign-keys.md.
type ForeignKeyStepOptions struct {
	// mode Operator runs the step. Pgcopydb (the default) runs none.
	// +kubebuilder:validation:Enum=Pgcopydb;Operator
	// +optional
	Mode string `json:"mode,omitempty"`

	// jobs is how many tables (or leaf partitions) the step works on at the
	// same time. Each holds one session on the target. Default 4.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	// +optional
	Jobs int32 `json:"jobs,omitempty"`

	// lockTimeout is the lock_timeout of each statement, as a PostgreSQL
	// interval. A statement that waits longer starts again after a pause, up
	// to 30 times. Default 5s.
	// +kubebuilder:validation:Pattern=`^[1-9][0-9]*(ms|s|min)$`
	// +optional
	LockTimeout string `json:"lockTimeout,omitempty"`

	// nestedLoop sets enable_hashjoin and enable_mergejoin off in the
	// validating session. Auto (the default) does so when the referenced table
	// is partitioned: the check then reads one partition per row instead of
	// all of them.
	// +kubebuilder:validation:Enum=Auto;Always;Never
	// +optional
	NestedLoop string `json:"nestedLoop,omitempty"`

	// createWhileStreaming lets the step create the foreign keys that pgcopydb
	// keeps back until endpos when follow.walWorkers is above 1. pgcopydb
	// then finds them validated and skips them. Set it only when the source
	// truncates no referenced table until the cutover: a WAL worker replays
	// such a TRUNCATE alone, and the key makes it fail.
	// +optional
	CreateWhileStreaming bool `json:"createWhileStreaming,omitempty"`

	// analyzePartitionedTables runs ANALYZE on each partitioned table of the
	// target before the step validates. Autovacuum never analyzes a
	// partitioned table, so without this the planner has no statistics for it,
	// both in the validation and after the cutover. Before PostgreSQL 18 the
	// ANALYZE of a parent also reads all its partitions.
	// +optional
	AnalyzePartitionedTables bool `json:"analyzePartitionedTables,omitempty"`

	// acceptNotValid lets the cutover start although the step left foreign
	// keys NOT VALID or not created. Without it the cutover waits until a
	// retry finds them all valid.
	// +optional
	AcceptNotValid bool `json:"acceptNotValid,omitempty"`

	// retry starts the step again when it changes, for example after the
	// rows that violate a key were repaired. The new run skips the keys that
	// are valid already.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Retry int32 `json:"retry,omitempty"`
}

// The outcomes of a foreign key step run.
const (
	ForeignKeyStepRunning   = "Running"
	ForeignKeyStepCompleted = "Completed"
	ForeignKeyStepFailed    = "Failed"
)

// ForeignKeyProblem is one foreign key that the step did not leave valid.
type ForeignKeyProblem struct {
	// key is the schema-qualified table and the constraint name.
	Key string `json:"key"`
	// relation is the table or leaf partition of the unit that failed.
	// +optional
	Relation string `json:"relation,omitempty"`
	// outcome is violated (rows of the target violate it), failed (another
	// error or no lock), or deferred (left to pgcopydb at endpos).
	Outcome string `json:"outcome"`
	// detail is the PostgreSQL DETAIL or ERROR line, for example the key value
	// of one violating row.
	// +optional
	Detail string `json:"detail,omitempty"`
}

// ForeignKeyStepStatus records the latest run of the foreign key step.
type ForeignKeyStepStatus struct {
	// run counts the runs. Run n is the Job named after the Migration plus -fkeys-n.
	// +optional
	Run int32 `json:"run,omitempty"`

	// retry is the spec.foreignKeys.retry value that started this run.
	// +optional
	Retry int32 `json:"retry,omitempty"`

	// +optional
	JobName string `json:"jobName,omitempty"`

	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// outcome is Completed when the run wrote its summary, whatever the
	// summary says, and Failed when it wrote none.
	// +kubebuilder:validation:Enum=Running;Completed;Failed
	// +optional
	Outcome string `json:"outcome,omitempty"`

	// keys is how many foreign keys of the source the run found with both
	// tables on the target.
	// +optional
	Keys int32 `json:"keys,omitempty"`
	// validated is how many of them are valid on the target.
	// +optional
	Validated int32 `json:"validated,omitempty"`
	// violated is how many stay NOT VALID or not created because rows of the
	// target violate them.
	// +optional
	Violated int32 `json:"violated,omitempty"`
	// failed is how many stay NOT VALID or not created for another reason.
	// +optional
	Failed int32 `json:"failed,omitempty"`
	// deferred is how many the run left to pgcopydb at endpos.
	// +optional
	Deferred int32 `json:"deferred,omitempty"`

	// analyzedTables is how many partitioned tables the run analyzed.
	// +optional
	AnalyzedTables int32 `json:"analyzedTables,omitempty"`

	// problems lists up to 10 keys that are violated or failed.
	// +listType=atomic
	// +optional
	Problems []ForeignKeyProblem `json:"problems,omitempty"`

	// +optional
	Message string `json:"message,omitempty"`
}

// VerificationRehearsalStatus records the latest spec.verification.rehearsal run.
type VerificationRehearsalStatus struct {
	// armed is true from the start of a run until rehearsal is set back to
	// false and no pod of the run is left. A run starts only while it is false.
	// Always written, so a wait for false can match.
	// +optional
	Armed bool `json:"armed"`

	// run counts the runs. Run n is the Job named after the Migration plus -rehearsal-n.
	// +optional
	Run int32 `json:"run,omitempty"`

	// +optional
	JobName string `json:"jobName,omitempty"`

	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// completedAt is when the run completed, failed, or was canceled.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// outcome is Completed when compare data wrote a report, whatever the
	// report says: tables differ while the target still applies changes.
	// +kubebuilder:validation:Enum=Running;Completed;Canceled;Failed
	// +optional
	Outcome string `json:"outcome,omitempty"`

	// +optional
	Message string `json:"message,omitempty"`
}

// The kinds of compare data run whose progress status.verificationProgress reports.
const (
	VerificationProgressRehearsal = "rehearsal"
	VerificationProgressDrain     = "drain"
	VerificationProgressData      = "data"
)

// VerificationProgress is the latest progress sample of one compare data run,
// read from the compare progress lines its Job logs. Runners older than
// 0.18.144.g86bf908 log none, so they leave no item.
type VerificationProgress struct {
	// kind is the run: rehearsal (spec.verification.rehearsal), drain (the
	// cutover's drain verify, only when it compares), or data (spec.verification.data).
	// +kubebuilder:validation:Enum=rehearsal;drain;data
	Kind string `json:"kind"`

	// jobName is the Job that logged the sample. Creating the next Job of the
	// same kind removes the item, and that Job's first sample adds it back.
	JobName string `json:"jobName"`

	// observedAt is when the operator last read the sample from the Job's log.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`

	// final is true for the line pgcopydb logs once every compare worker has
	// exited. A worker that stopped leaves the tables it never reached
	// uncompared, so comparedTables can be below plannedTables. false is a
	// sample from a running compare, or the last one of a run that ended
	// before that line.
	// +optional
	Final bool `json:"final"`

	// plannedTables is the number of tables the run compares.
	// +optional
	PlannedTables int64 `json:"plannedTables,omitempty"`
	// comparedTables counts the finished tables: matching, differing, and failed.
	// +optional
	ComparedTables int64 `json:"comparedTables,omitempty"`
	// plannedBytes is the size of the planned tables on the source.
	// +optional
	PlannedBytes *resource.Quantity `json:"plannedBytes,omitempty"`
	// comparedBytes is the source size of the finished tables.
	// +optional
	ComparedBytes *resource.Quantity `json:"comparedBytes,omitempty"`
	// comparedRows sums the source rows of the tables that match or differ.
	// +optional
	ComparedRows int64 `json:"comparedRows,omitempty"`
	// differingTables counts the tables whose row count or checksum differs.
	// +optional
	DifferingTables int64 `json:"differingTables,omitempty"`
	// failedTables counts the tables whose checksum query failed.
	// +optional
	FailedTables int64 `json:"failedTables,omitempty"`
	// elapsed is the time since compare data started, its schema read included.
	// +optional
	Elapsed *metav1.Duration `json:"elapsed,omitempty"`

	// inFlight lists the tables being compared, oldest first, at most 64.
	// +listType=atomic
	// +optional
	InFlight []VerificationTableProgress `json:"inFlight,omitempty"`
}

// VerificationTableProgress is one table a compare data run is on.
type VerificationTableProgress struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
	// bytes is the table's size on the source.
	// +optional
	Bytes *resource.Quantity `json:"bytes,omitempty"`
	// elapsed is how long the table has been compared, in whole seconds.
	// +optional
	Elapsed *metav1.Duration `json:"elapsed,omitempty"`
}

// CutoverMode picks who pulls the trigger.
// +kubebuilder:validation:Enum=Manual;Automatic
type CutoverMode string

const (
	// CutoverManual waits for approval and confirmed catch-up.
	CutoverManual CutoverMode = "Manual"
	// CutoverAutomatic cuts over as soon as the migration is caught up.
	CutoverAutomatic CutoverMode = "Automatic"
)

// CutoverSpec controls when replication stops and the migration finalizes.
// Cutover means: writes to the source MUST already be stopped, the stream is
// frozen at the source's current LSN, drained, and sequences re-synced.
type CutoverSpec struct {
	// mode selects Manual (default) or Automatic cutover.
	// +kubebuilder:default=Manual
	// +optional
	Mode CutoverMode `json:"mode,omitempty"`

	// approved arms Manual cutover; confirmed catch-up starts it. Mutable.
	// Setting it back to false after cutover started has no effect.
	// +optional
	Approved bool `json:"approved,omitempty"`
}

// ReplicationStatus records source-visible feedback and the operator's cutover LSN.
type ReplicationStatus struct {
	// +optional
	SlotName string `json:"slotName,omitempty"`
	// writeLSN is the walsender's write position, with slot confirmed-flush fallback
	// when the migration role cannot read it.
	// +optional
	WriteLSN string `json:"writeLSN,omitempty"`
	// replayLSN is source-visible replay feedback, with slot confirmed-flush fallback.
	// It may include certified idle WAL beyond the last applied data transaction.
	// Post-cutover drain verification, not this position, proves target application.
	// +optional
	ReplayLSN string `json:"replayLSN,omitempty"`
	// endpos is the cutover LSN once set.
	// +optional
	Endpos string `json:"endpos,omitempty"`
	// lagBytes is the byte distance between the source WAL head and replayLSN.
	// +optional
	LagBytes *int64 `json:"lagBytes,omitempty"`
	// workers holds one entry per replication slot when walWorkers is above 1.
	// +listType=map
	// +listMapKey=slotName
	// +optional
	Workers []ReplicationWorkerStatus `json:"workers,omitempty"`
}

// ReplicationWorkerStatus is the replay position of one WAL worker slot when
// walWorkers is above 1. The aggregate ReplicationStatus fields hold the
// minimum over all slots.
type ReplicationWorkerStatus struct {
	// slotName is the replication slot of this worker.
	// +required
	SlotName string `json:"slotName"`
	// replayLSN is source-visible replay feedback for this slot.
	// +optional
	ReplayLSN string `json:"replayLSN,omitempty"`
	// lagBytes is the byte distance between the source WAL head and replayLSN.
	// +optional
	LagBytes *int64 `json:"lagBytes,omitempty"`
}

// MigrationEngine selects the migration implementation.
// +kubebuilder:validation:Enum=pgcopydb;rpgmigrate
type MigrationEngine string

const (
	MigrationEnginePGCopyDB   MigrationEngine = "pgcopydb"
	MigrationEngineRPGMigrate MigrationEngine = "rpgmigrate"
)

// The spec.proxy.role values.
const (
	ProxyRoleRelay    = "relay"
	ProxyRoleSender   = "sender"
	ProxyRoleReceiver = "receiver"
)

// The spec.proxy.platform values.
const (
	ProxyPlatformCrunchyPGO = "crunchy-pgo"
	ProxyPlatformPerconaPG  = "percona-pg"
	ProxyPlatformManual     = "manual"
)

// The spec.proxy.sourceInstance values.
const (
	ProxySourcePrimary = "primary"
	ProxySourceReplica = "replica"
)

// The modes of spec.proxy.link and of the legs under spec.proxy.peers.
const (
	ProxyLinkListen = "listen"
	ProxyLinkDial   = "dial"
)

// The spec.proxy.manual.walFiles values.
const (
	ProxyWALFilesRequired = "required"
	ProxyWALFilesAll      = "all"
)

// ProxyLocalRef names an object in the namespace of the Migration.
type ProxyLocalRef struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name"`
}

// ProxySession identifies one proxy run and its key material.
type ProxySession struct {
	// id names the run. The sender, the relay and the receiver object carry the same id.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	ID string `json:"id"`

	// secretRef names the Secret with the key material of this role, as
	// "manager proxy keygen" writes it for that role.
	// +required
	SecretRef ProxyLocalRef `json:"secretRef"`
}

// ProxyTakeover makes the helper listen behind a Service that exists already.
type ProxyTakeover struct {
	// service names a Service without selector that belongs to the cluster in clusterRef.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Service string `json:"service"`
}

// ProxyLinkService configures the Service the operator creates for a listening
// helper. It takes no external or fixed address.
type ProxyLinkService struct {
	// type is the Service type. Unset means ClusterIP.
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	// +optional
	Type corev1.ServiceType `json:"type,omitempty"`

	// annotations are copied to the Service.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// loadBalancerSourceRanges limits the clients of a LoadBalancer Service to these CIDRs.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=43
	// +listType=atomic
	// +optional
	LoadBalancerSourceRanges []string `json:"loadBalancerSourceRanges,omitempty"`
}

// ProxyLink configures the connection between a sender or receiver and the relay.
type ProxyLink struct {
	// mode is listen when the relay dials this side, and dial when this side
	// dials the relay at address.
	// +kubebuilder:validation:Enum=listen;dial
	// +required
	Mode string `json:"mode"`

	// takeover, with mode listen, listens behind the Service of the stopped cluster.
	// +optional
	Takeover *ProxyTakeover `json:"takeover,omitempty"`

	// service, with mode listen, configures the Service the operator creates.
	// +optional
	Service *ProxyLinkService `json:"service,omitempty"`

	// address, with mode dial, is the host:port of the relay.
	// +kubebuilder:validation:MaxLength=259
	// +optional
	Address string `json:"address,omitempty"`
}

// ProxyTransfer tunes the copy.
type ProxyTransfer struct {
	// channels is the number of parallel data connections of a sender, and how
	// many a relay serves: the relay MUST NOT carry less than the sender.
	// An absent transfer block means 4 too.
	// +kubebuilder:default=4
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	// +optional
	Channels int32 `json:"channels,omitempty"`

	// chunkSize is the size of one piece of a file that a sender transfers. Unset means 64Mi.
	// +optional
	ChunkSize *resource.Quantity `json:"chunkSize,omitempty"`
}

// ProxyApprovals carries the approvals of the gates in status.proxy.gates.
// Each value MUST equal metadata.uid of the cluster object in clusterRef, so an
// approval never applies to a cluster object that was created again.
type ProxyApprovals struct {
	// downtime allows a sender to stop the source.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Downtime string `json:"downtime,omitempty"`

	// replicaLoss accepts what a copy from a replica does not hold. The condition
	// Approved lists it.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	ReplicaLoss string `json:"replicaLoss,omitempty"`

	// stopTarget allows a receiver to stop the target and to keep it stopped until the copy is verified.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	StopTarget string `json:"stopTarget,omitempty"`

	// dataLoss allows a receiver to empty the data and WAL volumes of the target.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	DataLoss string `json:"dataLoss,omitempty"`
}

// ProxyPostCopy selects what a receiver does after the target has started.
type ProxyPostCopy struct {
	// recreateStanza upgrades the backup stanza of the target for the copied cluster, right after
	// the target is healthy. The old backups stay. A percona-pg receiver requires it.
	// +optional
	RecreateStanza bool `json:"recreateStanza,omitempty"`

	// fullBackup runs one full backup of the copied cluster, and waits for it.
	// +optional
	FullBackup bool `json:"fullBackup,omitempty"`
}

// ProxyPeer is one leg of a relay.
type ProxyPeer struct {
	// mode is listen when the peer dials the relay, and dial when the relay
	// dials the peer at address.
	// +kubebuilder:validation:Enum=listen;dial
	// +required
	Mode string `json:"mode"`

	// address, with mode dial, is the host:port of the peer.
	// +kubebuilder:validation:MaxLength=259
	// +optional
	Address string `json:"address,omitempty"`
}

// ProxyPeers configures both legs of a relay.
type ProxyPeers struct {
	// +required
	Sender ProxyPeer `json:"sender"`
	// +required
	Receiver ProxyPeer `json:"receiver"`
}

// ProxyVolume is one volume of a database instance and the PostgreSQL directory in it.
type ProxyVolume struct {
	// claimName is the PersistentVolumeClaim in the namespace of the Migration.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	ClaimName string `json:"claimName"`

	// directory is the PostgreSQL directory in the volume, relative to the root of
	// the volume, for example pg17 or pg17_wal. The copy reads and writes no file outside it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_][A-Za-z0-9._-]*(/[A-Za-z0-9_][A-Za-z0-9._-]*)*$`
	// +required
	Directory string `json:"directory"`
}

// ProxyVolumes are the volumes of one database instance, by what they hold.
// +kubebuilder:validation:XValidation:rule="!has(self.pgwal) || self.pgwal.claimName != self.pgdata.claimName || (self.pgwal.directory != self.pgdata.directory && !self.pgwal.directory.startsWith(self.pgdata.directory + '/') && !self.pgdata.directory.startsWith(self.pgwal.directory + '/'))",message="pgdata and pgwal must not name the same directory of one claim, or one inside the other"
type ProxyVolumes struct {
	// pgdata holds the data directory.
	// +required
	PGData ProxyVolume `json:"pgdata"`

	// pgwal holds the WAL directory. Unset means that the WAL is in pg_wal in the data directory.
	// +optional
	PGWAL *ProxyVolume `json:"pgwal,omitempty"`
}

// ProxyInstance is one target instance. Each instance gets its own writer.
type ProxyInstance struct {
	// name becomes part of the names of the writer Job and of its Service.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// volumes are the volumes of this instance.
	// +required
	Volumes ProxyVolumes `json:"volumes"`
}

// ProxyManual names the volumes for platform manual. The operator stops and
// starts no database there, so the volumes MUST be unmounted.
type ProxyManual struct {
	// volumes are the volumes a sender reads.
	// +optional
	Volumes *ProxyVolumes `json:"volumes,omitempty"`

	// instances are the target instances a receiver writes to.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Instances []ProxyInstance `json:"instances,omitempty"`

	// exclude drops from the copy of a sender the entries a "volume:glob" pattern matches, and all below them.
	// volume is pgdata or pgwal, and the glob is relative to the directory of that volume.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=512
	// +kubebuilder:validation:items:Pattern=`^(pgdata|pgwal):.+$`
	// +listType=atomic
	// +optional
	Exclude []string `json:"exclude,omitempty"`

	// walFiles selects what a sender takes from the WAL directory. required, the same as unset, takes the
	// segment files from the REDO segment of the latest checkpoint up and the history files. all takes the whole directory.
	// +kubebuilder:validation:Enum=required;all
	// +optional
	WALFiles string `json:"walFiles,omitempty"`
}

// ProxySpec configures one role of a proxy run. Three Migrations with the same
// session.id make one run: a sender at the source, a receiver at the target and
// a relay between them. Every reference resolves in the namespace of the Migration.
// +kubebuilder:validation:XValidation:rule="self.role == oldSelf.role",message="role is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="self.session == oldSelf.session",message="session is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="has(self.platform) == has(oldSelf.platform) && (!has(self.platform) || self.platform == oldSelf.platform)",message="platform is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="has(self.clusterRef) == has(oldSelf.clusterRef) && (!has(self.clusterRef) || self.clusterRef == oldSelf.clusterRef)",message="clusterRef is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="has(self.manual) == has(oldSelf.manual) && (!has(self.manual) || self.manual == oldSelf.manual)",message="manual is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="self.role != 'relay' || (has(self.peers) && !has(self.platform) && !has(self.clusterRef) && !has(self.link) && !has(self.manual))",message="role relay requires peers and forbids platform, clusterRef, link and manual"
// +kubebuilder:validation:XValidation:rule="self.role == 'relay' || (has(self.platform) && has(self.link) && !has(self.peers))",message="roles sender and receiver require platform and link and forbid peers"
// +kubebuilder:validation:XValidation:rule="!(has(self.platform) && self.platform == 'manual') || (has(self.manual) && (self.role != 'sender' || has(self.manual.volumes)) && (self.role != 'receiver' || has(self.manual.instances)))",message="platform manual requires manual, with volumes for a sender and instances for a receiver"
// +kubebuilder:validation:XValidation:rule="!has(self.platform) || self.platform == 'manual' || (has(self.clusterRef) && !has(self.manual))",message="platforms crunchy-pgo and percona-pg require clusterRef and forbid manual"
// +kubebuilder:validation:XValidation:rule="!has(self.sourceInstance) || (self.role == 'sender' && has(self.platform) && self.platform == 'crunchy-pgo')",message="sourceInstance requires role sender and platform crunchy-pgo"
// +kubebuilder:validation:XValidation:rule="has(self.sourceInstance) == has(oldSelf.sourceInstance) && (!has(self.sourceInstance) || self.sourceInstance == oldSelf.sourceInstance)",message="sourceInstance is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="!has(self.platform) || self.platform != 'percona-pg' || (has(self.postCopy) && has(self.postCopy.recreateStanza) && self.postCopy.recreateStanza)",message="platform percona-pg requires postCopy.recreateStanza: the archive of the target fails without a sign until the stanza is upgraded"
type ProxySpec struct {
	// role is what this Migration does in the run. Immutable.
	// +kubebuilder:validation:Enum=relay;sender;receiver
	// +required
	Role string `json:"role"`

	// session identifies the run and its key material. Immutable.
	// +required
	Session ProxySession `json:"session"`

	// platform names the operator that manages the database, or manual when
	// the Migration names the volumes itself. crunchy-pgo runs for a sender,
	// percona-pg for a receiver. Sender and receiver only. Immutable.
	// +kubebuilder:validation:Enum=crunchy-pgo;percona-pg;manual
	// +optional
	Platform string `json:"platform,omitempty"`

	// clusterRef names the cluster object of the platform: the PostgresCluster of
	// crunchy-pgo or the PerconaPGCluster of percona-pg. Immutable.
	// +optional
	ClusterRef *ProxyLocalRef `json:"clusterRef,omitempty"`

	// sourceInstance selects the instance of a crunchy-pgo source that a sender
	// copies. primary stops the whole cluster. replica stops one replica and the
	// primary keeps running. Unset means primary. Sender only. Immutable.
	// +kubebuilder:validation:Enum=primary;replica
	// +optional
	SourceInstance string `json:"sourceInstance,omitempty"`

	// runAsUser is the uid, and on the writers the fsGroup, of the helper pods.
	// It MUST own the files of the database.
	// +kubebuilder:default=26
	// +kubebuilder:validation:Minimum=1
	// +optional
	RunAsUser *int64 `json:"runAsUser,omitempty"`

	// link configures the connection to the relay. Sender and receiver only.
	// +optional
	Link *ProxyLink `json:"link,omitempty"`

	// transfer tunes the copy.
	// +optional
	Transfer ProxyTransfer `json:"transfer,omitzero"`

	// approvals carries the approvals of the gates in status.proxy.gates. Mutable.
	// +optional
	Approvals ProxyApprovals `json:"approvals,omitzero"`

	// postCopy selects the steps of a receiver after the target has started.
	// +optional
	PostCopy ProxyPostCopy `json:"postCopy,omitzero"`

	// peerFacts are the facts the sender published in its status.proxy.facts,
	// for a receiver to compare before the relay connects both. Mutable.
	// +kubebuilder:validation:MaxProperties=64
	// +optional
	PeerFacts map[string]string `json:"peerFacts,omitempty"`

	// peers configures both legs of a relay. Relay only.
	// +optional
	Peers *ProxyPeers `json:"peers,omitempty"`

	// manual names the volumes for platform manual. Immutable.
	// +optional
	Manual *ProxyManual `json:"manual,omitempty"`
}

// MigrationSpec is the desired state of a Migration. source and target are
// immutable after creation (a migration is a one-shot job, like batch/v1 Job),
// except target.synchronousCommit. With clone.mode proxy, spec.proxy replaces both.
// +kubebuilder:validation:XValidation:rule="!(has(self.clone) && has(self.clone.allDatabases) && self.clone.allDatabases && has(self.follow) && has(self.follow.enabled) && self.follow.enabled)",message="allDatabases cannot be combined with follow.enabled: pgcopydb ignores follow in this mode"
// +kubebuilder:validation:XValidation:rule="!(has(self.clone) && has(self.clone.allDatabases) && self.clone.allDatabases && has(self.verification) && has(self.verification.data) && self.verification.data)",message="allDatabases cannot be combined with verification.data: pgcopydb produces no JSON verdict in this mode"
// +kubebuilder:validation:XValidation:rule="!(has(self.clone) && has(self.clone.allDatabases) && self.clone.allDatabases && has(self.follow) && has(self.follow.walWorkers) && self.follow.walWorkers > 1)",message="follow.walWorkers above 1 cannot be combined with clone.allDatabases"
// +kubebuilder:validation:XValidation:rule="!(has(self.follow) && has(self.follow.mode) && self.follow.mode == 'performance') || (has(self.engine) ? self.engine : 'pgcopydb') == 'pgcopydb'",message="follow.mode performance requires engine pgcopydb"
// +kubebuilder:validation:XValidation:rule="(has(self.dryRun) && self.dryRun) == (has(oldSelf.dryRun) && oldSelf.dryRun)",message="dryRun is immutable: create a separate Migration for the real run"
// +kubebuilder:validation:XValidation:rule="(has(self.clone) && has(self.clone.allDatabases) && self.clone.allDatabases) == (has(oldSelf.clone) && has(oldSelf.clone.allDatabases) && oldSelf.clone.allDatabases)",message="allDatabases is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="(has(self.clone) && has(self.clone.deferIndexes) && self.clone.deferIndexes) == (has(oldSelf.clone) && has(oldSelf.clone.deferIndexes) && oldSelf.clone.deferIndexes)",message="clone.deferIndexes is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="!(has(self.verification) && has(self.verification.rehearsal) && self.verification.rehearsal) || (has(self.follow) && has(self.follow.enabled) && self.follow.enabled)",message="verification.rehearsal requires follow.enabled: it compares while a live migration streams"
// +kubebuilder:validation:XValidation:rule="!(has(self.verification) && has(self.verification.rehearsal) && self.verification.rehearsal && has(self.cutover) && has(self.cutover.mode) && self.cutover.mode == 'Automatic')",message="verification.rehearsal requires cutover.mode Manual: an Automatic cutover starts at catch-up and cancels the rehearsal"
// +kubebuilder:validation:XValidation:rule="(has(self.engine) ? self.engine : 'pgcopydb') == (has(oldSelf.engine) ? oldSelf.engine : 'pgcopydb')",message="engine is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="!has(self.follow) || !has(self.follow.unloggedTables) || size(self.follow.unloggedTables) == 0 || ((has(self.clone) && has(self.clone.filters)) == (has(oldSelf.clone) && has(oldSelf.clone.filters)) && (!(has(self.clone) && has(self.clone.filters)) || self.clone.filters == oldSelf.clone.filters))",message="clone.filters is immutable with unloggedTables"
// +kubebuilder:validation:XValidation:rule="!has(self.follow) || !has(self.follow.insertOnlyTables) || size(self.follow.insertOnlyTables) == 0 || ((has(self.clone) && has(self.clone.filters)) == (has(oldSelf.clone) && has(oldSelf.clone.filters)) && (!(has(self.clone) && has(self.clone.filters)) || self.clone.filters == oldSelf.clone.filters))",message="clone.filters is immutable with insertOnlyTables"
// +kubebuilder:validation:XValidation:rule="!(has(self.follow) && has(self.follow.holdSnapshot) && self.follow.holdSnapshot && has(self.clone) && has(self.clone.filters)) || ((!has(self.clone.filters.includeOnlyTables) || size(self.clone.filters.includeOnlyTables) == 0) && (!has(self.clone.filters.excludeTables) || size(self.clone.filters.excludeTables) == 0) && (!has(self.clone.filters.includeOnlySchemas) || size(self.clone.filters.includeOnlySchemas) == 0) && (!has(self.clone.filters.excludeSchemas) || size(self.clone.filters.excludeSchemas) == 0))",message="follow.holdSnapshot cannot be combined with table or schema filters: the snapshot holder creates the publication without them"
// +kubebuilder:validation:XValidation:rule="!(has(self.clone) && has(self.clone.mode) && self.clone.mode == 'proxy') || has(self.proxy)",message="clone.mode proxy requires spec.proxy"
// +kubebuilder:validation:XValidation:rule="!(has(self.clone) && has(self.clone.mode) && self.clone.mode == 'proxy') || (!has(self.source) && !has(self.target) && !has(self.follow) && !has(self.verification))",message="clone.mode proxy forbids source, target, follow and verification"
// +kubebuilder:validation:XValidation:rule="(has(self.clone) && has(self.clone.mode) && self.clone.mode == 'proxy') || (has(self.source) && has(self.target))",message="source and target are required unless clone.mode is proxy"
// +kubebuilder:validation:XValidation:rule="(has(self.clone) && has(self.clone.mode) && self.clone.mode == 'proxy') || !has(self.proxy)",message="spec.proxy requires clone.mode proxy"
// +kubebuilder:validation:XValidation:rule="(has(self.clone) && has(self.clone.mode) ? self.clone.mode : 'pgcopydb') == (has(oldSelf.clone) && has(oldSelf.clone.mode) ? oldSelf.clone.mode : 'pgcopydb')",message="clone.mode is immutable: create a separate Migration"
// +kubebuilder:validation:XValidation:rule="has(self.source) == has(oldSelf.source) && has(self.target) == has(oldSelf.target)",message="source and target cannot be added or removed"
// +kubebuilder:validation:XValidation:rule="!(has(self.foreignKeys) && has(self.foreignKeys.mode) && self.foreignKeys.mode == 'Operator') || (has(self.follow) && has(self.follow.enabled) && self.follow.enabled)",message="foreignKeys.mode Operator requires follow.enabled: the step runs while the migration streams"
// +kubebuilder:validation:XValidation:rule="!(has(self.foreignKeys) && has(self.foreignKeys.mode) && self.foreignKeys.mode == 'Operator' && has(self.clone) && has(self.clone.failOnForeignKeyViolation) && self.clone.failOnForeignKeyViolation)",message="foreignKeys.mode Operator cannot be combined with clone.failOnForeignKeyViolation: pgcopydb then drops and creates every foreign key again at endpos"
// +kubebuilder:validation:XValidation:rule="!(has(self.foreignKeys) && has(self.foreignKeys.createWhileStreaming) && self.foreignKeys.createWhileStreaming) || (has(self.foreignKeys.mode) && self.foreignKeys.mode == 'Operator' && has(self.follow) && has(self.follow.walWorkers) && self.follow.walWorkers > 1)",message="foreignKeys.createWhileStreaming requires foreignKeys.mode Operator and follow.walWorkers above 1"
// +kubebuilder:validation:XValidation:rule="!(has(self.foreignKeys) && has(self.foreignKeys.mode) && self.foreignKeys.mode == 'Operator') || (has(self.follow) && has(self.follow.walWorkers) && self.follow.walWorkers > 1 ? (has(self.foreignKeys.createWhileStreaming) && self.foreignKeys.createWhileStreaming) : (has(self.clone) && has(self.clone.skip) && 'foreignKeyValidation' in self.clone.skip))",message="foreignKeys.mode Operator needs keys to validate: with follow.walWorkers above 1 set foreignKeys.createWhileStreaming, otherwise add foreignKeyValidation to clone.skip"
type MigrationSpec struct {
	// engine defaults to pgcopydb; rpgmigrate requires explicit selection.
	// The effective engine is immutable, including for existing Migrations that omit it.
	// +kubebuilder:default=pgcopydb
	// +optional
	Engine MigrationEngine `json:"engine,omitempty"`

	// source is the PostgreSQL endpoint to migrate from. Immutable.
	// Required unless clone.mode is proxy, which forbids it.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	// +kubebuilder:validation:XValidation:rule="!has(self.synchronousCommit)",message="synchronousCommit applies to the target only"
	// +optional
	Source PostgresConnection `json:"source,omitzero"`

	// target is the PostgreSQL endpoint to migrate to. Immutable except
	// synchronousCommit, which applies from the next attempt.
	// Required unless clone.mode is proxy, which forbids it.
	// +kubebuilder:validation:XValidation:rule="has(self.host) == has(oldSelf.host) && (!has(self.host) || self.host == oldSelf.host) && has(self.port) == has(oldSelf.port) && (!has(self.port) || self.port == oldSelf.port) && has(self.database) == has(oldSelf.database) && (!has(self.database) || self.database == oldSelf.database) && has(self.username) == has(oldSelf.username) && (!has(self.username) || self.username == oldSelf.username) && has(self.passwordSecretRef) == has(oldSelf.passwordSecretRef) && (!has(self.passwordSecretRef) || self.passwordSecretRef == oldSelf.passwordSecretRef) && has(self.sslMode) == has(oldSelf.sslMode) && (!has(self.sslMode) || self.sslMode == oldSelf.sslMode) && has(self.tls) == has(oldSelf.tls) && (!has(self.tls) || self.tls == oldSelf.tls) && has(self.uriSecretRef) == has(oldSelf.uriSecretRef) && (!has(self.uriSecretRef) || self.uriSecretRef == oldSelf.uriSecretRef) && has(self.secretRef) == has(oldSelf.secretRef) && (!has(self.secretRef) || self.secretRef == oldSelf.secretRef) && has(self.superuserSecretRef) == has(oldSelf.superuserSecretRef) && (!has(self.superuserSecretRef) || self.superuserSecretRef == oldSelf.superuserSecretRef)",message="target is immutable except synchronousCommit"
	// +kubebuilder:validation:XValidation:rule="!(has(self.synchronousCommit) && has(self.uriSecretRef))",message="synchronousCommit cannot be combined with uriSecretRef: the operator never reads that Secret, so it cannot add the option; use secretRef or the inline fields"
	// +optional
	Target PostgresConnection `json:"target,omitzero"`

	// clone configures the base copy.
	// +optional
	Clone CloneOptions `json:"clone,omitempty"`

	// proxy configures a Migration with clone.mode proxy, and is forbidden without it.
	// +optional
	Proxy *ProxySpec `json:"proxy,omitempty"`

	// follow enables live migration (CDC after the base copy). Immutable:
	// a one-shot clone cannot become a live migration after the fact.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="follow is immutable"
	// +optional
	Follow *FollowOptions `json:"follow,omitempty"`

	// cutover controls how a live migration ends; ignored without follow.
	// +optional
	Cutover CutoverSpec `json:"cutover,omitempty"`

	// verification runs pgcopydb compare checks. schema and data run once the
	// migration reaches its success path (clone: after the copy; follow: after
	// cutover drained and replication state is cleaned up); rehearsal runs a
	// data compare while a live migration streams.
	// +optional
	Verification *VerificationOptions `json:"verification,omitempty"`

	// foreignKeys configures the foreign key step of a live migration.
	// +optional
	ForeignKeys *ForeignKeyStepOptions `json:"foreignKeys,omitempty"`

	// workVolume configures the work-directory PVC.
	// +optional
	WorkVolume WorkVolume `json:"workVolume,omitempty"`

	// runner configures the worker pod.
	// +optional
	Runner RunnerSpec `json:"runner,omitempty"`

	// suspend stops the worker while preserving the work volume.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// dryRun runs the preflight checks and stops: no worker Job, no data
	// written, no replication slot, publication, or origin. A passed dry run
	// ends Completed with reason DryRunSucceeded. Grants a superuserSecretRef
	// would apply are reported, not applied. Unrelated to kubectl --dry-run.
	// Immutable: the real run is a separate Migration.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// preflight tunes optional preflight gates.
	// +optional
	Preflight *PreflightOptions `json:"preflight,omitempty"`

	// backoffLimit is the operator-level retry budget: at most backoffLimit+1
	// counted attempts. An attempt the retry gate exempts (status.exemptAttempts)
	// does not count. Each attempt is a fresh Job (backoffLimit 0). A retry resumes
	// via the pgcopydb work directory, or, with clone.dropIfExists, starts over
	// when pgcopydb refuses to resume a live migration's copy.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +optional
	BackoffLimit int32 `json:"backoffLimit,omitempty"`

	// ttlSecondsAfterFinished deletes owned Jobs this long after completion.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
}

// MigrationPhase summarizes conditions and worker progress for the printer column.
// Initial Pending records the controller's first observation, not an API-server default.
// Conditions are authoritative after this bootstrap observation.
// +kubebuilder:validation:Enum=Pending;Validating;Cloning;Finalizing;Streaming;CutoverPending;CuttingOver;Verifying;Completed;Failed;Suspended
type MigrationPhase string

const (
	// PhasePending is the first phase persisted by the controller for a new Migration.
	// API-server creation does not initialize status.
	PhasePending    MigrationPhase = "Pending"
	PhaseValidating MigrationPhase = "Validating"
	PhaseCloning    MigrationPhase = "Cloning"
	// PhaseFinalizing is the tail of a base copy: data across, worker building
	// indexes, applying constraints and vacuuming, and on a clone-only migration
	// the ownerAfterRestore handover. The target stops growing unless
	// clone.deferIndexes moved every index build here, so size-based estimates
	// read as finished early. See docs/operations/performance.md#the-vacuum-tail.
	PhaseFinalizing     MigrationPhase = "Finalizing"
	PhaseStreaming      MigrationPhase = "Streaming"
	PhaseCutoverPending MigrationPhase = "CutoverPending"
	PhaseCuttingOver    MigrationPhase = "CuttingOver"
	PhaseVerifying      MigrationPhase = "Verifying"
	PhaseCompleted      MigrationPhase = "Completed"
	PhaseFailed         MigrationPhase = "Failed"
	PhaseSuspended      MigrationPhase = "Suspended"
)

// Condition type constants. Each is named for what True means: the first eight
// are normal-true; the rest are abnormal-true.
const (
	ConditionValidated        = "Validated"
	ConditionCloneCompleted   = "CloneCompleted"
	ConditionStreaming        = "Streaming"
	ConditionCaughtUp         = "CaughtUp"
	ConditionCutoverComplete  = "CutoverCompleted"
	ConditionOwnershipApplied = "OwnershipApplied"
	ConditionVerified         = "Verified"
	ConditionComplete         = "Complete"
	ConditionCutoverStalled   = "CutoverStalled"
	ConditionFailed           = "Failed"
	ConditionCommitsBlocked   = "CommitsBlocked"
	ConditionRetryHeld        = "RetryHeld"
	// ConditionForeignKeysViolated is True once an attempt reported foreign
	// keys it could not create normally. Once True it stays True: a later
	// quiet attempt is no repair (see ForeignKeysViolatedStatus).
	ConditionForeignKeysViolated = "ForeignKeysViolated"
	// ConditionForeignKeysUnvalidated is True once an attempt reported foreign
	// keys left NOT VALID because spec.clone.skip asked for it. Once True it
	// stays True: validating them is the operator's business in no attempt, so
	// no attempt can clear it (see ForeignKeysUnvalidatedStatus). The condition
	// is absent unless the spec carries the entry, so its absence reads as "not
	// requested". It is independent of ConditionForeignKeysViolated, and one run
	// can set both.
	ConditionForeignKeysUnvalidated = "ForeignKeysUnvalidated"
	// ConditionForeignKeysReady is normal-true, unlike the conditions above it.
	// It is present only with spec.foreignKeys.mode Operator. It is True when the foreign key step finished with every key
	// valid, or with spec.foreignKeys.acceptNotValid. The cutover waits for it.
	ConditionForeignKeysReady = "ForeignKeysReady"
)

// CloneProgress carries how far the base copy has got. While the copy runs
// the operator counts relations on both databases with psql; pgcopydb's own
// `list progress` replaces that wherever it can be read.
type CloneProgress struct {
	// +optional
	TablesTotal int64 `json:"tablesTotal,omitempty"`
	// +optional
	TablesDone int64 `json:"tablesDone,omitempty"`
	// +optional
	IndexesTotal int64 `json:"indexesTotal,omitempty"`
	// +optional
	IndexesDone int64 `json:"indexesDone,omitempty"`
	// bytesTotal is the total bytes to copy: the in-scope tables' size on the
	// source, or pgcopydb's own figure once it has answered.
	// +optional
	BytesTotal *resource.Quantity `json:"bytesTotal,omitempty"`
	// bytesDone is the bytes copied so far.
	// +optional
	BytesDone *resource.Quantity `json:"bytesDone,omitempty"`
	// observedAt is when a live sample last wrote these figures. A failed sample
	// leaves it and them unchanged; pgcopydb's own counts carry none.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// RetryGateStatus is the retry gate's record of one failed attempt.
type RetryGateStatus struct {
	FailedAttempt int32 `json:"failedAttempt"`
	// failedAt is when the attempt's Job failed; the exemption and the verdict
	// deadline are measured from it.
	FailedAt metav1.Time `json:"failedAt"`
	// failure is the attempt's failure text, capped at maxDetailLen; the budget
	// verdict can come much later, after the events expired.
	// +optional
	Failure string `json:"failure,omitempty"`
	// exemption is the first census's verdict; empty while undecided.
	// +kubebuilder:validation:Enum=Exempt;Counted
	// +optional
	Exemption string `json:"exemption,omitempty"`
	// +optional
	CloneDoneSeen bool `json:"cloneDoneSeen,omitempty"`
}

// The retry gate's verdicts, as retryGate.exemption spells them.
const (
	RetryGateExempt  = "Exempt"
	RetryGateCounted = "Counted"
)

// The spec.clone.startOver policies. An empty value is Automatic.
const (
	StartOverAutomatic = "Automatic"
	StartOverManual    = "Manual"
)

// SnapshotHolderStatus records the Job that holds the copy snapshot of
// spec.follow.holdSnapshot. A new holder starts with the first attempt and with
// every start-over; resumed attempts read under the snapshot it holds.
type SnapshotHolderStatus struct {
	// jobName is the holder Job.
	JobName string `json:"jobName"`
	// attempt is the first worker attempt that copies under this snapshot.
	Attempt int32 `json:"attempt"`
	// podName is the holder pod that exported the snapshot. Only this pod holds
	// it: a replacement pod cannot hold the same snapshot.
	// +optional
	PodName string `json:"podName,omitempty"`
	// nodeName is the node of the holder pod. The worker runs there, because
	// both mount the ReadWriteOnce work volume.
	// +optional
	NodeName string `json:"nodeName,omitempty"`
	// snapshot is the exported snapshot identifier, empty until the holder printed it.
	// +optional
	Snapshot string `json:"snapshot,omitempty"`
	// lost is true once the holder ended before the base copy was done. The
	// next attempt cannot resume the copy and starts over.
	// +optional
	Lost bool `json:"lost,omitempty"`
	// released is true once the base copy was done and the operator stopped the
	// holder. Later attempts resume without the snapshot, as without holdSnapshot.
	// +optional
	Released bool `json:"released,omitempty"`
}

// ForeignKeysViolatedStatus records the foreign keys of one attempt that
// pgcopydb could not create normally, because rows already on the target
// violate them. It describes that attempt's log, not the target now: pgcopydb
// appends to its report across attempts, and an attempt that finds such a
// constraint already in place logs nothing, so a quiet attempt is no evidence
// that the rows were fixed. The target itself answers, and nothing else does:
//
//	select conrelid::regclass, conname from pg_constraint
//	where contype = 'f' and not convalidated;
type ForeignKeysViolatedStatus struct {
	// notValid is how many foreign keys the attempt created NOT VALID: they are
	// on the target and enforce new writes, not the rows already there.
	// +optional
	NotValid int32 `json:"notValid,omitempty"`
	// notCreated is how many it left out, because PostgreSQL refuses NOT VALID
	// for them (a partitioned table before PostgreSQL 18). Those enforce
	// nothing, and such a run ends in the ForeignKeyNotCreated failure.
	// +optional
	NotCreated int32 `json:"notCreated,omitempty"`
	// attempt is the worker attempt whose log reported these counts.
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
	// report is the file in the work volume where pgcopydb lists each of them.
	// +optional
	Report string `json:"report,omitempty"`
	// observedAt is when the operator read that attempt's summary.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// ForeignKeysUnvalidatedStatus reports one attempt's summary under
// spec.clone.skip: [foreignKeyValidation]. The two counts answer for different
// things, so read them apart: see notValid and validated. Either way this is a
// log read, and a run on a fresh work directory knows no earlier run. Only the
// target is binding:
//
//	select conrelid::regclass, conname from pg_constraint
//	where contype = 'f' and not convalidated;
type ForeignKeysUnvalidatedStatus struct {
	// notValid is how many foreign keys stand on the target NOT VALID after the
	// attempt: they enforce new writes, not the rows already there. A resumed
	// attempt counts the ones an earlier attempt left as well as its own, so
	// this count describes the target rather than the work that attempt did.
	// +optional
	NotValid int32 `json:"notValid,omitempty"`
	// validated is how many this attempt created and validated anyway, because
	// PostgreSQL refuses NOT VALID for them (a partitioned table before
	// PostgreSQL 18, so normally none from 18 on). Each one is on the target and
	// valid, and each paid the scan the skip exists to avoid: this count is why
	// a run that asked to be quick still took long. Unlike notValid it counts
	// this attempt's work alone, so a resume reports zero for work it inherited.
	// +optional
	Validated int32 `json:"validated,omitempty"`
	// attempt is the worker attempt whose log reported these counts.
	// +optional
	Attempt int32 `json:"attempt,omitempty"`
	// report is the file in the work volume where pgcopydb lists each of them.
	// +optional
	Report string `json:"report,omitempty"`
	// observedAt is when the operator read that attempt's summary.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// ProxyPeerStatus is the state of one leg of a relay.
type ProxyPeerStatus struct {
	// role is sender or receiver.
	Role string `json:"role"`
	// connected is true while this peer is connected to the relay.
	// Always written, so a wait for false can match.
	// +optional
	Connected bool `json:"connected"`
}

// ProxyGate is one approval a run waits for. A human writes metadata.uid of
// the cluster object into the field of spec.proxy.approvals that has the name of the gate.
type ProxyGate struct {
	// name is downtime, replicaLoss, stopTarget or dataLoss.
	Name string `json:"name"`
	// token is not used: it stays empty.
	// +optional
	Token string `json:"token,omitempty"`
	// allows says what the approval permits.
	// +optional
	Allows string `json:"allows,omitempty"`
}

// ProxyWriterStatus is the state of the writer of one target instance.
type ProxyWriterStatus struct {
	// instance is the name of the target instance.
	Instance string `json:"instance"`
	// +optional
	Pod string `json:"pod,omitempty"`
	// +optional
	Node string `json:"node,omitempty"`
	// bytesDurable counts the bytes this writer has synced to its volumes.
	// +optional
	BytesDurable int64 `json:"bytesDurable,omitempty"`
	// verified is true once the writer has read every file again and each checksum matched.
	// +optional
	Verified bool `json:"verified,omitempty"`
}

// ProxyTakeoverStatus records an address takeover, written before the takeover starts.
type ProxyTakeoverStatus struct {
	// service is the Service the helper listens behind.
	// +optional
	Service string `json:"service,omitempty"`
	// endpointSlice is the EndpointSlice the operator created for that Service.
	// +optional
	EndpointSlice string `json:"endpointSlice,omitempty"`
}

// ProxyStatus is the observed state of a run with clone.mode proxy.
type ProxyStatus struct {
	// step is the step of the procedure the run is in. For platform manual it is the step of the helper.
	// +optional
	Step string `json:"step,omitempty"`

	// sessionID is the spec.proxy.session.id this status belongs to.
	// +optional
	SessionID string `json:"sessionID,omitempty"`

	// systemIdentifier is the database system identifier that the sender read from global/pg_control.
	// +optional
	SystemIdentifier string `json:"systemIdentifier,omitempty"`

	// clusterState is the cluster state that the sender read: "shut down" or "shut down in recovery".
	// +optional
	ClusterState string `json:"clusterState,omitempty"`

	// peers reports both legs of a relay.
	// +listType=map
	// +listMapKey=role
	// +optional
	Peers []ProxyPeerStatus `json:"peers,omitempty"`

	// facts are what this side found about its database and its cluster object.
	// +optional
	Facts map[string]string `json:"facts,omitempty"`

	// gates lists the approvals the run waits for.
	// +listType=map
	// +listMapKey=name
	// +optional
	Gates []ProxyGate `json:"gates,omitempty"`

	// +optional
	BytesTotal int64 `json:"bytesTotal,omitempty"`
	// bytesDone counts the bytes that every writer has acknowledged. In the step
	// verify of a receiver, it counts the bytes that every writer verified, so it
	// starts again from zero. The gauge pgcopydb_migration_clone_copied_bytes shows it.
	// +optional
	BytesDone int64 `json:"bytesDone,omitempty"`
	// +optional
	ChunksTotal int64 `json:"chunksTotal,omitempty"`
	// chunksDone counts the chunks as bytesDone counts the bytes, also in the step verify.
	// +optional
	ChunksDone int64 `json:"chunksDone,omitempty"`
	// +optional
	FilesTotal int64 `json:"filesTotal,omitempty"`
	// +optional
	FilesDone int64 `json:"filesDone,omitempty"`

	// writers holds one entry per target instance of a receiver.
	// +listType=map
	// +listMapKey=instance
	// +optional
	Writers []ProxyWriterStatus `json:"writers,omitempty"`

	// takeover records the address takeover of a listening helper.
	// +optional
	Takeover *ProxyTakeoverStatus `json:"takeover,omitempty"`

	// claim is the session id while the cluster object carries the claim of this
	// session, empty before the claim and after the release.
	// +optional
	Claim string `json:"claim,omitempty"`

	// resumes counts how often the copy went on after an interruption.
	// +optional
	Resumes int32 `json:"resumes,omitempty"`

	// held is true while a failure after a gate keeps the run waiting. The run
	// continues by itself when the cause is gone.
	// +optional
	Held bool `json:"held,omitempty"`

	// heldReason is the cause of the hold.
	// +optional
	HeldReason string `json:"heldReason,omitempty"`

	// lastError is the last error a helper reported.
	// +optional
	LastError string `json:"lastError,omitempty"`
}

// MigrationStatus is the observed state of a Migration.
type MigrationStatus struct {
	// observedGeneration is the .metadata.generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase summarizes conditions and worker progress after the controller's
	// initial Pending observation.
	// +optional
	Phase MigrationPhase `json:"phase,omitempty"`

	// conditions represent the current state of the Migration.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// attempts is the number of worker Jobs created so far.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`

	// exemptAttempts counts attempts that do not count against backoffLimit:
	// the retry gate found their sessions waiting for synchronous replication,
	// or spec.suspend stopped their worker.
	// +optional
	ExemptAttempts int32 `json:"exemptAttempts,omitempty"`

	// retryGate records a failed attempt while the retry gate decides about the next.
	// +optional
	RetryGate *RetryGateStatus `json:"retryGate,omitempty"`

	// snapshotHolder records the holder Job of spec.follow.holdSnapshot.
	// +optional
	SnapshotHolder *SnapshotHolderStatus `json:"snapshotHolder,omitempty"`

	// foreignKeysViolated records the foreign keys an attempt could not create
	// normally. The operator never clears it, because a later attempt reports
	// nothing while the constraints stay as that attempt left them.
	// +optional
	ForeignKeysViolated *ForeignKeysViolatedStatus `json:"foreignKeysViolated,omitempty"`

	// foreignKeysUnvalidated records the foreign keys an attempt left NOT VALID
	// because spec.clone.skip asked for it. The operator never clears it: the
	// constraints stay as the attempts left them, and only the target says so.
	// +optional
	ForeignKeysUnvalidated *ForeignKeysUnvalidatedStatus `json:"foreignKeysUnvalidated,omitempty"`

	// foreignKeyStep reports the latest run of the foreign key step
	// (spec.foreignKeys.mode Operator).
	// +optional
	ForeignKeyStep *ForeignKeyStepStatus `json:"foreignKeyStep,omitempty"`

	// progress reports base-copy progress.
	// +optional
	Progress *CloneProgress `json:"progress,omitempty"`

	// proxy reports a run with clone.mode proxy.
	// +optional
	Proxy *ProxyStatus `json:"proxy,omitempty"`

	// replication reports streaming state while following.
	// +optional
	Replication *ReplicationStatus `json:"replication,omitempty"`

	// verification reports each requested compare check separately, because
	// the Verified condition collapses them and its reason names only the
	// first mismatch. Re-derived from the compare Jobs every reconcile.
	// +listType=map
	// +listMapKey=check
	// +optional
	Verification []VerificationResult `json:"verification,omitempty"`

	// verificationRehearsal reports the latest spec.verification.rehearsal run.
	// +optional
	VerificationRehearsal *VerificationRehearsalStatus `json:"verificationRehearsal,omitempty"`

	// verificationProgress holds the latest compare data progress sample of each
	// kind of run. An item stays after its run ends, until the next run of that kind starts.
	// +listType=map
	// +listMapKey=kind
	// +optional
	VerificationProgress []VerificationProgress `json:"verificationProgress,omitempty"`

	// workerLogCursor stores the timestamped log position for the current follow worker.
	// +optional
	WorkerLogCursor *WorkerLogCursor `json:"workerLogCursor,omitempty"`

	// jobName is the current worker Job.
	// +optional
	JobName string `json:"jobName,omitempty"`

	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// WorkerLogCursor records the worker log position that survives controller restarts.
type WorkerLogCursor struct {
	// jobUID identifies the worker attempt.
	JobUID string `json:"jobUID"`
	// podUID identifies the worker pod whose logs the cursor addresses.
	PodUID string `json:"podUID"`
	// lastTimestamp is the newest runtime timestamp the controller processed.
	// +optional
	LastTimestamp *metav1.Time `json:"lastTimestamp,omitempty"`
	// supervisorDeathAt remains set until the worker pod is reaped.
	// +optional
	SupervisorDeathAt *metav1.Time `json:"supervisorDeathAt,omitempty"`
	// followDoneAt is when pgcopydb logged that follow reached endpos.
	// +optional
	FollowDoneAt *metav1.Time `json:"followDoneAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:deprecatedversion:warning="pgcopydb-operator.io/v1alpha1 Migration is deprecated; use v1beta1"
// +kubebuilder:resource:shortName=pgm
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Complete",type=string,JSONPath=`.status.conditions[?(@.type=="Complete")].status`
// +kubebuilder:printcolumn:name="Lag",type=integer,priority=1,JSONPath=`.status.replication.lagBytes`
// +kubebuilder:printcolumn:name="Attempts",type=integer,JSONPath=`.status.attempts`
// +kubebuilder:printcolumn:name="Exempt",type=integer,priority=1,JSONPath=`.status.exemptAttempts`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Migration copies PostgreSQL data from a source endpoint to a target,
// optionally following changes until cutover.
type Migration struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec is the migration to run; source and target are immutable, except
	// target.synchronousCommit.
	// +required
	Spec MigrationSpec `json:"spec"`

	// status reports progress. Conditions are authoritative; phase summarizes them.
	// +optional
	Status MigrationStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MigrationList contains a list of Migration.
type MigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Migration `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Migration{}, &MigrationList{})
		return nil
	})
}
