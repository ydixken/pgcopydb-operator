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

// Package pgcopydb renders a Migration spec into pgcopydb command-line
// arguments and a --filters INI file. It is pure: no Kubernetes, no I/O.
// Credentials never appear here; connection strings are supplied to the runner
// through the environment (PGCOPYDB_SOURCE_PGURI / PGCOPYDB_TARGET_PGURI), not
// argv.
package pgcopydb

import (
	"fmt"
	"hash/crc32"
	"slices"
	"strings"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// WorkMount is where the work volume is mounted. The pgcopydb work dir lives
// one level below it: --restart removes the work dir wholesale, which cannot
// work on the mount point itself.
const WorkMount = "/work"

// WorkDir is the pgcopydb --dir path; the unit of resumability.
const WorkDir = WorkMount + "/pgcopydb"

// flagDir is the pgcopydb work-directory flag.
const flagDir = "--dir"

// FiltersPath is where the rendered --filters INI is mounted in the runner
// (from an operator-owned ConfigMap), when filters are configured. The mount
// in resources.go derives its directory from this path; there is no second
// copy of the literal.
const FiltersPath = "/etc/pgcopydb/conf/filters.ini"

// skipFlag maps a SkipOption to its pgcopydb flag.
var skipFlag = map[v1beta1.SkipOption]string{
	v1beta1.SkipOption("largeObjects"):      "--skip-large-objects",
	v1beta1.SkipOption("extensions"):        "--skip-extensions",
	v1beta1.SkipOption("extensionComments"): "--skip-ext-comments",
	v1beta1.SkipOption("collations"):        "--skip-collations",
	v1beta1.SkipOption("vacuum"):            "--skip-vacuum",
	v1beta1.SkipOption("analyze"):           "--skip-analyze",
	v1beta1.SkipOption("dbProperties"):      "--skip-db-properties",
	v1beta1.SkipOption("ctidSplit"):         "--skip-split-by-ctid",
	v1beta1.SkipForeignKeyValidation:        SkipFKValidationFlag,
}

// DeferIndexesHelp is our fork's help text for --defer-indexes. The preflight probe
// and the runner canary match it, not the flag name, which another fork also ships.
const DeferIndexesHelp = "Build indexes once all table data is copied"

// WalWorkersFlag is the token our fork's clone --help prints; the preflight probe
// requires it, because an older pgcopydb ignores PGCOPYDB_WAL_WORKERS.
const WalWorkersFlag = "--wal-workers"

// FollowModeFlag is the token our fork's clone --help prints; the preflight probe
// requires it, because an older pgcopydb ignores PGCOPYDB_FOLLOW_MODE.
const FollowModeFlag = "--follow-mode"

// SkipFKValidationFlag is our fork's flag and the token its clone --help prints.
// The skipFlag map, the preflight probe and their tests share this one literal.
const SkipFKValidationFlag = "--skip-fk-validation"

// CloneArgs renders the `pgcopydb clone` argv; each bool adds its flag. restart
// wipes the work dir, so state a deleted Migration left on the volume cannot
// poison the run. The URIs are passed via the environment, never in the argv.
func CloneArgs(spec *v1beta1.MigrationSpec, restart, resume, notConsistent bool) []string {
	c := spec.Clone
	args := []string{"clone", flagDir, WorkDir}

	// The target pays twice: pgcopydb sizes its VACUUM ANALYZE pool from this
	// same number (copydb.c) and runs it alongside the copy unless --defer-indexes
	// moves it after, so N table jobs means up to 2N concurrent target backends.
	if c.TableJobs > 0 {
		args = append(args, "--table-jobs", itoa(c.TableJobs))
	} else {
		args = append(args, "--table-jobs", itoa(tableJobsFor(spec.Runner.Resources)))
	}
	// indexJobs has no operator default: its cost is target memory the operator
	// cannot see, because pgcopydb overrides the server's maintenance_work_mem
	// per index worker. docs/configuration.md says how to size it.
	if c.IndexJobs > 0 {
		args = append(args, "--index-jobs", itoa(c.IndexJobs))
	}
	if c.RestoreJobs > 0 {
		args = append(args, "--restore-jobs", itoa(c.RestoreJobs))
	}
	if c.LargeObjectsJobs > 0 {
		args = append(args, "--large-objects-jobs", itoa(c.LargeObjectsJobs))
	}
	// Same-table concurrency, always on (see defaults.go). The part cap goes
	// with it so the pair is never half-applied. pgcopydb accepts a plain byte
	// count, and resource.Quantity.Value() gives bytes.
	split := splitTablesLargerThan(&c)
	args = append(args, "--split-tables-larger-than", fmt.Sprintf("%d", split.Value()))
	args = append(args, "--split-max-parts", itoa(splitMaxParts(&c)))
	if c.EstimateTableSizes {
		args = append(args, "--estimate-table-sizes")
	}
	if c.DropIfExists {
		args = append(args, "--drop-if-exists")
	}
	if c.Roles {
		args = append(args, "--roles")
	}
	if c.NoRolePasswords {
		args = append(args, "--no-role-passwords")
	}
	if c.NoOwner {
		args = append(args, "--no-owner")
	}
	if c.NoACL {
		args = append(args, "--no-acl")
	}
	if c.NoComments {
		args = append(args, "--no-comments")
	}
	if c.NoTablespaces {
		args = append(args, "--no-tablespaces")
	}
	// nil is on: the CRD default reaches the field only when spec.clone itself
	// is present, so a Migration without clone arrives here unset.
	if c.UseCopyBinary == nil || *c.UseCopyBinary {
		args = append(args, "--use-copy-binary")
	}
	if c.FailFast {
		args = append(args, "--fail-fast")
	}
	if c.DeferIndexes {
		args = append(args, "--defer-indexes")
	}

	// Skip flags in a deterministic order so the argv is stable across runs.
	skips := append([]v1beta1.SkipOption(nil), c.Skip...)
	slices.Sort(skips)
	for _, s := range skips {
		if flag, ok := skipFlag[s]; ok {
			args = append(args, flag)
		}
	}

	args = append(args, FiltersArgs(CloneFilters(spec))...)
	if c.AllDatabases {
		args = append(args, "--all-databases")
	}
	if restart {
		args = append(args, "--restart")
	}
	if resume {
		args = append(args, "--resume")
	}
	if notConsistent {
		args = append(args, "--not-consistent")
	}
	return args
}

// FiltersArgs is --filters for every command that must see the Migration's
// selection, or nil without filters: the INI is mounted only when it exists.
func FiltersArgs(f *v1beta1.Filters) []string {
	if f == nil || f.IsEmpty() {
		return nil
	}
	return []string{"--filters", FiltersPath}
}

// RenderFilters produces the pgcopydb --filters INI, or "" when no filters are
// set. Section order matches the pgcopydb documentation; entries keep the
// user's order (they are identifiers, and pgcopydb treats them as a set).
func RenderFilters(f *v1beta1.Filters) string {
	if f == nil || f.IsEmpty() {
		return ""
	}
	var b strings.Builder
	section := func(name string, entries []string) {
		if len(entries) == 0 {
			return
		}
		fmt.Fprintf(&b, "[%s]\n", name)
		for _, e := range entries {
			fmt.Fprintf(&b, "%s\n", e)
		}
		b.WriteByte('\n')
	}
	section("include-only-schema", f.IncludeOnlySchemas)
	section("include-only-table", f.IncludeOnlyTables)
	section("exclude-schema", f.ExcludeSchemas)
	section("exclude-table", f.ExcludeTables)
	section("exclude-table-data", f.ExcludeTableData)
	section("exclude-index", f.ExcludeIndexes)
	section("include-only-extension", f.IncludeOnlyExtensions)
	section("exclude-extension", f.ExcludeExtensions)
	return strings.TrimRight(b.String(), "\n") + "\n"
}

func itoa(i int32) string { return fmt.Sprintf("%d", i) }

// SlotName derives a deterministic, per-Migration replication slot and origin
// name. Postgres slot names allow [a-z0-9_], max 63 bytes; namespace and name
// are sanitized and a short hash keeps truncated names collision-free.
func SlotName(namespace, name string) string {
	return slotName(namespace, name, 63)
}

// maxWorkerBaseSlot leaves room for the "_w<k>" suffix pgcopydb appends to
// worker slots and origins, as admission enforces for an explicit slotName.
const maxWorkerBaseSlot = 51

func slotName(namespace, name string, limit int) string {
	raw := namespace + "_" + name
	sanitized := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
			return r
		case r >= 'A' && r <= 'Z':
			return r + ('a' - 'A')
		default:
			return '_'
		}
	}, raw)
	sum := fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(raw)))
	maxLen := limit - 1 - 8 - len("pgcopydb_")
	if len(sanitized) > maxLen {
		sanitized = sanitized[:maxLen]
	}
	return "pgcopydb_" + sanitized + "_" + sum
}

// EffectiveSlotName is the base slot and origin name a follow migration uses:
// spec.follow.slotName, or the generated name, shortened when WAL workers add suffixes.
func EffectiveSlotName(spec *v1beta1.MigrationSpec, namespace, name string) string {
	f := spec.Follow
	if f != nil && f.SlotName != "" {
		return f.SlotName
	}
	if f != nil && f.WalWorkers > 1 {
		return slotName(namespace, name, maxWorkerBaseSlot)
	}
	return SlotName(namespace, name)
}

// WorkerSlots lists the slot of every WAL worker in pgcopydb's naming: worker 0
// keeps base, worker k uses base_w<k>.
func WorkerSlots(base string, n int32) []string {
	slots := []string{base}
	for k := int32(1); k < n; k++ {
		slots = append(slots, fmt.Sprintf("%s_w%d", base, k))
	}
	return slots
}

// FollowArgs renders the argv additions for a live migration; empty when
// follow is not enabled. The slot and origin default to the generated
// per-Migration name so several migrations can share one source instance.
func FollowArgs(spec *v1beta1.MigrationSpec, namespace, name string) []string {
	f := spec.Follow
	if f == nil || !f.Enabled {
		return nil
	}
	slot := EffectiveSlotName(spec, namespace, name)
	args := []string{"--follow", "--slot-name", slot, "--origin", slot}
	if f.Plugin != "" {
		args = append(args, "--plugin", f.Plugin)
	}
	if f.Publication != "" {
		args = append(args, "--publication", f.Publication)
	} else if names := ManagedPublications(spec, namespace, name); len(names) > 0 {
		args = append(args, "--publication", strings.Join(names, ","))
	}
	// CEL admission restricts this to plugin wal2json, so no plugin check here.
	if f.Wal2jsonNumericAsString {
		args = append(args, "--wal2json-numeric-as-string")
	}
	if f.ReplayNoOpUpdates {
		args = append(args, "--replay-no-op-updates")
	}
	return args
}

// SnapshotArgs renders the argv of the spec.follow.holdSnapshot holder:
// pgcopydb snapshot --follow creates the replication slot and its publication,
// exports the slot's snapshot into the work directory, and keeps it open until
// it is stopped. The slot name and plugin are the ones FollowArgs gives the
// worker, which then re-uses the slot. The follow mode reaches it through
// PGCOPYDB_FOLLOW_MODE, as it reaches the worker.
func SnapshotArgs(spec *v1beta1.MigrationSpec, namespace, name string) []string {
	args := []string{"snapshot", "--follow", flagDir, WorkDir,
		"--slot-name", EffectiveSlotName(spec, namespace, name)}
	if f := spec.Follow; f != nil && f.Plugin != "" {
		args = append(args, "--plugin", f.Plugin)
	}
	return args
}
