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

package pgcopydb

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// A Migration that configures nothing still gets the operator's opinion: table
// jobs sized to the default worker, same-table concurrency, binary COPY. Only index
// jobs are left to pgcopydb, because their cost lands on the target and the
// operator cannot see it.
func TestCloneArgs_Minimal(t *testing.T) {
	got := CloneArgs(&v1beta1.MigrationSpec{}, false, false, false)
	assertArgs(t, got, "clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8 --use-copy-binary")
}

func TestCloneArgs_FirstAttemptRestarts(t *testing.T) {
	got := CloneArgs(&v1beta1.MigrationSpec{}, true, false, false)
	assertArgs(t, got, "clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8 --use-copy-binary --restart")
}

var copyBinary = true

// The CRD default for useCopyBinary applies only when spec.clone is present,
// so every unset shape must still render the flag, and only false drops it.
func TestCloneArgs_UseCopyBinary(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name  string
		clone v1beta1.CloneOptions
		want  bool
	}{
		{name: "no clone", want: true},
		{name: "clone without the field", clone: v1beta1.CloneOptions{TableJobs: 2}, want: true},
		{name: "explicit true", clone: v1beta1.CloneOptions{UseCopyBinary: &yes}, want: true},
		{name: "explicit false", clone: v1beta1.CloneOptions{UseCopyBinary: &no}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := CloneArgs(&v1beta1.MigrationSpec{Clone: tc.clone}, false, false, false)
			if got := slices.Contains(args, "--use-copy-binary"); got != tc.want {
				t.Errorf("--use-copy-binary present = %v, want %v in %q", got, tc.want, args)
			}
		})
	}
}

func TestCloneArgs_AllDatabases(t *testing.T) {
	spec := &v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{
		AllDatabases: true,
		Roles:        true,
		Filters:      &v1beta1.Filters{ExcludeSchemas: []string{"audit"}},
	}}
	assertArgs(t, CloneArgs(spec, true, false, false),
		"clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8"+
			" --roles --use-copy-binary --filters /etc/pgcopydb/conf/filters.ini --all-databases --restart")
}

func TestCloneArgs_Full(t *testing.T) {
	split := resource.MustParse("1Gi")
	spec := &v1beta1.MigrationSpec{
		Clone: v1beta1.CloneOptions{
			TableJobs:             8,
			IndexJobs:             4,
			RestoreJobs:           2,
			LargeObjectsJobs:      3,
			SplitTablesLargerThan: &split,
			SplitMaxParts:         5,
			EstimateTableSizes:    true,
			DropIfExists:          true,
			Roles:                 true,
			NoRolePasswords:       true,
			NoOwner:               true,
			NoACL:                 true,
			NoComments:            true,
			NoTablespaces:         true,
			UseCopyBinary:         &copyBinary,
			FailFast:              true,
			DeferIndexes:          true,
			Skip: []v1beta1.SkipOption{
				"vacuum", "largeObjects", "analyze", "extensionComments",
			},
			Filters: &v1beta1.Filters{ExcludeSchemas: []string{"audit"}},
		},
	}
	got := CloneArgs(spec, false, true, true)
	// Skips are sorted: analyze, extensionComments, largeObjects, vacuum.
	want := "clone --dir /work/pgcopydb" +
		" --table-jobs 8 --index-jobs 4 --restore-jobs 2 --large-objects-jobs 3" +
		" --split-tables-larger-than 1073741824 --split-max-parts 5" +
		" --estimate-table-sizes" +
		" --drop-if-exists --roles --no-role-passwords --no-owner --no-acl" +
		" --no-comments --no-tablespaces --use-copy-binary --fail-fast --defer-indexes" +
		" --skip-analyze --skip-ext-comments --skip-large-objects --skip-vacuum" +
		" --filters /etc/pgcopydb/conf/filters.ini --resume --not-consistent"
	assertArgs(t, got, want)
}

// Unset must leave the default argv alone: a runner whose pgcopydb lacks the
// flag still runs every Migration that does not ask for it.
func TestCloneArgs_DeferIndexes(t *testing.T) {
	const minimal = "clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8 --use-copy-binary"
	assertArgs(t, CloneArgs(&v1beta1.MigrationSpec{}, false, false, false), minimal)
	spec := &v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{DeferIndexes: true}}
	assertArgs(t, CloneArgs(spec, false, false, false), minimal+" --defer-indexes")
}

func TestCloneArgs_EmptyFiltersOmitsFlag(t *testing.T) {
	spec := &v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{Filters: &v1beta1.Filters{}}}
	for _, a := range CloneArgs(spec, false, false, false) {
		if a == "--filters" {
			t.Fatalf("empty filters must not add --filters: %v", CloneArgs(spec, false, false, false))
		}
	}
}

func TestCloneArgs_NoCredentialsInArgv(t *testing.T) {
	// The renderer must never emit source/target URIs; they go via env only.
	spec := &v1beta1.MigrationSpec{
		Source: v1beta1.PostgresConnection{Host: "secret-host", Username: "u"},
		Target: v1beta1.PostgresConnection{Host: "t", Username: "u"},
	}
	for _, a := range CloneArgs(spec, false, false, false) {
		if strings.Contains(a, "secret-host") || strings.Contains(a, "--source") || strings.Contains(a, "--target") {
			t.Fatalf("argv leaked connection info: %v", a)
		}
	}
}

func TestRenderFilters_Order(t *testing.T) {
	f := &v1beta1.Filters{
		IncludeOnlyTables: []string{"public.orders", "public.~/^audit_/"},
		ExcludeIndexes:    []string{"public.orders_idx"},
	}
	got := RenderFilters(f)
	want := "[include-only-table]\n" +
		"public.orders\n" +
		"public.~/^audit_/\n\n" +
		"[exclude-index]\n" +
		"public.orders_idx\n"
	if got != want {
		t.Fatalf("filters INI mismatch:\n got:\n%q\nwant:\n%q", got, want)
	}
}

func TestRenderFilters_Empty(t *testing.T) {
	if RenderFilters(nil) != "" {
		t.Fatal("nil filters must render empty")
	}
	if RenderFilters(&v1beta1.Filters{}) != "" {
		t.Fatal("empty filters must render empty")
	}
}

func assertArgs(t *testing.T, got []string, want string) {
	t.Helper()
	if strings.Join(got, " ") != want {
		t.Fatalf("args mismatch:\n got: %s\nwant: %s", strings.Join(got, " "), want)
	}
}

// A single-stream migration keeps the name it had before walWorkers existed.
func TestEffectiveSlotName_SingleWorkerUnchanged(t *testing.T) {
	for _, c := range slotNameCases {
		for _, workers := range []int32{0, 1} {
			spec := &v1beta1.MigrationSpec{Follow: &v1beta1.FollowOptions{Enabled: true, WalWorkers: workers}}
			if got := EffectiveSlotName(spec, c.ns, c.name); got != c.want {
				t.Fatalf("walWorkers %d: got %q, want %q", workers, got, c.want)
			}
		}
	}
	spec := &v1beta1.MigrationSpec{Follow: &v1beta1.FollowOptions{Enabled: true, SlotName: "explicit_slot", WalWorkers: 4}}
	if got := EffectiveSlotName(spec, "ns", "m"); got != "explicit_slot" {
		t.Fatalf("explicit slotName must win: %q", got)
	}
}

func TestEffectiveSlotName_WorkersFitSuffix(t *testing.T) {
	spec := &v1beta1.MigrationSpec{Follow: &v1beta1.FollowOptions{Enabled: true, WalWorkers: 16}}
	for _, c := range slotNameCases {
		got := EffectiveSlotName(spec, c.ns, c.name)
		if len(got) > 51 || got != EffectiveSlotName(spec, c.ns, c.name) {
			t.Fatalf("worker base %q must be stable and at most 51 bytes", got)
		}
		if args := strings.Join(FollowArgs(spec, c.ns, c.name), " "); !strings.Contains(args, "--slot-name "+got+" --origin "+got) {
			t.Fatalf("FollowArgs disagrees with EffectiveSlotName: %s", args)
		}
	}
	long := slotNameCases[len(slotNameCases)-1]
	if got := EffectiveSlotName(spec, long.ns, long.name); got != "pgcopydb_verylongnamespaceverylongnamespac_09bed1b0" {
		t.Fatalf("long worker base = %q", got)
	}
}

func TestWorkerSlots(t *testing.T) {
	for _, c := range []struct {
		n    int32
		want []string
	}{
		{0, []string{"s"}},
		{1, []string{"s"}},
		{3, []string{"s", "s_w1", "s_w2"}},
	} {
		if got := WorkerSlots("s", c.n); !slices.Equal(got, c.want) {
			t.Fatalf("WorkerSlots(s, %d) = %v, want %v", c.n, got, c.want)
		}
	}
}

// The holder creates the slot the worker re-uses, so it must name the same slot
// and plugin that FollowArgs gives the worker, and work in the worker's directory.
func TestSnapshotArgs(t *testing.T) {
	spec := &v1beta1.MigrationSpec{Follow: &v1beta1.FollowOptions{Enabled: true, Plugin: v1beta1.PluginPGOutput, HoldSnapshot: true}}
	slot := EffectiveSlotName(spec, "ns", "mig")
	want := []string{"snapshot", "--follow", "--dir", WorkDir, "--slot-name", slot, "--plugin", v1beta1.PluginPGOutput}
	if got := SnapshotArgs(spec, "ns", "mig"); !slices.Equal(got, want) {
		t.Fatalf("SnapshotArgs = %v, want %v", got, want)
	}
	follow := FollowArgs(spec, "ns", "mig")
	if i := slices.Index(follow, "--slot-name"); i < 0 || follow[i+1] != slot {
		t.Fatalf("FollowArgs %v does not name the holder's slot %q", follow, slot)
	}

	spec.Follow.Plugin = ""
	if got := SnapshotArgs(spec, "ns", "mig"); slices.Contains(got, "--plugin") {
		t.Fatalf("SnapshotArgs without a plugin = %v, want pgcopydb's default", got)
	}
}

// TestCloneArgs_SkipForeignKeyValidation pins the flag and its sorted place.
// The entry skips no section, so it changes nothing else in the argv.
func TestCloneArgs_SkipForeignKeyValidation(t *testing.T) {
	const minimal = "clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8 --use-copy-binary"
	spec := &v1beta1.MigrationSpec{Clone: v1beta1.CloneOptions{
		Skip: []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation},
	}}
	assertArgs(t, CloneArgs(spec, false, false, false), minimal+" "+SkipFKValidationFlag)
	// Sorted: extensions, foreignKeyValidation, vacuum.
	spec.Clone.Skip = []v1beta1.SkipOption{"vacuum", v1beta1.SkipForeignKeyValidation, "extensions"}
	assertArgs(t, CloneArgs(spec, false, false, false),
		minimal+" --skip-extensions "+SkipFKValidationFlag+" --skip-vacuum")
}

// TestSkipFlagCoversEveryEnumValue walks the kubebuilder enum itself, so a new
// SkipOption cannot reach users as a silent no-op: every value the CRD serves
// must map to a flag, and every flag must belong to a value it serves.
func TestSkipFlagCoversEveryEnumValue(t *testing.T) {
	values := skipEnumValues(t)
	for _, value := range values {
		if _, ok := skipFlag[value]; !ok {
			t.Errorf("%q builds no argv entry: add its pgcopydb flag to skipFlag", value)
		}
	}
	// The reverse direction: a flag for a value the CRD does not serve is dead
	// code, and a renamed enum value would leave one behind.
	for value := range skipFlag {
		if !slices.Contains(values, value) {
			t.Errorf("skipFlag has %q, which the enum does not serve", value)
		}
	}
	if len(skipFlag) != len(values) {
		t.Errorf("skipFlag has %d entries for %d enum values", len(skipFlag), len(values))
	}
}

// skipEnumMarker pulls the enum off the marker that generates the CRD, so the
// test reads the same source of truth the apiserver does.
var skipEnumMarker = regexp.MustCompile(`\+kubebuilder:validation:Enum=([^\n]+)\ntype SkipOption string`)

func skipEnumValues(t *testing.T) []v1beta1.SkipOption {
	t.Helper()
	raw, err := os.ReadFile("../../api/v1beta1/migration_types.go")
	if err != nil {
		t.Fatal(err)
	}
	mg := skipEnumMarker.FindSubmatch(raw)
	if mg == nil {
		t.Fatal("the SkipOption enum marker is gone; this test guards nothing until it is found again")
	}
	marker := string(mg[1])
	values := make([]v1beta1.SkipOption, 0, strings.Count(marker, ";")+1)
	for value := range strings.SplitSeq(marker, ";") {
		values = append(values, v1beta1.SkipOption(value))
	}
	if len(values) < 2 {
		t.Fatalf("parsed %d enum values from %q, want the whole list", len(values), mg[1])
	}
	return values
}
