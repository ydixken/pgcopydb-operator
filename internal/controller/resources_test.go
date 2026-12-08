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

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/conn"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
	"github.com/ydixken/pgcopydb-operator/internal/progress"
	"github.com/ydixken/pgcopydb-operator/internal/sentinel"
)

// pgoutputPlugin keeps the plugin literal in one place (and goconst quiet).
const (
	pgoutputPlugin           = "pgoutput"
	patchedVersionForTest    = "0.18.396.g9dce9c8"
	featureRunOwner          = "run-owner"
	extensionFixtureName     = "citext"
	extensionBuiltin         = "plpgsql"
	extensionCitextNames     = `["citext"]`
	extensionAvailableOK     = "ok: selected extensions available"
	extensionSourceFailure   = "source extension selection probe failed"
	extensionTargetFailure   = "target extension availability probe failed"
	extensionOwnershipOK     = "ok: selected extension ownership"
	extensionOwnershipProbe  = "pg_has_role(current_user, installed.extowner, 'USAGE')"
	extensionOwnershipDetail = `["extension citext (owner postgres, migration role limited)"]`
	extensionOwnershipFailed = "target extension ownership probe failed"
	skipExtensions           = "extensions"
	walLevelProbe            = "wal_level"
	replicationAttrProbe     = "rolreplication"
	replicaIdentityProbe     = "relreplident"
	databaseOwnerProbe       = "datdba"
	preflightAllChecksPassed = "all checks passed"
)

// Schema fixtures for the clone-rights filter tests, hoisted for goconst.
const (
	okCloneDB     = "ok: clone rights database"
	okCloneSchema = "ok: clone rights schemas"
	testSchemaInc = "sales"
	testSchemaExc = "scratch"
)

// testSuperSecret is the target superuserSecretRef the remediating variants
// of the clone tier are built with.
const testSuperSecret = "adm"

// The ownerAfterRestore tier's log lines, and the grant the stub psql
// composes for its remediation (the assertions match that byte for byte).
const (
	okOwnerRole    = "ok: ownerAfterRestore role"
	okOwnerSetRole = "ok: ownerAfterRestore SET ROLE"
	ownerRoleGrant = `GRANT "app_owner_role" TO "limited"`
)

// passwordMigration is the canned inline-credentials spec the builder tests
// share; callers mutate follow/cutover as needed.
func passwordMigration() *v1beta1.Migration {
	return &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec: v1beta1.MigrationSpec{
			Source: v1beta1.PostgresConnection{
				Host: "s", Database: "d", Username: "u",
				PasswordSecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sec"}, Key: testPasswordKey,
				},
			},
			Target: v1beta1.PostgresConnection{Host: "t", Database: "d", Username: "u"},
		},
	}
}

func TestFeatureE2ERunOwnerLabelPropagation(t *testing.T) {
	const customerLabel = "customer.example/label"
	cases := []struct {
		name      string
		labels    map[string]string
		wantOwner string
	}{
		{
			name: "reserved feature owner",
			labels: map[string]string{
				labelFeatureE2ERun: featureRunOwner,
				customerLabel:      "preserve-on-migration-only",
			},
			wantOwner: featureRunOwner,
		},
		{
			name:   "customer labels only",
			labels: map[string]string{customerLabel: featureRunOwner},
		},
		{name: "no labels"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Labels = tc.labels
			m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeSchemas: []string{testSchemaExc}}

			worker, err := buildJob(m, "img", 1)
			if err != nil {
				t.Fatal(err)
			}
			cleanup, err := buildCleanupJob(m, "img")
			if err != nil {
				t.Fatal(err)
			}
			filters := buildFiltersConfigMap(m)
			if filters == nil {
				t.Fatal("filters ConfigMap was not built")
			}

			dependents := []struct {
				name   string
				labels map[string]string
			}{
				{name: "worker Job", labels: worker.Labels},
				{name: "worker Pod template", labels: worker.Spec.Template.Labels},
				{name: "cleanup Job", labels: cleanup.Labels},
				{name: "cleanup Pod template", labels: cleanup.Spec.Template.Labels},
				{name: "work PVC", labels: buildWorkPVC(m).Labels},
				{name: "filters ConfigMap", labels: filters.Labels},
			}
			for _, dependent := range dependents {
				gotOwner, hasOwner := dependent.labels[labelFeatureE2ERun]
				wantOwner := tc.wantOwner != ""
				if hasOwner != wantOwner || gotOwner != tc.wantOwner {
					t.Errorf("%s feature owner = %q, present = %t; want %q, present = %t",
						dependent.name, gotOwner, hasOwner, tc.wantOwner, wantOwner)
				}
				if _, copied := dependent.labels[customerLabel]; copied {
					t.Errorf("%s copied an unrelated Migration label", dependent.name)
				}
			}
		})
	}
}

// TestBuildJob_PGPassfileInSpecEnv is the regression test for a live-found
// defect: PGPASSFILE exported only inside the prelude shell is invisible to
// commands the operator execs into the pod (sentinel reads, WAL-head query),
// which broke caught-up detection and cutover for password-based connections.
func TestBuildJob_PGPassfileInSpecEnv(t *testing.T) {
	job, err := buildJob(passwordMigration(), "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGPASSFILE"); got != "/tmp/pgpass" {
		t.Fatalf("PGPASSFILE must be in the container spec env, got %q", got)
	}

	// uriSecretRef carries credentials in the DSN itself: no passfile, no env.
	uriOnly := &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: "m2", Namespace: "ns"},
		Spec: v1beta1.MigrationSpec{
			Source: v1beta1.PostgresConnection{
				URISecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "dsn"}, Key: "uri",
				},
			},
			Target: v1beta1.PostgresConnection{
				URISecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "dsn2"}, Key: "uri",
				},
			},
		},
	}
	job, err = buildJob(uriOnly, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGPASSFILE"); got != "" {
		t.Fatalf("PGPASSFILE must be absent without password secrets, got %q", got)
	}

	// secretRef sides assemble their passfile line in the prelude, so the
	// spec env must carry PGPASSFILE for exec'd commands here too.
	secretRef := &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: "m3", Namespace: "ns"},
		Spec: v1beta1.MigrationSpec{
			Source: v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "bundle"}},
			Target: v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "bundle2"}},
		},
	}
	job, err = buildJob(secretRef, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if got := envValue(c.Env, "PGPASSFILE"); got != "/tmp/pgpass" {
		t.Fatalf("PGPASSFILE must be in the spec env for secretRef connections, got %q", got)
	}
	for _, want := range []string{"PGM_SOURCE_DB", "PGM_TARGET_DB", "PGCOPYDB_SOURCE_PGURI", "PGCOPYDB_TARGET_PGURI"} {
		if !strings.Contains(c.Command[2], want) {
			t.Fatalf("prelude misses %q:\n%s", want, c.Command[2])
		}
	}
}

func secretRefTarget() v1beta1.PostgresConnection {
	return v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "tgt-bundle"}}
}

func uriSecretRefTarget() v1beta1.PostgresConnection {
	return v1beta1.PostgresConnection{URISecretRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "tgt-dsn"}, Key: "dsn-uri",
	}}
}

// TestBuildJobGolden pins the worker Job byte for byte for each target form,
// so a new opt-in field that is unset provably leaves it unchanged.
// UPDATE_GOLDEN=1 rewrites the snapshots.
func TestBuildJobGolden(t *testing.T) {
	for name, target := range map[string]v1beta1.PostgresConnection{
		"inline":       passwordMigration().Spec.Target,
		"secretref":    secretRefTarget(),
		"urisecretref": uriSecretRefTarget(),
	} {
		t.Run(name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Target = target
			job, err := buildJob(m, "img", 1)
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.MarshalIndent(job, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			assertGolden(t, "worker-job-"+name+".json", append(got, '\n'))
		})
	}
}

// assertGolden compares got with testdata/name; UPDATE_GOLDEN=1 rewrites it first.
func assertGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(got) {
		t.Fatalf("the output drifted from %s; review the change, then rerun with UPDATE_GOLDEN=1 to accept it", path)
	}
}

// TestJobs_SynchronousCommitOnlyOnWorkerPreflightAndGate pins which Jobs start
// their target sessions with synchronous_commit=local: the worker, the preflight
// and the retry gate do, every Job that only reads or cleans up does not.
func TestJobs_SynchronousCommitOnlyOnWorkerPreflightAndGate(t *testing.T) {
	for form, target := range map[string]v1beta1.PostgresConnection{
		"inline":    passwordMigration().Spec.Target,
		"secretRef": secretRefTarget(),
	} {
		t.Run(form, func(t *testing.T) {
			m := reownMigration()
			m.Spec.Target = target
			m.Spec.Target.SynchronousCommit = v1beta1.SynchronousCommitLocal
			for name, tc := range map[string]struct {
				build func() (*batchv1.Job, error)
				want  bool
			}{
				jobKindWorker:    {func() (*batchv1.Job, error) { return buildJob(m, "img", 1) }, true},
				jobKindPreflight: {func() (*batchv1.Job, error) { return buildPreflightJob(m, "img") }, true},
				jobKindGate:      {func() (*batchv1.Job, error) { return buildGateJob(m, "img", 2) }, true},
				jobKindCleanup:   {func() (*batchv1.Job, error) { return buildCleanupJob(m, "img") }, false},
				jobKindVerify:    {func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", "") }, false},
				jobKindCatalog:   {func() (*batchv1.Job, error) { return buildCatalogJob(m, "img", "") }, false},
				"compare data":   {func() (*batchv1.Job, error) { return buildCompareJob(m, "img", compareData) }, false},
				jobKindCompare:   {func() (*batchv1.Job, error) { return buildCompareJob(m, "img", compareSchema) }, false},
				jobKindReown:     {func() (*batchv1.Job, error) { return buildReownJob(m, "img") }, false},
				jobKindRehearsal: {func() (*batchv1.Job, error) { return buildRehearsalJob(m, "img", 1) }, false},
			} {
				job, err := tc.build()
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				c := job.Spec.Template.Spec.Containers[0]
				source := envValue(c.Env, "PGCOPYDB_SOURCE_PGURI")
				if source == "" || strings.Contains(source, "options=") {
					t.Errorf("%s: source URI %q must exist and never set options=", name, source)
				}
				// The inline target URI is spec env; a secretRef prelude composes it.
				targetURI := envValue(c.Env, "PGCOPYDB_TARGET_PGURI")
				if form == "secretRef" {
					if !strings.Contains(c.Command[2], "export PGCOPYDB_TARGET_PGURI=") {
						t.Fatalf("%s: no target prelude to inspect:\n%s", name, c.Command[2])
					}
					targetURI = c.Command[2]
				}
				if targetURI == "" {
					t.Fatalf("%s: no target URI to inspect", name)
				}
				if got := strings.Contains(targetURI, conn.SyncCommitLocalParam); got != tc.want {
					t.Errorf("%s: target carries the synchronous_commit option = %v, want %v", name, got, tc.want)
				}
				if !tc.want && strings.Contains(targetURI, "synchronous_commit") {
					t.Errorf("%s: target names synchronous_commit without the option:\n%s", name, targetURI)
				}
			}
		})
	}
}

// TestBuildJob_ApplyGroupTransactions checks the worker gets
// PGCOPYDB_APPLY_GROUP_TXNS only for a follow Migration that sets the size.
func TestBuildJob_ApplyGroupTransactions(t *testing.T) {
	cases := []struct {
		name   string
		follow *v1beta1.FollowOptions
		want   string
	}{
		{"no follow", nil, ""},
		{"follow, size unset", &v1beta1.FollowOptions{Enabled: true}, ""},
		{"follow disabled", &v1beta1.FollowOptions{ApplyGroupTransactions: 5}, ""},
		{"one transaction per commit", &v1beta1.FollowOptions{Enabled: true, ApplyGroupTransactions: 1}, "1"},
		{"larger group", &v1beta1.FollowOptions{Enabled: true, ApplyGroupTransactions: 500}, "500"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Follow = tc.follow
			job, err := buildJob(m, "img", 1)
			if err != nil {
				t.Fatal(err)
			}
			if got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGCOPYDB_APPLY_GROUP_TXNS"); got != tc.want {
				t.Fatalf("PGCOPYDB_APPLY_GROUP_TXNS = %q, want %q", got, tc.want)
			}
		})
	}
}

// Only the worker Job of a performance Migration carries the mode; unset and sqlite render today's Jobs.
func TestBuildJob_FollowModeEnv(t *testing.T) {
	const name = "PGCOPYDB_FOLLOW_MODE"
	migration := func(mode string, workers int32, tables ...string) *v1beta1.Migration {
		m := passwordMigration()
		m.Spec.Clone.NoOwner = true
		m.Spec.Clone.OwnerAfterRestore = reownTestOwner
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Mode: mode, WalWorkers: workers, HighTrafficTables: tables}
		return m
	}
	carries := func(job *batchv1.Job) bool {
		return slices.ContainsFunc(job.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
			return slices.ContainsFunc(c.Env, func(e corev1.EnvVar) bool { return e.Name == name })
		})
	}
	worker := func(m *v1beta1.Migration) *batchv1.Job {
		t.Helper()
		job, err := buildJob(m, "img", 1)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	noOtherJob := func(m *v1beta1.Migration) {
		t.Helper()
		for kind, build := range nonWorkerJobs(m) {
			job, err := build()
			if err != nil {
				t.Fatalf("%s: %v", kind, err)
			}
			if carries(job) {
				t.Errorf("mode %q: %s Job carries %s", m.Spec.Follow.Mode, kind, name)
			}
		}
	}

	perf := migration(v1beta1.FollowModePerformance, 0)
	if got := envValue(worker(perf).Spec.Template.Spec.Containers[0].Env, name); got != v1beta1.FollowModePerformance {
		t.Errorf("performance worker Job: %s = %q, want performance", name, got)
	}
	noOtherJob(perf)

	for _, tc := range []struct {
		desc    string
		workers int32
		tables  []string
	}{
		{"one worker", 0, nil},
		{"three workers", 3, []string{"public.ledger"}},
	} {
		unset := worker(migration("", tc.workers, tc.tables...))
		sqlite := migration(v1beta1.FollowModeSQLite, tc.workers, tc.tables...)
		if carries(unset) || carries(worker(sqlite)) {
			t.Errorf("%s: a sqlite worker Job carries %s", tc.desc, name)
		}
		if !reflect.DeepEqual(worker(sqlite), unset) {
			t.Errorf("%s: the sqlite worker Job differs from the one with the mode unset", tc.desc)
		}
		noOtherJob(sqlite)
		noOtherJob(migration("", tc.workers, tc.tables...))
	}
}

// TestBuildVerifyJob_AuthAndPredicate covers the live-found verify-gate
// defects: the script must run behind the passfile prelude (bare /bin/sh
// failed auth and falsely refuted every drain), the fast path must pass only
// on an exactly closed gap, and every other gap must escalate to pgcopydb
// compare data instead of being refused or waved through on distance.
func TestBuildVerifyJob_AuthAndPredicate(t *testing.T) {
	m := &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "ns"},
		Spec: v1beta1.MigrationSpec{
			Source: v1beta1.PostgresConnection{
				Host: "s", Database: "d", Username: "u",
				PasswordSecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sec"}, Key: testPasswordKey,
				},
			},
			Target: v1beta1.PostgresConnection{
				Host: "t", Database: "d", Username: "u",
				PasswordSecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sec2"}, Key: testPasswordKey,
				},
			},
			Follow: &v1beta1.FollowOptions{Enabled: true},
		},
	}
	job, err := buildVerifyJob(m, "img", "")
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	// Script Jobs keep the worker shape: sh -c <prelude> /bin/sh, with the
	// script handed to the exec'd shell as args.
	if len(c.Command) != 4 || c.Command[0] != "/bin/sh" || c.Command[1] != "-c" || c.Command[3] != "/bin/sh" {
		t.Fatalf("verify job must exec a shell through the prelude, got command %v", c.Command)
	}
	if !strings.Contains(c.Command[2], "PGPASSFILE") {
		t.Fatalf("verify job prelude must assemble the passfile:\n%s", c.Command[2])
	}
	if len(c.Args) != 2 || c.Args[0] != "-c" {
		t.Fatalf("verify job must pass the script as sh -c args, got %v", c.Args)
	}
	for _, want := range []string{
		// Fast path: origin progress exactly at endpos, nothing outstanding.
		"pg_replication_origin_progress",
		`[ "$gap" -eq 0 ]`,
		// Diagnosis line: replay_lsn tells consumed-but-filtered apart from
		// never-consumed in the Job log; it does not gate.
		"--replay-lsn",
		// Content path: any open gap is decided by compare data, never
		// refused or passed on distance alone.
		"compare data --dir /work/pgcopydb",
	} {
		if !strings.Contains(c.Args[1], want) {
			t.Fatalf("verify script missing %q:\n%s", want, c.Args[1])
		}
	}
	// The refusal must come from the compare, not from the origin gap: the
	// gap check chooses between the fast pass and the escalation, so the
	// script's only failure exit follows the compare invocation.
	if !strings.HasSuffix(c.Args[1], "exit 1") ||
		strings.Count(c.Args[1], "exit 1") != 1 ||
		strings.Index(c.Args[1], "if compare_data_strict") > strings.Index(c.Args[1], "exit 1") {
		t.Fatalf("verify script must refuse only after compare data:\n%s", c.Args[1])
	}
	// No poller wired, no counters asked for: the drain script stays exactly
	// what it was.
	if strings.Contains(c.Args[1], "clone_progress=$(") {
		t.Fatalf("verify script must not ask for counters without a gate:\n%s", c.Args[1])
	}
}

// TestBuildVerifyJob_WorkerOriginsPredicate: with WAL workers the script reads every
// worker origin, passes fast only with none behind, and refuses only after compare data.
func TestBuildVerifyJob_WorkerOriginsPredicate(t *testing.T) {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, WalWorkers: 3}
	job, err := buildVerifyJob(m, "img", "")
	if err != nil {
		t.Fatal(err)
	}
	script := job.Spec.Template.Spec.Containers[0].Args[1]
	origins := strings.Join(pgcopydb.WorkerSlots(effectiveSlotName(m), 3), " ")
	for _, want := range []string{
		"for origin in " + origins + "; do",
		`elif [ "$behind" -eq 0 ]; then`,
		"compare data --dir /work/pgcopydb",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("verify script missing %q:\n%s", want, script)
		}
	}
	if !strings.HasSuffix(script, "exit 1") ||
		strings.Count(script, "exit 1") != 1 ||
		strings.Index(script, "if compare_data_strict") > strings.Index(script, "exit 1") {
		t.Fatalf("verify script must refuse only after compare data:\n%s", script)
	}
}

// TestBuildVerifyJob_SingleWorkerUnchanged pins the drain script for walWorkers
// unset or 1 to its text from before WAL workers: one origin, one log line.
func TestBuildVerifyJob_SingleWorkerUnchanged(t *testing.T) {
	const progressGate = "echo '{}'\n"
	for _, n := range []int32{0, 1} {
		m := passwordMigration()
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, WalWorkers: n}
		job, err := buildVerifyJob(m, "img", progressGate)
		if err != nil {
			t.Fatal(err)
		}
		origin := pgcopydb.SlotName(m.Namespace, m.Name)
		want := `set -eu
` + dataComparisonPrelude(m) + dataComparisonStrict(m) + `endpos=$(pgcopydb stream sentinel get --endpos --dir ` + pgcopydb.WorkDir + `)
replay=$(pgcopydb stream sentinel get --replay-lsn --dir ` + pgcopydb.WorkDir + `)
progress=$(psql "$PGCOPYDB_TARGET_PGURI" -tAc "select coalesce(pg_replication_origin_progress('` + origin + `', true)::text, '` + sentinel.ZeroLSN + `')")
gap=$(psql "$PGCOPYDB_TARGET_PGURI" -tAc "select pg_wal_lsn_diff('$endpos'::pg_lsn, '$progress'::pg_lsn)")
echo "endpos=$endpos replay_lsn=$replay origin_progress=$progress origin_gap_bytes=$gap"
` + cloneCountersBlock(progressGate) + `if [ "$endpos" = "` + sentinel.ZeroLSN + `" ]; then
  echo "the work dir reports no cutover endpos, so the origin has nothing to be measured against. Deciding by content."
elif [ "$gap" -eq 0 ]; then
  echo "drain verified: origin progress $progress equals endpos $endpos, nothing left to apply"
  exit 0
else
  echo "the origin is $gap bytes from endpos, and no distance decides the drain in either direction: unapplied commits and publication-filtered WAL measure alike. Deciding by content."
fi
` + partialDrainGuard(m) + `if compare_data_strict; then
  echo "drain verified: pgcopydb compare data found all migrated tables matching"
  exit 0
fi
echo "drain refuted: pgcopydb compare data did not show the target matching the source (the compare lines above say whether it found a difference or could not produce a verdict); do not switch applications to the target (the replication slot is kept)"
exit 1`
		if got := job.Spec.Template.Spec.Containers[0].Args[1]; got != want {
			t.Fatalf("walWorkers %d: the single-worker drain script drifted:\n%s", n, got)
		}
	}
}

// TestBuildVerifyJob_CloneCounters: the copy counters ride along in the
// verify Job, because it is the only pod that may read them (the worker owns
// its catalog while it lives, and its pod is gone once it does not). They must
// ride as a passenger: printed before the verdict, gated on the version
// allowlist, and unable to fail the Job whatever the gate does.
func TestBuildVerifyJob_CloneCounters(t *testing.T) {
	// The real renderer, so the assembled script is asserted as it ships: the
	// counters block wraps this in $( ), where the pattern list needs its
	// leading "(" (see TestGateScript).
	gate := progress.NewFromExec(nil, []string{patchedVersionForTest, "0.18.379.g85d487d", "0.18.363.g7e51038", "0.18.357.gbed9234", "0.18.168.ge8eec0f", "0.18.159.g9d8b660", "0.18.157.g5fa0950", "0.18.144.g86bf908", "0.18.136.gb42f560", "0.18.132.gd4a2db1", "0.18.129.gd7547b5", "0.18.112.g4c61e97", "0.18.109.gbec4ebb", "0.18.104.g362a559", "0.18.98.g944abcc", "0.18.94.gbaa94ee", "0.18.76.gf9b328b", "0.18.74.gc682dce", "0.18.72.g2aa91e7", "0.18.70.gbb8dbfc", "0.18.39.g93eda1d", "0.18.36.g972e221", "0.18.34.g7fddd6f", "0.18.22.g22e29c3", "0.18.15.gea2dc96", "0.18.13.g4873c18", "0.18.10.gaadc4bf", "0.18.5.ge37d2bd"}).GateScript()
	if !strings.Contains(gate, "\n(0.18.396.g9dce9c8|0.18.379.g85d487d|0.18.363.g7e51038|0.18.357.gbed9234|0.18.168.ge8eec0f|0.18.159.g9d8b660|0.18.157.g5fa0950|0.18.144.g86bf908|0.18.136.gb42f560|0.18.132.gd4a2db1|0.18.129.gd7547b5|0.18.112.g4c61e97|0.18.109.gbec4ebb|0.18.104.g362a559|0.18.98.g944abcc|0.18.94.gbaa94ee|0.18.76.gf9b328b|0.18.74.gc682dce|0.18.72.g2aa91e7|0.18.70.gbb8dbfc|0.18.39.g93eda1d|0.18.36.g972e221|0.18.34.g7fddd6f|0.18.22.g22e29c3|0.18.15.gea2dc96|0.18.13.g4873c18|0.18.10.gaadc4bf|0.18.5.ge37d2bd)") {
		t.Fatalf("the gate embedded in a command substitution needs a parenthesised pattern list:\n%s", gate)
	}
	job, err := buildVerifyJob(passwordMigration(), "img", gate)
	if err != nil {
		t.Fatal(err)
	}
	script := job.Spec.Template.Spec.Containers[0].Args[1]
	if !strings.Contains(script, gate) {
		t.Fatalf("verify script must carry the poller's own gate:\n%s", script)
	}
	for _, want := range []string{
		// set -e off and stderr discarded: a shut gate or a failing command
		// must leave the drain verdict alone.
		"set +e",
		"2>/dev/null",
		"|| true",
		verifyProgressPrefix,
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("counters block missing %q:\n%s", want, script)
		}
	}
	// Printed before the verdict, so the fast path's exit cannot skip it. The
	// last occurrence, because compare_data_strict, defined first, prints it again.
	if strings.LastIndex(script, verifyProgressPrefix) > strings.Index(script, `if [ "$endpos"`) {
		t.Fatalf("counters must be printed before the drain verdict:\n%s", script)
	}
	// The counters are read, never judged: no exit of any kind in the block.
	block := script[strings.Index(script, "clone_progress=$("):strings.Index(script, `if [ "$endpos"`)]
	if strings.Contains(block, "exit ") {
		t.Fatalf("the counters block must not be able to end the Job:\n%s", block)
	}
}

// A plain clone's completion gate cannot exec into the worker pod: by the
// time the Job is observed finished, the pod has already left Running (issue
// #277's plain-clone gap). buildCatalogJob's Job must ask for the counters
// itself, the same way buildVerifyJob does, rather than depend on anything
// reaching into a live pod.
func TestBuildCatalogJob_ReadsTheCatalogItself(t *testing.T) {
	gate := progress.NewFromExec(nil, []string{patchedVersionForTest}).GateScript()
	job, err := buildCatalogJob(passwordMigration(), "img", gate)
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	script := c.Args[1]
	if !strings.Contains(script, gate) {
		t.Fatalf("catalog script must carry the poller's own gate:\n%s", script)
	}
	if !strings.Contains(script, verifyProgressPrefix) {
		t.Fatalf("catalog script must print the counters line finishClone reads:\n%s", script)
	}
	// It mounts the same work dir the worker used, with the worker gone: no
	// exec, no dependence on a pod that is still Running.
	found := false
	for _, mnt := range c.VolumeMounts {
		if mnt.Name == "workdir" {
			found = true
		}
	}
	if !found {
		t.Fatal("catalog Job does not mount the work dir")
	}
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("catalog Job restart policy = %v, want Never (it runs once, its own pod, after the worker)", job.Spec.Template.Spec.RestartPolicy)
	}
}

// TestJobScripts_ShellValid is a smoke check, and only that: every script the
// operator ships into a Job parses under whatever shells this machine has. It
// earns its place because a script that does not parse does not half-run: the
// Job exits non-zero, and for the verify Job that reads as a refuted drain,
// which fails the Migration. An empty progress allowlist did exactly that,
// because dash refuses a case statement with no pattern and dash is what the
// runner image links /bin/sh to (measured on the shipped image).
//
// What it does not guard is the leading "(" on the gate's pattern list. Which
// shells are installed varies by machine, and the disagreement there is
// between bash versions rather than between shells: only bash 3.2 refuses the
// bare form, so this passes on a tree that has that bug wherever bash is
// modern, which includes CI. TestGateScript asserts that one on the text.
func TestJobScripts_ShellValid(t *testing.T) {
	m := passwordMigration()
	m.Spec.Verification = &v1beta1.VerificationOptions{Schema: true, Data: true}
	gate := progress.NewFromExec(nil, []string{patchedVersionForTest, "0.18.379.g85d487d", "0.18.363.g7e51038", "0.18.357.gbed9234", "0.18.168.ge8eec0f", "0.18.159.g9d8b660", "0.18.157.g5fa0950", "0.18.144.g86bf908", "0.18.136.gb42f560", "0.18.132.gd4a2db1", "0.18.129.gd7547b5", "0.18.112.g4c61e97", "0.18.109.gbec4ebb", "0.18.104.g362a559", "0.18.98.g944abcc", "0.18.94.gbaa94ee", "0.18.76.gf9b328b", "0.18.74.gc682dce", "0.18.72.g2aa91e7", "0.18.70.gbb8dbfc", "0.18.39.g93eda1d", "0.18.36.g972e221", "0.18.34.g7fddd6f", "0.18.22.g22e29c3", "0.18.15.gea2dc96", "0.18.13.g4873c18", "0.18.10.gaadc4bf", "0.18.5.ge37d2bd"}).GateScript()
	scripts := map[string]func() (*batchv1.Job, error){
		"extension ownership with drop and no comments": func() (*batchv1.Job, error) {
			drop := passwordMigration()
			drop.Spec.Clone.DropIfExists = true
			drop.Spec.Clone.NoComments = true
			job, err := buildPreflightJob(drop, "img")
			if err == nil && !strings.Contains(job.Spec.Template.Spec.Containers[0].Args[1], extensionOwnershipProbe) {
				t.Error("drop preflight omitted extension ownership SQL")
			}
			return job, err
		},
		"all databases": func() (*batchv1.Job, error) {
			all := passwordMigration()
			all.Spec.Clone.AllDatabases = true
			return buildPreflightJob(all, "img")
		},
		"owner after restore": func() (*batchv1.Job, error) {
			return buildPreflightJob(reownMigration(), "img")
		},
		"dry run with every remediation block": func() (*batchv1.Job, error) {
			dry := superMigration()
			dry.Spec.DryRun = true
			dry.Spec.Clone.NoOwner = true
			dry.Spec.Clone.OwnerAfterRestore = reownTestOwner
			return buildPreflightJob(dry, "img")
		},
		"synchronousCommit local": func() (*batchv1.Job, error) {
			return buildPreflightJob(syncCommitMigration(false), "img")
		},
		jobKindPreflight: func() (*batchv1.Job, error) { return buildPreflightJob(m, "img") },
		jobKindGate:      func() (*batchv1.Job, error) { return buildGateJob(m, "img", 2) },
		"retry gate, all databases": func() (*batchv1.Job, error) {
			all := passwordMigration()
			all.Spec.Clone.AllDatabases = true
			return buildGateJob(all, "img", 2)
		},
		"verify":          func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", gate) },
		"verify, no poll": func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", "") },
		jobKindCatalog:    func() (*batchv1.Job, error) { return buildCatalogJob(m, "img", gate) },
		jobKindRehearsal:  func() (*batchv1.Job, error) { return buildRehearsalJob(m, "img", 1) },
		"rehearsal, filters": func() (*batchv1.Job, error) {
			filtered := passwordMigration()
			filtered.Spec.Clone.Filters = &v1beta1.Filters{IncludeOnlySchemas: []string{"app"}}
			return buildRehearsalJob(filtered, "img", 1)
		},
	}
	shells := []string{}
	for _, name := range []string{"sh", "dash", "bash"} {
		if path, err := exec.LookPath(name); err == nil {
			shells = append(shells, path)
		}
	}
	if len(shells) == 0 {
		t.Skip("no shell available")
	}
	for name, build := range scripts {
		job, err := build()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		for _, script := range []string{c.Command[2], c.Args[1]} {
			for _, shell := range shells {
				if err := exec.Command(shell, "-n", "-c", script).Run(); err != nil {
					t.Errorf("%s: %s rejects the script: %v\n%s", name, shell, err, script)
				}
			}
		}
	}
}

func envValue(env []corev1.EnvVar, name string) string {
	for _, e := range env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

func TestPublicationDropGuard(t *testing.T) {
	follow := func(pub, slot, plugin string, enabled bool) *v1beta1.Migration {
		m := passwordMigration()
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: enabled, Publication: pub, SlotName: slot, Plugin: plugin}
		return m
	}
	generated := pgcopydb.SlotName("ns", "m")
	workers := follow("", "", "", true)
	workers.Spec.Follow.WalWorkers = 3
	workerBase := pgcopydb.EffectiveSlotName(&workers.Spec, "ns", "m")

	cases := []struct {
		name    string
		m       *v1beta1.Migration
		attempt int32
		slot    string // "" = no guard
	}{
		{"first attempt has no guard", follow("", "", "", true), 1, ""},
		{"retry guards the default plugin", follow("", "", "", true), 2, generated},
		{"later pgoutput retry is guarded", follow("", "", pgoutputPlugin, true), 3, generated},
		{"retry honors an explicit slot name", follow("", "my_slot", "", true), 2, "my_slot"},
		{"user-provided publication is never touched", follow("userpub", "", "", true), 2, ""},
		{"wal2json has no publication guard", follow("", "", v1beta1.PluginWal2json, true), 2, ""},
		{"test_decoding has no publication guard", follow("", "", "test_decoding", true), 2, ""},
		{"disabled follow has no guard", follow("", "", "", false), 2, ""},
		{"non-follow migration has no guard", passwordMigration(), 2, ""},
		{"WAL workers guard the per-table publications", workers, 2, workerBase},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			guard := publicationDropGuard(tc.m, tc.attempt)
			s := "'" + tc.slot + "'"
			wants := []string{"PGCOPYDB_SOURCE_PGURI", "ON_ERROR_STOP=1",
				"pg_catalog.pg_replication_slots WHERE slot_name = " + s, "RAISE EXCEPTION"}
			if tc.m == workers {
				// No publication named after the slot exists: match S_t<oid> and S_w<k> exactly.
				wants = append(wants,
					"pg_catalog.pg_publication WHERE left(pubname, length("+s+")) = "+s+
						" AND substr(pubname, length("+s+") + 1) ~ '^_t[0-9]+$'",
					"pg_catalog.pg_replication_slots WHERE left(slot_name, length("+s+")) = "+s+
						" AND substr(slot_name, length("+s+") + 1) ~ '^_w[0-9]+$'",
					"EXECUTE format('DROP PUBLICATION %I', p)")
				if strings.Contains(guard, "pubname = "+s) || strings.Contains(guard, "LIKE") {
					t.Fatalf("WAL worker guard looks for the single-worker publication or uses LIKE:\n%s", guard)
				}
			} else {
				wants = append(wants, "pg_catalog.pg_publication WHERE pubname = "+s, `DROP PUBLICATION IF EXISTS "`+tc.slot+`"`)
			}
			if tc.slot == "" {
				if guard != "" {
					t.Fatalf("unexpected guard: %q", guard)
				}
			} else {
				for _, want := range wants {
					if !strings.Contains(guard, want) {
						t.Fatalf("guard missing %q:\n%s", want, guard)
					}
				}
				if simulateKubeletDollarExpansion(guard) != guard {
					t.Fatalf("guard does not survive kubelet's $$ expansion:\n%s", guard)
				}
			}
			// The guard must reach the Job's prelude, after the passfile
			// export and before the exec that hands over to pgcopydb.
			job, err := buildJob(tc.m, "img", tc.attempt)
			if err != nil {
				t.Fatal(err)
			}
			prelude := job.Spec.Template.Spec.Containers[0].Command[2]
			if tc.slot == "" {
				if strings.Contains(prelude, "PUBLICATION") || strings.Contains(prelude, "pg_replication_slots") {
					t.Fatalf("unguarded job queries publication state:\n%s", prelude)
				}
				return
			}
			guardAt := strings.Index(prelude, guard)
			execAt := strings.Index(prelude, `exec "$0" "$@"`)
			exportAt := strings.Index(prelude, "export PGPASSFILE=")
			if guardAt < 0 || execAt < 0 || exportAt < 0 || exportAt >= guardAt || guardAt >= execAt {
				t.Fatalf("guard misplaced in prelude (export=%d guard=%d exec=%d):\n%s", exportAt, guardAt, execAt, prelude)
			}
		})
	}
}

func TestBuildJob_StartsOverAfterSnapshotLost(t *testing.T) {
	follow := func(pub, reason string, drop bool) *v1beta1.Migration {
		m := passwordMigration()
		m.Spec.Clone.DropIfExists = drop
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Publication: pub}
		m.Status.Conditions = []metav1.Condition{{
			Type: v1beta1.ConditionCloneCompleted, Status: metav1.ConditionFalse, Reason: reason,
		}}
		return m
	}
	slot := pgcopydb.SlotName("ns", "m")
	cleanup := "pgcopydb stream cleanup --dir " + pgcopydb.WorkDir + " --slot-name " + slot + " --origin " + slot + "\n"
	const guard = "DROP PUBLICATION IF EXISTS"

	cases := []struct {
		name                  string
		m                     *v1beta1.Migration
		attempt               int32
		fresh, cleans, guards bool
	}{
		{"a refused resume starts over", follow("", reasonSnapshotLost, true), 3, true, true, true},
		{"a user publication is left to stream cleanup", follow("userpub", reasonSnapshotLost, true), 3, true, true, false},
		{"attempt 1 has nothing to clean up", follow("", reasonSnapshotLost, true), 1, true, false, false},
		{"any other reason resumes", follow("", reasonCloneRunning, true), 3, false, false, true},
		// spec.clone is mutable: the resume is refused again and ends SnapshotLost.
		{"dropIfExists unset after the latch resumes", follow("", reasonSnapshotLost, false), 3, false, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job, err := buildJob(tc.m, "img", tc.attempt)
			if err != nil {
				t.Fatal(err)
			}
			c := job.Spec.Template.Spec.Containers[0]
			for flag, want := range map[string]bool{
				"--restart": tc.fresh, "--resume": !tc.fresh, "--not-consistent": !tc.fresh,
				"--drop-if-exists": tc.m.Spec.Clone.DropIfExists,
			} {
				if slices.Contains(c.Args, flag) != want {
					t.Errorf("%s present = %v, want %v: %v", flag, !want, want, c.Args)
				}
			}
			prelude := c.Command[2]
			cleanupAt, guardAt := strings.Index(prelude, cleanup), strings.Index(prelude, guard)
			if (cleanupAt >= 0) != tc.cleans || (guardAt >= 0) != tc.guards {
				t.Fatalf("cleanup at %d (want %v), guard at %d (want %v):\n%s", cleanupAt, tc.cleans, guardAt, tc.guards, prelude)
			}
			if tc.cleans && tc.guards && guardAt < cleanupAt {
				t.Fatalf("the publication guard runs before stream cleanup:\n%s", prelude)
			}
		})
	}
}

// TestBuildPreflightJob pins the preflight Job shape: a shell script (with
// the passfile prelude intact) probing every follow prerequisite, one
// fix-me line per check.
func TestBuildPreflightJob(t *testing.T) {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin}
	job, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	if job.Name != "m-preflight" {
		t.Fatalf("job name = %q", job.Name)
	}
	if *job.Spec.BackoffLimit != 1 {
		t.Fatalf("backoffLimit = %d, want 1 (one retry for transient blips)", *job.Spec.BackoffLimit)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if got := c.Command[len(c.Command)-1]; got != shellPath {
		t.Fatalf("script Job $0 = %q, want %s", got, shellPath)
	}
	if !strings.Contains(c.Command[2], "PGPASSFILE") {
		t.Fatal("preflight prelude lost the passfile assembly; psql cannot authenticate without it")
	}
	script := c.Args[1]
	for _, want := range []string{
		walLevelProbe,
		"max_replication_slots",
		walSenderTimeoutProbe,
		replicationAttrProbe,
		"ALTER ROLE",
		"has_function_privilege",
		"pg_replication_origin_xact_setup",
		"GRANT EXECUTE ON FUNCTION",
		"set session_replication_role = 'replica'",
		"GRANT SET ON PARAMETER session_replication_role",
		replicaIdentityProbe,
		"REPLICA IDENTITY USING INDEX",
		"REPLICA IDENTITY FULL",
		"allowMissingReplicaIdentity",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("preflight script missing %q:\n%s", want, script)
		}
	}
}

// TestBuildPreflightJob_NoWorkPVC pins #373: a storage detach deleted the
// preflight pod and its verdict, so only the Jobs that read the work dir mount it.
func TestBuildPreflightJob_NoWorkPVC(t *testing.T) {
	m := passwordMigration()
	workdir := func(job *batchv1.Job) corev1.Volume {
		t.Helper()
		for _, v := range job.Spec.Template.Spec.Volumes {
			if v.Name == "workdir" {
				return v
			}
		}
		t.Fatalf("%s has no workdir volume", job.Name)
		return corev1.Volume{}
	}
	pf, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range pf.Spec.Template.Spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			t.Fatalf("preflight mounts PVC %q in volume %s", v.PersistentVolumeClaim.ClaimName, v.Name)
		}
	}
	if workdir(pf).EmptyDir == nil {
		t.Fatal("preflight workdir is not an emptyDir")
	}
	verify, err := buildVerifyJob(m, "img", "")
	if err != nil {
		t.Fatal(err)
	}
	if pvc := workdir(verify).PersistentVolumeClaim; pvc == nil || pvc.ClaimName != workPVCName(m) {
		t.Fatalf("verify workdir = %+v, want PVC %s", workdir(verify).VolumeSource, workPVCName(m))
	}
}

// TestBuildPreflightJob_PluginAndAllowlist pins the wiring of the two
// preflight extensions: the wal2json note appears only when that plugin is
// selected (pgoutput and test_decoding ship with PostgreSQL, nothing to
// note), and the replica-identity allowlist travels as a newline-joined env
// var so table names never meet shell quoting.
func TestBuildPreflightJob_PluginAndAllowlist(t *testing.T) {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin}
	job, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if strings.Contains(c.Args[1], "wal2json") {
		t.Fatalf("pgoutput preflight must not carry the wal2json note:\n%s", c.Args[1])
	}
	if got := envValue(c.Env, "PREFLIGHT_ALLOW_MISSING_RI"); got != "" {
		t.Fatalf("allowlist env must be absent without spec entries, got %q", got)
	}

	m.Spec.Follow.Plugin = v1beta1.PluginWal2json
	m.Spec.Follow.AllowMissingReplicaIdentity = []string{"public.audit_log", "stats.rollup"}
	job, err = buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	c = job.Spec.Template.Spec.Containers[0]
	if !strings.Contains(c.Args[1], `could not access file \"wal2json\"`) {
		t.Fatalf("wal2json preflight lost its note:\n%s", c.Args[1])
	}
	if got := envValue(c.Env, "PREFLIGHT_ALLOW_MISSING_RI"); got != "public.audit_log\nstats.rollup" {
		t.Fatalf("allowlist env = %q", got)
	}
}

// TestBuildPreflightJob_DeferIndexesImage pins the image the probe names: the
// one the worker Jobs run, and only when the field asks for the probe.
func TestBuildPreflightJob_DeferIndexesImage(t *testing.T) {
	image := func(m *v1beta1.Migration) (string, bool) {
		t.Helper()
		job, err := buildPreflightJob(m, testRunnerImage)
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		for _, e := range c.Env {
			if e.Name == "PREFLIGHT_RUNNER_IMAGE" {
				if e.Value != c.Image {
					t.Fatalf("PREFLIGHT_RUNNER_IMAGE = %q, but the preflight runs %q", e.Value, c.Image)
				}
				return e.Value, true
			}
		}
		return "", false
	}
	m := passwordMigration()
	if got, ok := image(m); ok {
		t.Fatalf("without deferIndexes the preflight env must lack PREFLIGHT_RUNNER_IMAGE, got %q", got)
	}
	m.Spec.Clone.DeferIndexes = true
	if got, ok := image(m); !ok || got != testRunnerImage {
		t.Fatalf("PREFLIGHT_RUNNER_IMAGE = %q (set %v), want the manager image %q", got, ok, testRunnerImage)
	}
	m.Spec.Runner.Image = "registry.example/runner:custom"
	if got, ok := image(m); !ok || got != m.Spec.Runner.Image {
		t.Fatalf("PREFLIGHT_RUNNER_IMAGE = %q (set %v), want spec.runner.image %q", got, ok, m.Spec.Runner.Image)
	}
}

// TestPreflightScript_ReplicaIdentityAudit executes the generated preflight
// script under /bin/sh with a stub psql, proving the audit verdict logic end
// to end: an offender fails the check, an allowlisted offender downgrades to
// a warning, and "*" acknowledges every offender. The stub answers each
// probe by matching the query text and serves the offender list from
// $PSQL_RI.
func TestPreflightScript_ReplicaIdentityAudit(t *testing.T) {
	dir := t.TempDir()
	stub := `#!/bin/sh
q="$6"; list=''
for a in "$@"; do
  case "$a" in -f) q=$(cat) ;; list=*) list=${a#list=} ;; esac
done
case "$q" in
  '\conninfo') printf 'Backend PID|4711\n4711\n' ;;
  "$PREFLIGHT_SOURCE_EXTENSION_QUERY")
    [ "$1" = src ] && [ "$list" = '{"include":[],"exclude":[]}' ] || exit 1
    printf '[]' ;;
  "$PREFLIGHT_TARGET_EXTENSION_QUERY")
    [ "$1" = tgt ] && [ "$list" = '[]' ] || exit 1
    printf '[]' ;;
  "$PREFLIGHT_EXTENSION_SHAPE_QUERY")
    [ "$1" = tgt ] && [ "$list" = '[]' ] || exit 1
    echo 0 ;;
  *source_extension.oid*|*installed.extowner*) printf '[]' ;;
  *relreplident*) printf '%s' "${PSQL_RI:-}" ;;
  *has_schema_privilege*) echo "" ;;
  *has_database_privilege*) echo 1 ;;
  *datdba*) echo 1 ;;
  *max_replication_slots*) echo 5 ;;
  *rolreplication*) echo 1 ;;
  *string_agg*) echo "" ;;
  *pg_namespace*) echo public ;;
  *session_replication_role*) exit 0 ;;
  *wal_level*) echo logical ;;
  *current_user*) echo u ;;
  *) echo 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	writePgRestoreStub(t, dir)

	run := func(t *testing.T, plugin, offenders string, allow []string) (string, int) {
		t.Helper()
		m := passwordMigration()
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: plugin, AllowMissingReplicaIdentity: allow}
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		cmd := exec.Command(shellPath, "-c", c.Args[1])
		cmd.Env = append(os.Environ(),
			"PATH="+dir+":"+os.Getenv("PATH"),
			"PG_CONFIG=",
			"PGCOPYDB_SOURCE_PGURI=src",
			"PGCOPYDB_TARGET_PGURI=tgt",
			"PSQL_RI="+offenders,
			"PREFLIGHT_ALLOW_MISSING_RI="+envValue(c.Env, "PREFLIGHT_ALLOW_MISSING_RI"),
			"PREFLIGHT_EXTENSION_FILTERS="+envValue(c.Env, extensionFiltersEnv),
			"PREFLIGHT_SOURCE_EXTENSION_QUERY="+sourceExtensionsQuery,
			"PREFLIGHT_TARGET_EXTENSION_QUERY="+
				strings.ReplaceAll(targetExtensionsQuery, "@INSTALLED@", "installed.extname IS NOT NULL"),
			"PREFLIGHT_EXTENSION_SHAPE_QUERY="+extensionNamesValidQuery,
		)
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		switch {
		case err == nil:
			return string(out), 0
		case errors.As(err, &exitErr):
			return string(out), exitErr.ExitCode()
		default:
			t.Fatalf("running preflight script: %v\n%s", err, out)
			return "", 0
		}
	}

	t.Run("no offenders passes", func(t *testing.T) {
		out, code := run(t, pgoutputPlugin, "", nil)
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("wal2json prints its note and still passes", func(t *testing.T) {
		out, code := run(t, "wal2json", "", nil)
		if code != 0 ||
			!strings.Contains(out, `slot creation with: could not access file "wal2json"`) ||
			!strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("offender fails, allowlisted sibling warns", func(t *testing.T) {
		out, code := run(t, pgoutputPlugin, "public.a\npublic.b", []string{"public.b"})
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if !strings.Contains(out, "preflight: table public.a has no replica identity usable for UPDATE/DELETE") ||
			!strings.Contains(out, "REPLICA IDENTITY USING INDEX") ||
			!strings.Contains(out, "REPLICA IDENTITY FULL") {
			t.Fatalf("missing offender line with both fixes:\n%s", out)
		}
		if !strings.Contains(out, "preflight: warning: acknowledged table public.b") {
			t.Fatalf("missing warning for the allowlisted table:\n%s", out)
		}
	})
	t.Run("fully allowlisted offender only warns", func(t *testing.T) {
		out, code := run(t, pgoutputPlugin, "public.a", []string{"public.a"})
		if code != 0 || !strings.Contains(out, "preflight: warning: acknowledged table public.a") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("star acknowledges all offenders", func(t *testing.T) {
		out, code := run(t, pgoutputPlugin, "public.a\npublic.b", []string{"*"})
		if code != 0 ||
			!strings.Contains(out, "preflight: warning: acknowledged table public.a") ||
			!strings.Contains(out, "preflight: warning: acknowledged table public.b") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
}

// TestBuildVerifyJob_KeepsPassfilePrelude is the regression test for the
// script-Job passfile gap: without the prelude, psql in the verify pod cannot
// authenticate against password-based targets.
func TestBuildVerifyJob_KeepsPassfilePrelude(t *testing.T) {
	job, err := buildVerifyJob(passwordMigration(), "img", "")
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if !strings.Contains(c.Command[2], "PGPASSFILE") {
		t.Fatal("verify prelude lost the passfile assembly")
	}
	if got := c.Command[len(c.Command)-1]; got != shellPath {
		t.Fatalf("script Job $0 = %q, want %s", got, shellPath)
	}
	if !strings.Contains(c.Args[1], "pg_replication_origin_progress") {
		t.Fatalf("verify script lost the origin-progress check:\n%s", c.Args[1])
	}
}

// TestJobEnv_ConnectTimeout: the operator's control Jobs carry a bounded
// libpq connect timeout (a black-holed endpoint must fail a check, not hang
// it), while the worker stays exempt: pgcopydb's data-path handshakes under
// load must not race a 10s cap.
func TestJobEnv_ConnectTimeout(t *testing.T) {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin}
	builders := map[string]func() (*batchv1.Job, error){
		"cleanup-job":    func() (*batchv1.Job, error) { return buildCleanupJob(m, "img") },
		jobKindVerify:    func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", "") },
		jobKindPreflight: func() (*batchv1.Job, error) { return buildPreflightJob(m, "img") },
		"compare":        func() (*batchv1.Job, error) { return buildCompareJob(m, "img", compareSchema) },
		jobKindRehearsal: func() (*batchv1.Job, error) { return buildRehearsalJob(m, "img", 1) },
	}
	for name, build := range builders {
		job, err := build()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGCONNECT_TIMEOUT"); got != "10" {
			t.Fatalf("%s: PGCONNECT_TIMEOUT = %q, want \"10\"", name, got)
		}
	}
	worker, err := buildJob(m, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := envValue(worker.Spec.Template.Spec.Containers[0].Env, "PGCONNECT_TIMEOUT"); got != "" {
		t.Fatalf("worker must not carry PGCONNECT_TIMEOUT, got %q", got)
	}
}

// TestPreflightJob_ActiveDeadline: the deadline is what turns a preflight pod
// that can never start into a terminal failure; the worker must not have one,
// a long clone is not a hang. The preflight also sheds the spec TTL: it is
// the remediation audit trail and the gate's completion memory.
func TestPreflightJob_ActiveDeadline(t *testing.T) {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin}
	ttl := int32(0)
	m.Spec.TTLSecondsAfterFinished = &ttl
	pf, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	if pf.Spec.ActiveDeadlineSeconds == nil || *pf.Spec.ActiveDeadlineSeconds != 1800 {
		t.Fatalf("preflight ActiveDeadlineSeconds = %v, want 1800", pf.Spec.ActiveDeadlineSeconds)
	}
	if pf.Spec.TTLSecondsAfterFinished != nil {
		t.Fatalf("preflight must shed the spec TTL, got %v", *pf.Spec.TTLSecondsAfterFinished)
	}
	worker, err := buildJob(m, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	if worker.Spec.ActiveDeadlineSeconds != nil {
		t.Fatalf("worker must not carry a deadline, got %v", *worker.Spec.ActiveDeadlineSeconds)
	}
	if worker.Spec.TTLSecondsAfterFinished == nil {
		t.Fatal("worker keeps the spec TTL")
	}
}

// superMigration is passwordMigration with follow and superuser refs on both
// sides; subtests strip what they do not need.
func superMigration() *v1beta1.Migration {
	m := passwordMigration()
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin}
	m.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "pf-src-admin"}
	m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "pf-tgt-admin"}
	return m
}

// mustPrecede fails unless a appears before b in s; the preflight ordering
// contract (connectivity first, then superuser verify, then the battery) is
// user-visible log output, so it is pinned.
func mustPrecede(t *testing.T, s, a, b string) {
	t.Helper()
	ia, ib := strings.Index(s, a), strings.Index(s, b)
	if ia < 0 || ib < 0 || ia >= ib {
		t.Fatalf("want %q before %q (idx %d, %d):\n%s", a, b, ia, ib, s)
	}
}

// TestPreflightScriptFor_Structure pins which blocks each Migration shape
// gets, and their order.
func TestPreflightScriptFor_Structure(t *testing.T) {
	t.Run("clone-only gets connectivity and nothing else", func(t *testing.T) {
		s := preflightScriptFor(passwordMigration())
		for _, want := range []string{`echo "ok: connectivity source"`, `echo "ok: connectivity target"`, preflightAllChecksPassed} {
			if !strings.Contains(s, want) {
				t.Fatalf("missing %q:\n%s", want, s)
			}
		}
		for _, absent := range []string{walLevelProbe, replicationAttrProbe, replicaIdentityProbe, "SUPER_PGURI"} {
			if strings.Contains(s, absent) {
				t.Fatalf("clone-only script must not contain %q:\n%s", absent, s)
			}
		}
	})
	t.Run("follow without super hints instead of remediating", func(t *testing.T) {
		m := superMigration()
		m.Spec.Source.SuperuserSecretRef = nil
		m.Spec.Target.SuperuserSecretRef = nil
		s := preflightScriptFor(m)
		// Three follow hints plus the clone tier's two (database and schema
		// CREATE); db-properties is not superuser-remediable and hints none.
		if got := strings.Count(s, "hint: spec."); got != 5 {
			t.Fatalf("want 5 hint lines, got %d:\n%s", got, s)
		}
		for _, want := range []string{
			"hint: spec.source.superuserSecretRef lets the operator apply this itself",
			"hint: spec.target.superuserSecretRef lets the operator apply this itself",
		} {
			if !strings.Contains(s, want) {
				t.Fatalf("missing %q", want)
			}
		}
		if strings.Contains(s, "remediated:") || strings.Contains(s, "SUPER_PGURI") {
			t.Fatalf("no-super script must not remediate:\n%s", s)
		}
	})
	t.Run("super on both sides remediates without hints", func(t *testing.T) {
		s := preflightScriptFor(superMigration())
		if strings.Contains(s, "hint: spec.") {
			t.Fatalf("hints must vanish when super is configured:\n%s", s)
		}
		for _, want := range []string{"$PGM_SOURCE_SUPER_PGURI", "$PGM_TARGET_SUPER_PGURI", `remediated: $stmt`, `format('ALTER ROLE`, "GRANT SET ON PARAMETER session_replication_role"} {
			if !strings.Contains(s, want) {
				t.Fatalf("missing %q:\n%s", want, s)
			}
		}
		mustPrecede(t, s, `echo "ok: connectivity source"`, `echo "ok: superuser source connected"`)
		mustPrecede(t, s, `echo "ok: superuser source verified"`, `echo "ok: superuser target connected"`)
		mustPrecede(t, s, `echo "ok: superuser target verified"`, walLevelProbe)
	})
	t.Run("super on one side mixes remediation and hint", func(t *testing.T) {
		m := superMigration()
		m.Spec.Target.SuperuserSecretRef = nil
		s := preflightScriptFor(m)
		if strings.Contains(s, "hint: spec.source.superuserSecretRef") {
			t.Fatalf("source has super, its hint must vanish:\n%s", s)
		}
		if !strings.Contains(s, "hint: spec.target.superuserSecretRef") {
			t.Fatalf("target has no super, its checks keep the hint:\n%s", s)
		}
		if !strings.Contains(s, "$PGM_SOURCE_SUPER_PGURI") || strings.Contains(s, "$PGM_TARGET_SUPER_PGURI") {
			t.Fatalf("only the source may remediate:\n%s", s)
		}
	})
}

func sameMajorMigration(allDatabases bool) *v1beta1.Migration {
	m := passwordMigration()
	m.Spec.Clone.AllDatabases = allDatabases
	m.Spec.Preflight = &v1beta1.PreflightOptions{RequireSameMajorVersion: true}
	return m
}

// TestPreflightScriptFor_SameMajor pins the opt-in: no flag leaves the script
// without the block, the flag adds it right after the connectivity header.
func TestPreflightScriptFor_SameMajor(t *testing.T) {
	for _, all := range []bool{false, true} {
		plain := passwordMigration()
		plain.Spec.Clone.AllDatabases = all
		off := preflightScriptFor(plain)
		plain.Spec.Preflight = &v1beta1.PreflightOptions{}
		if got := preflightScriptFor(plain); got != off || strings.Contains(off, majorVersionBlock) {
			t.Fatalf("allDatabases=%v: unset or false flag must leave the script unchanged", all)
		}
		on := preflightScriptFor(sameMajorMigration(all))
		if !strings.Contains(on, majorVersionBlock) {
			t.Fatalf("allDatabases=%v: gate missing:\n%s", all, on)
		}
		mustPrecede(t, on, `echo "ok: connectivity target"`, "server_version_num")
		if strings.ReplaceAll(on, majorVersionBlock+preflightStopOnFailure, "") != off {
			t.Fatalf("allDatabases=%v: the gate must be the only difference", all)
		}
	}
}

func TestPreflightScript_SameMajor(t *testing.T) {
	run := followPreflightHarness(t)
	script := preflightScriptFor(sameMajorMigration(false))
	const mismatch = "preflight: source major 16 differs from target major 17 (spec.preflight.requireSameMajorVersion)"
	t.Run("match passes", func(t *testing.T) {
		out, code, _ := run(t, script, "")
		if code != 0 || !strings.Contains(out, "ok: major version source 16 target 16") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("mismatch fails by name", func(t *testing.T) {
		out, code, _ := run(t, script, "", "TGT_MAJOR=17")
		if code != 1 || !strings.Contains(out, mismatch) || strings.Contains(out, "all checks passed") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("a mismatch stops before any later probe and keeps the footer", func(t *testing.T) {
		// Extensions are enabled in this script: that probe exits silently after an earlier failure.
		out, code, _ := run(t, script, "", "TGT_MAJOR=17")
		if code != 1 || !strings.Contains(out, "preflight failed:\n"+mismatch) || strings.Contains(out, "selected extension") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("an unreadable side fails closed", func(t *testing.T) {
		out, code, _ := run(t, script, "", "SRC_MAJOR=")
		if code != 1 || strings.Contains(out, "ok: major version") || !strings.Contains(out, "cannot read the source and target major versions") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
}

// TestPreflightScript_SameMajorLive runs the gate through a real psql; CI
// supplies PGCOPYDB_TEST_PGURI. One server answers for both sides, so only the
// matching case is reachable here.
func TestPreflightScript_SameMajorLive(t *testing.T) {
	uri := os.Getenv("PGCOPYDB_TEST_PGURI")
	if uri == "" {
		t.Skip("set PGCOPYDB_TEST_PGURI to a reachable Postgres to run the major version gate")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Fatalf("PGCOPYDB_TEST_PGURI is set but psql is missing: %v", err)
	}
	cmd := exec.Command(shellPath, "-c", preflightHeader+majorVersionBlock)
	cmd.Env = append(os.Environ(), "PGCOPYDB_SOURCE_PGURI="+uri, "PGCOPYDB_TARGET_PGURI="+uri)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "ok: major version source ") {
		t.Fatalf("err=%v out:\n%s", err, out)
	}
}

// TestPreflightScriptFor_DeferIndexes pins the opt-in probe on every path: after
// the target connectivity check, before the pg_restore gate, and nothing else.
func TestPreflightScriptFor_DeferIndexes(t *testing.T) {
	for _, all := range []bool{false, true} {
		for _, dry := range []bool{false, true} {
			m := passwordMigration()
			m.Spec.Clone.AllDatabases = all
			m.Spec.DryRun = dry
			off := preflightScriptFor(m)
			if strings.Contains(off, "--defer-indexes") {
				t.Fatalf("allDatabases=%v dryRun=%v: the probe needs the field:\n%s", all, dry, off)
			}
			m.Spec.Clone.DeferIndexes = true
			on := preflightScriptFor(m)
			if !strings.Contains(on, deferIndexesBlock) {
				t.Fatalf("allDatabases=%v dryRun=%v: probe missing:\n%s", all, dry, on)
			}
			mustPrecede(t, on, "echo \"ok: connectivity target\"", "--defer-indexes")
			mustPrecede(t, on, "--defer-indexes", restoreMajorOK)
			if strings.Replace(on, deferIndexesBlock, "", 1) != off {
				t.Fatalf("allDatabases=%v dryRun=%v: the probe must be the only difference", all, dry)
			}
		}
	}
}

// TestPreflightScript_DeferIndexes runs the probe against the help a runner's
// pgcopydb prints; only our fork's help line passes.
func TestPreflightScript_DeferIndexes(t *testing.T) {
	run := followPreflightHarness(t)
	m := passwordMigration()
	m.Spec.Clone.DeferIndexes = true
	script := preflightScriptFor(m)
	// The extension probe stops on an earlier note, as on a pooler note; without it
	// the script runs to the footer, which prints the note again.
	m.Spec.Clone.Skip = []v1beta1.SkipOption{"extensions"}
	toFooter := preflightScriptFor(m)
	const (
		accepted  = "ok: runner pgcopydb accepts --defer-indexes"
		restoreOK = restoreMajorOK + "16 support source major 16 and target major 16"
		before    = "  --skip-db-properties          Skip copying ALTER DATABASE SET properties\n"
		after     = "  --requirements <filename>     List extensions requirements\n"
		failure   = "preflight: spec.clone.deferIndexes needs pgcopydb 0.18.136.gb42f560 or later," +
			" and runner image img:old does not list its --defer-indexes; recreate the Migration without deferIndexes," +
			" or use a runner with pgcopydb 0.18.136.gb42f560 or later"
	)
	t.Run("the fork's help line passes", func(t *testing.T) {
		help := before + "  --defer-indexes               Build indexes once all table data is copied\n" + after
		for _, s := range []string{script, toFooter} {
			out, code, _ := run(t, s, "", "PGCOPYDB_STUB_HELP="+help)
			if code != 0 || !strings.Contains(out, accepted) || !strings.Contains(out, restoreOK) ||
				!strings.Contains(out, preflightAllChecksPassed) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		}
	})
	for _, tc := range []struct{ name, help, exit string }{
		{"a runner without the flag fails", before + after, "0"},
		// A third-party fork ships a flag of the same name that vacuums during the copy.
		{"the same flag with another description fails",
			before + "  --defer-indexes               Defer index building until after COPY completes\n" + after, "0"},
		{"a runner without pgcopydb fails", "", "127"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := []string{"PGCOPYDB_STUB_HELP=" + tc.help, "PGCOPYDB_STUB_EXIT=" + tc.exit, "PREFLIGHT_RUNNER_IMAGE=img:old"}
			out, code, _ := run(t, script, "", env...)
			if code != 1 || !strings.Contains(out, failure) || strings.Contains(out, accepted) ||
				!strings.Contains(out, restoreOK) || !strings.Contains(out, extensionAvailableOK) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
			out, code, _ = run(t, toFooter, "", env...)
			if code != 1 || !strings.Contains(out, "preflight failed:\n"+failure) || strings.Contains(out, accepted) ||
				!strings.Contains(out, restoreOK) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		})
	}
}

// superWalWorkersMigration adds the superuser refs, so the follow checks the
// stub server answers remediate and pass.
func superWalWorkersMigration() *v1beta1.Migration {
	m := walWorkersMigration()
	super := superMigration()
	m.Spec.Source.SuperuserSecretRef = super.Spec.Source.SuperuserSecretRef
	m.Spec.Target.SuperuserSecretRef = super.Spec.Target.SuperuserSecretRef
	return m
}

// TestPreflightScriptFor_WalWorkers pins that unset and 1 keep today's script, and
// that above 1 the WAL worker checks replace the one-slot check and nothing else.
func TestPreflightScriptFor_WalWorkers(t *testing.T) {
	one := walWorkersMigration()
	one.Spec.Follow.WalWorkers = 1
	one.Spec.Follow.HighTrafficTables = nil
	off := preflightScriptFor(one)
	if !strings.Contains(off, slotHeadroomBlock) || strings.Contains(off, pgcopydb.WalWorkersFlag) {
		t.Fatalf("one worker keeps the one-slot check and no runner probe:\n%s", off)
	}
	one.Spec.Follow.WalWorkers = 0
	if preflightScriptFor(one) != off {
		t.Fatal("walWorkers 1 must leave the script as it is with walWorkers unset")
	}
	m := walWorkersMigration()
	on := preflightScriptFor(m)
	for _, want := range []string{
		"needs 4 free replication slots", "needs 5 free walsenders", "needs 4 free replication origins", "to_regclass",
	} {
		if !strings.Contains(on, want) {
			t.Fatalf("missing %q:\n%s", want, on)
		}
	}
	if strings.Contains(on, slotHeadroomBlock) {
		t.Fatalf("the N-slot check replaces the one-slot check:\n%s", on)
	}
	mustPrecede(t, on, walLevelProbe, pgcopydb.WalWorkersFlag)
	if strings.Replace(on, walWorkersBlock(m.Spec.Follow), slotHeadroomBlock, 1) != off {
		t.Fatal("the WAL worker checks must be the only difference")
	}
	m.Spec.Follow.HighTrafficTables = nil
	if s := preflightScriptFor(m); strings.Contains(s, "to_regclass") {
		t.Fatalf("the table check needs highTrafficTables:\n%s", s)
	}
}

// TestPreflightScript_WalWorkers runs the WAL worker checks against a stub
// server: each short resource and each missing table fails by name.
func TestPreflightScript_WalWorkers(t *testing.T) {
	run := followPreflightHarness(t)
	script := preflightScriptFor(superWalWorkersMigration())
	pass := []string{
		"PGCOPYDB_STUB_HELP=  --wal-workers <N>             Number of WAL workers",
		"PREFLIGHT_RUNNER_IMAGE=img:old",
		"PREFLIGHT_HIGH_TRAFFIC_TABLES=public.events\npublic.orders",
		"PSQL_SOURCE_TABLES=public.events\npublic.orders",
		"PSQL_FREE_SLOTS=4", "PSQL_FREE_WALSENDERS=5", "PSQL_FREE_ORIGINS=4",
	}
	t.Run("enough headroom and existing tables pass", func(t *testing.T) {
		out, code, _ := run(t, script, "", pass...)
		for _, want := range []string{
			"ok: runner pgcopydb accepts --wal-workers",
			"ok: replication slot headroom for 4 WAL workers",
			"ok: walsender headroom for 4 WAL workers",
			"ok: replication origin headroom for 4 WAL workers",
			"ok: high-traffic tables exist on the source",
			preflightAllChecksPassed,
		} {
			if code != 0 || !strings.Contains(out, want) {
				t.Fatalf("code=%d, missing %q, out:\n%s", code, want, out)
			}
		}
	})
	for _, tc := range []struct{ name, env, want string }{
		{"three free slots fail", "PSQL_FREE_SLOTS=3",
			"preflight: spec.follow.walWorkers 4 needs 4 free replication slots on the source, found 3: raise max_replication_slots"},
		{"four free walsenders fail", "PSQL_FREE_WALSENDERS=4",
			"needs 5 free walsenders on the source, one per worker and one for the snapshot connection held during the base copy, found 4"},
		{"three free origins fail", "PSQL_FREE_ORIGINS=3", "needs 4 free replication origins on the target, found 3"},
		{"an unreadable origin count fails closed", "PSQL_FREE_ORIGINS=", "replication origins on the target, found none readable"},
		{"a runner without the flag fails", "PGCOPYDB_STUB_HELP=  --follow   Implement logical decoding",
			"the pgcopydb in runner image img:old lacks it (pgcopydb clone --help does not list --wal-workers)"},
		{"every missing table is listed", "PSQL_SOURCE_TABLES=public.c",
			"spec.follow.highTrafficTables names tables the source does not have: public.events, public.orders"},
		{"an unreadable table check fails closed", "PSQL_SOURCE_TABLES=fail",
			"cannot check that the spec.follow.highTrafficTables tables exist on the source"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code, _ := run(t, script, "", append(slices.Clone(pass), tc.env)...)
			if code != 1 || !strings.Contains(out, "preflight failed:") || !strings.Contains(out, tc.want) ||
				strings.Contains(out, preflightAllChecksPassed) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		})
	}
}

// TestBuildPreflightJob_WalWorkersEnv pins the env the WAL worker checks read:
// the image the worker Jobs run and the newline-joined tables, only above one worker.
func TestBuildPreflightJob_WalWorkersEnv(t *testing.T) {
	container := func(m *v1beta1.Migration) corev1.Container {
		t.Helper()
		job, err := buildPreflightJob(m, testRunnerImage)
		if err != nil {
			t.Fatal(err)
		}
		return job.Spec.Template.Spec.Containers[0]
	}
	m := walWorkersMigration()
	m.Spec.Follow.WalWorkers = 1
	m.Spec.Follow.HighTrafficTables = nil
	c := container(m)
	for _, name := range []string{"PREFLIGHT_RUNNER_IMAGE", "PREFLIGHT_HIGH_TRAFFIC_TABLES"} {
		if got := envValue(c.Env, name); got != "" {
			t.Fatalf("one worker must not set %s, got %q", name, got)
		}
	}
	m = walWorkersMigration()
	m.Spec.Runner.Image = "registry.example/runner:custom"
	c = container(m)
	if got := envValue(c.Env, "PREFLIGHT_RUNNER_IMAGE"); got != c.Image || got != m.Spec.Runner.Image {
		t.Fatalf("PREFLIGHT_RUNNER_IMAGE = %q, the preflight runs %q, want spec.runner.image", got, c.Image)
	}
	if got := envValue(c.Env, "PREFLIGHT_HIGH_TRAFFIC_TABLES"); got != "public.orders\npublic.events" {
		t.Fatalf("PREFLIGHT_HIGH_TRAFFIC_TABLES = %q", got)
	}
}

// TestPreflightScriptFor_FollowMode pins that unset and sqlite keep today's script,
// and that performance adds the runner probe right after the wal_level check and nothing else.
func TestPreflightScriptFor_FollowMode(t *testing.T) {
	m := superMigration()
	off := preflightScriptFor(m)
	if strings.Contains(off, pgcopydb.FollowModeFlag) {
		t.Fatalf("an unset mode needs no runner probe:\n%s", off)
	}
	m.Spec.Follow.Mode = v1beta1.FollowModeSQLite
	if preflightScriptFor(m) != off {
		t.Fatal("mode sqlite must leave the script as it is with the mode unset")
	}
	m.Spec.Follow.Mode = v1beta1.FollowModePerformance
	on := preflightScriptFor(m)
	if !strings.Contains(on, walLevelBlock+followModeRunnerBlock) {
		t.Fatalf("the probe must follow the wal_level check:\n%s", on)
	}
	if strings.Replace(on, followModeRunnerBlock, "", 1) != off {
		t.Fatal("the probe must be the only difference")
	}
}

// TestPreflightScript_FollowMode runs the probe against the help a runner's
// pgcopydb prints; only a help that lists --follow-mode passes.
func TestPreflightScript_FollowMode(t *testing.T) {
	run := followPreflightHarness(t)
	m := superMigration()
	m.Spec.Follow.Mode = v1beta1.FollowModePerformance
	script := preflightScriptFor(m)
	// The option block of PGCOPYDB_CLONE_GETOPTS_HELP in our fork's
	// src/bin/pgcopydb/cli_clone_follow.c at 9d8b660, the last runner without the mode.
	old, err := os.ReadFile(filepath.Join("testdata", "clone-help-9d8b660.txt"))
	if err != nil {
		t.Fatal(err)
	}
	const (
		accepted = "ok: runner pgcopydb accepts --follow-mode"
		failure  = "preflight: spec.follow.mode performance needs follow mode support," +
			" and the pgcopydb in runner image img:old lacks it (pgcopydb clone --help does not list --follow-mode);" +
			" remove the spec.runner.image pin, or recreate the Migration without spec.follow.mode"
		modeLine = "  --follow-mode                 Follow on the SQLite spool (sqlite, default) or the raw spool (performance)\n"
	)
	t.Run("a help that lists the flag passes", func(t *testing.T) {
		out, code, _ := run(t, script, "", "PGCOPYDB_STUB_HELP="+string(old)+modeLine, "PREFLIGHT_RUNNER_IMAGE=img:old")
		if code != 0 || !strings.Contains(out, accepted) || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	for _, tc := range []struct{ name, help, exit string }{
		// It lists --follow, so a probe for a shorter token passes it.
		{"the 9d8b660 help fails", string(old), "0"},
		{"a runner without pgcopydb fails", "", "127"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code, _ := run(t, script, "",
				"PGCOPYDB_STUB_HELP="+tc.help, "PGCOPYDB_STUB_EXIT="+tc.exit, "PREFLIGHT_RUNNER_IMAGE=img:old")
			if code != 1 || !strings.Contains(out, "preflight failed:") || !strings.Contains(out, failure) ||
				strings.Contains(out, accepted) || strings.Contains(out, preflightAllChecksPassed) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		})
	}
}

// TestBuildPreflightJob_FollowModeEnv pins that a performance Migration carries the
// image its probe names, and an unset or sqlite mode adds no env.
func TestBuildPreflightJob_FollowModeEnv(t *testing.T) {
	for mode, want := range map[string]string{"": "", v1beta1.FollowModeSQLite: "", v1beta1.FollowModePerformance: testRunnerImage} {
		m := superMigration()
		m.Spec.Follow.Mode = mode
		job, err := buildPreflightJob(m, testRunnerImage)
		if err != nil {
			t.Fatal(err)
		}
		env := job.Spec.Template.Spec.Containers[0].Env
		// envValue reads an absent and an empty variable alike, so presence is checked on its own.
		set := slices.ContainsFunc(env, func(e corev1.EnvVar) bool { return e.Name == runnerImageEnv })
		if got := envValue(env, runnerImageEnv); set != (want != "") || got != want {
			t.Fatalf("mode %q: %s set=%t value %q, want value %q", mode, runnerImageEnv, set, got, want)
		}
	}
}

// TestPreflightScript_WalWorkersLive runs the headroom and table queries through a
// real psql; CI supplies PGCOPYDB_TEST_PGURI. One server answers for both sides.
func TestPreflightScript_WalWorkersLive(t *testing.T) {
	uri := os.Getenv("PGCOPYDB_TEST_PGURI")
	if uri == "" {
		t.Skip("set PGCOPYDB_TEST_PGURI to a reachable Postgres to run the WAL worker checks")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Fatalf("PGCOPYDB_TEST_PGURI is set but psql is missing: %v", err)
	}
	cmd := exec.Command(shellPath, "-c", preflightHeader+walWorkersHeadroom(2)+highTrafficTablesBlock)
	cmd.Env = append(os.Environ(), "PGCOPYDB_SOURCE_PGURI="+uri, "PGCOPYDB_TARGET_PGURI="+uri,
		"PREFLIGHT_HIGH_TRAFFIC_TABLES=pg_catalog.pg_class\npublic.pgm_absent_table")
	out, err := cmd.CombinedOutput()
	for _, want := range []string{
		"ok: replication slot headroom for 2 WAL workers",
		"ok: walsender headroom for 2 WAL workers",
		"ok: replication origin headroom for 2 WAL workers",
		"names tables the source does not have: public.pgm_absent_table\n",
	} {
		if err != nil || !strings.Contains(string(out), want) {
			t.Fatalf("err=%v, missing %q, out:\n%s", err, want, out)
		}
	}
}

const (
	restoreMajorOK     = "ok: runner pg_dump and pg_restore "
	restoreMajorUnread = "preflight: cannot read the major version of the runner's pg_restore"
)

// restoreMajorFailure is the pg_restore transaction_timeout gate's verdict.
func restoreMajorFailure(target, restore string) string {
	return "preflight: the runner's pg_restore " + restore + " cannot restore into the target's PostgreSQL " + target +
		": pg_restore 17 and later send SET transaction_timeout = 0, which PostgreSQL 16 and older reject," +
		" so every attempt fails at the pre-data restore; use a PostgreSQL 17 or later target," +
		" or a custom spec.runner.image whose pg_restore major is not newer than 16"
}

func restoreSourceMajorFailure(source, restore string) string {
	return "preflight: the runner's pg_dump " + restore + " is older than source PostgreSQL " + source +
		" and cannot dump it"
}

func restoreTargetMajorFailure(target, restore string) string {
	return "preflight: the runner's pg_restore " + restore + " is older than target PostgreSQL " + target
}

// TestPreflightScriptFor_RestoreMajor pins the pg_restore gate on both paths,
// after the prelude and before the first path-specific probe.
func TestPreflightScriptFor_RestoreMajor(t *testing.T) {
	for _, all := range []bool{false, true} {
		m := passwordMigration()
		m.Spec.Clone.AllDatabases = all
		s := preflightScriptFor(m)
		mustPrecede(t, s, `echo "ok: connectivity target"`, restoreMajorOK)
		mustPrecede(t, s, restoreMajorOK, sourceExtensionsQuery)
		if all {
			mustPrecede(t, s, restoreMajorOK, "ok: all-databases source superuser")
		}
		m.Spec.Preflight = &v1beta1.PreflightOptions{RequireSameMajorVersion: true}
		mustPrecede(t, preflightScriptFor(m), "differs from target major", restoreMajorOK)
	}
}

// TestPreflightScript_RestoreMajor runs the pg_restore gate under the stubs:
// the runner's pg_restore is the stub next to psql unless PG_CONFIG names another.
func TestPreflightScript_RestoreMajor(t *testing.T) {
	run := followPreflightHarness(t)
	script := preflightScriptFor(passwordMigration())
	gate := func(t *testing.T, restore, target string, extra ...string) (string, int) {
		t.Helper()
		out, code, _ := run(t, script, "", append([]string{"PG_RESTORE_VERSION=" + restore, "TGT_MAJOR=" + target}, extra...)...)
		return out, code
	}
	// Extensions are enabled in this script: a failed gate stops before that probe.
	failsWith := func(t *testing.T, out string, code int, want string) {
		t.Helper()
		if code != 1 || !strings.Contains(out, "preflight failed:\n"+want) || strings.Contains(out, restoreMajorOK) ||
			strings.Contains(out, "selected extension") || strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("want a stop on %q, code=%d out:\n%s", want, code, out)
		}
	}
	for _, tc := range []struct{ name, restore, target, want string }{
		{"target 16 with pg_restore 18 fails", restoreVersion18, "16", restoreMajorFailure("16", "18")},
		{"target 15 fails", restoreVersion18, "15", restoreMajorFailure("15", "18")},
		{"pg_restore 17 into target 16 fails", "pg_restore (PostgreSQL) 17.10 (Debian 17.10-1.pgdg12+1)", "16",
			restoreMajorFailure("16", "17")},
		{"client older than target fails", restoreVersion16, "17", restoreTargetMajorFailure("17", "16")},
		{"an unreadable target fails closed", restoreVersion18, "",
			"preflight: cannot read the target major version for the pg_restore check"},
		// Without the digit filter, [ abc -lt 17 ] errors and the gate would pass open.
		{"a non-numeric target fails closed", restoreVersion18, "abc",
			"preflight: cannot read the target major version for the pg_restore check"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := gate(t, tc.restore, tc.target)
			failsWith(t, out, code, tc.want)
		})
	}
	t.Run("client older than source fails", func(t *testing.T) {
		out, code := gate(t, restoreVersion16, "16", "SRC_MAJOR=17")
		failsWith(t, out, code, restoreSourceMajorFailure("17", "16"))
	})
	t.Run("unreadable source fails closed", func(t *testing.T) {
		out, code := gate(t, restoreVersion16, "16", "SRC_MAJOR=")
		failsWith(t, out, code, "preflight: cannot read the source major version for the pg_dump check")
	})
	t.Run("non-numeric source fails closed", func(t *testing.T) {
		out, code := gate(t, restoreVersion16, "16", "SRC_MAJOR=unknown")
		failsWith(t, out, code, "preflight: cannot read the source major version for the pg_dump check")
	})
	t.Run("target newer than bundled client fails", func(t *testing.T) {
		out, code := gate(t, restoreVersion18, "19")
		failsWith(t, out, code, restoreTargetMajorFailure("19", "18"))
	})
	for _, tc := range []struct{ name, restore, target, ok string }{
		{"target 17 passes", restoreVersion18, "17", "18 support source major 16 and target major 17"},
		{"target 18 passes", restoreVersion18, "18", "18 support source major 16 and target major 18"},
		{"pg_restore 16 with target 16 passes", restoreVersion16, "16", "16 support source major 16 and target major 16"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := gate(t, tc.restore, tc.target)
			if code != 0 || !strings.Contains(out, restoreMajorOK+tc.ok) || !strings.Contains(out, preflightAllChecksPassed) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		})
	}
	t.Run("garbage version output fails closed", func(t *testing.T) {
		// Keep the target valid so only the pg_restore version parse can fail.
		for _, garbage := range []string{"garbage", "", "psql (PostgreSQL) 18.6", "pg_restore (PostgreSQL) devel",
			restoreVersion16 + "\n" + restoreVersion18} {
			out, code := gate(t, garbage, "17")
			failsWith(t, out, code, restoreMajorUnread)
		}
	})
	t.Run("PG_CONFIG picks the pg_restore pgcopydb runs", func(t *testing.T) {
		bin := t.TempDir()
		write := func(name, body string) {
			if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		write("pg_config", `[ "$1" = --bindir ] && echo `+bin)
		write("psql", "echo 'psql (PostgreSQL) 16.10'")
		write("pg_restore", "echo '"+restoreVersion16+"'")
		out, code := gate(t, restoreVersion18, "16", "PG_CONFIG="+filepath.Join(bin, "pg_config"))
		if code != 0 || !strings.Contains(out, restoreMajorOK+"16 support source major 16 and target major 16") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		// pgcopydb ignores a PG_CONFIG that names no file and takes the directory of the first psql.
		out, code = gate(t, restoreVersion18, "16", "PG_CONFIG="+filepath.Join(bin, "missing"))
		failsWith(t, out, code, restoreMajorFailure("16", "18"))
		if err := os.Remove(filepath.Join(bin, "pg_restore")); err != nil {
			t.Fatal(err)
		}
		out, code = gate(t, restoreVersion18, "17", "PG_CONFIG="+filepath.Join(bin, "pg_config"))
		failsWith(t, out, code, restoreMajorUnread)
	})
	t.Run("the all-databases path stops before its superuser probes", func(t *testing.T) {
		runAll := clonePreflightHarness(t)
		m := passwordMigration()
		m.Spec.Clone.AllDatabases = true
		out, code, _, _ := runAll(t, m, "PG_RESTORE_VERSION="+restoreVersion18, "TGT_MAJOR=16")
		if code != 1 || !strings.Contains(out, "preflight failed:\n"+restoreMajorFailure("16", "18")) ||
			strings.Contains(out, "all-databases source superuser") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		out, code, _, _ = runAll(t, m, "PG_RESTORE_VERSION="+restoreVersion18, "TGT_MAJOR=17")
		if code != 0 || !strings.Contains(out, restoreMajorOK+"18 support source major 16 and target major 17") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
}

func TestPreflightScriptFor_AllDatabases(t *testing.T) {
	m := passwordMigration()
	m.Spec.Clone.AllDatabases = true
	s := preflightScriptFor(m)
	for _, want := range []string{
		"ok: all-databases source superuser", "ok: all-databases target superuser",
		"pg_authid", "CREATE DATABASE, role restore and ALTER OWNER",
		"datname NOT IN ('template0', 'template1')", "existing target databases",
		sourceExtensionsQuery, `\connect -reuse-previous=on :dbconn`,
		"jsonb_agg(DISTINCT name)", "WHERE NOT (false OR available.default_version IS NOT NULL)",
	} {
		if !strings.Contains(s, want) {
			t.Fatalf("all-databases script missing %q", want)
		}
	}
	for _, absent := range []string{"has_database_privilege(current_user, current_database(), 'CREATE')", "has_schema_privilege", databaseOwnerProbe, walLevelProbe, replicationAttrProbe, replicaIdentityProbe, "remediated:", "@SOURCE@"} {
		if strings.Contains(s, absent) {
			t.Fatalf("all-databases script contains %q", absent)
		}
	}
	mustPrecede(t, s, "ok: connectivity target", "ok: all-databases source superuser")
	mustPrecede(t, s, "ok: all-databases target superuser", sourceExtensionsQuery)
	m.Spec.Clone.Skip = []v1beta1.SkipOption{skipExtensions}
	if strings.Contains(preflightScriptFor(m), sourceExtensionsQuery) {
		t.Fatal("skipped extensions still probed")
	}
}

func TestBuildPreflightJob_AllDatabasesOmitsRemediationCredentials(t *testing.T) {
	m := passwordMigration()
	m.Spec.Clone.AllDatabases = true
	want, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	m.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "unused-source-admin"}
	m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "unused-target-admin"}
	got, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("probe-only preflight must not mount, read or verify remediation credentials")
	}
}

func TestBuildJob_AllDatabasesAllowed(t *testing.T) {
	for _, all := range []bool{false, true} {
		m := passwordMigration()
		m.Spec.Clone.AllDatabases = all
		m.Spec.Clone.Roles = true
		m.Spec.Clone.DropIfExists = !all
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: !all}
		m.Spec.Verification = &v1beta1.VerificationOptions{Schema: true, Data: !all}
		if _, err := buildJob(m, "img", 1); err != nil {
			t.Fatalf("allDatabases=%t rejected compatible options: %v", all, err)
		}
	}
}

func TestPreflightScript_AllDatabasesSuperuserFailureStopsProbes(t *testing.T) {
	run := clonePreflightHarness(t)
	m := passwordMigration()
	m.Spec.Clone.AllDatabases = true
	out, code, _, _ := run(t, m,
		"PSQL_SOURCE_SUPER=0", "PSQL_TARGET_SUPER=0", "PSQL_FAIL_SUBSTR=pg_database")
	if code != 1 {
		t.Fatalf("superuser failure must exit 1, got %d: %s", code, out)
	}
	if !strings.Contains(out, "preflight failed:") {
		t.Fatalf("superuser failure must print the closing summary: %s", out)
	}
	for _, side := range []string{"source", "target"} {
		if !strings.Contains(out, "all-databases "+side+" requires a superuser") {
			t.Fatalf("missing %s superuser diagnosis: %s", side, out)
		}
	}
	// Downstream probes cannot fix missing superuser rights and can bury the diagnosis in the log tail.
	for _, absent := range []string{"source databases", "target databases", "extension", preflightAllChecksPassed} {
		if strings.Contains(out, absent) {
			t.Fatalf("continued past failed superuser probes (%q): %s", absent, out)
		}
	}
}

func TestPreflightScript_AllDatabasesListingFailureKeepsRootCause(t *testing.T) {
	run := clonePreflightHarness(t)
	databases := make([]string, 70)
	for i := range databases {
		databases[i] = fmt.Sprintf(`"db%02d"`, i)
	}
	for _, tc := range []struct {
		name, fault, diagnosis string
	}{
		{"target down after superuser", "PSQL_TARGET_DOWN_AFTER_SUPER=1", "listing existing target databases failed"},
		{"source listing failed", "PSQL_FAIL_SUBSTR=jsonb_agg(datname", "listing source databases failed or found no databases"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.AllDatabases = true
			out, code, _, _ := run(t, m, tc.fault,
				"PSQL_DATABASES=["+strings.Join(databases, ",")+"]",
				"PSQL_DATABASE_ROWS="+strings.Join(databases, "\n"))
			lines := strings.Split(strings.TrimSpace(out), "\n")
			tail := strings.Join(lines[max(0, len(lines)-preflightLogTail):], "\n")
			t.Logf("EXIT=%d\ntotal lines: %d\nroot cause in full log: %d\nroot cause in the %d-line tail: %d\n\"preflight failed:\" summary: %d",
				code, len(lines), strings.Count(out, tc.diagnosis), preflightLogTail,
				strings.Count(tail, tc.diagnosis), strings.Count(out, "preflight failed:"))
			if code != 1 || !strings.Contains(tail, tc.diagnosis) || !strings.Contains(tail, "preflight failed:") {
				t.Errorf("listing failure must exit 1 and retain its summary in the condition tail")
			}
			for _, absent := range []string{"extension", preflightAllChecksPassed} {
				if strings.Contains(out, absent) {
					t.Errorf("continued past failed database listing (%q)", absent)
				}
			}
		})
	}
}

func TestPreflightScript_AllDatabasesExtensionFailureNamesSide(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, tc := range []struct {
		name, fault, want, absent string
	}{
		{"source query", `PSQL_FAIL_DATABASE="extra"`, `source extension selection probe failed for database "extra"`, "validating selected extensions on target failed"},
		{"target validation", "PSQL_FAIL_SUBSTR=jsonb_typeof", `validating selected extensions on target failed for database "extra"`, extensionSourceFailure},
		{"target aggregation", "PSQL_FAIL_SUBSTR=jsonb_agg(DISTINCT name)", "target extension selection probe failed", extensionSourceFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.AllDatabases = true
			out, code, _, _ := run(t, m, tc.fault)
			t.Logf("EXIT=%d\n%s", code, out)
			if code != 1 || !strings.Contains(out, tc.want) || !strings.Contains(out, "preflight failed:") {
				t.Errorf("extension failure must exit 1 and summarize %q", tc.want)
			}
			for _, absent := range []string{tc.absent, extensionAvailableOK, preflightAllChecksPassed} {
				if strings.Contains(out, absent) {
					t.Errorf("extension failure reported %q", absent)
				}
			}
		})
	}
}

func TestPreflightScript_AllDatabases(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, tc := range []struct {
		name string
		env  []string
		want string
		ok   bool
	}{
		{"superusers", nil, "ok: all-databases target superuser", true},
		{"source not superuser", []string{"PSQL_SOURCE_SUPER=0"}, "all-databases source requires a superuser", false},
		{"target not superuser", []string{"PSQL_TARGET_SUPER=0"}, "all-databases target requires a superuser", false},
		{"probe failed", []string{"PSQL_FAIL_SUBSTR=rolsuper"}, "probing the all-databases source superuser requirement failed", false},
		{"list failed", []string{"PSQL_FAIL_SUBSTR=jsonb_agg(datname"}, "listing source databases failed", false},
		{"list empty", []string{"PSQL_DATABASES="}, "listing source databases failed", false},
		{"target list failed", []string{"PSQL_FAIL_SUBSTR=jsonb_array_elements_text(:'list'"}, "listing existing target databases failed", false},
		{"per-database failure", []string{"PSQL_FAIL_DATABASE=\"extra\""}, "source extension selection probe failed for database \"extra\"", false},
		{"extension missing in extra", []string{"PSQL_EXTRA_EXTENSION=1", "PSQL_UNAVAILABLE_CITEXT=1"}, "selected extensions unavailable on target: [\"citext\"]", false},
		{"extra extension available", []string{"PSQL_EXTRA_EXTENSION=1"}, extensionAvailableOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.AllDatabases = true
			out, code, _, applied := run(t, m, tc.env...)
			if (code == 0) != tc.ok || !strings.Contains(out, tc.want) {
				t.Fatalf("exit %d, want %q: %s", code, tc.want, out)
			}
			if applied != "" || strings.Contains(out, okCloneDB) || (!tc.ok && strings.Contains(out, preflightAllChecksPassed)) {
				t.Fatalf("unexpected success or remediation: %s", out)
			}
		})
	}
}

// TestBuildPreflightJob_SuperuserWiring pins that superuser credentials ride
// only in the preflight Job: env refs, PW volume, and the super prelude after
// the primary one.
func TestBuildPreflightJob_SuperuserWiring(t *testing.T) {
	m := superMigration()
	m.Spec.Source = v1beta1.PostgresConnection{SecretRef: &v1beta1.ConnectionSecret{Name: "conn-sec"}}
	m.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: "pf-src-admin"}
	job, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	for _, name := range []string{"PGM_SOURCE_SUPER_USER", "PGM_SOURCE_SUPER_HOST", "PGM_TARGET_SUPER_USER", "PGM_TARGET_SUPER_HOST"} {
		found := false
		for _, e := range c.Env {
			if e.Name == name {
				found = e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil
			}
		}
		if !found {
			t.Fatalf("preflight env missing secret ref %s", name)
		}
	}
	volumes := map[string]bool{}
	for _, v := range job.Spec.Template.Spec.Volumes {
		volumes[v.Name] = true
	}
	if !volumes["source-super-password"] || !volumes["target-super-password"] {
		t.Fatalf("super PW volumes missing, have %v", volumes)
	}
	// The super prelude derives its URI from the primary's, so it must run
	// after the primary secretRef snippet.
	mustPrecede(t, c.Command[2], "connection secret", "superuser secret")

	// The worker Job never carries the super credentials.
	worker, err := buildJob(m, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range worker.Spec.Template.Spec.Containers[0].Env {
		if strings.Contains(e.Name, "SUPER") {
			t.Fatalf("worker env leaked %s", e.Name)
		}
	}
}

const (
	restoreVersion16 = "pg_restore (PostgreSQL) 16.10"
	restoreVersion18 = "pg_restore (PostgreSQL) 18.6 (Debian 18.6-1.pgdg13+2)"
)

// writePgRestoreStub puts pg_restore next to a psql stub, where the preflight
// looks for it. PG_RESTORE_VERSION replaces its --version output.
func writePgRestoreStub(t *testing.T, dir string) {
	t.Helper()
	stub := "#!/bin/sh\n[ \"$1\" = --version ] || exit 2\nprintf '%s\\n' \"${PG_RESTORE_VERSION-" + restoreVersion16 + "}\"\n"
	if err := os.WriteFile(filepath.Join(dir, "pg_restore"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
}

// writePgcopydbStub answers `pgcopydb clone --help` as pgcopydb does, on stderr:
// PGCOPYDB_STUB_HELP is the help and PGCOPYDB_STUB_EXIT the exit status.
func writePgcopydbStub(t *testing.T, dir string) {
	t.Helper()
	stub := "#!/bin/sh\n[ \"$1\" = clone ] && [ \"$2\" = --help ] || exit 2\n" +
		"printf '%s\\n' \"${PGCOPYDB_STUB_HELP-}\" >&2\nexit \"${PGCOPYDB_STUB_EXIT:-0}\"\n"
	if err := os.WriteFile(filepath.Join(dir, "pgcopydb"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
}

// followPreflightHarness writes the stateful follow-battery psql stub and
// returns the runner TestPreflightScript_Remediation and
// TestPreflightScript_Connectivity share; splitting keeps gocyclo quiet.
func followPreflightHarness(t *testing.T) func(*testing.T, string, string, ...string) (string, int, string) {
	t.Helper()
	dir := t.TempDir()
	// Compose cases (format(...)) precede the apply cases: the script now
	// builds role-bearing statements server-side, and the stub emulates the
	// server's identifier escaping so the injection subtest is faithful.
	stub := `#!/bin/sh
uri="$1"; q="$6"; list=''
for a in "$@"; do
  case "$a" in -f) q=$(cat) ;; list=*) list=${a#list=} ;; esac
done
role="${ROLE_NAME:-app}"
qrole=$(printf '%s' "$role" | sed 's/"/""/g')
case "$uri" in *-super) printf '%s\n' "$q" >> "$STATE/super-queries" ;; esac
apply() {
  [ "${REMEDY_MODE:-}" = reject ] && exit 1
  case "$uri" in src-super|tgt-super) ;; *) exit 1 ;; esac
  printf '%s' "$q" > "$STATE/applied-$1"
  [ "${REMEDY_MODE:-}" = nostick ] || : > "$STATE/$1"
  exit 0
}
case "$q" in
  '\conninfo')
    # The PID query must share this session, and psql translates the label without LC_ALL=C.
    [ "$7" = -c ] && [ "$8" = 'select pg_backend_pid()' ] || exit 2
    label='Backend PID'; [ "${LC_ALL-}" = C ] || label='Backend-PID'
    case "$uri" in src*) key=${PSQL_KEY_PID_SOURCE-4711} ;; *) key=${PSQL_KEY_PID_TARGET-4711} ;; esac
    case "$key" in
      fail) echo 'psql: error: connection to server failed' >&2; exit 2 ;;
      none) printf 'Database|app\n4711\n' ;;
      nopid) printf 'Database|app\n%s|4711\n' "$label" ;;
      *) printf 'Database|app\n%s|%s\n4711\n' "$label" "$key" ;;
    esac ;;
  'show synchronous_commit') [ "${PSQL_SYNC_COMMIT-}" = fail ] && exit 2; echo "${PSQL_SYNC_COMMIT:-on}" ;;
  *"'TEMP'"*) [ "${PSQL_TEMP-}" = fail ] && exit 2; echo "${PSQL_TEMP:-1}" ;;
  *max_active_replication_origins*) [ "$uri" = tgt ] || exit 2; echo "${PSQL_FREE_ORIGINS-5}" ;;
  *pg_stat_replication*) [ "$uri" = src ] || exit 2; echo "${PSQL_FREE_WALSENDERS-5}" ;;
  *to_regclass*)
    [ "${PSQL_SOURCE_TABLES-}" = fail ] && exit 2
    printf '%s\n' "$list" | grep -vxF "${PSQL_SOURCE_TABLES:-public.a}" | awk 'NR>1{printf ", "}{printf "%s",$0}' ;;
  *wal_sender_timeout*)
    # A server applies options=-c from the URI to the session; emulate that.
    case "$uri" in *wal_sender_timeout%3D60s*) echo "60000|1min|${SRC_MAJOR-16}" ;;
    *) [ "${PSQL_WST-}" = fail ] && exit 2; echo "${PSQL_WST:-60000|1min}|${SRC_MAJOR-16}" ;; esac ;;
  *relrowsecurity*) printf '%s' "${PSQL_RLS_TABLES:-}" ;;
  *"relpersistence = 'u'"*) printf '%s' "${PSQL_UNLOGGED_TABLES:-}" ;;
  *server_version_num*) case "$uri" in src*) echo "${SRC_MAJOR-16}" ;; *) echo "${TGT_MAJOR-16}" ;; esac ;;
  *jsonb_typeof*) case "$list" in '[]'|'[ ]') echo 0 ;; '["citext"]') echo 1 ;; *) echo -1 ;; esac ;;
  *source_extension*) printf '%s' "${PSQL_EXTENSION_SOURCE-[]}" ;;
  *pg_available_extensions*) printf '%s' "${PSQL_EXTENSION_TARGET-[]}" ;;
  *installed.extowner*) printf '[]' ;;
  'select 1')
    n=$(cat "$STATE/conn-$uri" 2>/dev/null || echo 0)
    n=$((n+1)); printf '%s' "$n" > "$STATE/conn-$uri"
    case "${CONN_URI:-$uri}" in "$uri") ;; *) exit 0 ;; esac
    if [ "$n" -gt "${CONN_FAIL_N:-0}" ]; then
      [ -n "${CONN_WARN:-}" ] && echo "$CONN_WARN" >&2
      exit 0
    fi
    if [ -n "${CONN_ERR_LATE:-}" ] && [ "$n" -gt "${CONN_ERR_SWITCH:-0}" ]; then
      echo "$CONN_ERR_LATE" >&2
    elif [ -n "${CONN_ERR:-}" ]; then
      echo "$CONN_ERR" >&2
    fi
    exit 1 ;;
  *has_schema_privilege*) printf '%s' "${PSQL_SCHEMA_GRANTS:-}" ;;
  *has_database_privilege*) echo "${PSQL_DB_CREATE:-1}" ;;
  *datdba*) echo "${PSQL_DBPROPS:-1}" ;;
  *format*ALTER*) echo "ALTER ROLE \"$qrole\" REPLICATION" ;;
  *format*GRANT\ SET*) echo "GRANT SET ON PARAMETER session_replication_role TO \"$qrole\"" ;;
  *rolreplication*) if [ -f "$STATE/repl" ]; then echo 1; else echo 0; fi ;;
  *"ALTER ROLE"*) apply repl ;;
  *string_agg*) if [ -f "$STATE/origin" ]; then echo ""; else printf '%s' "GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_oid(text) TO \"app\"; GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_progress(text,boolean) TO \"app\";"; fi ;;
  *"GRANT EXECUTE"*) apply origin ;;
  *"GRANT SET ON PARAMETER"*) apply srr ;;
  *session_replication_role*) if [ -f "$STATE/srr" ]; then exit 0; else exit 1; fi ;;
  *rolsuper*) echo "${ROLSUPER:-1}" ;;
  *wal_level*) echo logical ;;
  *max_replication_slots*) echo "${PSQL_FREE_SLOTS-5}" ;;
  *relreplident*) printf '%s' "${PSQL_RI_OFFENDERS:-}" ;;
  *pg_namespace*) printf '%s' "${PSQL_SCHEMAS:-public}" ;;
  *current_user*) echo "$role" ;;
  *) echo 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	writePgRestoreStub(t, dir)
	writePgcopydbStub(t, dir)

	return func(t *testing.T, script, mode string, extra ...string) (string, int, string) {
		t.Helper()
		state := t.TempDir()
		cmd := exec.Command(shellPath, "-c", script)
		// The runner image exports no LC_ALL, so only the probe's own LC_ALL=C may reach psql.
		env := slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, "LC_ALL=") })
		cmd.Env = append(env,
			"PATH="+dir+":"+os.Getenv("PATH"),
			"PG_CONFIG=",
			"PGCOPYDB_SOURCE_PGURI=src",
			"PGCOPYDB_TARGET_PGURI=tgt",
			"PGM_SOURCE_SUPER_PGURI=src-super",
			"PGM_TARGET_SUPER_PGURI=tgt-super",
			"STATE="+state,
			"REMEDY_MODE="+mode,
			"PREFLIGHT_RETRY_SLEEP=0",
			`PREFLIGHT_EXTENSION_FILTERS={"include":[],"exclude":[]}`,
		)
		cmd.Env = append(cmd.Env, extra...)
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		switch {
		case err == nil:
			return string(out), 0, state
		case errors.As(err, &exitErr):
			return string(out), exitErr.ExitCode(), state
		default:
			t.Fatalf("running preflight script: %v\n%s", err, out)
			return "", 0, state
		}
	}
}

// TestPreflightScript_Remediation executes the generated script under /bin/sh
// with a stateful psql stub: checks fail until the corresponding grant is
// applied through the superuser URI, exactly like a live database would.
func TestPreflightScript_Remediation(t *testing.T) {
	run := followPreflightHarness(t)

	t.Run("super remediates all three and passes", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(superMigration()), "")
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{
			`remediated: ALTER ROLE "app" REPLICATION`,
			`remediated: GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_oid(text) TO "app";`,
			`remediated: GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_progress(text,boolean) TO "app";`,
			`remediated: GRANT SET ON PARAMETER session_replication_role TO "app"`,
			"ok: source replication attribute",
			"ok: target origin function grants",
			"ok: target session_replication_role",
			preflightAllChecksPassed,
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
		mustPrecede(t, out, "ok: connectivity source", "ok: superuser source connected")
		mustPrecede(t, out, "ok: superuser target verified", "ok: source wal_level logical")
	})
	t.Run("no super fails with hints", func(t *testing.T) {
		m := superMigration()
		m.Spec.Source.SuperuserSecretRef = nil
		m.Spec.Target.SuperuserSecretRef = nil
		out, code, _ := run(t, preflightScriptFor(m), "")
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if got := strings.Count(out, "hint: spec."); got != 3 {
			t.Fatalf("want 3 hint lines, got %d:\n%s", got, out)
		}
		if strings.Contains(out, "remediated:") {
			t.Fatalf("nothing may be remediated without super:\n%s", out)
		}
		// The failure summary re-prints the failures with the hints last, so
		// the log tail the condition carries always ends with the pointers.
		mustPrecede(t, out, "preflight failed:", "hint: spec.target.superuserSecretRef")
	})
	t.Run("failed apply fails by name", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(superMigration()), "reject")
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if !strings.Contains(out, "via superuserSecretRef failed") {
			t.Fatalf("missing apply-failure line:\n%s", out)
		}
	})
	t.Run("remediation that does not stick fails the re-check", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(superMigration()), "nostick")
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		for _, want := range []string{
			"still lacks the REPLICATION attribute after remediation",
			"after remediation, run on the target",
			"still cannot SET session_replication_role after remediation",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
	})
	t.Run("quote-bearing role name stays one identifier", func(t *testing.T) {
		out, code, state := run(t, preflightScriptFor(superMigration()), "",
			`ROLE_NAME=we"ird`)
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		// The server-composed statement escapes the quote; the apply must
		// receive it verbatim, one identifier, nothing smuggled behind it.
		want := `ALTER ROLE "we""ird" REPLICATION`
		if !strings.Contains(out, "remediated: "+want) {
			t.Fatalf("missing remediated statement %q:\n%s", want, out)
		}
		applied, err := os.ReadFile(filepath.Join(state, "applied-repl"))
		if err != nil {
			t.Fatal(err)
		}
		if string(applied) != want {
			t.Fatalf("applied %q, want %q", applied, want)
		}
		if !strings.Contains(out, `remediated: GRANT SET ON PARAMETER session_replication_role TO "we""ird"`) {
			t.Fatalf("missing composed GRANT SET:\n%s", out)
		}
	})
	t.Run("not a superuser downgrades to a warning", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(superMigration()), "", "ROLSUPER=0")
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if !strings.Contains(out, "warn: source superuserSecretRef user lacks rolsuper; attempting remediation anyway") {
			t.Fatalf("missing rolsuper warning:\n%s", out)
		}
		if strings.Contains(out, "ok: superuser source verified") {
			t.Fatalf("verified line must vanish when rolsuper is false:\n%s", out)
		}
	})
	t.Run("failure footer keeps grant notes inside the tail window", func(t *testing.T) {
		footerOrderCheck(t, run)
	})
}

// TestPreflightScript_Connectivity drives the connect_retry ladder under
// /bin/sh: transient misses walk the six-probe ladder, and a permanent class
// (auth failure, unknown role or database) ends it once a second probe in a
// row reports it.
func TestPreflightScript_Connectivity(t *testing.T) {
	run := followPreflightHarness(t)

	t.Run("connectivity retries then succeeds", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "", "CONN_FAIL_N=2")
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{
			"retry: source connectivity attempt 1 failed",
			"retry: source connectivity attempt 2 failed",
			"ok: connectivity source",
			"ok: connectivity target",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
	})
	t.Run("a silent failure exhausts six attempts and fails cleanly by name", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "", "CONN_FAIL_N=99")
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		// A probe killed by a signal writes nothing: no class to judge, and
		// no line for the verdict's colon to introduce either.
		if !strings.Contains(out, "preflight: cannot connect to the source database\n") {
			t.Fatalf("the verdict must not trail a colon it has no line for:\n%s", out)
		}
		if got := strings.Count(out, "retry: source connectivity attempt"); got != 5 {
			t.Fatalf("want 5 retry lines before the sixth probe fails, got %d:\n%s", got, out)
		}
	})
	for _, tc := range []struct{ name, line string }{
		{"auth failure", `psql: error: FATAL:  password authentication failed for user "app"`},
		{"unknown role", `psql: error: FATAL:  role "app" does not exist`},
		{"unknown database", `psql: error: FATAL:  database "shop" does not exist`},
	} {
		t.Run(tc.name+" twice ends the ladder and names the server line", func(t *testing.T) {
			out, code, _ := run(t, preflightScriptFor(passwordMigration()), "",
				"CONN_FAIL_N=99", "CONN_ERR="+tc.line)
			if code != 1 {
				t.Fatalf("code=%d, want 1; out:\n%s", code, out)
			}
			if !strings.Contains(out, "preflight: cannot connect to the source database: "+tc.line) {
				t.Fatalf("missing named failure with the server line:\n%s", out)
			}
			if got := strings.Count(out, "retry: source connectivity attempt"); got != 1 {
				t.Fatalf("want the verdict on the second permanent probe, got %d retries:\n%s", got, out)
			}
		})
	}
	t.Run("the target side ends the ladder on its own permanent pair", func(t *testing.T) {
		const line = `psql: error: FATAL:  role "app" does not exist`
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "",
			"CONN_URI=tgt", "CONN_FAIL_N=99", "CONN_ERR="+line)
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if !strings.Contains(out, "ok: connectivity source") {
			t.Fatalf("the source probe must pass before the target one runs:\n%s", out)
		}
		if !strings.Contains(out, "preflight: cannot connect to the target database: "+line) {
			t.Fatalf("missing named target failure with the server line:\n%s", out)
		}
		if got := strings.Count(out, "retry: target connectivity attempt"); got != 1 {
			t.Fatalf("want the verdict on the second permanent probe, got %d retries:\n%s", got, out)
		}
	})
	t.Run("a lone auth failure is a blip, not a verdict", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "",
			"CONN_FAIL_N=1", `CONN_ERR=FATAL:  password authentication failed for user "app"`)
		if code != 0 {
			t.Fatalf("code=%d, want 0; out:\n%s", code, out)
		}
		if !strings.Contains(out, "ok: connectivity source") {
			t.Fatalf("a pooler's single auth failure must not fail the preflight:\n%s", out)
		}
	})
	t.Run("an auth failure among transients keeps the full ladder", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "",
			"CONN_FAIL_N=99",
			`CONN_ERR=FATAL:  password authentication failed for user "app"`,
			"CONN_ERR_SWITCH=1",
			`CONN_ERR_LATE=connection to server at "src" failed: Connection refused`)
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if got := strings.Count(out, "retry: source connectivity attempt"); got != 5 {
			t.Fatalf("a transient must reset the run, got %d retries:\n%s", got, out)
		}
		if !strings.Contains(out, "Connection refused") {
			t.Fatalf("the verdict must carry the error the last probe saw:\n%s", out)
		}
	})
	t.Run("transients then an auth pair end the ladder", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "",
			"CONN_FAIL_N=99",
			`CONN_ERR=connection to server at "src" failed: Connection refused`,
			"CONN_ERR_SWITCH=2",
			`CONN_ERR_LATE=FATAL:  password authentication failed for user "app"`)
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if got := strings.Count(out, "retry: source connectivity attempt"); got != 3 {
			t.Fatalf("want 3 retry lines before the auth verdict, got %d:\n%s", got, out)
		}
		if !strings.Contains(out, "password authentication failed") {
			t.Fatalf("missing auth failure line:\n%s", out)
		}
	})
	t.Run("a successful probe still passes libpq warnings through", func(t *testing.T) {
		const warn = "psql: warning: password file has group or world access"
		out, code, _ := run(t, preflightScriptFor(passwordMigration()), "", "CONN_WARN="+warn)
		if code != 0 {
			t.Fatalf("code=%d, want 0; out:\n%s", code, out)
		}
		// The preflight log is the audit trail; a connect that succeeds with
		// a warning must not lose it.
		if !strings.Contains(out, warn) {
			t.Fatalf("the warning from a successful connect never reached the log:\n%s", out)
		}
	})
}

const (
	poolerSourceCall = `pooler_check source "$PGCOPYDB_SOURCE_PGURI"`
	poolerTargetCall = `pooler_check target "$PGCOPYDB_TARGET_PGURI"`
	pooledKeyPID     = "8403139"
)

func poolerOK(side conn.Side) string {
	return "ok: no PgBouncer in the " + string(side) + " connection"
}

// poolerNote is the verdict for a side whose key PID differs from the stub's
// pg_backend_pid() answer, 4711.
func poolerNote(side conn.Side, key string) string {
	return "preflight: the " + string(side) + " connection goes through a connection pooler such as PgBouncer" +
		" (the server's backend PID is 4711, the connection reported " + key + "); connect directly to PostgreSQL"
}

func poolerUnknown(side conn.Side, why string) string {
	return "preflight: cannot tell whether the " + string(side) + " connection goes through a connection pooler such as PgBouncer: " + why
}

// TestPreflightScript_Pooler drives the pooler check under the follow stub: a key
// PID other than pg_backend_pid() fails its side by name, a probe that cannot tell
// fails closed, and either way the checks through the extension block still report.
func TestPreflightScript_Pooler(t *testing.T) {
	run := followPreflightHarness(t)
	script := preflightScriptFor(passwordMigration())

	t.Run("a direct connection passes on both sides", func(t *testing.T) {
		out, code, _ := run(t, script, "")
		if code != 0 || !strings.Contains(out, poolerOK(conn.Source)) || !strings.Contains(out, poolerOK(conn.Target)) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	for _, tc := range []struct {
		name, env   string
		side, other conn.Side
		want        string
	}{
		{"a pooled source fails by name", "PSQL_KEY_PID_SOURCE=" + pooledKeyPID, conn.Source, conn.Target,
			poolerNote(conn.Source, pooledKeyPID)},
		{"a pooled target fails by name", "PSQL_KEY_PID_TARGET=" + pooledKeyPID, conn.Target, conn.Source,
			poolerNote(conn.Target, pooledKeyPID)},
		{"a negative key PID reads as pooled", "PSQL_KEY_PID_TARGET=-1087345872", conn.Target, conn.Source,
			poolerNote(conn.Target, "-1087345872")},
		{"a missing Backend PID fails closed", "PSQL_KEY_PID_SOURCE=none", conn.Source, conn.Target,
			poolerUnknown(conn.Source, `psql printed no Backend PID in \conninfo; the runner image needs psql 18 or later`)},
		{"a non-integer Backend PID fails closed", "PSQL_KEY_PID_TARGET=12a", conn.Target, conn.Source,
			poolerUnknown(conn.Target, `psql printed no Backend PID in \conninfo; the runner image needs psql 18 or later`)},
		{"a failed probe connection fails closed", "PSQL_KEY_PID_TARGET=fail", conn.Target, conn.Source,
			poolerUnknown(conn.Target, "the probe connection failed")},
		{"a missing pg_backend_pid() fails closed", "PSQL_KEY_PID_SOURCE=nopid", conn.Source, conn.Target,
			poolerUnknown(conn.Source, "select pg_backend_pid() returned no PID")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code, _ := run(t, script, "", tc.env)
			if code != 1 || !strings.Contains(out, tc.want) {
				t.Fatalf("code=%d, want 1 and %q:\n%s", code, tc.want, out)
			}
			if strings.Contains(out, poolerOK(tc.side)) || !strings.Contains(out, poolerOK(tc.other)) {
				t.Fatalf("only the %s side may lose its ok line:\n%s", tc.side, out)
			}
			// A fail-closed branch that falls through would add a second verdict for the side.
			if n := strings.Count(out, "pooler such as PgBouncer"); n != 1 {
				t.Fatalf("want one pooler verdict, got %d:\n%s", n, out)
			}
			// The extension block is the first to stop on an earlier note.
			if !strings.Contains(out, extensionAvailableOK) {
				t.Fatalf("the pooler note must not stop the checks through the extension block:\n%s", out)
			}
		})
	}
	t.Run("a pooled target still reaches the SHOW check", func(t *testing.T) {
		out, code, _ := run(t, preflightScriptFor(syncCommitMigration(false)), "",
			"PSQL_KEY_PID_TARGET="+pooledKeyPID, "PSQL_SYNC_COMMIT=on")
		if code != 1 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		mustPrecede(t, out, poolerNote(conn.Target, pooledKeyPID), syncCommitNote("on"))
	})
	t.Run("every path runs it after connectivity and before the SHOW check", func(t *testing.T) {
		for _, all := range []bool{false, true} {
			s := preflightScriptFor(syncCommitMigration(all))
			mustPrecede(t, s, connectedTarget, poolerSourceCall)
			mustPrecede(t, s, poolerSourceCall, poolerTargetCall)
			mustPrecede(t, s, poolerTargetCall, showSyncCommit)
		}
	})
}

// footerOrderCheck drives a follow preflight with a long replica-identity
// audit plus a missing clone grant and proves the footer's tail-survival
// order: audit notes first, GRANT notes and hints last, all inside the
// preflightLogTail window the condition message carries.
func footerOrderCheck(t *testing.T, run func(*testing.T, string, string, ...string) (string, int, string)) {
	t.Helper()
	m := superMigration()
	m.Spec.Source.SuperuserSecretRef = nil
	m.Spec.Target.SuperuserSecretRef = nil
	offenders := make([]string, 0, 70)
	for i := range 70 {
		offenders = append(offenders, fmt.Sprintf("public.t%d", i))
	}
	out, code, _ := run(t, preflightScriptFor(m), "",
		"PSQL_RI_OFFENDERS="+strings.Join(offenders, "\n"),
		`PSQL_SCHEMA_GRANTS=GRANT CREATE ON SCHEMA public TO "app"`)
	if code != 1 {
		t.Fatalf("code=%d out:\n%s", code, out)
	}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) > preflightLogTail {
		lines = lines[len(lines)-preflightLogTail:]
	}
	tail := strings.Join(lines, "\n")
	for _, want := range []string{"GRANT CREATE ON SCHEMA public", "hint: spec.target.superuserSecretRef"} {
		if !strings.Contains(tail, want) {
			t.Fatalf("fix line %q scrolled out of the %d-line tail:\n%s", want, preflightLogTail, tail)
		}
	}
	summary := out[strings.LastIndex(out, "preflight failed:"):]
	if strings.Index(summary, "replica identity") > strings.Index(summary, "GRANT CREATE ON SCHEMA public") {
		t.Fatal("the audit notes must print before the grant notes in the summary")
	}
}

// TestEmitPreflightOutcome pins the log contract: ok/remediated prefixes
// become the event trail, everything else is ignored. Statements ride in ONE
// PreflightRemediated event per tier, under distinct actions: the events
// recorder correlates by reason and action and collapses same-key events
// into a counter that keeps only the first message, which is exactly how the
// rc.1 gate lost the grant audit trail.
func TestEmitPreflightOutcome(t *testing.T) {
	// Statement shapes as the server really composes them: %I leaves the
	// unremarkable role name unquoted and regprocedure drops pg_catalog.
	cloneStmts := []string{
		`GRANT CREATE ON DATABASE app TO limited`,
		`GRANT CREATE ON SCHEMA public TO limited`,
	}
	followStmts := []string{
		`ALTER ROLE "app" REPLICATION`,
		`GRANT EXECUTE ON FUNCTION pg_replication_origin_oid(text) TO app;`,
		`GRANT EXECUTE ON FUNCTION pg_replication_origin_progress(text,boolean) TO app;`,
		`GRANT SET ON PARAMETER session_replication_role TO "app"`,
	}
	log := "ok: connectivity source\nok: connectivity target\n" +
		"remediated-clone: " + strings.Join(cloneStmts, "\nremediated-clone: ") + "\n" +
		"remediated: " + strings.Join(followStmts, "\nremediated: ") + "\n" +
		"ok: clone rights database\nok: clone rights schemas\n" +
		"ok: source replication attribute\n" +
		"preflight: warning: acknowledged table public.a has no usable replica identity\n" +
		"preflight: all checks passed\n"
	r := &MigrationReconciler{
		Recorder: events.NewFakeRecorder(20),
		Logs:     &fakeLogs{out: log},
	}
	r.emitPreflightOutcome(context.Background(), passwordMigration())
	rec := r.Recorder.(*events.FakeRecorder)
	var got []string
	for done := false; !done; {
		select {
		case e := <-rec.Events:
			got = append(got, e)
		default:
			done = true
		}
	}
	if len(got) != 3 {
		t.Fatalf("want 3 events (clone bundle, follow bundle, summary), got %v", got)
	}
	for _, s := range cloneStmts {
		if !strings.Contains(got[0], s) {
			t.Fatalf("clone bundle lost statement %q: %s", s, got[0])
		}
	}
	if strings.Contains(got[0], "ALTER ROLE") {
		t.Fatalf("clone bundle must not carry follow statements: %s", got[0])
	}
	for _, s := range followStmts {
		if !strings.Contains(got[1], s) {
			t.Fatalf("follow bundle lost statement %q: %s", s, got[1])
		}
	}
	if strings.Contains(got[1], "GRANT CREATE ON") {
		t.Fatalf("follow bundle must not carry clone statements: %s", got[1])
	}
	for _, e := range got[:2] {
		if !strings.Contains(e, "PreflightRemediated") {
			t.Fatalf("remediation bundle event wrong: %s", e)
		}
	}
	if !strings.Contains(got[2], "PreflightPassed") || !strings.Contains(got[2], "5 checks passed, 6 grants applied") {
		t.Fatalf("summary event wrong: %s", got[2])
	}
}

// TestEmitPreflightOutcome_LongAudit: remediated lines printed before a long
// replica-identity audit must still surface as events, which requires the
// parse to read effectively the whole log, not a short tail.
func TestEmitPreflightOutcome_LongAudit(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`remediated: ALTER ROLE "app" REPLICATION` + "\n")
	sb.WriteString(`remediated: GRANT EXECUTE ON FUNCTION pg_replication_origin_oid(text) TO app;` + "\n")
	sb.WriteString("ok: source replication attribute\n")
	for i := range 200 {
		fmt.Fprintf(&sb, "preflight: warning: acknowledged table public.t%d has no usable replica identity\n", i)
	}
	sb.WriteString("preflight: all checks passed\n")
	logs := &fakeLogs{out: sb.String()}
	r := &MigrationReconciler{Recorder: events.NewFakeRecorder(20), Logs: logs}
	r.emitPreflightOutcome(context.Background(), passwordMigration())
	if logs.gotLines < 10000 {
		t.Fatalf("success-path parse asked for %d lines, want the whole log (>= 10000)", logs.gotLines)
	}
	rec := r.Recorder.(*events.FakeRecorder)
	var got []string
	for {
		select {
		case e := <-rec.Events:
			got = append(got, e)
		default:
			if len(got) != 2 || !strings.Contains(got[0], "PreflightRemediated") ||
				!strings.Contains(got[0], "GRANT EXECUTE ON FUNCTION") {
				t.Fatalf("remediation bundle lost under the audit: %v", got)
			}
			return
		}
	}
}

// TestReconcileSuspended_PreflightErrors covers the two error legs of the
// gate-stage preflight deletion; envtest cannot inject either failure.
func TestReconcileSuspended_PreflightErrors(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, batchv1.AddToScheme, corev1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	m := passwordMigration()
	pf := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: preflightJobName(m), Namespace: m.Namespace}}
	boom := errors.New("boom")

	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(m, pf).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return boom
			},
		}).Build()
	r := &MigrationReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	if _, err := r.reconcileSuspended(context.Background(), m, m.DeepCopy()); !errors.Is(err, boom) {
		t.Fatalf("a preflight Delete failure must propagate, got %v", err)
	}

	c = clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(m).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Name == preflightJobName(m) {
					return boom
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()
	r = &MigrationReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
	if _, err := r.reconcileSuspended(context.Background(), m, m.DeepCopy()); !errors.Is(err, boom) {
		t.Fatalf("a non-NotFound preflight Get failure must propagate, got %v", err)
	}
}

// TestBuilders_InvalidConnection: cleanup and compare route through
// jobSkeleton too, so a connection the materializer rejects must surface as
// their error instead of a half-built Job.
func TestBuilders_InvalidConnection(t *testing.T) {
	m := passwordMigration()
	m.Spec.Source = v1beta1.PostgresConnection{Username: "u"}
	if _, err := buildCleanupJob(m, testRunnerImage); err == nil {
		t.Fatal("cleanup builder must reject an invalid connection")
	}
	if _, err := buildCompareJob(m, testRunnerImage, compareSchema); err == nil {
		t.Fatal("compare builder must reject an invalid connection")
	}
	if _, err := buildPreflightJob(m, testRunnerImage); err == nil {
		t.Fatal("preflight builder must reject an invalid connection")
	}
}

func TestPreflightExtensionFilters(t *testing.T) {
	const unusual = "quote'\"; $(touch /not-executed)\nname"
	m := passwordMigration()
	m.Spec.Clone.Filters = &v1beta1.Filters{
		IncludeOnlyExtensions: []string{extensionFixtureName, unusual}, ExcludeExtensions: []string{extensionBuiltin},
		IncludeOnlyTables: []string{"audit.events"}, ExcludeSchemas: []string{"public"},
	}
	job, err := buildPreflightJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	c := job.Spec.Template.Spec.Containers[0]
	var filters map[string][]string
	if err := json.Unmarshal([]byte(envValue(c.Env, extensionFiltersEnv)), &filters); err != nil {
		t.Fatal(err)
	}
	if len(filters) != 2 || strings.Join(filters["include"], "|") != "citext|"+unusual ||
		strings.Join(filters["exclude"], "|") != extensionBuiltin {
		t.Fatalf("extension filters mixed with relation filters: %#v", filters)
	}
	if strings.Contains(c.Args[1], unusual) {
		t.Fatal("extension name entered executable script text")
	}
	for _, skip := range []v1beta1.SkipOption{skipExtensions, "extensionComments"} {
		m.Spec.Clone.Skip = []v1beta1.SkipOption{skip}
		script := preflightScriptFor(m)
		if strings.Contains(script, sourceExtensionsQuery) != (skip != skipExtensions) {
			t.Fatalf("wrong extension probe for skip %s", skip)
		}
	}
	script := preflightScriptFor(superMigration())
	mustPrecede(t, script, "ok: connectivity target", sourceExtensionsQuery)
	mustPrecede(t, script, "ok: superuser target verified", sourceExtensionsQuery)
	mustPrecede(t, script, sourceExtensionsQuery, okCloneDB)
}

func TestPreflightExtensionsFailClosed(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, skip := range []v1beta1.SkipOption{skipExtensions, "extensionComments"} {
		t.Run("skip "+string(skip), func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.Skip = []v1beta1.SkipOption{skip}
			out, code, _, _ := run(t, m, "PSQL_FAIL_SUBSTR=source_extension")
			if (code == 0) != (skip == skipExtensions) {
				t.Fatalf("skip %s: exit %d: %s", skip, code, out)
			}
		})
	}
	for _, tc := range []struct {
		name string
		env  []string
		want string
	}{
		{"available", []string{`PSQL_EXTENSION_SOURCE=["citext"]`}, extensionAvailableOK},
		{"empty selection", nil, extensionAvailableOK},
		{"whitespace empty", []string{"PSQL_EXTENSION_TARGET=[ ]"}, extensionAvailableOK},
		{"unavailable", []string{`PSQL_EXTENSION_TARGET=["citext"]`}, "selected extensions unavailable on target"},
		{"source failure", []string{"PSQL_FAIL_SUBSTR=source_extension"}, extensionSourceFailure},
		{"target failure", []string{"PSQL_FAIL_SUBSTR=pg_available_extensions"}, extensionTargetFailure},
		{"validation failure", []string{"PSQL_FAIL_SUBSTR=jsonb_typeof"}, extensionSourceFailure},
		{"source missing", []string{"PSQL_EXTENSION_SOURCE="}, extensionSourceFailure},
		{"target missing", []string{"PSQL_EXTENSION_TARGET="}, extensionTargetFailure},
		{"source malformed", []string{"PSQL_EXTENSION_SOURCE=["}, extensionSourceFailure},
		{"target malformed", []string{"PSQL_EXTENSION_TARGET=["}, extensionTargetFailure},
		{"source object", []string{"PSQL_EXTENSION_SOURCE={}"}, extensionSourceFailure},
		{"target object", []string{"PSQL_EXTENSION_TARGET={}"}, extensionTargetFailure},
		{"source number", []string{"PSQL_EXTENSION_SOURCE=[1]"}, extensionSourceFailure},
		{"target null", []string{"PSQL_EXTENSION_TARGET=[null]"}, extensionTargetFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code, _, applied := run(t, passwordMigration(), tc.env...)
			wantSuccess := strings.HasPrefix(tc.want, "ok:")
			if (code == 0) != wantSuccess || !strings.Contains(out, tc.want) {
				t.Fatalf("exit %d, want %q: %s", code, tc.want, out)
			}
			if !wantSuccess && (strings.Contains(out, okCloneDB) || applied != "") {
				t.Fatal("extension failure reached grant checks or remediation")
			}
		})
	}
}

func TestPreflightExtensionOwnershipTrigger(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, drop := range []bool{false, true} {
		for _, noComments := range []bool{false, true} {
			for _, skipComments := range []bool{false, true} {
				for _, skip := range []bool{false, true} {
					name := fmt.Sprintf("drop=%t/noComments=%t/skipComments=%t/skipExtensions=%t", drop, noComments, skipComments, skip)
					t.Run(name, func(t *testing.T) {
						m := passwordMigration()
						m.Spec.Clone.DropIfExists = drop
						m.Spec.Clone.NoComments = noComments
						if skipComments {
							m.Spec.Clone.Skip = append(m.Spec.Clone.Skip, "extensionComments")
						}
						if skip {
							m.Spec.Clone.Skip = append(m.Spec.Clone.Skip, skipExtensions)
						}
						wantGate := !skip && (drop || (!noComments && !skipComments))
						wantCode := 0
						if wantGate {
							wantCode = 1
						}
						out, code, _, _ := run(t, m, "PSQL_EXTENSION_SOURCE="+extensionCitextNames,
							"PSQL_EXTENSION_OWNERSHIP="+extensionOwnershipDetail)
						t.Logf("EXIT=%d ownershipGate=%t\n%s", code, wantGate, out)
						if code != wantCode || strings.Contains(out, extensionAvailableOK) == skip {
							t.Fatalf("ownership or availability gate disagrees with spec")
						}
						if !wantGate {
							// Pair each bypass with the affected default, so an absent gate cannot pass.
							_, control, _, _ := run(t, passwordMigration(), "PSQL_EXTENSION_SOURCE="+extensionCitextNames,
								"PSQL_EXTENSION_OWNERSHIP="+extensionOwnershipDetail)
							t.Logf("default control EXIT=%d", control)
							if control != 1 {
								t.Fatal("default clone did not reject administrator-owned extension")
							}
						}
					})
				}
			}
		}
	}
}

func TestPreflightExtensionOwnershipVerdicts(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, tc := range []struct {
		name, fault, want string
		drop              bool
	}{
		{"comment failure", "PSQL_EXTENSION_OWNERSHIP=" + extensionOwnershipDetail, "clone.skip: [extensionComments]", false},
		{"drop failure", "PSQL_EXTENSION_OWNERSHIP=" + extensionOwnershipDetail, "clone.skip: [extensions]", true},
		{"inherited owner privileges", "PSQL_EXTENSION_MEMBER=1", extensionOwnershipOK, false},
		{"query failure", "PSQL_FAIL_SUBSTR=installed.extowner", extensionOwnershipFailed, false},
		{"missing verdict", "PSQL_EXTENSION_OWNERSHIP=", extensionOwnershipFailed, false},
		{"malformed verdict", "PSQL_EXTENSION_OWNERSHIP=[", extensionOwnershipFailed, false},
		{"source query failure", "PSQL_FAIL_SUBSTR=source_extension.oid", "source extension ownership selection probe failed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.DropIfExists = tc.drop
			out, code, _, applied := run(t, m, "PSQL_EXTENSION_SOURCE="+extensionCitextNames, tc.fault)
			t.Logf("EXIT=%d\n%s", code, out)
			if (code == 0) != (tc.want == extensionOwnershipOK) || !strings.Contains(out, tc.want) || applied != "" {
				t.Fatalf("wrong ownership verdict, want %q without remediation", tc.want)
			}
			if code == 0 {
				return
			}
			_, footer, found := strings.Cut(out, "preflight failed:\n")
			lines := strings.Split(strings.TrimSpace(out), "\n")
			tail := strings.Join(lines[max(0, len(lines)-preflightLogTail):], "\n")
			if !found || !strings.Contains(footer, tc.want) || !strings.Contains(tail, tc.want) {
				t.Fatal("ownership failure lost its footer or condition-tail diagnosis")
			}
			if strings.Contains(out, extensionOwnershipOK) || strings.Contains(out, okCloneDB) {
				t.Fatal("failed ownership probe reported success or reached grant checks")
			}
			if strings.Contains(tc.fault, extensionOwnershipDetail) && !strings.Contains(footer, extensionOwnershipDetail) {
				t.Fatal("footer lost extension, owner, or migration role")
			}
		})
	}
}

func TestPreflightExtensionOwnershipSelection(t *testing.T) {
	run := clonePreflightHarness(t)
	for _, tc := range []struct {
		name    string
		filters *v1beta1.Filters
		want    string
	}{
		{"exclude selected extension", &v1beta1.Filters{ExcludeExtensions: []string{extensionFixtureName}}, "[]"},
		{"include only another extension", &v1beta1.Filters{IncludeOnlyExtensions: []string{"hstore"}}, "[]"},
		{"built-in absent from restore selection", nil, extensionCitextNames},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.Filters = tc.filters
			listPath := filepath.Join(t.TempDir(), "extensions")
			out, code, _, _ := run(t, m, "PSQL_EXTENSION_SOURCE="+extensionCitextNames,
				"PSQL_EXTENSION_LIST_OUT="+listPath)
			list, err := os.ReadFile(listPath)
			t.Logf("EXIT=%d ownership selection=%s\n%s", code, list, out)
			if err != nil || string(list) != tc.want || code != 0 || !strings.Contains(out, extensionOwnershipOK) {
				t.Fatalf("ownership selection = %q, want %q (read: %v)", list, tc.want, err)
			}
		})
	}
}

func TestPreflightExtensionOwnershipQueries(t *testing.T) {
	uri := os.Getenv("PGCOPYDB_TEST_PGURI")
	if uri == "" {
		t.Fatal("set PGCOPYDB_TEST_PGURI to a disposable PostgreSQL instance for extension ownership SQL regressions")
	}
	const (
		sourceMarker = "SOURCE"
		targetMarker = "TARGET"
		otherRole    = "SET ROLE extension_other_test;"
	)
	for _, tc := range []struct {
		name, marker, setup, input, want string
	}{
		{"source built-in omitted", sourceMarker, "", `{"include":[],"exclude":[]}`, `["citext", "hstore"]`},
		{"source exclusion", sourceMarker, "", `{"include":["citext","hstore"],"exclude":["citext"]}`, `["hstore"]`},
		{"source inclusion", sourceMarker, "", `{"include":["citext"],"exclude":[]}`, extensionCitextNames},
		{"target nonmember", targetMarker, otherRole, extensionCitextNames,
			`["extension citext (owner extension_owner_test, migration role extension_other_test)"]`},
		{"target owner", targetMarker, "SET ROLE extension_owner_test;", extensionCitextNames, "[]"},
		{"target inherited member", targetMarker, "SET ROLE extension_member_test;", extensionCitextNames, "[]"},
		{"target noninherited member", targetMarker, "SET ROLE extension_noinherit_test;", extensionCitextNames,
			`["extension citext (owner extension_owner_test, migration role extension_noinherit_test)"]`},
		{"target superuser", targetMarker, "", extensionCitextNames, "[]"},
		{"target not selected", targetMarker, otherRole, "[]", "[]"},
		{"target not installed", targetMarker, otherRole, `["hstore"]`, "[]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := preflightScriptFor(passwordMigration())
			marker := "<<'PF_EXTENSION_" + tc.marker + "'\n"
			start := strings.LastIndex(script, marker)
			if start < 0 {
				t.Fatal("shipped extension query missing")
			}
			query, _, found := strings.Cut(script[start+len(marker):], "\nPF_EXTENSION_"+tc.marker)
			if !found || (!strings.Contains(query, "extowner") && !strings.Contains(query, "source_extension.oid")) {
				t.Fatal("shipped ownership query missing")
			}
			catalog := `(SELECT 13559::oid AS oid, 'plpgsql'::name AS extname
UNION ALL SELECT 16384, 'citext' UNION ALL SELECT 20000, 'hstore')`
			setup := ""
			if tc.marker == targetMarker {
				catalog = `(SELECT extname::name, oid AS extowner FROM pg_roles
CROSS JOIN (VALUES ('citext'), ('plpgsql')) AS extensions(extname) WHERE rolname = 'extension_owner_test')`
				setup = `CREATE ROLE extension_owner_test;
CREATE ROLE extension_other_test;
CREATE ROLE extension_member_test INHERIT;
CREATE ROLE extension_noinherit_test NOINHERIT;
GRANT extension_owner_test TO extension_member_test, extension_noinherit_test;
`
			}
			query = strings.ReplaceAll(query, "pg_catalog.pg_extension", catalog)
			cmd := exec.Command("psql", uri, "-XAtq", "-v", "ON_ERROR_STOP=1", "-v", "list="+tc.input, "-f", "-")
			cmd.Stdin = strings.NewReader("BEGIN;\n" + setup + tc.setup + "\n" + query + "\nRESET ROLE; ROLLBACK;")
			output, err := cmd.CombinedOutput()
			t.Logf("query result: %s", output)
			if err != nil || strings.TrimSpace(string(output)) != tc.want {
				t.Fatalf("ownership query: %v, got %q, want %q", err, output, tc.want)
			}
		})
	}
}

func TestPreflightExtensionQueries(t *testing.T) {
	uri := os.Getenv("PGCOPYDB_TEST_PGURI")
	if uri == "" {
		t.Skip("CI supplies PGCOPYDB_TEST_PGURI for extension catalog regressions")
	}
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Fatal("PGCOPYDB_TEST_PGURI is set but psql is missing")
	}
	probe := func(query, input string) string {
		t.Helper()
		cmd := exec.Command(psql, uri, "-XAtq", "-v", "ON_ERROR_STOP=1", "-v", "list="+input, "-f", "-")
		cmd.Stdin = strings.NewReader(query)
		output, err := cmd.Output()
		if err != nil {
			t.Fatalf("extension SQL probe failed: %v", err)
		}
		return strings.TrimSpace(string(output))
	}
	for _, tc := range []struct{ input, want string }{
		{`{"include":["plpgsql"],"exclude":[]}`, `["plpgsql"]`},
		{`{"include":["PLPGSQL"],"exclude":[]}`, `[]`},
		{`{"include":["plpgsql"],"exclude":["plpgsql"]}`, `[]`},
		{`{"include":["name'\\\"; SELECT 1; --"],"exclude":[]}`, `[]`},
	} {
		if got := probe(sourceExtensionsQuery, tc.input); got != tc.want {
			t.Fatalf("source selection = %q, want %q", got, tc.want)
		}
	}
	if got := probe(sourceExtensionsQuery, `{"include":[],"exclude":[]}`); !strings.Contains(got, `"plpgsql"`) {
		t.Fatalf("unfiltered selection omitted installed plpgsql: %s", got)
	}
	if got := probe(sourceExtensionsQuery, `{"include":[],"exclude":["plpgsql"]}`); strings.Contains(got, `"plpgsql"`) {
		t.Fatalf("exclude-only selection retained plpgsql: %s", got)
	}
	for _, tc := range []struct{ input, want string }{
		{`[]`, "0"}, {`[ ]`, "0"}, {`["quote'\"; --"]`, "1"},
		{`{}`, "-1"}, {`[1]`, "-1"}, {`[null]`, "-1"}, {`true`, "-1"},
	} {
		if got := probe(extensionNamesValidQuery, tc.input); got != tc.want {
			t.Fatalf("shape verdict = %q, want %q", got, tc.want)
		}
	}
	for _, drop := range []bool{false, true} {
		_, query, found := strings.Cut(extensionPreflightBlock(drop, false, false), "<<'PF_EXTENSION_TARGET'\n")
		if !found {
			t.Fatal("shipped target query missing")
		}
		query, _, found = strings.Cut(query, "\nPF_EXTENSION_TARGET")
		if !found {
			t.Fatal("shipped target query terminator missing")
		}
		if got := probe(query, `["plpgsql"]`); got != "[]" {
			t.Fatalf("installed/default plpgsql unavailable: %s", got)
		}
		for _, installed := range []bool{false, true} {
			for _, available := range []bool{false, true} {
				installedCatalog := fmt.Sprintf(
					"(SELECT 'citext'::name AS extname, '9.0' AS extversion WHERE %t)", installed)
				availableCatalog := fmt.Sprintf(
					"(SELECT 'citext'::name AS name, '1.0'::text AS default_version WHERE %t)", available)
				matrix := strings.NewReplacer(
					"pg_catalog.pg_extension", installedCatalog,
					"pg_catalog.pg_available_extensions", availableCatalog,
				).Replace(query)
				want := extensionCitextNames
				if available || (installed && !drop) {
					want = "[]"
				}
				if got := probe(matrix, extensionCitextNames); got != want {
					t.Fatalf("installed=%t available=%t drop=%t: %s, want %s", installed, available, drop, got, want)
				}
			}
		}
	}
}

// TestPreflightScriptFor_CloneTier pins the clone-rights tier's structure: it
// runs for every migration shape, sits between superuser verification and the
// follow battery, honours the dbProperties skip, and drops the hint lines
// when a target superuser is configured.
func TestPreflightScriptFor_CloneTier(t *testing.T) {
	t.Run("clone-only carries the tier", func(t *testing.T) {
		s := preflightScriptFor(passwordMigration())
		for _, want := range []string{
			"has_database_privilege(current_user, current_database(), 'CREATE')",
			"has_schema_privilege(current_user, n.oid, 'CREATE')",
			databaseOwnerProbe,
			"hint: spec.target.superuserSecretRef",
		} {
			if !strings.Contains(s, want) {
				t.Fatalf("clone-only script missing %q:\n%s", want, s)
			}
		}
		mustPrecede(t, s, `ok: connectivity target`, `ok: clone rights database`)
	})
	t.Run("follow runs the tier before its battery", func(t *testing.T) {
		s := preflightScriptFor(superMigration())
		mustPrecede(t, s, "ok: superuser target verified", okCloneDB)
		mustPrecede(t, s, "ok: clone rights db-properties", walLevelProbe)
	})
	t.Run("dbProperties skip drops that probe", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Skip = []v1beta1.SkipOption{"vacuum", "dbProperties"}
		s := preflightScriptFor(m)
		if strings.Contains(s, databaseOwnerProbe) {
			t.Fatalf("skipped db-properties still probed:\n%s", s)
		}
		if !strings.Contains(s, "has_schema_privilege") {
			t.Fatal("schema probe must survive the dbProperties skip")
		}
	})
	t.Run("target superuser drops the clone hints", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
		s := preflightScriptFor(m)
		if strings.Contains(s, "hint: spec.target.superuserSecretRef") {
			t.Fatalf("clone hints must vanish with a target superuser:\n%s", s)
		}
	})
	t.Run("schema filters ride as env", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{
			IncludeOnlySchemas: []string{publicSchema, testSchemaInc},
			ExcludeSchemas:     []string{testSchemaExc},
		}
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		if got := envValue(c.Env, "PREFLIGHT_SCHEMA_INCLUDE"); got != "public\n"+testSchemaInc {
			t.Fatalf("include env = %q", got)
		}
		if got := envValue(c.Env, "PREFLIGHT_SCHEMA_EXCLUDE"); got != testSchemaExc {
			t.Fatalf("exclude env = %q", got)
		}
	})
	t.Run("includeOnlyTables narrows the probe schemas", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{
			IncludeOnlyTables: []string{"sales.orders", "customers", "sales.items"},
		}
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		if got := envValue(c.Env, "PREFLIGHT_SCHEMA_INCLUDE"); got != "public\nsales" {
			t.Fatalf("include env = %q, want the tables' schemas only", got)
		}
	})
	t.Run("unparsable includeOnlyTables entry keeps the wider list", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{
			IncludeOnlyTables:  []string{"~/^sales/", "customers"},
			IncludeOnlySchemas: []string{testSchemaInc},
		}
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		if got := envValue(c.Env, "PREFLIGHT_SCHEMA_INCLUDE"); got != testSchemaInc {
			t.Fatalf("include env = %q, want the fallback schema list (over-probing fails closed)", got)
		}
	})
	t.Run("includeOnlyTables intersects includeOnlySchemas", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{
			IncludeOnlyTables:  []string{"sales.orders", "archive.old"},
			IncludeOnlySchemas: []string{"sales"},
		}
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		if got := envValue(c.Env, "PREFLIGHT_SCHEMA_INCLUDE"); got != "sales" {
			t.Fatalf("include env = %q, want the intersection", got)
		}
	})
}

// clonePreflightHarness writes the stateful stub psql and returns the runner
// the two clone-tier tests share; splitting the tests keeps gocyclo quiet.
func clonePreflightHarness(t *testing.T) func(*testing.T, *v1beta1.Migration, ...string) (string, int, string, string) {
	t.Helper()
	dir := t.TempDir()
	// The stub is stateful for the remediation paths: an apply (a query that IS
	// a GRANT, anchored at the start so compose queries never match) is captured
	// byte-for-byte to APPLY_OUT and, unless PSQL_STICKY=0, flips a marker the
	// probes honor so the re-check sees the grant.
	stub := `#!/bin/sh
uri="$1"; q="$6"; list=''; database=''
for a in "$@"; do
  case "$a" in
    list=*) list=${a#list=} ;;
    database=*) database=${a#database=} ;;
    -f) q=$(cat) ;;
  esac
done
case "$uri" in *-super) printf '%s\n' "$q" >> "${SUPER_OUT:-/dev/null}" ;; esac
case "$q" in *has_schema_privilege*) printf '%s' "$list" > "${LIST_OUT:-/dev/null}" ;; esac
case "$q" in *installed.extowner*) printf '%s' "$list" > "${PSQL_EXTENSION_LIST_OUT:-/dev/null}" ;; esac
case "$q" in *"${PSQL_FAIL_SUBSTR:-@@none@@}"*) exit 2 ;; esac
[ "$uri" = tgt ] && [ -f "${STATE_DIR:?}/target-down" ] && exit 2
[ -n "$database" ] && [ "$database" = "${PSQL_FAIL_DATABASE:-}" ] && exit 2
case "$q" in
  '\conninfo') printf 'Backend PID|4711\n4711\n' ;;
  *server_version_num*) case "$uri" in src*) echo "${SRC_MAJOR-16}" ;; *) echo "${TGT_MAJOR-16}" ;; esac ;;
  *relrowsecurity*) printf '%s' "${PSQL_RLS_TABLES:-}" ;;
  *"relpersistence = 'u'"*) printf '%s' "${PSQL_UNLOGGED_TABLES:-}" ;;
  *jsonb_typeof*) case "$list" in '[]'|'[ ]') echo 0 ;; '["citext"]'|'["extension citext (owner postgres, migration role limited)"]') echo 1 ;; *) echo -1 ;; esac ;;
  *source_extension*)
    case "$list" in
      *'"exclude":["citext"]'*|*'"include":["hstore"]'*) echo '[]' ;;
      *)
        if [ "$database" = '"extra"' ] && [ "${PSQL_EXTRA_EXTENSION:-0}" = 1 ]; then echo '["citext"]'
        else printf '%s' "${PSQL_EXTENSION_SOURCE-[]}"; fi ;;
    esac ;;
  *installed.extowner*)
    if [ "${PSQL_EXTENSION_MEMBER:-0}" = 1 ]; then
      case "$q" in *"pg_has_role(current_user, installed.extowner, 'USAGE')"*) echo '[]' ;; *) exit 2 ;; esac
    else printf '%s' "${PSQL_EXTENSION_OWNERSHIP-[]}"; fi ;;
  *jsonb_agg\(DISTINCT\ name*) case "$list" in *'"citext"'*) echo '["citext"]' ;; *) echo '[]' ;; esac ;;
  *pg_available_extensions*)
    if [ "$list" = '["citext"]' ] && [ "${PSQL_UNAVAILABLE_CITEXT:-0}" = 1 ]; then echo '["citext"]'
    else printf '%s' "${PSQL_EXTENSION_TARGET-[]}"; fi ;;
  *'SELECT value::text'*)
    if [ "${PSQL_DATABASE_ROWS+x}" = x ]; then printf '%s\n' "$PSQL_DATABASE_ROWS"
    else printf '%s\n' '"app"' '"extra"' '"postgres"'; fi ;;
  *jsonb_agg\(datname*) printf '%s' "${PSQL_DATABASES-[\"app\",\"extra\",\"postgres\"]}" ;;
  'GRANT CREATE ON DATABASE'*)
    printf '%s\n' "$q" >> "${APPLY_OUT:-/dev/null}"
    if [ "${PSQL_STICKY:-1}" = 1 ]; then : > "${STATE_DIR:?}/db-applied"; fi ;;
  'GRANT CREATE ON SCHEMA'*)
    printf '%s\n' "$q" >> "${APPLY_OUT:-/dev/null}"
    if [ "${PSQL_STICKY:-1}" = 1 ]; then : > "${STATE_DIR:?}/schemas-applied"; fi ;;
  'GRANT "'*)
    printf '%s\n' "$q" >> "${APPLY_OUT:-/dev/null}"
    if [ "${PSQL_STICKY:-1}" = 1 ]; then : > "${STATE_DIR:?}/role-granted"; fi ;;
  *'SET ROLE'*) [ "${PSQL_SET_ROLE:-1}" = 1 ] || [ -f "${STATE_DIR:?}/role-granted" ] || exit 2 ;;
  *'GRANT %I TO %I'*) printf 'GRANT "%s" TO "limited"\n' "$list" ;;
  *has_schema_privilege*)
    if [ -f "${STATE_DIR:-/nonexistent}/schemas-applied" ]; then :; else printf '%s' "${PSQL_SCHEMA_GRANTS:-}"; fi ;;
  *has_database_privilege*)
    if [ -f "${STATE_DIR:-/nonexistent}/db-applied" ]; then echo 1; else echo "${PSQL_DB_CREATE:-1}"; fi ;;
  *'GRANT CREATE ON DATABASE'*) echo "GRANT CREATE ON DATABASE \"app\" TO \"limited\"" ;;
  *datdba*) echo "${PSQL_DBPROPS:-1}" ;;
  *rolsuper*)
    case "$uri" in
      src) echo "${PSQL_SOURCE_SUPER:-1}" ;;
      tgt)
        if [ "${PSQL_TARGET_DOWN_AFTER_SUPER:-0}" = 1 ]; then : > "${STATE_DIR:?}/target-down"; fi
        echo "${PSQL_TARGET_SUPER:-1}" ;;
      *) echo 1 ;;
    esac ;;
  *pg_roles*) echo "${PSQL_OWNER_EXISTS:-1}" ;;
  *pg_namespace*) printf '%s\n' "${PSQL_SCHEMAS:-public}" | tr ',' '\n' ;;
  *current_user*) echo limited ;;
  *) echo 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	writePgRestoreStub(t, dir)

	return func(t *testing.T, m *v1beta1.Migration, extra ...string) (string, int, string, string) {
		t.Helper()
		scratch := t.TempDir()
		listOut := filepath.Join(scratch, "list")
		applyOut := filepath.Join(scratch, "applied")
		job, err := buildPreflightJob(m, "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		cmd := exec.Command(shellPath, "-c", c.Args[1])
		cmd.Env = append(os.Environ(),
			"PATH="+dir+":"+os.Getenv("PATH"),
			"PG_CONFIG=",
			"PGCOPYDB_SOURCE_PGURI=src",
			"PGCOPYDB_TARGET_PGURI=tgt",
			"PGM_TARGET_SUPER_PGURI=tgt-super",
			"LIST_OUT="+listOut,
			"APPLY_OUT="+applyOut,
			"STATE_DIR="+scratch,
			"PREFLIGHT_RETRY_SLEEP=0",
			"PREFLIGHT_EXTENSION_FILTERS="+envValue(c.Env, extensionFiltersEnv),
			"PREFLIGHT_SCHEMA_INCLUDE="+envValue(c.Env, "PREFLIGHT_SCHEMA_INCLUDE"),
			"PREFLIGHT_SCHEMA_EXCLUDE="+envValue(c.Env, "PREFLIGHT_SCHEMA_EXCLUDE"),
			reownPreflightOwnerEnv+"="+envValue(c.Env, reownPreflightOwnerEnv),
		)
		cmd.Env = append(cmd.Env, extra...)
		out, err := cmd.CombinedOutput()
		list, _ := os.ReadFile(listOut)
		applied, _ := os.ReadFile(applyOut)
		var exitErr *exec.ExitError
		switch {
		case err == nil:
			return string(out), 0, string(list), string(applied)
		case errors.As(err, &exitErr):
			return string(out), exitErr.ExitCode(), string(list), string(applied)
		default:
			t.Fatalf("running preflight script: %v\n%s", err, out)
			return "", 0, "", ""
		}
	}
}

// TestPreflightScript_CloneRights executes the generated script under /bin/sh
// with a stub psql, proving the clone tier end to end: the privilege matrix
// that grants CREATE on the database but not on the schema fails with the exact
// schema GRANT, the shell filter keeps spec values out of the probe list, and
// the db-properties failure names both ways out.
func TestPreflightScript_CloneRights(t *testing.T) {
	run := clonePreflightHarness(t)
	t.Run("customer matrix fails with the schema grant", func(t *testing.T) {
		out, code, _, _ := run(t, passwordMigration(),
			`PSQL_SCHEMA_GRANTS=GRANT CREATE ON SCHEMA public TO "limited"`)
		if code != 1 {
			t.Fatalf("code=%d, want 1; out:\n%s", code, out)
		}
		if !strings.Contains(out, okCloneDB) {
			t.Fatalf("db-level CREATE was true and must pass:\n%s", out)
		}
		if !strings.Contains(out, `GRANT CREATE ON SCHEMA public TO "limited"`) ||
			!strings.Contains(out, "hint: spec.target.superuserSecretRef") {
			t.Fatalf("missing schema grant or hint:\n%s", out)
		}
	})
	t.Run("database CREATE failure names its grant", func(t *testing.T) {
		out, code, _, _ := run(t, passwordMigration(), "PSQL_DB_CREATE=0")
		if code != 1 || !strings.Contains(out, `GRANT CREATE ON DATABASE "app" TO "limited"`) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("all rights pass", func(t *testing.T) {
		out, code, _, _ := run(t, passwordMigration())
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{okCloneDB, okCloneSchema, "ok: clone rights db-properties"} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
	})
	t.Run("excluded schema never reaches the probe", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeSchemas: []string{testSchemaExc}}
		out, code, list, _ := run(t, m, "PSQL_SCHEMAS=public,"+testSchemaExc)
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.Contains(list, testSchemaExc) || !strings.Contains(list, "public") {
			t.Fatalf("probe list = %q, want public without scratch", list)
		}
	})
	t.Run("includeOnly keeps just its schemas", func(t *testing.T) {
		m := passwordMigration()
		m.Spec.Clone.Filters = &v1beta1.Filters{IncludeOnlySchemas: []string{testSchemaInc}}
		out, code, list, _ := run(t, m, "PSQL_SCHEMAS=public,"+testSchemaInc+","+testSchemaExc)
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.TrimSpace(list) != testSchemaInc {
			t.Fatalf("probe list = %q, want sales only", list)
		}
	})
	t.Run("source-only schema passes through to SQL existence", func(t *testing.T) {
		// A schema absent on the target is filtered by the pg_namespace join
		// server-side, not by the shell: the list still carries it.
		out, code, list, _ := run(t, passwordMigration(), "PSQL_SCHEMAS=public,newschema")
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if !strings.Contains(list, "newschema") {
			t.Fatalf("probe list = %q, must include newschema", list)
		}
	})
	t.Run("db-properties failure names both outs", func(t *testing.T) {
		out, code, _, _ := run(t, passwordMigration(), "PSQL_DBPROPS=0")
		if code != 1 ||
			!strings.Contains(out, "member of the owning role") ||
			!strings.Contains(out, "clone.skip: [dbProperties]") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.Contains(out, "hint: spec.") {
			t.Fatalf("db-properties is not superuser-remediable, no hint expected:\n%s", out)
		}
	})
}

// TestPreflightScript_CloneRemediation drives the superuser variants of the
// clone tier through the same stub: apply captured byte-for-byte, markers
// flip the probes so the re-check semantics are exercised for real.
func TestPreflightScript_CloneRemediation(t *testing.T) {
	run := clonePreflightHarness(t)
	superM := func() *v1beta1.Migration {
		m := passwordMigration()
		m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
		return m
	}
	t.Run("superuser remediates the missing schema grants", func(t *testing.T) {
		grants := `GRANT CREATE ON SCHEMA public TO "limited"; GRANT CREATE ON SCHEMA sales TO "limited"`
		out, code, _, applied := run(t, superM(), "PSQL_SCHEMA_GRANTS="+grants)
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{
			`remediated-clone: GRANT CREATE ON SCHEMA public TO "limited"`,
			`remediated-clone: GRANT CREATE ON SCHEMA sales TO "limited"`,
			okCloneSchema,
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, "hint: spec.") {
			t.Fatalf("remediation must replace the hint:\n%s", out)
		}
		if strings.TrimSpace(applied) != grants {
			t.Fatalf("applied = %q, want the aggregate byte-for-byte %q", applied, grants)
		}
	})
	t.Run("superuser remediates missing database CREATE", func(t *testing.T) {
		out, code, _, applied := run(t, superM(), "PSQL_DB_CREATE=0")
		if code != 0 ||
			!strings.Contains(out, `remediated-clone: GRANT CREATE ON DATABASE "app" TO "limited"`) ||
			!strings.Contains(out, okCloneDB) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if !strings.Contains(applied, `GRANT CREATE ON DATABASE "app" TO "limited"`) {
			t.Fatalf("applied = %q, want the composed database grant", applied)
		}
	})
	t.Run("quote-bearing schema name stays one identifier", func(t *testing.T) {
		grant := `GRANT CREATE ON SCHEMA "we""ird" TO "limited"`
		out, code, _, applied := run(t, superM(), "PSQL_SCHEMA_GRANTS="+grant)
		if code != 0 || !strings.Contains(out, "remediated-clone: "+grant) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.TrimSpace(applied) != grant {
			t.Fatalf("applied = %q, want %q byte-for-byte", applied, grant)
		}
	})
	t.Run("non-sticking remediation fails by name", func(t *testing.T) {
		out, code, _, _ := run(t, superM(),
			`PSQL_SCHEMA_GRANTS=GRANT CREATE ON SCHEMA public TO "limited"`, "PSQL_STICKY=0")
		if code != 1 ||
			!strings.Contains(out, "still lacks CREATE on schemas the restore targets after remediation") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("db-properties never remediates even with super", func(t *testing.T) {
		out, code, _, applied := run(t, superM(), "PSQL_DBPROPS=0")
		if code != 1 || !strings.Contains(out, "member of the owning role") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.Contains(out, "remediated:") || strings.TrimSpace(applied) != "" {
			t.Fatalf("db-properties must never apply anything; out:\n%s\napplied: %q", out, applied)
		}
	})
}

// TestPreflightScript_CloneFailClosed proves a psql failure in any clone-tier
// probe is its own named failure, never an ok line: an empty capture must not
// read as "nothing missing".
func TestPreflightScript_CloneFailClosed(t *testing.T) {
	run := clonePreflightHarness(t)
	cases := []struct {
		name, failSubstr, wantNote, absentOK string
		extra                                []string
	}{
		{
			name:       "source schema listing fails by name",
			failSubstr: "pg_namespace",
			wantNote:   "listing the source schemas for the clone-rights probe failed",
			absentOK:   okCloneSchema,
		},
		{
			name:       "schema privilege probe fails by name",
			failSubstr: "has_schema_privilege",
			wantNote:   "probing CREATE on the restore's target schemas failed",
			absentOK:   okCloneSchema,
		},
		{
			name:       "database privilege probe fails by name",
			failSubstr: "has_database_privilege",
			wantNote:   "probing CREATE on the target database failed",
			absentOK:   okCloneDB,
		},
		{
			name:       "db-properties probe fails by name",
			failSubstr: databaseOwnerProbe,
			wantNote:   "probing database ownership for the db-properties step failed",
			absentOK:   "ok: clone rights db-properties",
		},
		{
			name:       "database grant compose fails by name",
			failSubstr: "GRANT CREATE ON DATABASE %I",
			wantNote:   "composing the database GRANT failed",
			absentOK:   okCloneDB,
			extra:      []string{"PSQL_DB_CREATE=0"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := append([]string{"PSQL_FAIL_SUBSTR=" + tc.failSubstr}, tc.extra...)
			out, code, _, _ := run(t, passwordMigration(), env...)
			if code != 1 {
				t.Fatalf("code=%d, want 1; out:\n%s", code, out)
			}
			if !strings.Contains(out, tc.wantNote) {
				t.Fatalf("missing named failure %q:\n%s", tc.wantNote, out)
			}
			if strings.Contains(out, tc.absentOK) {
				t.Fatalf("psql failure still printed %q:\n%s", tc.absentOK, out)
			}
		})
	}
}

// TestPreflightScriptFor_OwnerAfterRestore pins the ownerAfterRestore tier:
// it ships only for a Migration that sets the field, it runs before the
// clone-rights tier, the role travels as an env var, and the role probe stops
// the script before a SET ROLE probe that could only fail for a role that
// does not exist.
func TestPreflightScriptFor_OwnerAfterRestore(t *testing.T) {
	t.Run("absent without the field", func(t *testing.T) {
		s := preflightScriptFor(passwordMigration())
		for _, absent := range []string{okOwnerRole, okOwnerSetRole, "SET ROLE", reownPreflightOwnerEnv} {
			if strings.Contains(s, absent) {
				t.Fatalf("a script without ownerAfterRestore must not contain %q:\n%s", absent, s)
			}
		}
		job, err := buildPreflightJob(passwordMigration(), "img")
		if err != nil {
			t.Fatal(err)
		}
		if got := envValue(job.Spec.Template.Spec.Containers[0].Env, reownPreflightOwnerEnv); got != "" {
			t.Fatalf("%s = %q, want unset", reownPreflightOwnerEnv, got)
		}
	})
	t.Run("both probes run before the clone-rights tier", func(t *testing.T) {
		s := preflightScriptFor(reownMigration())
		mustPrecede(t, s, `echo "ok: connectivity target"`, okOwnerRole)
		mustPrecede(t, s, okOwnerRole, okOwnerSetRole)
		mustPrecede(t, s, okOwnerSetRole, okCloneDB)
	})
	t.Run("the role probe stops the script before the SET ROLE probe", func(t *testing.T) {
		s := preflightScriptFor(reownMigration())
		role := strings.Index(s, okOwnerRole)
		setRole := strings.Index(s, reownSetRoleProbe)
		if role < 0 || setRole < 0 {
			t.Fatalf("the tier is missing from the script (role=%d setRole=%d):\n%s", role, setRole, s)
		}
		stop := strings.Index(s[role:], preflightStopOnFailure)
		if stop < 0 || role+stop > setRole {
			t.Fatalf("want a stop-on-failure between the probes (role=%d stop=%d setRole=%d):\n%s",
				role, stop, setRole, s)
		}
	})
	t.Run("SET ROLE takes the role as an identifier through stdin", func(t *testing.T) {
		s := preflightScriptFor(reownMigration())
		// checkv, never check: psql interpolates a variable in file input
		// only, and :"list" is the identifier form ALTER ... OWNER TO needs.
		if !strings.Contains(s, `checkv "$PGCOPYDB_TARGET_PGURI" 'BEGIN; SET ROLE :"list"; ROLLBACK;'`) {
			t.Fatalf("the SET ROLE probe must run %q through checkv:\n%s", reownSetRoleSQL, s)
		}
		if strings.Contains(s, `SET ROLE :'list'`) {
			t.Fatal("a quoted literal would reach SET ROLE as a string, not an identifier")
		}
		if !strings.Contains(s, reownRoleProbe) || !strings.Contains(s, reownGrantStmt) {
			t.Fatalf("the shipped role and compose probes drifted:\n%s", s)
		}
	})
	t.Run("the role name rides as env only", func(t *testing.T) {
		job, err := buildPreflightJob(reownMigration(), "img")
		if err != nil {
			t.Fatal(err)
		}
		c := job.Spec.Template.Spec.Containers[0]
		if got := envValue(c.Env, reownPreflightOwnerEnv); got != reownTestOwner {
			t.Fatalf("%s = %q, want %q", reownPreflightOwnerEnv, got, reownTestOwner)
		}
		for _, s := range slices.Concat(c.Command, c.Args) {
			if strings.Contains(s, reownTestOwner) {
				t.Fatalf("the role name must ride as env only, found in command text:\n%s", s)
			}
		}
	})
	t.Run("target superuser remediates, otherwise hints", func(t *testing.T) {
		m := reownMigration()
		s := preflightScriptFor(m)
		if !strings.Contains(s, ownerAfterRestoreBlock(false, false)) {
			t.Fatalf("want the no-super variant:\n%s", s)
		}
		if !strings.Contains(ownerAfterRestoreBlock(false, false), `hint "`+tgtSuperHint) ||
			strings.Contains(ownerAfterRestoreBlock(false, false), "SUPER_PGURI") {
			t.Fatal("without a target superuser the SET ROLE probe hints instead of remediating")
		}
		m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
		if !strings.Contains(preflightScriptFor(m), ownerAfterRestoreBlock(true, false)) {
			t.Fatal("a target superuser must select the remediating variant")
		}
		if !strings.Contains(ownerAfterRestoreBlock(true, false), `check "$PGM_TARGET_SUPER_PGURI" "$stmt"`) ||
			strings.Contains(ownerAfterRestoreBlock(true, false), "hint: spec.") {
			t.Fatal("the remediating variant applies the GRANT and drops the hint")
		}
	})
}

// TestPreflightScript_OwnerAfterRestore runs the generated script under
// /bin/sh with the stub psql: the missing-role diagnosis must not be buried
// under the probes that follow it, and the SET ROLE denial must name the
// exact GRANT or apply it.
func TestPreflightScript_OwnerAfterRestore(t *testing.T) {
	run := clonePreflightHarness(t)
	superM := func() *v1beta1.Migration {
		m := reownMigration()
		m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
		return m
	}
	t.Run("both probes pass", func(t *testing.T) {
		out, code, _, _ := run(t, reownMigration())
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{okOwnerRole, okOwnerSetRole, okCloneDB} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
	})
	t.Run("a missing role stops the script there", func(t *testing.T) {
		out, code, _, _ := run(t, reownMigration(), "PSQL_OWNER_EXISTS=0")
		if code != 1 || !strings.Contains(out, `role "app_owner_role" does not exist on the target`) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, absent := range []string{okOwnerSetRole, okCloneDB} {
			if strings.Contains(out, absent) {
				t.Fatalf("a missing role must stop the script before %q:\n%s", absent, out)
			}
		}
	})
	t.Run("a denied SET ROLE names the grant and hints", func(t *testing.T) {
		out, code, _, applied := run(t, reownMigration(), "PSQL_SET_ROLE=0")
		if code != 1 || !strings.Contains(out, okOwnerRole) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if !strings.Contains(out, "cannot SET ROLE to") || !strings.Contains(out, ownerRoleGrant) ||
			!strings.Contains(out, tgtSuperHint) {
			t.Fatalf("missing the GRANT or the hint:\n%s", out)
		}
		if strings.TrimSpace(applied) != "" {
			t.Fatalf("nothing may be applied without a superuser: %q", applied)
		}
	})
	t.Run("target superuser applies the grant", func(t *testing.T) {
		out, code, _, applied := run(t, superM(), "PSQL_SET_ROLE=0")
		if code != 0 || !strings.Contains(out, remPrefixClone+ownerRoleGrant) ||
			!strings.Contains(out, okOwnerSetRole) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.TrimSpace(applied) != ownerRoleGrant {
			t.Fatalf("applied = %q, want %q byte-for-byte", applied, ownerRoleGrant)
		}
	})
	t.Run("non-sticking remediation fails by name", func(t *testing.T) {
		out, code, _, _ := run(t, superM(), "PSQL_SET_ROLE=0", "PSQL_STICKY=0")
		if code != 1 || !strings.Contains(out, "still cannot SET ROLE to") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("a failed role probe is its own named failure", func(t *testing.T) {
		out, code, _, _ := run(t, reownMigration(), "PSQL_FAIL_SUBSTR=SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles")
		if code != 1 || !strings.Contains(out, "probing the target for the clone.ownerAfterRestore role failed") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.Contains(out, okOwnerRole) {
			t.Fatalf("a psql failure must not read as a present role:\n%s", out)
		}
	})
	t.Run("a failed compose is its own named failure", func(t *testing.T) {
		out, code, _, _ := run(t, reownMigration(), "PSQL_SET_ROLE=0",
			"PSQL_FAIL_SUBSTR=GRANT %I TO %I")
		if code != 1 || !strings.Contains(out, "composing the role GRANT failed") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
}

// TestPreflightScript_OwnerAfterRestoreBackslash guards the printf sinks: dash's
// echo reads \c in a role name as "stop output" and cuts the audit line.
func TestPreflightScript_OwnerAfterRestoreBackslash(t *testing.T) {
	run := clonePreflightHarness(t)
	m := reownMigration()
	m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
	m.Spec.Clone.OwnerAfterRestore = `ops\cadmin`
	grant := `GRANT "ops\cadmin" TO "limited"`
	out, code, _, applied := run(t, m, "PSQL_SET_ROLE=0")
	if code != 0 || !strings.Contains(out, remPrefixClone+grant+"\n") ||
		!strings.Contains(out, okOwnerSetRole) {
		t.Fatalf("code=%d out:\n%s", code, out)
	}
	if strings.TrimSpace(applied) != grant {
		t.Fatalf("applied = %q, want %q byte-for-byte", applied, grant)
	}
	out, code, _, _ = run(t, m, "PSQL_OWNER_EXISTS=0")
	if code != 1 || !strings.Contains(out, `role "ops\cadmin" does not exist on the target`) {
		t.Fatalf("code=%d out:\n%s", code, out)
	}
}

// preflightOwnerFixture builds the membership shapes the SET ROLE probe must
// tell apart. The roles persist for the length of the test because SET ROLE
// reads the session user, not current_user, so each case needs its own psql
// session with SET SESSION AUTHORIZATION; that, and the SUPERUSER role, need
// the test connection to be a superuser.
const preflightOwnerFixture = `CREATE ROLE "pf-owner-test";
CREATE ROLE pf_member_test;
CREATE ROLE pf_noinherit_test NOINHERIT;
CREATE ROLE pf_other_test;
CREATE ROLE pf_super_test SUPERUSER;
GRANT "pf-owner-test" TO pf_member_test, pf_noinherit_test;
`

// The members go before the role they are granted, and IF EXISTS also clears
// what a crashed run left behind.
const preflightOwnerCleanup = `DROP ROLE IF EXISTS pf_member_test, pf_noinherit_test,
pf_other_test, pf_super_test, pf_noset_test, "pf-owner-test";`

const (
	// Hyphenated, so the probes must quote it the way a managed platform's
	// generated role names need (#294).
	pfOwnerRole     = "pf-owner-test"
	pfOwnerIdent    = `"pf-owner-test"`
	pfNoInheritRole = "pf_noinherit_test"
	pfOtherRole     = "pf_other_test"
)

// TestPreflightOwnerAfterRestoreQueries runs the shipped ownerAfterRestore
// probes against a live server: the SET ROLE probe must answer exactly what
// ALTER ... OWNER TO will do. The NOINHERIT case is why the probe is a SET
// ROLE and not a pg_has_role(..., 'USAGE') test, and the WITH SET FALSE case
// is the other half of that divergence on PostgreSQL 16 and later.
func TestPreflightOwnerAfterRestoreQueries(t *testing.T) {
	uri := os.Getenv("PGCOPYDB_TEST_PGURI")
	if uri == "" {
		t.Fatal("set PGCOPYDB_TEST_PGURI to a disposable PostgreSQL instance for ownerAfterRestore SQL regressions")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Fatal("PGCOPYDB_TEST_PGURI is set but psql is missing")
	}
	// The role is bound the way checkv binds it, as a psql variable.
	psql := func(t *testing.T, sql, list string) (string, error) {
		t.Helper()
		cmd := exec.Command("psql", uri, "-XAtq", "-v", "ON_ERROR_STOP=1", "-v", "list="+list, "-f", "-")
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		t.Logf("list=%q %s -> %v\n%s", list, sql, err, out)
		return strings.TrimSpace(string(out)), err
	}
	must := func(t *testing.T, sql, list string) string {
		t.Helper()
		out, err := psql(t, sql, list)
		if err != nil {
			t.Fatalf("psql: %v", err)
		}
		return out
	}
	setRoleAs := func(role string) string {
		return "SET SESSION AUTHORIZATION " + role + ";\n" + reownSetRoleSQL
	}
	must(t, preflightOwnerCleanup, "")
	must(t, preflightOwnerFixture, "")
	t.Cleanup(func() { must(t, preflightOwnerCleanup, "") })
	version := must(t, "SHOW server_version_num;", "")

	t.Run("the role probe answers for a present and a missing role", func(t *testing.T) {
		if got := must(t, reownRoleExistsSQL, pfOwnerRole); got != "1" {
			t.Fatalf("existing role probe = %q, want 1", got)
		}
		if got := must(t, reownRoleExistsSQL, "pf_absent_test"); got != "0" {
			t.Fatalf("missing role probe = %q, want 0", got)
		}
		if _, err := psql(t, setRoleAs(pfOtherRole), "pf_absent_test"); err == nil {
			t.Fatal("SET ROLE to a role that does not exist must fail")
		}
	})
	for _, tc := range []struct {
		name, role string
		want       bool
	}{
		{"a non-member cannot set role", pfOtherRole, false},
		{"a plain member can", "pf_member_test", true},
		{"a NOINHERIT member can", pfNoInheritRole, true},
		{"a superuser can without any grant", "pf_super_test", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := psql(t, setRoleAs(tc.role), pfOwnerRole)
			if (err == nil) != tc.want {
				t.Fatalf("SET ROLE as %s: err = %v, want success = %t", tc.role, err, tc.want)
			}
		})
	}
	t.Run("USAGE disagrees with SET ROLE for a NOINHERIT member", func(t *testing.T) {
		got := must(t, `SELECT pg_has_role('`+pfNoInheritRole+`', '`+pfOwnerRole+`', 'USAGE')::int`, "")
		if got != "0" {
			t.Fatalf("pg_has_role USAGE = %q, want 0: the case above proves SET ROLE works anyway, which is why the probe is the SET ROLE", got)
		}
	})
	t.Run("a member granted WITH SET FALSE cannot set role", func(t *testing.T) {
		if version < "160000" {
			t.Skipf("GRANT ... WITH SET FALSE needs PostgreSQL 16, server is %s", version)
		}
		must(t, "CREATE ROLE pf_noset_test;\nGRANT "+pfOwnerIdent+" TO pf_noset_test WITH SET FALSE;", "")
		if _, err := psql(t, setRoleAs("pf_noset_test"), pfOwnerRole); err == nil {
			t.Fatal("a membership without SET must not read as a handover the server will allow")
		}
	})
	t.Run("the composed GRANT is what enables the SET ROLE", func(t *testing.T) {
		stmt := must(t, "SET SESSION AUTHORIZATION "+pfOtherRole+";\n"+reownGrantSQL, pfOwnerRole)
		if stmt != "GRANT "+pfOwnerIdent+" TO "+pfOtherRole {
			t.Fatalf("composed statement = %q", stmt)
		}
		must(t, stmt, "")
		t.Cleanup(func() { must(t, "REVOKE "+pfOwnerIdent+" FROM "+pfOtherRole+";", "") })
		if _, err := psql(t, setRoleAs(pfOtherRole), pfOwnerRole); err != nil {
			t.Fatalf("the composed GRANT must grant SET too, on every supported version: %v", err)
		}
	})
}

// superVerifyQueries are the statements superVerifyBlock sends. A dry run
// sends nothing else over a superuser connection.
var superVerifyQueries = []string{"select 1", "select rolsuper::int from pg_roles where rolname = current_user"}

func expectOnlySuperVerify(t *testing.T, log string) {
	t.Helper()
	if strings.TrimSpace(log) == "" {
		t.Fatal("no statement reached a superuser connection: the superuser verify block did not run")
	}
	for line := range strings.SplitSeq(strings.TrimSpace(log), "\n") {
		if !slices.Contains(superVerifyQueries, line) {
			t.Fatalf("a dry run sent %q over a superuser connection; all statements:\n%s", line, log)
		}
	}
}

// TestPreflightScript_DryRunFollow: with superusers on both sides a dry run
// prints the follow-tier statements it would apply and passes, and the stub's
// superuser log proves none of them was sent.
func TestPreflightScript_DryRunFollow(t *testing.T) {
	run := followPreflightHarness(t)
	t.Run("super reports instead of applying", func(t *testing.T) {
		m := superMigration()
		m.Spec.DryRun = true
		out, code, state := run(t, preflightScriptFor(m), "")
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{
			wouldPrefixFollow + `ALTER ROLE "app" REPLICATION`,
			wouldPrefixFollow + `GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_oid(text) TO "app";`,
			wouldPrefixFollow + `GRANT EXECUTE ON FUNCTION pg_catalog.pg_replication_origin_progress(text,boolean) TO "app";`,
			wouldPrefixFollow + `GRANT SET ON PARAMETER session_replication_role TO "app"`,
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
		if strings.Contains(out, remPrefixFollow) || strings.Contains(out, "ok: source replication attribute") {
			t.Fatalf("a dry run must neither apply nor claim the right is present:\n%s", out)
		}
		applied, _ := filepath.Glob(filepath.Join(state, "applied-*"))
		if len(applied) != 0 {
			t.Fatalf("a dry run applied %v", applied)
		}
		superLog, err := os.ReadFile(filepath.Join(state, "super-queries"))
		if err != nil {
			t.Fatal(err)
		}
		expectOnlySuperVerify(t, string(superLog))
	})
	t.Run("without super missing rights still fail", func(t *testing.T) {
		m := superMigration()
		m.Spec.DryRun = true
		m.Spec.Source.SuperuserSecretRef = nil
		m.Spec.Target.SuperuserSecretRef = nil
		out, code, _ := run(t, preflightScriptFor(m), "")
		if code != 1 || strings.Count(out, "hint: spec.") != 3 {
			t.Fatalf("code=%d, want 1 with 3 hints; out:\n%s", code, out)
		}
		if strings.Contains(out, "would-remediate") {
			t.Fatalf("nothing can be reported as remediable without super:\n%s", out)
		}
	})
	t.Run("rolsuper warning promises no remediation", func(t *testing.T) {
		m := superMigration()
		m.Spec.DryRun = true
		out, code, _ := run(t, preflightScriptFor(m), "", "ROLSUPER=0")
		if code != 0 {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if !strings.Contains(out, "warn: source superuserSecretRef user lacks rolsuper; a real run would attempt remediation anyway") ||
			strings.Contains(out, "attempting remediation") {
			t.Fatalf("a dry run must word the rolsuper warning as a report:\n%s", out)
		}
	})
}

// TestPreflightScript_DryRunClone drives the clone-tier report-only variants:
// the statements a target superuser would apply are printed, nothing is
// applied, and every probe or compose failure still fails the dry run.
func TestPreflightScript_DryRunClone(t *testing.T) {
	run := clonePreflightHarness(t)
	dryM := func(base *v1beta1.Migration) *v1beta1.Migration {
		base.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: testSuperSecret}
		base.Spec.DryRun = true
		return base
	}
	t.Run("super reports the database and schema grants", func(t *testing.T) {
		superOut := filepath.Join(t.TempDir(), "super")
		grants := `GRANT CREATE ON SCHEMA public TO "limited"; GRANT CREATE ON SCHEMA sales TO "limited"`
		out, code, _, applied := run(t, dryM(passwordMigration()),
			"PSQL_DB_CREATE=0", "PSQL_SCHEMA_GRANTS="+grants, "SUPER_OUT="+superOut)
		if code != 0 || !strings.Contains(out, preflightAllChecksPassed) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		for _, want := range []string{
			wouldPrefixClone + `GRANT CREATE ON DATABASE "app" TO "limited"`,
			wouldPrefixClone + `GRANT CREATE ON SCHEMA public TO "limited"` + "\n",
			wouldPrefixClone + `GRANT CREATE ON SCHEMA sales TO "limited"` + "\n",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %q:\n%s", want, out)
			}
		}
		for _, absent := range []string{remPrefixClone, okCloneDB, okCloneSchema} {
			if strings.Contains(out, absent) {
				t.Fatalf("a dry run printed %q:\n%s", absent, out)
			}
		}
		if strings.TrimSpace(applied) != "" {
			t.Fatalf("a dry run applied %q", applied)
		}
		superLog, err := os.ReadFile(superOut)
		if err != nil {
			t.Fatal(err)
		}
		expectOnlySuperVerify(t, string(superLog))
	})
	t.Run("super reports the ownerAfterRestore grant", func(t *testing.T) {
		out, code, _, applied := run(t, dryM(reownMigration()), "PSQL_SET_ROLE=0")
		if code != 0 || !strings.Contains(out, wouldPrefixClone+ownerRoleGrant+"\n") ||
			strings.Contains(out, okOwnerSetRole) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
		if strings.TrimSpace(applied) != "" {
			t.Fatalf("a dry run applied %q", applied)
		}
	})
	t.Run("a failed compose still fails closed", func(t *testing.T) {
		out, code, _, _ := run(t, dryM(passwordMigration()), "PSQL_DB_CREATE=0",
			"PSQL_FAIL_SUBSTR=GRANT CREATE ON DATABASE %I")
		if code != 1 || !strings.Contains(out, "composing the database GRANT failed") ||
			strings.Contains(out, wouldPrefixClone) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	t.Run("a failed probe still fails closed", func(t *testing.T) {
		out, code, _, _ := run(t, dryM(passwordMigration()), "PSQL_FAIL_SUBSTR=has_schema_privilege")
		if code != 1 || !strings.Contains(out, "probing CREATE on the restore's target schemas failed") {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
}

// TestEmitPreflightOutcome_DryRun: would-remediate lines become one
// PreflightWouldRemediate bundle per tier, and the summary says the grants
// would be applied, not that they were.
func TestEmitPreflightOutcome_DryRun(t *testing.T) {
	log := "ok: connectivity source\nok: connectivity target\n" +
		wouldPrefixClone + "GRANT CREATE ON DATABASE app TO limited\n" +
		wouldPrefixFollow + `ALTER ROLE "app" REPLICATION` + "\n" +
		wouldPrefixFollow + `GRANT SET ON PARAMETER session_replication_role TO "app"` + "\n" +
		"preflight: all checks passed\n"
	r := &MigrationReconciler{Recorder: events.NewFakeRecorder(20), Logs: &fakeLogs{out: log}}
	r.emitPreflightOutcome(context.Background(), passwordMigration())
	got := drainEvents(r.Recorder.(*events.FakeRecorder))
	if len(got) != 3 {
		t.Fatalf("want 3 events (clone bundle, follow bundle, summary), got %v", got)
	}
	if !strings.Contains(got[0], "PreflightWouldRemediate GRANT CREATE ON DATABASE app TO limited") ||
		strings.Contains(got[0], "ALTER ROLE") {
		t.Fatalf("clone bundle wrong: %s", got[0])
	}
	if !strings.Contains(got[1], `PreflightWouldRemediate ALTER ROLE "app" REPLICATION`+"\n"+`GRANT SET ON PARAMETER`) ||
		strings.Contains(got[1], "GRANT CREATE") {
		t.Fatalf("follow bundle wrong: %s", got[1])
	}
	if !strings.Contains(got[2], "PreflightPassed 2 checks passed, 3 grants would be applied") {
		t.Fatalf("summary event wrong: %s", got[2])
	}
	for _, e := range got {
		if strings.Contains(e, "PreflightRemediated") {
			t.Fatalf("a dry run must not report applied grants: %v", got)
		}
	}
}

// nodeA and nodeB stand in for node names, which this public repository never records.
const nodeA, nodeB = "node-a", "node-b"

func TestRunnerAffinity_WorkNodePreference(t *testing.T) {
	prefer := corev1.PreferredSchedulingTerm{Weight: 100, Preference: corev1.NodeSelectorTerm{
		MatchFields: []corev1.NodeSelectorRequirement{{
			Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{nodeB},
		}},
	}}
	userRequired := &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{
			Key: "pool", Operator: corev1.NodeSelectorOpIn, Values: []string{"db"},
		}},
	}}}
	userPreferred := corev1.PreferredSchedulingTerm{Weight: 10, Preference: corev1.NodeSelectorTerm{
		MatchExpressions: []corev1.NodeSelectorRequirement{{
			Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"},
		}},
	}}
	userPodAnti := &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
		TopologyKey: corev1.LabelHostname,
	}}}
	userAffinity := func() *corev1.Affinity {
		return &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution:  userRequired,
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{userPreferred},
			},
			PodAntiAffinity: userPodAnti,
		}
	}
	tests := []struct {
		name string
		node string
		user *corev1.Affinity
		want *corev1.Affinity
	}{
		{name: "no annotation, no user affinity", want: nil},
		{name: "no annotation keeps the user affinity", user: userAffinity(), want: userAffinity()},
		{name: "annotation alone", node: nodeB, want: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{prefer},
		}}},
		{name: "annotation adds to the user affinity", node: nodeB, user: userAffinity(), want: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution:  userRequired,
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{userPreferred, prefer},
			},
			PodAntiAffinity: userPodAnti,
		}},
		{name: "annotation with only a user pod affinity", node: nodeB,
			user: &corev1.Affinity{PodAntiAffinity: userPodAnti},
			want: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{prefer},
				},
				PodAntiAffinity: userPodAnti,
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := validMigration("affinity")
			m.Spec.Runner.Affinity = tc.user
			m.Spec.Runner.NodeSelector = map[string]string{"pool": "db"}
			m.Spec.Runner.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
			if tc.node != "" {
				m.Annotations = map[string]string{annotationWorkNode: tc.node}
			}
			before := m.Spec.Runner.DeepCopy()
			for _, build := range []func() (*batchv1.Job, error){
				func() (*batchv1.Job, error) { return buildJob(m, testRunnerImage, 1) },
				func() (*batchv1.Job, error) { return buildPreflightJob(m, testRunnerImage) },
				func() (*batchv1.Job, error) { return buildCleanupJob(m, testRunnerImage) },
			} {
				job, err := build()
				if err != nil {
					t.Fatal(err)
				}
				spec := job.Spec.Template.Spec
				if !reflect.DeepEqual(spec.Affinity, tc.want) {
					t.Errorf("%s affinity = %+v, want %+v", job.Name, spec.Affinity, tc.want)
				}
				if !reflect.DeepEqual(spec.NodeSelector, before.NodeSelector) ||
					!reflect.DeepEqual(spec.Tolerations, before.Tolerations) {
					t.Errorf("%s dropped the user nodeSelector or tolerations", job.Name)
				}
			}
			if !reflect.DeepEqual(m.Spec.Runner, *before) {
				t.Errorf("the spec was mutated: %+v", m.Spec.Runner.Affinity)
			}
		})
	}
}

// TestRecordWorkNode covers the pod choice and the no-op and error legs that
// envtest cannot order by creation time or inject.
func TestRecordWorkNode(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1beta1.AddToScheme, corev1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	at := func(sec int64) metav1.Time { return metav1.Unix(1_700_000_000+sec, 0) }
	// pod mounts its Migration's work claim, as every worker pod does.
	pod := func(name, node string, created metav1.Time, migration string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: testNS, CreationTimestamp: created,
				Labels: map[string]string{labelManagedBy: managerName, labelMigration: migration},
			},
			Spec: corev1.PodSpec{NodeName: node, Volumes: []corev1.Volume{{
				Name: workdirVolume,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: migration + "-work"},
				},
			}}},
		}
	}
	// probe swaps the work claim for an emptyDir under the same volume name, as
	// the retry gate and the preflight do.
	probe := func(p *corev1.Pod) *corev1.Pod {
		p.Spec.Volumes = []corev1.Volume{{
			Name: workdirVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		}}
		return p
	}
	tests := []struct {
		name    string
		before  string
		pods    []client.Object
		want    string
		patches int
	}{
		{name: "no pods", want: ""},
		{name: "newest scheduled pod wins", want: nodeB, patches: 1, pods: []client.Object{
			pod("old", nodeA, at(0), "work"),
			pod("new", nodeB, at(10), "work"),
			pod("pending", "", at(20), "work"),
			pod("other-migration", "node-c", at(30), "other"),
		}},
		{name: "unchanged node sends no patch", before: nodeA, want: nodeA,
			pods: []client.Object{pod("p", nodeA, at(0), "work")}},
		{name: "only unscheduled pods keep the last value", before: nodeA, want: nodeA,
			pods: []client.Object{pod("p", "", at(0), "work")}},
		{name: "probe pod is newer", before: nodeA, want: nodeA, pods: []client.Object{
			pod("work-run-1", nodeA, at(0), "work"),
			probe(pod("work-gate-2", nodeB, at(10), "work")),
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := validMigration("work")
			if tc.before != "" {
				m.Annotations = map[string]string{annotationWorkNode: tc.before}
			}
			patches := 0
			c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(append(tc.pods, m)...).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
						patches++
						return cl.Patch(ctx, obj, p, opts...)
					},
				}).Build()
			r := &MigrationReconciler{Client: c, Scheme: scheme}
			r.recordWorkNode(context.Background(), m)
			got := &v1beta1.Migration{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(m), got); err != nil {
				t.Fatal(err)
			}
			if got.Annotations[annotationWorkNode] != tc.want || patches != tc.patches {
				t.Errorf("annotation %q after %d patches, want %q after %d",
					got.Annotations[annotationWorkNode], patches, tc.want, tc.patches)
			}
		})
	}

	t.Run("list and patch failures leave the pass running", func(t *testing.T) {
		boom := errors.New("boom")
		m := validMigration("work")
		for _, funcs := range []interceptor.Funcs{
			{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return boom }},
			{Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return boom
			}},
		} {
			c := clientfake.NewClientBuilder().WithScheme(scheme).
				WithObjects(m.DeepCopy(), pod("p", nodeA, at(0), "work")).
				WithInterceptorFuncs(funcs).Build()
			(&MigrationReconciler{Client: c, Scheme: scheme}).recordWorkNode(context.Background(), m.DeepCopy())
			got := &v1beta1.Migration{}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(m), got); err != nil {
				t.Fatal(err)
			}
			if v, ok := got.Annotations[annotationWorkNode]; ok {
				t.Errorf("annotation %q stored despite the failure", v)
			}
		}
	})
}

// TestPodWaitDetail_ByUID covers the probe's selector: each probe for one
// attempt reuses the Job name, so a deleted probe's pod shares its job-name.
func TestPodWaitDetail_ByUID(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	waiting := func(name, uid, reason, message string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS, Labels: map[string]string{
				jobNameLabel: "work-gate-2", batchv1.ControllerUidLabel: uid,
			}},
			Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{
				Name: workerContainer,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason: reason, Message: message,
				}},
			}}},
		}
	}
	// The stray pod sorts first in the fake client's list, so a dropped
	// selector would answer with its reason.
	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(
		waiting("work-gate-2-a", "uid-deleted", "CrashLoopBackOff", "back-off restarting failed container"),
		waiting("work-gate-2-b", "uid-current", "ImagePullBackOff", `Back-off pulling image "runner:missing"`),
	).Build()
	r := &MigrationReconciler{Client: c, Scheme: scheme}

	got := r.podWaitDetail(context.Background(), testNS, client.MatchingLabels{batchv1.ControllerUidLabel: "uid-current"})
	if want := `ImagePullBackOff: Back-off pulling image "runner:missing"`; got != want {
		t.Errorf("podWaitDetail = %q, want %q", got, want)
	}
}

// TestBuildJob_FailOnForeignKeyViolation checks the strict flag reaches the
// worker as an environment variable, and only when it is set.
func TestBuildJob_FailOnForeignKeyViolation(t *testing.T) {
	for name, tc := range map[string]struct{ set, want bool }{
		"tolerate by default": {false, false},
		"strict":              {true, true},
	} {
		t.Run(name, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.FailOnForeignKeyViolation = tc.set
			job, err := buildJob(m, "img", 1)
			if err != nil {
				t.Fatal(err)
			}
			got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGCOPYDB_FAIL_ON_FK_VIOLATION")
			if (got == "true") != tc.want {
				t.Fatalf("PGCOPYDB_FAIL_ON_FK_VIOLATION = %q, want set = %v", got, tc.want)
			}
		})
	}
}

// TestJobs_FailOnForeignKeyViolationOnlyOnWorker pins that the flag reaches no
// other Job: only the worker restores the post-data section.
func TestJobs_FailOnForeignKeyViolationOnlyOnWorker(t *testing.T) {
	m := reownMigration()
	m.Spec.Clone.FailOnForeignKeyViolation = true
	for name, tc := range map[string]struct {
		build func() (*batchv1.Job, error)
		want  bool
	}{
		jobKindWorker:    {func() (*batchv1.Job, error) { return buildJob(m, "img", 1) }, true},
		jobKindPreflight: {func() (*batchv1.Job, error) { return buildPreflightJob(m, "img") }, false},
		jobKindGate:      {func() (*batchv1.Job, error) { return buildGateJob(m, "img", 2) }, false},
		jobKindCleanup:   {func() (*batchv1.Job, error) { return buildCleanupJob(m, "img") }, false},
		jobKindVerify:    {func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", "") }, false},
		jobKindCatalog:   {func() (*batchv1.Job, error) { return buildCatalogJob(m, "img", "") }, false},
		jobKindCompare:   {func() (*batchv1.Job, error) { return buildCompareJob(m, "img", compareSchema) }, false},
		jobKindReown:     {func() (*batchv1.Job, error) { return buildReownJob(m, "img") }, false},
	} {
		job, err := tc.build()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGCOPYDB_FAIL_ON_FK_VIOLATION")
		if (got != "") != tc.want {
			t.Errorf("%s: PGCOPYDB_FAIL_ON_FK_VIOLATION = %q, want set = %v", name, got, tc.want)
		}
	}
}

// TestPreflightScriptFor_SkipFKValidation pins the opt-in probe on every path:
// after the target connectivity check, before the pg_restore gate, and nothing
// else. Without the probe a pinned old runner refuses the argv mid-run.
func TestPreflightScriptFor_SkipFKValidation(t *testing.T) {
	for _, all := range []bool{false, true} {
		for _, dry := range []bool{false, true} {
			m := passwordMigration()
			m.Spec.Clone.AllDatabases = all
			m.Spec.DryRun = dry
			off := preflightScriptFor(m)
			if strings.Contains(off, pgcopydb.SkipFKValidationFlag) {
				t.Fatalf("allDatabases=%v dryRun=%v: the probe needs the entry:\n%s", all, dry, off)
			}
			// Another entry alone must not pull the probe in.
			m.Spec.Clone.Skip = []v1beta1.SkipOption{"dbProperties"}
			if other := preflightScriptFor(m); strings.Contains(other, pgcopydb.SkipFKValidationFlag) {
				t.Fatalf("allDatabases=%v dryRun=%v: another skip entry pulled the probe in:\n%s", all, dry, other)
			}
			m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
			on := preflightScriptFor(m)
			if !strings.Contains(on, skipFKValidationBlock) {
				t.Fatalf("allDatabases=%v dryRun=%v: probe missing:\n%s", all, dry, on)
			}
			mustPrecede(t, on, "echo \"ok: connectivity target\"", pgcopydb.SkipFKValidationFlag)
			mustPrecede(t, on, pgcopydb.SkipFKValidationFlag, restoreMajorOK)
			if strings.Replace(on, skipFKValidationBlock, "", 1) != off {
				t.Fatalf("allDatabases=%v dryRun=%v: the probe must be the only difference", all, dry)
			}
		}
	}
}

// TestPreflightScript_SkipFKValidation runs the probe against the help a
// runner's pgcopydb prints. The flag name alone decides: the help sentence is
// prose and would make every reword block every run.
func TestPreflightScript_SkipFKValidation(t *testing.T) {
	run := followPreflightHarness(t)
	m := passwordMigration()
	m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
	script := preflightScriptFor(m)
	// The extension probe stops on an earlier note; without it the script runs
	// to the footer, which prints the note again.
	m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation, "extensions"}
	toFooter := preflightScriptFor(m)
	const (
		accepted  = "ok: runner pgcopydb accepts " + pgcopydb.SkipFKValidationFlag
		restoreOK = restoreMajorOK + "16 support source major 16 and target major 16"
		before    = "  --skip-db-properties          Skip copying ALTER DATABASE SET properties\n"
		after     = "  --requirements <filename>     List extensions requirements\n"
		forkHelp  = "  --skip-fk-validation          Create foreign keys NOT VALID, copied rows stay unchecked\n"
		failure   = "preflight: spec.clone.skip foreignKeyValidation needs foreign key validation skip support," +
			" and the pgcopydb in runner image img:pinned lacks it (pgcopydb clone --help does not list" +
			" --skip-fk-validation); remove the spec.runner.image pin, or recreate the Migration without" +
			" the foreignKeyValidation skip entry"
	)
	t.Run("the fork's help line passes", func(t *testing.T) {
		for _, s := range []string{script, toFooter} {
			out, code, _ := run(t, s, "", "PGCOPYDB_STUB_HELP="+before+forkHelp+after)
			if code != 0 || !strings.Contains(out, accepted) || !strings.Contains(out, restoreOK) ||
				!strings.Contains(out, preflightAllChecksPassed) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		}
	})
	t.Run("another wording of the same flag still passes", func(t *testing.T) {
		help := before + "  --skip-fk-validation          Add foreign keys NOT VALID\n" + after
		out, code, _ := run(t, script, "", "PGCOPYDB_STUB_HELP="+help)
		if code != 0 || !strings.Contains(out, accepted) {
			t.Fatalf("code=%d out:\n%s", code, out)
		}
	})
	for _, tc := range []struct{ name, help, exit string }{
		{"a runner that does not list the flag fails", before + after, "0"},
		// A shorter flag of a similar name must not read as this one.
		{"a flag that only starts alike fails", before + "  --skip-fk-valid               Something else\n" + after, "0"},
		{"a runner with no pgcopydb at all fails", "", "127"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := []string{"PGCOPYDB_STUB_HELP=" + tc.help, "PGCOPYDB_STUB_EXIT=" + tc.exit, "PREFLIGHT_RUNNER_IMAGE=img:pinned"}
			out, code, _ := run(t, script, "", env...)
			if code != 1 || !strings.Contains(out, failure) || strings.Contains(out, accepted) ||
				!strings.Contains(out, restoreOK) || !strings.Contains(out, extensionAvailableOK) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
			out, code, _ = run(t, toFooter, "", env...)
			if code != 1 || !strings.Contains(out, "preflight failed:\n"+failure) || strings.Contains(out, accepted) ||
				!strings.Contains(out, restoreOK) {
				t.Fatalf("code=%d out:\n%s", code, out)
			}
		})
	}
}

// TestBuildCleanupJob_WritesOnReadOnlySource: a cutover that makes the source
// read-only must not leave the slot and publication behind, so every cleanup
// shape opens its sessions with read-write transactions by default.
func TestBuildCleanupJob_WritesOnReadOnlySource(t *testing.T) {
	plain := passwordMigration()
	workers := passwordMigration()
	workers.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: pgoutputPlugin, WalWorkers: 3}
	for name, m := range map[string]*v1beta1.Migration{
		"plain":          plain,
		"wal workers":    workers,
		"partial tables": partialTableMigration(),
	} {
		job, err := buildCleanupJob(m, testRunnerImage)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := envValue(job.Spec.Template.Spec.Containers[0].Env, "PGOPTIONS"); got != cleanupPGOptions {
			t.Errorf("%s: cleanup PGOPTIONS = %q, want %q", name, got, cleanupPGOptions)
		}
	}
}
