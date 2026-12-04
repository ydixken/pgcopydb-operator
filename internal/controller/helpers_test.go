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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/progress"
)

func TestTruncate(t *testing.T) {
	cases := []struct {
		in   string
		n    int
		want string
	}{
		{"", 5, ""},
		{"short", 10, "short"},
		{"exact", 5, "exact"},
		{"overflowing", 4, "over..."},
	}
	for _, tc := range cases {
		if got := truncate(tc.in, tc.n); got != tc.want {
			t.Errorf("truncate(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
	}
}

// The refusal names the tables the sample found empty on the target, says
// nothing about names when the sampler carried none, and cuts a long list to
// what an event can carry. The names are the one thing that tells an operator
// which table to look at: a count alone once sent an investigation looking
// for an empty table that a short one would have read the same as.
func TestConfirmBaseCopy_NamesTheTables(t *testing.T) {
	long := strings.Repeat("public.t, ", 100)
	for name, tc := range map[string]struct {
		owed, want, wantAbsent string
	}{
		"named":   {owed: "public.documents, public.orders", want: "none on the target: public.documents, public.orders; the copy"},
		"unnamed": {owed: "", want: "none on the target; the copy"},
		"long":    {owed: long, want: "...; the copy", wantAbsent: long},
	} {
		t.Run(name, func(t *testing.T) {
			r := &MigrationReconciler{Recorder: events.NewFakeRecorder(10)}
			m := &v1beta1.Migration{}
			if r.confirmBaseCopy(m, &progress.RelationCounts{TablesTotal: 57, TablesDone: 55, EmptyOnTarget: tc.owed}) {
				t.Fatal("a sample owing tables confirmed the base copy")
			}
			c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
			if c == nil || c.Reason != reasonTablesEmptyOnTarget {
				t.Fatalf("condition = %+v, want reason %s", c, reasonTablesEmptyOnTarget)
			}
			if !strings.Contains(c.Message, "2 of 57") || !strings.Contains(c.Message, tc.want) {
				t.Fatalf("message = %q, want it to carry %q", c.Message, tc.want)
			}
			if tc.wantAbsent != "" && strings.Contains(c.Message, tc.wantAbsent) {
				t.Fatalf("message carries the whole list, %d bytes", len(c.Message))
			}
		})
	}
}

// Only an exact excludeTableData entry exempts a table. The rest stay owed, so the
// base-copy gate never opens on a table that was meant to receive rows.
func TestSkippedDataDone(t *testing.T) {
	const sessions, pattern, dotted, split = "app.sessions", "app.~sessions", "a.b.c", "app.sessions, app.x, y"
	for name, tc := range map[string]struct {
		skip, owed, remain string
		done, wantDone     int64
	}{
		"exact entry":      {sessions, sessions + ", " + appOrders, appOrders, 55, 56},
		"pattern entry":    {pattern, pattern, pattern, 56, 56},
		"dotted name":      {dotted, dotted, dotted, 56, 56},
		"list off count":   {sessions, split, split, 55, 55},
		"no data excluded": {"", sessions, sessions, 56, 56},
	} {
		t.Run(name, func(t *testing.T) {
			m := &v1beta1.Migration{}
			if tc.skip != "" {
				m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeTableData: []string{tc.skip}}
			}
			in := &progress.RelationCounts{TablesTotal: 57, TablesDone: tc.done, EmptyOnTarget: tc.owed}
			got := skippedDataDone(m, in)
			if got.TablesDone != tc.wantDone || got.EmptyOnTarget != tc.remain {
				t.Fatalf("got %d done owing %q, want %d owing %q", got.TablesDone, got.EmptyOnTarget, tc.wantDone, tc.remain)
			}
			if in.TablesDone != tc.done || in.EmptyOnTarget != tc.owed {
				t.Fatal("the sampler's own sample was changed")
			}
		})
	}
}

// Every path into Failed ends a hold; a Migration that never held gains no RetryHeld.
func TestFail_EndsRetryHold(t *testing.T) {
	r := &MigrationReconciler{Recorder: events.NewFakeRecorder(10)}
	held := &v1beta1.Migration{}
	meta.SetStatusCondition(&held.Status.Conditions, metav1.Condition{
		Type: v1beta1.ConditionRetryHeld, Status: metav1.ConditionTrue, Reason: reasonSessionsRemain, Message: "pid=4242",
	})
	r.fail(held, "InvalidSpec", "Validate", "target: host is required")
	if c := meta.FindStatusCondition(held.Status.Conditions, v1beta1.ConditionRetryHeld); c == nil ||
		c.Status != metav1.ConditionFalse || c.Reason != reasonHoldMigrationFailed {
		t.Fatalf("RetryHeld = %+v, want False/%s", c, reasonHoldMigrationFailed)
	}

	never := &v1beta1.Migration{}
	r.fail(never, "InvalidSpec", "Validate", "target: host is required")
	if !meta.IsStatusConditionTrue(never.Status.Conditions, v1beta1.ConditionFailed) {
		t.Fatal("fail() set no Failed condition")
	}
	if c := meta.FindStatusCondition(never.Status.Conditions, v1beta1.ConditionRetryHeld); c != nil {
		t.Fatalf("a Migration that never held gained RetryHeld %+v", c)
	}
}

// defaultFailureMsg is failureReason's fallback; a test-local copy so a
// reworded fallback fails here.
const defaultFailureMsg = "worker Job failed"

func jobWithConditions(conds ...batchv1.JobCondition) *batchv1.Job {
	return &batchv1.Job{Status: batchv1.JobStatus{Conditions: conds}}
}

func TestFailureReason(t *testing.T) {
	cases := []struct {
		name string
		job  *batchv1.Job
		want string
	}{
		{"message wins", jobWithConditions(batchv1.JobCondition{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
			Reason: "BackoffLimitExceeded", Message: "pod backoff limit exceeded",
		}), "pod backoff limit exceeded"},
		{"reason backs an empty message", jobWithConditions(batchv1.JobCondition{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded",
		}), "DeadlineExceeded"},
		{"false failed condition is ignored", jobWithConditions(batchv1.JobCondition{
			Type: batchv1.JobFailed, Status: corev1.ConditionFalse, Message: "stale",
		}), defaultFailureMsg},
		{"no conditions", jobWithConditions(), defaultFailureMsg},
	}
	for _, tc := range cases {
		if got := failureReason(tc.job); got != tc.want {
			t.Errorf("%s: failureReason = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The preflight log retry is measured from the Failed condition alone: a
// FailureTarget or the Job's creation would start the window at the wrong time.
func TestJobFailedAt(t *testing.T) {
	created := time.Date(2026, 10, 6, 2, 0, 0, 0, time.UTC)
	failedAt := created.Add(time.Hour)
	cases := []struct {
		name string
		cond []batchv1.JobCondition
		want time.Time
	}{
		{"failed", []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(created.Add(time.Minute))},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(failedAt)},
		}, failedAt},
		{"failure target only", []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(failedAt)},
		}, time.Time{}},
		{"failed false", []batchv1.JobCondition{
			{Type: batchv1.JobFailed, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(failedAt)},
		}, time.Time{}},
		{"no conditions", nil, time.Time{}},
	}
	for _, tc := range cases {
		job := jobWithConditions(tc.cond...)
		job.CreationTimestamp = metav1.NewTime(created)
		if got := jobFailedAt(job); !got.Equal(tc.want) {
			t.Errorf("%s: jobFailedAt = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestJobFinished(t *testing.T) {
	cases := []struct {
		name     string
		job      *batchv1.Job
		done, ok bool
	}{
		{"complete", jobWithConditions(batchv1.JobCondition{
			Type: batchv1.JobComplete, Status: corev1.ConditionTrue,
		}), true, true},
		{"failed", jobWithConditions(batchv1.JobCondition{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
		}), true, false},
		{"running", jobWithConditions(), false, false},
		{"false terminal conditions do not finish", jobWithConditions(
			batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionFalse},
			batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionFalse},
		), false, false},
		{"non-terminal condition types do not finish", jobWithConditions(
			batchv1.JobCondition{Type: batchv1.JobSuspended, Status: corev1.ConditionTrue},
		), false, false},
	}
	for _, tc := range cases {
		done, ok := jobFinished(tc.job)
		if done != tc.done || ok != tc.ok {
			t.Errorf("%s: jobFinished = (%v, %v), want (%v, %v)", tc.name, done, ok, tc.done, tc.ok)
		}
	}
}

// TestBuildJob_RunnerImage pins the image resolution order: spec.runner.image
// overrides the operator default, and every derived Job honors it.
// Names for the non-worker Jobs, so the table keys are not bare literals.
const (
	jobKindWorker    = "worker"
	jobKindCleanup   = "cleanup"
	jobKindVerify    = "verify"
	jobKindPreflight = "preflight"
	jobKindRehearsal = "rehearsal"
	jobKindGate      = "retry gate"
	jobKindCatalog   = "catalog"
	jobKindCompare   = "compare schema"
	jobKindReown     = "reown"
)

// The worker default must not leak onto the other Jobs. buildJob, cleanup,
// verify and preflight all come out of jobSkeleton, but only the worker copies
// data: a cleanup that runs one pg_drop_replication_slot must not need a copy
// worker's cores to be schedulable, or a busy cluster leaves the slot behind
// on the source.
func TestBuildJob_WorkerDefaultDoesNotLeakToOtherJobs(t *testing.T) {
	m := passwordMigration()

	worker, err := buildJob(m, "img", 1)
	if err != nil {
		t.Fatal(err)
	}
	cpu := worker.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu()
	if cpu.IsZero() {
		t.Fatal("worker Job requests no cpu; the worker default did not apply")
	}

	for name, build := range map[string]func() (*batchv1.Job, error){
		jobKindCleanup: func() (*batchv1.Job, error) { return buildCleanupJob(m, "img") },
		jobKindVerify:  func() (*batchv1.Job, error) { return buildVerifyJob(m, "img", "") },
	} {
		job, err := build()
		if err != nil {
			t.Fatal(err)
		}
		got := job.Spec.Template.Spec.Containers[0].Resources
		if len(got.Requests) != 0 {
			t.Errorf("%s Job requests %v; it does no copying and the Migration set nothing", name, got.Requests)
		}
	}

	// What the Migration does ask for still reaches every Job; only the gate probe caps cpu and
	// memory (TestBuildGateJobResources).
	m.Spec.Runner.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
	}
	cleanup, err := buildCleanupJob(m, "img")
	if err != nil {
		t.Fatal(err)
	}
	if got := cleanup.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu(); got.String() != "250m" {
		t.Errorf("cleanup cpu = %s, want the Migration's 250m", got.String())
	}
}

func TestBuildJob_RunnerImage(t *testing.T) {
	m := passwordMigration()
	job, err := buildJob(m, "default:img", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := job.Spec.Template.Spec.Containers[0].Image; got != "default:img" {
		t.Fatalf("default image = %q", got)
	}

	m.Spec.Runner.Image = "custom/runner:v9"
	for name, build := range map[string]func() (*batchv1.Job, error){
		jobKindWorker:    func() (*batchv1.Job, error) { return buildJob(m, "default:img", 1) },
		jobKindCleanup:   func() (*batchv1.Job, error) { return buildCleanupJob(m, "default:img") },
		jobKindVerify:    func() (*batchv1.Job, error) { return buildVerifyJob(m, "default:img", "") },
		jobKindRehearsal: func() (*batchv1.Job, error) { return buildRehearsalJob(m, "default:img", 1) },
	} {
		job, err := build()
		if err != nil {
			t.Fatal(err)
		}
		if got := job.Spec.Template.Spec.Containers[0].Image; got != "custom/runner:v9" {
			t.Errorf("%s Job image = %q, want the spec override", name, got)
		}
	}
}

// TestBuildJob_InvalidSpec pins that a connection the materializer rejects
// fails the worker build on either side: this error is what flips the
// Validated condition to InvalidSpec.
func TestBuildJob_InvalidSpec(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*v1beta1.Migration)
		wantErr string
	}{
		{"source neither inline nor URI", func(m *v1beta1.Migration) { m.Spec.Source.Host, m.Spec.Source.Username = "", "" }, "source"},
		{"target without host", func(m *v1beta1.Migration) { m.Spec.Target.Host = "" }, "target"},
		{
			"synchronousCommit on the source",
			func(m *v1beta1.Migration) { m.Spec.Source.SynchronousCommit = v1beta1.SynchronousCommitLocal },
			"source: synchronousCommit applies to the target only",
		},
		{
			"synchronousCommit with a target uriSecretRef",
			func(m *v1beta1.Migration) {
				m.Spec.Target = uriSecretRefTarget()
				m.Spec.Target.SynchronousCommit = v1beta1.SynchronousCommitLocal
			},
			"target: synchronousCommit cannot be combined with uriSecretRef",
		},
	} {
		m := passwordMigration()
		tc.mutate(m)
		if _, err := buildJob(m, "img", 1); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: want an error containing %q, got %v", tc.name, tc.wantErr, err)
		}
	}
}
