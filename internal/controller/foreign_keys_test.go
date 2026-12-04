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
	"errors"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
)

// fkReportPath is where the bundled pgcopydb writes its report, relative to
// the work directory the operator passes as --dir.
const fkReportPath = pgcopydb.WorkDir + "/schema/fkeys-violated.json"

// fkSummaryTail is a worker log tail whose last line is pgcopydb's summary,
// as the runner logs it with PGCOPYDB_LOG_JSON=on.
func fkSummaryTail(notValid, notCreated int) string {
	return `{"error_severity":"INFO","message":"STEP 8: restore the post-data section to the target database"}` + "\n" +
		fmt.Sprintf(`{"error_severity":"WARN","message":"Foreign keys violated by rows of the target: `+
			`%d created NOT VALID, %d not created, see \"%s\"; fix those rows, then run ALTER TABLE ... VALIDATE CONSTRAINT"}`,
			notValid, notCreated, fkReportPath) + "\n"
}

// fkNotCreatedLogLine is the fork's ERROR report of one foreign key it left
// off the target, in the runner's JSON form. The list name is pg_restore's:
// schema, table, constraint and owner, space separated.
var fkNotCreatedLogLine = `{"error_severity":"ERROR","message":"` + pgcopydb.ForeignKeyNotCreatedPrefix +
	`fkv pt pt_parent_fk postgres, see \"` + fkReportPath + `\""}` + "\n"

// fkStreamTail is the same summary in the timestamped stream the follow path
// scans, behind the marker that ends the base copy.
func fkStreamTail(notValid, notCreated int) string {
	return copyingLine + cloneDoneLine + workerLogStamp +
		fmt.Sprintf(`{"error_severity":"WARN","message":"Foreign keys violated by rows of the target: `+
			`%d created NOT VALID, %d not created, see \"%s\"; fix those rows, then run ALTER TABLE ... VALIDATE CONSTRAINT"}`,
			notValid, notCreated, fkReportPath) + "\n"
}

// fkNotes keeps the ForeignKeysViolated events of one phase.
func fkNotes(rec *events.FakeRecorder) []string {
	GinkgoHelper()
	var out []string
	for _, note := range drainEvents(rec) {
		if strings.Contains(note, v1beta1.ConditionForeignKeysViolated) {
			out = append(out, note)
		}
	}
	return out
}

func fkCondition(m *v1beta1.Migration) *metav1.Condition {
	GinkgoHelper()
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysViolated)
	Expect(c).NotTo(BeNil(), "the ForeignKeysViolated condition is absent")
	return c
}

var _ = Describe("Migration Controller foreign keys the target violates", func() {
	ctx := context.Background()

	// fkReconciler is a reconciler whose events a spec can count.
	fkReconciler := func(logs *fakeLogs) (*MigrationReconciler, *events.FakeRecorder) {
		rec := events.NewFakeRecorder(100)
		r := newReconciler()
		r.Recorder = rec
		r.Logs = logs
		return r, rec
	}

	It("records a tolerated violation, warns once, and still completes", func() {
		const name = "mig-fk-tolerated"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkSummaryTail(2, 1)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)
		reads := logs.calls

		m := reconcileAndGet(ctx, r, name)
		fk := m.Status.ForeignKeysViolated
		Expect(fk).NotTo(BeNil())
		Expect(fk.NotValid).To(Equal(int32(2)))
		Expect(fk.NotCreated).To(Equal(int32(1)))
		Expect(fk.Attempt).To(Equal(int32(1)))
		Expect(fk.Report).To(Equal(fkReportPath))
		Expect(fk.ObservedAt).NotTo(BeNil())

		c := fkCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonTargetRowsViolate))
		Expect(c.Message).To(ContainSubstring("NOT VALID"))
		Expect(c.Message).To(ContainSubstring("not on the target at all"))
		Expect(c.Message).To(ContainSubstring(fkReportPath))

		// The violation is orthogonal to the clone's outcome.
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete)).To(BeTrue())
		Expect(fkNotes(rec)).To(HaveLen(1))
		Expect(logs.calls).To(Equal(reads+1), "the success path reads the worker log exactly once")
		Expect(logs.gotLines).To(Equal(int64(verifyLogTail)))

		// A later pass neither reads the log again nor warns again.
		reads = logs.calls
		m = reconcileAndGet(ctx, r, name)
		Expect(logs.calls).To(Equal(reads))
		Expect(fkNotes(rec)).To(BeEmpty())
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
	})

	It("reports the log, not the target, when no summary was logged", func() {
		const name = "mig-fk-quiet"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{
			name + "-run-1": `{"error_severity":"INFO","message":"All step are now done"}` + "\n",
		}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		c := fkCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonNoViolationReported))
		Expect(m.Status.ForeignKeysViolated).To(BeNil())
		Expect(fkNotes(rec)).To(BeEmpty(), "a quiet run earns no event")
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
	})

	It("reports no violation when the summary counts none", func() {
		const name = "mig-fk-zero"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkSummaryTail(0, 0)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)

		// pgcopydb logs the summary only when it tolerated something, so this
		// shape is not expected. The parser stays honest and the controller
		// decides: zero counts describe no violated foreign key.
		m := reconcileAndGet(ctx, r, name)
		c := fkCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonNoViolationReported))
		Expect(m.Status.ForeignKeysViolated).To(BeNil())
		Expect(fkNotes(rec)).To(BeEmpty())
	})

	It("leaves the condition absent when the worker log is unreadable", func() {
		const name = "mig-fk-unreadable"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{err: errors.New("pod gone")}
		r, _ := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)

		m := reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysViolated)).To(BeNil(),
			"a failed read must not read as no violation")
		Expect(m.Status.ForeignKeysViolated).To(BeNil())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted),
			"an unreadable log must not hold a finished clone")
	})

	It("names only the outcomes the summary counts", func() {
		const name = "mig-fk-not-valid-only"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkSummaryTail(3, 0)}}
		r, _ := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)

		m := reconcileAndGet(ctx, r, name)
		c := fkCondition(m)
		Expect(c.Message).To(ContainSubstring("3 were created NOT VALID"))
		Expect(c.Message).NotTo(ContainSubstring("not on the target at all"))
		Expect(m.Status.ForeignKeysViolated.NotCreated).To(BeZero())
	})

	It("reads the summary off the follow stream and does not read it again", func() {
		const name = "mig-fk-follow"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: v1beta1.PluginPGOutput}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		logs := &fakeLogs{tsOut: fkStreamTail(1, 2)}
		r, rec := fkReconciler(logs)
		r.Sentinel = &fakeSentinel{}
		r.Progress = &fakeProgress{}
		passGate(ctx, r, name)
		drainEvents(rec)

		// One observation of the running worker: the stream carries the summary.
		m = reconcileAndGet(ctx, r, name)
		fk := m.Status.ForeignKeysViolated
		Expect(fk).NotTo(BeNil())
		Expect(fk.NotValid).To(Equal(int32(1)))
		Expect(fk.NotCreated).To(Equal(int32(2)))
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(fkNotes(rec)).To(HaveLen(1))

		// The exit-0 pass finds the condition and reads no tail.
		reads := logs.calls
		finishJob(ctx, name+"-run-1", true)
		m = reconcileAndGet(ctx, r, name)
		Expect(logs.calls).To(Equal(reads))
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(fkNotes(rec)).To(BeEmpty())
	})

	It("fails for good when pgcopydb could not create a foreign key", func() {
		const name = "mig-fk-not-created"
		defer removeMigration(ctx, name)
		mig := validMigration(name)
		mig.Spec.BackoffLimit = 2
		Expect(k8sClient.Create(ctx, mig)).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{
			name + "-run-1": fkSummaryTail(0, 1) + fkNotCreatedLogLine,
		}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", false)
		drainEvents(rec)

		// pgcopydb did all its work and then exited 122. A resume reads the
		// same report file and ends the same way, so the budget buys nothing.
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed).NotTo(BeNil())
		Expect(failed.Status).To(Equal(metav1.ConditionTrue))
		Expect(failed.Reason).To(Equal(reasonForeignKeyNotCreated))
		Expect(failed.Message).To(ContainSubstring("pt_parent_fk"))
		Expect(failed.Message).To(ContainSubstring("PostgreSQL 18"))
		// The source holds the rows, so the operator's usual escape is not one.
		Expect(failed.Message).To(ContainSubstring("Starting over copies the same rows again"))
		Expect(m.Status.RetryGate).To(BeNil(), "a terminal cause never reaches the retry gate")
		Expect(m.Status.Attempts).To(Equal(int32(1)))

		// The observation still runs: the counts and the condition are there.
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(m.Status.ForeignKeysViolated.NotCreated).To(Equal(int32(1)))
	})

	It("keeps a failed attempt's violation while a later attempt reports none", func() {
		const name = "mig-fk-retry"
		defer removeMigration(ctx, name)
		mig := validMigration(name)
		mig.Spec.BackoffLimit = 2
		Expect(k8sClient.Create(ctx, mig)).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkSummaryTail(2, 0)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", false)
		drainEvents(rec)

		// The attempt that tolerated post-data died afterwards: the constraints
		// stay on the target, and the next attempt does not repeat post-data.
		m := reconcileAndGet(ctx, r, name)
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(m.Status.ForeignKeysViolated.Attempt).To(Equal(int32(1)))
		Expect(fkNotes(rec)).To(HaveLen(1))
		Expect(m.Status.RetryGate).NotTo(BeNil())
		Expect(m.Status.RetryGate.FailedAttempt).To(Equal(int32(1)))
		Expect(m.Status.Attempts).To(Equal(int32(1)))
		Expect(m.Status.ExemptAttempts).To(BeZero())
		Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed))
		transition := fkCondition(m).LastTransitionTime

		// Attempt 2 resumes and reports nothing, because pgcopydb skips a
		// constraint that already exists. That is no repair.
		m = passRetryGate(ctx, r, name)
		Expect(m.Status.Attempts).To(Equal(int32(2)))
		logs.byJob[name+"-run-2"] = fkSummaryTail(0, 0)
		finishJob(ctx, name+"-run-2", false)
		drainEvents(rec)
		m = reconcileAndGet(ctx, r, name)

		c := fkCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonTargetRowsViolate))
		Expect(c.LastTransitionTime).To(Equal(transition))
		Expect(m.Status.ForeignKeysViolated.Attempt).To(Equal(int32(1)))
		Expect(m.Status.ForeignKeysViolated.NotValid).To(Equal(int32(2)))
		Expect(fkNotes(rec)).To(BeEmpty())
	})
})
