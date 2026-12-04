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

// fkNotes keeps the ForeignKeysViolated events of one phase. It drains the
// recorder, so a spec that wants both kinds reads once with fkNotesIn.
func fkNotes(rec *events.FakeRecorder) []string {
	GinkgoHelper()
	return fkNotesIn(drainEvents(rec), v1beta1.ConditionForeignKeysViolated)
}

// fkNotesIn keeps the events of one condition. ForeignKeysUnvalidated does not
// contain ForeignKeysViolated, so the two never pick up each other's notes.
func fkNotesIn(notes []string, condType string) []string {
	GinkgoHelper()
	var out []string
	for _, note := range notes {
		if strings.Contains(note, condType) {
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

// fkuReportPath is where the bundled pgcopydb lists the foreign keys it
// created without validation, relative to the work directory.
const fkuReportPath = pgcopydb.WorkDir + "/schema/fkeys-unvalidated.json"

// fkuSummaryTail is a worker log tail whose last line is the skip summary, as
// the runner logs it with PGCOPYDB_LOG_JSON=on.
func fkuSummaryTail(notValid, validated int) string {
	return `{"error_severity":"INFO","message":"STEP 8: restore the post-data section to the target database"}` + "\n" +
		fmt.Sprintf(`{"error_severity":"WARN","message":"Foreign keys created without validation: `+
			`%d created NOT VALID, %d validated because PostgreSQL refuses NOT VALID, see \"%s\""}`,
			notValid, validated, fkuReportPath) + "\n"
}

// fkuStreamTail is the same summary in the timestamped stream the follow path
// scans, behind the marker that ends the base copy.
func fkuStreamTail(notValid, validated int) string {
	return copyingLine + cloneDoneLine + workerLogStamp +
		fmt.Sprintf(`{"error_severity":"WARN","message":"Foreign keys created without validation: `+
			`%d created NOT VALID, %d validated because PostgreSQL refuses NOT VALID, see \"%s\""}`,
			notValid, validated, fkuReportPath) + "\n"
}

// fkuNotes keeps the ForeignKeysUnvalidated events of one phase, and drains
// the recorder like fkNotes.
func fkuNotes(rec *events.FakeRecorder) []string {
	GinkgoHelper()
	return fkNotesIn(drainEvents(rec), v1beta1.ConditionForeignKeysUnvalidated)
}

func fkuCondition(m *v1beta1.Migration) *metav1.Condition {
	GinkgoHelper()
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysUnvalidated)
	Expect(c).NotTo(BeNil(), "the ForeignKeysUnvalidated condition is absent")
	return c
}

var _ = Describe("Migration Controller foreign keys created without validation", func() {
	ctx := context.Background()

	fkReconciler := func(logs *fakeLogs) (*MigrationReconciler, *events.FakeRecorder) {
		rec := events.NewFakeRecorder(100)
		r := newReconciler()
		r.Recorder = rec
		r.Logs = logs
		return r, rec
	}

	// skipMigration asks post-data for the foreign keys without the scan.
	skipMigration := func(name string) *v1beta1.Migration {
		m := validMigration(name)
		m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
		return m
	}

	It("records the skip summary, warns once, and still completes", func() {
		const name = "mig-fku-tolerated"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, skipMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkuSummaryTail(7, 2)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		fk := m.Status.ForeignKeysUnvalidated
		Expect(fk).NotTo(BeNil())
		Expect(fk.NotValid).To(Equal(int32(7)))
		Expect(fk.Validated).To(Equal(int32(2)))
		Expect(fk.Attempt).To(Equal(int32(1)))
		Expect(fk.Report).To(Equal(fkuReportPath))
		Expect(fk.ObservedAt).NotTo(BeNil())

		c := fkuCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonForeignKeyValidationSkipped))
		Expect(c.Message).To(ContainSubstring("7 were created NOT VALID"))
		Expect(c.Message).To(ContainSubstring("2 were validated anyway"))
		Expect(c.Message).To(ContainSubstring("VALIDATE CONSTRAINT"))
		Expect(c.Message).To(ContainSubstring(fkuReportPath))

		// The skip is requested behaviour, so the clone still completes.
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(fkuNotes(rec)).To(HaveLen(1), "one note carries both counts")

		// A later pass neither reads the log again nor warns again.
		reads := logs.calls
		m = reconcileAndGet(ctx, r, name)
		Expect(logs.calls).To(Equal(reads))
		Expect(fkuNotes(rec)).To(BeEmpty())
		Expect(fkuCondition(m).Status).To(Equal(metav1.ConditionTrue))
	})

	It("names only the outcomes the summary counts", func() {
		const name = "mig-fku-not-valid-only"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, skipMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkuSummaryTail(4, 0)}}
		r, _ := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)

		m := reconcileAndGet(ctx, r, name)
		c := fkuCondition(m)
		Expect(c.Message).To(ContainSubstring("4 were created NOT VALID"))
		Expect(c.Message).NotTo(ContainSubstring("validated anyway"))
		Expect(m.Status.ForeignKeysUnvalidated.Validated).To(BeZero())
	})

	It("leaves the condition off a Migration that did not ask for the skip", func() {
		const name = "mig-fku-unasked"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{
			name + "-run-1": `{"error_severity":"INFO","message":"All step are now done"}` + "\n",
		}}
		r, _ := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)

		// Absence here means "not requested", which is why the spec gates it.
		m := reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysUnvalidated)).To(BeNil())
		Expect(m.Status.ForeignKeysUnvalidated).To(BeNil())
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionFalse),
			"the violation condition still reports on every Migration")
	})

	It("reports the log, not the target, when no summary was logged", func() {
		const name = "mig-fku-quiet"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, skipMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{
			name + "-run-1": `{"error_severity":"INFO","message":"All step are now done"}` + "\n",
		}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		c := fkuCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonNoUnvalidatedReported))
		Expect(c.Message).To(ContainSubstring("read pg_constraint on the target"))
		Expect(m.Status.ForeignKeysUnvalidated).To(BeNil())
		Expect(fkuNotes(rec)).To(BeEmpty(), "a quiet run earns no event")
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
	})

	It("reports none when the summary counts none", func() {
		const name = "mig-fku-zero"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, skipMigration(name))).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkuSummaryTail(0, 0)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		c := fkuCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonNoUnvalidatedReported))
		Expect(m.Status.ForeignKeysUnvalidated).To(BeNil())
		Expect(fkuNotes(rec)).To(BeEmpty())
	})

	It("leaves the condition absent when the worker log is unreadable", func() {
		const name = "mig-fku-unreadable"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, skipMigration(name))).To(Succeed())
		logs := &fakeLogs{err: errors.New("pod gone")}
		r, _ := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", true)

		m := reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysUnvalidated)).To(BeNil(),
			"a failed read must not read as a validated target")
		Expect(m.Status.ForeignKeysUnvalidated).To(BeNil())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
	})

	It("reads the summary off the follow stream and does not read it again", func() {
		const name = "mig-fku-follow"
		defer removeMigration(ctx, name)
		m := skipMigration(name)
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: v1beta1.PluginPGOutput}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		logs := &fakeLogs{tsOut: fkuStreamTail(3, 1)}
		r, rec := fkReconciler(logs)
		r.Sentinel = &fakeSentinel{}
		r.Progress = &fakeProgress{}
		passGate(ctx, r, name)
		drainEvents(rec)

		m = reconcileAndGet(ctx, r, name)
		fk := m.Status.ForeignKeysUnvalidated
		Expect(fk).NotTo(BeNil())
		Expect(fk.NotValid).To(Equal(int32(3)))
		Expect(fk.Validated).To(Equal(int32(1)))
		Expect(fkuCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(fkuNotes(rec)).To(HaveLen(1))

		// The worker exits 0 and the cutover runs. The stream still carries
		// the summary on every pass, and the condition absorbs it: one note,
		// one set of counts, whatever the stream repeats.
		finishJob(ctx, name+"-run-1", true)
		for range 3 {
			m = reconcileAndGet(ctx, r, name)
			c := fkuCondition(m)
			Expect(c.Status).To(Equal(metav1.ConditionTrue))
			Expect(c.Reason).To(Equal(reasonForeignKeyValidationSkipped))
			Expect(m.Status.ForeignKeysUnvalidated.NotValid).To(Equal(int32(3)))
			Expect(m.Status.ForeignKeysUnvalidated.Attempt).To(Equal(int32(1)))
			Expect(fkuNotes(rec)).To(BeEmpty())
		}
	})

	It("keeps both conditions when one run reports a violation too", func() {
		const name = "mig-fku-and-violated"
		defer removeMigration(ctx, name)
		mig := skipMigration(name)
		mig.Spec.BackoffLimit = 2
		Expect(k8sClient.Create(ctx, mig)).To(Succeed())
		// Skip mode plus a partitioned table before PostgreSQL 18 whose rows
		// really violate the key: pgcopydb writes both summaries and exits 122.
		logs := &fakeLogs{byJob: map[string]string{
			name + "-run-1": fkuSummaryTail(6, 1) + fkSummaryTail(0, 1) + fkNotCreatedLogLine,
		}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", false)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed).Reason).
			To(Equal(reasonForeignKeyNotCreated))

		// Neither observation overwrites the other: different conditions,
		// different status fields, different reports.
		Expect(fkuCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(fkCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(m.Status.ForeignKeysUnvalidated.NotValid).To(Equal(int32(6)))
		Expect(m.Status.ForeignKeysUnvalidated.Validated).To(Equal(int32(1)))
		Expect(m.Status.ForeignKeysUnvalidated.Report).To(Equal(fkuReportPath))
		Expect(m.Status.ForeignKeysViolated.NotValid).To(BeZero())
		Expect(m.Status.ForeignKeysViolated.NotCreated).To(Equal(int32(1)))
		Expect(m.Status.ForeignKeysViolated.Report).To(Equal(fkReportPath))
		notes := drainEvents(rec)
		Expect(fkNotesIn(notes, v1beta1.ConditionForeignKeysUnvalidated)).To(HaveLen(1))
		Expect(fkNotesIn(notes, v1beta1.ConditionForeignKeysViolated)).To(HaveLen(1))

		// Both stay absorbing, and a later pass repeats neither note.
		unvalidated, violated := fkuCondition(m).LastTransitionTime, fkCondition(m).LastTransitionTime
		m = reconcileAndGet(ctx, r, name)
		Expect(fkuCondition(m).LastTransitionTime).To(Equal(unvalidated))
		Expect(fkCondition(m).LastTransitionTime).To(Equal(violated))
		Expect(drainEvents(rec)).To(BeEmpty())
	})

	It("keeps the first attempt's summary when a resume reports the same keys", func() {
		const name = "mig-fku-retry"
		defer removeMigration(ctx, name)
		mig := skipMigration(name)
		mig.Spec.BackoffLimit = 2
		Expect(k8sClient.Create(ctx, mig)).To(Succeed())
		logs := &fakeLogs{byJob: map[string]string{name + "-run-1": fkuSummaryTail(5, 1)}}
		r, rec := fkReconciler(logs)
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", false)
		drainEvents(rec)

		m := reconcileAndGet(ctx, r, name)
		Expect(fkuCondition(m).Status).To(Equal(metav1.ConditionTrue))
		Expect(m.Status.ForeignKeysUnvalidated.Attempt).To(Equal(int32(1)))
		Expect(m.Status.ForeignKeysUnvalidated.Validated).To(Equal(int32(1)))
		Expect(fkuNotes(rec)).To(HaveLen(1))
		transition := fkuCondition(m).LastTransitionTime

		// Attempt 2 resumes and counts the keys the first attempt left, so the
		// first count describes the target. Its own validated count is zero: it
		// inherited that work and did none. The condition absorbs either way.
		m = passRetryGate(ctx, r, name)
		Expect(m.Status.Attempts).To(Equal(int32(2)))
		logs.byJob[name+"-run-2"] = fkuSummaryTail(5, 0)
		finishJob(ctx, name+"-run-2", false)
		drainEvents(rec)
		m = reconcileAndGet(ctx, r, name)

		c := fkuCondition(m)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonForeignKeyValidationSkipped))
		Expect(c.LastTransitionTime).To(Equal(transition))
		Expect(m.Status.ForeignKeysUnvalidated.Attempt).To(Equal(int32(1)),
			"the attempt that explains the counts stays the one that reported first")
		Expect(m.Status.ForeignKeysUnvalidated.NotValid).To(Equal(int32(5)))
		Expect(m.Status.ForeignKeysUnvalidated.Validated).To(Equal(int32(1)))
		Expect(fkuNotes(rec)).To(BeEmpty())
	})
})
