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
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
	"github.com/ydixken/pgcopydb-operator/internal/sentinel"
)

// jobFailedMsg is the canned failure message test helpers stamp on Jobs.
const jobFailedMsg = "pod failed"

// caughtUpLSN is the LSN specs park every sentinel field on to script a
// zero-lag stream.
const caughtUpLSN = "0/100"

const replacementPodUID = "replacement-pod"

// deletionDriveTimeout bounds the Eventually loops that drive multi-pass
// deletion flows; envtest passes are fast, this is generous.
const deletionDriveTimeout = 15 * time.Second

// fetchJob, finishJob, and removeMigration are the package-level Job and
// Migration helpers shared by every suite in this package.
func fetchJob(ctx context.Context, name string) *batchv1.Job {
	j := &batchv1.Job{}
	ExpectWithOffset(1, k8sClient.Get(ctx,
		types.NamespacedName{Name: name, Namespace: testNS}, j)).To(Succeed())
	return j
}

func finishJob(ctx context.Context, name string, succeeded bool) {
	GinkgoHelper()
	finishJobAt(ctx, name, succeeded, time.Now())
}

// finishJobAt is finishJob on a given clock: the retry gate compares a probe's finish with r.now.
func finishJobAt(ctx context.Context, name string, succeeded bool, at time.Time) {
	GinkgoHelper()
	j := fetchJob(ctx, name)
	now := metav1.NewTime(at)
	if j.Status.StartTime == nil {
		j.Status.StartTime = &now
	}
	if succeeded {
		j.Status.Succeeded = 1
		j.Status.CompletionTime = &now
		j.Status.Conditions = append(j.Status.Conditions,
			batchv1.JobCondition{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue},
			batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue})
	} else {
		j.Status.Failed = 1
		j.Status.Conditions = append(j.Status.Conditions,
			batchv1.JobCondition{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue,
				Reason: batchv1.JobReasonBackoffLimitExceeded, Message: jobFailedMsg},
			batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: now,
				Reason: batchv1.JobReasonBackoffLimitExceeded, Message: jobFailedMsg})
	}
	Expect(k8sClient.Status().Update(ctx, j)).To(Succeed())
}

func removeMigration(ctx context.Context, name string) {
	m := &v1beta1.Migration{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m); err == nil {
		_ = k8sClient.Delete(ctx, m)
	}
	sel := []client.DeleteAllOfOption{
		client.InNamespace(testNS),
		client.MatchingLabels(map[string]string{labelMigration: name}),
	}
	_ = k8sClient.DeleteAllOf(ctx, &batchv1.Job{}, sel...)
	_ = k8sClient.DeleteAllOf(ctx, &corev1.PersistentVolumeClaim{}, sel...)
	_ = k8sClient.DeleteAllOf(ctx, &corev1.ConfigMap{}, sel...)
}

// fakeSentinel scripts the sentinel the way envtest scripts Job status: tests
// set the state (or an error), the reconciler reads it. calls counts every
// exec (reads, endpos sets, and nudges); nudges counts the endpos nudges on
// their own, and slots records the slot list each read was given.
type fakeSentinel struct {
	mu        sync.Mutex
	state     *sentinel.State
	endposSet bool
	readErr   error
	setErr    error
	nudgeErr  error
	calls     int
	nudges    int
	sets      int
	slots     [][]string
}

func (f *fakeSentinel) Read(_ context.Context, _, _ string, slots []string) (*sentinel.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.slots = append(f.slots, slots)
	if f.readErr != nil {
		return nil, f.readErr
	}
	if f.state == nil {
		return nil, nil
	}
	s := *f.state
	return &s, nil
}

// SetEndposCurrent reports the frozen LSN and changes nothing a later Read
// will see. That is the shipped contract, which State's own doc states:
// endpos is never read back from the worker. A double that fed it back would
// certify the opposite, and the status carry-forward that replaced it could
// then be deleted with every spec still green.
func (f *fakeSentinel) SetEndposCurrent(_ context.Context, _, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.sets++
	if f.setErr != nil {
		return "", f.setErr
	}
	f.endposSet = true
	return f.state.SourceHead, nil
}

func (f *fakeSentinel) NudgeEndpos(_ context.Context, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.nudges++
	return f.nudgeErr
}

// setCount is how many times the operator asked for a cutover, which has to
// be once per migration however many passes run.
func (f *fakeSentinel) setCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sets
}

func (f *fakeSentinel) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeSentinel) nudgeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nudges
}

// failingPatchClient fails every Patch, so specs can prove a failed
// metadata write surfaces as an error instead of reading as success.
type failingPatchClient struct {
	client.Client
	err error
}

func (c failingPatchClient) Patch(context.Context, client.Object, client.Patch, ...client.PatchOption) error {
	return c.err
}

// fakeLogs scripts the pod-log reader the way fakeSentinel scripts the
// sentinel: tests choose what a pod "logged". out/err serve JobLogs, tsOut
// and tsErr serve the timestamped worker log stream used for follow checks.
type fakeLogs struct {
	out string
	err error
	// byJob replaces out for the Jobs it names.
	byJob map[string]string
	// byUID alone serves JobLogsByUID; a missing UID reads as a Job without pods.
	byUID              map[types.UID]string
	tsOut              string
	tsErr              error
	streamPodUID       types.UID
	streamCalls        int
	lastPreviousPodUID types.UID
	lastSince          *metav1.Time
	// gotLines records the last requested tail budget, so tests can prove
	// the success-path parse asks for the whole log.
	gotLines int64
	// calls counts JobLogs reads, so tests can prove a log is not read again.
	calls int
}

func (f *fakeLogs) JobLogs(_ context.Context, _, jobName string, lines int64) ([]byte, error) {
	f.gotLines = lines
	f.calls++
	if out, ok := f.byJob[jobName]; ok {
		return []byte(out), f.err
	}
	return []byte(f.out), f.err
}

func (f *fakeLogs) JobLogsByUID(_ context.Context, _ string, uid types.UID, _ int64) ([]byte, error) {
	out, ok := f.byUID[uid]
	if !ok {
		return nil, fmt.Errorf("no pods found for Job UID %s", uid)
	}
	return []byte(out), nil
}

func (f *fakeLogs) JobLogStream(
	_ context.Context,
	_, jobName string,
	_, previousPodUID types.UID,
	since *metav1.Time,
) (io.ReadCloser, types.UID, error) {
	f.streamCalls++
	f.lastPreviousPodUID = previousPodUID
	f.lastSince = since
	if f.tsErr != nil {
		return nil, "", f.tsErr
	}
	podUID := f.streamPodUID
	if podUID == "" {
		podUID = types.UID(jobName + "-pod")
	}
	return io.NopCloser(strings.NewReader(f.tsOut)), podUID, nil
}

// The worker log is where the operator reads the end of the base copy, so a
// follow spec that wants to reach the streaming phase has to script one.
const (
	workerLogStamp = "2026-08-09T10:00:00.000000000Z "
	copyingLine    = workerLogStamp +
		`{"error_severity":"INFO","message":"STEP 10: restore the post-data section to the target database"}` + "\n"
	cloneDoneLine = workerLogStamp +
		`{"error_severity":"INFO","message":"Updating the pgcopydb.sentinel to enable applying changes"}` + "\n"
)

func copyingLogs() *fakeLogs   { return &fakeLogs{tsOut: copyingLine} }
func cloneDoneLogs() *fakeLogs { return &fakeLogs{tsOut: copyingLine + cloneDoneLine} }

var _ = Describe("Migration Controller follow mode", func() {
	ctx := context.Background()

	followMigration := func(name string, mode v1beta1.CutoverMode) *v1beta1.Migration {
		m := validMigration(name)
		m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: "pgoutput"}
		m.Spec.Cutover = v1beta1.CutoverSpec{Mode: mode}
		return m
	}

	// followReconciler wires the scripted sentinel into a fresh reconciler;
	// passes then go through the shared reconcileAndGet.
	followReconciler := func(fake *fakeSentinel) *MigrationReconciler {
		r := newReconciler()
		r.Sentinel = fake
		r.Progress = &fakeProgress{}
		return r
	}

	// passPreflight drives a fresh follow migration through Pending and its gate.
	passPreflight := func(r *MigrationReconciler, name string) *v1beta1.Migration {
		GinkgoHelper()
		reconcileAndGet(ctx, r, name)
		m := reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", true)
		return m
	}

	It("walks preflight, streaming, caught-up, manual cutover, drain, and cleanup", func() {
		const name = "mig-follow-manual"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		logs := copyingLogs()
		r.Logs = logs
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		// Pass 1 persists Pending without creating resources or a finalizer.
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Finalizers).To(BeEmpty())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhasePending))

		// Pass 2 creates the preflight Job, not the worker.
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Finalizers).To(ContainElement(finalizerName))
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		Expect(fetchJob(ctx, name+"-preflight")).NotTo(BeNil())
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())

		finishJob(ctx, name+"-preflight", true)
		reconcileAndGet(ctx, r, name)
		job := fetchJob(ctx, name+"-run-1")
		args := strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
		Expect(args).To(ContainSubstring("--follow"))
		Expect(args).To(ContainSubstring("--slot-name"))

		// Base copy still running: the stream is watched and reported (psql,
		// no catalog), but nothing acts on it and no phase moves.
		fake.state = &sentinel.State{WriteLSN: "0/10", ReplayLSN: "0/0", SourceHead: "0/20"}
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(m.Status.Replication).NotTo(BeNil())
		Expect(m.Status.Replication.WriteLSN).To(Equal("0/10"))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionStreaming)).To(BeFalse())

		// The worker logs the end of the copy phase: only now does the
		// operator act on the stream.
		logs.tsOut += cloneDoneLine

		// Lag far above threshold: Streaming, not caught up.
		fake.state = &sentinel.State{WriteLSN: "0/40000000", ReplayLSN: "0/10000000", SourceHead: "0/48000000", Endpos: sentinel.ZeroLSN}
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionStreaming)).To(BeTrue())
		Expect(meta.IsStatusConditionFalse(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(m.Status.Replication).NotTo(BeNil())
		Expect(*m.Status.Replication.LagBytes).To(BeNumerically(">", int64(16<<20)))

		// Caught up, Manual, not approved: waiting. The first below-threshold
		// sample only arms the latch, so nothing moves until the second.
		fake.state = &sentinel.State{WriteLSN: "0/48000010", ReplayLSN: "0/48000000", SourceHead: "0/48000010", Endpos: sentinel.ZeroLSN}
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeFalse())
		m = confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCutoverPending))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(fake.endposSet).To(BeFalse())

		// Approval triggers the endpos, and the same pass nudges the stream:
		// on an idle source the drain only concludes once some WAL arrives,
		// so the operator emits a logical message right after setting endpos.
		m.Spec.Cutover.Approved = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		Expect(fake.endposSet).To(BeTrue())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		Expect(fake.nudgeCount()).To(Equal(1))

		// Every later CuttingOver pass while the worker still runs re-nudges,
		// and a failing nudge stays a debug line, never a reconcile failure.
		fake.nudgeErr = fmt.Errorf("exec transport down")
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		Expect(fake.nudgeCount()).To(Equal(2))
		fake.nudgeErr = nil

		// Worker drains and exits 0: exit code alone is not trusted, a
		// verify Job must first prove the drain (origin progress, or a
		// data compare when the origin alone cannot decide).
		finishJob(ctx, name+"-run-1", true)
		m = reconcileAndGet(ctx, r, name)
		verifyJob := fetchJob(ctx, name+"-verify")
		Expect(verifyJob.Spec.Template.Spec.Containers[0].Args[1]).To(ContainSubstring("pg_replication_origin_progress"))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverComplete)).To(BeFalse())

		// Verification passes: cutover completed, cleanup Job appears.
		finishJob(ctx, name+"-verify", true)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverComplete)).To(BeTrue())
		cleanupJob := fetchJob(ctx, name+"-cleanup")
		cleanupArgs := strings.Join(cleanupJob.Spec.Template.Spec.Containers[0].Args, " ")
		Expect(cleanupArgs).To(HavePrefix("stream cleanup --dir /work/pgcopydb"))
		// The slot and origin are passed explicitly so the migration's own
		// generated origin is dropped, not the default "pgcopydb".
		Expect(cleanupArgs).To(ContainSubstring("--slot-name "))
		Expect(cleanupArgs).To(ContainSubstring("--origin "))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete)).To(BeFalse())

		// Cleanup succeeds: Complete.
		finishJob(ctx, name+"-cleanup", true)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete)).To(BeTrue())
	})

	DescribeTable("keeps early manual approval waiting for usable low lag",
		func(name string, state *sentinel.State) {
			defer removeMigration(ctx, name)
			fake := &fakeSentinel{}
			r := followReconciler(fake)
			r.Logs = cloneDoneLogs()
			m := followMigration(name, v1beta1.CutoverManual)
			m.Spec.Cutover.Approved = true
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			passPreflight(r, name)
			reconcileAndGet(ctx, r, name)
			fake.state = state
			m = reconcileAndGet(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
			caughtUp := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp)
			Expect(caughtUp).NotTo(BeNil())
			Expect(caughtUp.Status).To(Equal(metav1.ConditionFalse))
			Expect(caughtUp.Reason).To(Equal(reasonLagging))
			Expect(m.Status.Replication).NotTo(BeNil())
			Expect(sentinel.EndposSet(m.Status.Replication.Endpos)).To(BeFalse())
			Expect(fake.setCount()).To(BeZero())
			Expect(fake.nudgeCount()).To(BeZero())
			Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).NotTo(ContainElement(ContainSubstring("CutoverStarted")))
		},
		Entry("high lag", "mig-early-high", &sentinel.State{WriteLSN: laggingWriteLSN, ReplayLSN: laggingReplayLSN, SourceHead: laggingHeadLSN}),
		Entry("missing replay", "mig-early-missing", &sentinel.State{WriteLSN: caughtUpLSN, SourceHead: caughtUpLSN}),
		Entry("malformed replay", "mig-early-malformed", &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: "invalid", SourceHead: caughtUpLSN}),
	)

	It("holds an approved cutover until the foreign key step leaves every key valid", func() {
		const name = "mig-fk-gate"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{state: &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}}
		r := followReconciler(fake)
		logs := cloneDoneLogs()
		logs.byJob = map[string]string{}
		r.Logs = logs
		m := followMigration(name, v1beta1.CutoverManual)
		m.Spec.Cutover.Approved = true
		m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
		m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		for range 4 {
			m = reconcileAndGet(ctx, r, name)
		}
		readyCondition := func() *metav1.Condition {
			return meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysReady)
		}

		// Caught up and approved, but the step runs: the stream stays open.
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
		Expect(fake.setCount()).To(BeZero())
		Expect(fetchJob(ctx, name+"-fkeys-1")).NotTo(BeNil())
		Expect(readyCondition().Reason).To(Equal(reasonForeignKeyStepRunning))

		// A violated key keeps the cutover closed and names the row.
		logs.byJob[name+"-fkeys-1"] = "FKUNIT\tviolated\tpublic.t.t_fk\tpublic.t\tDETAIL:  Key (r)=(7) is not present in table \"r\".\n" +
			"FKSUMMARY\t2\t1\t1\t0\t0"
		finishJob(ctx, name+"-fkeys-1", true)
		m = reconcileAndGet(ctx, r, name)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.ForeignKeyStep.Outcome).To(Equal(v1beta1.ForeignKeyStepCompleted))
		Expect(m.Status.ForeignKeyStep.Violated).To(Equal(int32(1)))
		Expect(m.Status.ForeignKeyStep.Problems).To(ConsistOf(HaveField("Detail", ContainSubstring("(r)=(7)"))))
		Expect(readyCondition().Reason).To(Equal(reasonForeignKeysNotValid))
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
		Expect(fake.setCount()).To(BeZero())

		// After the repair, a retry runs the step again; its clean run opens the cutover.
		m.Spec.ForeignKeys.Retry = 1
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.ForeignKeyStep.Run).To(Equal(int32(2)))
		Expect(fetchJob(ctx, name+"-fkeys-2")).NotTo(BeNil())
		logs.byJob[name+"-fkeys-2"] = "FKSUMMARY\t2\t2\t0\t0\t0"
		finishJob(ctx, name+"-fkeys-2", true)
		m = reconcileAndGet(ctx, r, name)
		m = reconcileAndGet(ctx, r, name)
		Expect(readyCondition().Status).To(Equal(metav1.ConditionTrue))
		Expect(fake.endposSet).To(BeTrue())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
	})

	It("arms early manual approval through clone and confirms catch-up before cutting over once", func() {
		const name = "mig-early-confirm"
		defer removeMigration(ctx, name)
		low := &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
		high := &sentinel.State{WriteLSN: laggingWriteLSN, ReplayLSN: laggingReplayLSN, SourceHead: laggingHeadLSN}
		fake := &fakeSentinel{state: low}
		r := followReconciler(fake)
		logs := copyingLogs()
		r.Logs = logs
		m := followMigration(name, v1beta1.CutoverManual)
		m.Spec.Cutover.Approved = true
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)
		for range 2 {
			m = reconcileAndGet(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
			Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)).To(BeFalse())
			Expect(m.Status.Replication.LagBytes).NotTo(BeNil())
			Expect(*m.Status.Replication.LagBytes).To(BeZero())
			Expect(fake.setCount()).To(BeZero())
			Expect(fake.nudgeCount()).To(BeZero())
		}
		logs.tsOut += cloneDoneLine
		for _, sample := range []struct {
			state  *sentinel.State
			reason string
		}{
			{high, reasonLagging},
			{low, reasonConfirmingCatchUp},
			{high, reasonLagging},
			{low, reasonConfirmingCatchUp},
		} {
			fake.state = sample.state
			m = reconcileAndGet(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
			caughtUp := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp)
			Expect(caughtUp).NotTo(BeNil())
			Expect(caughtUp.Status).To(Equal(metav1.ConditionFalse))
			Expect(caughtUp.Reason).To(Equal(sample.reason))
			Expect(sentinel.EndposSet(m.Status.Replication.Endpos)).To(BeFalse())
			Expect(fake.setCount()).To(BeZero())
			Expect(fake.nudgeCount()).To(BeZero())
			Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).NotTo(ContainElement(ContainSubstring("CutoverStarted")))
		}
		m = confirmCaughtUp(ctx, r, name)
		Expect(m.Spec.Cutover.Approved).To(BeTrue())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(m.Status.Replication.Endpos).To(Equal(caughtUpLSN))
		Expect(fake.setCount()).To(Equal(1))
		Expect(fake.nudgeCount()).To(Equal(1))
		for range 2 {
			m = reconcileAndGet(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
			Expect(m.Status.Replication.Endpos).To(Equal(caughtUpLSN))
		}
		Expect(fake.setCount()).To(Equal(1))
		started := 0
		for _, event := range drainEvents(r.Recorder.(*events.FakeRecorder)) {
			if strings.Contains(event, "CutoverStarted") {
				started++
			}
		}
		Expect(started).To(Equal(1))
	})

	It("polls at one cadence through the base copy and on into streaming", func() {
		const name = "mig-clone-cadence"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		logs := copyingLogs()
		r.Logs = logs
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name) // run-1
		req := reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}}
		fixedNow := time.Unix(100, 0)
		r.now = func() time.Time { return fixedNow }

		// Base copy running. The mid-copy requeue used to stretch to double
		// the poll; the size samples are the live view of a copy, so it does
		// not any more, and this is the guard against it coming back.
		fake.state = &sentinel.State{WriteLSN: "0/10", ReplayLSN: "0/0", SourceHead: "0/20"}
		res, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(pollInterval))

		// Base copy done, cutover ahead: same cadence. Manual mode without
		// approval, so being caught up changes nothing.
		logs.tsOut += cloneDoneLine
		fake.state = &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
		res, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(pollInterval))
	})

	It("derives CloneCompleted from the worker log and never opens the catalogs while the copy runs", func() {
		const name = "mig-clone-quiesce"
		defer removeMigration(ctx, name)
		// The scripted sample reports a caught-up stream from the first pass.
		// Watching it is free now (psql on the two databases), so the read
		// may run; acting on it must not, and neither may `list progress`,
		// the one pgcopydb command left, which writes to the very catalog the
		// copy phase is working in.
		fake := &fakeSentinel{state: &sentinel.State{
			WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN,
		}}
		r := followReconciler(fake)
		logs := copyingLogs()
		r.Logs = logs
		poll := &fakeProgress{}
		r.Progress = poll
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name) // run-1

		// Copy still running (step banners only in the log): no pgcopydb
		// command, and CloneCompleted stays False whatever the stream says.
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)).To(BeFalse())

		// The worker logs the clone-done marker: CloneCompleted flips from
		// the log alone, and only then does the cutover path engage, with the
		// usual Streaming/CaughtUp handling.
		logs.tsOut += cloneDoneLine
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionStreaming)).To(BeTrue())
		m = confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCutoverPending))

		// Streaming and cutting over are still worker-alive passes, so they
		// are still psql only. This is the invariant: no pgcopydb command
		// runs against a live worker, whatever phase it is in.
		m.Spec.Cutover.Approved = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		reconcileAndGet(ctx, r, name)

		// Nor after it exits: a follow migration's counters come out of the
		// verify Job's log, so nothing ever execs `list progress` into a pod
		// of this migration's worker.
		finishJob(ctx, name+"-run-1", true)
		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
	})

	It("cuts over automatically once caught up", func() {
		const name = "mig-follow-auto"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverAutomatic))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		fake.state = &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
		reconcileAndGet(ctx, r, name)
		Expect(fake.endposSet).To(BeFalse(), "one sample must not be enough to freeze the stream")
		m := confirmCaughtUp(ctx, r, name)
		Expect(fake.endposSet).To(BeTrue())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		Expect(fake.nudgeCount()).To(Equal(1))
		// The endpos the operator set is its own to remember: nothing reads
		// it back out of the worker any more.
		Expect(m.Status.Replication.Endpos).To(Equal(caughtUpLSN))
		// A single stream reads its one slot and lists no workers.
		Expect(fake.slots).To(HaveEach(Equal([]string{effectiveSlotName(m)})))
		Expect(m.Status.Replication.Workers).To(BeEmpty())
		Expect(fake.setCount()).To(Equal(1))

		// Every later pass reads the same caught-up stream and must recognise
		// its own cutover from status alone. Asking pgcopydb to freeze at the
		// current LSN again would move the drain target under a source that
		// is still taking writes, so it would never be reached, and each pass
		// would announce a cutover that had already started.
		for range 2 {
			m = reconcileAndGet(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
			Expect(m.Status.Replication.Endpos).To(Equal(caughtUpLSN))
		}
		Expect(fake.setCount()).To(Equal(1), "the cutover must be asked for once, not once per pass")
		started := 0
		for _, e := range drainEvents(r.Recorder.(*events.FakeRecorder)) {
			if strings.Contains(e, "CutoverStarted") {
				started++
			}
		}
		Expect(started).To(Equal(1), "one cutover, one announcement")
	})

	It("reports a stalled follow worker after it reaches endpos", func() {
		const name = "mig-follow-stalled"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		logs := cloneDoneLogs()
		r.Logs = logs
		markerAt := time.Date(2026, 8, 9, 10, 2, 0, 0, time.UTC)
		now := markerAt.Add(-time.Minute)
		r.now = func() time.Time { return now }

		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverAutomatic))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		fake.state = &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
		reconcileAndGet(ctx, r, name)
		m := confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		nudgeCount := fake.nudgeCount()
		callCount := fake.callCount()

		logs.tsOut += markerAt.Format(time.RFC3339Nano) +
			` {"error_severity":"INFO","message":"Follow mode is now done, reached endpos 0/100"}` + "\n"
		now = markerAt
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		streaming := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionStreaming)
		Expect(streaming.Status).To(Equal(metav1.ConditionFalse))
		Expect(streaming.Reason).To(Equal(reasonFollowDone))
		Expect(m.Status.WorkerLogCursor.FollowDoneAt.Time).To(BeTemporally("==", markerAt))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeNil())
		Expect(fake.callCount()).To(Equal(callCount), "the operator must stop reading or nudging the sentinel")
		Expect(fake.nudgeCount()).To(Equal(nudgeCount))

		now = markerAt.Add(followWorkerExitGrace - time.Second)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeNil())

		now = markerAt.Add(followWorkerExitGrace)
		m = reconcileAndGet(ctx, r, name)
		stalled := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverStalled)
		Expect(stalled).NotTo(BeNil())
		Expect(stalled.Status).To(Equal(metav1.ConditionTrue))
		Expect(stalled.Reason).To(Equal(reasonFollowWorkerStalled))
		Expect(stalled.Message).To(ContainSubstring("15 minutes"))

		logs.tsErr = fmt.Errorf("worker logs unavailable")
		now = now.Add(time.Second)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeTrue())
		Expect(fake.callCount()).To(Equal(callCount))
		logs.tsErr = nil

		logs.streamPodUID = replacementPodUID
		logs.tsOut = now.Format(time.RFC3339Nano) +
			` {"error_severity":"INFO","message":"replacement worker started"}` + "\n"
		m = reconcileAndGet(ctx, r, name)
		stalled = meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverStalled)
		Expect(stalled.Status).To(Equal(metav1.ConditionFalse))
		Expect(stalled.Reason).To(Equal(reasonFollowWorkerRestart))
		Expect(m.Status.WorkerLogCursor.FollowDoneAt).To(BeNil())

		logs.tsOut += now.Format(time.RFC3339Nano) +
			` {"error_severity":"INFO","message":"Follow mode is now done, reached endpos 0/100"}` + "\n"
		reconcileAndGet(ctx, r, name)
		now = now.Add(followWorkerExitGrace)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeTrue())

		finishJob(ctx, name+"-run-1", true)
		m = reconcileAndGet(ctx, r, name)
		stalled = meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverStalled)
		Expect(stalled.Status).To(Equal(metav1.ConditionFalse))
		Expect(stalled.Reason).To(Equal(reasonFollowWorkerExited))
		Expect(fetchJob(ctx, name+"-verify")).NotTo(BeNil())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverComplete)).To(BeFalse())
	})

	It("waits for all WAL workers before reporting follow done", func() {
		const name = "mig-follow-workers-stalled"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		logs := cloneDoneLogs()
		r.Logs = logs
		markerAt := time.Date(2026, 8, 9, 10, 2, 0, 0, time.UTC)
		now := markerAt
		r.now = func() time.Time { return now }

		mig := followMigration(name, v1beta1.CutoverAutomatic)
		mig.Spec.Follow.WalWorkers = 2
		Expect(k8sClient.Create(ctx, mig)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)
		fake.state = &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
		reconcileAndGet(ctx, r, name)
		m := confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))

		logs.tsOut += markerAt.Format(time.RFC3339Nano) +
			` {"message":"Follow mode is now done, reached endpos 0/100"}` + "\n"
		calls := fake.callCount()
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.WorkerLogCursor.FollowDoneAt).To(BeNil())
		Expect(fake.callCount()).To(BeNumerically(">", calls))
		now = markerAt.Add(followWorkerExitGrace)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeFalse())

		logs.tsOut += now.Format(time.RFC3339Nano) +
			` {"message":"Follow mode is now done, 2 WAL workers reached endpos 0/100, lowest replay_lsn is 0/100"}` + "\n"
		calls = fake.callCount()
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.WorkerLogCursor.FollowDoneAt.Time).To(BeTemporally("==", now))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionStreaming).Reason).To(Equal(reasonFollowDone))
		Expect(fake.callCount()).To(Equal(calls))
		now = now.Add(followWorkerExitGrace)
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled)).To(BeTrue())
	})

	It("keeps what a half-answered sample did not learn", func() {
		const name = "mig-follow-partial"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		// Both sides answer: a full sample, caught up.
		const head = "0/4000000"
		fake.state = &sentinel.State{WriteLSN: head, ReplayLSN: head, SourceHead: head}
		reconcileAndGet(ctx, r, name)
		m := confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Replication.ReplayLSN).To(Equal(head))
		Expect(m.Status.Replication.LagBytes).NotTo(BeNil())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())

		// The target side stops answering (revoked grants, a restarting
		// target): the source still reports a write position, so the sample
		// is not empty, but it has learned nothing about the replay. The
		// stream is healthy and the CR must not say otherwise, because the
		// documented manual runbook has people block on CaughtUp.
		fake.state = &sentinel.State{WriteLSN: head, SourceHead: head}
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Replication.WriteLSN).To(Equal(head))
		Expect(m.Status.Replication.ReplayLSN).To(Equal(head), "the previous replay position was erased")
		Expect(m.Status.Replication.LagBytes).NotTo(BeNil(), "the lag was erased")
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue(),
			"a half-answered sample flipped CaughtUp on a healthy stream")

		// Manual mode without approval, so the phase parks at CutoverPending
		// rather than cutting over on a figure this pass did not measure.
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCutoverPending))
	})

	It("needs two consecutive samples before it calls a stream caught up", func() {
		const name = "mig-follow-confirm"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverAutomatic))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		// One sample below the threshold. It may have been measured before
		// the worker's apply loop first synced, when the confirmed position
		// is the raw receive position and the lag reads near zero whatever
		// the backlog is, so it arms the latch and nothing more.
		const head = "0/4000000"
		fake.state = &sentinel.State{WriteLSN: head, ReplayLSN: head, SourceHead: head}
		m := reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeFalse())
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp).Reason).
			To(Equal(reasonConfirmingCatchUp))
		Expect(fake.setCount()).To(BeZero(), "one sample must not freeze the stream")
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))

		// The second agrees: now the stream is caught up and Automatic cuts
		// over on it.
		m = confirmCaughtUp(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(fake.setCount()).To(Equal(1))
	})

	It("re-arms the latch when a sample goes back above the threshold", func() {
		const name = "mig-follow-relag"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverAutomatic))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		const head = "0/4000000"
		fake.state = &sentinel.State{WriteLSN: head, ReplayLSN: head, SourceHead: head}
		m := reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp).Reason).
			To(Equal(reasonConfirmingCatchUp))

		// A burst of writes puts the stream behind again, so the pair is
		// broken and the count starts over.
		fake.state = &sentinel.State{WriteLSN: head, ReplayLSN: "0/1000000", SourceHead: head}
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp).Reason).
			To(Equal(reasonLagging))

		// One below-threshold sample after that is a first sample again.
		fake.state = &sentinel.State{WriteLSN: head, ReplayLSN: head, SourceHead: head}
		m = reconcileAndGet(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeFalse())
		Expect(fake.setCount()).To(BeZero())
		m = confirmCaughtUp(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
	})

	// workerState scripts a sample of three WAL worker slots at workerHead,
	// with the aggregate replay the sentinel derives from the per-slot ones.
	const workerHead = "0/4000000"
	workerState := func(slots []string, aggregate string, replays ...string) *sentinel.State {
		st := &sentinel.State{WriteLSN: workerHead, ReplayLSN: aggregate, SourceHead: workerHead}
		for i, slot := range slots {
			st.Workers = append(st.Workers, sentinel.WorkerState{SlotName: slot, ReplayLSN: replays[i]})
		}
		return st
	}
	caughtUpReason := func(m *v1beta1.Migration) string {
		GinkgoHelper()
		c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp)
		Expect(c).NotTo(BeNil())
		return c.Reason
	}
	workerMigration := func(name string, mode v1beta1.CutoverMode) *v1beta1.Migration {
		m := followMigration(name, mode)
		m.Spec.Follow.WalWorkers = 3
		return m
	}

	It("holds CaughtUp while one of three WAL worker slots lags", func() {
		const name = "mig-workers-lag"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		m := workerMigration(name, v1beta1.CutoverAutomatic)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)
		slots := pgcopydb.WorkerSlots(effectiveSlotName(m), 3)

		// Two slots sit at the head and the middle one trails by 48 MiB, so the
		// stream as a whole is that far behind, however near the others are.
		const behind = "0/1000000"
		fake.state = workerState(slots, behind, workerHead, behind, workerHead)
		for range 2 {
			m = reconcileAndGet(ctx, r, name)
			Expect(caughtUpReason(m)).To(Equal(reasonLagging))
		}
		Expect(fake.setCount()).To(BeZero())
		Expect(fake.slots).To(HaveEach(Equal(slots)))
		Expect(*m.Status.Replication.LagBytes).To(Equal(int64(0x3000000)))
		Expect(m.Status.Replication.Workers).To(HaveLen(3))
		Expect(m.Status.Replication.Workers[1].SlotName).To(Equal(slots[1]))
		Expect(*m.Status.Replication.Workers[1].LagBytes).To(Equal(int64(0x3000000)))
		Expect(*m.Status.Replication.Workers[0].LagBytes).To(BeZero())

		// The slow worker catches up: the usual two samples, then the cutover.
		fake.state = workerState(slots, workerHead, workerHead, workerHead, workerHead)
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))
		Expect(fake.setCount()).To(BeZero())
		m = confirmCaughtUp(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(fake.setCount()).To(Equal(1))
	})

	It("never cuts over while a WAL worker slot is missing, and restarts the CaughtUp count after one", func() {
		const name = "mig-workers-missing"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		logs := copyingLogs()
		r.Logs = logs
		m := workerMigration(name, v1beta1.CutoverManual)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)
		slots := pgcopydb.WorkerSlots(effectiveSlotName(m), 3)
		missing := fmt.Errorf("%w: %s", sentinel.ErrSlotMissing, slots[2])
		low := workerState(slots, workerHead, workerHead, workerHead, workerHead)

		// During the base copy a missing slot is no sample: nothing is reported.
		fake.readErr = missing
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(m.Status.Replication).To(BeNil())
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeNil())

		// After the copy it breaks the pair a below-threshold sample started.
		logs.tsOut += cloneDoneLine
		fake.readErr, fake.state = nil, low
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))
		fake.readErr = missing
		m = reconcileAndGet(ctx, r, name)
		caughtUp := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCaughtUp)
		Expect(caughtUp.Status).To(Equal(metav1.ConditionFalse))
		Expect(caughtUp.Reason).To(Equal(reasonWorkerSlotMissing))
		Expect(caughtUp.Message).To(ContainSubstring(slots[2]))
		fake.readErr = nil
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))
		m = confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCutoverPending))

		// Approval while a slot is missing sets no endpos, and the phase stops
		// claiming catch-up.
		m.Spec.Cutover.Approved = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		fake.readErr = missing
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonWorkerSlotMissing))
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseStreaming))
		Expect(sentinel.EndposSet(m.Status.Replication.Endpos)).To(BeFalse())
		Expect(fake.setCount()).To(BeZero())
		Expect(fake.nudgeCount()).To(BeZero())

		fake.readErr = nil
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))
		Expect(fake.setCount()).To(BeZero())
		m = confirmCaughtUp(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
		Expect(fake.setCount()).To(Equal(1))
	})

	It("restarts the CaughtUp count when a WAL worker slot has no replay position", func() {
		const name = "mig-workers-unmeasured"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = cloneDoneLogs()
		m := workerMigration(name, v1beta1.CutoverAutomatic)
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)
		slots := pgcopydb.WorkerSlots(effectiveSlotName(m), 3)
		low := workerState(slots, workerHead, workerHead, workerHead, workerHead)

		fake.state = low
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))

		// One slot reports no replay, so the sample measured no lag. Unlike a
		// single stream, it borrows nothing from the last one: a borrowed zero
		// would complete the pair and cut over here.
		fake.state = workerState(slots, "", workerHead, "", workerHead)
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonLagging))
		Expect(m.Status.Replication.LagBytes).To(BeNil())
		Expect(m.Status.Replication.ReplayLSN).To(BeEmpty())
		Expect(fake.setCount()).To(BeZero())

		fake.state = low
		m = reconcileAndGet(ctx, r, name)
		Expect(caughtUpReason(m)).To(Equal(reasonConfirmingCatchUp))
		Expect(fake.setCount()).To(BeZero())
		m = confirmCaughtUp(ctx, r, name)
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCaughtUp)).To(BeTrue())
		Expect(fake.setCount()).To(Equal(1))
	})

	It("fails loudly when drain verification is refuted", func() {
		const name = "mig-follow-lost"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name)

		// Worker exits 0 (the deceptive resume-after-crash case), but the
		// verify Job refutes the drain: no cleanup, absorbing Failed, and the
		// message says the slot is kept.
		finishJob(ctx, name+"-run-1", true)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-verify", false)
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed)).To(BeTrue())
		cond := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCutoverComplete)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Message).To(ContainSubstring("slot is kept"))
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-cleanup", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())
	})

	// The first attempt dies after the slot exists; pgcopydb refuses the resume.
	const (
		sourceDied     = `{"error_severity":"ERROR","message":"[SOURCE 41] FATAL:  terminating connection due to administrator command"}` + "\n"
		refusedResume  = `{"timestamp":"2026-10-15 20:41:03.512","pid":1,"error_level":8,"error_severity":"FATAL","file_name":"cli_clone_follow.c","file_line_num":712,"message":"Refusing to resume the copy: 2 of 3 tables still need their data, and --not-consistent would copy them without snapshot \"0000007E-00000005-1\" of the re-used replication slot \"resume_guard\" created at 0\/18FD930"}` + "\n"
		refusalMessage = "Refusing to resume the copy: "
	)
	failAttempt := func(r *MigrationReconciler, name string, attempt int, log string) *v1beta1.Migration {
		GinkgoHelper()
		r.Logs = &fakeLogs{out: log}
		finishJob(ctx, fmt.Sprintf("%s-run-%d", name, attempt), false)
		return reconcileAndGet(ctx, r, name)
	}
	startFollow := func(name string, dropIfExists bool, backoffLimit int32) *MigrationReconciler {
		GinkgoHelper()
		r := followReconciler(&fakeSentinel{})
		m := followMigration(name, v1beta1.CutoverManual)
		m.Spec.Clone.DropIfExists = dropIfExists
		m.Spec.BackoffLimit = backoffLimit
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passPreflight(r, name)
		reconcileAndGet(ctx, r, name) // run-1
		failAttempt(r, name, 1, sourceDied)
		passRetryGate(ctx, r, name) // run-2
		Expect(fetchJob(ctx, name+"-run-2").Spec.Template.Spec.Containers[0].Args).To(
			ContainElements("--resume", "--not-consistent"))
		return r
	}

	It("starts a follow retry over when pgcopydb refuses to resume the copy", func() {
		const name = "mig-follow-start-over"
		defer removeMigration(ctx, name)
		r := startFollow(name, true, 3)
		rec := r.Recorder.(*events.FakeRecorder)
		drainEvents(rec)

		m := failAttempt(r, name, 2, refusedResume)
		Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted).Reason).To(Equal(reasonSnapshotLost))
		Expect(drainEvents(rec)).To(ContainElement(SatisfyAll(
			ContainSubstring(reasonSnapshotLost), ContainSubstring("starts over"), ContainSubstring(refusalMessage))))

		// The start-over drops the old slot before the guard, then copies from scratch.
		m = passRetryGate(ctx, r, name) // run-3
		Expect(m.Status.Attempts).To(Equal(int32(3)))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted).Reason).To(Equal(reasonCloneRunning))
		c := fetchJob(ctx, name+"-run-3").Spec.Template.Spec.Containers[0]
		Expect(c.Args).To(ContainElements("--restart", "--drop-if-exists"))
		Expect(c.Args).NotTo(ContainElement("--resume"))
		Expect(c.Args).NotTo(ContainElement("--not-consistent"))
		Expect(c.Command[2]).To(MatchRegexp(`(?s)pgcopydb stream cleanup --dir \S+ --slot-name \w+ --origin \w+\n.*DROP PUBLICATION IF EXISTS`))

		// startAttempt spent the latch, so the next failure resumes again.
		failAttempt(r, name, 3, sourceDied)
		passRetryGate(ctx, r, name) // run-4
		Expect(fetchJob(ctx, name+"-run-4").Spec.Template.Spec.Containers[0].Args).To(
			ContainElements("--resume", "--not-consistent"))
	})

	DescribeTable("ends a refused follow resume that cannot start over",
		func(name string, dropIfExists bool, backoffLimit int32, reason string, details []string) {
			defer removeMigration(ctx, name)
			r := startFollow(name, dropIfExists, backoffLimit)
			rec := r.Recorder.(*events.FakeRecorder)
			drainEvents(rec)
			m := failAttempt(r, name, 2, refusedResume)
			if dropIfExists {
				// A start-over waits for the gate like any retry, since the attempt may yet prove
				// exempt; the gate's pass then finds the budget spent.
				Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed))
				Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("starts over")))
				m = passRetryGate(ctx, r, name)
			}
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
			got := drainEvents(rec)
			Expect(got).To(ContainElement(ContainSubstring(reason)))
			Expect(got).NotTo(ContainElement(ContainSubstring("starts over")))
			failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
			Expect(failed.Reason).To(Equal(reason))
			Expect(failed.Message).To(ContainSubstring(refusalMessage))
			for _, d := range details {
				Expect(failed.Message).To(ContainSubstring(d))
			}
			Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted).Reason).To(Equal("CloneFailed"))
			Expect(m.Status.Attempts).To(Equal(int32(2)))
			Expect(errors.IsNotFound(k8sClient.Get(ctx,
				types.NamespacedName{Name: name + "-run-3", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		},
		Entry("without dropIfExists", "mig-follow-snapshot-lost", false, int32(3), reasonSnapshotLost,
			[]string{"attempt 2 failed on a lost copy snapshot", "create a new Migration with spec.clone.dropIfExists: true"}),
		Entry("with the budget spent", "mig-follow-snapshot-budget", true, int32(1), "BackoffLimitExceeded",
			[]string{"attempt 2 failed: "}),
	)

	// A performance follow whose work directory was written in sqlite mode: the
	// fork refuses it before it writes (fork:snapshot.c:825, proven by F18).
	const refusedLayout = `{"timestamp":"2026-11-27 09:12:44.108","pid":1,"error_level":8,"error_severity":"FATAL","file_name":"snapshot.c","file_line_num":825,"message":"Refusing the work directory: it was started with --follow-mode performance, and this run uses --follow-mode sqlite; resume with --follow-mode performance, or run pgcopydb stream cleanup and start over with --restart"}` + "\n"

	DescribeTable("ends a follow whose work directory records the other follow mode",
		func(name string, dropIfExists bool) {
			defer removeMigration(ctx, name)
			r := followReconciler(&fakeSentinel{})
			m := followMigration(name, v1beta1.CutoverManual)
			m.Spec.Follow.Mode = v1beta1.FollowModePerformance
			m.Spec.Clone.DropIfExists = dropIfExists
			m.Spec.BackoffLimit = 3
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			passPreflight(r, name)
			reconcileAndGet(ctx, r, name) // run-1
			rec := r.Recorder.(*events.FakeRecorder)
			drainEvents(rec)

			m = failAttempt(r, name, 1, refusedLayout)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
			failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
			Expect(failed.Reason).To(Equal(reasonLayoutRefused))
			Expect(failed.Message).To(ContainSubstring(pgcopydb.LayoutRefusedPrefix))
			Expect(failed.Message).To(ContainSubstring("create a new Migration"))
			Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted).Reason).To(Equal("CloneFailed"))

			// The budget is untouched and the verdict still terminal, so the
			// reason, not an empty budget, ended the Migration. dropIfExists
			// buys no start-over: a fresh directory still records the mode
			// spec.follow pins, and spec.follow is immutable.
			got := drainEvents(rec)
			Expect(got).To(ContainElement(ContainSubstring(reasonLayoutRefused)))
			Expect(got).NotTo(ContainElement(ContainSubstring("starts over")))
			Expect(got).NotTo(ContainElement(ContainSubstring("AttemptFailed")))
			Expect(m.Status.RetryGate).To(BeNil())
			Expect(m.Status.Attempts).To(Equal(int32(1)))
			Expect(errors.IsNotFound(k8sClient.Get(ctx,
				types.NamespacedName{Name: name + "-run-2", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		},
		Entry("without dropIfExists", "mig-follow-layout-refused", false),
		Entry("with dropIfExists", "mig-follow-layout-dropped", true),
	)

	// A follow that a signal stops short of endpos exits non-zero, so the
	// worker Job fails while the Migration is cutting over. Its last lines are
	// the spool's own (pgcopydb 0.18.159.g9d8b660 ld_stream.c:1387 and
	// sentinel.c:856), and none of them names a cause a retry cannot fix.
	const (
		spoolCutShort = `{"error_severity":"INFO","message":"streamCloseFile: receive done at 0/4A1B2C8, signalling transform"}` + "\n" +
			`{"error_severity":"INFO","message":"pipeline_state_end: receive done at 0/4A1B2C8"}` + "\n"
		volumeFull = `{"error_severity":"ERROR","message":"[SQLite 13: database or disk is full]: database or disk is full"}` + "\n"
	)
	DescribeTable("decides a worker that failed while cutting over from its log",
		func(name, log string, wantTerminal bool) {
			defer removeMigration(ctx, name)
			fake := &fakeSentinel{}
			r := followReconciler(fake)
			r.Logs = cloneDoneLogs()
			Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverAutomatic))).To(Succeed())
			passPreflight(r, name)
			reconcileAndGet(ctx, r, name) // run-1
			fake.state = &sentinel.State{WriteLSN: caughtUpLSN, ReplayLSN: caughtUpLSN, SourceHead: caughtUpLSN}
			reconcileAndGet(ctx, r, name)
			m := confirmCaughtUp(ctx, r, name)
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))

			m = failAttempt(r, name, 1, log)
			if wantTerminal {
				Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
				Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed).Reason).To(Equal("DiskFull"))
				Expect(errors.IsNotFound(k8sClient.Get(ctx,
					types.NamespacedName{Name: name + "-run-2", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
				return
			}
			Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed))
			Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)).To(BeNil())

			// The cutover picks up where it stopped: the next attempt resumes
			// the same work directory and drains to the endpos already set.
			m = passRetryGate(ctx, r, name) // run-2
			Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCuttingOver))
			Expect(m.Status.Attempts).To(Equal(int32(2)))
			Expect(m.Status.Replication.Endpos).To(Equal(caughtUpLSN))
			Expect(fetchJob(ctx, name+"-run-2").Spec.Template.Spec.Containers[0].Args).To(
				ContainElements("--resume", "--not-consistent"))
		},
		Entry("a log that names no cause resumes", "mig-follow-cutover-signal", spoolCutShort, false),
		Entry("a full work volume is terminal", "mig-follow-cutover-full", volumeFull, true),
	)

	It("routes deletion through slot cleanup", func() {
		const name = "mig-follow-delete"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		passPreflight(r, name)             // adds finalizer, clears the gate
		m := reconcileAndGet(ctx, r, name) // creates run-1
		Expect(m.Status.Attempts).To(Equal(int32(1)))

		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		// Pass 1: deletes the worker Job (foreground) and requeues.
		reconcileAndGet(ctx, r, name)
		// Pass 2+: worker gone (envtest: still terminating counts), then the
		// cleanup Job is created. Drive until it exists.
		Eventually(func() error {
			reconcileAndGet(ctx, r, name)
			j := &batchv1.Job{}
			return k8sClient.Get(ctx, types.NamespacedName{Name: name + "-cleanup", Namespace: testNS}, j)
		}).WithTimeout(deletionDriveTimeout).Should(Succeed())

		finishJob(ctx, name+"-cleanup", true)
		// Final pass removes the finalizer; the CR then disappears, so this
		// drives Reconcile bare instead of through reconcileAndGet.
		Eventually(func() bool {
			_, _ = r.Reconcile(ctx, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
			})
			err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, &v1beta1.Migration{})
			return errors.IsNotFound(err)
		}).WithTimeout(deletionDriveTimeout).Should(BeTrue())
	})

	It("reconciles a follow spec that spells allowMissingReplicaIdentity as []", func() {
		const name = "mig-follow-empty-list"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})

		// The typed client's own omitempty marshal would strip the empty
		// list, so the CR goes in as unstructured, the way a rendered
		// manifest (an Argo Workflows template, say) spells it.
		obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(followMigration(name, v1beta1.CutoverManual))
		Expect(err).NotTo(HaveOccurred())
		Expect(unstructured.SetNestedSlice(obj, []any{}, "spec", "follow", "allowMissingReplicaIdentity")).To(Succeed())
		u := &unstructured.Unstructured{Object: obj}
		u.SetGroupVersionKind(v1beta1.GroupVersion.WithKind("Migration"))
		Expect(k8sClient.Create(ctx, u)).To(Succeed())

		// Both Pending and validation must preserve the stored [].
		reconcileAndGet(ctx, r, name)
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Finalizers).To(ContainElement(finalizerName))
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseValidating))

		// The stored spelling survives the controller's write untouched.
		stored := &unstructured.Unstructured{}
		stored.SetGroupVersionKind(v1beta1.GroupVersion.WithKind("Migration"))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, stored)).To(Succeed())
		list, found, err := unstructured.NestedSlice(stored.Object, "spec", "follow", "allowMissingReplicaIdentity")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(list).To(BeEmpty())

		// Deletion removes the finalizer with the same constraint. Nothing
		// ran yet (attempts 0), so a single pass goes straight to removal
		// and the CR is gone; asserting the pass keeps a regression's 422
		// in the failure output instead of a bare timeout.
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		_, err = r.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name, Namespace: testNS}, &v1beta1.Migration{}))).To(BeTrue())
	})

	It("surfaces a failed finalizer-removal patch as an error", func() {
		const name = "mig-follow-patch-fail"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())
		reconcileAndGet(ctx, r, name)
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Finalizers).To(ContainElement(finalizerName))
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())

		// The deletion pass hits the injected failure and reports it.
		boom := fmt.Errorf("patch refused")
		failing := followReconciler(&fakeSentinel{})
		failing.Client = failingPatchClient{Client: k8sClient, err: boom}
		_, err := failing.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
		})
		Expect(err).To(MatchError(boom))

		// The finalizer survived the failed pass; a clean pass recovers.
		still := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, still)).To(Succeed())
		Expect(still.Finalizers).To(ContainElement(finalizerName))
		_, err = r.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name, Namespace: testNS}, &v1beta1.Migration{}))).To(BeTrue())
	})

	It("absorbs a preflight failure with the check output in the conditions", func() {
		const name = "mig-preflight-fail"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		r.Logs = &fakeLogs{out: "preflight: source wal_level is 'replica', follow needs 'logical': set wal_level = logical on the source and restart it\n"}
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		m := reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated.Status).To(Equal(metav1.ConditionFalse))
		Expect(validated.Reason).To(Equal("PreflightFailed"))
		Expect(validated.Message).To(ContainSubstring("wal_level is 'replica'"))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Status).To(Equal(metav1.ConditionTrue))
		Expect(failed.Reason).To(Equal("PreflightFailed"))
		Expect(failed.Message).To(ContainSubstring("set wal_level = logical"))

		// Absorbing: no worker ever starts, further passes change nothing.
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Attempts).To(Equal(int32(0)))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
	})

	It("degrades to a log pointer when the preflight output is unreadable", func() {
		const name = "mig-preflight-nologs"
		defer removeMigration(ctx, name)
		fake := &fakeSentinel{}
		r := followReconciler(fake)
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		// nil LogReader: envtest's default, and the operator's stance when
		// the pod is already gone.
		m := reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("PreflightFailed"))
		Expect(failed.Message).To(ContainSubstring("inspect the logs of Job " + name + "-preflight"))
	})

	It("retries a failed preflight log read instead of failing without the verdict", func() {
		const name = "mig-preflight-log-blip"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		logs := &fakeLogs{err: fmt.Errorf("net/http: TLS handshake timeout")}
		r.Logs = logs
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed), "%v", m.Status.Conditions)
		Expect(err).To(MatchError(ContainSubstring("TLS handshake timeout")))

		logs.err, logs.out = nil, "preflight: target extension ownership required for DROP EXTENSION\n"
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Message).To(ContainSubstring("target extension ownership required for DROP EXTENSION"))
	})

	It("fails with the read error once the preflight log stays unreadable", func() {
		const name = "mig-preflight-log-gone"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		r.Logs = &fakeLogs{err: fmt.Errorf("no pods found for Job %s-preflight", name)}
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		r.now = func() time.Time { return time.Now().Add(failedLogGrace + time.Second) }
		m := reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Message).To(ContainSubstring("not readable (no pods found for Job " + name + "-preflight)"))
	})

	It("fails at once on an unreadable preflight log when the Job carries no failure time", func() {
		const name = "mig-preflight-log-untimed"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		r.Logs = &fakeLogs{err: fmt.Errorf("net/http: TLS handshake timeout")}
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		j := fetchJob(ctx, name+"-preflight")
		for i := range j.Status.Conditions {
			j.Status.Conditions[i].LastTransitionTime = metav1.Time{}
		}
		Expect(k8sClient.Status().Update(ctx, j)).To(Succeed())
		m := reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Message).To(ContainSubstring("not readable (net/http: TLS handshake timeout)"))
	})

	It("says an empty preflight log printed nothing rather than calling it unreadable", func() {
		const name = "mig-preflight-log-empty"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		r.Logs = &fakeLogs{out: ""}
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		m := reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Message).To(ContainSubstring("Job " + name + "-preflight printed no check output"))
		Expect(failed.Message).NotTo(ContainSubstring("not readable"))
	})

	It("surfaces why the preflight pod cannot start", func() {
		const name = "mig-preflight-stuck"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		// The second pass creates the preflight Job; envtest does not run it.
		reconcileAndGet(ctx, r, name)
		m := reconcileAndGet(ctx, r, name)
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated.Status).To(Equal(metav1.ConditionUnknown))
		Expect(validated.Reason).To(Equal("PreflightRunning"))
		Expect(validated.Message).To(ContainSubstring("is running"))

		// envtest runs no kubelet: fabricate the Job's pod in the state a
		// misnamed credentials Secret produces on a real cluster.
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-preflight-pod",
				Namespace: testNS,
				Labels:    map[string]string{jobNameLabel: name + "-preflight"},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: testPodContainer, Image: testPodImage}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		defer func() { _ = k8sClient.Delete(ctx, pod) }()
		pod.Status = corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  testPodContainer,
				Image: testPodImage,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason:  "CreateContainerConfigError",
					Message: `secret "shop-source" not found`,
				}},
			}},
		}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		validated = meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated.Status).To(Equal(metav1.ConditionUnknown))
		Expect(validated.Reason).To(Equal("PreflightRunning"))
		Expect(validated.Message).To(ContainSubstring("CreateContainerConfigError"))
		Expect(validated.Message).To(ContainSubstring(`secret "shop-source" not found`))
	})

	It("validates only after the gate and emits PreflightPassed", func() {
		const name = "mig-preflight-pass"
		defer removeMigration(ctx, name)
		r := followReconciler(&fakeSentinel{})
		Expect(k8sClient.Create(ctx, followMigration(name, v1beta1.CutoverManual))).To(Succeed())

		passPreflight(r, name)
		m := reconcileAndGet(ctx, r, name)
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated.Status).To(Equal(metav1.ConditionTrue))
		Expect(validated.Reason).To(Equal("SpecValid"))
		Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).To(ContainElement(ContainSubstring("PreflightPassed")))
	})
})
