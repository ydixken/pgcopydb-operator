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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

const testRunnerImage = "ghcr.io/example/runner:test"

// testPodImage and testPodContainer fill test-fabricated pods; envtest runs
// no kubelet, so neither value ever resolves.
const testPodImage = "img"
const testPodContainer = "runner"

// testNS is where every test Migration lives; envtest ships the namespace.
const testNS = "default"

// testDB is the database/username used by the canned valid spec.
const testDB = "app"

// testPasswordKey is the secret key every test connection reads its password
// from.
const testPasswordKey = "password"

// newReconciler builds the reconciler under test. envtest runs no Job
// controller and no garbage collector, so tests drive Job status by hand,
// which is exactly what makes every controller path deterministic here.
func newReconciler() *MigrationReconciler {
	return &MigrationReconciler{
		Client:      k8sClient,
		Scheme:      k8sClient.Scheme(),
		Recorder:    events.NewFakeRecorder(100),
		RunnerImage: testRunnerImage,
	}
}

// reconcileAndGet runs one reconcile pass with r and returns the fresh
// Migration. The one reconcile-and-observe helper for every suite; tests that
// need a sentinel or log reader wire it into r first.
func reconcileAndGet(ctx context.Context, r *MigrationReconciler, name string) *v1beta1.Migration {
	GinkgoHelper()
	_, err := r.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
	})
	Expect(err).NotTo(HaveOccurred())
	m := &v1beta1.Migration{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
	return m
}

// passGate drives a fresh Migration through Pending and the universal
// preflight gate. Shared by every suite in this package.
func passGate(ctx context.Context, r *MigrationReconciler, name string) {
	GinkgoHelper()
	reconcileAndGet(ctx, r, name)
	reconcileAndGet(ctx, r, name)
	finishJob(ctx, name+"-preflight", true)
	reconcileAndGet(ctx, r, name)
}

// passRetryGate drives the next attempt through the retry gate: one pass creates the probe,
// the probe logs a pass on r's clock, and the next pass starts the worker.
func passRetryGate(ctx context.Context, r *MigrationReconciler, name string) *v1beta1.Migration {
	GinkgoHelper()
	m := reconcileAndGet(ctx, r, name)
	gate := fetchJob(ctx, gateJobName(m, m.Status.Attempts+1))
	gateLogs(r).byUID[gate.UID] = gatePassLog(gate.Annotations[annotationRetryGateInputs])
	finishJobAt(ctx, gate.Name, true, r.currentTime())
	return reconcileAndGet(ctx, r, name)
}

// confirmCaughtUp runs the second pass a caught-up stream needs before the
// operator acts on it. One sample below the threshold only arms the CaughtUp
// latch; the next consecutive one turns the condition true (see lagSeenBelow),
// because a single sample can land in the window where the worker is still
// confirming its raw receive position.
func confirmCaughtUp(ctx context.Context, r *MigrationReconciler, name string) *v1beta1.Migration {
	GinkgoHelper()
	return reconcileAndGet(ctx, r, name)
}

// drainEvents empties the fake recorder so each phase of a test only sees the
// events it caused.
func drainEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func validMigration(name string) *v1beta1.Migration {
	return &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS},
		Spec: v1beta1.MigrationSpec{
			Source: v1beta1.PostgresConnection{
				Host: "source.example.com", Database: testDB, Username: "migrator",
				PasswordSecretRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "src-credentials"},
					Key:                  testPasswordKey,
				},
			},
			Target: v1beta1.PostgresConnection{
				Host: "target.example.com", Database: testDB, Username: testDB,
			},
		},
	}
}

var _ = Describe("Migration Controller", func() {
	ctx := context.Background()

	getMigration := func(name string) *v1beta1.Migration {
		m := &v1beta1.Migration{}
		ExpectWithOffset(1, k8sClient.Get(ctx,
			types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		return m
	}

	It("rejects unavailable extensions before any worker attempt", func() {
		const name = "mig-extensions-unavailable"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.Clone.Filters = &v1beta1.Filters{IncludeOnlyExtensions: []string{extensionFixtureName}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		r := newReconciler()
		r.Logs = &fakeLogs{out: "preflight: selected extensions unavailable on target: [\"citext\"]; " +
			"install the required target extension package or choose a target that provides it"}
		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(m.Status.Attempts).To(BeZero())
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated).NotTo(BeNil())
		Expect(validated.Status).To(Equal(metav1.ConditionFalse))
		Expect(validated.Reason).To(Equal("PreflightFailed"))
		Expect(validated.Message).To(ContainSubstring(extensionFixtureName))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed).NotTo(BeNil())
		Expect(failed.Status).To(Equal(metav1.ConditionTrue))
		Expect(failed.Reason).To(Equal("PreflightFailed"))
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())
	})

	It("keeps the next Job on the node that last held the work volume", func() {
		const name = "mig-work-node"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		r := newReconciler()
		reconcileAndGet(ctx, r, name)
		m := reconcileAndGet(ctx, r, name)
		Expect(m.Annotations).NotTo(HaveKey(annotationWorkNode))
		Expect(fetchJob(ctx, name+"-preflight").Spec.Template.Spec.Affinity).To(BeNil())

		// envtest runs no scheduler: the test binds a pod on the work volume itself.
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name + "-volume-pod", Namespace: testNS,
				Labels: map[string]string{labelManagedBy: managerName, labelMigration: name},
			},
			Spec: corev1.PodSpec{
				NodeName:      nodeA,
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: testPodContainer, Image: testPodImage}},
				Volumes: []corev1.Volume{{Name: workdirVolume, VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name + "-work"},
				}}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)) })
		finishJob(ctx, name+"-preflight", true)

		m = reconcileAndGet(ctx, r, name)
		Expect(m.Annotations).To(HaveKeyWithValue(annotationWorkNode, nodeA))
		affinity := fetchJob(ctx, name+"-run-1").Spec.Template.Spec.Affinity
		Expect(affinity).NotTo(BeNil())
		Expect(affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution).To(ConsistOf(
			corev1.PreferredSchedulingTerm{Weight: 100, Preference: corev1.NodeSelectorTerm{
				MatchFields: []corev1.NodeSelectorRequirement{{
					Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{nodeA},
				}},
			}}))
		Expect(affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution).To(BeNil())
	})

	It("creates the work PVC and the first attempt Job", func() {
		const name = "mig-first-attempt"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		reconcileAndGet(ctx, newReconciler(), name)
		m := reconcileAndGet(ctx, newReconciler(), name)

		pvc := &corev1.PersistentVolumeClaim{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-work", Namespace: testNS}, pvc)).To(Succeed())
		Expect(pvc.Spec.Resources.Requests.Storage().String()).To(Equal("10Gi"))

		// The gate is universal: even a plain clone starts with the preflight
		// (connectivity tier), and the worker waits for it.
		Expect(fetchJob(ctx, name+"-preflight")).NotTo(BeNil())
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated.Status).To(Equal(metav1.ConditionUnknown))
		Expect(validated.Reason).To(Equal("PreflightRunning"))
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())

		finishJob(ctx, name+"-preflight", true)
		reconcileAndGet(ctx, newReconciler(), name)

		job := fetchJob(ctx, name+"-run-1")
		c := job.Spec.Template.Spec.Containers[0]
		Expect(c.Image).To(Equal(testRunnerImage))
		Expect(strings.Join(c.Args, " ")).To(Equal("clone --dir /work/pgcopydb --table-jobs 4 --split-tables-larger-than 536870912 --split-max-parts 8 --use-copy-binary --restart"))
		Expect(strings.Join(c.Args, " ")).NotTo(ContainSubstring("--resume"))
		// Source password travels via the prelude-assembled passfile.
		Expect(c.Command[2]).To(ContainSubstring("PGPASSFILE"))
		envNames := map[string]string{}
		for _, e := range c.Env {
			envNames[e.Name] = e.Value
		}
		Expect(envNames).To(HaveKey("PGCOPYDB_SOURCE_PGURI"))
		Expect(envNames["PGCOPYDB_SOURCE_PGURI"]).NotTo(ContainSubstring("password"))
		Expect(*job.Spec.BackoffLimit).To(Equal(int32(0)))
		Expect(*job.Spec.Template.Spec.SecurityContext.RunAsUser).To(Equal(int64(65532)))

		m = getMigration(name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(m.Status.Attempts).To(Equal(int32(1)))
		Expect(m.Status.JobName).To(Equal(name + "-run-1"))
		Expect(m.Status.StartedAt).NotTo(BeNil())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionValidated)).To(BeTrue())
		Expect(meta.IsStatusConditionFalse(m.Status.Conditions, v1beta1.ConditionCloneCompleted)).To(BeTrue())
	})

	It("completes when the worker Job succeeds", func() {
		const name = "mig-complete"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		passGate(ctx, newReconciler(), name)
		finishJob(ctx, name+"-run-1", true)

		m := reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(m.Status.CompletedAt).NotTo(BeNil())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete)).To(BeTrue())

		// Terminal state is absorbing: another pass changes nothing.
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Attempts).To(Equal(int32(1)))
	})

	// A Migration stored under an older CRD has no follow.mode, so this object is one.
	It("runs a follow Migration without a mode as before and lets it change", func() {
		for _, tc := range []struct {
			name    string
			workers int32
			tables  []string
		}{
			{"mig-no-mode", 0, nil},
			{"mig-no-mode-workers", 3, []string{"app.orders"}},
		} {
			m := validMigration(tc.name)
			m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, WalWorkers: tc.workers, HighTrafficTables: tc.tables}
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			DeferCleanup(removeMigration, ctx, tc.name)
			passGate(ctx, newReconciler(), tc.name)

			m = getMigration(tc.name)
			Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionValidated)).To(BeTrue())
			env := fetchJob(ctx, tc.name+"-run-1").Spec.Template.Spec.Containers[0].Env
			Expect(env).NotTo(ContainElement(HaveField("Name", "PGCOPYDB_FOLLOW_MODE")))

			m.Spec.Cutover.Approved = true
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
		}
	})

	It("puts the major version gate in the preflight Job when requested", func() {
		const name = "mig-same-major"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.Preflight = &v1beta1.PreflightOptions{RequireSameMajorVersion: true}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		reconcileAndGet(ctx, newReconciler(), name)
		reconcileAndGet(ctx, newReconciler(), name)
		c := fetchJob(ctx, name+"-preflight").Spec.Template.Spec.Containers[0]
		script := strings.Join(append(append([]string{}, c.Command...), c.Args...), "\n")
		Expect(script).To(ContainSubstring("spec.preflight.requireSameMajorVersion"))
	})

	It("fails a major version mismatch with the gate's line in the condition", func() {
		const name = "mig-same-major-fail"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.Preflight = &v1beta1.PreflightOptions{RequireSameMajorVersion: true}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		r := newReconciler()
		r.Logs = &fakeLogs{out: "preflight failed:\npreflight: source major 16 differs from target major 17 (spec.preflight.requireSameMajorVersion)\n"}
		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		validated := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
		Expect(validated).NotTo(BeNil())
		Expect(validated.Reason).To(Equal("PreflightFailed"))
		Expect(validated.Message).To(ContainSubstring("source major 16 differs from target major 17"))
	})

	It("ends a passed dry run at the preflight without a worker Job", func() {
		const name = "mig-dry-run"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.DryRun = true
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		r := newReconciler()
		r.Logs = &fakeLogs{out: "ok: connectivity source\nok: connectivity target\n" +
			wouldPrefixClone + `GRANT CREATE ON SCHEMA public TO "app"` + "\npreflight: all checks passed\n"}
		rec := r.Recorder.(*events.FakeRecorder)
		passGate(ctx, r, name)

		m = getMigration(name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(m.Status.CompletedAt).NotTo(BeNil())
		Expect(m.Status.Attempts).To(BeZero())
		Expect(m.Status.JobName).To(BeEmpty())
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionValidated)).To(BeTrue())
		complete := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionComplete)
		Expect(complete).NotTo(BeNil())
		Expect(complete.Status).To(Equal(metav1.ConditionTrue))
		Expect(complete.Reason).To(Equal("DryRunSucceeded"))
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())
		evs := drainEvents(rec)
		Expect(evs).To(ContainElement(ContainSubstring(`PreflightWouldRemediate GRANT CREATE ON SCHEMA public TO "app"`)))
		Expect(evs).To(ContainElement(ContainSubstring("2 checks passed, 1 grants would be applied")))
		Expect(evs).To(ContainElement(ContainSubstring("DryRunSucceeded")))

		// Terminal state is absorbing: another pass writes and emits nothing.
		after := reconcileAndGet(ctx, r, name)
		Expect(after.ResourceVersion).To(Equal(m.ResourceVersion))
		Expect(drainEvents(rec)).To(BeEmpty())
		err = k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())
	})

	It("fails a dry run whose preflight fails, without a worker Job", func() {
		const name = "mig-dry-run-fail"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.DryRun = true
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		r := newReconciler()
		r.Logs = &fakeLogs{out: "preflight failed:\npreflight: target role \"app\" lacks CREATE on the target database"}
		reconcileAndGet(ctx, r, name)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-preflight", false)
		m = reconcileAndGet(ctx, r, name)

		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(m.Status.Attempts).To(BeZero())
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed).NotTo(BeNil())
		Expect(failed.Reason).To(Equal("PreflightFailed"))
		Expect(meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionComplete)).To(BeNil())
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, &batchv1.Job{})
		Expect(errors.IsNotFound(err)).To(BeTrue())
	})

	It("retries with --resume and fails after the budget", func() {
		const name = "mig-retry"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 1 // 1 retry, so 2 attempts total
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passGate(ctx, newReconciler(), name)

		finishJob(ctx, name+"-run-1", false)
		reconcileAndGet(ctx, newReconciler(), name) // observes failure, hands the retry to the gate
		m = passRetryGate(ctx, newReconciler(), name)

		job2 := fetchJob(ctx, name+"-run-2")
		args := strings.Join(job2.Spec.Template.Spec.Containers[0].Args, " ")
		Expect(args).To(ContainSubstring("--resume"))
		Expect(args).To(ContainSubstring("--not-consistent"))
		Expect(m.Status.Attempts).To(Equal(int32(2)))

		// The budget waits for the gate's verdict: attempt 2 may yet prove exempt.
		finishJob(ctx, name+"-run-2", false)
		held := reconcileAndGet(ctx, newReconciler(), name)
		Expect(held.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed))
		final := passRetryGate(ctx, newReconciler(), name)
		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("BackoffLimitExceeded"))
		Expect(failed.Message).To(HavePrefix("retry budget exhausted after 2 attempts (0 exempt): attempt 2 failed: " + jobFailedMsg))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-3", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
	})

	It("fails without a fresh attempt when the final attempt's Job vanishes", func() {
		const name = "mig-vanished-budget"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 1 // 1 retry, so 2 attempts total
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passGate(ctx, newReconciler(), name) // run-1
		finishJob(ctx, name+"-run-1", false)
		reconcileAndGet(ctx, newReconciler(), name) // observes failure, clears jobName
		passRetryGate(ctx, newReconciler(), name)   // run-2, the final attempt

		// The final attempt's Job disappears while the budget is spent (TTL or
		// manual delete): the next pass must fail instead of starting a third
		// attempt. Background propagation, because envtest never removes the
		// orphan finalizer that a default Job delete would leave behind.
		Expect(k8sClient.Delete(ctx, fetchJob(ctx, name+"-run-2"),
			client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("BackoffLimitExceeded"))
		Expect(failed.Message).To(Equal("retry budget exhausted after 2 attempts (0 exempt)"))
		Expect(m.Status.Attempts).To(Equal(int32(2)))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-3", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		// A vanished Job is no failure: the budget check runs before the gate, which never probes.
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-gate-3", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
	})

	It("keeps a database error ahead of later termination summaries", func() {
		const name = "mig-error-surface"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 1 // 1 retry, so 2 attempts total
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		const lastError = `pg_restore: error: could not execute query: ERROR:  relation "public.events_2026_01_customer_id_occurred_at_idx" does not exist`
		r := newReconciler()
		r.Logs = &fakeLogs{out: `{"error_severity":"INFO","message":"STEP 1: setup"}` + "\n" +
			`{"error_severity":"WARNING","message":"pg_restore: error: could not execute query: ERROR:  relation \"public.events_2026_01_customer_id_occurred_at_idx\" does not exist"}` + "\n" +
			`{"error_severity":"ERROR","message":"Failed to prepare schema on the target database, see above for details"}` + "\n" +
			`{"error_severity":"ERROR","message":"clone process 809 has terminated [6]"}` + "\n" +
			`{"error_severity":"FATAL","message":"Terminating all processes in our process group"}` + "\n"}
		rec := r.Recorder.(*events.FakeRecorder)

		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		reconcileAndGet(ctx, r, name) // failure observed: the retry event carries the log detail
		Expect(drainEvents(rec)).To(ContainElement(SatisfyAll(
			ContainSubstring("AttemptFailed"), ContainSubstring(lastError))))

		passRetryGate(ctx, r, name) // run-2
		finishJob(ctx, name+"-run-2", false)
		reconcileAndGet(ctx, r, name)
		// Budget spent at the gate's pass: the Failed condition carries the log detail.
		final := passRetryGate(ctx, r, name)
		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Message).To(ContainSubstring(jobFailedMsg))
		Expect(failed.Message).To(ContainSubstring(lastError))
		Expect(failed.Message).NotTo(ContainSubstring("Terminating all processes"))
	})

	It("fails fast when the worker hits a permission error", func() {
		const name = "mig-permission-denied"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 3 // budget must stay unspent
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		const denied = "pg_restore: error: could not execute query: ERROR:  permission denied for schema public"
		r := newReconciler()
		r.Logs = &fakeLogs{out: `{"error_severity":"ERROR","message":"` + denied + `"}` + "\n" +
			`{"error_severity":"ERROR","message":"Failed to prepare schema on the target database, see above for details"}` + "\n"}
		rec := r.Recorder.(*events.FakeRecorder)

		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		final := reconcileAndGet(ctx, r, name)

		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("PermissionDenied"))
		Expect(failed.Message).To(SatisfyAll(
			ContainSubstring("attempt 1"), ContainSubstring("permission denied for schema public")))
		clone := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionCloneCompleted)
		Expect(clone.Reason).To(Equal("CloneFailed"))
		Expect(final.Status.Attempts).To(Equal(int32(1)))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-2", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("PermissionDenied")))
	})

	It("fails fast when the worker runs out of disk space", func() {
		const name = "mig-disk-full"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 3 // budget must stay unspent
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		const full = "[SQLite 13: database or disk is full]: database or disk is full"
		r := newReconciler()
		r.Logs = &fakeLogs{out: `{"error_severity":"ERROR","message":"` + full + `"}` + "\n" +
			`{"error_severity":"ERROR","message":"Failed to execute SQLite query, see above for details"}` + "\n" +
			`{"error_severity":"ERROR","message":"follow process 10 has terminated [12]"}` + "\n"}
		rec := r.Recorder.(*events.FakeRecorder)

		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		final := reconcileAndGet(ctx, r, name)

		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("DiskFull"))
		Expect(failed.Message).To(SatisfyAll(ContainSubstring("attempt 1"), ContainSubstring(full)))
		Expect(final.Status.Attempts).To(Equal(int32(1)))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-2", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("DiskFull")))
	})

	It("fails fast when the apply names a column the target lacks", func() {
		const name = "mig-schema-drift"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 3 // budget must stay unspent
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		const drift = `[TARGET 60] [42703] ERROR:  column "extra" of relation "t" does not exist`
		r := newReconciler()
		r.Logs = &fakeLogs{out: `{"error_severity":"ERROR","message":"[TARGET 60] [42703] ERROR:  column \"extra\" of relation \"t\" does not exist"}` + "\n" +
			`{"error_severity":"ERROR","message":"[TARGET 60] Context: Failed to receive pipeline sync"}` + "\n" +
			`{"error_severity":"ERROR","message":"follow process 4 has terminated [12]"}` + "\n"}
		rec := r.Recorder.(*events.FakeRecorder)

		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		final := reconcileAndGet(ctx, r, name)

		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("SchemaDrift"))
		Expect(failed.Message).To(SatisfyAll(ContainSubstring("attempt 1 failed on a missing target column"),
			ContainSubstring(drift), ContainSubstring("create a new Migration, which copies the schema from the source again")))
		Expect(final.Status.Attempts).To(Equal(int32(1)))
		Expect(errors.IsNotFound(k8sClient.Get(ctx,
			types.NamespacedName{Name: name + "-run-2", Namespace: testNS}, &batchv1.Job{}))).To(BeTrue())
		Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("SchemaDrift")))
	})

	It("classifies a disk-full line read after a failed worker log read", func() {
		const name = "mig-disk-full-log-blip"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 3 // budget must stay unspent
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		r := newReconciler()
		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		logs := &fakeLogs{err: fmt.Errorf("net/http: TLS handshake timeout")}
		r.Logs = logs
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).To(MatchError(ContainSubstring("TLS handshake timeout")))
		m = getMigration(name)
		Expect(m.Status.Phase).NotTo(Equal(v1beta1.PhaseFailed), "%v", m.Status.Conditions)
		Expect(m.Status.JobName).To(Equal(name+"-run-1"), "the failed attempt must not be retried yet")

		const full = "[SQLite 13: database or disk is full]: database or disk is full"
		logs.err, logs.out = nil, `{"error_severity":"ERROR","message":"`+full+`"}`+"\n"
		final := reconcileAndGet(ctx, r, name)
		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("DiskFull"))
		Expect(failed.Message).To(SatisfyAll(ContainSubstring("attempt 1"), ContainSubstring(full)))
		Expect(final.Status.Attempts).To(Equal(int32(1)))
	})

	It("retries with the read error once worker logs stay unreadable", func() {
		const name = "mig-error-nologs"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.BackoffLimit = 1 // CRD defaulting forbids 0 via omitempty
		Expect(k8sClient.Create(ctx, m)).To(Succeed())

		const unreadable = `the pod log was not readable (pods "gone" not found)`
		r := newReconciler()
		r.Logs = &fakeLogs{err: fmt.Errorf("pods \"gone\" not found")}
		rec := r.Recorder.(*events.FakeRecorder)
		passGate(ctx, r, name) // run-1
		finishJob(ctx, name+"-run-1", false)
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).To(MatchError(ContainSubstring(`pods "gone" not found`)), "inside the window the read is retried")

		r.now = func() time.Time { return time.Now().Add(failedLogGrace + time.Second) }
		reconcileAndGet(ctx, r, name) // retry scheduled
		Expect(drainEvents(rec)).To(ContainElement(SatisfyAll(
			ContainSubstring("AttemptFailed"), ContainSubstring(unreadable))))
		passRetryGate(ctx, r, name) // run-2
		finishJob(ctx, name+"-run-2", false)
		reconcileAndGet(ctx, r, name)
		// Budget spent at the gate's pass.
		final := passRetryGate(ctx, r, name)
		Expect(final.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		failed := meta.FindStatusCondition(final.Status.Conditions, v1beta1.ConditionFailed)
		Expect(failed.Reason).To(Equal("BackoffLimitExceeded"))
		Expect(failed.Message).To(SatisfyAll(ContainSubstring(jobFailedMsg), ContainSubstring(unreadable)))
		Expect(failed.Message).NotTo(ContainSubstring("last error"))
	})

	It("renders filters into an owned ConfigMap and wires the flag", func() {
		const name = "mig-filters"
		defer removeMigration(ctx, name)
		m := validMigration(name)
		m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeSchemas: []string{"audit"}}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		passGate(ctx, newReconciler(), name)

		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-filters", Namespace: testNS}, cm)).To(Succeed())
		Expect(cm.Data["filters.ini"]).To(Equal("[exclude-schema]\naudit\n"))

		job := fetchJob(ctx, name+"-run-1")
		Expect(strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")).
			To(ContainSubstring("--filters /etc/pgcopydb/conf/filters.ini"))
	})

	It("suspends by deleting the worker and resumes with a fresh attempt", func() {
		const name = "mig-suspend"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		passGate(ctx, newReconciler(), name)

		m := getMigration(name)
		m.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseSuspended))
		Expect(m.Status.JobName).To(BeEmpty())
		// The stopped attempt did not fail, so it does not spend the budget.
		Expect(m.Status.ExemptAttempts).To(Equal(int32(1)))
		// Foreground deletion in envtest leaves the object with a deletion
		// timestamp (no GC runs); that is the observable "being deleted".
		job := &batchv1.Job{}
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-run-1", Namespace: testNS}, job)
		if err == nil {
			Expect(job.DeletionTimestamp.IsZero()).To(BeFalse())
		} else {
			Expect(errors.IsNotFound(err)).To(BeTrue())
		}

		m.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		// The resume waits for the retry gate, and a held Migration must not read Suspended.
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionRetryHeld)).To(BeTrue())
		Expect(m.Status.Attempts).To(Equal(int32(1)))
		m = passRetryGate(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(m.Status.Attempts).To(Equal(int32(2)))
		args := strings.Join(fetchJob(ctx, fmt.Sprintf("%s-run-2", name)).Spec.Template.Spec.Containers[0].Args, " ")
		Expect(args).To(ContainSubstring("--resume"))
	})

	It("suspends during the gate by deleting the preflight and re-runs it on resume", func() {
		const name = "mig-suspend-gate"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		// Move through Pending, then create the unfinished preflight.
		reconcileAndGet(ctx, newReconciler(), name)
		// The Migration sits mid-gate, where remediation may be writing to the databases.
		reconcileAndGet(ctx, newReconciler(), name)
		Expect(fetchJob(ctx, name+"-preflight")).NotTo(BeNil())

		m := getMigration(name)
		m.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseSuspended))
		job := &batchv1.Job{}
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name + "-preflight", Namespace: testNS}, job)
		if err == nil {
			Expect(job.DeletionTimestamp.IsZero()).To(BeFalse())
		} else {
			Expect(errors.IsNotFound(err)).To(BeTrue())
		}

		m.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		Expect(fetchJob(ctx, name+"-preflight")).NotTo(BeNil())
		finishJob(ctx, name+"-preflight", true)
		m = reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
	})

	It("converges without error or duplicate events when a pass holds a stale object", func() {
		const name = "mig-stale"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())

		// Clear the universal gate first so pass A starts the worker attempt.
		reconcileAndGet(ctx, newReconciler(), name)
		reconcileAndGet(ctx, newReconciler(), name)
		finishJob(ctx, name+"-preflight", true)

		// Pass B's view of the world: fetched before pass A writes status.
		stale := getMigration(name)
		base := stale.DeepCopy()

		// Pass A: creates the Job, emits AttemptStarted, writes status. The
		// Migration's resourceVersion moves past what pass B holds.
		r := newReconciler()
		rec := r.Recorder.(*events.FakeRecorder)
		_, err := r.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: name, Namespace: testNS},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(ContainElement(ContainSubstring("AttemptStarted")))

		// Pass B replays the attempt from its stale copy. The Job already
		// exists, so AttemptStarted must not fire again, and the status
		// patch must land despite the stale resourceVersion (a full Update
		// here is exactly the conflict seen in production).
		_, err = r.startAttempt(ctx, stale, base)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).NotTo(ContainElement(ContainSubstring("AttemptStarted")))

		// A follow-up pass converges on single-attempt state.
		m := reconcileAndGet(ctx, newReconciler(), name)
		Expect(m.Status.Attempts).To(Equal(int32(1)))
		Expect(m.Status.JobName).To(Equal(name + "-run-1"))
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionValidated)).To(BeTrue())
		Expect(fetchJob(ctx, name+"-run-1")).NotTo(BeNil())
	})

	It("distills the preflight pod state into a wait detail", func() {
		const jobName = "wait-detail-job"
		r := newReconciler()

		// makePod fabricates one labeled pod and stamps the given status;
		// envtest runs no kubelet, so tests own the status subresource.
		makePod := func(name string, status corev1.PodStatus) *corev1.Pod {
			GinkgoHelper()
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: testNS,
					Labels: map[string]string{jobNameLabel: jobName},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: testPodContainer, Image: testPodImage}},
				},
			}
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)) })
			pod.Status = status
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			return pod
		}

		By("returning nothing while no pod exists")
		Expect(r.preflightWaitDetail(ctx, testNS, jobName)).To(Equal(""))

		By("returning nothing for the transient ContainerCreating state")
		pod := makePod("wd-creating", corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: testPodContainer, Image: testPodImage,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
			}},
		})
		Expect(r.preflightWaitDetail(ctx, testNS, jobName)).To(Equal(""))
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())

		By("surfacing an unschedulable pod with the scheduler's message")
		pod = makePod("wd-unsched", corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes match the selector",
			}},
		})
		Expect(r.preflightWaitDetail(ctx, testNS, jobName)).
			To(Equal("pod unschedulable: 0/3 nodes match the selector"))
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())

		By("surfacing a message-less init-container waiting reason bare")
		pod = makePod("wd-initwait", corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "init", Image: testPodImage,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
			}},
		})
		Expect(r.preflightWaitDetail(ctx, testNS, jobName)).To(Equal("ImagePullBackOff"))
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())

		By("skipping running containers to reach the waiting one")
		pod = makePod("wd-mixed", corev1.PodStatus{
			Phase: corev1.PodPending,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "sidecar", Image: testPodImage,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				{Name: testPodContainer, Image: testPodImage,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}},
			},
		})
		Expect(r.preflightWaitDetail(ctx, testNS, jobName)).To(Equal("CrashLoopBackOff"))
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())

		By("degrading to nothing when the pod list itself fails")
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		Expect(r.preflightWaitDetail(cancelled, testNS, jobName)).To(Equal(""))

		By("propagating the same list failure from deleteJobPods, which must not eat it")
		Expect(r.deleteJobPods(cancelled, testNS, jobName)).To(HaveOccurred())
	})
})

// The one place the watch topology is declared: a manager built against the
// envtest API server must accept it, or the operator could not start at all.
// The manager is never started, so nothing needs tearing down.
var _ = Describe("SetupWithManager", func() {
	It("registers the Migration controller with its owned watches", func() {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  kscheme.Scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
		})
		Expect(err).NotTo(HaveOccurred())
		r := &MigrationReconciler{
			Client:   mgr.GetClient(),
			Scheme:   mgr.GetScheme(),
			Recorder: events.NewFakeRecorder(10),
		}
		Expect(r.SetupWithManager(mgr)).To(Succeed())
	})
})
