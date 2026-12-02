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
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
)

const (
	heldSnapshotID = "000005E3-00000007-1"
	heldNode       = "node-a"
	heldTable      = "public.held"
)

func holdSnapshotMigration(name string) *v1beta1.Migration {
	m := validMigration(name)
	m.Spec.Clone.DropIfExists = true
	m.Spec.Follow = &v1beta1.FollowOptions{
		Enabled: true, Plugin: v1beta1.PluginPGOutput, Mode: v1beta1.FollowModePerformance, HoldSnapshot: true,
	}
	return m
}

// heldBy records a ready holder for attempt, as ensureSnapshotHolder leaves it.
func heldBy(m *v1beta1.Migration, attempt int32) {
	m.Status.SnapshotHolder = &v1beta1.SnapshotHolderStatus{
		JobName: snapshotHolderJobName(m, attempt), Attempt: attempt,
		PodName: "holder-pod", NodeName: heldNode, Snapshot: heldSnapshotID,
	}
}

func workerArgs(job *batchv1.Job) string {
	return strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
}

func workerSetup(job *batchv1.Job) string {
	return job.Spec.Template.Spec.Containers[0].Command[2]
}

// requiredNodes lists the node names each required term pins, so a test can
// tell a pin ANDed into every term from one ORed beside them.
func requiredNodes(a *corev1.Affinity) [][]string {
	if a == nil || a.NodeAffinity == nil || a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	var out [][]string
	for _, term := range a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		var nodes []string
		for _, f := range term.MatchFields {
			if f.Key == metav1.ObjectNameField {
				nodes = append(nodes, f.Values...)
			}
		}
		out = append(out, nodes)
	}
	return out
}

// TestBuildJob_HoldSnapshot pins the worker argv under holdSnapshot. --restart
// would drop the slot the holder created, and --not-consistent would copy the
// remaining tables under a new snapshot, which the slot then replays twice.
func TestBuildJob_HoldSnapshot(t *testing.T) {
	t.Run("the first attempt copies under the held snapshot", func(t *testing.T) {
		m := holdSnapshotMigration("held")
		heldBy(m, 1)
		job, err := buildJob(m, testRunnerImage, 1)
		if err != nil {
			t.Fatal(err)
		}
		args := workerArgs(job)
		if !strings.Contains(args, "--snapshot "+heldSnapshotID) {
			t.Fatalf("args lack the held snapshot: %s", args)
		}
		for _, flag := range []string{"--restart", "--resume", "--not-consistent"} {
			if strings.Contains(args, flag) {
				t.Fatalf("args carry %s: %s", flag, args)
			}
		}
		if got := requiredNodes(job.Spec.Template.Spec.Affinity); len(got) != 1 || !slices.Equal(got[0], []string{heldNode}) {
			t.Fatalf("required node terms = %v, want the holder's node", got)
		}
	})

	t.Run("a resume reads under the same snapshot", func(t *testing.T) {
		m := holdSnapshotMigration("held")
		heldBy(m, 1)
		m.Status.Attempts = 1
		job, err := buildJob(m, testRunnerImage, 2)
		if err != nil {
			t.Fatal(err)
		}
		args := workerArgs(job)
		if !strings.Contains(args, "--resume") || !strings.Contains(args, "--snapshot "+heldSnapshotID) {
			t.Fatalf("args do not resume under the held snapshot: %s", args)
		}
		if strings.Contains(args, "--not-consistent") || strings.Contains(args, "--restart") {
			t.Fatalf("a held resume must stay consistent: %s", args)
		}
	})

	t.Run("a start-over copies under the new holder without stream cleanup", func(t *testing.T) {
		m := holdSnapshotMigration("held")
		heldBy(m, 3)
		m.Status.Attempts = 2
		meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{
			Type: v1beta1.ConditionCloneCompleted, Status: metav1.ConditionFalse, Reason: reasonSnapshotLost,
		})
		job, err := buildJob(m, testRunnerImage, 3)
		if err != nil {
			t.Fatal(err)
		}
		args := workerArgs(job)
		if strings.Contains(args, "--restart") || strings.Contains(args, "--resume") {
			t.Fatalf("a start-over under a holder must neither restart nor resume: %s", args)
		}
		if !strings.Contains(args, "--drop-if-exists") || !strings.Contains(args, "--snapshot "+heldSnapshotID) {
			t.Fatalf("args = %s", args)
		}
		// The holder already dropped the old slot and created the new one.
		if strings.Contains(workerSetup(job), "stream cleanup") {
			t.Fatalf("the worker setup drops the holder's slot:\n%s", workerSetup(job))
		}
	})

	t.Run("after the release a resume works as without holdSnapshot", func(t *testing.T) {
		m := holdSnapshotMigration("held")
		heldBy(m, 1)
		m.Status.SnapshotHolder.Released = true
		m.Status.Attempts = 1
		job, err := buildJob(m, testRunnerImage, 2)
		if err != nil {
			t.Fatal(err)
		}
		args := workerArgs(job)
		if !strings.Contains(args, "--resume --not-consistent") || strings.Contains(args, "--snapshot") {
			t.Fatalf("args = %s", args)
		}
		if got := requiredNodes(job.Spec.Template.Spec.Affinity); got != nil {
			t.Fatalf("a released holder still pins the worker: %v", got)
		}
	})

	t.Run("the pin joins every required term of the user and leaves the spec alone", func(t *testing.T) {
		m := holdSnapshotMigration("held")
		heldBy(m, 1)
		zone := corev1.NodeSelectorRequirement{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}
		m.Spec.Runner.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{MatchExpressions: []corev1.NodeSelectorRequirement{zone}},
				{MatchExpressions: []corev1.NodeSelectorRequirement{zone}},
			}},
		}}
		job, err := buildJob(m, testRunnerImage, 1)
		if err != nil {
			t.Fatal(err)
		}
		got := requiredNodes(job.Spec.Template.Spec.Affinity)
		if len(got) != 2 || !slices.Equal(got[0], []string{heldNode}) || !slices.Equal(got[1], []string{heldNode}) {
			t.Fatalf("required node terms = %v, want the holder's node in both", got)
		}
		for _, term := range m.Spec.Runner.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			if len(term.MatchFields) != 0 {
				t.Fatal("buildJob changed the Migration's own affinity")
			}
		}
	})
}

func TestBuildSnapshotHolderJob(t *testing.T) {
	m := holdSnapshotMigration("held")
	ttl := int32(60)
	m.Spec.TTLSecondsAfterFinished = &ttl
	m.Spec.Runner.Resources = corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("3"), corev1.ResourceMemory: resource.MustParse("4Gi"),
	}}
	job, err := buildSnapshotHolderJob(m, testRunnerImage, 2)
	if err != nil {
		t.Fatal(err)
	}
	if job.Name != "held-snapshot-2" {
		t.Fatalf("name = %s", job.Name)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if want := pgcopydb.SnapshotArgs(&m.Spec, m.Namespace, m.Name); !slices.Equal(c.Args, want) {
		t.Fatalf("args = %v, want %v", c.Args, want)
	}
	setup := c.Command[2]
	slot := effectiveSlotName(m)
	for _, want := range []string{
		"pgcopydb stream cleanup --dir " + pgcopydb.WorkDir + " --slot-name " + slot + " --origin " + slot,
		`DROP PUBLICATION IF EXISTS "` + slot + `"`,
		"rm -rf " + pgcopydb.WorkDir,
	} {
		if !strings.Contains(setup, want) {
			t.Fatalf("setup lacks %q:\n%s", want, setup)
		}
	}
	if strings.Index(setup, "stream cleanup") > strings.Index(setup, "rm -rf") {
		t.Fatal("the work directory goes before stream cleanup reads its catalog")
	}
	if strings.Contains(setup, "$$") {
		t.Fatal("kubelet reduces $$ to $, which corrupts the DO block")
	}
	if !slices.Contains(c.Env, corev1.EnvVar{Name: "PGCOPYDB_FOLLOW_MODE", Value: v1beta1.FollowModePerformance}) {
		t.Fatal("the holder must lay out the work directory in the worker's follow mode")
	}
	if got := c.Resources.Requests[corev1.ResourceCPU]; got.Cmp(resource.MustParse("100m")) != 0 {
		t.Fatalf("cpu request = %s, want the cap", got.String())
	}
	if got := c.Resources.Requests[corev1.ResourceMemory]; got.Cmp(resource.MustParse("256Mi")) != 0 {
		t.Fatalf("memory request = %s, want the cap", got.String())
	}
	if m.Spec.Runner.Resources.Requests.Cpu().Cmp(resource.MustParse("3")) != 0 {
		t.Fatal("the holder builder changed the Migration's resources")
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.TTLSecondsAfterFinished != nil {
		t.Fatalf("backoffLimit = %v, ttl = %v", job.Spec.BackoffLimit, job.Spec.TTLSecondsAfterFinished)
	}
}

// A start-over without dropIfExists would wipe the work directory and then
// resume into a target that holds the earlier objects, so it gets no holder.
func TestNeedsNewHolder(t *testing.T) {
	lost := func(m *v1beta1.Migration) {
		meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{
			Type: v1beta1.ConditionCloneCompleted, Status: metav1.ConditionFalse, Reason: reasonSnapshotLost,
		})
	}
	cases := []struct {
		name    string
		mutate  func(*v1beta1.Migration)
		attempt int32
		want    bool
	}{
		{"the first attempt", func(*v1beta1.Migration) {}, 1, true},
		{"a resume", func(m *v1beta1.Migration) { heldBy(m, 1) }, 2, false},
		{"a start-over", func(m *v1beta1.Migration) { heldBy(m, 1); lost(m) }, 2, true},
		{"a start-over without dropIfExists", func(m *v1beta1.Migration) {
			heldBy(m, 1)
			lost(m)
			m.Spec.Clone.DropIfExists = false
		}, 2, false},
		{"after the release", func(m *v1beta1.Migration) {
			heldBy(m, 1)
			m.Status.SnapshotHolder.Released = true
			lost(m)
		}, 2, false},
		{"without holdSnapshot", func(m *v1beta1.Migration) { m.Spec.Follow.HoldSnapshot = false }, 1, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := holdSnapshotMigration("held")
			c.mutate(m)
			if got := needsNewHolder(m, c.attempt); got != c.want {
				t.Fatalf("needsNewHolder = %v, want %v", got, c.want)
			}
		})
	}
}

func TestValidateHoldSnapshot(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1beta1.Migration)
		ok     bool
	}{
		{"a plain live migration", func(*v1beta1.Migration) {}, true},
		{"extension filters", func(m *v1beta1.Migration) {
			m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeExtensions: []string{"hypopg"}}
		}, true},
		{"table filters", func(m *v1beta1.Migration) {
			m.Spec.Clone.Filters = &v1beta1.Filters{ExcludeTables: []string{heldTable}}
		}, false},
		{"schema filters", func(m *v1beta1.Migration) {
			m.Spec.Clone.Filters = &v1beta1.Filters{IncludeOnlySchemas: []string{publicSchema}}
		}, false},
		{"a publication", func(m *v1beta1.Migration) { m.Spec.Follow.Publication = "pub" }, false},
		{"WAL workers", func(m *v1beta1.Migration) { m.Spec.Follow.WalWorkers = 2 }, false},
		{"follow off", func(m *v1beta1.Migration) { m.Spec.Follow.Enabled = false }, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := holdSnapshotMigration("held")
			c.mutate(m)
			if err := validateHoldSnapshot(m); (err == nil) != c.ok {
				t.Fatalf("validateHoldSnapshot = %v, want ok=%v", err, c.ok)
			}
		})
	}
}

var _ = Describe("Snapshot holder", func() {
	ctx := context.Background()

	getM := func(name string) *v1beta1.Migration {
		GinkgoHelper()
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		return m
	}
	jobAbsent := func(name string) bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, &batchv1.Job{}))
	}
	expectHold := func(m *v1beta1.Migration, status metav1.ConditionStatus, reason string) {
		GinkgoHelper()
		c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionRetryHeld)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(status), "%s: %s", c.Reason, c.Message)
		Expect(c.Reason).To(Equal(reason), c.Message)
	}

	// runHolder fabricates the holder's running pod on heldNode and its log line, as
	// the kubelet and pgcopydb snapshot would. envtest runs neither.
	runHolder := func(r *MigrationReconciler, jobName string) {
		GinkgoHelper()
		job := fetchJob(ctx, jobName)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: jobName + "-pod", Namespace: testNS,
				Labels: map[string]string{batchv1.ControllerUidLabel: string(job.UID), jobNameLabel: jobName},
			},
			Spec: corev1.PodSpec{
				NodeName:      heldNode,
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: testPodContainer, Image: testPodImage}},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)) })
		pod.Status.Phase = corev1.PodRunning
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		logs := gateLogs(r)
		if logs.byJob == nil {
			logs.byJob = map[string]string{}
		}
		logs.byJob[jobName] = `{"error_severity":"INFO","message":"Created logical replication slot"}` + "\n" + heldSnapshotID + "\n"
	}

	It("resumes a suspended copy under the held snapshot and holds a start-over for approval", func() {
		const name = "mig-hold-snapshot"
		defer removeMigration(ctx, name)
		m := holdSnapshotMigration(name)
		m.Spec.Clone.StartOver = v1beta1.StartOverManual
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		r := newReconciler()
		r.Sentinel = &fakeSentinel{}
		gateLogs(r)

		By("starting the holder before the first worker")
		passGate(ctx, r, name)
		holder := snapshotHolderJobName(m, 1)
		Expect(fetchJob(ctx, holder)).NotTo(BeNil())
		Expect(jobAbsent(name + "-run-1")).To(BeTrue())
		m = reconcileAndGet(ctx, r, name)
		expectHold(m, metav1.ConditionTrue, reasonSnapshotHolderStarting)

		By("starting the first worker once the holder exported its snapshot")
		runHolder(r, holder)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.JobName).To(Equal(name + "-run-1"))
		Expect(m.Status.SnapshotHolder.Snapshot).To(Equal(heldSnapshotID))
		Expect(m.Status.SnapshotHolder.NodeName).To(Equal(heldNode))
		run1 := fetchJob(ctx, name+"-run-1")
		Expect(workerArgs(run1)).To(ContainSubstring("--snapshot " + heldSnapshotID))
		Expect(workerArgs(run1)).NotTo(ContainSubstring("--restart"))
		Expect(requiredNodes(run1.Spec.Template.Spec.Affinity)).To(Equal([][]string{{heldNode}}))
		expectHold(m, metav1.ConditionFalse, reasonGatePassed)

		By("suspending: the worker goes, the holder stays, and the attempt does not count")
		m.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseSuspended))
		Expect(m.Status.ExemptAttempts).To(Equal(int32(1)))
		Expect(fetchJob(ctx, holder).DeletionTimestamp.IsZero()).To(BeTrue())
		Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).To(ContainElement(ContainSubstring("SnapshotRetained")))

		By("resuming under the held snapshot")
		m.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = passRetryGate(ctx, r, name)
		Expect(m.Status.JobName).To(Equal(name + "-run-2"))
		args := workerArgs(fetchJob(ctx, name+"-run-2"))
		Expect(args).To(ContainSubstring("--resume"))
		Expect(args).To(ContainSubstring("--snapshot " + heldSnapshotID))
		Expect(args).NotTo(ContainSubstring("--not-consistent"))

		By("losing the holder: the next attempt can only start over and waits for approval")
		Expect(k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: holder + "-pod", Namespace: testNS}},
			client.GracePeriodSeconds(0))).To(Succeed())
		gateLogs(r).byJob[name+"-run-2"] = `{"error_severity":"FATAL","message":"Failed to use given --snapshot \"` + heldSnapshotID + `\""}` + "\n"
		finishJob(ctx, name+"-run-2", false)
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.SnapshotHolder.Lost).To(BeTrue())
		Expect(snapshotLost(m)).To(BeTrue())
		m = reconcileAndGet(ctx, r, name)
		expectHold(m, metav1.ConditionTrue, reasonStartOverApproval)
		held := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionRetryHeld)
		Expect(held.Message).To(ContainSubstring("startOverApprovedAttempt to 3"))
		Expect(jobAbsent(snapshotHolderJobName(m, 3))).To(BeTrue())

		By("approving attempt 3: the old holder goes first")
		m.Spec.Clone.StartOverApprovedAttempt = 3
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		expectHold(m, metav1.ConditionTrue, reasonSnapshotHolderStarting)
		Expect(fetchJob(ctx, holder).DeletionTimestamp.IsZero()).To(BeFalse())

		By("starting the new holder once the old one is gone")
		// envtest runs no garbage collector, so the foreground delete never finishes on its own.
		old := fetchJob(ctx, holder)
		old.Finalizers = nil
		Expect(k8sClient.Update(ctx, old)).To(Succeed())
		Eventually(func() bool { return jobAbsent(holder) }).Should(BeTrue())
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.SnapshotHolder.JobName).To(Equal(snapshotHolderJobName(m, 3)))
		Expect(fetchJob(ctx, snapshotHolderJobName(m, 3))).NotTo(BeNil())
		Expect(m.Status.Attempts).To(Equal(int32(2)))
	})

	It("counts a failed attempt that a suspend collects", func() {
		const name = "mig-suspend-failed"
		defer removeMigration(ctx, name)
		Expect(k8sClient.Create(ctx, validMigration(name))).To(Succeed())
		r := newReconciler()
		passGate(ctx, r, name)
		finishJob(ctx, name+"-run-1", false)
		m := getM(name)
		m.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, m)).To(Succeed())
		m = reconcileAndGet(ctx, r, name)
		Expect(m.Status.Phase).To(Equal(v1beta1.PhaseSuspended))
		Expect(m.Status.ExemptAttempts).To(BeZero(), "a failed attempt is not one a suspend stopped")
	})
})
