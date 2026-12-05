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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// Each spec states what a session must never do to a database, so it fails on
// a build that can do it.
var _ = Describe("Proxy mode on a managed platform, what a session must never do", func() {
	ctx := context.Background()
	uid := string(testProxyClusterUID)

	create := func(m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
	}
	// once runs one reconcile, and returns the Migration or nil when it is gone.
	once := func(r *MigrationReconciler, name string) *v1beta1.Migration {
		GinkgoHelper()
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).NotTo(HaveOccurred())
		m := &v1beta1.Migration{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m); err != nil {
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			return nil
		}
		return m
	}
	until := func(r *MigrationReconciler, name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 16 {
			if m := once(r, name); m != nil && m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("%s did not reach step %s: it is in %q", name, step, proxyStep(ctx, name)))
		return nil
	}
	// remove deletes a Migration and runs its release.
	remove := func(r *MigrationReconciler, name string) {
		GinkgoHelper()
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		for range 3 {
			if once(r, name) == nil {
				return
			}
		}
		Fail(name + " is not gone after its release")
	}
	approved := func(name, role string) *v1beta1.Migration {
		m := managedProxyMigration(name, role)
		a := &m.Spec.Proxy.Approvals
		a.Downtime, a.ReplicaLoss, a.StopTarget, a.DataLoss = uid, uid, uid, uid
		return m
	}
	// sibling is a Migration of the same session on the cluster object of first.
	sibling := func(name string, first *v1beta1.Migration) *v1beta1.Migration {
		m := approved(name, first.Spec.Proxy.Role)
		m.Spec.Proxy.ClusterRef.Name, m.Spec.Proxy.SourceInstance = first.Spec.Proxy.ClusterRef.Name, first.Spec.Proxy.SourceInstance
		return m
	}
	receiveLog := func(name string) *fakeLogs {
		return &fakeLogs{byJob: map[string]string{name + "-proxy-receive": `{"role":"receiver","step":"commit","chunksTotal":8,"chunksDone":8,` +
			`"bytesTotal":80,"bytesDone":80,"systemIdentifier":"` + testProxyIdentifier + `","clusterState":"shut down"}` + "\n"}}
	}
	// emptied takes a receiver on the fake platform to the end of its step empty-target: every empty Job succeeded.
	emptied := func(r *MigrationReconciler, f *fakePlatform, name string) {
		GinkgoHelper()
		until(r, name, proxyStepEmptyTarget)
		once(r, name)
		for _, inst := range f.instances {
			finishJob(ctx, name+"-proxy-empty-"+inst.Name, true)
		}
	}
	// copied takes a receiver on the fake platform to the end of its copy: the receive Job succeeded.
	copied := func(r *MigrationReconciler, f *fakePlatform, name string) {
		GinkgoHelper()
		emptied(r, f, name)
		until(r, name, proxyStepCopy)
		once(r, name)
		finishJob(ctx, name+"-proxy-receive", true)
		r.Logs = receiveLog(name)
	}

	// failed ends a run in step copy with a failed main Job. It keeps the finalizer and releases nothing.
	failed := func(r *MigrationReconciler, name, job string) *v1beta1.Migration {
		GinkgoHelper()
		until(r, name, proxyStepCopy)
		once(r, name)
		finishJob(ctx, name+job, false)
		got := once(r, name)
		expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed)
		return got
	}

	// holder is a pod that mounts a claim. With a StatefulSet as its controller it is the pod of an instance.
	holder := func(name, claim string, labels map[string]string, statefulSet string) *corev1.Pod {
		GinkgoHelper()
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name, Labels: labels},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: workerContainer, Image: testProxyImage}},
				Volumes: []corev1.Volume{{Name: "claim", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}},
			},
		}
		if statefulSet != "" {
			pod.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "StatefulSet", Name: statefulSet, UID: "5b0c6a2e-7f0d-4c8e-9a3b-0000000000aa", Controller: new(true),
			}}
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)) })
		return pod
	}

	Describe("a target that runs the copied data", func() {
		// starting takes a receiver with the real Percona connector into its start: the freeze is lifted,
		// the stop is not. It returns the manifest of that receiver under another name.
		starting := func(name, cluster string) (stored func(string) *v1beta1.Migration) {
			GinkgoHelper()
			clusterUID := string(proxyPerconaCluster(ctx, cluster, nil).GetUID())
			stored = func(migration string) *v1beta1.Migration {
				m := managedProxyMigration(migration, v1beta1.ProxyRoleReceiver)
				m.Spec.Proxy.ClusterRef.Name = cluster
				m.Spec.Proxy.Approvals.StopTarget, m.Spec.Proxy.Approvals.DataLoss = clusterUID, clusterUID
				return m
			}
			create(stored(name))
			to := func(step string) {
				GinkgoHelper()
				until(proxyPerconaManager(name, nil), name, step)
				once(proxyPerconaManager(name, nil), name)
			}
			to(proxyStepStopTarget)
			proxyPerconaOperator(ctx, cluster)
			proxyPerconaScale(ctx, cluster, false)
			to(proxyStepFreezeTarget)
			proxyPerconaOperator(ctx, cluster)
			to(proxyStepEmptyTarget)
			for _, instance := range proxyPerconaInstances(cluster) {
				finishJob(ctx, name+"-proxy-empty-"+instance, true)
			}
			to(proxyStepCopy)
			finishJob(ctx, name+"-proxy-receive", true)
			to(proxyStepStartTarget)
			proxyPerconaOperator(ctx, cluster)
			pause, unmanaged, _ := proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, false}), "the freeze is lifted and the stop is not")
			return stored
		}
		// start ends what starting began: the receiver is in step wait-healthy, and the target runs on the copied data.
		start := func(name, cluster string) {
			GinkgoHelper()
			until(proxyPerconaManager(name, nil), name, proxyStepWaitHealthy)
			proxyPerconaOperator(ctx, cluster)
			proxyPerconaScale(ctx, cluster, true)
			pause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}), "the target runs on the copied data")
			Expect(annotations).To(Equal(map[string]string{platform.AnnotationClaim: testProxySession}))
		}
		started := func(name, cluster string) (stored func(string) *v1beta1.Migration) {
			GinkgoHelper()
			stored = starting(name, cluster)
			start(name, cluster)
			return stored
		}
		// running proves that nobody stopped, froze or claimed the target again.
		running := func(cluster string) {
			GinkgoHelper()
			pause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}), "the target that runs the copied data was stopped or frozen again")
			Expect(annotations).To(Equal(map[string]string{platform.AnnotationCompleted: testProxySession}))
		}

		It("is not stopped again when its receiver is deleted after the start and the same manifest is applied again", func() {
			const name, cluster = "sf-again", "sf-again-db"
			stored := started(name, cluster)

			// The receiver waits in a step after the start (health, stanza, status, full backup). It is deleted and applied again.
			remove(proxyPerconaManager(name, nil), name)
			running(cluster)

			create(stored("sf-again-2"))
			var got *v1beta1.Migration
			for range 6 {
				got = once(proxyPerconaManager("sf-again-2", nil), "sf-again-2")
			}
			expectRejected(got, reasonSessionAlreadyCompleted, true)
			running(cluster)
		})

		It("is not frozen or stopped by a second receiver of the session, while the first one starts it, runs it, and after it completed", func() {
			const name, second, cluster = "sf-twice", "sf-twice-2", "sf-twice-db"
			stored := starting(name, cluster)

			// On the cluster object this is the state after a stop, so a connector would freeze it again.
			create(stored(second))
			busy := func(pause bool, why string) {
				GinkgoHelper()
				var got *v1beta1.Migration
				for range 6 {
					got = once(proxyPerconaManager(second, nil), second)
				}
				expectRejected(got, reasonSessionBusy, false)
				Expect(got.Status.Proxy.Step).To(Equal(proxyStepValidate))
				gotPause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
				Expect([]bool{gotPause, unmanaged}).To(Equal([]bool{pause, false}), why)
				Expect(annotations).To(Equal(map[string]string{platform.AnnotationClaim: testProxySession}))
			}
			busy(true, "the second receiver froze the target again while the first one starts it")
			start(name, cluster)
			busy(false, "the second receiver stopped the target that the first one started")

			// The first receiver completes: the claim goes, and the second one must still stop nothing.
			exec := &platformtest.Exec{Answer: platformtest.SQL(map[string]map[string]string{
				cluster + "-a-0": {proxyPerconaRoleSQL: "f|" + testProxyIdentifier, proxyPerconaReplicaSQL: "2"},
				cluster + "-b-0": {proxyPerconaRoleSQL: "t|" + testProxyIdentifier},
				cluster + "-c-0": {proxyPerconaRoleSQL: "t|" + testProxyIdentifier},
			})}
			until(proxyPerconaManager(name, exec), name, proxyStepCompleted)
			running(cluster)
			var got *v1beta1.Migration
			for range 4 {
				got = once(proxyPerconaManager(second, nil), second)
			}
			running(cluster)
			expectRejected(got, reasonSessionAlreadyCompleted, true)
		})
	})

	Describe("two Migrations of one session on one cluster object", func() {
		It("holds the second one in its first step while the first one works, and hands the cluster over when the first one is deleted", func() {
			first := approved("sf-busy", v1beta1.ProxyRoleReceiver)
			create(first)
			f1 := newFakePlatform("PerconaPGCluster")
			f1.info.Claim = testProxySession
			r1 := managedReconciler(f1)
			emptied(r1, f1, first.Name)
			until(r1, first.Name, proxyStepCopy)
			once(r1, first.Name)

			second := sibling("sf-busy-2", first)
			create(second)
			f2 := newFakePlatform("PerconaPGCluster")
			f2.info.Claim = testProxySession
			r2 := managedReconciler(f2)
			var got *v1beta1.Migration
			for range 8 {
				got = once(r2, second.Name)
			}
			Expect(f2.calls).To(BeEmpty(), "a second receiver of the session ran a step on the cluster that the first one works on")
			jobs, _ := proxyChildren(ctx, second.Name)
			Expect(jobs).To(BeEmpty(), "a second receiver put helpers on the volumes while the first one copies")
			expectRejected(got, reasonSessionBusy, false)
			c := meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionValidated)
			Expect(c.Message).To(And(ContainSubstring("Migration "+first.Name+" of proxy session"), ContainSubstring("ends or is deleted")))
			Expect(got.Finalizers).To(BeEmpty(), "it took nothing")

			// The first one is deleted while it works: the second one stands in, so the target is not released in between.
			remove(r1, first.Name)
			Expect(strings.Join(f1.calls, " ")).NotTo(ContainSubstring("Release("))
			until(r2, second.Name, proxyStepEmptyTarget)
			Expect(f2.calls).To(Equal([]string{callStopTarget, callFreeze}))
		})

		It("lets only the older one leave the first step when both are in it", func() {
			a := approved("sf-pair-a", v1beta1.ProxyRoleSender)
			b := sibling("sf-pair-b", a)
			create(a)
			create(b)
			older, younger := a, b
			if b.CreationTimestamp.Before(&a.CreationTimestamp) || (b.CreationTimestamp.Equal(&a.CreationTimestamp) && b.UID < a.UID) {
				older, younger = b, a
			}
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			// The younger one runs first: it waits for one that did not have a pass yet.
			for _, name := range []string{younger.Name, older.Name, younger.Name} {
				once(r, name)
			}
			Expect(proxyStep(ctx, older.Name)).To(Equal(proxyStepApproveDowntime))
			got := once(r, younger.Name)
			expectRejected(got, reasonSessionBusy, false)
			Expect(meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionValidated).Message).To(ContainSubstring("Migration " + older.Name + " of"))
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepValidate))
		})

		It("does not hold a Migration behind one of another session, another role or another cluster object, or behind one that ended", func() {
			first := approved("sf-other", v1beta1.ProxyRoleReceiver)
			create(first)
			f := newFakePlatform("PerconaPGCluster")
			r := managedReconciler(f)
			until(r, first.Name, proxyStepStopTarget)

			free := func(name string, edit func(*v1beta1.ProxySpec)) {
				GinkgoHelper()
				m := sibling(name, first)
				edit(m.Spec.Proxy)
				create(m)
				once(managedReconciler(newFakePlatform("PerconaPGCluster")), name)
				Expect(proxyStep(ctx, name)).To(Equal(proxyStepApproveStopTarget), "it waits for a Migration that does not work on its cluster")
			}
			free("sf-other-session", func(p *v1beta1.ProxySpec) { p.Session.ID = "move-03" })
			free("sf-other-cluster", func(p *v1beta1.ProxySpec) { p.ClusterRef.Name = "sf-other-db-2" })

			// A sender of the session works on the source, which is another cluster object.
			sender := approved("sf-other-sender", v1beta1.ProxyRoleSender)
			sender.Spec.Proxy.ClusterRef.Name = first.Spec.Proxy.ClusterRef.Name
			create(sender)
			once(managedReconciler(newFakePlatform("PostgresCluster")), sender.Name)
			Expect(proxyStep(ctx, sender.Name)).To(Equal(proxyStepApproveDowntime))

			// The first one fails: the Migration that resumes goes on, before the failed one is deleted.
			emptied(r, f, first.Name)
			failed(r, first.Name, "-proxy-receive")
			free("sf-other-resume", func(*v1beta1.ProxySpec) {})
		})
	})

	It("releases a receiver that is deleted after its copy as completed, in the first step after the copy too", func() {
		m := approved("sf-done", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		copied(r, f, m.Name)
		until(r, m.Name, proxyStepRemoveHelpers)
		remove(r, m.Name)
		Expect(f.calls[len(f.calls)-1]).To(Equal("Release(true)@remove-helpers"),
			"the copy is on the target: a person starts it by hand, and the session must not stop it again")
	})

	It("releases a receiver that is deleted after its copy as completed, also when a sibling exists", func() {
		first := approved("sf-over", v1beta1.ProxyRoleReceiver)
		create(first)
		f := newFakePlatform("PerconaPGCluster")
		f.waits["Healthy"] = &platform.Wait{Reason: "WaitingForReplicas", Message: "one replica does not stream"}
		r := managedReconciler(f)
		copied(r, f, first.Name)
		until(r, first.Name, proxyStepWaitHealthy)
		// It cannot resume a copy that is done, so it must not keep the completed marker from the cluster.
		create(sibling("sf-over-2", first))
		remove(r, first.Name)
		Expect(f.calls[len(f.calls)-1]).To(Equal("Release(true)@wait-healthy"))
	})

	It("releases a sender that is deleted after its send Job succeeded as completed", func() {
		m := approved("sf-sent", v1beta1.ProxyRoleSender)
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		until(r, m.Name, proxyStepCopy)
		once(r, m.Name)
		finishJob(ctx, m.Name+"-proxy-send", true)
		// The release waits, for example while the cluster object cannot be read. The receiver committed the copy.
		f.waits["Release"] = &platform.Wait{Reason: reasonClusterNotFound, Message: "the cluster object is not there"}
		until(r, m.Name, proxyStepReleaseSource)
		got := once(r, m.Name)
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionComplete)).To(BeFalse())
		delete(f.waits, "Release")
		// A second sender of the session cannot resume a copy that is done, so it does not keep the marker from the source.
		create(sibling("sf-sent-2", m))
		before := len(f.calls)
		remove(r, m.Name)
		Expect(f.calls[before:]).To(Equal([]string{"Release(true)@release-source"}),
			"the source gets no completed marker: the stored manifest stops a replica of a migrated source again")
	})

	It("holds every Migration that did not finish the copy itself, once the session completed on the cluster object", func() {
		late := approved("sf-late", v1beta1.ProxyRoleReceiver)
		create(late)
		f := newFakePlatform("PerconaPGCluster")
		f.waits["Stop"] = &platform.Wait{Reason: "StoppingTarget", Message: "3 pods are left"}
		r := managedReconciler(f)
		until(r, late.Name, proxyStepStopTarget)
		once(r, late.Name)
		Expect(f.calls).To(Equal([]string{callStopTarget}))

		f.info.Completed = testProxySession
		var got *v1beta1.Migration
		for range 3 {
			got = once(r, late.Name)
		}
		Expect(f.calls).To(Equal([]string{callStopTarget}), "no step method runs for a session that completed")
		c := expectCondition(got, conditionTargetStopped, metav1.ConditionFalse, reasonSessionAlreadyCompleted)
		Expect(c.Message).To(ContainSubstring("a new session id"))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())

		// The Migration that wrote the marker goes on: a status write that failed after its release must not hold it.
		own := approved("sf-own", v1beta1.ProxyRoleReceiver)
		create(own)
		f = newFakePlatform("PerconaPGCluster")
		r = managedReconciler(f)
		copied(r, f, own.Name)
		until(r, own.Name, proxyStepReleaseTarget)
		f.info.Completed = testProxySession
		until(r, own.Name, proxyStepCompleted)
		Expect(once(r, own.Name).Status.Phase).To(Equal(v1beta1.PhaseCompleted))
	})

	DescribeTable("does not start the target while a pod of another Migration mounts a claim of an instance",
		func(suffix, claim string) {
			// The failed receiver of the session. Its writers serve until someone stops them.
			old := approved("sf-old-"+suffix, v1beta1.ProxyRoleReceiver)
			create(old)
			fOld := newFakePlatform("PerconaPGCluster")
			rOld := managedReconciler(fOld)
			emptied(rOld, fOld, old.Name)
			got := failed(rOld, old.Name, "-proxy-receive")
			writer := holder(old.Name+"-proxy-write-db-a-x", claim, proxyLabels(got, proxyRoleWriter, testProxyInstance), "")

			// The Migration that resumes, created before the failed one is deleted.
			next := sibling("sf-new-"+suffix, old)
			create(next)
			f := newFakePlatform("PerconaPGCluster")
			r := managedReconciler(f)
			copied(r, f, next.Name)
			for range 8 {
				got = once(r, next.Name)
			}
			Expect(strings.Join(f.calls, " ")).NotTo(Or(ContainSubstring("PrepareStart"), ContainSubstring("Start@")),
				"the target was started while pod %s mounts claim %s read-write", writer.Name, claim)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepRemoveHelpers))
			c := expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers)
			Expect(c.Message).To(ContainSubstring(writer.Name))

			Expect(k8sClient.Delete(ctx, writer, client.GracePeriodSeconds(0))).To(Succeed())
			until(r, next.Name, proxyStepWaitHealthy)
			Expect(f.calls).To(ContainElement("Start@start-target"), "the run goes on when the pod is gone")
		},
		Entry("the WAL claim", "wal", testProxyInstance+"-pgwal"),
		Entry("the data claim", "data", testProxyInstance+"-pgdata"),
	)

	DescribeTable("does not go on to the start when a pod takes a claim of an instance after the step remove-helpers",
		func(name, step, claim string) {
			m := approved(name, v1beta1.ProxyRoleReceiver)
			create(m)
			f := newFakePlatform("PerconaPGCluster")
			r := managedReconciler(f)
			copied(r, f, m.Name)
			// The step is on the object, and its method did not run.
			until(r, m.Name, step)
			before := len(f.calls)

			// The Job of a failed receiver makes its pod again, for example after a node drain.
			writer := holder(name+"-x", claim, map[string]string{labelMigration: "sf-gone", labelProxyRole: proxyRoleWriter}, "")
			var got *v1beta1.Migration
			for range 6 {
				got = once(r, m.Name)
			}
			Expect(f.calls[before:]).To(BeEmpty(), "the run went on to the start while pod %s mounts claim %s", writer.Name, claim)
			Expect(got.Status.Proxy.Step).To(Equal(step))
			c := expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers)
			Expect(c.Message).To(ContainSubstring(writer.Name))

			Expect(k8sClient.Delete(ctx, writer, client.GracePeriodSeconds(0))).To(Succeed())
			until(r, m.Name, proxyStepWaitHealthy)
			Expect(f.calls).To(ContainElement("Start@start-target"), "the run goes on when the pod is gone")
		},
		Entry("before the Patroni state, on the data claim", "sf-late-state", proxyStepPatroniState, testProxyInstance+"-pgdata"),
		Entry("before the start, on the WAL claim", "sf-late-start", proxyStepStartTarget, "db-b-pgwal"),
	)

	It("takes the pod of an instance as a holder of its volumes before the start, and not in the step that starts it", func() {
		m := approved("sf-own-pod", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		copied(r, f, m.Name)
		until(r, m.Name, proxyStepPatroniState)
		database := func() *corev1.Pod {
			return holder(testProxyInstance+"-0", testProxyInstance+"-pgdata", nil, testProxyInstance)
		}

		pod := database()
		var got *v1beta1.Migration
		for range 4 {
			got = once(r, m.Name)
		}
		Expect(strings.Join(f.calls, " ")).NotTo(ContainSubstring("PrepareStart"), "the target is not stopped: a database pod has a volume")
		Expect(expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers).Message).To(ContainSubstring(pod.Name))
		Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
		until(r, m.Name, proxyStepStartTarget)

		// The pass that lifted the stop lost its status write. The step runs again, and the database pods are there.
		database()
		until(r, m.Name, proxyStepWaitHealthy)
		Expect(f.calls).To(ContainElement("Start@start-target"))
	})

	Describe("the release of what a session took", func() {
		released := func(f *fakePlatform) bool { return strings.Contains(strings.Join(f.calls, " "), "Release(") }

		It("runs when the only other Migration of the session ended before it took the finalizer", func() {
			failed := approved("sf-sib-a", v1beta1.ProxyRoleSender)
			create(failed)
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			until(r, failed.Name, proxyStepCopy)
			Expect(f.calls).To(Equal([]string{callCheck, callStopSource}), "the source instance is stopped")

			// The Migration that should resume: its name is too long, so it ends with InvalidSpec before any step.
			next := sibling("sf-sib-"+strings.Repeat("b", 50), failed)
			create(next)
			got := once(r, next.Name)
			expectRejected(got, reasonInvalidSpec, true)
			Expect(got.Finalizers).To(BeEmpty())

			// The order for a sender in replica mode: the new one first, then the failed one goes.
			remove(r, failed.Name)
			Expect(released(f)).To(BeTrue(), "the only other Migration of the session never releases: the replica stays at zero. calls: %v", f.calls)
		})

		It("is handed to a sibling that did not run its first pass, with the finalizer", func() {
			failed := approved("sf-hand-a", v1beta1.ProxyRoleSender)
			create(failed)
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			until(r, failed.Name, proxyStepCopy)

			next := sibling("sf-hand-b", failed)
			create(next)
			remove(r, failed.Name)
			Expect(released(f)).To(BeFalse(), "the sibling goes on with the stopped source")
			got := &v1beta1.Migration{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(next), got)).To(Succeed())
			Expect(got.Finalizers).To(ContainElement(proxyReleaseFinalizer), "a sibling without the finalizer releases nothing when it goes")

			// The sibling is deleted before its first pass. Nobody else is left to give the source back.
			remove(r, next.Name)
			Expect(released(f)).To(BeTrue(), "no Migration of the session is left and Release never ran. calls: %v", f.calls)
		})

		It("is not kept back by a Migration that is deleted too", func() {
			// The failed sender and the one that resumed its copy. Both have the finalizer, and both are deleted in one go.
			first := approved("sf-both-a", v1beta1.ProxyRoleSender)
			create(first)
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			failed(r, first.Name, "-proxy-send")
			second := sibling("sf-both-b", first)
			create(second)
			until(r, second.Name, proxyStepCopy)
			Expect(released(f)).To(BeFalse())
			for _, m := range []*v1beta1.Migration{first, second} {
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			}

			// The other one goes on with nothing, so each one releases for itself. One that left it to the other could be the last.
			before := len(f.calls)
			Expect(once(r, first.Name)).To(BeNil())
			Expect(f.calls[before:]).To(Equal([]string{callReleaseAborted}), "the first one left the release to a Migration that is deleted too")
			Expect(once(r, second.Name)).To(BeNil())
			Expect(f.calls[before:]).To(Equal([]string{callReleaseAborted, callReleaseAborted}))
		})

		It("is kept back only by a Migration whose own release gives back as much", func() {
			losses := []string{"the commits after the stop of the replica are missing"}
			replica := approved("sf-mode-a", v1beta1.ProxyRoleSender)
			replica.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
			create(replica)
			f := newFakePlatform("PostgresCluster")
			f.losses = losses
			r := managedReconciler(f)
			until(r, replica.Name, proxyStepCopy)

			// A sender in primary mode cannot give a stopped replica back: its release only removes the claim.
			primary := sibling("sf-mode-b", replica)
			primary.Spec.Proxy.SourceInstance = v1beta1.ProxySourcePrimary
			create(primary)
			remove(r, replica.Name)
			Expect(released(f)).To(BeTrue(), "the replica stays at zero and the cluster stays paused. calls: %v", f.calls)

			// The other way round the sender in replica mode stands in: a release of the one in primary
			// mode would take the claim away, and the replica mode lifts its pause only with the claim.
			held := approved("sf-mode-c", v1beta1.ProxyRoleSender)
			held.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
			create(held)
			f = newFakePlatform("PostgresCluster")
			f.losses = losses
			r = managedReconciler(f)
			// It failed, so the one in primary mode is not held behind it.
			failed(r, held.Name, "-proxy-send")
			waiting := sibling("sf-mode-d", held)
			waiting.Spec.Proxy.SourceInstance = ""
			create(waiting)
			until(r, waiting.Name, proxyStepStopSource)
			remove(r, waiting.Name)
			Expect(released(f)).To(BeFalse(), "the sender in replica mode still needs the claim. calls: %v", f.calls)
		})
	})

	It("ends a receiver whose writer Job failed, and starts and releases nothing", func() {
		m := approved("sf-writer", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		emptied(r, f, m.Name)
		until(r, m.Name, proxyStepCopy)
		got := once(r, m.Name)
		// The receive Job waits for its writers for a day. A writer that is dead must end the run.
		writer := proxyWriterName(got, testProxyInstance)
		finishJob(ctx, writer, false)
		for range 3 {
			got = once(r, m.Name)
		}
		c := expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed)
		Expect(c.Message).To(ContainSubstring("writer Job " + writer + " failed"))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy))
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}), "the target stays stopped and frozen, with its claim, for the Migration that resumes")
	})

	It("runs no step of its own while another session holds the claim of the cluster object", func() {
		m := approved("sf-claim", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		f.info.Claim = testProxySession
		until(r, m.Name, proxyStepEmptyTarget)
		// A person removed the annotation while this session was at work, and another session took the cluster.
		f.info.Claim = "move-99"
		var got *v1beta1.Migration
		for range 2 {
			got = once(r, m.Name)
		}
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "empty Jobs were created on the volumes of a cluster that session move-99 holds")
		c := expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, platform.ReasonClaimedByOtherSession)
		Expect(c.Message).To(And(ContainSubstring(`"move-99"`), ContainSubstring("only when no Migration of that session exists")))
		Expect(got.Status.Proxy.Claim).To(BeEmpty())

		f.info.Claim = testProxySession
		once(r, m.Name)
		jobs, _ = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(2), "the run goes on when the claim is its own again")
	})

	It("gives a connector the UID that the approvals name, and ends when a connector finds another object", func() {
		m := approved("sf-uid", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		// seen is the UID fact that the connector of each pass got, with the step of that pass.
		var seen []string
		r.proxyTarget = func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error) {
			f.name, f.deps = m.Name, d
			seen = append(seen, proxyStep(ctx, m.Name)+"="+d.Facts[platform.FactClusterUID])
			return f, nil
		}

		// A target that waits in validate can be created again: the next pass must take the new object.
		f.info.SystemIdentifier = ""
		for range 2 {
			expectRejected(once(r, m.Name), reasonClusterNotInitialized, false)
		}
		f.info.SystemIdentifier = testProxyOldSystem
		until(r, m.Name, proxyStepStopTarget)
		Expect(seen).To(Equal([]string{"=", proxyStepValidate + "=", proxyStepValidate + "=", proxyStepApproveStopTarget + "=" + uid}))

		f.errs["Stop"] = fmt.Errorf("%w: PerconaPGCluster default/sf-uid-db has uid 2, and this run started on uid 1", platform.ErrClusterReplaced)
		got := once(r, m.Name)
		expectRejected(got, reasonClusterReplaced, true)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
	})
})
