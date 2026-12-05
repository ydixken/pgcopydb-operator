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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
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
	// copied takes a receiver on the fake platform to the end of its copy: the receive Job succeeded.
	copied := func(r *MigrationReconciler, f *fakePlatform, name string) {
		GinkgoHelper()
		until(r, name, proxyStepEmptyTarget)
		once(r, name)
		for _, inst := range f.instances {
			finishJob(ctx, name+"-proxy-empty-"+inst.Name, true)
		}
		until(r, name, proxyStepCopy)
		once(r, name)
		finishJob(ctx, name+"-proxy-receive", true)
		r.Logs = receiveLog(name)
	}

	It("does not start the target while a pod of another Migration mounts a claim of an instance", func() {
		// The failed receiver of the session. Its writers serve until someone stops them.
		old := approved("sf-old", v1beta1.ProxyRoleReceiver)
		create(old)
		fOld := newFakePlatform("PerconaPGCluster")
		rOld := managedReconciler(fOld)
		until(rOld, old.Name, proxyStepEmptyTarget)
		got := once(rOld, old.Name)
		writer := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "sf-old-proxy-write-db-a-x", Labels: proxyLabels(got, proxyRoleWriter, testProxyInstance)},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: workerContainer, Image: testProxyImage}},
				Volumes: []corev1.Volume{{Name: "pgwal", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: testProxyInstance + "-pgwal"}}}},
			},
		}
		Expect(k8sClient.Create(ctx, writer)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, writer, client.GracePeriodSeconds(0)) })

		// The Migration that resumes, created before the failed one is deleted.
		next := sibling("sf-new", old)
		create(next)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		copied(r, f, next.Name)
		for range 8 {
			got = once(r, next.Name)
		}
		Expect(strings.Join(f.calls, " ")).NotTo(Or(ContainSubstring("PrepareStart"), ContainSubstring("Start@")),
			"the target was started while pod %s mounts claim %s-pgwal read-write", writer.Name, testProxyInstance)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepRemoveHelpers))
		c := expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers)
		Expect(c.Message).To(ContainSubstring(writer.Name))

		Expect(k8sClient.Delete(ctx, writer, client.GracePeriodSeconds(0))).To(Succeed())
		until(r, next.Name, proxyStepWaitHealthy)
		Expect(f.calls).To(ContainElement("Start@start-target"), "the run goes on when the pod is gone")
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
			until(r, held.Name, proxyStepCopy)
			waiting := sibling("sf-mode-d", held)
			waiting.Spec.Proxy.SourceInstance = ""
			create(waiting)
			until(r, waiting.Name, proxyStepStopSource)
			remove(r, waiting.Name)
			Expect(released(f)).To(BeFalse(), "the sender in replica mode still needs the claim. calls: %v", f.calls)
		})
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
