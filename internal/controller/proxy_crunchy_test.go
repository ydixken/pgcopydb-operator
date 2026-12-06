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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// crunchyWrites is the client of a reconciler under test. It records every
// write to an object that is not the Migration or one of its children.
type crunchyWrites struct {
	client.Client
	patches []string // "<kind> <body>"
	others  []string
}

func crunchyForeign(obj client.Object) (kind string, foreign bool) {
	switch o := obj.(type) {
	case *unstructured.Unstructured:
		return o.GetKind(), true
	case *appsv1.StatefulSet, *corev1.Pod, *corev1.PersistentVolumeClaim:
		return fmt.Sprintf("%T", obj), true
	}
	return "", false
}

func (w *crunchyWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if kind, foreign := crunchyForeign(obj); foreign {
		data, err := patch.Data(obj)
		if err != nil {
			return err
		}
		w.patches = append(w.patches, kind+" "+string(data))
	}
	return w.Client.Patch(ctx, obj, patch, opts...)
}

func (w *crunchyWrites) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if kind, foreign := crunchyForeign(obj); foreign {
		w.others = append(w.others, "update "+kind)
	}
	return w.Client.Update(ctx, obj, opts...)
}

func (w *crunchyWrites) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if kind, foreign := crunchyForeign(obj); foreign {
		w.others = append(w.others, "delete "+kind)
	}
	return w.Client.Delete(ctx, obj, opts...)
}

// expectNeverStarted walks every write to the source: only a patch of the
// PostgresCluster is allowed, and none that could start a database or freeze the cluster.
func (w *crunchyWrites) expectNeverStarted() {
	GinkgoHelper()
	Expect(w.others).To(BeEmpty(), "the operator only patches the cluster object")
	for _, patch := range w.patches {
		Expect(patch).To(HavePrefix("PostgresCluster {"), "the operator patches no StatefulSet, pod or claim of the source")
		Expect(patch).NotTo(Or(ContainSubstring(`"shutdown":false`), ContainSubstring(`"shutdown":null`),
			ContainSubstring("paused"), ContainSubstring("replicas"), ContainSubstring(`"status"`)))
	}
}

// crunchySource creates a running Crunchy PGO cluster "<migration>-db" with
// the instances "-a" and "-b", after change, and returns the cluster object.
func crunchySource(
	ctx context.Context, migration string, change func(*unstructured.Unstructured, *appsv1.StatefulSet, []*corev1.PersistentVolumeClaim),
) *unstructured.Unstructured {
	GinkgoHelper()
	name := migration + "-db"
	obj := platformtest.CrunchyCluster(testNS, name)
	Expect(unstructured.SetNestedField(obj.Object, testProxyOldSystem, "status", "patroni", "systemIdentifier")).To(Succeed())
	created := []client.Object{obj}
	Expect(platformtest.Apply(ctx, k8sClient, obj)).To(Succeed())
	for _, instance := range []string{name + "-a", name + "-b"} {
		sts, claims := platformtest.InstanceSet(obj, name, instance), platformtest.Claims(obj, name, instance)
		if change != nil {
			change(obj, sts, claims)
		}
		objs := []client.Object{sts, platformtest.DatabasePod(testNS, name, instance)}
		for _, pvc := range claims {
			objs = append(objs, pvc)
		}
		Expect(platformtest.Apply(ctx, k8sClient, objs...)).To(Succeed())
		created = append(created, objs...)
	}
	DeferCleanup(func() {
		for _, o := range created {
			_ = k8sClient.Delete(ctx, o, client.GracePeriodSeconds(0))
		}
	})
	return obj
}

func crunchyCluster(ctx context.Context, name string) *unstructured.Unstructured {
	GinkgoHelper()
	obj := platformtest.CrunchyCluster(testNS, name)
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	return obj
}

// crunchyState reads what a human sees on the source: spec.shutdown, the two
// annotations of the operator, and spec.replicas of every instance StatefulSet.
func crunchyState(ctx context.Context, name string) (shutdown bool, claim, completed string, replicas []int32) {
	GinkgoHelper()
	obj := crunchyCluster(ctx, name)
	shutdown, _, _ = unstructured.NestedBool(obj.Object, "spec", "shutdown")
	_, paused, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "paused")
	Expect(paused).To(BeFalse(), "primary mode never writes spec.paused")
	for _, instance := range []string{name + "-a", name + "-b"} {
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: instance}, sts)).To(Succeed())
		replicas = append(replicas, *sts.Spec.Replicas)
	}
	return shutdown, obj.GetAnnotations()[platform.AnnotationClaim], obj.GetAnnotations()[platform.AnnotationCompleted], replicas
}

// crunchyPGOStops plays Crunchy PGO after spec.shutdown: it stores the last
// primary, scales every instance to zero, and the pods go.
func crunchyPGOStops(ctx context.Context, name, startup string) {
	GinkgoHelper()
	obj := crunchyCluster(ctx, name)
	Expect(unstructured.SetNestedField(obj.Object, startup, "status", "startupInstance")).To(Succeed())
	Expect(k8sClient.Status().Update(ctx, obj)).To(Succeed())
	for _, instance := range []string{name + "-a", name + "-b"} {
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: instance}, sts)).To(Succeed())
		sts.Spec.Replicas = ptr.To(int32(0))
		Expect(k8sClient.Update(ctx, sts)).To(Succeed())
		sts.Status.Replicas, sts.Status.ReadyReplicas = 0, 0
		Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
		Expect(k8sClient.Delete(ctx, platformtest.DatabasePod(testNS, name, instance), client.GracePeriodSeconds(0))).To(Succeed())
	}
}

var _ = Describe("Proxy sender on Crunchy PGO, primary mode", func() {
	ctx := context.Background()

	// newRun creates the Migration and returns a reconciler with the real connector, whose writes to the source are recorded.
	newRun := func(m *v1beta1.Migration) (*MigrationReconciler, *crunchyWrites) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
		r := proxyReconciler(proxyEnabled())
		w := &crunchyWrites{Client: r.Client}
		r.Client = w
		DeferCleanup(w.expectNeverStarted)
		return r, w
	}
	pass := func(r *MigrationReconciler, name string) (ctrl.Result, *v1beta1.Migration) {
		GinkgoHelper()
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).NotTo(HaveOccurred())
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		return res, m
	}
	until := func(r *MigrationReconciler, name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 8 {
			if _, m := pass(r, name); m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("the run did not reach step %s: it is in %q", step, proxyStep(ctx, name)))
		return nil
	}
	sender := func(name string, uid types.UID) *v1beta1.Migration {
		m := managedProxyMigration(name, v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Approvals.Downtime = string(uid)
		return m
	}
	// drive takes an approved sender to the start of step, with every wait before it seen once.
	drive := func(r *MigrationReconciler, name, step string) {
		GinkgoHelper()
		cluster := name + "-db"
		until(r, name, proxyStepStopSource)
		if step == proxyStepStopSource {
			return
		}
		_, got := pass(r, name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingSource")
		crunchyPGOStops(ctx, cluster, cluster+"-b")
		until(r, name, proxyStepCopy)
		if step == proxyStepCopy {
			return
		}
		pass(r, name)
		finishJob(ctx, name+"-proxy-send", true)
		until(r, name, proxyStepReleaseSource)
		if step == proxyStepReleaseSource {
			return
		}
		until(r, name, proxyStepCompleted)
		pass(r, name)
	}

	It("runs from validate to completed: it stops the cluster after the approval, copies the last primary, and never starts it", func() {
		obj := crunchySource(ctx, "pc-run", nil)
		uid := string(obj.GetUID())
		m := managedProxyMigration("pc-run", v1beta1.ProxyRoleSender)
		r, w := newRun(m)

		_, got := pass(r, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
		Expect(got.Status.Proxy.Facts).To(Equal(map[string]string{
			platform.FactClusterUID: uid, platform.FactClusterKind: "PostgresCluster",
			platform.FactPostgresVersion: "17", platform.FactClusterSystemIdentifier: testProxyOldSystem,
		}))

		// An approval that is missing or that names another UID stops nothing.
		for _, value := range []string{"", "5b0c6a2e-7f0d-4c8e-9a3b-0000000000ff"} {
			approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = value })
			for range 2 {
				res, got := pass(r, m.Name)
				Expect(res).To(Equal(ctrl.Result{}))
				c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DowntimeApprovalRequired")
				Expect(c.Message).To(ContainSubstring(`must be "` + uid + `": it allows stopping PostgresCluster default/pc-run-db (uid ` + uid + `)`))
				Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
			}
		}
		Expect(w.patches).To(BeEmpty())
		Expect(crunchyCluster(ctx, "pc-run-db").GetResourceVersion()).To(Equal(obj.GetResourceVersion()), "the cluster object is untouched")

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = uid })
		until(r, m.Name, proxyStepStopSource)
		Expect(w.patches).To(BeEmpty(), "the step is on the object before its side effect")

		// The stop: one patch with the claim. The run waits while Crunchy PGO stops the instances.
		for range 2 {
			res, got := pass(r, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			c := expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingSource")
			Expect(c.Message).To(And(ContainSubstring("status.startupInstance is empty"), ContainSubstring("pod pc-run-db-b-0 exists")))
		}
		Expect(w.patches).To(HaveLen(1))
		Expect(w.patches[0]).To(And(ContainSubstring(`"shutdown":true`), ContainSubstring(`"`+platform.AnnotationClaim+`":"`+testProxySession+`"`)))
		shutdown, claim, _, replicas := crunchyState(ctx, "pc-run-db")
		Expect(shutdown).To(BeTrue())
		Expect(claim).To(Equal(testProxySession))
		Expect(replicas).To(Equal([]int32{1, 1}), "Crunchy PGO scales the instances, not this operator")
		_, got = pass(r, m.Name)
		Expect(got.Status.Proxy.Claim).To(Equal(testProxySession))

		// The primary is the instance that sorts last: the volumes follow status.startupInstance, not the order.
		crunchyPGOStops(ctx, "pc-run-db", "pc-run-db-b")
		got = until(r, m.Name, proxyStepCopy)
		expectCondition(got, conditionSourceStopped, metav1.ConditionTrue, "Stopped")
		Expect(got.Status.Proxy.Facts).To(And(
			HaveKeyWithValue(platform.FactSourceMode, "primary"), HaveKeyWithValue(platform.FactSourceInstanceName, "pc-run-db-b")))

		pass(r, m.Name)
		job := fetchJob(ctx, "pc-run-proxy-send")
		Expect(strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")).To(ContainSubstring(
			"--pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal --accept-state shut-down"))
		Expect(job.Spec.Template.Spec.Containers[0].Args).NotTo(ContainElement(proxyAcceptShutDownInRecovery))
		_, claims := proxyPodLayout(job.Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=pc-run-db-b-pgdata:ro pgwal=pc-run-db-b-pgwal:ro"))
		Expect(w.patches).To(HaveLen(1), "nothing is released while the copy runs")

		finishJob(ctx, job.Name, true)
		until(r, m.Name, proxyStepCompleted)
		_, got = pass(r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(got.Status.Proxy.Claim).To(BeEmpty())
		expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded")

		shutdown, claim, completed, replicas := crunchyState(ctx, "pc-run-db")
		Expect(shutdown).To(BeTrue(), "the source stays stopped: to start it is the decision of a human")
		Expect(claim).To(BeEmpty())
		Expect(completed).To(Equal(testProxySession))
		Expect(replicas).To(Equal([]int32{0, 0}))
		Expect(w.patches).To(HaveLen(2), "the stop and the release")

		// A Migration that a GitOps tool creates again does not run on the migrated cluster.
		again := sender("pc-run-again", obj.GetUID())
		again.Spec.Proxy.ClusterRef.Name = "pc-run-db"
		r2, w2 := newRun(again)
		_, got = pass(r2, again.Name)
		expectRejected(got, reasonSessionAlreadyCompleted, true)
		Expect(w2.patches).To(BeEmpty())
	})

	It("waits in validate for the cluster object and for a claim of another session, and refuses another PostgreSQL major", func() {
		m := sender("pc-val", "5b0c6a2e-7f0d-4c8e-9a3b-0000000000ff")
		r, w := newRun(m)
		res, got := pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectRejected(got, reasonClusterNotFound, false)
		Expect(got.Finalizers).To(BeEmpty())

		obj := crunchySource(ctx, "pc-val", nil)
		obj.SetAnnotations(map[string]string{platform.AnnotationClaim: "move-00"})
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		_, got = pass(r, m.Name)
		expectRejected(got, platform.ReasonClaimedByOtherSession, false)

		obj.SetAnnotations(nil)
		Expect(unstructured.SetNestedField(obj.Object, int64(16), "spec", "postgresVersion")).To(Succeed())
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		_, got = pass(r, m.Name)
		expectRejected(got, platform.ReasonPostgresVersionUnsupported, true)
		Expect(w.patches).To(BeEmpty())
	})

	DescribeTable("refuses, before the approval counts, a cluster whose volumes the copy cannot take",
		func(name, reason string, change func(*unstructured.Unstructured, *appsv1.StatefulSet, []*corev1.PersistentVolumeClaim)) {
			obj := crunchySource(ctx, name, change)
			m := sender(name, obj.GetUID())
			r, w := newRun(m)
			until(r, m.Name, proxyStepApproveDowntime)
			res, got := pass(r, m.Name)
			Expect(res).To(Equal(ctrl.Result{}))
			expectRejected(got, reason, true)
			Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
			pass(r, m.Name)
			Expect(w.patches).To(BeEmpty(), "an approved Migration stops nothing on a cluster that it refuses")
			shutdown, claim, _, _ := crunchyState(ctx, name+"-db")
			Expect(shutdown).To(BeFalse())
			Expect(claim).To(BeEmpty())
		},
		Entry("an instance without a WAL volume", "pc-nowal", platform.ReasonVolumesUnsupported,
			func(_ *unstructured.Unstructured, sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
				if strings.HasSuffix(sts.Name, "-b") {
					sts.Spec.Template.Spec.Volumes = sts.Spec.Template.Spec.Volumes[:1]
				}
			}),
		Entry("a tablespace volume", "pc-ts", platform.ReasonVolumesUnsupported,
			func(_ *unstructured.Unstructured, sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
				sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, corev1.Volume{
					Name: "tablespace-fast", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pc-ts-fast"},
					},
				})
			}),
		Entry("a volume that does not belong to the cluster", "pc-foreign", platform.ReasonVolumesUnsupported,
			func(_ *unstructured.Unstructured, _ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
				claims[0].OwnerReferences = nil
			}),
		Entry("no instance that the cluster object controls", "pc-noinst", platform.ReasonInstanceNotFound,
			func(_ *unstructured.Unstructured, sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
				sts.OwnerReferences[0].UID = "5b0c6a2e-7f0d-4c8e-9a3b-0000000000ff"
			}),
	)

	It("waits in stop-source on a paused cluster, and stops it when the pause is lifted", func() {
		obj := crunchySource(ctx, "pc-paused", nil)
		Expect(unstructured.SetNestedField(obj.Object, true, "spec", "paused")).To(Succeed())
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		m := sender("pc-paused", obj.GetUID())
		r, w := newRun(m)
		until(r, m.Name, proxyStepStopSource)
		for range 2 {
			res, got := pass(r, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "SourcePaused")
			Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		}
		Expect(w.patches).To(BeEmpty())

		// The human lifts the pause. The check of crunchyState for spec.paused does not hold before.
		unstructured.RemoveNestedField(obj.Object, "spec", "paused")
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		_, got := pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingSource")
		shutdown, claim, _, _ := crunchyState(ctx, "pc-paused-db")
		Expect(shutdown).To(BeTrue())
		Expect(claim).To(Equal(testProxySession))
	})

	It("waits in copy while the instance that stopped last is not one of the cluster, and creates no Job", func() {
		obj := crunchySource(ctx, "pc-inst", nil)
		m := sender("pc-inst", obj.GetUID())
		r, _ := newRun(m)
		drive(r, m.Name, proxyStepCopy)

		// status.startupInstance names a StatefulSet with the labels of the cluster that another object controls.
		foreign := platformtest.CrunchyCluster(testNS, "pc-inst-foreign")
		stolen := platformtest.InstanceSet(foreign, "pc-inst-db", "pc-inst-db-x")
		Expect(platformtest.Apply(ctx, k8sClient, foreign)).To(Succeed())
		stolen.OwnerReferences[0].UID = foreign.GetUID()
		pvcs := platformtest.Claims(foreign, "pc-inst-db", "pc-inst-db-x")
		objs := []client.Object{stolen, pvcs[0], pvcs[1]}
		Expect(platformtest.Apply(ctx, k8sClient, objs...)).To(Succeed())
		DeferCleanup(func() {
			for _, o := range append(objs, foreign) {
				_ = k8sClient.Delete(ctx, o)
			}
		})
		cluster := crunchyCluster(ctx, "pc-inst-db")
		Expect(unstructured.SetNestedField(cluster.Object, "pc-inst-db-x", "status", "startupInstance")).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())
		for range 2 {
			res, got := pass(r, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			c := expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, platform.ReasonInstanceNotFound)
			Expect(c.Message).To(ContainSubstring("pc-inst-db-x"))
			Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		}
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "no pod mounts a volume that does not belong to the cluster")

		// The cause is removed, and the run goes on.
		Expect(unstructured.SetNestedField(cluster.Object, "pc-inst-db-b", "status", "startupInstance")).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())
		pass(r, m.Name)
		_, claims := proxyPodLayout(fetchJob(ctx, "pc-inst-proxy-send").Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=pc-inst-db-b-pgdata:ro pgwal=pc-inst-db-b-pgwal:ro"))
	})

	It("ends when the cluster object is replaced under it, and does not touch the new object", func() {
		obj := crunchySource(ctx, "pc-replaced", nil)
		m := sender("pc-replaced", obj.GetUID())
		r, w := newRun(m)
		drive(r, m.Name, proxyStepStopSource)
		pass(r, m.Name)
		Expect(w.patches).To(HaveLen(1))

		Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
		res, got := pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, reasonClusterNotFound)
		replacement := platformtest.CrunchyCluster(testNS, "pc-replaced-db")
		Expect(k8sClient.Create(ctx, replacement)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, replacement) })

		_, got = pass(r, m.Name)
		expectRejected(got, reasonClusterReplaced, true)
		pass(r, m.Name)
		Expect(w.patches).To(HaveLen(1), "the approval named the UID of the old object")
		shutdown, claim, _, _ := crunchyState(ctx, "pc-replaced-db")
		Expect(shutdown).To(BeFalse())
		Expect(claim).To(BeEmpty())
	})

	It("releases nothing when the send Job fails, and a new Migration of the session completes the copy", func() {
		obj := crunchySource(ctx, "pc-fail", nil)
		m := sender("pc-fail", obj.GetUID())
		r, w := newRun(m)
		r.Logs = &fakeLogs{byJob: map[string]string{"pc-fail-proxy-send": "send: the relay closed the link\n"}}
		drive(r, m.Name, proxyStepCopy)
		pass(r, m.Name)
		finishJob(ctx, "pc-fail-proxy-send", false)
		_, got := pass(r, m.Name)
		Expect(expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed).Message).To(ContainSubstring("the relay closed the link"))
		pass(r, m.Name)
		shutdown, claim, completed, _ := crunchyState(ctx, "pc-fail-db")
		Expect([]any{shutdown, claim, completed}).To(Equal([]any{true, testProxySession, ""}), "the source stays stopped and claimed for the resume")

		// The new Migration is created before the failed one is deleted: the claim never leaves the cluster.
		resume := sender("pc-fail-2", obj.GetUID())
		resume.Spec.Proxy.ClusterRef.Name = "pc-fail-db"
		r2, w2 := newRun(resume)
		Expect(k8sClient.Delete(ctx, got)).To(Succeed())
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &v1beta1.Migration{}))).To(BeTrue())
		Expect(w.patches).To(HaveLen(1), "a sibling of the session owns the stop and the claim now")

		until(r2, resume.Name, proxyStepCopy)
		Expect(w2.patches).To(BeEmpty(), "the cluster is stopped and claimed already")
		pass(r2, resume.Name)
		_, claims := proxyPodLayout(fetchJob(ctx, "pc-fail-2-proxy-send").Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=pc-fail-db-b-pgdata:ro pgwal=pc-fail-db-b-pgwal:ro"))
		finishJob(ctx, "pc-fail-2-proxy-send", true)
		until(r2, resume.Name, proxyStepCompleted)
		shutdown, claim, completed, _ = crunchyState(ctx, "pc-fail-db")
		Expect([]any{shutdown, claim, completed}).To(Equal([]any{true, "", testProxySession}))
	})

	DescribeTable("never starts the primary when the Migration is deleted",
		func(name, step string, wantShutdown bool, wantCompleted string, wantPatches int) {
			obj := crunchySource(ctx, name, nil)
			m := managedProxyMigration(name, v1beta1.ProxyRoleSender)
			r, w := newRun(m)
			if step == proxyStepApproveDowntime {
				// The gate is open: nothing was stopped.
				until(r, name, proxyStepApproveDowntime)
				_, got := pass(r, name)
				expectCondition(got, conditionApproved, metav1.ConditionFalse, "DowntimeApprovalRequired")
			} else {
				approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.Downtime = string(obj.GetUID()) })
				drive(r, name, step)
				if step == proxyStepStopSource || step == proxyStepCopy {
					// The side effect of the step: the stop patch, or the send Job.
					pass(r, name)
				}
			}
			_, _, _, before := crunchyState(ctx, name+"-db")

			Expect(k8sClient.Delete(ctx, m)).To(Succeed())
			gone := func() bool {
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)})
				Expect(err).NotTo(HaveOccurred())
				return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &v1beta1.Migration{}))
			}
			Eventually(gone, deletionDriveTimeout).Should(BeTrue())

			shutdown, claim, completed, replicas := crunchyState(ctx, name+"-db")
			Expect(shutdown).To(Equal(wantShutdown), "a stopped source stays stopped, and a running source keeps running")
			Expect(claim).To(BeEmpty())
			Expect(completed).To(Equal(wantCompleted))
			Expect(replicas).To(Equal(before), "the release scales nothing")
			Expect(w.patches).To(HaveLen(wantPatches))
			jobs, services := proxyChildren(ctx, name)
			Expect(jobs).To(BeEmpty())
			Expect(services).To(BeEmpty())
		},
		Entry("at the open gate, before the stop", "pc-del-gate", proxyStepApproveDowntime, false, "", 0),
		Entry("in stop-source, while Crunchy PGO stops the instances", "pc-del-stop", proxyStepStopSource, true, "", 2),
		Entry("in copy, while the send Job runs", "pc-del-copy", proxyStepCopy, true, "", 2),
		Entry("in release-source, after the send Job: the copy is on the target", "pc-del-rel", proxyStepReleaseSource, true, testProxySession, 2),
		Entry("after the run completed", "pc-del-done", proxyStepCompleted, true, testProxySession, 2),
	)

	It("lets a Migration go that waits in validate: it took nothing", func() {
		m := sender("pc-del-val", "5b0c6a2e-7f0d-4c8e-9a3b-0000000000ff")
		r, w := newRun(m)
		_, got := pass(r, m.Name)
		expectRejected(got, reasonClusterNotFound, false)
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &v1beta1.Migration{}))).To(BeTrue())
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		Expect(err).NotTo(HaveOccurred())
		Expect(w.patches).To(BeEmpty())
	})
})
