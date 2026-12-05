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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const (
	proxyPerconaClusterLabel = "postgres-operator.crunchydata.com/cluster"
	proxyPerconaRoleSQL      = "select pg_is_in_recovery(), system_identifier from pg_control_system()"
	proxyPerconaReplicaSQL   = "select count(*) from pg_stat_replication where state = 'streaming'"
)

// proxyPerconaOnly is the connector of platform percona-pg for the stop, the
// freeze, the volumes, the start, the health check and the release. The
// Patroni state and the steps after the copy are done here without an effect.
type proxyPerconaOnly struct{ platform.Target }

func (proxyPerconaOnly) PrepareStart(context.Context, string) (*platform.Wait, error) {
	return nil, nil
}
func (proxyPerconaOnly) UpgradeStanza(context.Context) (*platform.Wait, error) { return nil, nil }
func (proxyPerconaOnly) ResetStatus(context.Context) (*platform.Wait, error)   { return nil, nil }
func (proxyPerconaOnly) StatusSettled(context.Context) (*platform.Wait, error) { return nil, nil }
func (proxyPerconaOnly) FullBackup(context.Context, string) (*platform.Wait, error) {
	return nil, nil
}

// proxyPerconaManager is a manager that just started: it has nothing in memory.
func proxyPerconaManager(migration string, exec platform.Execer) *MigrationReconciler {
	r := proxyReconciler(proxyEnabled())
	r.PodExec = exec
	r.Logs = &fakeLogs{byJob: map[string]string{migration + "-proxy-receive": `{"role":"receiver","step":"commit","chunksTotal":8,` +
		`"chunksDone":8,"bytesTotal":80,"bytesDone":80,"systemIdentifier":"` + testProxyIdentifier + `","clusterState":"shut down"}` + "\n"}}
	r.proxyTarget = func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error) {
		target, err := platform.NewTarget(m.Spec.Proxy.Platform, d)
		return proxyPerconaOnly{target}, err
	}
	return r
}

// proxyPerconaCluster creates a PerconaPGCluster that runs, as the Percona
// operator and Patroni make it: the upstream object, three instances with
// their claims and pods, and the Endpoints with a leader. edit changes an instance before it is created.
func proxyPerconaCluster(ctx context.Context, name string, edit func(*appsv1.StatefulSet)) *unstructured.Unstructured {
	GinkgoHelper()
	pg := platformtest.PerconaCluster(testNS, name)
	Expect(platformtest.Apply(ctx, k8sClient, pg)).To(Succeed())
	// The upstream object is created before the instances: their owner reference needs its UID.
	up := platformtest.PerconaUpstream(pg)
	Expect(unstructured.SetNestedField(up.Object, testProxyOldSystem, "status", "patroni", "systemIdentifier")).To(Succeed())
	Expect(platformtest.Apply(ctx, k8sClient, up)).To(Succeed())
	endpoints := platformtest.PatroniEndpoints(testNS, name, testProxyOldSystem)
	endpoints[0].Annotations["leader"] = name + "-a-0"
	objs := []client.Object{endpoints[0], endpoints[1]}
	for _, instance := range proxyPerconaInstances(name) {
		sts := platformtest.InstanceSet(up, name, instance)
		if edit != nil {
			edit(sts)
		}
		objs = append(objs, sts, platformtest.DatabasePod(testNS, name, instance))
		for _, pvc := range platformtest.Claims(nil, name, instance) {
			pvc.Namespace = testNS
			objs = append(objs, pvc)
		}
	}
	Expect(platformtest.Apply(ctx, k8sClient, objs...)).To(Succeed())
	DeferCleanup(func() {
		for _, obj := range append(objs, up, pg) {
			_ = k8sClient.Delete(ctx, obj, client.GracePeriodSeconds(0))
		}
		_ = k8sClient.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(testNS),
			client.MatchingLabels{proxyPerconaClusterLabel: name}, client.GracePeriodSeconds(0))
	})
	return pg
}

func proxyPerconaInstances(cluster string) []string {
	return []string{cluster + "-a", cluster + "-b", cluster + "-c"}
}

// proxyPerconaObjects reads the PerconaPGCluster and its upstream object again.
func proxyPerconaObjects(ctx context.Context, name string) (pg, up *unstructured.Unstructured) {
	GinkgoHelper()
	pg = platformtest.PerconaCluster(testNS, name)
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pg), pg)).To(Succeed())
	up = platformtest.PerconaUpstream(pg)
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(up), up)).To(Succeed())
	return pg, up
}

// proxyPerconaSwitches returns spec.pause, spec.unmanaged and the annotations of the PerconaPGCluster.
func proxyPerconaSwitches(ctx context.Context, name string) (pause, unmanaged bool, annotations map[string]string) {
	GinkgoHelper()
	pg, _ := proxyPerconaObjects(ctx, name)
	pause, _, _ = unstructured.NestedBool(pg.Object, "spec", "pause")
	unmanaged, _, _ = unstructured.NestedBool(pg.Object, "spec", "unmanaged")
	return pause, unmanaged, pg.GetAnnotations()
}

// proxyPerconaOperator plays one reconcile of the Percona operator. While the
// cluster is unmanaged it sets only spec.paused of the upstream object, and
// the upstream reconcile reports that. Else it copies spec.pause to spec.shutdown.
func proxyPerconaOperator(ctx context.Context, name string) {
	GinkgoHelper()
	pause, unmanaged, _ := proxyPerconaSwitches(ctx, name)
	_, up := proxyPerconaObjects(ctx, name)
	Expect(unstructured.SetNestedField(up.Object, unmanaged, "spec", "paused")).To(Succeed())
	if !unmanaged {
		Expect(unstructured.SetNestedField(up.Object, pause, "spec", "shutdown")).To(Succeed())
	}
	Expect(k8sClient.Update(ctx, up)).To(Succeed())
	var conditions []any
	if unmanaged {
		condition, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.Condition{
			Type: "Progressing", Status: metav1.ConditionFalse, Reason: "Paused", ObservedGeneration: up.GetGeneration(),
			LastTransitionTime: metav1.Now(), Message: "No spec changes will be applied",
		})
		Expect(err).NotTo(HaveOccurred())
		conditions = []any{condition}
	}
	Expect(unstructured.SetNestedSlice(up.Object, conditions, "status", "conditions")).To(Succeed())
	Expect(k8sClient.Status().Update(ctx, up)).To(Succeed())
}

// proxyPerconaScale plays the kubelet and Patroni for every instance: with
// run, a ready pod each and the state that the Percona operator then reports.
// Without it, no pod, no replica and no leader key, as after an ordered stop.
func proxyPerconaScale(ctx context.Context, name string, run bool) {
	GinkgoHelper()
	replicas := int32(0)
	if run {
		replicas = 1
	}
	in := []client.ListOption{client.InNamespace(testNS), client.MatchingLabels{proxyPerconaClusterLabel: name}}
	sets := &appsv1.StatefulSetList{}
	Expect(k8sClient.List(ctx, sets, in...)).To(Succeed())
	for i := range sets.Items {
		sets.Items[i].Status.Replicas, sets.Items[i].Status.ReadyReplicas = replicas, replicas
		Expect(k8sClient.Status().Update(ctx, &sets.Items[i])).To(Succeed())
	}
	if run {
		for _, instance := range proxyPerconaInstances(name) {
			Expect(platformtest.Apply(ctx, k8sClient, platformtest.DatabasePod(testNS, name, instance))).To(Succeed())
		}
		pg, _ := proxyPerconaObjects(ctx, name)
		Expect(unstructured.SetNestedField(pg.Object, "ready", "status", "state")).To(Succeed())
		Expect(unstructured.SetNestedMap(pg.Object, map[string]any{"ready": int64(3), "size": int64(3)}, "status", "postgres")).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, pg)).To(Succeed())
		return
	}
	Expect(k8sClient.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(testNS),
		client.MatchingLabels{proxyPerconaClusterLabel: name}, client.GracePeriodSeconds(0))).To(Succeed())
	leader := platformtest.PatroniEndpoints(testNS, name, "")[0]
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(leader), leader)).To(Succeed())
	delete(leader.Annotations, "leader")
	Expect(k8sClient.Update(ctx, leader)).To(Succeed())
}

var _ = Describe("Proxy receiver on a Percona cluster", func() {
	ctx := context.Background()

	create := func(m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
	}
	// pass runs one reconcile in a new manager, so every step is taken as after a restart of the manager.
	pass := func(name string, exec platform.Execer) (ctrl.Result, *v1beta1.Migration) {
		GinkgoHelper()
		res, err := proxyPerconaManager(name, exec).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).NotTo(HaveOccurred())
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		return res, m
	}
	until := func(name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 8 {
			if _, m := pass(name, nil); m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("the run did not reach step %s: it is in %q", step, proxyStep(ctx, name)))
		return nil
	}
	// frozen takes a receiver with the stopTarget approval to step approve-data-loss, the test playing the Percona operator.
	frozen := func(name, cluster string) {
		GinkgoHelper()
		until(name, proxyStepStopTarget)
		pass(name, nil)
		proxyPerconaOperator(ctx, cluster)
		proxyPerconaScale(ctx, cluster, false)
		until(name, proxyStepFreezeTarget)
		pass(name, nil)
		proxyPerconaOperator(ctx, cluster)
		until(name, proxyStepApproveDataLoss)
	}

	It("stops, freezes, starts and releases the target in its steps, with a new manager in every pass", func() {
		const name, cluster = "pt-run", "pt-run-db"
		pg := proxyPerconaCluster(ctx, cluster, nil)
		uid := string(pg.GetUID())
		create(managedProxyMigration(name, v1beta1.ProxyRoleReceiver))

		By("validate: the facts of the real cluster object, and no side effect")
		_, got := pass(name, nil)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveStopTarget))
		Expect(got.Status.Proxy.Facts).To(Equal(map[string]string{
			platform.FactClusterUID: uid, platform.FactClusterKind: "PerconaPGCluster", platform.FactPostgresVersion: "17",
			platform.FactClusterSystemIdentifier: testProxyOldSystem, platform.FactInstances: strings.Join(proxyPerconaInstances(cluster), ","),
		}))

		By("approve-stop-target: a missing and a wrong approval stop nothing")
		for _, value := range []string{"", "not-the-uid"} {
			approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.StopTarget, a.DataLoss = value, uid })
			res, got := pass(name, nil)
			Expect(res).To(Equal(ctrl.Result{}))
			c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "StopTargetApprovalRequired")
			Expect(c.Message).To(ContainSubstring(`must be "` + uid + `"`))
			Expect(c.Message).To(ContainSubstring("PerconaPGCluster default/" + cluster + " (uid " + uid + ")"))
		}
		pause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}))
		Expect(annotations).To(BeEmpty(), "no claim before the approval")
		approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.StopTarget, a.DataLoss = uid, "" })

		By("stop-target: the claim and spec.pause, then a wait until the stop is observed")
		until(name, proxyStepStopTarget)
		pause, _, annotations = proxyPerconaSwitches(ctx, cluster)
		Expect(pause).To(BeFalse(), "the step is on the object before its side effect")
		Expect(annotations).To(BeEmpty())
		for range 2 {
			res, got := pass(name, nil)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			Expect(expectCondition(got, conditionTargetStopped, metav1.ConditionFalse, "StoppingTarget").Message).To(ContainSubstring("pod " + cluster + "-a-0 exists"))
			pause, unmanaged, annotations = proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, false}), "the freeze is not set while the stop is not observed")
			Expect(annotations).To(HaveKeyWithValue(platform.AnnotationClaim, testProxySession), "the claim is in the patch of the stop")
		}
		_, got = pass(name, nil)
		Expect(got.Status.Proxy.Claim).To(Equal(testProxySession))
		proxyPerconaOperator(ctx, cluster)
		proxyPerconaScale(ctx, cluster, false)

		By("freeze-target: spec.unmanaged, then a wait until the upstream object reports the pause")
		until(name, proxyStepFreezeTarget)
		res, got := pass(name, nil)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, conditionTargetStopped, metav1.ConditionFalse, "FreezingTarget")
		_, unmanaged, _ = proxyPerconaSwitches(ctx, cluster)
		Expect(unmanaged).To(BeTrue())
		proxyPerconaOperator(ctx, cluster)
		got = until(name, proxyStepApproveDataLoss)
		expectCondition(got, conditionTargetStopped, metav1.ConditionTrue, "StoppedAndFrozen")

		By("approve-data-loss: the gate names the instances of the real cluster, and no Job exists")
		res, got = pass(name, nil)
		Expect(res).To(Equal(ctrl.Result{}))
		c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DataLossApprovalRequired")
		Expect(c.Message).To(ContainSubstring("instances " + strings.Join(proxyPerconaInstances(cluster), ", ")))
		jobs, _ := proxyChildren(ctx, name)
		Expect(jobs).To(BeEmpty())
		approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.DataLoss = uid })

		By("empty-target and copy: one Job per instance on the two claims of that instance")
		until(name, proxyStepEmptyTarget)
		pass(name, nil)
		for _, instance := range proxyPerconaInstances(cluster) {
			empty := fetchJob(ctx, name+"-proxy-empty-"+instance)
			_, claims := proxyPodLayout(empty.Spec.Template.Spec)
			Expect(claims).To(Equal("pgdata=" + instance + "-pgdata:rw pgwal=" + instance + "-pgwal:rw"))
			Expect(strings.Join(empty.Spec.Template.Spec.Containers[0].Args, " ")).To(And(
				ContainSubstring("--pgdata-directory pg17 "), ContainSubstring("--pgwal-directory pg17_wal "),
				ContainSubstring("--expect-wal-link /pgwal/pg17_wal --expect-identifier "+testProxyOldSystem)))
			finishJob(ctx, empty.Name, true)
		}
		until(name, proxyStepCopy)
		_, got = pass(name, nil)
		jobs, _ = proxyChildren(ctx, name)
		Expect(jobs).To(HaveLen(7), "three empty Jobs, three writers, the receive Job")
		_, claims := proxyPodLayout(fetchJob(ctx, name+"-proxy-write-"+cluster+"-c").Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=" + cluster + "-c-pgdata:rw pgwal=" + cluster + "-c-pgwal:rw"))

		By("remove-helpers: a helper pod that is still there when the start is due keeps the target stopped and frozen")
		writerPod := helperPod(got, proxyRoleWriter)
		Expect(k8sClient.Create(ctx, writerPod)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, writerPod) })
		finishJob(ctx, name+"-proxy-receive", true)
		until(name, proxyStepRemoveHelpers)
		for range 3 {
			_, got = pass(name, nil)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepRemoveHelpers))
			expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers)
		}
		pause, unmanaged, _ = proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, true}))
		Expect(k8sClient.Delete(ctx, writerPod)).To(Succeed())

		By("start-target: the freeze first, the stop only after the upstream object is not paused")
		until(name, proxyStepStartTarget)
		pause, unmanaged, _ = proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, true}), "the step is on the object before its side effect")
		for range 2 {
			res, got = pass(name, nil)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "Unfreezing")
			pause, unmanaged, _ = proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, false}))
		}
		proxyPerconaOperator(ctx, cluster)
		until(name, proxyStepWaitHealthy)
		pause, unmanaged, _ = proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}))

		By("wait-healthy: ready pods, the copied identifier on every instance, one leader, two streaming replicas")
		_, got = pass(name, nil)
		c = expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "WaitingForLeader")
		Expect(c.Message).To(ContainSubstring(cluster + "-a-0, " + cluster + "-b-0, " + cluster + "-c-0"))
		proxyPerconaOperator(ctx, cluster)
		proxyPerconaScale(ctx, cluster, true)
		_, got = pass(name, nil)
		expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, platform.ReasonExecUnavailable)

		answers := map[string]map[string]string{
			cluster + "-a-0": {proxyPerconaRoleSQL: "f|" + testProxyIdentifier, proxyPerconaReplicaSQL: "1"},
			cluster + "-b-0": {proxyPerconaRoleSQL: "t|" + testProxyIdentifier},
			// An instance that came back with the data of the target before the copy.
			cluster + "-c-0": {proxyPerconaRoleSQL: "t|" + testProxyOldSystem},
		}
		exec := &platformtest.Exec{Answer: platformtest.SQL(answers)}
		_, got = pass(name, exec)
		Expect(expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "IdentifierMismatch").Message).To(ContainSubstring(cluster + "-c-0"))
		answers[cluster+"-c-0"][proxyPerconaRoleSQL] = "t|" + testProxyIdentifier
		_, got = pass(name, exec)
		expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "WaitingForReplicas")
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepWaitHealthy))
		answers[cluster+"-a-0"][proxyPerconaReplicaSQL] = "2"
		_, got = pass(name, exec)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepUpgradeStanza))
		expectCondition(got, conditionTargetStarted, metav1.ConditionTrue, "Healthy")

		By("release-target: the claim goes, the completed marker comes, and the target keeps running")
		until(name, proxyStepCompleted)
		_, got = pass(name, nil)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(got.Status.Proxy.Claim).To(BeEmpty())
		pause, unmanaged, annotations = proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}))
		Expect(annotations).To(Equal(map[string]string{platform.AnnotationCompleted: testProxySession}))

		By("a second Migration of the completed session stops nothing")
		again := managedProxyMigration("pt-again", v1beta1.ProxyRoleReceiver)
		again.Spec.Proxy.ClusterRef.Name = cluster
		again.Spec.Proxy.Approvals.StopTarget, again.Spec.Proxy.Approvals.DataLoss = uid, uid
		create(again)
		_, got = pass(again.Name, nil)
		expectRejected(got, reasonSessionAlreadyCompleted, true)
		pause, _, _ = proxyPerconaSwitches(ctx, cluster)
		Expect(pause).To(BeFalse())
	})

	It("ends before the stop when an instance does not have exactly a data volume and a WAL volume", func() {
		for name, edit := range map[string]func(*appsv1.StatefulSet){
			"pt-nowal": func(sts *appsv1.StatefulSet) {
				if strings.HasSuffix(sts.Name, "-b") {
					sts.Spec.Template.Spec.Volumes = sts.Spec.Template.Spec.Volumes[:1]
				}
			},
			"pt-third": func(sts *appsv1.StatefulSet) {
				if strings.HasSuffix(sts.Name, "-c") {
					tablespace := *sts.Spec.Template.Spec.Volumes[0].DeepCopy()
					tablespace.Name = "tablespace-fast"
					sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, tablespace)
				}
			},
		} {
			cluster := name + "-db"
			pg := proxyPerconaCluster(ctx, cluster, edit)
			m := managedProxyMigration(name, v1beta1.ProxyRoleReceiver)
			m.Spec.Proxy.Approvals.StopTarget, m.Spec.Proxy.Approvals.DataLoss = string(pg.GetUID()), string(pg.GetUID())
			create(m)
			_, got := pass(name, nil)
			expectRejected(got, platform.ReasonVolumesUnsupported, true)
			Expect(got.Finalizers).To(BeEmpty(), "a run that took nothing has nothing to release")
			pause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}))
			Expect(annotations).To(BeEmpty())
		}
	})

	It("waits before the stop while a backup of the target runs", func() {
		const name, cluster = "pt-backup", "pt-backup-db"
		pg := proxyPerconaCluster(ctx, cluster, nil)
		backup := &unstructured.Unstructured{}
		backup.SetAPIVersion("pgv2.percona.com/v2")
		backup.SetKind("PerconaPGBackup")
		backup.SetNamespace(testNS)
		backup.SetName(cluster + "-nightly")
		Expect(unstructured.SetNestedField(backup.Object, cluster, "spec", "pgCluster")).To(Succeed())
		Expect(unstructured.SetNestedField(backup.Object, "Running", "status", "state")).To(Succeed())
		Expect(platformtest.Apply(ctx, k8sClient, backup)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, backup) })

		m := managedProxyMigration(name, v1beta1.ProxyRoleReceiver)
		m.Spec.Proxy.Approvals.StopTarget = string(pg.GetUID())
		create(m)
		until(name, proxyStepStopTarget)
		res, got := pass(name, nil)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		Expect(expectCondition(got, conditionTargetStopped, metav1.ConditionFalse, platform.ReasonBackupRunning).Message).To(ContainSubstring(backup.GetName()))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		pause, _, annotations := proxyPerconaSwitches(ctx, cluster)
		Expect(pause).To(BeFalse())
		Expect(annotations).To(BeEmpty())
	})

	It("keeps the target stopped and frozen when the Migration is deleted, and lets a new one of the session go on", func() {
		const name, cluster = "pt-del", "pt-del-db"
		pg := proxyPerconaCluster(ctx, cluster, nil)
		m := managedProxyMigration(name, v1beta1.ProxyRoleReceiver)
		m.Spec.Proxy.Approvals.StopTarget = string(pg.GetUID())
		create(m)
		frozen(name, cluster)

		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		pass := func(migration string) error {
			_, err := proxyPerconaManager(migration, nil).Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: migration, Namespace: testNS}})
			return err
		}
		Expect(pass(name)).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, &v1beta1.Migration{}))).To(BeTrue())
		pause, unmanaged, annotations := proxyPerconaSwitches(ctx, cluster)
		Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, true}), "the release never lifts the stop or the freeze")
		Expect(annotations).To(BeEmpty(), "the claim is gone, and a session that did not complete leaves no marker")

		// The new Migration finds the stop and the freeze of its session, claims the cluster, and writes nothing else.
		pg, _ = proxyPerconaObjects(ctx, cluster)
		generation := pg.GetGeneration()
		next := managedProxyMigration("pt-del-next", v1beta1.ProxyRoleReceiver)
		next.Spec.Proxy.ClusterRef.Name = cluster
		next.Spec.Proxy.Approvals.StopTarget = string(pg.GetUID())
		create(next)
		got := until(next.Name, proxyStepApproveDataLoss)
		Expect(got.Status.Proxy.Claim).To(Equal(testProxySession))
		pg, _ = proxyPerconaObjects(ctx, cluster)
		Expect(pg.GetGeneration()).To(Equal(generation), "no write to the spec of a cluster that is stopped and frozen")
		Expect(pg.GetAnnotations()).To(HaveKeyWithValue(platform.AnnotationClaim, testProxySession))
	})
})
