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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const proxyReplicaFlush = "0/12000000"

// proxyReplicaSource is a PostgresCluster of Crunchy PGO with a primary "<name>-a"
// and a streaming replica "<name>-b". The spec plays Crunchy PGO, the
// StatefulSet controller and PostgreSQL: envtest has none of them.
type proxyReplicaSource struct {
	name string
	uid  string
	exec *platformtest.Exec
	// What the primary answers to the capture, and how many transaction ids it used after it.
	xmin, xmax, epoch, xidsAfter int
	// replay is what the replica answers to the comparison of its replay position with the flush position.
	replay string
	// fail makes each statement that contains it fail.
	fail string
}

func newProxyReplicaSource(ctx context.Context, name string) *proxyReplicaSource {
	GinkgoHelper()
	owner := platformtest.CrunchyCluster(testNS, name)
	Expect(unstructured.SetNestedField(owner.Object, testProxyOldSystem, "status", "patroni", "systemIdentifier")).To(Succeed())
	Expect(platformtest.Apply(ctx, k8sClient, owner)).To(Succeed())
	s := &proxyReplicaSource{
		name: name, uid: string(owner.GetUID()), xmin: 750, xmax: 750, epoch: 1000, replay: "t|" + proxyReplicaFlush,
	}
	s.exec = &platformtest.Exec{Answer: s.answer}
	objs := []client.Object{owner}
	for _, instance := range []string{s.primary(), s.replica()} {
		objs = append(objs, platformtest.InstanceSet(owner, name, instance), platformtest.DatabasePod(testNS, name, instance))
		for _, claim := range platformtest.Claims(owner, name, instance) {
			objs = append(objs, claim)
		}
	}
	Expect(platformtest.Apply(ctx, k8sClient, objs[1:]...)).To(Succeed())
	DeferCleanup(func() {
		for _, obj := range objs {
			// A claim has the protection finalizer, and envtest has no controller that removes it.
			_ = k8sClient.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
			_ = k8sClient.Delete(ctx, obj, client.GracePeriodSeconds(0))
		}
	})
	return s
}

func (s *proxyReplicaSource) primary() string { return s.name + "-a" }
func (s *proxyReplicaSource) replica() string { return s.name + "-b" }

// answer is PostgreSQL in the two pods. It knows the statements by a part of their text.
func (s *proxyReplicaSource) answer(pod, _ string, argv []string) ([]byte, error) {
	statement, database := argv[len(argv)-1], strings.TrimSuffix(strings.TrimPrefix(argv[6], "dbname='"), "'")
	if s.fail != "" && strings.Contains(statement, s.fail) {
		return nil, errors.New("psql: the connection to the server was lost")
	}
	has := func(part string) bool { return strings.Contains(statement, part) }
	out := ""
	switch {
	case has("pg_is_in_recovery"):
		out = map[bool]string{true: "f", false: "t"}[pod == s.primary()+"-0"]
	case has("from pg_database"):
		out = "app\npostgres"
	case has("relpersistence"):
		if database == testDB {
			out = "public|cache|r"
		}
	case has("pg_subscription"):
	case has("pg_stat_wal_receiver"):
		out = "streaming"
	case has("pg_current_wal_flush_lsn"):
		out = fmt.Sprintf("%s|%d|%d|%d", proxyReplicaFlush, s.xmin, s.xmax, s.epoch)
	case has("pg_last_wal_replay_lsn"):
		out = s.replay
	case has("pg_snapshot_xmax"):
		out = fmt.Sprint(s.xmax + s.xidsAfter)
	default:
		return nil, fmt.Errorf("pod %s has no answer for %q", pod, statement)
	}
	return []byte(out + "\n"), nil
}

func (s *proxyReplicaSource) cluster(ctx context.Context) *unstructured.Unstructured {
	GinkgoHelper()
	obj := platformtest.CrunchyCluster(testNS, s.name)
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	return obj
}

// paused reads spec.paused of the cluster object: its value, and if the field is there.
func (s *proxyReplicaSource) paused(ctx context.Context) (value, found bool) {
	GinkgoHelper()
	value, found, err := unstructured.NestedBool(s.cluster(ctx).Object, "spec", "paused")
	Expect(err).NotTo(HaveOccurred())
	return value, found
}

func (s *proxyReplicaSource) set(ctx context.Context, instance string) *appsv1.StatefulSet {
	GinkgoHelper()
	sts := &appsv1.StatefulSet{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: instance}, sts)).To(Succeed())
	return sts
}

// reportPause plays Crunchy PGO: it reports the pause for the current generation.
func (s *proxyReplicaSource) reportPause(ctx context.Context) {
	GinkgoHelper()
	obj := s.cluster(ctx)
	conditions := []any{map[string]any{"type": "Progressing", "status": "False", "reason": "Paused", "observedGeneration": obj.GetGeneration()}}
	Expect(unstructured.SetNestedSlice(obj.Object, conditions, "status", "conditions")).To(Succeed())
	Expect(k8sClient.Status().Update(ctx, obj)).To(Succeed())
}

// removePod plays the kubelet: the pod of the instance is gone.
func (s *proxyReplicaSource) removePod(ctx context.Context, instance string) {
	GinkgoHelper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: instance + "-0"}}
	Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(Succeed())
}

// stopped plays the StatefulSet controller and the kubelet after the scale to zero.
func (s *proxyReplicaSource) stopped(ctx context.Context) {
	GinkgoHelper()
	sts := s.set(ctx, s.replica())
	sts.Status.Replicas, sts.Status.ReadyReplicas = 0, 0
	Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
	s.removePod(ctx, s.replica())
}

// untouched proves that nothing of the source was frozen, claimed or scaled.
func (s *proxyReplicaSource) untouched(ctx context.Context) {
	GinkgoHelper()
	obj := s.cluster(ctx)
	Expect(obj.GetGeneration()).To(BeEquivalentTo(1), "the spec of the cluster object changed")
	Expect(obj.GetAnnotations()).To(BeEmpty())
	for _, instance := range []string{s.primary(), s.replica()} {
		sts := s.set(ctx, instance)
		Expect(*sts.Spec.Replicas).To(BeEquivalentTo(1))
		Expect(sts.Annotations).To(BeEmpty())
	}
}

// held proves that the replica is stopped and marked, and that the cluster object is frozen and claimed.
func (s *proxyReplicaSource) held(ctx context.Context) {
	GinkgoHelper()
	sts := s.set(ctx, s.replica())
	Expect(*sts.Spec.Replicas).To(BeEquivalentTo(0))
	Expect(sts.Annotations).To(HaveKeyWithValue(platform.AnnotationHeld, testProxySession))
	paused, _ := s.paused(ctx)
	Expect(paused).To(BeTrue())
	Expect(s.cluster(ctx).GetAnnotations()).To(HaveKeyWithValue(platform.AnnotationClaim, testProxySession))
}

// released proves that the mark, the claim and the pause are gone, and that no call started a database.
func (s *proxyReplicaSource) released(ctx context.Context) {
	GinkgoHelper()
	sts := s.set(ctx, s.replica())
	Expect(sts.Annotations).NotTo(HaveKey(platform.AnnotationHeld))
	Expect(*sts.Spec.Replicas).To(BeEquivalentTo(0), "Crunchy PGO starts the replica when the pause is lifted, not the operator")
	paused, found := s.paused(ctx)
	Expect([]bool{paused, found}).To(Equal([]bool{false, true}))
	obj := s.cluster(ctx)
	Expect(obj.GetAnnotations()).NotTo(HaveKey(platform.AnnotationClaim))
	_, shutdown, _ := unstructured.NestedBool(obj.Object, "spec", "shutdown")
	Expect(shutdown).To(BeFalse(), "spec.shutdown was written")
	Expect(*s.set(ctx, s.primary()).Spec.Replicas).To(BeEquivalentTo(1))
}

var _ = Describe("Proxy sender on crunchy-pgo with a replica as the source", func() {
	ctx := context.Background()

	// start creates the source and a sender Migration on it, with every approval unless open is set.
	start := func(name string, open bool) (*MigrationReconciler, *proxyReplicaSource, *v1beta1.Migration) {
		GinkgoHelper()
		src := newProxyReplicaSource(ctx, name+"-db")
		m := managedProxyMigration(name, v1beta1.ProxyRoleSender)
		m.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
		if !open {
			m.Spec.Proxy.Approvals.Downtime, m.Spec.Proxy.Approvals.ReplicaLoss = src.uid, src.uid
		}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
		r := proxyReconciler(proxyEnabled())
		r.PodExec = src.exec
		return r, src, m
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
		for range 12 {
			if _, m := pass(r, name); m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("the run did not reach step %s: it is in %q", step, proxyStep(ctx, name)))
		return nil
	}
	// frozen takes a sender to the point where Crunchy PGO reported the pause.
	frozen := func(r *MigrationReconciler, src *proxyReplicaSource, name string) {
		GinkgoHelper()
		until(r, name, proxyStepStopSource)
		_, got := pass(r, name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "FreezingSource")
		src.reportPause(ctx)
	}
	// toCopy takes a sender to step copy: the replica is stopped and its pod is gone.
	toCopy := func(r *MigrationReconciler, src *proxyReplicaSource, name string) {
		GinkgoHelper()
		frozen(r, src, name)
		_, got := pass(r, name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		src.epoch += 2
		_, got = pass(r, name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingReplica")
		src.stopped(ctx)
		until(r, name, proxyStepCopy)
	}
	// deleted deletes the Migration, runs the pass that releases, and proves that the Migration is gone.
	deleted := func(r *MigrationReconciler, m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		Expect(err).NotTo(HaveOccurred())
		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(m), &v1beta1.Migration{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Migration is still there: %v", err)
	}

	It("waits for both approvals, stops one replica, copies its volumes, and gives it back", func() {
		r, src, m := start("rs-run", true)
		primaryVersion := src.set(ctx, src.primary()).ResourceVersion

		got := until(r, m.Name, proxyStepApproveDowntime)
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterUID, src.uid))
		res, got := pass(r, m.Name)
		Expect(res).To(Equal(ctrl.Result{}), "a wait for an approval does not poll")
		c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DowntimeApprovalRequired")
		Expect(c.Message).To(And(
			ContainSubstring(`spec.proxy.approvals.downtime must be "`+src.uid+`"`), ContainSubstring("scales one replica to zero"),
			ContainSubstring(`spec.proxy.approvals.replicaLoss must be "`+src.uid+`"`),
			ContainSubstring("1 unlogged relations are empty on the target, and unlogged sequences start again: app.public.cache"),
			ContainSubstring("every change that the primary commits after the replica stopped is missing on the target")))
		Expect(got.Status.Proxy.Gates).To(HaveLen(2))
		Expect(got.Status.Proxy.Facts).To(And(
			HaveKeyWithValue(platform.FactUnloggedRelations, "1"), HaveKeyWithValue(platform.FactEnabledSubscriptions, "0")))
		src.untouched(ctx)

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = src.uid })
		_, got = pass(r, m.Name)
		expectCondition(got, conditionApproved, metav1.ConditionFalse, "ReplicaLossApprovalRequired")
		src.untouched(ctx)

		// The freeze comes first, and nothing is scaled before Crunchy PGO reports it.
		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.ReplicaLoss = src.uid })
		until(r, m.Name, proxyStepStopSource)
		res, got = pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "FreezingSource")
		paused, _ := src.paused(ctx)
		Expect(paused).To(BeTrue())
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "FreezingSource")
		Expect(got.Status.Proxy.Claim).To(Equal(testProxySession))
		Expect(*src.set(ctx, src.replica()).Spec.Replicas).To(BeEquivalentTo(1))

		// Two captures, two seconds apart: the first one never scales.
		src.reportPause(ctx)
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		Expect(got.Status.Proxy.Facts).To(And(HaveKeyWithValue(platform.FactPrimaryXmax, "750"),
			HaveKeyWithValue(platform.FactPrimaryCaptureEpoch, "1000"), HaveKeyWithValue(platform.FactPrimaryFlushLSN, proxyReplicaFlush)))
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		Expect(*src.set(ctx, src.replica()).Spec.Replicas).To(BeEquivalentTo(1))

		src.epoch += 2
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingReplica")
		src.held(ctx)
		Expect(got.Status.Proxy.Facts).To(And(
			HaveKeyWithValue(platform.FactSourceMode, v1beta1.ProxySourceReplica),
			HaveKeyWithValue(platform.FactSourceInstanceName, src.replica()),
			HaveKeyWithValue(platform.FactReplicaReplayLSN, proxyReplicaFlush)))
		_, got = pass(r, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepStopSource), "the pod of the replica still holds the volumes")

		src.stopped(ctx)
		got = until(r, m.Name, proxyStepCopy)
		expectCondition(got, conditionSourceStopped, metav1.ConditionTrue, "Stopped")
		pass(r, m.Name)
		job := fetchJob(ctx, "rs-run-proxy-send")
		Expect(strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")).To(ContainSubstring(
			"--pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
				" --accept-state shut-down-in-recovery"))
		_, claims := proxyPodLayout(job.Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=rs-run-db-b-pgdata:ro pgwal=rs-run-db-b-pgwal:ro"), "the volumes of the replica, never of the primary")
		src.held(ctx)

		// The release lifts the pause and reports what the primary did after the stop.
		finishJob(ctx, job.Name, true)
		until(r, m.Name, proxyStepReleaseSource)
		src.held(ctx)
		src.xidsAfter = 2
		drainEvents(r.Recorder.(*events.FakeRecorder))
		got = until(r, m.Name, proxyStepCompleted)
		src.released(ctx)
		Expect(src.cluster(ctx).GetAnnotations()).To(HaveKeyWithValue(platform.AnnotationCompleted, testProxySession))
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPrimaryXidsAfterStop, "2"))
		Expect(got.Status.Proxy.Claim).To(BeEmpty())
		Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).To(ContainElement(ContainSubstring("SourceWroteAfterStop")))
		_, got = pass(r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded").Message).To(
			ContainSubstring("used 2 transaction ids"))
		Expect(src.set(ctx, src.primary()).ResourceVersion).To(Equal(primaryVersion), "the StatefulSet of the primary was never written")

		// A second sender of the same session changes nothing.
		again := managedProxyMigration("rs-run-again", v1beta1.ProxyRoleSender)
		again.Spec.Proxy.SourceInstance, again.Spec.Proxy.ClusterRef.Name = v1beta1.ProxySourceReplica, src.name
		again.Spec.Proxy.Approvals.Downtime, again.Spec.Proxy.Approvals.ReplicaLoss = src.uid, src.uid
		Expect(k8sClient.Create(ctx, again)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, again.Name)
		_, got = pass(r, again.Name)
		expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonSessionAlreadyCompleted)
		src.released(ctx)
	})

	It("waits in validate for the cluster object", func() {
		m := managedProxyMigration("rs-nocluster", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
		r := proxyReconciler(proxyEnabled())
		res, got := pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, v1beta1.ConditionValidated, metav1.ConditionFalse, reasonClusterNotFound)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepValidate))
	})

	It("waits in approve-downtime without pod exec, without a replica, and while SQL fails, and touches nothing", func() {
		r, src, m := start("rs-check", false)
		until(r, m.Name, proxyStepApproveDowntime)

		r.PodExec = nil
		_, got := pass(r, m.Name)
		expectCondition(got, conditionApproved, metav1.ConditionFalse, platform.ReasonExecUnavailable)

		r.PodExec = src.exec
		// A statement that fails is a wait that names the pod, the database and the cause: it can fail in every pass.
		src.fail = "relpersistence"
		res, got := pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		c := expectCondition(got, conditionApproved, metav1.ConditionFalse, platform.ReasonStatementFailed)
		Expect(c.Message).To(And(ContainSubstring("pod "+src.primary()+"-0"), ContainSubstring("database "+testDB),
			ContainSubstring("the connection to the server was lost")))
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime), "the approvals are there, but the check did not pass")
		src.fail = ""

		src.removePod(ctx, src.replica())
		res, got = pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		c = expectCondition(got, conditionApproved, metav1.ConditionFalse, "NoReplica")
		Expect(c.Message).To(ContainSubstring("0 that answer as a replica"))
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
		src.untouched(ctx)
	})

	It("ends in approve-downtime on a source whose volumes the copy cannot take", func() {
		r, src, m := start("rs-novol", false)
		// A third instance without its claims.
		extra := platformtest.InstanceSet(src.cluster(ctx), src.name, src.name+"-c")
		Expect(platformtest.Apply(ctx, k8sClient, extra)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, extra) })
		until(r, m.Name, proxyStepApproveDowntime)
		_, got := pass(r, m.Name)
		expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, platform.ReasonVolumesUnsupported)
		src.untouched(ctx)
	})

	It("waits in stop-source behind the pause of somebody else, and freezes nothing", func() {
		r, src, m := start("rs-paused", false)
		until(r, m.Name, proxyStepStopSource)
		obj := src.cluster(ctx)
		Expect(unstructured.SetNestedField(obj.Object, true, "spec", "paused")).To(Succeed())
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		src.reportPause(ctx)

		_, got := pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "SourceAlreadyPaused")
		Expect(src.cluster(ctx).GetAnnotations()).To(BeEmpty())
		Expect(*src.set(ctx, src.replica()).Spec.Replicas).To(BeEquivalentTo(1))
		Expect(src.exec.Calls).NotTo(ContainElement(HaveField("Argv", ContainElement(ContainSubstring("pg_current_wal_flush_lsn")))))

		// A deletion gives back nothing, because this run took nothing: the pause of the other person stays.
		deleted(r, got)
		paused, _ := src.paused(ctx)
		Expect(paused).To(BeTrue())
	})

	It("waits in stop-source for open transactions, for the replay, and on a failed read, and scales nothing", func() {
		r, src, m := start("rs-capture", false)
		frozen(r, src, m.Name)
		unscaled := func() {
			GinkgoHelper()
			sts := src.set(ctx, src.replica())
			Expect(*sts.Spec.Replicas).To(BeEquivalentTo(1))
			Expect(sts.Annotations).To(BeEmpty())
		}

		_, got := pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		Expect(got.Status.Proxy.Facts).To(HaveKey(platform.FactPrimaryXmax))

		// An open transaction removes the capture from the status.
		src.xmax, src.epoch = 751, 1010
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForTransactions")
		Expect(got.Status.Proxy.Facts).NotTo(Or(HaveKey(platform.FactPrimaryXmax), HaveKey(platform.FactPrimaryFlushLSN),
			HaveKey(platform.FactPrimaryCaptureEpoch)))
		unscaled()

		// The transaction ended: this capture is a first one again, with the new xmax.
		src.xmin = 751
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPrimaryXmax, "751"))

		// The second capture, and the replica is behind.
		src.epoch, src.replay = 1012, "f|0/11FFFF00"
		_, got = pass(r, m.Name)
		c := expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "WaitingForReplay")
		Expect(c.Message).To(And(ContainSubstring("0/11FFFF00"), ContainSubstring(proxyReplicaFlush)))
		unscaled()

		// A read that fails is a wait. It scales nothing.
		src.fail = "pg_last_wal_replay_lsn"
		_, got = pass(r, m.Name)
		c = expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, platform.ReasonStatementFailed)
		Expect(c.Message).To(And(ContainSubstring("pod "+src.replica()+"-0"), ContainSubstring("database postgres"),
			ContainSubstring("the connection to the server was lost")))
		unscaled()

		src.fail, src.replay = "", "t|"+proxyReplicaFlush
		_, got = pass(r, m.Name)
		expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingReplica")
		src.held(ctx)
	})

	It("fails in copy when the send Job fails, and leaves the replica stopped for the Migration that resumes", func() {
		r, src, m := start("rs-fail", false)
		r.Logs = &fakeLogs{out: `send: the cluster state is "in archive recovery", want "shut down in recovery"` + "\n"}
		toCopy(r, src, m.Name)
		pass(r, m.Name)
		finishJob(ctx, "rs-fail-proxy-send", false)
		_, got := pass(r, m.Name)
		c := expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed)
		Expect(c.Message).To(ContainSubstring("in archive recovery"))
		pass(r, m.Name)
		src.held(ctx)

		// The Migration that resumes is created first. It finds the stop of its session and scales nothing again.
		calls := len(src.exec.Calls)
		next := managedProxyMigration("rs-fail-next", v1beta1.ProxyRoleSender)
		next.Spec.Proxy.SourceInstance, next.Spec.Proxy.ClusterRef.Name = v1beta1.ProxySourceReplica, src.name
		next.Spec.Proxy.Approvals.Downtime, next.Spec.Proxy.Approvals.ReplicaLoss = src.uid, src.uid
		Expect(k8sClient.Create(ctx, next)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, next.Name)

		// The deletion of the failed one releases nothing, because its sibling goes on.
		deleted(r, got)
		src.held(ctx)

		version := src.set(ctx, src.replica()).ResourceVersion
		got = until(r, next.Name, proxyStepCopy)
		Expect(src.set(ctx, src.replica()).ResourceVersion).To(Equal(version), "the resume path wrote to the StatefulSet")
		Expect(got.Status.Proxy.Facts).To(And(
			HaveKeyWithValue(platform.FactSourceMode, v1beta1.ProxySourceReplica),
			HaveKeyWithValue(platform.FactSourceInstanceName, src.replica())))
		for _, call := range src.exec.Calls[calls:] {
			Expect(call.Pod).To(Equal(src.primary()+"-0"), "the replica is stopped: only the primary answers")
			Expect(call.Argv[len(call.Argv)-1]).NotTo(ContainSubstring("pg_current_wal_flush_lsn"), "the resume path took a new capture")
		}
		pass(r, next.Name)
		_, claims := proxyPodLayout(fetchJob(ctx, "rs-fail-next-proxy-send").Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=rs-fail-db-b-pgdata:ro pgwal=rs-fail-db-b-pgwal:ro"))

		// The run that resumes took no capture. It reports what the primary did after the stop from the capture of the first run.
		Expect(got.Status.Proxy.Facts).To(And(
			HaveKeyWithValue(platform.FactPrimaryFlushLSN, proxyReplicaFlush), HaveKeyWithValue(platform.FactReplicaReplayLSN, proxyReplicaFlush),
			HaveKeyWithValue(platform.FactPrimaryXmax, "750")))
		finishJob(ctx, "rs-fail-next-proxy-send", true)
		src.xidsAfter = 3
		drainEvents(r.Recorder.(*events.FakeRecorder))
		got = until(r, next.Name, proxyStepCompleted)
		src.released(ctx)
		Expect(src.set(ctx, src.replica()).Annotations).To(BeEmpty())
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPrimaryXidsAfterStop, "3"))
		Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).To(ContainElement(ContainSubstring("SourceWroteAfterStop")))
		_, got = pass(r, next.Name)
		Expect(expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded").Message).To(
			ContainSubstring("used 3 transaction ids"))
	})

	It("waits in copy when the mark of the stopped replica is gone", func() {
		r, src, m := start("rs-nomark", false)
		toCopy(r, src, m.Name)
		sts := src.set(ctx, src.replica())
		sts.Annotations = nil
		Expect(k8sClient.Update(ctx, sts)).To(Succeed())
		res, got := pass(r, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, platform.ReasonInstanceNotFound)
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "no send Job without the volumes of a replica that this session stopped")
	})

	It("waits in release-source while the cluster object is gone", func() {
		r, src, m := start("rs-norelease", false)
		toCopy(r, src, m.Name)
		pass(r, m.Name)
		finishJob(ctx, "rs-norelease-proxy-send", true)
		until(r, m.Name, proxyStepReleaseSource)
		Expect(k8sClient.Delete(ctx, src.cluster(ctx))).To(Succeed())
		_, got := pass(r, m.Name)
		expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionFalse, reasonClusterNotFound)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepReleaseSource))
	})

	It("gives the replica back when the claim annotation was lost during the copy", func() {
		r, src, m := start("rs-noclaim", false)
		toCopy(r, src, m.Name)
		pass(r, m.Name)
		obj := src.cluster(ctx)
		obj.SetAnnotations(nil)
		Expect(k8sClient.Update(ctx, obj)).To(Succeed())
		finishJob(ctx, "rs-noclaim-proxy-send", true)
		got := until(r, m.Name, proxyStepCompleted)
		Expect(got.Status.Proxy.Claim).To(BeEmpty())
		src.released(ctx)
		Expect(src.cluster(ctx).GetAnnotations()).To(HaveKeyWithValue(platform.AnnotationCompleted, testProxySession))
	})

	It("completes when the last read of the primary fails, without the fact", func() {
		r, src, m := start("rs-noxids", false)
		toCopy(r, src, m.Name)
		pass(r, m.Name)
		finishJob(ctx, "rs-noxids-proxy-send", true)
		until(r, m.Name, proxyStepReleaseSource)
		src.fail = "pg_is_in_recovery"
		got := until(r, m.Name, proxyStepCompleted)
		Expect(got.Status.Proxy.Facts).NotTo(HaveKey(platform.FactPrimaryXidsAfterStop))
		src.released(ctx)
	})

	It("lifts the pause when the Migration is deleted in step copy", func() {
		r, src, m := start("rs-del", false)
		toCopy(r, src, m.Name)
		_, got := pass(r, m.Name)
		src.held(ctx)

		deleted(r, got)
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
		src.released(ctx)
		Expect(src.cluster(ctx).GetAnnotations()).NotTo(HaveKey(platform.AnnotationCompleted), "an aborted run is not completed")
	})

	It("does not lift the pause when a sibling of the session goes on", func() {
		r, src, m := start("rs-sib", false)
		toCopy(r, src, m.Name)
		_, got := pass(r, m.Name)

		sibling := managedProxyMigration("rs-sib-next", v1beta1.ProxyRoleSender)
		sibling.Spec.Proxy.SourceInstance, sibling.Spec.Proxy.ClusterRef.Name = v1beta1.ProxySourceReplica, src.name
		Expect(k8sClient.Create(ctx, sibling)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, sibling.Name)

		deleted(r, got)
		src.held(ctx)
	})
})
