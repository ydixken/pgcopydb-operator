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
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
)

const (
	testProxyClusterUID = types.UID("5b0c6a2e-7f0d-4c8e-9a3b-000000000001")
	testProxyIdentifier = "7715852956029782674"
	testProxyOldSystem  = "7700000000000000001"
	testProxyInstance   = "db-a"

	// What fakePlatform records for the first calls of a sender and of a receiver.
	callCheck      = "Check@approve-downtime"
	callStopSource = "Stop@stop-source"
	callStopTarget = "Stop@stop-target"
	callFreeze     = "Freeze@freeze-target"
	// The release of a run that is deleted in its step copy.
	callReleaseAborted = "Release(false)@copy"
)

// managedProxyMigration is a proxy Migration on a managed platform that admission
// accepts: a sender on crunchy-pgo, or a receiver on percona-pg with
// postCopy.recreateStanza. Its clusterRef is "<name>-db".
func managedProxyMigration(name, role string) *v1beta1.Migration {
	m := validProxyMigration(name, role)
	p := m.Spec.Proxy
	p.Manual, p.ClusterRef = nil, &v1beta1.ProxyLocalRef{Name: name + "-db"}
	p.Platform = v1beta1.ProxyPlatformCrunchyPGO
	if role == v1beta1.ProxyRoleReceiver {
		p.Platform, p.PostCopy.RecreateStanza = v1beta1.ProxyPlatformPerconaPG, true
	}
	return m
}

// approve changes spec.proxy.approvals of a stored Migration, as a human does.
func approve(ctx context.Context, name string, set func(*v1beta1.ProxyApprovals)) {
	GinkgoHelper()
	m := &v1beta1.Migration{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
	before := m.DeepCopy()
	set(&m.Spec.Proxy.Approvals)
	// A patch: an Update drops stored zero values, and the immutability rules then refuse it.
	Expect(k8sClient.Patch(ctx, m, client.MergeFrom(before))).To(Succeed())
}

// platformStep reads status.proxy.step as the API server has it.
func proxyStep(ctx context.Context, name string) string {
	GinkgoHelper()
	m := &v1beta1.Migration{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
	if m.Status.Proxy == nil {
		return ""
	}
	return m.Status.Proxy.Step
}

// fakePlatform is a platform.Source and a platform.Target. It records every
// call that a real connector answers with a side effect or a wait, with the
// step that the API server has at that time.
type fakePlatform struct {
	name      string // the Migration, set when the reconciler builds the connector
	deps      platform.Deps
	info      platform.Info
	losses    []string
	volumes   v1beta1.ProxyVolumes
	instances []v1beta1.ProxyInstance
	// waits and errs answer the method of that name until the test removes the entry.
	waits map[string]*platform.Wait
	errs  map[string]error
	calls []string
}

func newFakePlatform(kind string) *fakePlatform {
	volumes := func(instance string) v1beta1.ProxyVolumes {
		return v1beta1.ProxyVolumes{
			PGData: v1beta1.ProxyVolume{ClaimName: instance + "-pgdata", Directory: testProxyDataDir},
			PGWAL:  testProxyWAL(instance + "-pgwal"),
		}
	}
	return &fakePlatform{
		info: platform.Info{
			UID: testProxyClusterUID, Kind: kind, PostgresVersion: 17, SystemIdentifier: testProxyOldSystem,
			DataDir: testProxyDataDir, WALDir: testProxyWALDir, WALLink: "/pgwal/" + testProxyWALDir,
		},
		volumes: volumes(testProxyInstance),
		instances: []v1beta1.ProxyInstance{
			{Name: testProxyInstance, Volumes: volumes(testProxyInstance)}, {Name: "db-b", Volumes: volumes("db-b")},
		},
		waits: map[string]*platform.Wait{},
		errs:  map[string]error{},
	}
}

// managedReconciler is a reconciler with proxy mode on and the fake in place of both connectors.
func managedReconciler(f *fakePlatform) *MigrationReconciler {
	r := proxyReconciler(proxyEnabled())
	r.proxySource = func(m *v1beta1.Migration, d platform.Deps) (platform.Source, error) {
		f.name, f.deps = m.Name, d
		return f, nil
	}
	r.proxyTarget = func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error) {
		f.name, f.deps = m.Name, d
		return f, nil
	}
	return r
}

func (f *fakePlatform) record(ctx context.Context, call string) (*platform.Wait, error) {
	method, _, _ := strings.Cut(call, "(")
	f.calls = append(f.calls, call+"@"+proxyStep(ctx, f.name))
	return f.waits[method], f.errs[method]
}

func (f *fakePlatform) Describe(context.Context) (platform.Info, error) {
	return f.info, f.errs["Describe"]
}

func (f *fakePlatform) Check(ctx context.Context) ([]string, *platform.Wait, error) {
	wait, err := f.record(ctx, "Check")
	return f.losses, wait, err
}

func (f *fakePlatform) Volumes(context.Context) (v1beta1.ProxyVolumes, error) {
	return f.volumes, f.errs["Volumes"]
}

func (f *fakePlatform) Instances(context.Context) ([]v1beta1.ProxyInstance, error) {
	return f.instances, f.errs["Instances"]
}

func (f *fakePlatform) Stop(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "Stop")
}

func (f *fakePlatform) Freeze(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "Freeze")
}

func (f *fakePlatform) PrepareStart(ctx context.Context, id string) (*platform.Wait, error) {
	return f.record(ctx, "PrepareStart("+id+")")
}

func (f *fakePlatform) Start(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "Start")
}

func (f *fakePlatform) Healthy(ctx context.Context, id string) (*platform.Wait, error) {
	return f.record(ctx, "Healthy("+id+")")
}

func (f *fakePlatform) UpgradeStanza(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "UpgradeStanza")
}

func (f *fakePlatform) ResetStatus(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "ResetStatus")
}

func (f *fakePlatform) StatusSettled(ctx context.Context) (*platform.Wait, error) {
	return f.record(ctx, "StatusSettled")
}

func (f *fakePlatform) FullBackup(ctx context.Context, name string) (*platform.Wait, error) {
	return f.record(ctx, "FullBackup("+name+")")
}

func (f *fakePlatform) Release(ctx context.Context, completed bool) (*platform.Wait, error) {
	return f.record(ctx, fmt.Sprintf("Release(%t)", completed))
}

// helperPod is a pod of a helper Job, which envtest does not make: it has no Job controller.
func helperPod(m *v1beta1.Migration, role string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: m.Name + "-" + role + "-pod", Labels: proxyLabels(m, role, "")},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: workerContainer, Image: testProxyImage}}},
	}
}

func expectCondition(m *v1beta1.Migration, conditionType string, status metav1.ConditionStatus, reason string) *metav1.Condition {
	GinkgoHelper()
	c := meta.FindStatusCondition(m.Status.Conditions, conditionType)
	Expect(c).NotTo(BeNil(), "condition %s", conditionType)
	Expect([]string{string(c.Status), c.Reason}).To(Equal([]string{string(status), reason}), "condition %s: %s", conditionType, c.Message)
	return c
}

var _ = Describe("Proxy mode on a managed platform", func() {
	ctx := context.Background()
	uid := string(testProxyClusterUID)

	create := func(m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
	}
	// pass runs one reconcile and proves that it made at most one call of a step method.
	pass := func(r *MigrationReconciler, f *fakePlatform, name string) (ctrl.Result, *v1beta1.Migration) {
		GinkgoHelper()
		before := len(f.calls)
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).NotTo(HaveOccurred())
		Expect(len(f.calls)-before).To(BeNumerically("<=", 1), "one pass runs one step: %v", f.calls[before:])
		m := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m)).To(Succeed())
		return res, m
	}
	// until runs passes until the run is in step, and returns the Migration.
	until := func(r *MigrationReconciler, f *fakePlatform, name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 12 {
			_, m := pass(r, f, name)
			if m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("the run did not reach step %s: it is in %q after %v", step, proxyStep(ctx, name), f.calls))
		return nil
	}
	all := func(a *v1beta1.ProxyApprovals) {
		a.Downtime, a.ReplicaLoss, a.StopTarget, a.DataLoss = uid, uid, uid, uid
	}
	sender := func(name string) *v1beta1.Migration {
		m := managedProxyMigration(name, v1beta1.ProxyRoleSender)
		all(&m.Spec.Proxy.Approvals)
		return m
	}
	receiver := func(name string) *v1beta1.Migration {
		m := managedProxyMigration(name, v1beta1.ProxyRoleReceiver)
		all(&m.Spec.Proxy.Approvals)
		return m
	}
	identifierLog := func(name string) *fakeLogs {
		return &fakeLogs{byJob: map[string]string{name + "-proxy-receive": `{"role":"receiver","step":"commit","chunksTotal":8,"chunksDone":8,` +
			`"bytesTotal":80,"bytesDone":80,"systemIdentifier":"` + testProxyIdentifier + `","clusterState":"shut down"}` + "\n"}}
	}
	// toCopy takes a receiver to step copy: both empty Jobs succeeded.
	toCopy := func(r *MigrationReconciler, f *fakePlatform, name string) {
		GinkgoHelper()
		until(r, f, name, proxyStepEmptyTarget)
		pass(r, f, name)
		for _, inst := range f.instances {
			finishJob(ctx, name+"-proxy-empty-"+inst.Name, true)
		}
		until(r, f, name, proxyStepCopy)
	}

	It("runs a sender through its steps in order, one method per pass", func() {
		m := sender("mp-send")
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		r.Logs = &fakeLogs{out: `{"role":"sender","step":"walk","chunksTotal":8,"chunksDone":2,"bytesTotal":80,"bytesDone":20,` +
			`"systemIdentifier":"` + testProxyIdentifier + `","clusterState":"shut down"}` + "\n"}

		res, got := pass(r, f, m.Name)
		Expect(res.RequeueAfter).To(Equal(time.Nanosecond), "the watch drops status writes, so a step asks for the next pass")
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		Expect(got.Finalizers).To(ContainElement(proxyReleaseFinalizer))
		Expect(got.Status.Proxy.SessionID).To(Equal(testProxySession))
		Expect(got.Status.Proxy.Facts).To(Equal(map[string]string{
			platform.FactClusterUID: uid, platform.FactClusterKind: "PostgresCluster",
			platform.FactPostgresVersion: "17", platform.FactClusterSystemIdentifier: testProxyOldSystem,
		}))
		expectCondition(got, v1beta1.ConditionValidated, metav1.ConditionTrue, "SpecValid")
		Expect(f.calls).To(BeEmpty(), "validate has no side effect")
		Expect(f.deps.Cluster).To(Equal(types.NamespacedName{Namespace: testNS, Name: "mp-send-db"}))
		Expect(f.deps.Session).To(Equal(testProxySession))

		got = until(r, f, m.Name, proxyStepStopSource)
		expectCondition(got, conditionApproved, metav1.ConditionTrue, "Approved")
		Expect(got.Status.Proxy.Gates).To(BeEmpty())

		f.info.Claim = testProxySession
		got = until(r, f, m.Name, proxyStepCopy)
		expectCondition(got, conditionSourceStopped, metav1.ConditionTrue, "Stopped")
		Expect(got.Status.Proxy.Claim).To(Equal(testProxySession))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "the step is on the object before the Job of that step exists")

		res, got = pass(r, f, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonCloneRunning)
		_, got = pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy), "the step of the helper does not replace the step of the run")
		Expect(expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonCloneRunning).Message).To(ContainSubstring("in step walk"))
		Expect(got.Status.Proxy.BytesDone).To(BeEquivalentTo(20))
		Expect(got.Status.Proxy.SystemIdentifier).To(Equal(testProxyIdentifier))
		Expect(got.Status.JobName).To(Equal("mp-send-proxy-send"))

		job := fetchJob(ctx, "mp-send-proxy-send")
		args := job.Spec.Template.Spec.Containers[0].Args
		Expect(strings.Join(args, " ")).To(ContainSubstring("--pgdata-volume /volumes/pgdata --pgdata-directory pg17" +
			" --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal --accept-state shut-down"))
		_, claims := proxyPodLayout(job.Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=db-a-pgdata:ro pgwal=db-a-pgwal:ro"))
		_, services := proxyChildren(ctx, m.Name)
		Expect(services).To(HaveLen(1), "a listening sender gets its Service, as for platform manual")

		finishJob(ctx, job.Name, true)
		got = until(r, f, m.Name, proxyStepReleaseSource)
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionTrue, "CloneSucceeded")
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFinalizing))
		Expect(f.calls).To(HaveLen(2), "nothing is released before the send Job succeeded")

		f.info.Claim = ""
		until(r, f, m.Name, proxyStepCompleted)
		res, got = pass(r, f, m.Name)
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(got.Status.CompletedAt).NotTo(BeNil())
		Expect(got.Status.Proxy.Claim).To(BeEmpty())
		expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded")
		Expect(f.calls).To(Equal([]string{callCheck, callStopSource, "Release(true)@release-source"}))

		// Terminal: a later pass calls nothing.
		pass(r, f, m.Name)
		Expect(f.calls).To(HaveLen(3))
	})

	It("runs a receiver through its steps in order, and starts the target only after a verified copy", func() {
		m := receiver("mp-recv")
		m.Spec.Proxy.PostCopy.FullBackup = true
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)

		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveStopTarget))
		Expect(got.Finalizers).To(ContainElement(proxyReleaseFinalizer))
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterSystemIdentifier, testProxyOldSystem))

		got = until(r, f, m.Name, proxyStepEmptyTarget)
		expectCondition(got, conditionTargetStopped, metav1.ConditionTrue, "StoppedAndFrozen")
		expectCondition(got, conditionApproved, metav1.ConditionTrue, "Approved")
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "no Job exists before the step empty-target is on the object")

		_, got = pass(r, f, m.Name)
		expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, reasonEmptying)
		jobs, _ = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(2))
		empty := fetchJob(ctx, "mp-recv-proxy-empty-db-b")
		Expect(metav1.IsControlledBy(empty, got)).To(BeTrue())
		Expect(empty.Labels).To(And(HaveKeyWithValue(labelProxyRole, proxyRoleEmpty), HaveKeyWithValue(labelProxyInstance, "db-b")))
		Expect(empty.Spec.Template.Spec.Containers[0].Args).To(ContainElements(
			"empty", "--expect-wal-link", "/pgwal/pg17_wal", "--expect-identifier", testProxyOldSystem))

		finishJob(ctx, "mp-recv-proxy-empty-db-a", true)
		_, got = pass(r, f, m.Name)
		Expect(expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, reasonEmptying).Message).To(ContainSubstring("mp-recv-proxy-empty-db-b"))
		finishJob(ctx, "mp-recv-proxy-empty-db-b", true)
		got = until(r, f, m.Name, proxyStepCopy)
		expectCondition(got, conditionTargetEmptied, metav1.ConditionTrue, "Emptied")
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCloning))

		pass(r, f, m.Name)
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(5), "two empty Jobs, two writers, the receive Job")
		Expect(services).To(HaveLen(2))
		writer := fetchJob(ctx, "mp-recv-proxy-write-db-a")
		_, claims := proxyPodLayout(writer.Spec.Template.Spec)
		Expect(claims).To(Equal("pgdata=db-a-pgdata:rw pgwal=db-a-pgwal:rw"))

		// The helper pods hold the volumes. The target starts only after they are gone.
		writerPod := helperPod(got, proxyRoleWriter)
		Expect(k8sClient.Create(ctx, writerPod)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, writerPod) })
		for range 3 {
			_, got = pass(r, f, m.Name)
		}
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy))
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}))

		// A receive Job that succeeded without the identifier in its log does not let the run go on.
		finishJob(ctx, "mp-recv-proxy-receive", true)
		res, got := pass(r, f, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy))
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonIdentifierUnknown)
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		jobs, _ = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(5), "a finished receive Job starts no writer again, and nothing is removed yet")

		r.Logs = identifierLog(m.Name)
		got = until(r, f, m.Name, proxyStepRemoveHelpers)
		Expect(got.Status.Proxy.SystemIdentifier).To(Equal(testProxyIdentifier))
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionTrue, "CloneSucceeded")
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFinalizing))

		for range 2 {
			res, got = pass(r, f, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			Expect(expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, reasonRemovingHelpers).Message).To(ContainSubstring(writerPod.Name))
		}
		jobs, services = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1), "the receive Job stays, for its log")
		Expect(jobs[0].Name).To(Equal("mp-recv-proxy-receive"))
		Expect(services).To(BeEmpty())
		Expect(f.calls).To(HaveLen(2), "no Patroni state and no start while a helper pod exists")

		Expect(k8sClient.Delete(ctx, writerPod)).To(Succeed())
		got = until(r, f, m.Name, proxyStepUpgradeStanza)
		expectCondition(got, conditionTargetStarted, metav1.ConditionTrue, "Healthy")
		got = until(r, f, m.Name, proxyStepReleaseTarget)
		expectCondition(got, conditionPostCopyDone, metav1.ConditionTrue, "PostCopyDone")
		until(r, f, m.Name, proxyStepCompleted)
		_, got = pass(r, f, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded")
		Expect(f.calls).To(Equal([]string{
			callStopTarget, callFreeze,
			"PrepareStart(" + testProxyIdentifier + ")@patroni-state", "Start@start-target",
			"Healthy(" + testProxyIdentifier + ")@wait-healthy", "UpgradeStanza@upgrade-stanza",
			"ResetStatus@reset-status", "StatusSettled@wait-status",
			"FullBackup(mp-recv-proxy-full)@full-backup", "Release(true)@release-target",
		}))
	})

	It("skips the full backup without postCopy.fullBackup", func() {
		m := receiver("mp-nofull")
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		r.Logs = identifierLog(m.Name)
		toCopy(r, f, m.Name)
		pass(r, f, m.Name)
		finishJob(ctx, "mp-nofull-proxy-receive", true)
		until(r, f, m.Name, proxyStepCompleted)
		Expect(f.calls).To(ContainElement("StatusSettled@wait-status"))
		Expect(f.calls).NotTo(ContainElement(HavePrefix("FullBackup")))
	})

	It("reports a wait in the condition of the step, asks again, and goes on when the wait ends", func() {
		m := sender("mp-wait")
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.waits["Stop"] = &platform.Wait{Reason: "StoppingSource", Message: "2 pods are left"}
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepStopSource)
		for range 2 {
			res, got := pass(r, f, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepStopSource))
			Expect(expectCondition(got, conditionSourceStopped, metav1.ConditionFalse, "StoppingSource").Message).To(Equal("2 pods are left"))
		}
		delete(f.waits, "Stop")
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy))
		Expect(f.calls).To(Equal([]string{callCheck, callStopSource, callStopSource, callStopSource}))
	})

	It("waits for a check that needs pod exec, and for a check that is not done", func() {
		m := sender("mp-check")
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.errs["Check"] = fmt.Errorf("replicas: %w", platform.ErrNoExec)
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepApproveDowntime)
		res, got := pass(r, f, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, conditionApproved, metav1.ConditionFalse, platform.ReasonExecUnavailable)
		Expect(got.Status.Proxy.Gates).To(BeEmpty(), "no gate opens before the check is done")

		delete(f.errs, "Check")
		f.waits["Check"] = &platform.Wait{Reason: "NoReplica", Message: "no replica streams"}
		res, got = pass(r, f, m.Name)
		Expect(res.RequeueAfter).To(Equal(pollInterval))
		expectCondition(got, conditionApproved, metav1.ConditionFalse, "NoReplica")
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
	})

	It("ends a sender on a refusal before the first side effect", func() {
		m := sender("mp-refuse")
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.errs["Check"] = &platform.Refusal{Reason: platform.ReasonVolumesUnsupported, Err: errors.New("instance db-a has no claim for the volume postgres-wal")}
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepApproveDowntime)
		res, got := pass(r, f, m.Name)
		Expect(res).To(Equal(ctrl.Result{}))
		expectRejected(got, platform.ReasonVolumesUnsupported, true)
		Expect(expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, platform.ReasonVolumesUnsupported).Message).To(ContainSubstring("postgres-wal"))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		pass(r, f, m.Name)
		Expect(f.calls).To(Equal([]string{callCheck}), "a failed Migration does nothing more")
	})

	It("ends a receiver whose volumes the copy cannot take, before the stop", func() {
		m := receiver("mp-novol")
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		f.errs["Instances"] = &platform.Refusal{Reason: platform.ReasonVolumesUnsupported, Err: errors.New("a tablespace")}
		_, got := pass(managedReconciler(f), f, m.Name)
		expectRejected(got, platform.ReasonVolumesUnsupported, true)
		Expect(got.Finalizers).To(BeEmpty(), "a run that took nothing has nothing to release")
		Expect(f.calls).To(BeEmpty())
	})

	It("turns a refusal after the first side effect into a wait", func() {
		m := sender("mp-late")
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepCopy)
		f.errs["Volumes"] = &platform.Refusal{Reason: platform.ReasonInstanceNotFound, Err: errors.New("no StatefulSet db-a")}
		for range 2 {
			res, got := pass(r, f, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, platform.ReasonInstanceNotFound)
			Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepCopy))
		}
		// The same holds for the Describe of a later pass.
		delete(f.errs, "Volumes")
		f.errs["Describe"] = &platform.Refusal{Reason: platform.ReasonPostgresVersionUnsupported, Err: errors.New("version 16")}
		_, got := pass(r, f, m.Name)
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, platform.ReasonPostgresVersionUnsupported)
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
	})

	It("follows a send Job that finished to its end when the connector refuses the volumes then", func() {
		m := sender("mp-done")
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepCopy)
		pass(r, f, m.Name)
		finishJob(ctx, "mp-done-proxy-send", true)
		// The copy is on the target: a mark that somebody removed from the source must not hold the release.
		f.errs["Volumes"] = &platform.Refusal{Reason: platform.ReasonInstanceNotFound, Err: errors.New("no held StatefulSet")}
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepReleaseSource))
		expectCondition(got, v1beta1.ConditionCloneCompleted, metav1.ConditionTrue, "CloneSucceeded")
	})

	It("holds a sender at the downtime gate until the approval equals the UID of the cluster object", func() {
		m := managedProxyMigration("mp-gate", v1beta1.ProxyRoleSender)
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepApproveDowntime)
		drainEvents(r.Recorder.(*events.FakeRecorder))

		const allows = "stopping PostgresCluster default/mp-gate-db (uid " + string(testProxyClusterUID) +
			"): the operator sets spec.shutdown to true and never starts the cluster again"
		for _, value := range []string{"", "not-the-uid"} {
			approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = value })
			for range 2 {
				res, got := pass(r, f, m.Name)
				Expect(res).To(Equal(ctrl.Result{}), "a wait for an approval does not requeue: the spec change wakes the run")
				Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))
				c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DowntimeApprovalRequired")
				Expect(c.Message).To(Equal(`spec.proxy.approvals.downtime must be "` + uid + `": it allows ` + allows))
				Expect(got.Status.Proxy.Gates).To(Equal([]v1beta1.ProxyGate{{Name: "downtime", Allows: allows}}))
			}
		}
		evs := drainEvents(r.Recorder.(*events.FakeRecorder))
		Expect(evs).To(HaveLen(1), "one event per reason, not one per pass")
		Expect(evs[0]).To(And(ContainSubstring("Warning"), ContainSubstring("DowntimeApprovalRequired")))
		Expect(f.calls).To(Equal(slices.Repeat([]string{callCheck}, 4)), "nothing is stopped while the gate is open")

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = uid })
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepStopSource))
		Expect(got.Status.Proxy.Gates).To(BeEmpty())
		expectCondition(got, conditionApproved, metav1.ConditionTrue, "Approved")
	})

	It("opens the replicaLoss gate of a copy from a replica, with what the copy does not hold", func() {
		m := managedProxyMigration("mp-replica", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.losses = []string{"every later commit is missing", "1 unlogged relations are empty on the target: app.public.cache"}
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepApproveDowntime)

		_, got := pass(r, f, m.Name)
		c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DowntimeApprovalRequired")
		Expect(c.Message).To(And(ContainSubstring("spec.proxy.approvals.downtime"), ContainSubstring("scales one replica to zero"),
			ContainSubstring("spec.proxy.approvals.replicaLoss"), ContainSubstring("app.public.cache")))
		Expect(got.Status.Proxy.Gates).To(HaveLen(2))
		Expect(got.Status.Proxy.Gates[1]).To(Equal(v1beta1.ProxyGate{Name: "replicaLoss", Allows: "copying from a replica of PostgresCluster " +
			"default/mp-replica-db (uid " + uid + "): every later commit is missing; 1 unlogged relations are empty on the target: app.public.cache"}))

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.Downtime = uid })
		res, got := pass(r, f, m.Name)
		Expect(res).To(Equal(ctrl.Result{}))
		expectCondition(got, conditionApproved, metav1.ConditionFalse, "ReplicaLossApprovalRequired")
		Expect(got.Status.Proxy.Gates).To(HaveLen(1))
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDowntime))

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.ReplicaLoss = uid })
		until(r, f, m.Name, proxyStepCopy)
		pass(r, f, m.Name)
		Expect(fetchJob(ctx, "mp-replica-proxy-send").Spec.Template.Spec.Containers[0].Args).To(ContainElement(proxyAcceptShutDownInRecovery))
	})

	It("holds a receiver at each of its two gates, and stops nothing and empties nothing before", func() {
		m := managedProxyMigration("mp-rgate", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepApproveStopTarget)

		for _, value := range []string{"", "wrong"} {
			approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.StopTarget, a.DataLoss = value, uid })
			res, got := pass(r, f, m.Name)
			Expect(res).To(Equal(ctrl.Result{}))
			c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "StopTargetApprovalRequired")
			Expect(c.Message).To(And(ContainSubstring(`must be "`+uid+`"`), ContainSubstring("PerconaPGCluster default/mp-rgate-db"),
				ContainSubstring("spec.pause and spec.unmanaged")))
			Expect(got.Status.Proxy.Gates).To(HaveLen(1))
			Expect(got.Status.Proxy.Gates[0].Name).To(Equal("stopTarget"))
		}
		Expect(f.calls).To(BeEmpty())

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.StopTarget, a.DataLoss = uid, "" })
		until(r, f, m.Name, proxyStepApproveDataLoss)
		for _, value := range []string{"", "wrong"} {
			approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.DataLoss = value })
			res, got := pass(r, f, m.Name)
			Expect(res).To(Equal(ctrl.Result{}))
			c := expectCondition(got, conditionApproved, metav1.ConditionFalse, "DataLossApprovalRequired")
			Expect(c.Message).To(And(ContainSubstring("instances db-a, db-b"), ContainSubstring("every file is deleted except")))
			Expect(got.Status.Proxy.Gates[0].Name).To(Equal("dataLoss"))
			expectCondition(got, conditionTargetStopped, metav1.ConditionTrue, "StoppedAndFrozen")
		}
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "no empty Job exists before the dataLoss approval")
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}))

		approve(ctx, m.Name, func(a *v1beta1.ProxyApprovals) { a.DataLoss = uid })
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepEmptyTarget))
		Expect(got.Status.Proxy.Gates).To(BeEmpty())
	})

	It("waits in validate for the cluster object, for its API, for a claim and for its first start", func() {
		m := receiver("mp-val")
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		gr := schema.GroupResource{Group: "pgv2.percona.com", Resource: "perconapgclusters"}
		expectWait := func(reason string) {
			GinkgoHelper()
			res, got := pass(r, f, m.Name)
			Expect(res.RequeueAfter).To(Equal(pollInterval))
			expectRejected(got, reason, false)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepValidate))
			Expect(got.Finalizers).To(BeEmpty())
		}
		f.errs["Describe"] = apierrors.NewNotFound(gr, "mp-val-db")
		expectWait(reasonClusterNotFound)
		f.errs["Describe"] = &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: gr.Group, Kind: "PerconaPGCluster"}}
		expectWait(reasonPlatformNotInstalled)
		delete(f.errs, "Describe")
		f.info.Claim = "move-00"
		expectWait(platform.ReasonClaimedByOtherSession)
		f.info.Claim, f.info.SystemIdentifier = "", ""
		expectWait(reasonClusterNotInitialized)
		f.info.SystemIdentifier = testProxyOldSystem
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveStopTarget))
	})

	It("fails a session that completed on the cluster object already", func() {
		m := sender("mp-again")
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.info.Completed = testProxySession
		_, got := pass(managedReconciler(f), f, m.Name)
		expectRejected(got, reasonSessionAlreadyCompleted, true)
		Expect(got.Finalizers).To(BeEmpty())
		Expect(f.calls).To(BeEmpty())
	})

	It("fails a receiver whose child names are too long, when it knows the instance names", func() {
		m := receiver("mp-long")
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		f.instances[1].Name = strings.Repeat("i", 45)
		_, got := pass(managedReconciler(f), f, m.Name)
		expectRejected(got, reasonInvalidSpec, true)
		Expect(f.calls).To(BeEmpty())
	})

	It("ends a run whose cluster object was replaced, and releases nothing", func() {
		m := sender("mp-replaced")
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepCopy)
		f.info.UID = "another-uid"
		_, got := pass(r, f, m.Name)
		expectRejected(got, reasonClusterReplaced, true)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(f.calls).To(Equal([]string{callCheck, callStopSource}))
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
	})

	It("fails a receiver when an empty Job fails, with the last log line, and leaves the target stopped", func() {
		m := receiver("mp-efail")
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		r.Logs = &fakeLogs{byJob: map[string]string{"mp-efail-proxy-empty-db-a": "empty: the volume holds another database, nothing was deleted\n"}}
		until(r, f, m.Name, proxyStepEmptyTarget)
		pass(r, f, m.Name)
		finishJob(ctx, "mp-efail-proxy-empty-db-a", false)
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		c := expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed)
		Expect(c.Message).To(And(ContainSubstring("mp-efail-proxy-empty-db-a"), ContainSubstring("the volume holds another database")))
		Expect(got.Status.Proxy.LastError).To(ContainSubstring("nothing was deleted"))
		pass(r, f, m.Name)
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}), "nothing is released or started")
	})

	It("fails a sender when the send Job fails, and releases nothing", func() {
		m := sender("mp-sfail")
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		r.Logs = &fakeLogs{out: "send: refused cluster state \"in production\"\n"}
		until(r, f, m.Name, proxyStepCopy)
		pass(r, f, m.Name)
		finishJob(ctx, "mp-sfail-proxy-send", false)
		_, got := pass(r, f, m.Name)
		c := expectCondition(got, v1beta1.ConditionFailed, metav1.ConditionTrue, reasonProxyJobFailed)
		Expect(c.Message).To(ContainSubstring("refused cluster state"))
		Expect(got.Finalizers).To(ContainElement(proxyReleaseFinalizer))
		Expect(f.calls).To(Equal([]string{callCheck, callStopSource}))
	})

	It("reports what the primary wrote after the replica stopped", func() {
		m := sender("mp-xids")
		m.Spec.Proxy.SourceInstance = v1beta1.ProxySourceReplica
		create(m)
		f := newFakePlatform("PostgresCluster")
		f.losses = []string{"every later commit is missing"}
		r := managedReconciler(f)
		until(r, f, m.Name, proxyStepCopy)
		pass(r, f, m.Name)
		finishJob(ctx, "mp-xids-proxy-send", true)
		until(r, f, m.Name, proxyStepReleaseSource)
		drainEvents(r.Recorder.(*events.FakeRecorder))
		// A connector writes its facts into the map of the pass.
		r.proxySource = func(_ *v1beta1.Migration, d platform.Deps) (platform.Source, error) {
			d.Facts[platform.FactPrimaryXidsAfterStop] = "3"
			return f, nil
		}
		_, got := pass(r, f, m.Name)
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPrimaryXidsAfterStop, "3"))
		Expect(drainEvents(r.Recorder.(*events.FakeRecorder))).To(ContainElement(And(ContainSubstring("Warning"), ContainSubstring("SourceWroteAfterStop"))))
		_, got = pass(r, f, m.Name)
		Expect(expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded").Message).To(ContainSubstring("used 3 transaction ids"))
	})

	Describe("deletion", func() {
		reconcileOnce := func(r *MigrationReconciler, name string) ctrl.Result {
			GinkgoHelper()
			res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		gone := func(name string) bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, &v1beta1.Migration{}))
		}

		It("removes the helpers, waits for their pods, releases the cluster, then lets the Migration go", func() {
			m := sender("mp-del")
			create(m)
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			until(r, f, m.Name, proxyStepCopy)
			_, got := pass(r, f, m.Name)
			pod := helperPod(got, v1beta1.ProxyRoleSender)
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, pod) })

			Expect(k8sClient.Delete(ctx, got)).To(Succeed())
			Expect(reconcileOnce(r, m.Name).RequeueAfter).To(Equal(pollInterval))
			jobs, services := proxyChildren(ctx, m.Name)
			Expect(jobs).To(BeEmpty())
			Expect(services).To(BeEmpty())
			Expect(gone(m.Name)).To(BeFalse(), "a helper pod still holds the volumes of the source")
			Expect(f.calls).To(Equal([]string{callCheck, callStopSource}))

			Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			f.waits["Release"] = &platform.Wait{Reason: "Releasing", Message: "not yet"}
			Expect(reconcileOnce(r, m.Name).RequeueAfter).To(Equal(pollInterval))
			Expect(gone(m.Name)).To(BeFalse())
			delete(f.waits, "Release")
			Expect(reconcileOnce(r, m.Name)).To(Equal(ctrl.Result{}))
			Expect(gone(m.Name)).To(BeTrue())
			Expect(f.calls[2:]).To(Equal([]string{callReleaseAborted, callReleaseAborted}), "an aborted run is not completed")
		})

		It("counts a cluster object that is gone as released", func() {
			m := receiver("mp-delgone")
			create(m)
			f := newFakePlatform("PerconaPGCluster")
			r := managedReconciler(f)
			_, got := pass(r, f, m.Name)
			Expect(k8sClient.Delete(ctx, got)).To(Succeed())
			f.errs["Release"] = errors.New("the API server is busy")
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)})
			Expect(err).To(MatchError("the API server is busy"))
			Expect(gone(m.Name)).To(BeFalse())
			f.errs["Release"] = apierrors.NewNotFound(schema.GroupResource{Resource: "perconapgclusters"}, "mp-delgone-db")
			reconcileOnce(r, m.Name)
			Expect(gone(m.Name)).To(BeTrue())
		})

		It("releases nothing while a sibling of the session goes on with the cluster", func() {
			failed, sibling, other, elsewhere := sender("mp-sib-a"), sender("mp-sib-b"), sender("mp-sib-c"), sender("mp-sib-d")
			sibling.Spec.Proxy.ClusterRef.Name, other.Spec.Proxy.ClusterRef.Name = "mp-sib-a-db", "mp-sib-a-db"
			other.Spec.Proxy.Session.ID = "move-02"
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			create(failed)
			until(r, f, failed.Name, proxyStepCopy)
			// Another session and another cluster object are no siblings.
			create(other)
			create(elsewhere)
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(failed), failed)).To(Succeed())
			name, err := r.proxySibling(ctx, failed)
			Expect(err).NotTo(HaveOccurred())
			Expect(name).To(BeEmpty())

			create(sibling)
			Expect(k8sClient.Delete(ctx, failed)).To(Succeed())
			reconcileOnce(r, failed.Name)
			Expect(gone(failed.Name)).To(BeTrue())
			Expect(f.calls).To(Equal([]string{callCheck, callStopSource}), "the sibling owns the stop and the claim now")
		})

		It("releases a completed run as completed", func() {
			m := sender("mp-deldone")
			create(m)
			f := newFakePlatform("PostgresCluster")
			r := managedReconciler(f)
			until(r, f, m.Name, proxyStepCopy)
			pass(r, f, m.Name)
			finishJob(ctx, "mp-deldone-proxy-send", true)
			until(r, f, m.Name, proxyStepCompleted)
			_, got := pass(r, f, m.Name)
			Expect(k8sClient.Delete(ctx, got)).To(Succeed())
			reconcileOnce(r, m.Name)
			Expect(gone(m.Name)).To(BeTrue())
			Expect(f.calls[len(f.calls)-1]).To(Equal("Release(true)@completed"))
		})
	})

	It("leaves platform manual on its own path: no finalizer, no connector, no step of the frame", func() {
		m := validProxyMigration("mp-manual", v1beta1.ProxyRoleSender)
		create(m)
		f := newFakePlatform("PostgresCluster")
		r := managedReconciler(f)
		r.proxySource = func(*v1beta1.Migration, platform.Deps) (platform.Source, error) {
			return nil, errors.New("platform manual built a connector")
		}
		_, got := pass(r, f, m.Name)
		Expect(got.Finalizers).To(BeEmpty())
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		Expect(got.Status.Proxy.Step).To(BeEmpty())
		Expect(got.Status.Proxy.Facts).To(BeEmpty())
		Expect(fetchJob(ctx, "mp-manual-proxy-send").Spec.Template.Spec.Containers[0].Args).NotTo(ContainElement("--accept-state"))
	})
})

func TestManagedProxy(t *testing.T) {
	for name, want := range map[string]bool{
		v1beta1.ProxyPlatformCrunchyPGO: true, v1beta1.ProxyPlatformPerconaPG: true, v1beta1.ProxyPlatformManual: false, "": false,
	} {
		if got := managedProxy(&v1beta1.ProxySpec{Platform: name}); got != want {
			t.Errorf("managedProxy(%q) = %v, want %v", name, got, want)
		}
	}
}

// The step tables are the contract with the connectors: the names are in status.proxy.step and in the docs.
func TestProxyStepTables(t *testing.T) {
	names := func(steps []platformStep) string {
		out := make([]string, 0, len(steps))
		for i, s := range steps {
			out = append(out, s.name)
			if last := i == len(steps)-1; (s.run == nil) != last || (s.condition == "") != last {
				t.Errorf("step %s: only the last step has no method and no condition", s.name)
			}
		}
		return strings.Join(out, " ")
	}
	if got := names(proxySenderSteps); got != "validate approve-downtime stop-source copy release-source completed" {
		t.Errorf("sender steps = %s", got)
	}
	if got := names(proxyReceiverSteps); got != "validate approve-stop-target stop-target freeze-target approve-data-loss empty-target copy"+
		" remove-helpers patroni-state start-target wait-healthy upgrade-stanza reset-status wait-status full-backup release-target completed" {
		t.Errorf("receiver steps = %s", got)
	}
	// A Refusal ends a run only where nothing was stopped, emptied or patched yet.
	for _, s := range slices.Concat(proxySenderSteps, proxyReceiverSteps) {
		if want := s.name == proxyStepValidate || s.name == proxyStepApproveDowntime; s.refusalEnds != want {
			t.Errorf("step %s: refusalEnds = %v, want %v", s.name, s.refusalEnds, want)
		}
	}
}

func TestProxySourceLayout(t *testing.T) {
	volumes := v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: "db-a-pgdata", Directory: testProxyDataDir}, PGWAL: testProxyWAL("db-a-pgwal"),
	}
	for instance, accept := range map[string]string{
		"": proxyAcceptShutDown, v1beta1.ProxySourcePrimary: proxyAcceptShutDown, v1beta1.ProxySourceReplica: proxyAcceptShutDownInRecovery,
	} {
		m := managedProxyMigration("m", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.SourceInstance = instance
		layout := proxySourceLayout(m.Spec.Proxy, volumes)
		if layout.AcceptState != accept || *layout.Volumes != volumes || layout.WALFiles != "" || layout.Instances != nil {
			t.Errorf("sourceInstance %q: layout = %+v, want accept state %s", instance, layout, accept)
		}
		// The track that owns the list fills it later, so the test reads it and holds no fixed pattern.
		if !slices.Equal(layout.Exclude, platform.CopyExclude()) {
			t.Errorf("sourceInstance %q: exclude = %q, want platform.CopyExclude()", instance, layout.Exclude)
		}
		args := "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
			" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
			" --accept-state " + accept
		for _, pattern := range platform.CopyExclude() {
			args += " --exclude " + pattern
		}
		expectProxyPod(t, buildProxyMainJob(m, testProxyImage, layout), args+" --retry-for 24h",
			"keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgwal=/volumes/pgwal:ro", "pgdata=db-a-pgdata:ro pgwal=db-a-pgwal:ro")
	}
}

func TestBuildProxyEmptyJob(t *testing.T) {
	m := managedProxyMigration("m", v1beta1.ProxyRoleReceiver)
	inst := v1beta1.ProxyInstance{Name: testProxyInstance, Volumes: v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: "db-a-pgdata", Directory: testProxyDataDir}, PGWAL: testProxyWAL("db-a-pgwal"),
	}}
	job := buildProxyEmptyJob(m, testProxyImage, inst, "/pgwal/pg17_wal", testProxyOldSystem)

	args := "proxy empty --session move-01" +
		" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
		" --expect-wal-link /pgwal/pg17_wal --expect-identifier " + testProxyOldSystem
	// As in TestProxySourceLayout: the lists belong to another track.
	for _, glob := range platform.KeepList() {
		args += " --keep " + glob
	}
	for _, entry := range platform.ClearList() {
		args += " --clear " + entry
	}
	expectProxyPod(t, job, args, "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw pgwal=/volumes/pgwal:rw",
		"pgdata=db-a-pgdata:rw pgwal=db-a-pgwal:rw")
	if job.Name != "m-proxy-empty-db-a" || job.Labels[labelProxyRole] != proxyRoleEmpty || job.Labels[labelProxyInstance] != "db-a" {
		t.Errorf("name %q and labels %v", job.Name, job.Labels)
	}
	pod := job.Spec.Template.Spec
	if uid := pod.SecurityContext.FSGroup; uid == nil || *uid != 26 || *pod.SecurityContext.RunAsUser != 26 {
		t.Errorf("the pod of an empty Job is the pod of a writer: security context %+v", pod.SecurityContext)
	}
	if *job.Spec.BackoffLimit != 0 {
		t.Error("a failed empty Job must not run again without a human")
	}
}
