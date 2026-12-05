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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	proxycli "github.com/ydixken/pgcopydb-operator/internal/proxy/cli"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/empty"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// crunchyPerconaTarget is the Percona connector with its real steps around the
// copy (the Patroni state, the stanza, the status reset, the full backup) and
// the fake for the steps that stop and start the cluster.
type crunchyPerconaTarget struct {
	platform.Target
	fake *fakePlatform
}

func (t crunchyPerconaTarget) Stop(ctx context.Context) (*platform.Wait, error) {
	return t.fake.Stop(ctx)
}

func (t crunchyPerconaTarget) Freeze(ctx context.Context) (*platform.Wait, error) {
	return t.fake.Freeze(ctx)
}

func (t crunchyPerconaTarget) Instances(ctx context.Context) ([]v1beta1.ProxyInstance, error) {
	return t.fake.Instances(ctx)
}

func (t crunchyPerconaTarget) Start(ctx context.Context) (*platform.Wait, error) {
	return t.fake.Start(ctx)
}

func (t crunchyPerconaTarget) Healthy(ctx context.Context, id string) (*platform.Wait, error) {
	return t.fake.Healthy(ctx, id)
}

func (t crunchyPerconaTarget) Release(ctx context.Context, completed bool) (*platform.Wait, error) {
	return t.fake.Release(ctx, completed)
}

// crunchyPerconaReconciler is a manager that starts: it knows nothing but what the API server has.
func crunchyPerconaReconciler(f *fakePlatform, exec platform.Execer, logs *fakeLogs) *MigrationReconciler {
	r := proxyReconciler(proxyEnabled())
	r.PodExec = exec
	if logs != nil {
		r.Logs = logs
	}
	r.proxyTarget = func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error) {
		f.name, f.deps = m.Name, d
		target, err := platform.NewTarget(m.Spec.Proxy.Platform, d)
		return crunchyPerconaTarget{Target: target, fake: f}, err
	}
	return r
}

const (
	crunchyPerconaRepoContainer = "pgbackrest"
	crunchyPerconaCallStart     = "Start@start-target"
)

// The kinds of the objects that the specs read back.
var (
	crunchyPerconaUpstream  = unstructuredOf("upstream.pgv2.percona.com/v1beta1", "PostgresCluster")
	crunchyPerconaBackup    = unstructuredOf("pgv2.percona.com/v2", "PerconaPGBackup")
	crunchyPerconaEndpoints = unstructuredOf("v1", "Endpoints")
)

func unstructuredOf(apiVersion, kind string) func() *unstructured.Unstructured {
	return func() *unstructured.Unstructured {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion(apiVersion)
		obj.SetKind(kind)
		return obj
	}
}

var _ = Describe("A Percona target that gets the data of a Crunchy source", func() {
	ctx := context.Background()

	get := func(kind func() *unstructured.Unstructured, name string) *unstructured.Unstructured {
		GinkgoHelper()
		obj := kind()
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: name}, obj)).To(Succeed())
		return obj
	}
	setStatus := func(obj *unstructured.Unstructured, value any, fields ...string) {
		GinkgoHelper()
		Expect(unstructured.SetNestedField(obj.Object, value, append([]string{"status"}, fields...)...)).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, obj)).To(Succeed())
	}
	// target makes the Percona cluster of a receiver as the stop and the freeze
	// leave it, with its Patroni state and its repository host, and returns its UID.
	target := func(name, identifier string) string {
		GinkgoHelper()
		cluster := platformtest.PerconaCluster(testNS, name+"-db")
		for _, field := range []string{"pause", "unmanaged"} {
			Expect(unstructured.SetNestedField(cluster.Object, true, "spec", field)).To(Succeed())
		}
		Expect(platformtest.Apply(ctx, k8sClient, cluster)).To(Succeed())
		upstream := platformtest.PerconaUpstream(cluster)
		var status map[string]any
		Expect(json.Unmarshal(fmt.Appendf(nil,
			`{"patroni":{"systemIdentifier":%q},"usersRevision":"69ffc6dfc5","databaseInitSQL":"target-init","databaseRevision":"6d5f5c5c9f"}`,
			identifier), &status)).To(Succeed())
		upstream.Object["status"] = status
		repoHost := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: name + "-db-repo-host-0", Labels: map[string]string{
				"postgres-operator.crunchydata.com/cluster": name + "-db", "postgres-operator.crunchydata.com/pgbackrest-dedicated": "",
			}},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: crunchyPerconaRepoContainer, Image: testProxyImage}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		endpoints := platformtest.PatroniEndpoints(testNS, name+"-db", identifier)
		objs := []client.Object{upstream, repoHost, endpoints[0], endpoints[1]}
		Expect(platformtest.Apply(ctx, k8sClient, objs...)).To(Succeed())
		backup := crunchyPerconaBackup()
		backup.SetNamespace(testNS)
		backup.SetName(name + "-proxy-full")
		DeferCleanup(func() {
			for _, obj := range append(objs, cluster, backup) {
				_ = k8sClient.Delete(ctx, obj, client.GracePeriodSeconds(0))
			}
		})
		return string(cluster.GetUID())
	}
	receiver := func(name, uid string) *v1beta1.Migration {
		GinkgoHelper()
		m := managedProxyMigration(name, v1beta1.ProxyRoleReceiver)
		m.Spec.Proxy.PostCopy.FullBackup = true
		m.Spec.Proxy.Approvals = v1beta1.ProxyApprovals{StopTarget: uid, DataLoss: uid}
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
		return m
	}
	until := func(r *MigrationReconciler, name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 12 {
			if m := reconcileAndGet(ctx, r, name); m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("the run did not reach step %s: it is in %q", step, proxyStep(ctx, name)))
		return nil
	}
	receiveLog := func(name string) *fakeLogs {
		return &fakeLogs{byJob: map[string]string{name + "-proxy-receive": `{"role":"receiver","step":"commit","chunksTotal":8,"chunksDone":8,` +
			`"bytesTotal":80,"bytesDone":80,"systemIdentifier":"` + testProxyIdentifier + `","clusterState":"shut down in recovery"}` + "\n"}}
	}
	// copied takes a receiver from its start to the step after the copy.
	copied := func(r *MigrationReconciler, f *fakePlatform, name string) *v1beta1.Migration {
		GinkgoHelper()
		until(r, name, proxyStepEmptyTarget)
		reconcileAndGet(ctx, r, name)
		for _, inst := range f.instances {
			finishJob(ctx, name+"-proxy-empty-"+inst.Name, true)
		}
		until(r, name, proxyStepCopy)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-proxy-receive", true)
		return until(r, name, proxyStepPatroniState)
	}
	annotations := func(name string) (map[string]string, string) {
		GinkgoHelper()
		obj := get(crunchyPerconaEndpoints, name)
		return obj.GetAnnotations(), obj.GetResourceVersion()
	}

	It("empties once, sets the Patroni state and runs the steps after the copy, also when the manager starts again", func() {
		const name = "cp-recv"
		uid := target(name, testProxyOldSystem)
		receiver(name, uid)
		approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.DataLoss = "5b0c6a2e-7f0d-4c8e-9a3b-00000000ffff" })
		f, exec, logs := newFakePlatform("PerconaPGCluster"), &platformtest.Exec{}, receiveLog(name)
		r := crunchyPerconaReconciler(f, exec, logs)

		// The approval of another object, or of an older object with this name, permits nothing.
		until(r, name, proxyStepApproveDataLoss)
		for range 2 {
			got := reconcileAndGet(ctx, r, name)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepApproveDataLoss))
			Expect(expectCondition(got, conditionApproved, metav1.ConditionFalse, "DataLossApprovalRequired").Message).To(And(
				ContainSubstring(fmt.Sprintf("spec.proxy.approvals.dataLoss must be %q", uid)),
				ContainSubstring("emptying the data and WAL volumes of PerconaPGCluster "+testNS+"/cp-recv-db"), ContainSubstring("instances db-a, db-b")))
		}
		jobs, _ := proxyChildren(ctx, name)
		Expect(jobs).To(BeEmpty(), "nothing is emptied before the approval")

		approve(ctx, name, func(a *v1beta1.ProxyApprovals) { a.DataLoss = uid })
		got := until(r, name, proxyStepEmptyTarget)
		// The identifier that the cluster object reported before the copy is what the volumes must hold.
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterSystemIdentifier, testProxyOldSystem))
		got = reconcileAndGet(ctx, r, name)
		expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, reasonEmptying)
		Expect(fetchJob(ctx, name+"-proxy-empty-db-a").Spec.Template.Spec.Containers[0].Args).To(Equal(strings.Fields(
			"proxy empty --session move-01 --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal" +
				" --pgwal-directory pg17_wal --expect-wal-link /pgwal/pg17_wal --expect-identifier " + testProxyOldSystem +
				" --keep postgresql*.conf* --keep pg_hba* --keep pg_ident* --keep patroni.dynamic.json --keep postmaster.opts" +
				" --keep standby.signal --keep log --keep current_logfiles --clear pgdata:latest_commit_timestamp.txt")))

		// The manager starts again while the volumes are emptied: it makes no second Job for an instance.
		jobs, _ = proxyChildren(ctx, name)
		Expect(jobs).To(HaveLen(2))
		uids := []types.UID{jobs[0].UID, jobs[1].UID}
		finishJob(ctx, name+"-proxy-empty-db-a", true)
		r = crunchyPerconaReconciler(f, exec, logs)
		got = reconcileAndGet(ctx, r, name)
		Expect(expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, reasonEmptying).Message).To(ContainSubstring(name + "-proxy-empty-db-b"))
		jobs, _ = proxyChildren(ctx, name)
		Expect([]types.UID{jobs[0].UID, jobs[1].UID}).To(ConsistOf(uids))
		finishJob(ctx, name+"-proxy-empty-db-b", true)

		until(r, name, proxyStepCopy)
		reconcileAndGet(ctx, r, name)
		finishJob(ctx, name+"-proxy-receive", true)
		got = until(r, name, proxyStepPatroniState)
		Expect(got.Status.Proxy.SystemIdentifier).To(Equal(testProxyIdentifier))
		config, _ := annotations("cp-recv-db-ha-config")
		Expect(config).To(HaveKeyWithValue("initialize", testProxyOldSystem), "the Patroni state stays as it was until the helpers are gone")

		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepStartTarget))
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPreviousSystemIdentifier, testProxyOldSystem))
		config, configVersion := annotations("cp-recv-db-ha-config")
		Expect(config).To(Equal(map[string]string{"initialize": testProxyIdentifier, "config": `{"loop_wait":10,"ttl":30}`}))
		leader, leaderVersion := annotations("cp-recv-db-ha")
		Expect(leader).NotTo(HaveKey("optime"))
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}), "the Patroni state is written before the start")

		// The manager starts again between the Patroni step and the start: it starts the target and writes no key again.
		r = crunchyPerconaReconciler(f, exec, logs)
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepWaitHealthy))
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze, crunchyPerconaCallStart}))
		_, version := annotations("cp-recv-db-ha-config")
		Expect(version).To(Equal(configVersion))
		_, version = annotations("cp-recv-db-ha")
		Expect(version).To(Equal(leaderVersion))

		// The stanza: a check that fails keeps the run in its step, with the output of pgbackrest.
		got = until(r, name, proxyStepUpgradeStanza)
		expectCondition(got, conditionTargetStarted, metav1.ConditionTrue, "Healthy")
		exec.Answer = func(_, _ string, argv []string) ([]byte, error) {
			if argv[len(argv)-1] == "check" {
				return nil, errors.New("exit code 28 (stderr: ERROR: [028]: backup and archive info files exist but do not match the database)")
			}
			return nil, nil
		}
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepUpgradeStanza))
		Expect(expectCondition(got, conditionPostCopyDone, metav1.ConditionFalse, "UpgradingStanza").Message).To(ContainSubstring("[028]"))
		exec.Answer = func(string, string, []string) ([]byte, error) { return nil, nil }
		exec.Calls = nil
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepResetStatus))
		Expect(exec.Calls).To(Equal([]platformtest.Call{
			{Pod: "cp-recv-db-repo-host-0", Container: crunchyPerconaRepoContainer, Argv: strings.Fields("pgbackrest --stanza=db stanza-upgrade")},
			{Pod: "cp-recv-db-repo-host-0", Container: crunchyPerconaRepoContainer, Argv: strings.Fields("pgbackrest --stanza=db check")},
		}))

		// The reset: the Percona operator applies roles, passwords and init SQL again, and the run waits for that.
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepWaitStatus))
		status, _, _ := unstructured.NestedMap(get(crunchyPerconaUpstream, "cp-recv-db").Object, "status")
		Expect(status).To(And(Not(HaveKey("usersRevision")), Not(HaveKey("databaseInitSQL")), HaveKeyWithValue("databaseRevision", "6d5f5c5c9f")))
		for range 2 {
			got = reconcileAndGet(ctx, r, name)
			Expect(expectCondition(got, conditionPostCopyDone, metav1.ConditionFalse, "WaitingForStatus").Message).To(
				ContainSubstring("status.usersRevision"))
		}
		status, _, _ = unstructured.NestedMap(get(crunchyPerconaUpstream, "cp-recv-db").Object, "status")
		Expect(status).To(HaveKey("databaseRevision"), "a waiting pass does not reset the status again")
		setStatus(get(crunchyPerconaUpstream, "cp-recv-db"), "54b889bcc4", "usersRevision")
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepFullBackup))

		// The full backup: a failed one is a wait, and a human who deletes it gets a new one.
		got = reconcileAndGet(ctx, r, name)
		expectCondition(got, conditionPostCopyDone, metav1.ConditionFalse, platform.ReasonBackupRunning)
		backup := get(crunchyPerconaBackup, "cp-recv-proxy-full")
		Expect(backup.Object["spec"]).To(Equal(map[string]any{"pgCluster": "cp-recv-db", "repoName": "repo1", "options": []any{"--type=full"}}))
		setStatus(backup, "Failed", "state")
		got = reconcileAndGet(ctx, r, name)
		expectCondition(got, conditionPostCopyDone, metav1.ConditionFalse, "FullBackupFailed")
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse(), "the target runs: the run waits for a human")
		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
		reconcileAndGet(ctx, r, name)
		setStatus(get(crunchyPerconaBackup, "cp-recv-proxy-full"), "Succeeded", "state")

		until(r, name, proxyStepCompleted)
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		expectCondition(got, conditionPostCopyDone, metav1.ConditionTrue, "PostCopyDone")
		expectCondition(got, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded")
		Expect(f.calls).To(Equal([]string{
			callStopTarget, callFreeze, crunchyPerconaCallStart, "Healthy(" + testProxyIdentifier + ")@wait-healthy", "Release(true)@release-target",
		}))
		Expect(get(crunchyPerconaBackup, "cp-recv-proxy-full").GetOwnerReferences()).To(BeEmpty(), "the backup stays when the Migration goes")
	})

	It("does not start a target that had the system identifier of the source before the copy", func() {
		const name = "cp-same"
		uid := target(name, testProxyIdentifier)
		receiver(name, uid)
		f := newFakePlatform("PerconaPGCluster")
		r := crunchyPerconaReconciler(f, &platformtest.Exec{}, receiveLog(name))

		got := copied(r, f, name)
		// The owner can see the case before the downtime: both Migrations publish the same identifier.
		Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterSystemIdentifier, got.Status.Proxy.SystemIdentifier))
		_, version := annotations("cp-same-db-ha")
		for range 3 {
			got = reconcileAndGet(ctx, r, name)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepPatroniState))
			Expect(expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "SameSystemIdentifier").Message).To(
				ContainSubstring("does not start this target"))
		}
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionFailed)).To(BeFalse())
		Expect(f.calls).To(Equal([]string{callStopTarget, callFreeze}), "the target is never started")
		leader, after := annotations("cp-same-db-ha")
		Expect(after).To(Equal(version))
		Expect(leader).To(HaveKey("optime"))
	})

	It("does not start a target while a member still holds the leader key", func() {
		const name = "cp-lead"
		uid := target(name, testProxyOldSystem)
		receiver(name, uid)
		f := newFakePlatform("PerconaPGCluster")
		r := crunchyPerconaReconciler(f, &platformtest.Exec{}, receiveLog(name))
		leader := get(crunchyPerconaEndpoints, "cp-lead-db-ha")
		leader.SetAnnotations(map[string]string{"leader": "db-a-0", "optime": "100663296"})
		Expect(k8sClient.Update(ctx, leader)).To(Succeed())

		copied(r, f, name)
		got := reconcileAndGet(ctx, r, name)
		expectCondition(got, conditionTargetStarted, metav1.ConditionFalse, "TargetNotStopped")
		config, _ := annotations("cp-lead-db-ha-config")
		Expect(config).To(HaveKeyWithValue("initialize", testProxyOldSystem), "a wait writes no part of the state")

		// A human removed the key of the killed pod: the run goes on.
		leader = get(crunchyPerconaEndpoints, "cp-lead-db-ha")
		leader.SetAnnotations(map[string]string{"optime": "100663296"})
		Expect(k8sClient.Update(ctx, leader)).To(Succeed())
		got = reconcileAndGet(ctx, r, name)
		Expect(got.Status.Proxy.Step).To(Equal(proxyStepStartTarget))
		config, _ = annotations("cp-lead-db-ha-config")
		Expect(config).To(HaveKeyWithValue("initialize", testProxyIdentifier))
	})
})

// The Job of the emptying step gets its arguments from the lists of the
// platform package. This test gives them to the command, on volumes as a Percona instance has them.
func TestProxyEmptyJobEmptiesAnInstance(t *testing.T) {
	const identifier = "7715852962749762290" // of pg18-shutdown.control
	data, wal := t.TempDir(), t.TempDir()
	control, err := os.ReadFile(filepath.Join("..", "proxy", "pgcontrol", "testdata", "pg18-shutdown.control"))
	if err != nil {
		t.Fatal(err)
	}
	kept := []string{"postgresql.conf", "postgresql.base.conf", "pg_hba.conf", "pg_ident.conf", "patroni.dynamic.json", "log/postgresql-Sat.log"}
	gone := []string{"PG_VERSION", "base/1/1259", "global/pg_control", "backup_label.old"}
	for _, name := range slices.Concat(kept, gone) {
		p := filepath.Join(data, testProxyDataDir, filepath.FromSlash(name))
		content := []byte(name)
		if strings.HasSuffix(name, "pg_control") {
			content = control
		}
		if err := errors.Join(os.MkdirAll(filepath.Dir(p), 0o700), os.WriteFile(p, content, 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	segment := filepath.Join(wal, testProxyWALDir, "000000070000000000000028")
	if err := errors.Join(
		os.MkdirAll(filepath.Dir(segment), 0o700), os.WriteFile(segment, []byte("wal"), 0o600),
		os.WriteFile(filepath.Join(data, "latest_commit_timestamp.txt"), []byte("old"), 0o600),
		os.Symlink("/pgwal/"+testProxyWALDir, filepath.Join(data, testProxyDataDir, "pg_wal")),
	); err != nil {
		t.Fatal(err)
	}

	m := managedProxyMigration("empty", v1beta1.ProxyRoleReceiver)
	inst := v1beta1.ProxyInstance{Name: testProxyInstance, Volumes: v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: testProxyInstance + "-pgdata", Directory: testProxyDataDir},
		PGWAL:  testProxyWAL(testProxyInstance + "-pgwal"),
	}}
	job := buildProxyEmptyJob(m, testProxyImage, inst, "/pgwal/"+testProxyWALDir, identifier)
	c := job.Spec.Template.Spec.Containers[0]
	if len(c.Args) == 0 || c.Args[0] != proxyName {
		t.Fatalf("the arguments %q do not start with %s", c.Args, proxyName)
	}
	// The pod mounts the two claims at these paths.
	args := slices.Clone(c.Args[1:])
	for i, arg := range args {
		switch arg {
		case "/volumes/pgdata":
			args[i] = data
		case "/volumes/pgwal":
			args[i] = wal
		}
	}
	for _, want := range []string{"emptied", "skipped"} {
		var stdout, stderr bytes.Buffer
		if code := proxycli.Main(args, &stdout, &stderr); code != 0 || stdout.String() != `{"role":"empty","step":"`+want+`"}`+"\n" {
			t.Fatalf("arguments %q: exit code %d, stdout %q, stderr %q, want the step %s", args, code, &stdout, &stderr, want)
		}
	}
	exists := func(name string) bool {
		_, err := os.Lstat(name)
		return err == nil
	}
	for _, name := range kept {
		if !exists(filepath.Join(data, testProxyDataDir, filepath.FromSlash(name))) {
			t.Errorf("the target lost %s", name)
		}
	}
	for _, name := range gone {
		if exists(filepath.Join(data, testProxyDataDir, filepath.FromSlash(name))) {
			t.Errorf("%s of the old database is still there", name)
		}
	}
	if exists(segment) || exists(filepath.Join(data, "latest_commit_timestamp.txt")) ||
		!exists(filepath.Join(data, testProxyDataDir, "pg_wal")) || !exists(filepath.Join(data, empty.Marker)) {
		t.Error("the WAL directory, the cleared file, the pg_wal link or the marker is not as the emptying step leaves it")
	}
}
