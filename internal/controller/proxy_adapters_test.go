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
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// adaptersStatus is the status of an object that the test reads without its Go type.
const adaptersStatus = "status"

// adaptersSide is one Migration of a copy with the manager of its side. The
// manager has the connector of the platform, and no fake in its place.
type adaptersSide struct {
	r     *MigrationReconciler
	name  string
	steps []string // every value that a pass left in status.proxy.step, in sequence
}

func (s *adaptersSide) pass(ctx context.Context) *v1beta1.Migration {
	GinkgoHelper()
	m := reconcileAndGet(ctx, s.r, s.name)
	Expect(m.Status.Proxy).NotTo(BeNil())
	if step := m.Status.Proxy.Step; len(s.steps) == 0 || s.steps[len(s.steps)-1] != step {
		s.steps = append(s.steps, step)
	}
	return m
}

func (s *adaptersSide) until(ctx context.Context, step string) *v1beta1.Migration {
	GinkgoHelper()
	for range 12 {
		if m := s.pass(ctx); m.Status.Proxy.Step == step {
			return m
		}
	}
	Fail(fmt.Sprintf("%s did not reach step %s: it is in %q", s.name, step, proxyStep(ctx, s.name)))
	return nil
}

// adaptersJobs is the client of a manager under test. It records every Job that the manager creates.
type adaptersJobs struct {
	client.Client
	created []string
}

func (c *adaptersJobs) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok {
		c.created = append(c.created, job.Name)
	}
	return c.Client.Create(ctx, obj, opts...)
}

// adaptersAfter returns the steps that follow validate. One pass moves a run
// by one step at most, so a run that left each of them in its status took every step.
func adaptersAfter(steps []platformStep) []string {
	names := make([]string, 0, len(steps))
	for _, step := range steps[1:] {
		names = append(names, step.name)
	}
	return names
}

// The specs run a sender on crunchy-pgo and a receiver on percona-pg as one
// copy. The test plays Crunchy PGO, the Percona operator, the kubelet,
// PostgreSQL and the helper Jobs: envtest has none of them.
var _ = Describe("A copy from Crunchy PGO into a Percona cluster with both connectors", func() {
	ctx := context.Background()

	setStatus := func(obj *unstructured.Unstructured, value any, fields ...string) {
		GinkgoHelper()
		Expect(unstructured.SetNestedField(obj.Object, value, append([]string{adaptersStatus}, fields...)...)).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, obj)).To(Succeed())
	}
	patroni := func(name string) map[string]string {
		GinkgoHelper()
		obj := crunchyPerconaEndpoints()
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: name}, obj)).To(Succeed())
		return obj.GetAnnotations()
	}

	for _, c := range [][2]string{
		{v1beta1.ProxySourcePrimary, "shut down"}, {v1beta1.ProxySourceReplica, "shut down in recovery"},
	} {
		mode, state := c[0], c[1]
		It("takes the sender and the receiver through every step, with a "+mode+" as the source", func() {
			send, recv := "ad-"+mode[:1]+"-send", "ad-"+mode[:1]+"-recv"
			source, target := send+"-db", recv+"-db"
			progress := func(role string) string {
				return fmt.Sprintf(`{"role":%q,"step":"commit","chunksTotal":8,"chunksDone":8,"bytesTotal":80,"bytesDone":80,`+
					`"systemIdentifier":%q,"clusterState":%q}`+"\n", role, testProxyIdentifier, state)
			}

			// The source has the identifier that the send Job then reads from its volume, and the target has its own.
			sender := &adaptersSide{r: proxyReconciler(proxyEnabled()), name: send}
			sender.r.Logs = &fakeLogs{byJob: map[string]string{send + "-proxy-send": progress(v1beta1.ProxyRoleSender)}}
			var replica *proxyReplicaSource
			var writes *crunchyWrites
			accept, instance := proxyAcceptShutDown, source+"-b"
			if mode == v1beta1.ProxySourceReplica {
				replica = newProxyReplicaSource(ctx, source)
				sender.r.PodExec, accept = replica.exec, proxyAcceptShutDownInRecovery
			} else {
				crunchySource(ctx, send, nil)
				writes = &crunchyWrites{Client: sender.r.Client}
				sender.r.Client = writes
			}
			sourceUID := string(crunchyCluster(ctx, source).GetUID())
			setStatus(crunchyCluster(ctx, source), testProxyIdentifier, "patroni", "systemIdentifier")

			answers := map[string]map[string]string{
				target + "-a-0": {proxyPerconaRoleSQL: "f|" + testProxyIdentifier, proxyPerconaReplicaSQL: "2"},
				target + "-b-0": {proxyPerconaRoleSQL: "t|" + testProxyIdentifier},
				target + "-c-0": {proxyPerconaRoleSQL: "t|" + testProxyIdentifier},
			}
			sql := platformtest.SQL(answers)
			exec := &platformtest.Exec{Answer: func(pod, container string, argv []string) ([]byte, error) {
				if container == crunchyPerconaRepoContainer {
					return nil, nil
				}
				return sql(pod, container, argv)
			}}
			receiver := &adaptersSide{r: proxyReconciler(proxyEnabled()), name: recv}
			receiver.r.PodExec = exec
			receiver.r.Logs = &fakeLogs{byJob: map[string]string{recv + "-proxy-receive": progress(v1beta1.ProxyRoleReceiver)}}
			jobs := &adaptersJobs{Client: receiver.r.Client}
			receiver.r.Client = jobs
			targetUID := string(proxyPerconaCluster(ctx, target, nil).GetUID())
			_, upstream := proxyPerconaObjects(ctx, target)
			setStatus(upstream, "69ffc6dfc5", "usersRevision")

			sm, rm := managedProxyMigration(send, v1beta1.ProxyRoleSender), managedProxyMigration(recv, v1beta1.ProxyRoleReceiver)
			sm.Spec.Proxy.SourceInstance, rm.Spec.Proxy.PostCopy.FullBackup = mode, true
			for _, m := range []*v1beta1.Migration{sm, rm} {
				Expect(k8sClient.Create(ctx, m)).To(Succeed())
				DeferCleanup(removeProxyMigration, ctx, m.Name)
			}

			By("the receiver stops, freezes and empties the target, each after its approval")
			got := receiver.pass(ctx)
			Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterSystemIdentifier, testProxyOldSystem))
			approve(ctx, recv, func(a *v1beta1.ProxyApprovals) { a.StopTarget = targetUID })
			receiver.until(ctx, proxyStepStopTarget)
			receiver.pass(ctx)
			proxyPerconaOperator(ctx, target)
			proxyPerconaScale(ctx, target, false)
			receiver.until(ctx, proxyStepFreezeTarget)
			receiver.pass(ctx)
			proxyPerconaOperator(ctx, target)
			receiver.until(ctx, proxyStepApproveDataLoss)
			Expect(jobs.created).To(BeEmpty(), "nothing is emptied before the approval")
			approve(ctx, recv, func(a *v1beta1.ProxyApprovals) { a.DataLoss = targetUID })
			receiver.until(ctx, proxyStepEmptyTarget)
			receiver.pass(ctx)
			for _, inst := range proxyPerconaInstances(target) {
				empty := fetchJob(ctx, recv+"-proxy-empty-"+inst)
				Expect(strings.Join(empty.Spec.Template.Spec.Containers[0].Args, " ")).To(ContainSubstring(
					"--expect-wal-link /pgwal/pg17_wal --expect-identifier "+testProxyOldSystem+" --keep "), "the volume must hold the database of the target")
				finishJob(ctx, empty.Name, true)
			}
			receiver.until(ctx, proxyStepCopy)
			receiver.pass(ctx)
			fetchJob(ctx, recv+"-proxy-receive")

			By("the sender stops the source after its approvals, and its send Job reads the stopped instance")
			got = sender.pass(ctx)
			Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactClusterSystemIdentifier, testProxyIdentifier))
			approve(ctx, send, func(a *v1beta1.ProxyApprovals) {
				a.Downtime = sourceUID
				if replica != nil {
					a.ReplicaLoss = sourceUID
				}
			})
			sender.until(ctx, proxyStepStopSource)
			sender.pass(ctx)
			if replica != nil {
				replica.reportPause(ctx)
				sender.pass(ctx)
				replica.epoch += 2
				sender.pass(ctx)
				replica.stopped(ctx)
			} else {
				crunchyPGOStops(ctx, source, instance)
			}
			got = sender.until(ctx, proxyStepCopy)
			Expect(got.Status.Proxy.Facts).To(And(
				HaveKeyWithValue(platform.FactSourceMode, mode), HaveKeyWithValue(platform.FactSourceInstanceName, instance)))
			sender.pass(ctx)
			sendJob := fetchJob(ctx, send+"-proxy-send")
			want := "--pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
				" --accept-state " + accept
			for _, pattern := range platform.CopyExclude() {
				want += " --exclude " + pattern
			}
			Expect(strings.Join(sendJob.Spec.Template.Spec.Containers[0].Args, " ")).To(ContainSubstring(want + " --retry-for"))
			_, claims := proxyPodLayout(sendJob.Spec.Template.Spec)
			Expect(claims).To(Equal("pgdata=" + instance + "-pgdata:ro pgwal=" + instance + "-pgwal:ro"))
			pause, unmanaged, _ := proxyPerconaSwitches(ctx, target)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, true}))

			By("both Jobs succeed, and the sender gives back what it took")
			finishJob(ctx, sendJob.Name, true)
			finishJob(ctx, recv+"-proxy-receive", true)
			sender.until(ctx, proxyStepCompleted)
			got = sender.pass(ctx)
			Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
			Expect(got.Status.Proxy.SystemIdentifier).To(Equal(testProxyIdentifier))
			Expect(got.Status.Proxy.ClusterState).To(Equal(state))
			Expect(sender.steps).To(Equal(adaptersAfter(proxySenderSteps)))
			Expect(crunchyCluster(ctx, source).GetAnnotations()).To(Equal(map[string]string{platform.AnnotationCompleted: testProxySession}))
			if replica != nil {
				replica.released(ctx)
				Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPrimaryXidsAfterStop, "0"))
			} else {
				shutdown, _, _, _ := crunchyState(ctx, source)
				Expect(shutdown).To(BeTrue(), "the source stays stopped")
				writes.expectNeverStarted()
			}

			By("the receiver gives the identifier of the copy to Patroni, and only then starts the target")
			got = receiver.until(ctx, proxyStepPatroniState)
			Expect(got.Status.Proxy.SystemIdentifier).To(Equal(testProxyIdentifier))
			Expect(got.Status.Proxy.ClusterState).To(Equal(state))
			Expect(patroni(target + "-ha-config")).To(HaveKeyWithValue("initialize", testProxyOldSystem))
			got = receiver.pass(ctx)
			Expect(got.Status.Proxy.Step).To(Equal(proxyStepStartTarget))
			Expect(got.Status.Proxy.Facts).To(HaveKeyWithValue(platform.FactPreviousSystemIdentifier, testProxyOldSystem))
			Expect(patroni(target + "-ha-config")).To(HaveKeyWithValue("initialize", testProxyIdentifier))
			Expect(patroni(target + "-ha")).NotTo(HaveKey("optime"))
			pause, unmanaged, _ = proxyPerconaSwitches(ctx, target)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{true, true}), "the Patroni state is written on a stopped and frozen target")
			receiver.pass(ctx)
			proxyPerconaOperator(ctx, target)
			receiver.until(ctx, proxyStepWaitHealthy)
			proxyPerconaOperator(ctx, target)
			proxyPerconaScale(ctx, target, true)
			// The repository host stopped with the cluster, and comes back with it.
			Expect(platformtest.Apply(ctx, k8sClient, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: target + "-repo-host-0", Labels: map[string]string{
					proxyPerconaClusterLabel: target, "postgres-operator.crunchydata.com/pgbackrest-dedicated": "",
				}},
				Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: crunchyPerconaRepoContainer, Image: testProxyImage}}},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			})).To(Succeed())

			By("the receiver upgrades the stanza first, then lets the Percona operator apply the roles, then takes the full backup")
			got = receiver.until(ctx, proxyStepUpgradeStanza)
			expectCondition(got, conditionTargetStarted, metav1.ConditionTrue, "Healthy")
			receiver.until(ctx, proxyStepWaitStatus)
			repoHost := platformtest.Call{Pod: target + "-repo-host-0", Container: crunchyPerconaRepoContainer}
			upgrade, check := repoHost, repoHost
			upgrade.Argv, check.Argv = strings.Fields("pgbackrest --stanza=db stanza-upgrade"), strings.Fields("pgbackrest --stanza=db check")
			Expect(exec.Calls).To(ContainElements(upgrade, check))
			_, upstream = proxyPerconaObjects(ctx, target)
			Expect(upstream.Object[adaptersStatus]).NotTo(HaveKey("usersRevision"))
			got = receiver.pass(ctx)
			expectCondition(got, conditionPostCopyDone, metav1.ConditionFalse, "WaitingForStatus")
			setStatus(upstream, "54b889bcc4", "usersRevision")
			receiver.until(ctx, proxyStepFullBackup)
			receiver.pass(ctx)
			backup := crunchyPerconaBackup()
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: testNS, Name: recv + "-proxy-full"}, backup)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, backup) })
			setStatus(backup, "Succeeded", "state")

			receiver.until(ctx, proxyStepCompleted)
			got = receiver.pass(ctx)
			Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
			expectCondition(got, conditionPostCopyDone, metav1.ConditionTrue, "PostCopyDone")
			Expect(receiver.steps).To(Equal(adaptersAfter(proxyReceiverSteps)))
			pause, unmanaged, annotations := proxyPerconaSwitches(ctx, target)
			Expect([]bool{pause, unmanaged}).To(Equal([]bool{false, false}))
			Expect(annotations).To(Equal(map[string]string{platform.AnnotationCompleted: testProxySession}))
			// One empty Job for each instance in the full run: no later step empties a volume again.
			Expect(jobs.created).To(ConsistOf(
				recv+"-proxy-empty-"+target+"-a", recv+"-proxy-empty-"+target+"-b", recv+"-proxy-empty-"+target+"-c",
				recv+"-proxy-write-"+target+"-a", recv+"-proxy-write-"+target+"-b", recv+"-proxy-write-"+target+"-c",
				recv+"-proxy-receive"))
		})
	}
})

// The send Job of a managed sender gets its exclude patterns from the package
// platform. This test gives its arguments to the flag parser of the helper.
func TestManagedProxySendJobArgumentsParse(t *testing.T) {
	volumes := newFakePlatform("PostgresCluster").volumes
	for _, instance := range []string{v1beta1.ProxySourcePrimary, v1beta1.ProxySourceReplica} {
		m := managedProxyMigration("m", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.SourceInstance = instance
		job := buildProxyMainJob(m, testProxyImage, proxySourceLayout(m.Spec.Proxy, volumes))
		if code, stderr, keys := runProxyJobArgs(t, job); code != 1 || !strings.Contains(stderr, keys) {
			t.Errorf("sourceInstance %s, arguments %q:\nexit code %d and %q, want 1 and an error about the keys in %s",
				instance, job.Spec.Template.Spec.Containers[0].Args, code, stderr, keys)
		}
	}
}
