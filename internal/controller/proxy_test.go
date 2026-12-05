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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

const (
	testProxyImage   = "ghcr.io/example/manager:test"
	testProxySession = "move-01"
	testProxySecret  = "proxy-move-01"
	testRelayAddress = "relay.example:5432"

	testProxySourceClaim = "src-data"
	testProxyDataDir     = "pg17"
	testProxyWALDir      = "pg17_wal"
	testProxyExclude     = "pgdata:postmaster.opts"
)

// testProxyWAL is a WAL volume with the directory of the fixtures.
func testProxyWAL(claim string) *v1beta1.ProxyVolume {
	return &v1beta1.ProxyVolume{ClaimName: claim, Directory: testProxyWALDir}
}

// fakeRelay records the calls of the reconciler and answers with status or err.
type fakeRelay struct {
	putIDs  []string
	puts    []relaySession
	deletes []string
	status  relayStatus
	err     error
}

func (f *fakeRelay) Put(_ context.Context, id string, s relaySession) (relayStatus, error) {
	f.putIDs, f.puts = append(f.putIDs, id), append(f.puts, s)
	return f.status, f.err
}

func (f *fakeRelay) Get(context.Context, string) (relayStatus, error) { return f.status, f.err }

func (f *fakeRelay) Delete(_ context.Context, id string) error {
	f.deletes = append(f.deletes, id)
	return f.err
}

func proxyReconciler(cfg proxySettings) *MigrationReconciler {
	r := newReconciler()
	r.proxyEnv = func() proxySettings { return cfg }
	return r
}

func proxyEnabled() proxySettings {
	return proxySettings{enabled: true, image: testProxyImage, namespace: testNS}
}

// proxyChildren lists what the reconciler created for the Migration.
func proxyChildren(ctx context.Context, name string) (jobs []batchv1.Job, services []corev1.Service) {
	GinkgoHelper()
	sel := []client.ListOption{client.InNamespace(testNS), client.MatchingLabels{labelMigration: name}}
	jobList, svcList := &batchv1.JobList{}, &corev1.ServiceList{}
	Expect(k8sClient.List(ctx, jobList, sel...)).To(Succeed())
	Expect(k8sClient.List(ctx, svcList, sel...)).To(Succeed())
	return jobList.Items, svcList.Items
}

func fetchService(ctx context.Context, name string) *corev1.Service {
	GinkgoHelper()
	svc := &corev1.Service{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, svc)).To(Succeed())
	return svc
}

func removeProxyMigration(ctx context.Context, name string) {
	m := &v1beta1.Migration{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m); err == nil {
		m.Finalizers = nil
		_ = k8sClient.Update(ctx, m)
		_ = k8sClient.Delete(ctx, m)
	}
	jobs, services := proxyChildren(ctx, name)
	for i := range jobs {
		_ = k8sClient.Delete(ctx, &jobs[i])
	}
	for i := range services {
		_ = k8sClient.Delete(ctx, &services[i])
	}
}

func expectRejected(m *v1beta1.Migration, reason string, terminal bool) {
	GinkgoHelper()
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated)
	Expect(c).NotTo(BeNil())
	Expect(c.Status).To(Equal(metav1.ConditionFalse))
	Expect(c.Reason).To(Equal(reason))
	Expect(meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed)).To(Equal(terminal))
}

// expectSelects proves the Service selects the pod of the Job and no pod of another helper.
func expectSelects(svc *corev1.Service, job *batchv1.Job) {
	GinkgoHelper()
	Expect(svc.Spec.Selector).To(Equal(job.Labels))
	Expect(svc.Spec.Selector).To(HaveKey(labelProxyRole))
	for key, value := range svc.Spec.Selector {
		Expect(job.Spec.Template.Labels).To(HaveKeyWithValue(key, value))
	}
}

// expectNoPGCopyDBObjects proves a proxy Migration stays off the pgcopydb path.
func expectNoPGCopyDBObjects(ctx context.Context, m *v1beta1.Migration) {
	GinkgoHelper()
	for name, obj := range map[string]client.Object{
		workPVCName(m):      &corev1.PersistentVolumeClaim{},
		filtersCMName(m):    &corev1.ConfigMap{},
		preflightJobName(m): &batchv1.Job{},
		jobName(m, 1):       &batchv1.Job{},
	} {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, obj)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s exists", name)
	}
}

var _ = Describe("Proxy mode reconcile", func() {
	ctx := context.Background()

	create := func(m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
	}

	It("rejects a proxy Migration while proxy mode is off, and creates nothing", func() {
		m := validProxyMigration("proxy-off", v1beta1.ProxyRoleSender)
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxySettings{image: testProxyImage}), m.Name)
		expectRejected(got, reasonUnsupportedMode, false)
		Expect(got.Status.Phase).To(BeEmpty())
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
		Expect(services).To(BeEmpty())
		expectNoPGCopyDBObjects(ctx, m)
	})

	It("holds a sender while the helper image is not set", func() {
		m := validProxyMigration("proxy-noimage", v1beta1.ProxyRoleSender)
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxySettings{enabled: true}), m.Name)
		expectRejected(got, reasonProxyImageUnset, false)
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
	})

	It("creates the send Job and the Service of a listening sender", func() {
		m := validProxyMigration("proxy-send", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Manual.Exclude = []string{"pgdata:pg_replslot/*"}
		create(m)
		r := proxyReconciler(proxyEnabled())

		got := reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionValidated)).To(BeTrue())

		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1))
		Expect(services).To(HaveLen(1))
		expectNoPGCopyDBObjects(ctx, m)

		job := fetchJob(ctx, "proxy-send-proxy-send")
		Expect(metav1.IsControlledBy(job, got)).To(BeTrue())
		Expect(job.Spec.BackoffLimit).To(HaveValue(BeEquivalentTo(0)))
		Expect(job.Spec.TTLSecondsAfterFinished).To(BeNil())
		Expect(job.Labels).To(And(HaveKeyWithValue(labelMigration, m.Name), HaveKeyWithValue(labelProxyRole, v1beta1.ProxyRoleSender)))

		pod := job.Spec.Template.Spec
		Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
		Expect(pod.SecurityContext.FSGroup).To(BeNil(), "an fsGroup lets the kubelet change the owner of the source files")
		Expect(pod.SecurityContext.RunAsUser).To(HaveValue(BeEquivalentTo(26)))
		Expect(pod.SecurityContext.RunAsNonRoot).To(HaveValue(BeTrue()))
		Expect(pod.SecurityContext.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))
		Expect(pod.Volumes).To(HaveLen(2))
		Expect(pod.Volumes[0].Secret.SecretName).To(Equal(testProxySecret))
		mounts, claims := proxyPodLayout(pod)
		Expect(mounts).To(Equal("keys=/keys/sender:ro pgdata=/volumes/pgdata:ro"))
		Expect(claims).To(Equal("pgdata=src-data:ro"), "a sender never mounts a claim for writing")

		c := pod.Containers[0]
		Expect(c.Image).To(Equal(testProxyImage))
		Expect(c.Command).To(Equal([]string{"/manager"}))
		Expect(strings.Join(c.Args, " ")).To(Equal("proxy send --session move-01 --keys /keys" +
			" --link-mode listen --link-address :5432 --channels 4" +
			" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --exclude pgdata:pg_replslot/* --retry-for 24h"))
		Expect(c.Args).To(HaveLen(20), "each flag and each value is one argument")
		Expect(c.Args).NotTo(Or(ContainElement("--accept-state"), ContainElement("--wal-files"), ContainElement("--pgwal-volume")))
		Expect(c.SecurityContext.ReadOnlyRootFilesystem).To(HaveValue(BeTrue()))
		Expect(c.SecurityContext.AllowPrivilegeEscalation).To(HaveValue(BeFalse()))
		Expect(c.SecurityContext.Capabilities.Drop).To(Equal([]corev1.Capability{"ALL"}))

		svc := fetchService(ctx, "proxy-send-proxy")
		Expect(metav1.IsControlledBy(svc, got)).To(BeTrue())
		Expect(svc.Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
		Expect(svc.Spec.ClusterIP).NotTo(Equal(corev1.ClusterIPNone))
		Expect(svc.Spec.Ports).To(HaveLen(1))
		Expect(svc.Spec.Ports[0].Port).To(BeEquivalentTo(5432))
		Expect(svc.Spec.Ports[0].TargetPort.IntValue()).To(Equal(5432))
		expectSelects(svc, job)

		got = reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(got.Status.JobName).To(Equal(job.Name))
		Expect(got.Status.Proxy.SessionID).To(Equal(testProxySession))
		jobs, services = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1))
		Expect(services).To(HaveLen(1))
	})

	It("gives a sender with a WAL volume both mounts, read-only, and the whole WAL when asked", func() {
		m := validProxyMigration("proxy-send-wal", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Manual.Volumes.PGWAL = testProxyWAL("src-wal")
		m.Spec.Proxy.Manual.Exclude = []string{testProxyExclude, "pgwal:archive_status"}
		m.Spec.Proxy.Manual.WALFiles = v1beta1.ProxyWALFilesAll
		m.Spec.Proxy.Transfer.ChunkSize = ptr.To(resource.MustParse("64Mi"))
		create(m)
		reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)

		pod := fetchJob(ctx, "proxy-send-wal-proxy-send").Spec.Template.Spec
		Expect(strings.Join(pod.Containers[0].Args, " ")).To(Equal("proxy send --session move-01 --keys /keys" +
			" --link-mode listen --link-address :5432 --channels 4" +
			" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
			" --wal-files all --exclude pgdata:postmaster.opts --exclude pgwal:archive_status --chunk-size 67108864 --retry-for 24h"))
		Expect(pod.Containers[0].Args).To(HaveLen(30), "each flag and each value is one argument")
		mounts, claims := proxyPodLayout(pod)
		Expect(mounts).To(Equal("keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgwal=/volumes/pgwal:ro"))
		Expect(claims).To(Equal("pgdata=src-data:ro pgwal=src-wal:ro"))
		Expect(pod.SecurityContext.FSGroup).To(BeNil())
	})

	// A kubelet up to 1.34 never starts a pod that names one claim in two pod volumes.
	It("mounts one claim that holds both directories as one pod volume, at both paths", func() {
		m := validProxyMigration("proxy-send-one", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Manual.Volumes.PGWAL = testProxyWAL(testProxySourceClaim)
		create(m)
		reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)

		pod := fetchJob(ctx, "proxy-send-one-proxy-send").Spec.Template.Spec
		Expect(strings.Join(pod.Containers[0].Args, " ")).To(ContainSubstring(
			" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal "))
		mounts, claims := proxyPodLayout(pod)
		Expect(mounts).To(Equal("keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgdata=/volumes/pgwal:ro"))
		Expect(claims).To(Equal("pgdata=src-data:ro"))
	})

	It("creates no Service for a dialing sender", func() {
		m := validProxyMigration("proxy-dial", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkDial, Address: testRelayAddress}
		create(m)
		reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1))
		Expect(services).To(BeEmpty())
		Expect(jobs[0].Spec.Template.Spec.Containers[0].Args).To(ContainElements("dial", testRelayAddress))
		Expect(jobs[0].Spec.Template.Spec.Containers[0].Args).NotTo(ContainElement(":5432"))
	})

	// receiver has three instances. Only b keeps its WAL in a volume of its own.
	receiver := func(name string) *v1beta1.Migration {
		m := validProxyMigration(name, v1beta1.ProxyRoleReceiver)
		for _, instance := range []string{"b", "c"} {
			inst := *m.Spec.Proxy.Manual.Instances[0].DeepCopy()
			inst.Name, inst.Volumes.PGData.ClaimName = instance, "dst-"+instance+"-data"
			m.Spec.Proxy.Manual.Instances = append(m.Spec.Proxy.Manual.Instances, inst)
		}
		m.Spec.Proxy.Manual.Instances[1].Volumes.PGWAL = testProxyWAL("dst-b-wal")
		return m
	}

	It("creates a writer Job and a headless Service per instance, and the receive Job", func() {
		m := receiver("proxy-recv")
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseValidating))
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(4))
		Expect(services).To(HaveLen(3))
		expectNoPGCopyDBObjects(ctx, m)

		const (
			writerArgs   = "proxy write --session move-01 --keys /keys --listen :7000 --pgdata-volume /volumes/pgdata --pgdata-directory pg17"
			writerMounts = "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw"
		)
		for instance, want := range map[string][3]string{
			"a": {writerArgs, writerMounts, "pgdata=dst-a-data:rw"},
			"b": {
				writerArgs + " --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal",
				writerMounts + " pgwal=/volumes/pgwal:rw", "pgdata=dst-b-data:rw pgwal=dst-b-wal:rw",
			},
			"c": {writerArgs, writerMounts, "pgdata=dst-c-data:rw"},
		} {
			name := "proxy-recv-proxy-write-" + instance
			writer := fetchJob(ctx, name)
			pod := writer.Spec.Template.Spec
			mounts, claims := proxyPodLayout(pod)
			Expect([3]string{strings.Join(pod.Containers[0].Args, " "), mounts, claims}).To(Equal(want))
			Expect(pod.SecurityContext.FSGroup).To(HaveValue(BeEquivalentTo(26)))
			Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))

			svc := fetchService(ctx, name)
			Expect(svc.Spec.ClusterIP).To(Equal(corev1.ClusterIPNone))
			Expect(svc.Spec.Ports[0].Port).To(BeEquivalentTo(7000))
			expectSelects(svc, writer)
			Expect(svc.Spec.Selector).To(HaveKeyWithValue(labelProxyInstance, instance))
		}

		head := fetchJob(ctx, "proxy-recv-proxy-receive")
		pod := head.Spec.Template.Spec
		Expect(pod.Containers[0].Image).To(Equal(testProxyImage))
		Expect(strings.Join(pod.Containers[0].Args, " ")).To(Equal("proxy receive --session move-01 --keys /keys" +
			" --link-mode dial --link-address relay.example:5432" +
			" --writer proxy-recv-proxy-write-a.default.svc:7000 --writer proxy-recv-proxy-write-b.default.svc:7000" +
			" --writer proxy-recv-proxy-write-c.default.svc:7000" +
			" --retry-for 24h"))
		Expect(pod.Volumes).To(HaveLen(1), "the head holds no data volume")
		Expect(pod.SecurityContext.FSGroup).To(BeNil())
	})

	It("completes a receiver when the receive Job succeeds, and removes the writers", func() {
		m := receiver("proxy-done")
		create(m)
		r := proxyReconciler(proxyEnabled())
		reconcileAndGet(ctx, r, m.Name)
		Expect(reconcileAndGet(ctx, r, m.Name).Status.Phase).To(Equal(v1beta1.PhaseCloning))

		finishJob(ctx, "proxy-done-proxy-receive", true)
		got := reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCompleted))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, v1beta1.ConditionComplete)).To(BeTrue())
		Expect(got.Status.CompletedAt).NotTo(BeNil())
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1))
		Expect(jobs[0].Name).To(Equal("proxy-done-proxy-receive"))
		Expect(services).To(BeEmpty())

		// Terminal: a later pass starts no writer again.
		reconcileAndGet(ctx, r, m.Name)
		jobs, _ = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(1))
	})

	It("fails a sender when the send Job fails, with the last log line", func() {
		m := validProxyMigration("proxy-fail", v1beta1.ProxyRoleSender)
		create(m)
		r := proxyReconciler(proxyEnabled())
		r.Logs = &fakeLogs{out: `{"role":"sender","step":"copy","bytesTotal":10,"bytesDone":2}` + "\nsend: manifest refused\n"}
		reconcileAndGet(ctx, r, m.Name)
		reconcileAndGet(ctx, r, m.Name)
		finishJob(ctx, "proxy-fail-proxy-send", false)
		got := reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		c := meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionFailed)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(reasonProxyJobFailed))
		Expect(c.Message).To(ContainSubstring("send: manifest refused"))
		Expect(got.Status.Proxy.LastError).To(ContainSubstring("send: manifest refused"))
		Expect(got.Status.Proxy.BytesDone).To(BeEquivalentTo(2))
	})

	It("fails a receiver when a writer Job fails", func() {
		m := receiver("proxy-wfail")
		create(m)
		r := proxyReconciler(proxyEnabled())
		reconcileAndGet(ctx, r, m.Name)
		finishJob(ctx, "proxy-wfail-proxy-write-b", false)
		got := reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		Expect(got.Status.Proxy.LastError).To(ContainSubstring("proxy-wfail-proxy-write-b"))
	})

	It("writes the last progress line of the Job log to the status", func() {
		m := validProxyMigration("proxy-progress", v1beta1.ProxyRoleSender)
		create(m)
		r := proxyReconciler(proxyEnabled())
		r.Logs = &fakeLogs{byJob: map[string]string{"proxy-progress-proxy-send": "" +
			`{"role":"sender","step":"walk","attempt":1,"chunksTotal":0,"chunksDone":0,"bytesTotal":0,"bytesDone":0}` + "\n" +
			`{"role":"sender","step":"copy","attempt":1,"chunksTotal":10,"chunksDone":4,"bytesTotal":1000,"bytesDone":400}` + "\n" +
			"a line that is not progress\n"}}
		reconcileAndGet(ctx, r, m.Name)
		got := reconcileAndGet(ctx, r, m.Name)
		Expect(got.Status.Proxy).NotTo(BeNil())
		Expect(got.Status.Proxy.Step).To(Equal("copy"))
		Expect(got.Status.Proxy.ChunksTotal).To(BeEquivalentTo(10))
		Expect(got.Status.Proxy.ChunksDone).To(BeEquivalentTo(4))
		Expect(got.Status.Proxy.BytesTotal).To(BeEquivalentTo(1000))
		Expect(got.Status.Proxy.BytesDone).To(BeEquivalentTo(400))
		Expect(got.Status.Progress).NotTo(BeNil())
		Expect(got.Status.Progress.BytesTotal.Value()).To(BeEquivalentTo(1000))
		Expect(got.Status.Progress.BytesDone.Value()).To(BeEquivalentTo(400))
		Expect(got.Status.Progress.ObservedAt).NotTo(BeNil())
	})

	DescribeTable("writes the system identifier and the cluster state of a progress line to the status, and keeps them",
		func(role, jobSuffix string) {
			m := validProxyMigration("proxy-identity-"+role, role)
			create(m)
			r := proxyReconciler(proxyEnabled())
			job := m.Name + jobSuffix
			logs := &fakeLogs{byJob: map[string]string{job: `{"role":"` + role + `","step":"walk","attempt":0,"chunksTotal":812,` +
				`"chunksDone":0,"bytesTotal":54198272000,"bytesDone":0,"systemIdentifier":"7715852956029782674","clusterState":"shut down"}` + "\n"}}
			r.Logs = logs
			reconcileAndGet(ctx, r, m.Name)
			got := reconcileAndGet(ctx, r, m.Name)
			Expect(got.Status.Proxy.SystemIdentifier).To(Equal("7715852956029782674"))
			Expect(got.Status.Proxy.ClusterState).To(Equal("shut down"))
			Expect(got.Status.Proxy.BytesTotal).To(BeEquivalentTo(54198272000))

			// A new attempt prints lines before it has the manifest again.
			logs.byJob[job] += `{"role":"` + role + `","step":"connect","attempt":2,"chunksTotal":0,"chunksDone":0,"bytesTotal":0,"bytesDone":0}` + "\n"
			got = reconcileAndGet(ctx, r, m.Name)
			Expect(got.Status.Proxy.Step).To(Equal("connect"))
			Expect(got.Status.Proxy.SystemIdentifier).To(Equal("7715852956029782674"))
			Expect(got.Status.Proxy.ClusterState).To(Equal("shut down"))
		},
		Entry("on a sender", v1beta1.ProxyRoleSender, "-proxy-send"),
		Entry("on a receiver", v1beta1.ProxyRoleReceiver, "-proxy-receive"),
	)

	It("registers a relay session on every pass, mirrors the answer, and deletes it with the Migration", func() {
		m := validProxyMigration("proxy-relay", v1beta1.ProxyRoleRelay)
		create(m)
		relay := &fakeRelay{status: relayStatus{Paired: 5, Pairings: 7, BytesToReceiver: 4096}}
		cfg := proxyEnabled()
		cfg.relay = relay
		r := proxyReconciler(cfg)

		reconcileAndGet(ctx, r, m.Name)
		got := reconcileAndGet(ctx, r, m.Name)
		Expect(relay.putIDs).To(Equal([]string{testProxySession, testProxySession}))
		Expect(relay.puts[1]).To(Equal(relaySession{
			SecretName: testProxySecret,
			Channels:   4,
			Sender:     relayLeg{Mode: v1beta1.ProxyLinkDial, Address: "source.example:5432"},
			Receiver:   relayLeg{Mode: v1beta1.ProxyLinkListen},
		}))
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseCloning))
		Expect(got.Finalizers).To(ContainElement(proxyRelayFinalizer))
		Expect(meta.IsStatusConditionTrue(got.Status.Conditions, conditionPeersConnected)).To(BeTrue())
		Expect(got.Status.Proxy.SessionID).To(Equal(testProxySession))
		Expect(got.Status.Proxy.BytesDone).To(BeEquivalentTo(4096))
		Expect(got.Status.Proxy.Peers).To(Equal([]v1beta1.ProxyPeerStatus{
			{Role: v1beta1.ProxyRoleSender, Connected: true},
			{Role: v1beta1.ProxyRoleReceiver, Connected: true},
		}))
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
		Expect(services).To(BeEmpty())
		expectNoPGCopyDBObjects(ctx, m)

		relay.status = relayStatus{}
		got = reconcileAndGet(ctx, r, m.Name)
		Expect(meta.IsStatusConditionFalse(got.Status.Conditions, conditionPeersConnected)).To(BeTrue())
		Expect(got.Status.Proxy.Peers[0].Connected).To(BeFalse())

		relay.err = errors.New("relay is down")
		got = reconcileAndGet(ctx, r, m.Name)
		c := meta.FindStatusCondition(got.Status.Conditions, conditionPeersConnected)
		Expect(c.Status).To(Equal(metav1.ConditionUnknown))
		Expect(got.Status.Proxy.LastError).To(Equal("relay is down"))

		// A relay that cannot delete the session keeps the Migration.
		Expect(k8sClient.Delete(ctx, got)).To(Succeed())
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(m)}
		_, err := r.Reconcile(ctx, req)
		Expect(err).To(MatchError("relay is down"))
		Expect(k8sClient.Get(ctx, req.NamespacedName, got)).To(Succeed())

		relay.err = nil
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(relay.deletes).To(Equal([]string{testProxySession, testProxySession}))
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, got))).To(BeTrue())
	})

	It("rejects a relay Migration outside the namespace of the operator", func() {
		m := validProxyMigration("proxy-relay-ns", v1beta1.ProxyRoleRelay)
		create(m)
		relay := &fakeRelay{}
		cfg := proxyEnabled()
		cfg.relay, cfg.namespace = relay, "operator-system"
		got := reconcileAndGet(ctx, proxyReconciler(cfg), m.Name)
		expectRejected(got, reasonRelayNamespaceMismatch, false)
		Expect(relay.putIDs).To(BeEmpty())
		Expect(got.Finalizers).To(BeEmpty())
	})

	It("rejects a relay Migration in an install without a relay", func() {
		m := validProxyMigration("proxy-relay-none", v1beta1.ProxyRoleRelay)
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)
		expectRejected(got, reasonRelayNotConfigured, false)
		Expect(got.Finalizers).To(BeEmpty())
	})

	It("fails a platform that does not run for the role with PlatformUnsupported", func() {
		m := validProxyMigration("proxy-platform", v1beta1.ProxyRoleReceiver)
		m.Spec.Proxy.Platform, m.Spec.Proxy.Manual = v1beta1.ProxyPlatformCrunchyPGO, nil
		m.Spec.Proxy.ClusterRef = &v1beta1.ProxyLocalRef{Name: "src-cluster"}
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)
		expectRejected(got, reasonPlatformUnsupported, true)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
		Expect(services).To(BeEmpty())
	})

	It("fails link.takeover with TakeoverUnsupported", func() {
		m := validProxyMigration("proxy-takeover", v1beta1.ProxyRoleSender)
		m.Spec.Proxy.Link.Takeover = &v1beta1.ProxyTakeover{Service: "source-primary"}
		create(m)
		got := reconcileAndGet(ctx, proxyReconciler(proxyEnabled()), m.Name)
		expectRejected(got, reasonTakeoverUnsupported, true)
		jobs, services := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty())
		Expect(services).To(BeEmpty())
	})
})
