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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

func TestHTTPRelay(t *testing.T) {
	type call struct{ method, path, auth, body string }
	var (
		mu     sync.Mutex
		calls  []call
		answer = http.StatusOK
	)
	answerWith := func(status int) {
		mu.Lock()
		defer mu.Unlock()
		answer = status
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, call{req.Method, req.URL.Path, req.Header.Get("Authorization"), string(body)})
		w.WriteHeader(answer)
		if answer == http.StatusOK {
			_, _ = io.WriteString(w, `{"paired":5,"pairings":9,"bytesToReceiver":4096,"bytesToSender":12}`)
		} else {
			_, _ = io.WriteString(w, "no such session\n")
		}
	}))
	defer srv.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGCOPYDB_RELAY_URL", srv.URL+"/")
	t.Setenv("PGCOPYDB_RELAY_TOKEN_FILE", tokenFile)
	relay := proxySettingsFromEnv().relay
	ctx := context.Background()
	want := relayStatus{Paired: 5, Pairings: 9, BytesToReceiver: 4096, BytesToSender: 12}

	got, err := relay.Put(ctx, testProxySession, relaySession{
		SecretName: testProxySecret, Channels: 4,
		Sender: relayLeg{Mode: "dial", Address: "h:5432"}, Receiver: relayLeg{Mode: "listen"},
	})
	if err != nil || got != want {
		t.Fatalf("Put = %+v, %v", got, err)
	}
	if got, err = relay.Get(ctx, testProxySession); err != nil || got != want {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	// A relay that lost the session must not keep the Migration from going away.
	for _, status := range []int{http.StatusNoContent, http.StatusNotFound} {
		answerWith(status)
		if err := relay.Delete(ctx, testProxySession); err != nil {
			t.Fatalf("Delete with status %d = %v", status, err)
		}
	}
	if _, err := relay.Get(ctx, testProxySession); err == nil || !strings.Contains(err.Error(), "no such session") {
		t.Fatalf("Get of a missing session = %v, want the answer of the relay", err)
	}
	answerWith(http.StatusUnauthorized)
	if err := relay.Delete(ctx, testProxySession); err == nil {
		t.Fatal("Delete accepted a 401")
	}

	const wantBody = `{"secretName":"proxy-move-01","channels":4,"sender":{"mode":"dial","address":"h:5432"},"receiver":{"mode":"listen"}}`
	const wantPath, wantAuth = "/v1/sessions/move-01", "Bearer s3cret"
	wantCalls := []call{
		{http.MethodPut, wantPath, wantAuth, wantBody},
		{http.MethodGet, wantPath, wantAuth, ""},
		{http.MethodDelete, wantPath, wantAuth, ""},
	}
	mu.Lock()
	defer mu.Unlock()
	for i, w := range wantCalls {
		if calls[i] != w {
			t.Errorf("call %d = %+v, want %+v", i, calls[i], w)
		}
	}

}

func TestHTTPRelayNeedsToken(t *testing.T) {
	relay := &httpRelay{base: "http://127.0.0.1:1", tokenFile: filepath.Join(t.TempDir(), "missing")}
	if err := relay.Delete(context.Background(), testProxySession); err == nil || !strings.Contains(err.Error(), "relay token") {
		t.Fatalf("Delete without a token file = %v, want the token error", err)
	}
}

func TestProxySettingsFromEnv(t *testing.T) {
	for _, name := range []string{"PGCOPYDB_PROXY_MODE", "PGCOPYDB_PROXY_IMAGE", "PGCOPYDB_RELAY_URL", "POD_NAMESPACE"} {
		t.Setenv(name, "")
	}
	if s := proxySettingsFromEnv(); s.enabled || s.relay != nil {
		t.Fatalf("empty environment = %+v, want proxy mode off and no relay", s)
	}
	t.Setenv("PGCOPYDB_PROXY_MODE", "true")
	if proxySettingsFromEnv().enabled {
		t.Fatal(`only "enabled" turns proxy mode on`)
	}
	t.Setenv("PGCOPYDB_PROXY_MODE", "enabled")
	t.Setenv("PGCOPYDB_PROXY_IMAGE", testProxyImage)
	t.Setenv("POD_NAMESPACE", "op")
	if s := proxySettingsFromEnv(); !s.enabled || s.image != testProxyImage || s.namespace != "op" {
		t.Fatalf("settings = %+v", s)
	}
}

func TestScanProxyLog(t *testing.T) {
	progress, last := scanProxyLog("starting\n" +
		`{"role":"receiver","step":"copy","bytesTotal":8,"bytesDone":3}` + "\n" +
		`{"level":"info"}` + "\n\n" + "receive: writer refused the manifest\n")
	if progress == nil || progress.Step != "copy" || progress.BytesTotal != 8 || progress.BytesDone != 3 {
		t.Errorf("progress = %+v", progress)
	}
	if last != "receive: writer refused the manifest" {
		t.Errorf("last line = %q", last)
	}
	if progress, last := scanProxyLog(""); progress != nil || last != "" {
		t.Errorf("empty log = %+v, %q", progress, last)
	}
}

func TestValidateProxy(t *testing.T) {
	// managed turns the manual fixture of the role into the managed one, then applies change.
	managed := func(change func(*v1beta1.ProxySpec), name ...string) func(*v1beta1.Migration) {
		return func(m *v1beta1.Migration) {
			*m = *managedProxyMigration(append(name, "m")[0], m.Spec.Proxy.Role)
			change(m.Spec.Proxy)
		}
	}
	cases := []struct {
		name   string
		role   string
		change func(*v1beta1.Migration)
		reason string
	}{
		{"sender", v1beta1.ProxyRoleSender, func(*v1beta1.Migration) {}, ""},
		{"receiver", v1beta1.ProxyRoleReceiver, func(*v1beta1.Migration) {}, ""},
		{"crunchy-pgo receiver", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Platform = v1beta1.ProxyPlatformCrunchyPGO }, reasonPlatformUnsupported},
		{"percona-pg sender", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Platform = v1beta1.ProxyPlatformPerconaPG }, reasonPlatformUnsupported},
		{"unknown platform", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Platform = "cnpg" }, reasonPlatformUnsupported},
		{"managed sender", v1beta1.ProxyRoleSender, managed(func(*v1beta1.ProxySpec) {}), ""},
		{"managed sender from a replica", v1beta1.ProxyRoleSender, managed(func(p *v1beta1.ProxySpec) { p.SourceInstance = v1beta1.ProxySourceReplica }), ""},
		{"managed receiver", v1beta1.ProxyRoleReceiver, managed(func(*v1beta1.ProxySpec) {}), ""},
		{"managed without clusterRef", v1beta1.ProxyRoleSender, managed(func(p *v1beta1.ProxySpec) { p.ClusterRef = nil }), reasonInvalidSpec},
		{"managed with manual", v1beta1.ProxyRoleReceiver, managed(func(p *v1beta1.ProxySpec) { p.Manual = &v1beta1.ProxyManual{} }), reasonInvalidSpec},
		{"managed without link", v1beta1.ProxyRoleSender, managed(func(p *v1beta1.ProxySpec) { p.Link = nil }), reasonInvalidSpec},
		{"managed with takeover", v1beta1.ProxyRoleSender, managed(func(p *v1beta1.ProxySpec) { p.Link.Takeover = &v1beta1.ProxyTakeover{Service: "s"} }), reasonTakeoverUnsupported},
		{"percona-pg without recreateStanza", v1beta1.ProxyRoleReceiver, managed(func(p *v1beta1.ProxySpec) { p.PostCopy.RecreateStanza = false }), reasonInvalidSpec},
		{"sourceInstance on a manual sender", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.SourceInstance = v1beta1.ProxySourcePrimary }, reasonInvalidSpec},
		{"sourceInstance on a receiver", v1beta1.ProxyRoleReceiver, managed(func(p *v1beta1.ProxySpec) { p.SourceInstance = v1beta1.ProxySourceReplica }), reasonInvalidSpec},
		{"unknown sourceInstance", v1beta1.ProxyRoleSender, managed(func(p *v1beta1.ProxySpec) { p.SourceInstance = "standby" }), reasonInvalidSpec},
		{"managed sender with a long name", v1beta1.ProxyRoleSender, managed(func(*v1beta1.ProxySpec) {}, strings.Repeat("m", 53)), reasonInvalidSpec},
		{"takeover", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Link.Takeover = &v1beta1.ProxyTakeover{Service: "s"} }, reasonTakeoverUnsupported},
		{"no link", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Link = nil }, reasonInvalidSpec},
		{"dial without address", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Link.Address = "" }, reasonInvalidSpec},
		{"no volumes", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Volumes = nil }, reasonInvalidSpec},
		{"no instances", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances = nil }, reasonInvalidSpec},
		{"no data claim", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Volumes.PGData.ClaimName = "" }, reasonInvalidSpec},
		{"no data directory", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Volumes.PGData.Directory = "" }, reasonInvalidSpec},
		{"instance without volumes", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances[0].Volumes = v1beta1.ProxyVolumes{} }, reasonInvalidSpec},
		{"instance without a data directory", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances[0].Volumes.PGData.Directory = "" }, reasonInvalidSpec},
		{"unknown role", "observer", func(*v1beta1.Migration) {}, reasonInvalidSpec},
		{"long name", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Name = strings.Repeat("m", 50) }, reasonInvalidSpec},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
			if tc.role == v1beta1.ProxyRoleSender {
				m = validProxyMigration("m", v1beta1.ProxyRoleSender)
			}
			m.Spec.Proxy.Role = tc.role
			tc.change(m)
			if reason, msg := validateProxy(m); reason != tc.reason || (reason == "") != (msg == "") {
				t.Errorf("validateProxy = %q, %q, want reason %q", reason, msg, tc.reason)
			}
		})
	}
}

func TestBuildProxyLinkService(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
	m.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkListen, Service: &v1beta1.ProxyLinkService{
		Annotations: map[string]string{"example.com/pool": "internal"}, LoadBalancerSourceRanges: []string{"192.0.2.0/24"},
	}}
	// The API server refuses source ranges on a ClusterIP Service.
	if svc := buildProxyLinkService(m); svc.Spec.Type != corev1.ServiceTypeClusterIP || svc.Spec.LoadBalancerSourceRanges != nil {
		t.Errorf("unset type = %+v", svc.Spec)
	}
	m.Spec.Proxy.Link.Service.Type = corev1.ServiceTypeLoadBalancer
	svc := buildProxyLinkService(m)
	if svc.Name != "m-proxy" || svc.Spec.Type != corev1.ServiceTypeLoadBalancer || len(svc.Spec.LoadBalancerSourceRanges) != 1 ||
		svc.Annotations["example.com/pool"] != "internal" || svc.Spec.Selector[labelProxyRole] != v1beta1.ProxyRoleReceiver {
		t.Errorf("LoadBalancer Service = %+v", svc)
	}
	if args := buildProxyMainJob(m, testProxyImage, manualProxyLayout(m.Spec.Proxy)).Spec.Template.Spec.Containers[0].Args; !strings.Contains(strings.Join(args, " "), "--link-mode listen --link-address :5432") {
		t.Errorf("listening receiver args = %v", args)
	}
}

// The messages are part of the contract with the connectors, and a spec that an
// older CRD let through must not reach a nil pointer.
func TestValidateProxyVolumeMessages(t *testing.T) {
	sender := validProxyMigration("m", v1beta1.ProxyRoleSender)
	sender.Spec.Proxy.Manual.Volumes = nil
	if reason, msg := validateProxy(sender); reason != reasonInvalidSpec || msg != "proxy.manual.volumes.pgdata is required for a sender" {
		t.Errorf("sender without volumes = %q, %q", reason, msg)
	}
	receiver := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
	receiver.Spec.Proxy.Manual.Instances[0].Volumes.PGData = v1beta1.ProxyVolume{}
	if reason, msg := validateProxy(receiver); reason != reasonInvalidSpec || msg != `proxy.manual.instances: instance "a" has no volumes.pgdata` {
		t.Errorf("receiver with an empty pgdata = %q, %q", reason, msg)
	}
}

// proxyPodLayout renders the mounts and the claims of a helper pod as text, so
// a test compares each with one literal.
func proxyPodLayout(pod corev1.PodSpec) (mounts, claims string) {
	access := map[bool]string{true: ":ro", false: ":rw"}
	for _, mount := range pod.Containers[0].VolumeMounts {
		mounts += " " + mount.Name + "=" + mount.MountPath + access[mount.ReadOnly]
	}
	for _, volume := range pod.Volumes {
		if claim := volume.PersistentVolumeClaim; claim != nil {
			claims += " " + volume.Name + "=" + claim.ClaimName + access[claim.ReadOnly]
		}
	}
	return strings.TrimSpace(mounts), strings.TrimSpace(claims)
}

// expectProxyPod compares the command line, the mounts and the claims of a
// helper pod. Each flag and each value must be one argument.
func expectProxyPod(t *testing.T, job *batchv1.Job, args, mounts, claims string) {
	t.Helper()
	pod := job.Spec.Template.Spec
	got := pod.Containers[0].Args
	if strings.Join(got, " ") != args || len(got) != len(strings.Fields(args)) {
		t.Errorf("%s: args =\n%q, want the fields of\n%q", job.Name, got, args)
	}
	if gotMounts, gotClaims := proxyPodLayout(pod); gotMounts != mounts || gotClaims != claims {
		t.Errorf("%s: mounts %q and claims %q, want %q and %q", job.Name, gotMounts, gotClaims, mounts, claims)
	}
}

// The arguments are the command line of the helper, which another package
// parses: each case compares all of them with the literal of the contract.
func TestBuildProxySendJob(t *testing.T) {
	const (
		dataMount = "keys=/keys/sender:ro pgdata=/volumes/pgdata:ro"
		dataClaim = "pgdata=src-data:ro"
	)
	cases := []struct {
		name                 string
		change               func(*v1beta1.Migration, *proxyLayout)
		args, mounts, claims string
	}{
		{
			name:   "the data volume only",
			change: func(*v1beta1.Migration, *proxyLayout) {},
			args: "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --retry-for 24h",
			mounts: dataMount, claims: dataClaim,
		},
		{
			name: "a WAL volume, filters, the whole WAL and a chunk size",
			change: func(m *v1beta1.Migration, l *proxyLayout) {
				m.Spec.Proxy.Link = &v1beta1.ProxyLink{Mode: v1beta1.ProxyLinkDial, Address: testRelayAddress}
				m.Spec.Proxy.Transfer.Channels = 8
				m.Spec.Proxy.Transfer.ChunkSize = ptr.To(resource.MustParse("32Mi"))
				l.Volumes.PGWAL = testProxyWAL("src-wal")
				l.Exclude = []string{testProxyExclude, "pgwal:archive_status"}
				l.WALFiles = v1beta1.ProxyWALFilesAll
			},
			args: "proxy send --session move-01 --keys /keys --link-mode dial --link-address relay.example:5432 --channels 8" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
				" --wal-files all --exclude pgdata:postmaster.opts --exclude pgwal:archive_status --chunk-size 33554432 --retry-for 24h",
			mounts: "keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgwal=/volumes/pgwal:ro",
			claims: "pgdata=src-data:ro pgwal=src-wal:ro",
		},
		{
			// required is what the helper does without the flag.
			name:   "walFiles required",
			change: func(_ *v1beta1.Migration, l *proxyLayout) { l.WALFiles = v1beta1.ProxyWALFilesRequired },
			args: "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --retry-for 24h",
			mounts: dataMount, claims: dataClaim,
		},
		{
			name: "a connector narrows the state of a primary",
			change: func(_ *v1beta1.Migration, l *proxyLayout) {
				l.AcceptState, l.Exclude = proxyAcceptShutDown, []string{"pgdata:pg_replslot/*"}
			},
			args: "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17" +
				" --accept-state shut-down --exclude pgdata:pg_replslot/* --retry-for 24h",
			mounts: dataMount, claims: dataClaim,
		},
		{
			name: "a connector narrows the state of a replica, with a WAL volume and the whole WAL",
			change: func(_ *v1beta1.Migration, l *proxyLayout) {
				l.Volumes.PGWAL, l.WALFiles, l.AcceptState = testProxyWAL("src-wal-2"), v1beta1.ProxyWALFilesAll, proxyAcceptShutDownInRecovery
			},
			args: "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
				" --wal-files all --accept-state shut-down-in-recovery --retry-for 24h",
			mounts: "keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgwal=/volumes/pgwal:ro",
			claims: "pgdata=src-data:ro pgwal=src-wal-2:ro",
		},
		{
			// A kubelet up to 1.34 never starts a pod that names one claim in two pod volumes.
			name:   "one claim holds the two directories side by side",
			change: func(_ *v1beta1.Migration, l *proxyLayout) { l.Volumes.PGWAL = testProxyWAL(testProxySourceClaim) },
			args: "proxy send --session move-01 --keys /keys --link-mode listen --link-address :5432 --channels 4" +
				" --pgdata-volume /volumes/pgdata --pgdata-directory pg17 --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal" +
				" --retry-for 24h",
			mounts: "keys=/keys/sender:ro pgdata=/volumes/pgdata:ro pgdata=/volumes/pgwal:ro",
			claims: dataClaim,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := validProxyMigration("m", v1beta1.ProxyRoleSender)
			m.Spec.Proxy.RunAsUser = ptr.To(int64(70))
			layout := manualProxyLayout(m.Spec.Proxy)
			if layout.AcceptState != "" {
				t.Errorf("platform manual sets AcceptState %q", layout.AcceptState)
			}
			tc.change(m, &layout)
			job := buildProxyMainJob(m, testProxyImage, layout)
			expectProxyPod(t, job, tc.args, tc.mounts, tc.claims)
			security := job.Spec.Template.Spec.SecurityContext
			if job.Name != "m-proxy-send" || *security.RunAsUser != 70 || security.FSGroup != nil {
				t.Errorf("Job %s: security context = %+v", job.Name, security)
			}
		})
	}
}

// manualProxyLayout is the only place that reads spec.proxy.manual for the Jobs.
func TestManualProxyLayout(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleSender)
	manual := m.Spec.Proxy.Manual
	manual.Volumes.PGWAL = testProxyWAL("src-wal")
	manual.Exclude, manual.WALFiles = []string{testProxyExclude}, v1beta1.ProxyWALFilesAll
	manual.Instances = validProxyMigration("m", v1beta1.ProxyRoleReceiver).Spec.Proxy.Manual.Instances
	want := proxyLayout{Volumes: manual.Volumes, Instances: manual.Instances, Exclude: manual.Exclude, WALFiles: "all"}
	if got := manualProxyLayout(m.Spec.Proxy); !reflect.DeepEqual(got, want) {
		t.Errorf("layout = %+v, want %+v", got, want)
	}
}

func TestBuildProxyWriterAndReceiveJobs(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
	instances := []v1beta1.ProxyInstance{
		{Name: "a", Volumes: v1beta1.ProxyVolumes{PGData: v1beta1.ProxyVolume{ClaimName: "a-data", Directory: testProxyDataDir}}},
		{Name: "b", Volumes: v1beta1.ProxyVolumes{
			PGData: v1beta1.ProxyVolume{ClaimName: "b-data", Directory: "17/main"},
			PGWAL:  &v1beta1.ProxyVolume{ClaimName: "b-wal", Directory: "17/wal"},
		}},
		{Name: "c", Volumes: v1beta1.ProxyVolumes{PGData: v1beta1.ProxyVolume{ClaimName: "c-data", Directory: testProxyDataDir}}},
		{Name: "d", Volumes: v1beta1.ProxyVolumes{
			PGData: v1beta1.ProxyVolume{ClaimName: "d-data", Directory: testProxyDataDir},
			PGWAL:  testProxyWAL("d-data"),
		}},
	}
	writers := []struct{ args, mounts, claims string }{
		{
			args:   "proxy write --session move-01 --keys /keys --listen :7000 --pgdata-volume /volumes/pgdata --pgdata-directory pg17",
			mounts: "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw",
			claims: "pgdata=a-data:rw",
		},
		{
			args: "proxy write --session move-01 --keys /keys --listen :7000 --pgdata-volume /volumes/pgdata --pgdata-directory 17/main" +
				" --pgwal-volume /volumes/pgwal --pgwal-directory 17/wal",
			mounts: "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw pgwal=/volumes/pgwal:rw",
			claims: "pgdata=b-data:rw pgwal=b-wal:rw",
		},
		{
			args:   "proxy write --session move-01 --keys /keys --listen :7000 --pgdata-volume /volumes/pgdata --pgdata-directory pg17",
			mounts: "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw",
			claims: "pgdata=c-data:rw",
		},
		{
			// One claim is one pod volume, at both mounts.
			args: "proxy write --session move-01 --keys /keys --listen :7000 --pgdata-volume /volumes/pgdata --pgdata-directory pg17" +
				" --pgwal-volume /volumes/pgwal --pgwal-directory pg17_wal",
			mounts: "keys=/keys/receiver:ro pgdata=/volumes/pgdata:rw pgdata=/volumes/pgwal:rw",
			claims: "pgdata=d-data:rw",
		},
	}
	for i, inst := range instances {
		job := buildProxyWriterJob(m, testProxyImage, inst)
		expectProxyPod(t, job, writers[i].args, writers[i].mounts, writers[i].claims)
		if fsGroup := job.Spec.Template.Spec.SecurityContext.FSGroup; job.Name != "m-proxy-write-"+inst.Name || fsGroup == nil || *fsGroup != 26 {
			t.Errorf("writer Job %s: fsGroup = %v", job.Name, fsGroup)
		}
	}

	// The head reaches the data through its writers only.
	head := buildProxyMainJob(m, testProxyImage, proxyLayout{Instances: instances})
	expectProxyPod(t, head, "proxy receive --session move-01 --keys /keys --link-mode dial --link-address relay.example:5432"+
		" --writer m-proxy-write-a.default.svc:7000 --writer m-proxy-write-b.default.svc:7000 --writer m-proxy-write-c.default.svc:7000"+
		" --writer m-proxy-write-d.default.svc:7000 --retry-for 24h", "keys=/keys/receiver:ro", "")
}

// A line of a new attempt has no manifest yet: it moves the counters and keeps
// what an earlier line said about the database.
func TestApplyProxyProgressKeepsIdentity(t *testing.T) {
	for _, role := range []string{v1beta1.ProxyRoleSender, v1beta1.ProxyRoleReceiver} {
		m := validProxyMigration("m", role)
		m.Status.Proxy = &v1beta1.ProxyStatus{}
		lines := `{"role":"` + role + `","step":"walk","attempt":0,"chunksTotal":812,"chunksDone":0,"bytesTotal":54198272000,"bytesDone":0,` +
			`"systemIdentifier":"7715852956029782674","clusterState":"shut down in recovery"}` + "\n"
		progress, _ := scanProxyLog(lines)
		if progress == nil {
			t.Fatalf("%s: no progress line in %q", role, lines)
		}
		applyProxyProgress(m, progress, time.Now())
		progress, _ = scanProxyLog(lines + `{"role":"` + role + `","step":"connect","attempt":2,"chunksTotal":812,"chunksDone":7}` + "\n")
		applyProxyProgress(m, progress, time.Now())
		st := m.Status.Proxy
		if st.SystemIdentifier != "7715852956029782674" || st.ClusterState != "shut down in recovery" {
			t.Errorf("%s: identity = %q, %q", role, st.SystemIdentifier, st.ClusterState)
		}
		if st.Step != "connect" || st.ChunksDone != 7 {
			t.Errorf("%s: the later line did not apply: %+v", role, st)
		}
	}
}

func TestProxyHelperJobsFollowRunnerPlacement(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
	m.Spec.Runner.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")}
	m.Spec.Runner.NodeSelector = map[string]string{"tier": "db"}
	m.Spec.Runner.Tolerations = []corev1.Toleration{{Key: "db", Operator: corev1.TolerationOpExists}}
	jobs := make([]*batchv1.Job, 0, 1+len(m.Spec.Proxy.Manual.Instances))
	jobs = append(jobs, buildProxyMainJob(m, testProxyImage, manualProxyLayout(m.Spec.Proxy)))
	for _, inst := range m.Spec.Proxy.Manual.Instances {
		jobs = append(jobs, buildProxyWriterJob(m, testProxyImage, inst))
	}
	if len(jobs) < 2 {
		t.Fatal("fixture has no writer instance")
	}
	for _, job := range jobs {
		pod := job.Spec.Template.Spec
		// podexec reads the log of this container, so another name hides the progress.
		if pod.Containers[0].Name != workerContainer {
			t.Errorf("%s: container name = %q, want %q", job.Name, pod.Containers[0].Name, workerContainer)
		}
		if got := pod.Containers[0].Resources.Requests.Memory().String(); got != "64Mi" {
			t.Errorf("%s: memory request = %q, want 64Mi", job.Name, got)
		}
		if pod.NodeSelector["tier"] != "db" || len(pod.Tolerations) != 1 {
			t.Errorf("%s: nodeSelector %v, tolerations %v", job.Name, pod.NodeSelector, pod.Tolerations)
		}
	}
}
