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
	"strings"
	"sync"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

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
	cases := []struct {
		name   string
		role   string
		change func(*v1beta1.Migration)
		reason string
	}{
		{"sender", v1beta1.ProxyRoleSender, func(*v1beta1.Migration) {}, ""},
		{"receiver", v1beta1.ProxyRoleReceiver, func(*v1beta1.Migration) {}, ""},
		{"platform", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Platform = v1beta1.ProxyPlatformPerconaPG }, reasonPlatformUnsupported},
		{"takeover", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Link.Takeover = &v1beta1.ProxyTakeover{Service: "s"} }, reasonTakeoverUnsupported},
		{"no link", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Link = nil }, reasonInvalidSpec},
		{"dial without address", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Link.Address = "" }, reasonInvalidSpec},
		{"no volumes", v1beta1.ProxyRoleSender, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Volumes = nil }, reasonInvalidSpec},
		{"no instances", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances = nil }, reasonInvalidSpec},
		{"instance without volumes", v1beta1.ProxyRoleReceiver, func(m *v1beta1.Migration) { m.Spec.Proxy.Manual.Instances[0].Volumes = nil }, reasonInvalidSpec},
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
	if args := buildProxyMainJob(m, testProxyImage).Spec.Template.Spec.Containers[0].Args; !strings.Contains(strings.Join(args, " "), "--link-mode listen --link-address :5432") {
		t.Errorf("listening receiver args = %v", args)
	}
}

func TestBuildProxySendJobOptions(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleSender)
	uid := int64(70)
	m.Spec.Proxy.RunAsUser = &uid
	m.Spec.Proxy.Transfer.Channels = 8
	chunk := resource.MustParse("32Mi")
	m.Spec.Proxy.Transfer.ChunkSize = &chunk
	m.Spec.Proxy.Manual.Only, m.Spec.Proxy.Manual.Hold = []string{"pgdata:base/*"}, []string{"pgdata:global/pg_control"}
	job := buildProxyMainJob(m, testProxyImage)
	args := strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
	for _, want := range []string{"--channels 8", "--only pgdata:base/*", "--hold pgdata:global/pg_control", "--chunk-size 33554432"} {
		if !strings.Contains(args, want) {
			t.Errorf("args %q lack %q", args, want)
		}
	}
	if got := *job.Spec.Template.Spec.SecurityContext.RunAsUser; got != 70 {
		t.Errorf("runAsUser = %d, want 70", got)
	}
}

func TestProxyHelperJobsFollowRunnerPlacement(t *testing.T) {
	m := validProxyMigration("m", v1beta1.ProxyRoleReceiver)
	m.Spec.Runner.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")}
	m.Spec.Runner.NodeSelector = map[string]string{"tier": "db"}
	m.Spec.Runner.Tolerations = []corev1.Toleration{{Key: "db", Operator: corev1.TolerationOpExists}}
	jobs := make([]*batchv1.Job, 0, 1+len(m.Spec.Proxy.Manual.Instances))
	jobs = append(jobs, buildProxyMainJob(m, testProxyImage))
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
