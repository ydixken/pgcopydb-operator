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

package platform

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// patroniOldIdentifier is what the target had before the copy. testIdentifier is the identifier of the copy.
const (
	patroniOldIdentifier = "7700000000000000001"
	patroniOtherSession  = "move-02"
	patroniOtherCluster  = "other"
)

// patroniSpy records every write that a method sends to the API server.
type patroniSpy struct {
	client.Client
	writes []string
	// before runs ahead of each patch, as another writer that is faster.
	before func()
}

func (s *patroniSpy) record(verb string, obj client.Object, suffix string, body []byte) {
	s.writes = append(s.writes, strings.TrimSpace(fmt.Sprintf("%s %s/%s%s %s",
		verb, obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName(), suffix, body)))
}

func (s *patroniSpy) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	body, err := patch.Data(obj)
	if err != nil {
		return err
	}
	s.record("patch", obj, "", body)
	if s.before != nil {
		s.before()
	}
	return s.Client.Patch(ctx, obj, patch, opts...)
}

func (s *patroniSpy) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	s.record("create", obj, "", nil)
	return s.Client.Create(ctx, obj, opts...)
}

func (s *patroniSpy) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	s.record("update", obj, "", nil)
	return s.Client.Update(ctx, obj, opts...)
}

func (s *patroniSpy) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	s.record("delete", obj, "", nil)
	return s.Client.Delete(ctx, obj, opts...)
}

func (s *patroniSpy) Status() client.SubResourceWriter {
	return patroniSpyStatus{s.Client.Status(), s}
}

type patroniSpyStatus struct {
	client.SubResourceWriter
	spy *patroniSpy
}

func (w patroniSpyStatus) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	body, err := patch.Data(obj)
	if err != nil {
		return err
	}
	w.spy.record("patch", obj, "/status", body)
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func (w patroniSpyStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.spy.record("update", obj, "/status", nil)
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// patroniTarget is a Percona cluster after the copy: stopped, frozen, with
// the Patroni state of its earlier life and no pod.
type patroniTarget struct {
	t   *testing.T
	p   *percona
	spy *patroniSpy
}

// The annotations that Patroni leaves after an ordered stop, as they were read off a stopped cluster.
var (
	patroniLeaderState = map[string]string{
		"optime": "671088736", "failsafe": `{"db-a-0":"https://db-a-0.db-pods:8008/patroni"}`, "slots": `{"db_b":671088736}`,
		"retain_slots": `["db_a","db_b"]`, "acquireTime": "2026-12-05T16:00:27.106245+00:00", "renewTime": "2026-12-05T16:20:07.531207+00:00",
		"transitions": "6", "ttl": "30",
	}
	patroniConfigState = map[string]string{
		"initialize": patroniOldIdentifier,
		"config":     `{"loop_wait":10,"postgresql":{"parameters":{"archive_mode":"on"},"use_pg_rewind":true},"ttl":30}`,
		"history":    `[[1,100663456,"no recovery target specified","2026-12-05T15:10:03.000000+00:00","db-a-0"]]`,
	}
)

// patroniFixture is what newPatroniTarget is about to create. A test changes it first.
type patroniFixture struct {
	obj, up        *unstructured.Unstructured // up carries only the status of the upstream object
	leader, config *metav1.ObjectMeta         // of db-ha and db-ha-config. nil: the object is not created
}

func newPatroniTarget(t *testing.T, change func(f *patroniFixture)) patroniTarget {
	t.Helper()
	d, _ := testDeps(t, "db")
	obj := platformtest.PerconaCluster(d.Cluster.Namespace, "db")
	for _, field := range []string{"pause", "unmanaged"} {
		if err := unstructured.SetNestedField(obj.Object, true, "spec", field); err != nil {
			t.Fatal(err)
		}
	}
	obj.SetAnnotations(map[string]string{AnnotationClaim: testSession})
	endpoints := platformtest.PatroniEndpoints(d.Cluster.Namespace, "db", patroniOldIdentifier)
	leader, config := endpoints[0], endpoints[1]
	leader.Annotations, config.Annotations = maps.Clone(patroniLeaderState), maps.Clone(patroniConfigState)
	f := &patroniFixture{
		obj: obj, up: withIdentifier(&unstructured.Unstructured{Object: map[string]any{}}, patroniOldIdentifier),
		leader: &leader.ObjectMeta, config: &config.ObjectMeta,
	}
	if change != nil {
		change(f)
	}
	apply(t, obj)
	owned := platformtest.PerconaUpstream(obj)
	// The upstream object needs the UID of its owner, so it is made after the owner exists.
	owned.Object["status"] = f.up.Object["status"]
	apply(t, owned)
	if f.leader != nil {
		apply(t, leader)
	}
	if f.config != nil {
		apply(t, config)
	}
	spy := &patroniSpy{Client: k8sClient}
	d.Client = spy
	target := patroniTarget{t: t, p: &percona{d}, spy: spy}
	// The part of this file in the rule that only step start-target lets a database start.
	t.Cleanup(target.neverStarts)
	return target
}

// neverStarts fails on a write that could start or stop a database: the steps
// of this track write Patroni annotations, the status of the upstream object and a backup object, and nothing else.
func (target patroniTarget) neverStarts() {
	target.t.Helper()
	for _, write := range target.spy.writes {
		allowed := strings.HasPrefix(write, "patch Endpoints/") || strings.HasPrefix(write, "patch PostgresCluster/db/status ") ||
			strings.HasPrefix(write, "create PerconaPGBackup/")
		for _, field := range []string{`"pause"`, `"unmanaged"`, `"shutdown"`, `"paused"`, `"replicas"`, `"spec"`} {
			allowed = allowed && !strings.Contains(write, field)
		}
		if !allowed {
			target.t.Errorf("a step after the copy sent %s", write)
		}
	}
}

// annotations reads the annotations and the resource version of one of the Patroni Endpoints.
func (target patroniTarget) annotations(suffix string) (map[string]string, string) {
	target.t.Helper()
	obj, err := target.p.patroniEndpoints(context.Background(), suffix)
	if err != nil || obj == nil {
		target.t.Fatalf("Endpoints db%s: %v, %v", suffix, obj, err)
	}
	return obj.GetAnnotations(), obj.GetResourceVersion()
}

func wantWait(t *testing.T, wait *Wait, err error, reason string, inMessage ...string) {
	t.Helper()
	if err != nil || wait == nil || wait.Reason != reason {
		t.Fatalf("got %+v, %v, want a wait with reason %s", wait, err, reason)
	}
	for _, text := range inMessage {
		if !strings.Contains(wait.Message, text) {
			t.Errorf("the message %q does not name %q", wait.Message, text)
		}
	}
}

func TestPrepareStartSetsInitializeAndRemovesOptime(t *testing.T) {
	ctx := context.Background()
	target := newPatroniTarget(t, nil)
	if wait, err := target.p.PrepareStart(ctx, testIdentifier); wait != nil || err != nil {
		t.Fatalf("PrepareStart = %+v, %v, want done", wait, err)
	}

	config, configVersion := target.annotations("-ha-config")
	wantConfig := maps.Clone(patroniConfigState)
	wantConfig["initialize"] = testIdentifier
	if !maps.Equal(config, wantConfig) {
		t.Errorf("annotations of db-ha-config = %v, want %v", config, wantConfig)
	}
	leader, leaderVersion := target.annotations("-ha")
	wantLeader := maps.Clone(patroniLeaderState)
	delete(wantLeader, "optime")
	if !maps.Equal(leader, wantLeader) {
		t.Errorf("annotations of db-ha = %v, want %v", leader, wantLeader)
	}
	if got := target.p.Facts[FactPreviousSystemIdentifier]; got != patroniOldIdentifier {
		t.Errorf("fact previousSystemIdentifier = %q, want %s", got, patroniOldIdentifier)
	}

	// Each patch names one annotation, and the resource version that the method read.
	if len(target.spy.writes) != 2 {
		t.Fatalf("writes = %q, want two patches", target.spy.writes)
	}
	for i, want := range []string{
		`patch Endpoints/db-ha-config {"metadata":{"annotations":{"initialize":"` + testIdentifier + `"},"resourceVersion":"`,
		`patch Endpoints/db-ha {"metadata":{"annotations":{"optime":null},"resourceVersion":"`,
	} {
		if !strings.HasPrefix(target.spy.writes[i], want) {
			t.Errorf("write %d = %s, want %s...", i, target.spy.writes[i], want)
		}
	}

	// A manager that starts again between this step and the start runs the step once more, and writes nothing.
	again := &percona{target.p.Deps}
	again.Facts = map[string]string{}
	if wait, err := again.PrepareStart(ctx, testIdentifier); wait != nil || err != nil {
		t.Fatalf("the second PrepareStart = %+v, %v, want done", wait, err)
	}
	if len(target.spy.writes) != 2 {
		t.Errorf("the second call wrote %q", target.spy.writes[2:])
	}
	if _, version := target.annotations("-ha-config"); version != configVersion {
		t.Error("the second call changed db-ha-config")
	}
	if _, version := target.annotations("-ha"); version != leaderVersion {
		t.Error("the second call changed db-ha")
	}
	// The identifier of the upstream object is only read: an empty value makes its operator bootstrap a new database.
	up := &unstructured.Unstructured{}
	up.SetGroupVersionKind(perconaUpstreamGVK)
	if err := k8sClient.Get(ctx, target.p.Cluster, up); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := unstructured.NestedString(up.Object, "status", "patroni", "systemIdentifier"); got != patroniOldIdentifier {
		t.Errorf("status.patroni.systemIdentifier of the upstream object = %q, want it as it was", got)
	}
}

func TestPrepareStartWithoutLeaderObjectOrOptime(t *testing.T) {
	for name, change := range map[string]func(f *patroniFixture){
		"no leader object": func(f *patroniFixture) { f.leader = nil },
		"no optime":        func(f *patroniFixture) { delete(f.leader.Annotations, "optime") },
	} {
		t.Run(name, func(t *testing.T) {
			target := newPatroniTarget(t, change)
			if wait, err := target.p.PrepareStart(context.Background(), testIdentifier); wait != nil || err != nil {
				t.Fatalf("PrepareStart = %+v, %v, want done", wait, err)
			}
			if config, _ := target.annotations("-ha-config"); config["initialize"] != testIdentifier {
				t.Errorf("initialize = %q", config["initialize"])
			}
			if len(target.spy.writes) != 1 || !strings.HasPrefix(target.spy.writes[0], "patch Endpoints/db-ha-config ") {
				t.Errorf("writes = %q, want the patch of initialize only", target.spy.writes)
			}
		})
	}
}

// Every wait comes before the first write: a state that is half written is worse than the old one.
func TestPrepareStartWaits(t *testing.T) {
	for name, tc := range map[string]struct {
		change  func(f *patroniFixture)
		reason  string
		message []string
	}{
		"the target is not paused": {
			func(f *patroniFixture) { unstructured.RemoveNestedField(f.obj.Object, "spec", "pause") },
			patroniReasonTargetNotStopped, []string{"spec.pause is false"},
		},
		"the target is not frozen": {
			func(f *patroniFixture) { unstructured.RemoveNestedField(f.obj.Object, "spec", "unmanaged") },
			patroniReasonTargetNotStopped, []string{"spec.unmanaged is false"},
		},
		"a member holds the leader key": {
			func(f *patroniFixture) { f.leader.Annotations["leader"] = "db-a-0" },
			patroniReasonTargetNotStopped, []string{"db-ha", `leader ("db-a-0")`, "remove the annotation"},
		},
		"the target has the identifier of the copy already": {
			func(f *patroniFixture) { withIdentifier(f.up, testIdentifier) },
			patroniReasonSameSystemIdentifier, []string{testIdentifier, "does not start this target", "stanza"},
		},
		"the upstream object has no identifier": {
			func(f *patroniFixture) { withIdentifier(f.up, "") },
			patroniReasonStateMissing, []string{"status.patroni.systemIdentifier"},
		},
		"no config object": {
			func(f *patroniFixture) { f.config = nil }, patroniReasonStateMissing, []string{"db-ha-config does not exist"},
		},
		"a config object of another owner": {
			func(f *patroniFixture) { f.config.Labels = map[string]string{labelCluster: "db"} },
			patroniReasonStateForeign, []string{"db-ha-config"},
		},
		"a leader object of another owner": {
			func(f *patroniFixture) {
				f.leader.Labels = map[string]string{labelCluster: patroniOtherCluster, labelPatroni: patroniOtherCluster + "-ha"}
			},
			patroniReasonStateForeign, []string{"db-ha does not carry"},
		},
		"another session holds the cluster": {
			func(f *patroniFixture) { f.obj.SetAnnotations(map[string]string{AnnotationClaim: patroniOtherSession}) },
			ReasonClaimedByOtherSession, []string{patroniOtherSession},
		},
	} {
		t.Run(name, func(t *testing.T) {
			target := newPatroniTarget(t, tc.change)
			wait, err := target.p.PrepareStart(context.Background(), testIdentifier)
			wantWait(t, wait, err, tc.reason, tc.message...)
			if len(target.spy.writes) > 0 {
				t.Errorf("a waiting step wrote %q", target.spy.writes)
			}
		})
	}

	t.Run("a database pod exists", func(t *testing.T) {
		target := newPatroniTarget(t, nil)
		apply(t, platformtest.DatabasePod(target.p.Cluster.Namespace, "db", testInstance))
		wait, err := target.p.PrepareStart(context.Background(), testIdentifier)
		wantWait(t, wait, err, patroniReasonTargetNotStopped, "1 database pods")
		if len(target.spy.writes) > 0 {
			t.Errorf("a waiting step wrote %q", target.spy.writes)
		}
	})

	// An empty initialize lets the first member decide which database the cluster is.
	for _, identifier := range []string{"", "unknown", "77158 52956"} {
		t.Run(fmt.Sprintf("the identifier %q", identifier), func(t *testing.T) {
			target := newPatroniTarget(t, nil)
			if wait, err := target.p.PrepareStart(context.Background(), identifier); wait != nil || err == nil {
				t.Errorf("PrepareStart(%q) = %+v, %v, want an error", identifier, wait, err)
			}
			if config, _ := target.annotations("-ha-config"); config["initialize"] != patroniOldIdentifier || len(target.spy.writes) > 0 {
				t.Errorf("initialize = %q after %q", config["initialize"], target.spy.writes)
			}
		})
	}
}

// Patroni writes these objects while it runs. A patch must lose against a write that came after the read.
func TestPrepareStartPatchesUnderTheResourceVersion(t *testing.T) {
	ctx := context.Background()
	target := newPatroniTarget(t, nil)
	target.spy.before = func() {
		target.spy.before = nil
		obj, err := target.p.patroniEndpoints(ctx, "-ha-config")
		if err != nil {
			t.Fatal(err)
		}
		patroniAnnotate(obj, func(a map[string]string) { a["history"] = "[]" })
		if err := k8sClient.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	wait, err := target.p.PrepareStart(ctx, testIdentifier)
	if wait != nil || !apierrors.IsConflict(err) {
		t.Fatalf("PrepareStart = %+v, %v, want a conflict", wait, err)
	}
	if config, _ := target.annotations("-ha-config"); config["initialize"] != patroniOldIdentifier {
		t.Errorf("initialize = %q, want the old value after a lost patch", config["initialize"])
	}
	if leader, _ := target.annotations("-ha"); leader["optime"] == "" {
		t.Error("optime went although the patch of initialize failed")
	}
	// The next pass reads again and wins.
	if wait, err := target.p.PrepareStart(ctx, testIdentifier); wait != nil || err != nil {
		t.Fatalf("the next PrepareStart = %+v, %v, want done", wait, err)
	}
	if config, _ := target.annotations("-ha-config"); config["initialize"] != testIdentifier || config["history"] != "[]" {
		t.Errorf("annotations of db-ha-config = %v", config)
	}
}
