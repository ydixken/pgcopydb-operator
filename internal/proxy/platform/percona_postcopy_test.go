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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const (
	postCopyBackup      = "move-proxy-full"
	postCopyRepoHost    = "db-repo-host-0"
	postCopyUsersHash   = "54b889bcc4"
	postCopyInitSQLName = "target-init"
	// The hash that the reset must leave: without it the Percona operator drops extensions.
	postCopyDatabaseRevision = "databaseRevision"
)

// newPostCopyTarget is a Percona cluster that runs on the copied data. status
// is the status of its upstream object, next to the system identifier.
func newPostCopyTarget(t *testing.T, status map[string]any, change func(f *patroniFixture)) (patroniTarget, *platformtest.Exec) {
	t.Helper()
	exec := &platformtest.Exec{}
	target := newPatroniTarget(t, func(f *patroniFixture) {
		unstructured.RemoveNestedField(f.obj.Object, "spec", "pause")
		unstructured.RemoveNestedField(f.obj.Object, "spec", "unmanaged")
		withIdentifier(f.up, testIdentifier)
		maps.Copy(f.up.Object["status"].(map[string]any), status)
		if change != nil {
			change(f)
		}
	})
	target.p.Exec = exec
	return target, exec
}

func (target patroniTarget) get(gvk interface{ String() string }, name string, obj *unstructured.Unstructured) {
	target.t.Helper()
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Namespace: target.p.Cluster.Namespace, Name: name}, obj); err != nil {
		target.t.Fatalf("%s %s: %v", gvk, name, err)
	}
}

func (target patroniTarget) upstreamStatus() map[string]any {
	target.t.Helper()
	up := &unstructured.Unstructured{}
	up.SetGroupVersionKind(perconaUpstreamGVK)
	target.get(perconaUpstreamGVK, "db", up)
	status, _, _ := unstructured.NestedMap(up.Object, "status")
	return status
}

// setUpstreamStatus writes fields of the status of the upstream object, as the Percona operator does.
func (target patroniTarget) setUpstreamStatus(fields map[string]any) {
	target.t.Helper()
	up := &unstructured.Unstructured{}
	up.SetGroupVersionKind(perconaUpstreamGVK)
	target.get(perconaUpstreamGVK, "db", up)
	for field, value := range fields {
		if err := unstructured.SetNestedField(up.Object, value, "status", field); err != nil {
			target.t.Fatal(err)
		}
	}
	if err := k8sClient.Status().Update(context.Background(), up); err != nil {
		target.t.Fatal(err)
	}
}

// repoHost is the pod of the repository host, or a pod that looks like one.
func repoHost(namespace, cluster, name string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: map[string]string{labelCluster: cluster, labelRepoHost: ""}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: containerPGBackRest, Image: "example.test/pgbackrest:2"}}},
		Status:     corev1.PodStatus{Phase: phase},
	}
}

func TestUpgradeStanza(t *testing.T) {
	ctx := context.Background()
	target, exec := newPostCopyTarget(t, nil, nil)
	ns := target.p.Cluster.Namespace

	wait, err := target.p.UpgradeStanza(ctx)
	wantWait(t, wait, err, postCopyReasonRepoHostNotReady, labelRepoHost)

	// A repository host that does not run, the one of another cluster, and a database pod are not the place for the command.
	apply(t, repoHost(ns, "db", postCopyRepoHost, corev1.PodPending), repoHost(ns, patroniOtherCluster, "other-repo-host-0", corev1.PodRunning),
		platformtest.DatabasePod(ns, "db", testInstance))
	wait, err = target.p.UpgradeStanza(ctx)
	wantWait(t, wait, err, postCopyReasonRepoHostNotReady)
	if len(exec.Calls) > 0 {
		t.Fatalf("calls without a repository host: %v", exec.Calls)
	}

	host := &corev1.Pod{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: postCopyRepoHost}, host); err != nil {
		t.Fatal(err)
	}
	host.Status.Phase = corev1.PodRunning
	if err := k8sClient.Status().Update(ctx, host); err != nil {
		t.Fatal(err)
	}

	failing := ""
	exec.Answer = func(_, _ string, argv []string) ([]byte, error) {
		if argv[len(argv)-1] == failing {
			return nil, errors.New("exit code 28 (stderr: ERROR: [028]: backup and archive info files exist but do not match the database)")
		}
		return []byte("completed successfully"), nil
	}
	upgrade := platformtest.Call{Pod: postCopyRepoHost, Container: containerPGBackRest, Argv: strings.Fields("pgbackrest --stanza=db stanza-upgrade")}
	check := platformtest.Call{Pod: postCopyRepoHost, Container: containerPGBackRest, Argv: strings.Fields("pgbackrest --stanza=db check")}
	for _, tc := range []struct {
		failing string
		want    []platformtest.Call
	}{
		{"stanza-upgrade", []platformtest.Call{upgrade}},
		// The upgrade can report success for a stanza that still does not accept the database. Only the check proves it.
		{"check", []platformtest.Call{upgrade, check}},
	} {
		failing, exec.Calls = tc.failing, nil
		wait, err = target.p.UpgradeStanza(ctx)
		wantWait(t, wait, err, postCopyReasonUpgradingStanza, "pgbackrest --stanza=db "+tc.failing, "[028]", postCopyRepoHost)
		if !reflect.DeepEqual(exec.Calls, tc.want) {
			t.Errorf("calls with a failing %s = %v, want %v", tc.failing, exec.Calls, tc.want)
		}
	}

	failing, exec.Calls = "", nil
	if wait, err := target.p.UpgradeStanza(ctx); wait != nil || err != nil {
		t.Fatalf("UpgradeStanza = %+v, %v, want done", wait, err)
	}
	if want := []platformtest.Call{upgrade, check}; !reflect.DeepEqual(exec.Calls, want) {
		t.Errorf("calls = %v, want %v", exec.Calls, want)
	}
	if len(target.spy.writes) > 0 {
		t.Errorf("UpgradeStanza wrote %q to the API server", target.spy.writes)
	}

	// Without pod exec the frame reports ExecUnavailable.
	target.p.Exec = nil
	if wait, err := target.p.UpgradeStanza(ctx); wait != nil || !errors.Is(err, ErrNoExec) {
		t.Errorf("UpgradeStanza without exec = %+v, %v, want ErrNoExec", wait, err)
	}
}

func TestPostCopyTail(t *testing.T) {
	long := strings.Repeat("x", 2*postCopyOutputLimit) + " the cause\n"
	if got := postCopyTail(long); len(got) != postCopyOutputLimit+3 || !strings.HasSuffix(got, "the cause") || !strings.HasPrefix(got, "...") {
		t.Errorf("the tail has %d bytes and ends with %q", len(got), got[len(got)-10:])
	}
	if got := postCopyTail(" short \n"); got != "short" {
		t.Errorf("postCopyTail = %q", got)
	}
}

// postCopyJSON compares a recorded write with the text of a JSON patch.
func postCopyJSON(t *testing.T, got, prefix, want string) {
	t.Helper()
	body, ok := strings.CutPrefix(got, prefix)
	var a, b any
	if !ok || json.Unmarshal([]byte(body), &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
		t.Errorf("write = %s, want %s%s", got, prefix, want)
	}
}

func TestResetStatus(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		status map[string]any
		patch  string
		left   []string
	}{
		"the fields that every cluster has": {
			map[string]any{postCopyUsersRevision: postCopyUsersHash, postCopyInitSQL: postCopyInitSQLName, postCopyDatabaseRevision: "6d5f5c5c9f", "startupInstance": "db-a"},
			`{"status":{"usersRevision":null,"databaseInitSQL":null}}`,
			[]string{postCopyDatabaseRevision, "startupInstance"},
		},
		"with the hashes of pgBouncer and of the exporter": {
			map[string]any{
				postCopyUsersRevision: postCopyUsersHash, postCopyInitSQL: postCopyInitSQLName, postCopyDatabaseRevision: "6d5f5c5c9f",
				"proxy":      map[string]any{"pgBouncer": map[string]any{"postgresRevision": "5c9966f6bc", "readyReplicas": int64(2)}},
				"monitoring": map[string]any{"exporterConfiguration": "559c4c97d6"},
			},
			`{"status":{"usersRevision":null,"databaseInitSQL":null,"proxy":{"pgBouncer":{"postgresRevision":null}},"monitoring":{"exporterConfiguration":null}}}`,
			// A merge patch removes a field and leaves its parent.
			[]string{postCopyDatabaseRevision, "monitoring", "proxy"},
		},
		// A null for a field that is not there is harmless. The patch still names no parent that the object lacks.
		"a cluster whose operator applied nothing yet": {
			nil, `{"status":{"usersRevision":null,"databaseInitSQL":null}}`, nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			target, _ := newPostCopyTarget(t, tc.status, nil)
			if wait, err := target.p.ResetStatus(ctx); wait != nil || err != nil {
				t.Fatalf("ResetStatus = %+v, %v, want done", wait, err)
			}
			if len(target.spy.writes) != 1 {
				t.Fatalf("writes = %q, want one patch", target.spy.writes)
			}
			postCopyJSON(t, target.spy.writes[0], "patch PostgresCluster/db/status ", tc.patch)
			// The database hash stays: without it the Percona operator drops extensions that the target manifest does not enable.
			status := target.upstreamStatus()
			if identifier, _, _ := unstructured.NestedString(status, "patroni", "systemIdentifier"); identifier != testIdentifier {
				t.Errorf("the reset changed status.patroni.systemIdentifier to %q", identifier)
			}
			delete(status, "patroni")
			if got := slices.Sorted(maps.Keys(status)); !slices.Equal(got, tc.left) {
				t.Errorf("status fields after the reset, next to patroni = %v, want %v", got, tc.left)
			}
			if hash, found, _ := unstructured.NestedString(status, "monitoring", "exporterConfiguration"); found {
				t.Errorf("status.monitoring.exporterConfiguration is still %q", hash)
			}
			if readyReplicas, found, _ := unstructured.NestedInt64(status, "proxy", "pgBouncer", "readyReplicas"); found && readyReplicas != 2 {
				t.Errorf("the reset changed status.proxy.pgBouncer.readyReplicas to %d", readyReplicas)
			}
		})
	}

	t.Run("another session holds the cluster", func(t *testing.T) {
		target, _ := newPostCopyTarget(t, map[string]any{postCopyUsersRevision: postCopyUsersHash}, func(f *patroniFixture) {
			f.obj.SetAnnotations(map[string]string{AnnotationClaim: patroniOtherSession})
		})
		wait, err := target.p.ResetStatus(ctx)
		wantWait(t, wait, err, ReasonClaimedByOtherSession)
		if len(target.spy.writes) > 0 {
			t.Errorf("writes = %q", target.spy.writes)
		}
	})
}

func TestStatusSettled(t *testing.T) {
	ctx := context.Background()
	t.Run("without init SQL in the manifest", func(t *testing.T) {
		target, _ := newPostCopyTarget(t, nil, nil)
		wait, err := target.p.StatusSettled(ctx)
		wantWait(t, wait, err, postCopyReasonWaitingForStatus, "status.usersRevision", "spec.users[].databases")
		if strings.Contains(wait.Message, postCopyInitSQL) {
			t.Errorf("the message names init SQL that the manifest does not have: %s", wait.Message)
		}
		target.setUpstreamStatus(map[string]any{postCopyUsersRevision: "69ffc6dfc5"})
		if wait, err := target.p.StatusSettled(ctx); wait != nil || err != nil {
			t.Errorf("StatusSettled = %+v, %v, want done", wait, err)
		}
	})
	t.Run("with init SQL in the manifest", func(t *testing.T) {
		target, _ := newPostCopyTarget(t, nil, func(f *patroniFixture) {
			if err := unstructured.SetNestedField(f.obj.Object, postCopyInitSQLName, "spec", postCopyInitSQL, "name"); err != nil {
				t.Fatal(err)
			}
		})
		wait, err := target.p.StatusSettled(ctx)
		wantWait(t, wait, err, postCopyReasonWaitingForStatus, "status.usersRevision and status.databaseInitSQL")
		target.setUpstreamStatus(map[string]any{postCopyUsersRevision: "69ffc6dfc5"})
		wait, err = target.p.StatusSettled(ctx)
		wantWait(t, wait, err, postCopyReasonWaitingForStatus, "status.databaseInitSQL")
		if strings.Contains(wait.Message, postCopyUsersRevision) {
			t.Errorf("the message names a field that is set: %s", wait.Message)
		}
		target.setUpstreamStatus(map[string]any{postCopyInitSQL: postCopyInitSQLName})
		if wait, err := target.p.StatusSettled(ctx); wait != nil || err != nil {
			t.Errorf("StatusSettled = %+v, %v, want done", wait, err)
		}
		if len(target.spy.writes) > 0 {
			t.Errorf("StatusSettled wrote %q", target.spy.writes)
		}
	})
}

func TestFullBackup(t *testing.T) {
	ctx := context.Background()
	target, _ := newPostCopyTarget(t, nil, nil)
	backup := &unstructured.Unstructured{}
	backup.SetGroupVersionKind(perconaBackupGVK)
	setState := func(state string) {
		t.Helper()
		target.get(perconaBackupGVK, postCopyBackup, backup)
		if err := unstructured.SetNestedField(backup.Object, state, "status", "state"); err != nil {
			t.Fatal(err)
		}
		if err := k8sClient.Status().Update(ctx, backup); err != nil {
			t.Fatal(err)
		}
	}

	wait, err := target.p.FullBackup(ctx, postCopyBackup)
	wantWait(t, wait, err, ReasonBackupRunning, "created", postCopyBackup, "repo1")
	target.get(perconaBackupGVK, postCopyBackup, backup)
	wantSpec := map[string]any{"pgCluster": "db", "repoName": "repo1", "options": []any{"--type=full"}}
	if !reflect.DeepEqual(backup.Object["spec"], wantSpec) {
		t.Errorf("spec = %v, want %v", backup.Object["spec"], wantSpec)
	}
	if got := backup.GetLabels(); !reflect.DeepEqual(got, map[string]string{"pgcopydb-operator.io/proxy-session": testSession}) {
		t.Errorf("labels = %v", got)
	}
	// The backup must stay when the Migration goes.
	if len(backup.GetOwnerReferences()) > 0 {
		t.Errorf("owner references = %v, want none", backup.GetOwnerReferences())
	}
	uid := backup.GetUID()

	for _, state := range []string{"", "Starting", "Running"} {
		if state != "" {
			setState(state)
		}
		wait, err = target.p.FullBackup(ctx, postCopyBackup)
		wantWait(t, wait, err, ReasonBackupRunning, fmt.Sprintf("state %q", state))
	}
	setState("Failed")
	wait, err = target.p.FullBackup(ctx, postCopyBackup)
	wantWait(t, wait, err, postCopyReasonFullBackupFailed, "The target runs", "delete PerconaPGBackup "+target.p.Cluster.Namespace+"/"+postCopyBackup)
	setState("Succeeded")
	if wait, err := target.p.FullBackup(ctx, postCopyBackup); wait != nil || err != nil {
		t.Fatalf("FullBackup = %+v, %v, want done", wait, err)
	}
	target.get(perconaBackupGVK, postCopyBackup, backup)
	if len(target.spy.writes) != 1 || target.spy.writes[0] != "create PerconaPGBackup/"+postCopyBackup || backup.GetUID() != uid {
		t.Errorf("writes = %q, want one create", target.spy.writes)
	}
}

func TestFullBackupDoesNotTakeAnotherObject(t *testing.T) {
	ctx := context.Background()
	target, _ := newPostCopyTarget(t, nil, nil)
	foreign := &unstructured.Unstructured{}
	if err := foreign.UnmarshalJSON([]byte(`{"apiVersion":"pgv2.percona.com/v2","kind":"PerconaPGBackup",` +
		`"metadata":{"name":"` + postCopyBackup + `"},"spec":{"pgCluster":"other","repoName":"repo1"},"status":{"state":"Succeeded"}}`)); err != nil {
		t.Fatal(err)
	}
	foreign.SetNamespace(target.p.Cluster.Namespace)
	apply(t, foreign)
	wait, err := target.p.FullBackup(ctx, postCopyBackup)
	wantWait(t, wait, err, postCopyReasonFullBackupFailed, `cluster "other"`)

	// A cluster without a repository cannot make a backup, and the step says so in place of an object that fails.
	bare, _ := newPostCopyTarget(t, nil, func(f *patroniFixture) { unstructured.RemoveNestedField(f.obj.Object, "spec", "backups") })
	wait, err = bare.p.FullBackup(ctx, postCopyBackup)
	wantWait(t, wait, err, postCopyReasonFullBackupFailed, "spec.backups.pgbackrest.repos")
	if len(bare.spy.writes)+len(target.spy.writes) > 0 {
		t.Errorf("writes = %q and %q, want none", bare.spy.writes, target.spy.writes)
	}
}

// The backup has no owner, so the one of an earlier copy with the same
// Migration name is still there. It holds the data from before this copy.
func TestFullBackupDoesNotTakeTheBackupOfAnotherSession(t *testing.T) {
	ctx := context.Background()
	for name, labels := range map[string]string{
		"an earlier session": `,"labels":{"pgcopydb-operator.io/proxy-session":"rehearsal-00"}`,
		"no session":         "",
	} {
		target, _ := newPostCopyTarget(t, nil, nil)
		stale := &unstructured.Unstructured{}
		if err := stale.UnmarshalJSON([]byte(`{"apiVersion":"pgv2.percona.com/v2","kind":"PerconaPGBackup",` +
			`"metadata":{"name":"` + postCopyBackup + `"` + labels + `},` +
			`"spec":{"pgCluster":"db","repoName":"repo1","options":["--type=full"]},"status":{"state":"Succeeded"}}`)); err != nil {
			t.Fatal(err)
		}
		stale.SetNamespace(target.p.Cluster.Namespace)
		apply(t, stale)
		wait, err := target.p.FullBackup(ctx, postCopyBackup)
		if wait == nil && err == nil {
			t.Fatalf("%s: FullBackup is done for session %q with a backup that this session did not make", name, target.p.Session)
		}
		wantWait(t, wait, err, postCopyReasonFullBackupFailed, "not the backup of proxy session", testSession, "delete")
		if len(target.spy.writes) > 0 {
			t.Errorf("%s: writes = %q, want none", name, target.spy.writes)
		}
	}
}
