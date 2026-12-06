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
	"reflect"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

const (
	perconaA, perconaB, perconaC          = "db-a", "db-b", "db-c"
	perconaPodA, perconaPodB, perconaPodC = perconaA + "-0", perconaB + "-0", perconaC + "-0"

	perconaRoleSQL    = "select pg_is_in_recovery(), system_identifier from pg_control_system()"
	perconaReplicaSQL = "select count(*) from pg_stat_replication where state = 'streaming'"

	perconaClaimAndPause = `PerconaPGCluster {"metadata":{"annotations":{"pgcopydb-operator.io/proxy-claim":"move-01"}},"spec":{"pause":true}}`
	perconaClaimOnly     = `PerconaPGCluster {"metadata":{"annotations":{"pgcopydb-operator.io/proxy-claim":"move-01"}}}`
	perconaFreezePatch   = `PerconaPGCluster {"spec":{"unmanaged":true}}`
	perconaUnfreeze      = `PerconaPGCluster {"spec":{"unmanaged":false}}`
	perconaUnpause       = `PerconaPGCluster {"spec":{"pause":false}}`
)

// perconaWrites is the client of a connector under test. It records every
// patch, and fails the test on any other write: the ClusterRole of the
// connectors has only get and patch on a PerconaPGCluster, which envtest does not enforce.
type perconaWrites struct {
	client.Client
	t       *testing.T
	patches []string
}

func (c *perconaWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}
	var body map[string]any
	if err := json.Unmarshal(data, &body); err != nil {
		return err
	}
	// The resourceVersion is the precondition of the patch and not a change, so it is not part of the record.
	meta, _ := body["metadata"].(map[string]any)
	if meta["resourceVersion"] == nil {
		c.t.Errorf("the patch %s has no resourceVersion as its precondition", data)
	}
	delete(meta, "resourceVersion")
	if len(meta) == 0 {
		delete(body, "metadata")
	}
	out, err := json.Marshal(body)
	if err != nil {
		return err
	}
	c.patches = append(c.patches, obj.GetObjectKind().GroupVersionKind().Kind+" "+string(out))
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func (c *perconaWrites) Create(_ context.Context, obj client.Object, _ ...client.CreateOption) error {
	c.t.Errorf("the connector created %T %s", obj, obj.GetName())
	return nil
}

func (c *perconaWrites) Update(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
	c.t.Errorf("the connector updated %T %s", obj, obj.GetName())
	return nil
}

func (c *perconaWrites) Delete(_ context.Context, obj client.Object, _ ...client.DeleteOption) error {
	c.t.Errorf("the connector deleted %T %s", obj, obj.GetName())
	return nil
}

func (c *perconaWrites) want(patches ...string) {
	c.t.Helper()
	if !slices.Equal(c.patches, patches) {
		c.t.Fatalf("patches = %q, want %q", c.patches, patches)
	}
}

// perconaTarget is a connector for the cluster "db" in a new namespace.
func perconaTarget(t *testing.T) (*percona, *perconaWrites, *platformtest.Exec) {
	t.Helper()
	d, exec := testDeps(t, "db")
	writes := &perconaWrites{Client: k8sClient, t: t}
	d.Client = writes
	return &percona{d}, writes, exec
}

// perconaFixture is a PerconaPGCluster that runs: its upstream object with an
// identifier, one StatefulSet with two claims and a ready pod per instance,
// and the Endpoints of Patroni with the first instance as the leader.
func perconaFixture(t *testing.T, d Deps, instances ...string) (up *unstructured.Unstructured) {
	t.Helper()
	ns, name := d.Cluster.Namespace, d.Cluster.Name
	pg := platformtest.PerconaCluster(ns, name)
	apply(t, pg)
	up = withIdentifier(platformtest.PerconaUpstream(pg), testIdentifier)
	apply(t, up)
	for _, instance := range instances {
		perconaInstance(t, platformtest.InstanceSet(up, name, instance))
		apply(t, platformtest.DatabasePod(ns, name, instance))
	}
	endpoints := platformtest.PatroniEndpoints(ns, name, testIdentifier)
	if len(instances) > 0 {
		endpoints[0].Annotations["leader"] = instances[0] + "-0"
	}
	apply(t, endpoints[0], endpoints[1])
	return up
}

// perconaInstance creates an instance StatefulSet and the two claims that a Percona instance has.
func perconaInstance(t *testing.T, sts *appsv1.StatefulSet) {
	t.Helper()
	apply(t, sts)
	for _, pvc := range platformtest.Claims(nil, sts.Labels[labelCluster], sts.Name) {
		pvc.Namespace = sts.Namespace
		apply(t, pvc)
	}
}

// perconaEdit changes the spec, the metadata and the status of a cluster object, as a human or the Percona operator does.
func perconaEdit(t *testing.T, d Deps, gvk schema.GroupVersionKind, mutate func(*unstructured.Unstructured)) {
	t.Helper()
	obj := fetch(t, d, gvk)
	mutate(obj)
	status, hasStatus := obj.Object["status"]
	if err := k8sClient.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
	if hasStatus {
		obj.Object["status"] = status
		if err := k8sClient.Status().Update(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
}

func perconaSet(field string, value any) func(*unstructured.Unstructured) {
	return func(o *unstructured.Unstructured) {
		if err := unstructured.SetNestedField(o.Object, value, "spec", field); err != nil {
			panic(err)
		}
	}
}

func perconaClaim(session string) func(*unstructured.Unstructured) {
	return func(o *unstructured.Unstructured) {
		if session == "" {
			o.SetAnnotations(nil)
			return
		}
		o.SetAnnotations(map[string]string{AnnotationClaim: session})
	}
}

// perconaOperator plays one reconcile of the Percona operator. While the
// cluster is unmanaged it sets only spec.paused of the upstream object, and
// the upstream reconcile reports that. Else it copies spec.pause to spec.shutdown.
func perconaOperator(t *testing.T, d Deps) {
	t.Helper()
	pg := fetch(t, d, perconaClusterGVK)
	unmanaged := perconaFlag(pg, "unmanaged")
	perconaEdit(t, d, perconaUpstreamGVK, func(up *unstructured.Unstructured) {
		perconaSet("paused", unmanaged)(up)
		if !unmanaged {
			perconaSet("shutdown", perconaFlag(pg, "pause"))(up)
		}
	})
	perconaEdit(t, d, perconaUpstreamGVK, func(up *unstructured.Unstructured) {
		var conditions []any
		if unmanaged {
			conditions = perconaPausedCondition(up.GetGeneration())
		}
		if err := unstructured.SetNestedSlice(up.Object, conditions, "status", "conditions"); err != nil {
			t.Fatal(err)
		}
	})
}

// perconaPausedCondition is what the upstream reconcile reports for a paused cluster.
func perconaPausedCondition(observedGeneration int64) []any {
	condition, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&metav1.Condition{
		Type: "Progressing", Status: metav1.ConditionFalse, Reason: "Paused", ObservedGeneration: observedGeneration,
		LastTransitionTime: metav1.Now(), Message: "No spec changes will be applied",
	})
	if err != nil {
		panic(err)
	}
	return []any{condition}
}

// perconaStopInstances plays the stop of every instance: no replica, no pod. The leader key of Patroni stays.
func perconaStopInstances(t *testing.T, d Deps) {
	t.Helper()
	ctx := context.Background()
	sets := &appsv1.StatefulSetList{}
	if err := k8sClient.List(ctx, sets, client.InNamespace(d.Cluster.Namespace)); err != nil {
		t.Fatal(err)
	}
	for i := range sets.Items {
		sets.Items[i].Status.Replicas, sets.Items[i].Status.ReadyReplicas = 0, 0
		if err := k8sClient.Status().Update(ctx, &sets.Items[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := k8sClient.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(d.Cluster.Namespace), client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
}

// perconaDropLeader removes the leader key from the leader object, as Patroni does in an ordered stop.
func perconaDropLeader(t *testing.T, d Deps) {
	t.Helper()
	ctx := context.Background()
	leader := platformtest.PatroniEndpoints(d.Cluster.Namespace, d.Cluster.Name, "")[0]
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(leader), leader); err != nil {
		t.Fatal(err)
	}
	delete(leader.Annotations, "leader")
	if err := k8sClient.Update(ctx, leader); err != nil {
		t.Fatal(err)
	}
}

// perconaStopped takes a running fixture to the state after an ordered stop.
// With frozen, the cluster is unmanaged too and its upstream object reports the pause.
func perconaStopped(t *testing.T, d Deps, frozen bool) {
	t.Helper()
	perconaEdit(t, d, perconaClusterGVK, perconaSet("pause", true))
	perconaOperator(t, d)
	perconaStopInstances(t, d)
	perconaDropLeader(t, d)
	if frozen {
		perconaEdit(t, d, perconaClusterGVK, perconaSet("unmanaged", true))
		perconaOperator(t, d)
	}
}

func perconaWantWait(t *testing.T, wait *Wait, err error, reason string, parts ...string) {
	t.Helper()
	if err != nil || wait == nil || wait.Reason != reason {
		t.Fatalf("got %+v, %v, want a Wait with reason %s", wait, err, reason)
	}
	for _, part := range parts {
		if !strings.Contains(wait.Message, part) {
			t.Errorf("the message %q does not name %q", wait.Message, part)
		}
	}
}

func perconaWantDone(t *testing.T, wait *Wait, err error) {
	t.Helper()
	if wait != nil || err != nil {
		t.Fatalf("got %+v, %v, want done", wait, err)
	}
}

func perconaBackup(namespace, name, cluster, state string) *unstructured.Unstructured {
	backup := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "pgv2.percona.com/v2", "kind": "PerconaPGBackup",
		"metadata": map[string]any{"namespace": namespace, "name": name},
		"spec":     map[string]any{"pgCluster": cluster, "repoName": "repo1"},
	}}
	perconaReport(state, 0, 0)(backup)
	return backup
}

// perconaReport is a mutate function for a status: the state, and for a cluster the ready instances of size.
func perconaReport(state string, ready, size int64) func(*unstructured.Unstructured) {
	return func(o *unstructured.Unstructured) {
		err := unstructured.SetNestedField(o.Object, state, "status", "state")
		if size > 0 {
			err = errors.Join(err, unstructured.SetNestedMap(o.Object, map[string]any{"ready": ready, "size": size}, "status", "postgres"))
		}
		if err != nil {
			panic(err)
		}
	}
}

func TestPerconaStop(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d, ns := p.Deps, p.Cluster.Namespace
	perconaFixture(t, d, perconaB, perconaA, perconaC)

	perconaEdit(t, d, perconaClusterGVK, perconaClaim("move-00"))
	wait, err := p.Stop(ctx)
	perconaWantWait(t, wait, err, ReasonClaimedByOtherSession, "move-00")
	perconaEdit(t, d, perconaClusterGVK, perconaClaim(""))

	sync := platformtest.PatroniEndpoints(ns, "db", "")[0]
	sync.Name = "db-ha-sync"
	apply(t, sync)
	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonSynchronousMode, "db-ha-sync")
	if err := k8sClient.Delete(ctx, sync); err != nil {
		t.Fatal(err)
	}

	perconaEdit(t, d, perconaClusterGVK, perconaSet("unmanaged", true))
	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonUnmanaged, "spec.unmanaged")
	perconaEdit(t, d, perconaClusterGVK, perconaSet("unmanaged", false))

	// Only a backup of this cluster that is not at its end blocks the stop.
	running := perconaBackup(ns, "nightly", "db", "Running")
	apply(t, running, perconaBackup(ns, "old", "db", "Succeeded"), perconaBackup(ns, "broken", "db", "Failed"),
		perconaBackup(ns, "elsewhere", "other", "Running"))
	for _, state := range []string{"Running", "Starting"} {
		perconaReport(state, 0, 0)(running)
		if err := k8sClient.Status().Update(ctx, running); err != nil {
			t.Fatal(err)
		}
		wait, err = p.Stop(ctx)
		perconaWantWait(t, wait, err, ReasonBackupRunning, "nightly", state)
	}
	writes.want() // Nothing is written while a stop would not work.
	perconaReport("Succeeded", 0, 0)(running)
	if err := k8sClient.Status().Update(ctx, running); err != nil {
		t.Fatal(err)
	}

	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping)
	writes.want(perconaClaimAndPause)

	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping,
		"spec.shutdown", "StatefulSet "+perconaA+" has 1 replicas", "pod "+perconaPodC+" exists", `annotation leader ("`+perconaPodB+`")`)

	perconaOperator(t, d)
	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "StatefulSet "+perconaB+" has 1 replicas", "pod "+perconaPodA+" exists")
	if strings.Contains(wait.Message, "spec.shutdown") {
		t.Errorf("the upstream object has the stop, and the message still names it: %s", wait.Message)
	}

	// The pods are gone and the leader key stays: the leader pod was killed.
	perconaStopInstances(t, d)
	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, `annotation leader ("`+perconaPodB+`")`, "remove the annotation")
	if strings.Contains(wait.Message, "pod db-") || strings.Contains(wait.Message, "replicas") {
		t.Errorf("no instance is left, and the message names one: %s", wait.Message)
	}

	perconaDropLeader(t, d)
	wait, err = p.Stop(ctx)
	perconaWantDone(t, wait, err)

	// One pod that comes back, or one replica in a status, is not a stopped cluster.
	apply(t, platformtest.DatabasePod(ns, "db", perconaA))
	wait, err = p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "pod "+perconaPodA+" exists")
	perconaStopInstances(t, d)

	// Patroni makes the leader object again, so a cluster without it is stopped too.
	leader := platformtest.PatroniEndpoints(ns, "db", "")[0]
	if err := k8sClient.Delete(ctx, leader); err != nil {
		t.Fatal(err)
	}
	wait, err = p.Stop(ctx)
	perconaWantDone(t, wait, err)
	writes.want(perconaClaimAndPause)
}

func TestPerconaStopResumed(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA, perconaB)

	// Both switches set at once: the Percona operator never copies the stop, and the database runs.
	perconaEdit(t, d, perconaClusterGVK, func(o *unstructured.Unstructured) {
		perconaSet("pause", true)(o)
		perconaSet("unmanaged", true)(o)
	})
	perconaOperator(t, d)
	wait, err := p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonUnmanaged, "Set spec.unmanaged to false")
	writes.want()

	// A cluster that an earlier Migration of the session stopped and froze, and released.
	perconaEdit(t, d, perconaClusterGVK, perconaSet("unmanaged", false))
	perconaStopped(t, d, true)
	wait, err = p.Stop(ctx)
	perconaWantDone(t, wait, err)
	writes.want(perconaClaimOnly)
	wait, err = p.Stop(ctx)
	perconaWantDone(t, wait, err)
	writes.want(perconaClaimOnly)
}

// A target with the claim of the session and without the stop is one that Start
// made. A second receiver of the session, with its stored approval, must not stop it.
func TestPerconaStopOfAStartedTarget(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA, perconaB)
	perconaEdit(t, d, perconaClusterGVK, perconaClaim(testSession))

	for range 2 {
		wait, err := p.Stop(ctx)
		perconaWantWait(t, wait, err, perconaReasonStarted, testSession, "does not stop it again", "a new session id")
	}
	writes.want()
	if pg := fetch(t, d, perconaClusterGVK); perconaFlag(pg, "pause") {
		t.Error("spec.pause is true on the target that runs the copied data")
	}

	// Without the claim the cluster is one that no Migration of the session touched: the stop is its first effect.
	perconaEdit(t, d, perconaClusterGVK, perconaClaim(""))
	wait, err := p.Stop(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping)
	writes.want(perconaClaimAndPause)
}

func TestPerconaStopWithoutInstances(t *testing.T) {
	p, writes, _ := perconaTarget(t)
	perconaFixture(t, p.Deps)
	perconaStopped(t, p.Deps, false)
	// No StatefulSet is not "no replica": the labels or the owner are not what this connector knows.
	_, err := p.Stop(context.Background())
	wantRefusal(t, err, ReasonInstanceNotFound)
	_, err = p.Freeze(context.Background())
	wantRefusal(t, err, ReasonInstanceNotFound)
	writes.want(perconaClaimOnly)
}

func TestPerconaFreeze(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA, perconaB)

	// The stop is observed before spec.unmanaged is written.
	wait, err := p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "spec.pause")
	perconaEdit(t, d, perconaClusterGVK, perconaSet("pause", true))
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "spec.shutdown")
	perconaOperator(t, d)
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "pod "+perconaPodA+" exists")
	perconaStopInstances(t, d)
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "annotation leader")
	perconaDropLeader(t, d)

	perconaEdit(t, d, perconaClusterGVK, perconaClaim("move-00"))
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, ReasonClaimedByOtherSession)
	perconaEdit(t, d, perconaClusterGVK, perconaClaim(testSession))
	writes.want()

	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonFreezing)
	writes.want(perconaFreezePatch)

	// Neither the condition alone nor the upstream spec alone proves the freeze:
	// the upstream reconcile must report the pause for the generation that has it.
	perconaEdit(t, d, perconaUpstreamGVK, func(up *unstructured.Unstructured) {
		_ = unstructured.SetNestedSlice(up.Object, perconaPausedCondition(up.GetGeneration()), "status", "conditions")
	})
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonFreezing)
	perconaEdit(t, d, perconaUpstreamGVK, func(up *unstructured.Unstructured) {
		perconaSet("paused", true)(up)
		unstructured.RemoveNestedField(up.Object, "status", "conditions")
	})
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonFreezing)
	perconaEdit(t, d, perconaUpstreamGVK, func(up *unstructured.Unstructured) {
		_ = unstructured.SetNestedSlice(up.Object, perconaPausedCondition(up.GetGeneration()-1), "status", "conditions")
	})
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonFreezing)

	perconaOperator(t, d)
	wait, err = p.Freeze(ctx)
	perconaWantDone(t, wait, err)

	// A frozen cluster whose database came back is not frozen for a copy.
	apply(t, platformtest.DatabasePod(d.Cluster.Namespace, "db", perconaB))
	wait, err = p.Freeze(ctx)
	perconaWantWait(t, wait, err, perconaReasonStopping, "pod "+perconaPodB+" exists")
	writes.want(perconaFreezePatch)
}

func TestPerconaInstances(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d, ns := p.Deps, p.Cluster.Namespace
	perconaFixture(t, d, perconaC, perconaA, perconaB)

	// Another cluster in the namespace, and a StatefulSet with the labels of db that the other cluster controls.
	other := platformtest.PerconaCluster(ns, "other")
	apply(t, other)
	otherUp := platformtest.PerconaUpstream(other)
	apply(t, otherUp)
	perconaInstance(t, platformtest.InstanceSet(otherUp, "other", "other-a"))
	perconaInstance(t, platformtest.InstanceSet(otherUp, "db", "db-stray"))

	got, err := p.Instances(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]v1beta1.ProxyInstance, 0, 3)
	for _, name := range []string{perconaA, perconaB, perconaC} {
		want = append(want, v1beta1.ProxyInstance{Name: name, Volumes: v1beta1.ProxyVolumes{
			PGData: v1beta1.ProxyVolume{ClaimName: name + "-pgdata", Directory: testDataDir},
			PGWAL:  &v1beta1.ProxyVolume{ClaimName: name + "-pgwal", Directory: testWALDir},
		}})
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Instances = %+v, want %+v", got, want)
	}
	if p.Facts[FactInstances] != perconaA+","+perconaB+","+perconaC {
		t.Errorf("the fact instances = %q", p.Facts[FactInstances])
	}
	writes.want()
}

func TestPerconaInstancesRefused(t *testing.T) {
	ctx := context.Background()
	volumes := platformtest.InstanceSet(platformtest.PerconaCluster("x", "x"), "db", perconaB).Spec.Template.Spec.Volumes
	tablespace := *volumes[0].DeepCopy()
	tablespace.Name, tablespace.PersistentVolumeClaim.ClaimName = "tablespace-fast", perconaB+"-fast"
	for name, tc := range map[string]struct {
		volumes []corev1.Volume
		claims  bool
		reason  string
	}{
		"no StatefulSet":     {reason: ReasonInstanceNotFound},
		"no WAL volume":      {volumes: volumes[:1], claims: true, reason: ReasonVolumesUnsupported},
		"no data volume":     {volumes: volumes[1:], claims: true, reason: ReasonVolumesUnsupported},
		"a third volume":     {volumes: append(slices.Clone(volumes), tablespace), claims: true, reason: ReasonVolumesUnsupported},
		"the claims missing": {volumes: volumes, reason: ReasonVolumesUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			p, writes, _ := perconaTarget(t)
			up := perconaFixture(t, p.Deps)
			if tc.volumes != nil {
				// One instance that the copy can take does not make the cluster one that it can take.
				perconaInstance(t, platformtest.InstanceSet(up, "db", perconaA))
				bad := platformtest.InstanceSet(up, "db", perconaB)
				bad.Spec.Template.Spec.Volumes = tc.volumes
				if tc.claims {
					perconaInstance(t, bad)
				} else {
					apply(t, bad)
				}
			}
			got, err := p.Instances(ctx)
			wantRefusal(t, err, tc.reason)
			if got != nil || p.Facts[FactInstances] != "" {
				t.Errorf("a refused cluster gave instances %v and the fact %q", got, p.Facts[FactInstances])
			}
			writes.want()
		})
	}
}

func TestPerconaStart(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA, perconaB)
	perconaStopped(t, d, true)
	flags := func() (pause, unmanaged bool) {
		pg := fetch(t, d, perconaClusterGVK)
		return perconaFlag(pg, "pause"), perconaFlag(pg, "unmanaged")
	}

	perconaEdit(t, d, perconaClusterGVK, perconaClaim("move-00"))
	wait, err := p.Start(ctx)
	perconaWantWait(t, wait, err, ReasonClaimedByOtherSession)
	writes.want()
	perconaEdit(t, d, perconaClusterGVK, perconaClaim(testSession))

	// The freeze goes first, and the stop stays until the upstream object has that.
	wait, err = p.Start(ctx)
	perconaWantWait(t, wait, err, perconaReasonUnfreezing)
	writes.want(perconaUnfreeze)
	wait, err = p.Start(ctx)
	perconaWantWait(t, wait, err, perconaReasonUnfreezing, "spec.paused")
	writes.want(perconaUnfreeze)
	if pause, unmanaged := flags(); !pause || unmanaged {
		t.Fatalf("while the upstream object is paused: pause %v, unmanaged %v, want true, false", pause, unmanaged)
	}

	perconaOperator(t, d)
	wait, err = p.Start(ctx)
	perconaWantDone(t, wait, err)
	writes.want(perconaUnfreeze, perconaUnpause)
	if pause, unmanaged := flags(); pause || unmanaged {
		t.Fatalf("after the start: pause %v, unmanaged %v, want false, false", pause, unmanaged)
	}

	// A second call after a manager restart writes nothing.
	wait, err = p.Start(ctx)
	perconaWantDone(t, wait, err)
	writes.want(perconaUnfreeze, perconaUnpause)
}

func TestPerconaHealthy(t *testing.T) {
	ctx := context.Background()
	p, writes, exec := perconaTarget(t)
	d, ns := p.Deps, p.Cluster.Namespace
	perconaFixture(t, d, perconaA, perconaB, perconaC)
	status := func(state string, ready int64) {
		perconaEdit(t, d, perconaClusterGVK, perconaReport(state, ready, 3))
	}
	answers := map[string]map[string]string{
		perconaPodA: {perconaRoleSQL: "t|" + testIdentifier + "\n"},
		perconaPodB: {perconaRoleSQL: "f|" + testIdentifier + "\n", perconaReplicaSQL: "2\n"},
		perconaPodC: {perconaRoleSQL: "t|" + testIdentifier + "\n"},
	}
	exec.Answer = platformtest.SQL(answers)
	healthy := func() (*Wait, error) { return p.Healthy(ctx, testIdentifier) }

	// The state was ready with one of three pods up, so the pods are read first.
	status("ready", 3)
	pod := &corev1.Pod{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: perconaPodB}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions[0].Status = corev1.ConditionFalse
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Delete(ctx, platformtest.DatabasePod(ns, "db", perconaC), client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	wait, err := healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, perconaPodB+", "+perconaPodC, "container database")
	if strings.Contains(wait.Message, perconaPodA) {
		t.Errorf("the message names a ready pod: %s", wait.Message)
	}
	pod.Status.Conditions[0].Status = corev1.ConditionTrue
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	apply(t, platformtest.DatabasePod(ns, "db", perconaC))

	status("initializing", 3)
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, `"initializing"`)
	status("ready", 1)
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, "1 of 3")
	if len(exec.Calls) != 0 {
		t.Fatalf("SQL ran before every pod was ready: %+v", exec.Calls)
	}
	status("ready", 3)

	wait, err = healthy()
	perconaWantDone(t, wait, err)
	for _, call := range exec.Calls {
		if call.Container != containerDatabase || !slices.Contains(call.Argv, "dbname='postgres'") {
			t.Errorf("SQL call %+v, want the container database and the database postgres", call)
		}
	}
	if len(exec.Calls) != 4 {
		t.Errorf("%d SQL calls, want one per instance and one on the leader", len(exec.Calls))
	}

	answers[perconaPodC][perconaRoleSQL] = "t|7700000000000000001\n"
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonIdentifierMismatch, perconaPodC, "7700000000000000001", testIdentifier)
	answers[perconaPodC][perconaRoleSQL] = "t|" + testIdentifier + "\n"

	answers[perconaPodB][perconaRoleSQL] = "t|" + testIdentifier + "\n"
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, "has 0")
	answers[perconaPodB][perconaRoleSQL] = "f|" + testIdentifier + "\n"
	answers[perconaPodA][perconaRoleSQL] = "f|" + testIdentifier + "\n"
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, "has 2", perconaPodA+", "+perconaPodB)
	answers[perconaPodA][perconaRoleSQL] = "t|" + testIdentifier + "\n"

	answers[perconaPodB][perconaReplicaSQL] = "1\n"
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForReplicas, perconaPodB, "2 streaming replicas", `"1"`)
	delete(answers[perconaPodB], perconaReplicaSQL)
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForReplicas, "no answer")
	answers[perconaPodB][perconaReplicaSQL] = "2\n"

	// A pod that does not answer yet is a wait with the cause, not an error with a backoff.
	delete(answers[perconaPodA], perconaRoleSQL)
	wait, err = healthy()
	perconaWantWait(t, wait, err, perconaReasonWaitingForLeader, perconaPodA+" does not answer SQL")
	answers[perconaPodA][perconaRoleSQL] = "t|" + testIdentifier + "\n"

	// An empty identifier is the identifier of no instance.
	wait, err = p.Healthy(ctx, "")
	perconaWantWait(t, wait, err, perconaReasonIdentifierMismatch)

	p.Exec = nil
	if _, err := healthy(); !errors.Is(err, ErrNoExec) {
		t.Errorf("Healthy without pod exec = %v, want ErrNoExec", err)
	}
	writes.want()
}

func TestPerconaRelease(t *testing.T) {
	ctx := context.Background()
	p, writes, _ := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA)
	perconaStopped(t, d, true)
	state := func() (pause, unmanaged bool, annotations map[string]string) {
		pg := fetch(t, d, perconaClusterGVK)
		return perconaFlag(pg, "pause"), perconaFlag(pg, "unmanaged"), pg.GetAnnotations()
	}

	// Without the claim of this session nothing is released.
	for _, claim := range []string{"", "move-00"} {
		perconaEdit(t, d, perconaClusterGVK, perconaClaim(claim))
		wait, err := p.Release(ctx, true)
		perconaWantDone(t, wait, err)
		if _, _, annotations := state(); annotations[AnnotationClaim] != claim || annotations[AnnotationCompleted] != "" {
			t.Errorf("claim %q: the annotations are %v after the release", claim, annotations)
		}
	}
	writes.want()

	for _, completed := range []bool{false, true} {
		perconaEdit(t, d, perconaClusterGVK, perconaClaim(testSession))
		wait, err := p.Release(ctx, completed)
		perconaWantDone(t, wait, err)
		pause, unmanaged, annotations := state()
		if !pause || !unmanaged {
			t.Errorf("completed %v: pause %v, unmanaged %v: the release must leave the target stopped and frozen", completed, pause, unmanaged)
		}
		if _, claimed := annotations[AnnotationClaim]; claimed || (annotations[AnnotationCompleted] == testSession) != completed {
			t.Errorf("completed %v: the annotations are %v", completed, annotations)
		}
	}
	if len(writes.patches) != 2 {
		t.Fatalf("patches = %q, want one per release", writes.patches)
	}
	for _, patch := range writes.patches {
		if strings.Contains(patch, "spec") {
			t.Errorf("the release patch %s changes the spec", patch)
		}
	}
}

// The never-start rule for the target: over a whole copy, with an abort and a
// resume in it, only Start lifts the stop or the freeze, and nothing but the PerconaPGCluster is written.
func TestPerconaOnlyStartLiftsTheStop(t *testing.T) {
	ctx := context.Background()
	p, writes, exec := perconaTarget(t)
	d := p.Deps
	perconaFixture(t, d, perconaA, perconaB)
	exec.Answer = platformtest.SQL(map[string]map[string]string{
		perconaPodA: {perconaRoleSQL: "f|" + testIdentifier, perconaReplicaSQL: "1"},
		perconaPodB: {perconaRoleSQL: "t|" + testIdentifier},
	})
	step := func(name string, call func() (*Wait, error)) {
		t.Helper()
		for range 3 {
			wait, err := call()
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if wait == nil {
				return
			}
			// The test is the Percona operator and the kubelet for what the step waits for.
			perconaOperator(t, d)
			if wait.Reason == perconaReasonStopping {
				perconaStopInstances(t, d)
				perconaDropLeader(t, d)
			}
		}
		t.Fatalf("%s is not done after three calls", name)
	}
	instances := func() (*Wait, error) {
		_, err := p.Instances(ctx)
		return nil, err
	}

	step("Instances", instances)
	step("Stop", func() (*Wait, error) { return p.Stop(ctx) })
	step("Freeze", func() (*Wait, error) { return p.Freeze(ctx) })
	// The Migration is deleted, and a new one of the same session goes on.
	step("Release", func() (*Wait, error) { return p.Release(ctx, false) })
	step("Stop", func() (*Wait, error) { return p.Stop(ctx) })
	step("Freeze", func() (*Wait, error) { return p.Freeze(ctx) })
	step("Instances", instances)
	before := len(writes.patches)
	for _, patch := range writes.patches {
		for _, forbidden := range []string{"false", "shutdown", "paused", "replicas"} {
			if strings.Contains(patch, forbidden) {
				t.Errorf("before the start the connector sent %s", patch)
			}
		}
	}
	if pg := fetch(t, d, perconaClusterGVK); !perconaFlag(pg, "pause") || !perconaFlag(pg, "unmanaged") {
		t.Fatal("the target is not stopped and frozen before the start")
	}

	step("Start", func() (*Wait, error) { return p.Start(ctx) })
	if got := writes.patches[before:]; !slices.Equal(got, []string{perconaUnfreeze, perconaUnpause}) {
		t.Errorf("Start sent %q, want the freeze lifted first and the stop second", got)
	}
	// The cluster runs again: two ready pods and the state that the Percona operator reports.
	for _, instance := range []string{perconaA, perconaB} {
		apply(t, platformtest.DatabasePod(d.Cluster.Namespace, "db", instance))
	}
	perconaEdit(t, d, perconaClusterGVK, perconaReport("ready", 2, 2))
	step("Healthy", func() (*Wait, error) { return p.Healthy(ctx, testIdentifier) })
	step("Release", func() (*Wait, error) { return p.Release(ctx, true) })
	for _, patch := range writes.patches[before+2:] {
		if strings.Contains(patch, "spec") {
			t.Errorf("after the start the connector sent %s", patch)
		}
	}
	for _, patch := range writes.patches {
		if !strings.HasPrefix(patch, "PerconaPGCluster ") {
			t.Errorf("the connector patched another object: %s", patch)
		}
	}
	pg := fetch(t, d, perconaClusterGVK)
	if perconaFlag(pg, "pause") || perconaFlag(pg, "unmanaged") || pg.GetAnnotations()[AnnotationCompleted] != testSession {
		t.Errorf("at the end: spec %v, annotations %v", pg.Object["spec"], pg.GetAnnotations())
	}
}
