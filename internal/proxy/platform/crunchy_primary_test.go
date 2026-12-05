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
	"fmt"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

// The fake source has two instances. The primary is the one that sorts last,
// so a connector that takes the first instance by name takes the wrong one.
const (
	crunchyPrimaryCluster = "source"
	crunchyPrimaryReplica = "source-db-a"
	crunchyPrimaryLeader  = "source-db-b"
)

// crunchyPrimaryPatch is one patch that a connector sent.
type crunchyPrimaryPatch struct {
	kind string
	body map[string]any
}

// crunchyPrimaryWrites is the client of a connector under test. It records
// every write, so a test can walk what the connector sent to the API server.
type crunchyPrimaryWrites struct {
	client.Client
	patches []crunchyPrimaryPatch
	others  []string
	// beforePatch runs once, after the read of the connector and before its patch reaches the server.
	beforePatch func()
}

func (w *crunchyPrimaryWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}
	body := map[string]any{}
	if err := json.Unmarshal(data, &body); err != nil {
		return err
	}
	kind := fmt.Sprintf("%T", obj)
	if u, ok := obj.(*unstructured.Unstructured); ok {
		kind = u.GroupVersionKind().String()
	}
	w.patches = append(w.patches, crunchyPrimaryPatch{kind, body})
	if hook := w.beforePatch; hook != nil {
		w.beforePatch = nil
		hook()
	}
	return w.Client.Patch(ctx, obj, patch, opts...)
}

// other records a write that is not a patch. None reaches the API server.
func (w *crunchyPrimaryWrites) other(verb string) error {
	w.others = append(w.others, verb)
	return fmt.Errorf("crunchyPrimary must not %s", verb)
}

func (w *crunchyPrimaryWrites) Apply(context.Context, runtime.ApplyConfiguration, ...client.ApplyOption) error {
	return w.other("apply")
}

func (w *crunchyPrimaryWrites) Create(context.Context, client.Object, ...client.CreateOption) error {
	return w.other("create")
}

func (w *crunchyPrimaryWrites) Update(context.Context, client.Object, ...client.UpdateOption) error {
	return w.other("update")
}

func (w *crunchyPrimaryWrites) Delete(context.Context, client.Object, ...client.DeleteOption) error {
	return w.other("delete")
}

func (w *crunchyPrimaryWrites) DeleteAllOf(context.Context, client.Object, ...client.DeleteAllOfOption) error {
	return w.other("delete")
}

func (w *crunchyPrimaryWrites) Status() client.SubResourceWriter {
	_ = w.other("write a status")
	return w.Client.Status()
}

func (w *crunchyPrimaryWrites) SubResource(name string) client.SubResourceClient {
	_ = w.other("use the subresource " + name)
	return w.Client.SubResource(name)
}

// crunchyPrimaryForbidden names every write that could start a database of the
// source or freeze the cluster. Only two writes are allowed: a patch of the
// cluster object that changes its metadata, and one that also sets spec.shutdown to true.
func crunchyPrimaryForbidden(w *crunchyPrimaryWrites) []string {
	bad := slices.Clone(w.others)
	for _, p := range w.patches {
		if p.kind != crunchyClusterGVK.String() {
			bad = append(bad, "a patch of "+p.kind)
			continue
		}
		for key, value := range p.body {
			spec, isSpec := value.(map[string]any)
			switch {
			case key == "metadata":
			case key != "spec" || !isSpec:
				bad = append(bad, "a patch of "+key)
			default:
				for field, v := range spec {
					if field != "shutdown" || v != true {
						bad = append(bad, fmt.Sprintf("spec.%s: %v", field, v))
					}
				}
			}
		}
	}
	return bad
}

// crunchyPrimarySource makes the running cluster "source" with its two
// instances in a new namespace. Every write of the returned connector is
// recorded, and the test fails at its end when one of them is forbidden.
func crunchyPrimarySource(t *testing.T) (*crunchyPrimary, *crunchyPrimaryWrites, *unstructured.Unstructured) {
	t.Helper()
	d, _ := testDeps(t, crunchyPrimaryCluster)
	writes := &crunchyPrimaryWrites{Client: k8sClient}
	d.Client = writes
	t.Cleanup(func() {
		if bad := crunchyPrimaryForbidden(writes); len(bad) > 0 {
			t.Errorf("crunchyPrimary sent what it must never send: %q", bad)
		}
	})
	obj := platformtest.CrunchyCluster(d.Cluster.Namespace, crunchyPrimaryCluster)
	apply(t, obj)
	crunchyPrimaryInstance(t, obj, crunchyPrimaryReplica, nil)
	crunchyPrimaryInstance(t, obj, crunchyPrimaryLeader, nil)
	return &crunchyPrimary{d}, writes, obj
}

// crunchyPrimaryInstance makes the StatefulSet, the claims and the pod of one instance of "source", after change.
func crunchyPrimaryInstance(
	t *testing.T, owner *unstructured.Unstructured, instance string, change func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim),
) {
	t.Helper()
	sts := platformtest.InstanceSet(owner, crunchyPrimaryCluster, instance)
	claims := platformtest.Claims(owner, crunchyPrimaryCluster, instance)
	if change != nil {
		change(sts, claims)
	}
	apply(t, sts, platformtest.DatabasePod(owner.GetNamespace(), crunchyPrimaryCluster, instance))
	for _, pvc := range claims {
		apply(t, pvc)
	}
}

// The next three helpers play Crunchy PGO after spec.shutdown, one observable change each.

func crunchyPrimaryStartup(t *testing.T, d Deps, instance string) {
	t.Helper()
	obj := fetch(t, d, crunchyClusterGVK)
	if err := unstructured.SetNestedField(obj.Object, instance, "status", "startupInstance"); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Status().Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func crunchyPrimaryScale(t *testing.T, d Deps, instance string, spec, status int32) {
	t.Helper()
	ctx := context.Background()
	sts := &appsv1.StatefulSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: d.Cluster.Namespace, Name: instance}, sts); err != nil {
		t.Fatal(err)
	}
	sts.Spec.Replicas = ptr.To(spec)
	if err := k8sClient.Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	sts.Status.Replicas, sts.Status.ReadyReplicas = status, status
	if err := k8sClient.Status().Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
}

func crunchyPrimaryDeletePod(t *testing.T, d Deps, instance string) {
	t.Helper()
	pod := platformtest.DatabasePod(d.Cluster.Namespace, crunchyPrimaryCluster, instance)
	if err := k8sClient.Delete(context.Background(), pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
}

// crunchyPrimaryStopped takes the fake cluster to the state in which Stop is done.
func crunchyPrimaryStopped(t *testing.T, c *crunchyPrimary) {
	t.Helper()
	wait, err := c.Stop(context.Background())
	if err != nil || wait == nil || wait.Reason != crunchyPrimaryReasonStopping {
		t.Fatalf("Stop on a running cluster = %+v, %v, want the wait %s", wait, err, crunchyPrimaryReasonStopping)
	}
	crunchyPrimaryStartup(t, c.Deps, crunchyPrimaryLeader)
	for _, instance := range []string{crunchyPrimaryReplica, crunchyPrimaryLeader} {
		crunchyPrimaryScale(t, c.Deps, instance, 0, 0)
		crunchyPrimaryDeletePod(t, c.Deps, instance)
	}
	if wait, err := c.Stop(context.Background()); wait != nil || err != nil {
		t.Fatalf("Stop on a stopped cluster = %+v, %v, want done", wait, err)
	}
}

func crunchyPrimarySpec(obj *unstructured.Unstructured, field string) (value, found bool) {
	value, found, _ = unstructured.NestedBool(obj.Object, "spec", field)
	return value, found
}

func TestCrunchyPrimaryCheck(t *testing.T) {
	ctx := context.Background()

	t.Run("a cluster whose volumes the copy can take", func(t *testing.T) {
		c, writes, obj := crunchyPrimarySource(t)
		losses, wait, err := c.Check(ctx)
		if len(losses) != 0 || wait != nil || err != nil {
			t.Fatalf("Check = %q, %+v, %v, want no loss, no wait, no error", losses, wait, err)
		}
		if got := fetch(t, c.Deps, crunchyClusterGVK); len(writes.patches) != 0 || got.GetResourceVersion() != obj.GetResourceVersion() {
			t.Errorf("Check has a side effect: patches %v", writes.patches)
		}
	})

	t.Run("no instance", func(t *testing.T) {
		d, _ := testDeps(t, crunchyPrimaryCluster)
		owner, foreign := platformtest.CrunchyCluster(d.Cluster.Namespace, crunchyPrimaryCluster), platformtest.CrunchyCluster(d.Cluster.Namespace, "foreign")
		apply(t, owner, foreign)
		// A StatefulSet with the labels of the cluster that another object controls is no instance of it.
		apply(t, platformtest.InstanceSet(foreign, crunchyPrimaryCluster, crunchyPrimaryReplica))
		_, _, err := (&crunchyPrimary{d}).Check(ctx)
		wantRefusal(t, err, ReasonInstanceNotFound)
	})

	foreignOwner := func(t *testing.T, ns string) *unstructured.Unstructured {
		foreign := platformtest.CrunchyCluster(ns, "foreign")
		apply(t, foreign)
		return foreign
	}
	// Each case adds a third instance that sorts last, so Check must look at every instance.
	for name, change := range map[string]func(*testing.T, string) func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim){
		"an instance without a WAL volume": func(*testing.T, string) func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim) {
			return func(sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
				sts.Spec.Template.Spec.Volumes = sts.Spec.Template.Spec.Volumes[:1]
			}
		},
		"a claim that another cluster object controls": func(t *testing.T, ns string) func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim) {
			foreign := foreignOwner(t, ns)
			return func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
				claims[0].OwnerReferences = platformtest.Claims(foreign, crunchyPrimaryCluster, "x")[0].OwnerReferences
			}
		},
		"a claim without an owner": func(*testing.T, string) func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim) {
			return func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) { claims[1].OwnerReferences = nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, writes, obj := crunchyPrimarySource(t)
			crunchyPrimaryInstance(t, obj, "source-db-c", change(t, c.Cluster.Namespace))
			_, wait, err := c.Check(ctx)
			wantRefusal(t, err, ReasonVolumesUnsupported)
			if wait != nil || !strings.Contains(err.Error(), "source-db-c") || len(writes.patches) != 0 {
				t.Errorf("Check = %+v, %v, patches %v: want a refusal that names source-db-c, and no write", wait, err, writes.patches)
			}
		})
	}
}

func TestCrunchyPrimaryStop(t *testing.T) {
	ctx := context.Background()
	c, writes, obj := crunchyPrimarySource(t)
	wantWait := func(reason string, parts ...string) {
		t.Helper()
		wait, err := c.Stop(ctx)
		if err != nil || wait == nil || wait.Reason != reason {
			t.Fatalf("Stop = %+v, %v, want the wait %s", wait, err, reason)
		}
		for _, part := range parts {
			if !strings.Contains(wait.Message, part) {
				t.Errorf("the message %q does not name %q", wait.Message, part)
			}
		}
		if len(c.Facts) != 0 {
			t.Errorf("Stop wrote facts before it was done: %v", c.Facts)
		}
	}
	setSpec := func(change func(*unstructured.Unstructured)) {
		t.Helper()
		o := fetch(t, c.Deps, crunchyClusterGVK)
		change(o)
		if err := k8sClient.Update(ctx, o); err != nil {
			t.Fatal(err)
		}
	}

	// The claim of another session, and a paused cluster: nothing is written.
	setSpec(func(o *unstructured.Unstructured) { o.SetAnnotations(map[string]string{AnnotationClaim: "move-00"}) })
	wantWait(ReasonClaimedByOtherSession, "move-00")
	setSpec(func(o *unstructured.Unstructured) {
		o.SetAnnotations(nil)
		_ = unstructured.SetNestedField(o.Object, true, "spec", "paused")
	})
	wantWait(crunchyPrimaryReasonPaused, "spec.paused")
	if got := fetch(t, c.Deps, crunchyClusterGVK); len(writes.patches) != 0 || got.GetAnnotations()[AnnotationClaim] != "" {
		t.Fatalf("Stop wrote to a cluster that it must wait for: %v", writes.patches)
	}
	if _, found := crunchyPrimarySpec(fetch(t, c.Deps, crunchyClusterGVK), "shutdown"); found {
		t.Fatal("Stop set spec.shutdown on a paused cluster")
	}
	setSpec(func(o *unstructured.Unstructured) { unstructured.RemoveNestedField(o.Object, "spec", "paused") })

	// A cluster object that changed after the read is not patched: the patch carries the resourceVersion.
	writes.beforePatch = func() {
		setSpec(func(o *unstructured.Unstructured) { o.SetLabels(map[string]string{"changed": "by-a-human"}) })
	}
	if wait, err := c.Stop(ctx); wait != nil || !apierrors.IsConflict(err) {
		t.Fatalf("Stop on a cluster object that changed under it = %+v, %v, want a conflict", wait, err)
	}
	if got := fetch(t, c.Deps, crunchyClusterGVK); got.GetAnnotations()[AnnotationClaim] != "" || got.GetLabels()["changed"] == "" {
		t.Fatal("the patch of a stale read reached the object")
	}
	if _, found := crunchyPrimarySpec(fetch(t, c.Deps, crunchyClusterGVK), "shutdown"); found {
		t.Fatal("the patch of a stale read set spec.shutdown")
	}
	writes.patches = nil

	// The first effect: the claim and spec.shutdown in one patch.
	wantWait(crunchyPrimaryReasonStopping, "status.startupInstance is empty",
		crunchyPrimaryReplica+" is not at zero", crunchyPrimaryLeader+" is not at zero", "pod "+crunchyPrimaryLeader+"-0")
	if len(writes.patches) != 1 {
		t.Fatalf("Stop sent %d patches, want one: %v", len(writes.patches), writes.patches)
	}
	body := writes.patches[0].body
	annotation, _, _ := unstructured.NestedString(body, "metadata", "annotations", AnnotationClaim)
	shutdown, _, _ := unstructured.NestedBool(body, "spec", "shutdown")
	version, _, _ := unstructured.NestedString(body, "metadata", "resourceVersion")
	if annotation != testSession || !shutdown || version == "" {
		t.Errorf("the patch %v must carry the claim, spec.shutdown true and the resourceVersion that was read", body)
	}
	got := fetch(t, c.Deps, crunchyClusterGVK)
	if value, _ := crunchyPrimarySpec(got, "shutdown"); !value || got.GetAnnotations()[AnnotationClaim] != testSession || got.GetUID() != obj.GetUID() {
		t.Fatalf("after the patch: shutdown %v, annotations %v", value, got.GetAnnotations())
	}
	if _, found := crunchyPrimarySpec(got, "paused"); found {
		t.Error("Stop froze the cluster: primary mode never sets spec.paused")
	}

	// Each of the three conditions keeps the wait alone. No later call patches again.
	crunchyPrimaryScale(t, c.Deps, crunchyPrimaryReplica, 0, 0)
	crunchyPrimaryDeletePod(t, c.Deps, crunchyPrimaryReplica)
	crunchyPrimaryScale(t, c.Deps, crunchyPrimaryLeader, 0, 0)
	crunchyPrimaryDeletePod(t, c.Deps, crunchyPrimaryLeader)
	wantWait(crunchyPrimaryReasonStopping, "status.startupInstance is empty")

	crunchyPrimaryStartup(t, c.Deps, crunchyPrimaryLeader)
	crunchyPrimaryScale(t, c.Deps, crunchyPrimaryLeader, 0, 1)
	wantWait(crunchyPrimaryReasonStopping, crunchyPrimaryLeader+" is not at zero")
	crunchyPrimaryScale(t, c.Deps, crunchyPrimaryLeader, 1, 0)
	wantWait(crunchyPrimaryReasonStopping, crunchyPrimaryLeader+" is not at zero")
	crunchyPrimaryScale(t, c.Deps, crunchyPrimaryLeader, 0, 0)

	apply(t, platformtest.DatabasePod(c.Cluster.Namespace, crunchyPrimaryCluster, crunchyPrimaryLeader))
	wantWait(crunchyPrimaryReasonStopping, "pod "+crunchyPrimaryLeader+"-0 exists")
	crunchyPrimaryDeletePod(t, c.Deps, crunchyPrimaryLeader)

	// A restore writes a name into status.startupInstance that has no StatefulSet.
	crunchyPrimaryStartup(t, c.Deps, "source-db-restore")
	wantWait(crunchyPrimaryReasonStopping, "no StatefulSet source-db-restore")
	crunchyPrimaryStartup(t, c.Deps, crunchyPrimaryLeader)

	for range 2 {
		if wait, err := c.Stop(ctx); wait != nil || err != nil {
			t.Fatalf("Stop on a stopped cluster = %+v, %v, want done", wait, err)
		}
	}
	if len(writes.patches) != 1 {
		t.Errorf("a later call of Stop patched again: %v", writes.patches[1:])
	}
	want := map[string]string{FactSourceMode: v1beta1.ProxySourcePrimary, FactSourceInstanceName: crunchyPrimaryLeader}
	if fmt.Sprint(c.Facts) != fmt.Sprint(want) {
		t.Errorf("facts = %v, want %v", c.Facts, want)
	}
}

// A paused cluster that is shut down already gets the claim, and the wait says why nothing moves.
func TestCrunchyPrimaryStopOfAShutDownCluster(t *testing.T) {
	ctx := context.Background()
	c, writes, _ := crunchyPrimarySource(t)
	o := fetch(t, c.Deps, crunchyClusterGVK)
	_ = unstructured.SetNestedField(o.Object, true, "spec", "shutdown")
	_ = unstructured.SetNestedField(o.Object, true, "spec", "paused")
	if err := k8sClient.Update(ctx, o); err != nil {
		t.Fatal(err)
	}
	wait, err := c.Stop(ctx)
	if err != nil || wait == nil || wait.Reason != crunchyPrimaryReasonStopping || !strings.Contains(wait.Message, "spec.paused is true") {
		t.Fatalf("Stop = %+v, %v, want the wait %s that names spec.paused", wait, err, crunchyPrimaryReasonStopping)
	}
	got := fetch(t, c.Deps, crunchyClusterGVK)
	if len(writes.patches) != 1 || got.GetAnnotations()[AnnotationClaim] != testSession {
		t.Errorf("Stop must claim a cluster that is shut down already, in one patch: %v", writes.patches)
	}
	if paused, _ := crunchyPrimarySpec(got, "paused"); !paused {
		t.Error("Stop lifted spec.paused")
	}
}

func TestCrunchyPrimaryVolumes(t *testing.T) {
	ctx := context.Background()
	c, _, obj := crunchyPrimarySource(t)

	// Before the stop Crunchy PGO has named no instance.
	_, err := c.Volumes(ctx)
	wantRefusal(t, err, ReasonInstanceNotFound)

	crunchyPrimaryStopped(t, c)
	volumes, err := c.Volumes(ctx)
	want := v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: crunchyPrimaryLeader + "-pgdata", Directory: testDataDir},
		PGWAL:  &v1beta1.ProxyVolume{ClaimName: crunchyPrimaryLeader + "-pgwal", Directory: testWALDir},
	}
	if err != nil || volumes.PGData != want.PGData || volumes.PGWAL == nil || *volumes.PGWAL != *want.PGWAL {
		t.Fatalf("Volumes = %+v, %v, want %+v", volumes, err, want)
	}

	// A StatefulSet with the labels of the cluster that another object controls: its volumes are never taken.
	foreign := platformtest.CrunchyCluster(c.Cluster.Namespace, "foreign")
	apply(t, foreign)
	apply(t, platformtest.InstanceSet(foreign, crunchyPrimaryCluster, "source-db-x"))
	for _, pvc := range platformtest.Claims(foreign, crunchyPrimaryCluster, "source-db-x") {
		apply(t, pvc)
	}
	crunchyPrimaryStartup(t, c.Deps, "source-db-x")
	volumes, err = c.Volumes(ctx)
	wantRefusal(t, err, ReasonInstanceNotFound)
	if volumes.PGData.ClaimName != "" || volumes.PGWAL != nil {
		t.Errorf("a refused instance came back as %+v", volumes)
	}

	// A claim of the instance that the cluster object does not control.
	crunchyPrimaryInstance(t, obj, "source-db-y", func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
		claims[0].OwnerReferences = platformtest.Claims(foreign, crunchyPrimaryCluster, "x")[0].OwnerReferences
	})
	crunchyPrimaryStartup(t, c.Deps, "source-db-y")
	volumes, err = c.Volumes(ctx)
	wantRefusal(t, err, ReasonVolumesUnsupported)
	if volumes.PGData.ClaimName != "" || volumes.PGWAL != nil {
		t.Errorf("a refused instance came back as %+v", volumes)
	}
}

func TestCrunchyPrimaryRelease(t *testing.T) {
	ctx := context.Background()
	c, writes, _ := crunchyPrimarySource(t)
	release := func(d Deps, completed bool) *unstructured.Unstructured {
		t.Helper()
		if wait, err := (&crunchyPrimary{d}).Release(ctx, completed); wait != nil || err != nil {
			t.Fatalf("Release(%v) = %+v, %v, want done", completed, wait, err)
		}
		return fetch(t, c.Deps, crunchyClusterGVK)
	}

	// A run that stopped nothing has nothing to give back.
	release(c.Deps, true)
	if len(writes.patches) != 0 {
		t.Fatalf("Release without the claim patched: %v", writes.patches)
	}

	crunchyPrimaryStopped(t, c)
	other := c.Deps
	other.Session = "move-03"
	if a := release(other, true).GetAnnotations(); a[AnnotationClaim] != testSession || a[AnnotationCompleted] != "" {
		t.Fatalf("another session released the claim: %v", a)
	}

	// An aborted run: the claim goes, no completed marker, and the cluster stays shut down.
	got := release(c.Deps, false)
	a := got.GetAnnotations()
	if _, claimed := a[AnnotationClaim]; claimed || a[AnnotationCompleted] != "" {
		t.Errorf("after Release(false): %v", a)
	}
	if shutdown, _ := crunchyPrimarySpec(got, "shutdown"); !shutdown {
		t.Error("Release started the source: spec.shutdown is not true")
	}
	if _, touched := writes.patches[len(writes.patches)-1].body["spec"]; touched {
		t.Errorf("Release patched the spec: %v", writes.patches[len(writes.patches)-1].body)
	}

	// A Migration that resumes the session claims the stopped cluster again, and a completed run leaves its marker.
	before := len(writes.patches)
	if wait, err := c.Stop(ctx); wait != nil || err != nil || len(writes.patches) != before+1 {
		t.Fatalf("Stop of a resumed session = %+v, %v, %d patches, want done with one patch", wait, err, len(writes.patches)-before)
	}
	got = release(c.Deps, true)
	a = got.GetAnnotations()
	if _, claimed := a[AnnotationClaim]; claimed || a[AnnotationCompleted] != testSession {
		t.Errorf("after Release(true): %v", a)
	}
	if shutdown, _ := crunchyPrimarySpec(got, "shutdown"); !shutdown {
		t.Error("Release started the source: spec.shutdown is not true")
	}

	gone := c.Deps
	gone.Cluster.Name = "gone"
	if _, err := (&crunchyPrimary{gone}).Release(ctx, true); !apierrors.IsNotFound(err) {
		t.Errorf("Release without the cluster object = %v, want NotFound", err)
	}
}

// The operator never starts the source. The walk of crunchyPrimarySource runs
// at the end of every test of this file; this test proves that the walk bites,
// and runs every method on a cluster that a human started again.
func TestCrunchyPrimaryNeverStarts(t *testing.T) {
	ctx := context.Background()
	// seed is a recorder that holds one patch of the cluster object, as the connector could send it.
	seed := func(kind, body string) *crunchyPrimaryWrites {
		t.Helper()
		patch := crunchyPrimaryPatch{kind: kind}
		if err := json.Unmarshal([]byte(body), &patch.body); err != nil {
			t.Fatal(err)
		}
		return &crunchyPrimaryWrites{patches: []crunchyPrimaryPatch{patch}}
	}
	cluster := crunchyClusterGVK.String()
	for want, w := range map[string]*crunchyPrimaryWrites{
		"spec.shutdown: false":       seed(cluster, `{"spec":{"shutdown":false}}`),
		"spec.shutdown: <nil>":       seed(cluster, `{"spec":{"shutdown":null}}`),
		"spec.paused: true":          seed(cluster, `{"spec":{"paused":true}}`),
		"spec.paused: false":         seed(cluster, `{"spec":{"paused":false}}`),
		"a patch of status":          seed(cluster, `{"status":{"startupInstance":""}}`),
		"a patch of *v1.StatefulSet": seed("*v1.StatefulSet", `{"spec":{"replicas":1}}`),
		"update":                     {others: []string{"update"}},
	} {
		if got := crunchyPrimaryForbidden(w); !slices.Equal(got, []string{want}) {
			t.Errorf("the walk found %q, want %q", got, want)
		}
	}
	allowed := seed(cluster, `{"metadata":{"annotations":{"pgcopydb-operator.io/proxy-claim":"move-01"}},"spec":{"shutdown":true}}`)
	if got := crunchyPrimaryForbidden(allowed); len(got) != 0 {
		t.Errorf("the walk refuses the stop itself: %q", got)
	}
	// The recorder sees the type of a patched object, so a StatefulSet patch cannot pass as a cluster patch.
	typed := &crunchyPrimaryWrites{Client: k8sClient}
	sts := &appsv1.StatefulSet{}
	sts.Namespace, sts.Name = "default", "missing"
	_ = typed.Patch(ctx, sts, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"replicas":1}}`)))
	if got := crunchyPrimaryForbidden(typed); !slices.Equal(got, []string{"a patch of *v1.StatefulSet"}) {
		t.Errorf("the recorder lost a StatefulSet patch: %q", got)
	}

	// A human started the source again while the run held the claim. No method stops it again
	// but Stop, which the frame calls in step stop-source alone, and no method writes false or scales.
	c, writes, _ := crunchyPrimarySource(t)
	crunchyPrimaryStopped(t, c)
	o := fetch(t, c.Deps, crunchyClusterGVK)
	_ = unstructured.SetNestedField(o.Object, false, "spec", "shutdown")
	if err := k8sClient.Update(ctx, o); err != nil {
		t.Fatal(err)
	}
	before := len(writes.patches)
	if _, _, err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Volumes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Release(ctx, false); err != nil {
		t.Fatal(err)
	}
	got := fetch(t, c.Deps, crunchyClusterGVK)
	if shutdown, _ := crunchyPrimarySpec(got, "shutdown"); shutdown || len(writes.patches) != before+1 {
		t.Errorf("Check, Volumes and Release wrote to the spec of a cluster that a human started: %v", writes.patches[before:])
	}
	sets, err := c.instanceSets(ctx, got.GetUID())
	if err != nil || len(sets) != 2 {
		t.Fatalf("instanceSets = %d, %v", len(sets), err)
	}
	for _, sts := range sets {
		if *sts.Spec.Replicas != 0 {
			t.Errorf("StatefulSet %s has spec.replicas %d: the connector scaled it", sts.Name, *sts.Spec.Replicas)
		}
	}
}
