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
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform/platformtest"
)

func apply(t *testing.T, objs ...client.Object) {
	t.Helper()
	if err := platformtest.Apply(context.Background(), k8sClient, objs...); err != nil {
		t.Fatal(err)
	}
}

// fetch reads the cluster object of d again.
func fetch(t *testing.T, d Deps, gvk schema.GroupVersionKind) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := k8sClient.Get(context.Background(), d.Cluster, obj); err != nil {
		t.Fatal(err)
	}
	return obj
}

// withIdentifier gives a fake cluster object the status that Patroni reports through its operator.
func withIdentifier(obj *unstructured.Unstructured, identifier string) *unstructured.Unstructured {
	if err := unstructured.SetNestedField(obj.Object, identifier, "status", "patroni", "systemIdentifier"); err != nil {
		panic(err)
	}
	return obj
}

func wantRefusal(t *testing.T, err error, reason string) {
	t.Helper()
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Reason != reason || refusal.Error() == "" {
		t.Fatalf("error = %v, want a Refusal with reason %s", err, reason)
	}
}

// The names that the connectors look for were read off running clusters. A
// changed value finds nothing, and that looks like a stopped cluster.
func TestContractNames(t *testing.T) {
	got := []string{
		crunchyClusterGVK.String(), perconaClusterGVK.String(), perconaUpstreamGVK.String(), perconaBackupGVK.String(),
		labelCluster, labelInstance, labelPatroni, labelRepoHost,
		containerDatabase, containerPGBackRest, volumeData, volumeWAL, stanza,
		AnnotationClaim, AnnotationCompleted, AnnotationHeld,
	}
	want := []string{
		"postgres-operator.crunchydata.com/v1beta1, Kind=PostgresCluster", "pgv2.percona.com/v2, Kind=PerconaPGCluster",
		"upstream.pgv2.percona.com/v1beta1, Kind=PostgresCluster", "pgv2.percona.com/v2, Kind=PerconaPGBackup",
		"postgres-operator.crunchydata.com/cluster", "postgres-operator.crunchydata.com/instance",
		"postgres-operator.crunchydata.com/patroni", "postgres-operator.crunchydata.com/pgbackrest-dedicated",
		"database", "pgbackrest", "postgres-data", "postgres-wal", "db",
		"pgcopydb-operator.io/proxy-claim", "pgcopydb-operator.io/proxy-completed", "pgcopydb-operator.io/proxy-held",
	}
	if !slices.Equal(got, want) {
		t.Errorf("names = %q, want %q", got, want)
	}
}

func TestNewSourceAndTarget(t *testing.T) {
	d := Deps{Session: testSession}
	for instance, want := range map[string]any{"": &crunchyPrimary{d}, "primary": &crunchyPrimary{d}, "replica": &crunchyReplica{d}} {
		got, err := NewSource(v1beta1.ProxyPlatformCrunchyPGO, instance, d)
		if err != nil || got == nil || fmt.Sprintf("%T", got) != fmt.Sprintf("%T", want) {
			t.Errorf("NewSource(crunchy-pgo, %q) = %T, %v, want %T", instance, got, err, want)
		}
	}
	for _, name := range []string{v1beta1.ProxyPlatformPerconaPG, v1beta1.ProxyPlatformManual, ""} {
		if _, err := NewSource(name, "", d); !errors.Is(err, ErrUnsupported) {
			t.Errorf("NewSource(%q) = %v, want ErrUnsupported", name, err)
		}
	}
	if _, err := NewSource(v1beta1.ProxyPlatformCrunchyPGO, "standby", d); !errors.Is(err, ErrUnsupported) {
		t.Errorf("NewSource with an unknown instance = %v, want ErrUnsupported", err)
	}
	if got, err := NewTarget(v1beta1.ProxyPlatformPerconaPG, d); err != nil || fmt.Sprintf("%T", got) != "*platform.percona" {
		t.Errorf("NewTarget(percona-pg) = %T, %v", got, err)
	}
	for _, name := range []string{v1beta1.ProxyPlatformCrunchyPGO, v1beta1.ProxyPlatformManual, ""} {
		if _, err := NewTarget(name, d); !errors.Is(err, ErrUnsupported) {
			t.Errorf("NewTarget(%q) = %v, want ErrUnsupported", name, err)
		}
	}
}

func TestDescribe(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")

	if _, _, err := d.describe(ctx, crunchyClusterGVK); !apierrors.IsNotFound(err) {
		t.Fatalf("describe without the object = %v, want NotFound", err)
	}

	obj := platformtest.CrunchyCluster(d.Cluster.Namespace, "db")
	obj.SetAnnotations(map[string]string{AnnotationClaim: "other", AnnotationCompleted: "old"})
	apply(t, withIdentifier(obj, testIdentifier))

	got, info, err := d.describe(ctx, crunchyClusterGVK)
	if err != nil {
		t.Fatal(err)
	}
	want := Info{
		UID: obj.GetUID(), Kind: "PostgresCluster", PostgresVersion: 17, SystemIdentifier: testIdentifier,
		DataDir: testDataDir, WALDir: testWALDir, WALLink: "/pgwal/pg17_wal", Claim: "other", Completed: "old",
	}
	if info != want || got.GetUID() != obj.GetUID() || info.UID == "" {
		t.Errorf("Info = %+v, want %+v", info, want)
	}

	for reason, spec := range map[string]map[string]any{
		ReasonPostgresVersionUnsupported: {"postgresVersion": int64(16)},
		ReasonStandbyClusterUnsupported:  {"postgresVersion": int64(17), "standby": map[string]any{"enabled": true}},
	} {
		refused := platformtest.CrunchyCluster(d.Cluster.Namespace, strings.ToLower(reason))
		refused.Object["spec"] = spec
		apply(t, refused)
		other := d
		other.Cluster.Name = refused.GetName()
		_, _, err := other.describe(ctx, crunchyClusterGVK)
		wantRefusal(t, err, reason)
	}
}

// An approval names the UID of the cluster object, and the frame keeps that UID
// in the facts. A connector reads the object again by name before it patches,
// so an object that was created again under the name must stop it there.
func TestConnectorsWriteNothingToAReplacedClusterObject(t *testing.T) {
	ctx := context.Background()
	const approved = "0d9f3b5e-7c1a-4e2b-9f66-00000000dead"

	primary, primaryWrites, _ := crunchyPrimarySource(t)
	replica := newCrunchyReplicaFixture(t)
	target, targetWrites, _ := perconaTarget(t)
	perconaFixture(t, target.Deps, perconaA)
	// A stopped and frozen target is where PrepareStart and Start write.
	perconaStopped(t, target.Deps, true)

	wait := func(w *Wait, err error) error {
		if w != nil {
			return fmt.Errorf("a wait %+v", w)
		}
		return err
	}
	calls := map[string]func() error{
		"crunchyPrimary.Describe": func() error { _, err := primary.Describe(ctx); return err },
		"crunchyPrimary.Check":    func() error { _, w, err := primary.Check(ctx); return wait(w, err) },
		"crunchyPrimary.Stop":     func() error { return wait(primary.Stop(ctx)) },
		"crunchyPrimary.Volumes":  func() error { _, err := primary.Volumes(ctx); return err },
		"crunchyReplica.Check":    func() error { _, w, err := replica.c.Check(ctx); return wait(w, err) },
		"crunchyReplica.Stop":     func() error { return wait(replica.c.Stop(ctx)) },
		"crunchyReplica.Volumes":  func() error { _, err := replica.c.Volumes(ctx); return err },
		"percona.Describe":        func() error { _, err := target.Describe(ctx); return err },
		"percona.Stop":            func() error { return wait(target.Stop(ctx)) },
		"percona.Freeze":          func() error { return wait(target.Freeze(ctx)) },
		"percona.Instances":       func() error { _, err := target.Instances(ctx); return err },
		"percona.PrepareStart":    func() error { return wait(target.PrepareStart(ctx, "7700000000000000009")) },
		"percona.Start":           func() error { return wait(target.Start(ctx)) },
		"percona.Healthy":         func() error { return wait(target.Healthy(ctx, testIdentifier)) },
		"percona.ResetStatus":     func() error { return wait(target.ResetStatus(ctx)) },
		"percona.StatusSettled":   func() error { return wait(target.StatusSettled(ctx)) },
		"percona.FullBackup":      func() error { return wait(target.FullBackup(ctx, "move-proxy-full")) },
	}
	for _, d := range []Deps{primary.Deps, replica.c.Deps, target.Deps} {
		d.Facts[FactClusterUID] = approved
	}
	before := append(replica.versions(), fetch(t, primary.Deps, crunchyClusterGVK).GetResourceVersion(),
		fetch(t, target.Deps, perconaClusterGVK).GetResourceVersion(), fetch(t, target.Deps, perconaUpstreamGVK).GetResourceVersion())
	for name, call := range calls {
		if err := call(); !errors.Is(err, ErrClusterReplaced) || !strings.Contains(err.Error(), approved) {
			t.Errorf("%s on a cluster object with another UID = %v, want ErrClusterReplaced with the UID of the approval", name, err)
		}
	}
	after := append(replica.versions(), fetch(t, primary.Deps, crunchyClusterGVK).GetResourceVersion(),
		fetch(t, target.Deps, perconaClusterGVK).GetResourceVersion(), fetch(t, target.Deps, perconaUpstreamGVK).GetResourceVersion())
	if !slices.Equal(before, after) || len(primaryWrites.patches)+len(primaryWrites.others)+len(replica.writes.patches) > 0 {
		t.Errorf("writes to a cluster object that nobody approved: versions %q then %q, patches %v %v %v",
			before, after, primaryWrites.patches, primaryWrites.others, replica.writes.patches)
	}
	targetWrites.want()

	// The UID that the object has is the one that the approval named: the same calls work.
	primary.Facts[FactClusterUID] = string(fetch(t, primary.Deps, crunchyClusterGVK).GetUID())
	if _, err := primary.Describe(ctx); err != nil {
		t.Errorf("Describe of the approved object = %v", err)
	}
}

// The stubs of the three connectors have a final Describe.
func TestConnectorDescribe(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")
	crunchy := platformtest.CrunchyCluster(d.Cluster.Namespace, "db")
	apply(t, crunchy)
	for _, mode := range []string{v1beta1.ProxySourcePrimary, v1beta1.ProxySourceReplica} {
		source, err := NewSource(v1beta1.ProxyPlatformCrunchyPGO, mode, d)
		if err != nil {
			t.Fatal(err)
		}
		if info, err := source.Describe(ctx); err != nil || info.UID != crunchy.GetUID() || info.Kind != "PostgresCluster" {
			t.Errorf("%s Describe = %+v, %v", mode, info, err)
		}
	}

	target, err := NewTarget(v1beta1.ProxyPlatformPerconaPG, d)
	if err != nil {
		t.Fatal(err)
	}
	pg := platformtest.PerconaCluster(d.Cluster.Namespace, "db")
	// The identifier of the PerconaPGCluster itself is not the one a receiver needs.
	apply(t, withIdentifier(pg, "1"))
	if _, err := target.Describe(ctx); !apierrors.IsNotFound(err) {
		t.Fatalf("Describe without the upstream object = %v, want NotFound", err)
	}
	apply(t, withIdentifier(platformtest.PerconaUpstream(pg), testIdentifier))
	info, err := target.Describe(ctx)
	if err != nil || info.UID != pg.GetUID() || info.Kind != "PerconaPGCluster" || info.SystemIdentifier != testIdentifier {
		t.Errorf("percona Describe = %+v, %v", info, err)
	}
}

func TestUpstream(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")
	owner, stranger := platformtest.PerconaCluster(d.Cluster.Namespace, "db"), platformtest.PerconaCluster(d.Cluster.Namespace, "other")
	apply(t, owner, stranger)
	apply(t, platformtest.PerconaUpstream(owner))

	up, err := d.upstream(ctx, owner)
	if err != nil || up.GetName() != "db" || up.GetObjectKind().GroupVersionKind() != perconaUpstreamGVK {
		t.Fatalf("upstream = %v, %v", up, err)
	}
	// stranger has the name of nothing here: ask for the upstream of db with stranger as the owner.
	stranger.SetName("db")
	_, err = d.upstream(ctx, stranger)
	wantRefusal(t, err, ReasonUpstreamNotOwned)
}

func TestClaimAndRelease(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")
	obj := platformtest.CrunchyCluster(d.Cluster.Namespace, "db")
	obj.SetAnnotations(map[string]string{"keep": "me"})
	apply(t, obj)

	if w := d.claimed(obj); w != nil {
		t.Fatalf("a free object is claimed: %+v", w)
	}
	stale := obj.DeepCopy()
	if err := d.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
		d.setClaim(o)
		_ = unstructured.SetNestedField(o.Object, true, "spec", "shutdown")
	}); err != nil {
		t.Fatal(err)
	}
	got := fetch(t, d, crunchyClusterGVK)
	shutdown, _, _ := unstructured.NestedBool(got.Object, "spec", "shutdown")
	if !shutdown || got.GetAnnotations()[AnnotationClaim] != testSession || got.GetAnnotations()["keep"] != "me" {
		t.Fatalf("after the patch: annotations %v, shutdown %v", got.GetAnnotations(), shutdown)
	}
	if w := d.claimed(got); w != nil {
		t.Errorf("the own claim blocks: %+v", w)
	}
	other := d
	other.Session = "move-02"
	if w := other.claimed(got); w == nil || w.Reason != ReasonClaimedByOtherSession || !strings.Contains(w.Message, testSession) {
		t.Errorf("claimed for another session = %+v", w)
	}
	// The patch carries the resourceVersion that was read, so a write in between is not lost.
	if err := d.patchCluster(ctx, stale, d.setClaim); !apierrors.IsConflict(err) {
		t.Errorf("patch from a stale read = %v, want a conflict", err)
	}

}

func TestRelease(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "source")
	other := d
	other.Session = "move-02"
	obj := platformtest.CrunchyCluster(d.Cluster.Namespace, "source")
	obj.SetAnnotations(map[string]string{"keep": "me"})
	apply(t, obj)
	if err := d.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
		d.setClaim(o)
		_ = unstructured.SetNestedField(o.Object, true, "spec", "shutdown")
	}); err != nil {
		t.Fatal(err)
	}

	// Another session releases nothing.
	if w, err := other.release(ctx, crunchyClusterGVK, true, nil); w != nil || err != nil {
		t.Fatalf("release of another session = %+v, %v", w, err)
	}
	if a := fetch(t, d, crunchyClusterGVK).GetAnnotations(); a[AnnotationClaim] != testSession || a[AnnotationCompleted] != "" {
		t.Fatalf("another session changed the annotations: %v", a)
	}

	paused := func(o *unstructured.Unstructured) { _ = unstructured.SetNestedField(o.Object, false, "spec", "paused") }
	if w, err := d.release(ctx, crunchyClusterGVK, false, paused); w != nil || err != nil {
		t.Fatalf("release = %+v, %v", w, err)
	}
	got := fetch(t, d, crunchyClusterGVK)
	a := got.GetAnnotations()
	if _, claimed := a[AnnotationClaim]; claimed || a[AnnotationCompleted] != "" || a["keep"] != "me" {
		t.Errorf("after the release: %v", a)
	}
	if value, found, _ := unstructured.NestedBool(got.Object, "spec", "paused"); !found || value {
		t.Errorf("release did not apply mutate: paused %v, found %v", value, found)
	}
	if shutdown, _, _ := unstructured.NestedBool(got.Object, "spec", "shutdown"); !shutdown {
		t.Error("release changed spec.shutdown")
	}

	// A second release finds no claim and writes nothing.
	version := got.GetResourceVersion()
	if _, err := d.release(ctx, crunchyClusterGVK, true, paused); err != nil {
		t.Fatal(err)
	}
	if got = fetch(t, d, crunchyClusterGVK); got.GetResourceVersion() != version || got.GetAnnotations()[AnnotationCompleted] != "" {
		t.Error("a release without the claim wrote to the object")
	}

	// The completed marker goes in with the removal of the claim.
	if err := d.patchCluster(ctx, got, d.setClaim); err != nil {
		t.Fatal(err)
	}
	if _, err := d.release(ctx, crunchyClusterGVK, true, nil); err != nil {
		t.Fatal(err)
	}
	a = fetch(t, d, crunchyClusterGVK).GetAnnotations()
	if _, claimed := a[AnnotationClaim]; claimed || a[AnnotationCompleted] != testSession {
		t.Errorf("after the completed release: %v", a)
	}

	gone := d
	gone.Cluster.Name = "gone"
	if _, err := gone.release(ctx, crunchyClusterGVK, true, nil); !apierrors.IsNotFound(err) {
		t.Errorf("release without the object = %v, want NotFound", err)
	}
}

func TestInstanceSetsAndPods(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")
	ns := d.Cluster.Namespace
	owner, foreign := platformtest.CrunchyCluster(ns, "db"), platformtest.CrunchyCluster(ns, "foreign")
	apply(t, owner, foreign)

	// A StatefulSet of another owner with the labels of this cluster, one of another cluster, and one without the instance label.
	stolen := platformtest.InstanceSet(foreign, "db", "db-stolen")
	otherCluster := platformtest.InstanceSet(foreign, "foreign", "foreign-a")
	repoHost := platformtest.InstanceSet(owner, "db", "db-repo-host")
	delete(repoHost.Labels, labelInstance)
	apply(t, platformtest.InstanceSet(owner, "db", "db-b"), platformtest.InstanceSet(owner, "db", testInstance), stolen, otherCluster, repoHost)

	sets, err := d.instanceSets(ctx, owner.GetUID())
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(sets))
	for _, sts := range sets {
		names = append(names, sts.Name)
	}
	if !slices.Equal(names, []string{testInstance, "db-b"}) {
		t.Errorf("instanceSets = %v, want db-a and db-b, sorted", names)
	}
	if sets[0].Status.Replicas != 1 {
		t.Errorf("the fake StatefulSet has status.replicas %d, want 1", sets[0].Status.Replicas)
	}

	repoPod := platformtest.DatabasePod(ns, "db", "db-repo-host")
	delete(repoPod.Labels, labelInstance)
	apply(t, platformtest.DatabasePod(ns, "db", testInstance), platformtest.DatabasePod(ns, "foreign", "foreign-a"), repoPod)
	// The API server takes the fake Patroni objects as they are.
	endpoints := platformtest.PatroniEndpoints(ns, "db", testIdentifier)
	apply(t, endpoints[0], endpoints[1])
	pods, err := d.databasePods(ctx)
	if err != nil || len(pods) != 1 || pods[0].Name != testPod || pods[0].Status.Phase != corev1.PodRunning {
		t.Errorf("databasePods = %d pods, %v, want db-a-0 alone", len(pods), err)
	}
}

func TestInstance(t *testing.T) {
	ctx := context.Background()
	d, _ := testDeps(t, "db")
	ns := d.Cluster.Namespace
	owner := platformtest.CrunchyCluster(ns, "db")
	apply(t, owner)
	info := Info{DataDir: testDataDir, WALDir: testWALDir}

	// set makes the StatefulSet and the claims of one instance, after change.
	set := func(instance string, change func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim)) *appsv1.StatefulSet {
		t.Helper()
		sts, claims := platformtest.InstanceSet(owner, "db", instance), platformtest.Claims(owner, "db", instance)
		if change != nil {
			change(sts, claims)
		}
		apply(t, sts)
		for _, pvc := range claims {
			if pvc != nil {
				apply(t, pvc)
			}
		}
		return sts
	}

	got, err := d.instance(ctx, set(testInstance, nil), info, owner.GetUID())
	want := v1beta1.ProxyInstance{Name: testInstance, Volumes: v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: "db-a-pgdata", Directory: testDataDir},
		PGWAL:  &v1beta1.ProxyVolume{ClaimName: "db-a-pgwal", Directory: testWALDir},
	}}
	if err != nil || got.Name != want.Name || got.Volumes.PGData != want.Volumes.PGData || *got.Volumes.PGWAL != *want.Volumes.PGWAL {
		t.Fatalf("instance = %+v, %v, want %+v", got, err, want)
	}

	tablespace := corev1.Volume{Name: "tablespace-fast", VolumeSource: corev1.VolumeSource{
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "db-ts-fast"},
	}}
	scratch := corev1.Volume{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	cases := map[string]struct {
		change     func(*appsv1.StatefulSet, []*corev1.PersistentVolumeClaim)
		claimOwner types.UID
		ok         bool
	}{
		"db-nowal": {change: func(sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
			sts.Spec.Template.Spec.Volumes = sts.Spec.Template.Spec.Volumes[:1]
		}},
		"db-ts": {change: func(sts *appsv1.StatefulSet, _ []*corev1.PersistentVolumeClaim) {
			sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, tablespace)
		}},
		"db-label": {change: func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
			claims[1].Labels[labelInstance] = testInstance
		}},
		"db-missing": {change: func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) { claims[0] = nil }},
		"db-pending": {change: func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
			claims[0].Status.Phase = corev1.ClaimPending
		}},
		"db-unowned": {claimOwner: owner.GetUID(), change: func(_ *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
			claims[1].OwnerReferences = nil
		}},
		// A Percona claim has no owner that is checked, and a volume that is not a claim is nothing to copy.
		"db-percona": {ok: true, change: func(sts *appsv1.StatefulSet, claims []*corev1.PersistentVolumeClaim) {
			sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, scratch)
			claims[0].OwnerReferences, claims[1].OwnerReferences = nil, nil
		}},
	}
	for instance, tc := range cases {
		t.Run(instance, func(t *testing.T) {
			got, err := d.instance(ctx, set(instance, tc.change), info, tc.claimOwner)
			if tc.ok {
				if err != nil || got.Name != instance {
					t.Fatalf("instance = %+v, %v", got, err)
				}
				return
			}
			wantRefusal(t, err, ReasonVolumesUnsupported)
			if got.Name != "" {
				t.Errorf("a refused instance came back as %+v", got)
			}
		})
	}
}

func TestSQL(t *testing.T) {
	ctx := context.Background()
	d, exec := testDeps(t, "db")
	const statement = "select pg_is_in_recovery()"
	exec.Answer = platformtest.SQL(map[string]map[string]string{testPod: {statement: "f|1\nt|2\n", "select 1 where false": "\n"}})

	rows, err := d.sql(ctx, testPod, "postgres", statement)
	if err != nil || !slices.Equal(rows, []string{"f|1", "t|2"}) {
		t.Fatalf("sql = %q, %v", rows, err)
	}
	want := platformtest.Call{Pod: testPod, Container: "database", Argv: []string{
		"psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", "dbname='postgres'", "-c", statement,
	}}
	if got := exec.Calls[0]; got.Pod != want.Pod || got.Container != want.Container || !slices.Equal(got.Argv, want.Argv) {
		t.Errorf("call = %+v, want %+v", got, want)
	}
	if rows, err := d.sql(ctx, testPod, "postgres", "select 1 where false"); err != nil || rows != nil {
		t.Errorf("no row = %q, %v, want nil", rows, err)
	}
	if _, err := d.sql(ctx, testPod, "postgres", "select 2"); err == nil {
		t.Error("a statement without an answer must fail")
	}
	// A failed statement is a StatementError, so the frame can report the pod, the database and the cause.
	_, err = d.sql(ctx, "db-b-0", "app", statement)
	failed, ok := errors.AsType[*StatementError](err)
	if !ok || failed.Pod != "db-b-0" || failed.Database != "app" || failed.Statement != statement || failed.Err == nil ||
		exec.Calls[len(exec.Calls)-1].Pod != "db-b-0" || exec.Calls[len(exec.Calls)-1].Argv[6] != crunchyReplicaTestApp {
		t.Errorf("a pod without an answer must fail, and the call names that pod and database: %+v, %v", exec.Calls[len(exec.Calls)-1], err)
	}
	for _, part := range []string{"pod db-b-0", "database app", statement, failed.Err.Error()} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("the error %q lacks %q", err, part)
		}
	}
	// psql reads a value of -d with "=" in it as a connection string, and a role with CREATEDB chooses the name of a database.
	for name, want := range map[string]string{
		"host=198.51.100.7 port=5432 dbname=postgres": `dbname='host=198.51.100.7 port=5432 dbname=postgres'`,
		"postgresql://198.51.100.7/postgres":          `dbname='postgresql://198.51.100.7/postgres'`,
		`it's a \ name`:                               `dbname='it\'s a \\ name'`,
		`' host=198.51.100.7 x='`:                     `dbname='\' host=198.51.100.7 x=\''`,
		"":                                            `dbname=''`,
	} {
		_, _ = d.sql(ctx, testPod, name, statement)
		if got := exec.Calls[len(exec.Calls)-1].Argv[6]; got != want {
			t.Errorf("the database %q went to psql as -d %s, want %s", name, got, want)
		}
	}
	d.Exec = nil
	if _, err := d.sql(ctx, testPod, "postgres", statement); !errors.Is(err, ErrNoExec) {
		t.Errorf("sql without an Execer = %v, want ErrNoExec", err)
	}
}

func TestConditionIsAndClusterLabels(t *testing.T) {
	const progressing, no, paused = "Progressing", "False", "Paused"
	obj := &unstructured.Unstructured{}
	obj.SetGeneration(4)
	// Stale was written for an older generation of the spec.
	conditions := []any{
		map[string]any{"type": progressing, "status": no, "reason": paused, "observedGeneration": int64(4)},
		map[string]any{"type": "Stale", "status": no, "reason": paused, "observedGeneration": int64(3)},
	}
	if err := unstructured.SetNestedSlice(obj.Object, conditions, "status", "conditions"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		conditionType, status, reason string
		want                          bool
	}{
		{progressing, no, paused, true},
		{progressing, "True", paused, false},
		{progressing, no, "Other", false},
		{"Stale", no, paused, false},
		{"Missing", no, paused, false},
	} {
		if got := conditionIs(obj, tc.conditionType, tc.status, tc.reason); got != tc.want {
			t.Errorf("conditionIs(%s, %s, %s) = %v, want %v", tc.conditionType, tc.status, tc.reason, got, tc.want)
		}
	}

	endpoints := platformtest.PatroniEndpoints("ns", "db", testIdentifier)
	if len(endpoints) != 2 || endpoints[0].Name != "db-ha" || endpoints[1].Name != "db-ha-config" ||
		endpoints[0].Annotations["optime"] == "" || endpoints[1].Annotations["initialize"] != testIdentifier {
		t.Fatalf("PatroniEndpoints = %+v", endpoints)
	}
	if !hasClusterLabels(endpoints[0], "db") || hasClusterLabels(endpoints[0], "other") {
		t.Error("hasClusterLabels does not follow the labels of the Patroni Endpoints")
	}
	if hasClusterLabels(&metav1.ObjectMeta{Labels: map[string]string{labelCluster: "db"}}, "db") {
		t.Error("hasClusterLabels passes an object without the patroni label")
	}
}
