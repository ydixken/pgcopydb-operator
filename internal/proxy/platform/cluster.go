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
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

var (
	crunchyClusterGVK  = schema.GroupVersionKind{Group: "postgres-operator.crunchydata.com", Version: "v1beta1", Kind: "PostgresCluster"}
	perconaClusterGVK  = schema.GroupVersionKind{Group: "pgv2.percona.com", Version: "v2", Kind: "PerconaPGCluster"}
	perconaUpstreamGVK = schema.GroupVersionKind{Group: "upstream.pgv2.percona.com", Version: "v1beta1", Kind: "PostgresCluster"}
	perconaBackupGVK   = schema.GroupVersionKind{Group: "pgv2.percona.com", Version: "v2", Kind: "PerconaPGBackup"}
)

// The Percona operator is a fork of Crunchy PGO and kept its label keys.
const (
	labelCluster  = "postgres-operator.crunchydata.com/cluster"
	labelInstance = "postgres-operator.crunchydata.com/instance" // on instance StatefulSets, pods and claims
	labelPatroni  = "postgres-operator.crunchydata.com/patroni"  // "<cluster>-ha" on the Patroni Endpoints
	labelRepoHost = "postgres-operator.crunchydata.com/pgbackrest-dedicated"

	containerDatabase   = "database"
	containerPGBackRest = "pgbackrest"
	volumeData          = "postgres-data"
	volumeWAL           = "postgres-wal"
	stanza              = "db"

	// Both sides must have the same major, and a receiver does not know the major of the source before the copy.
	supportedPostgresVersion = 17
)

func refuse(reason, format string, args ...any) *Refusal {
	return &Refusal{Reason: reason, Err: fmt.Errorf(format, args...)}
}

// describe reads the cluster object and builds Info, with the system identifier
// of status.patroni of that object. It refuses a spec.postgresVersion other
// than 17 (PostgresVersionUnsupported) and a standby cluster (StandbyClusterUnsupported).
func (d Deps) describe(ctx context.Context, gvk schema.GroupVersionKind) (*unstructured.Unstructured, Info, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := d.Reader.Get(ctx, d.Cluster, obj); err != nil {
		return nil, Info{}, err
	}
	// Every patch carries the resourceVersion of this read, so the check and the write name one object.
	if uid := d.Facts[FactClusterUID]; uid != "" && uid != string(obj.GetUID()) {
		return nil, Info{}, fmt.Errorf("%w: %s %s has uid %s, and this run started on uid %s",
			ErrClusterReplaced, gvk.Kind, d.Cluster, obj.GetUID(), uid)
	}
	// The field errors are not checked: a missing or mistyped field reads as zero, and zero is refused or empty.
	version, _, _ := unstructured.NestedInt64(obj.Object, "spec", "postgresVersion")
	if version != supportedPostgresVersion {
		return nil, Info{}, refuse(ReasonPostgresVersionUnsupported,
			"%s %s has spec.postgresVersion %d: only PostgreSQL %d runs", gvk.Kind, d.Cluster, version, supportedPostgresVersion)
	}
	if standby, _, _ := unstructured.NestedBool(obj.Object, "spec", "standby", "enabled"); standby {
		return nil, Info{}, refuse(ReasonStandbyClusterUnsupported,
			"%s %s is a standby cluster (spec.standby.enabled): its leader never leaves recovery", gvk.Kind, d.Cluster)
	}
	identifier, _, _ := unstructured.NestedString(obj.Object, "status", "patroni", "systemIdentifier")
	dataDir := fmt.Sprintf("pg%d", version)
	return obj, Info{
		UID:              obj.GetUID(),
		Kind:             gvk.Kind,
		PostgresVersion:  int(version),
		SystemIdentifier: identifier,
		DataDir:          dataDir,
		WALDir:           dataDir + "_wal",
		WALLink:          "/pgwal/" + dataDir + "_wal",
		Claim:            obj.GetAnnotations()[AnnotationClaim],
		Completed:        obj.GetAnnotations()[AnnotationCompleted],
	}, nil
}

// ClaimedBy is the Wait of a run whose cluster object another session holds.
// A Migration of that session can still stop the cluster or write to its volumes.
func ClaimedBy(kind string, cluster types.NamespacedName, claim string) *Wait {
	return &Wait{ReasonClaimedByOtherSession, fmt.Sprintf(
		"%s %s carries the claim of proxy session %q: this run waits until that session ends. "+
			"Remove the annotation %s by hand only when no Migration of that session exists", kind, cluster, claim, AnnotationClaim)}
}

// claimed returns a Wait with reason ClaimedByOtherSession when another session holds obj.
func (d Deps) claimed(obj *unstructured.Unstructured) *Wait {
	if claim := obj.GetAnnotations()[AnnotationClaim]; claim != "" && claim != d.Session {
		return ClaimedBy(obj.GetKind(), d.Cluster, claim)
	}
	return nil
}

// patchCluster sends one merge patch of what mutate changes, with the
// resourceVersion of obj as precondition. A conflict comes back as an error.
func (d Deps) patchCluster(ctx context.Context, obj *unstructured.Unstructured, mutate func(*unstructured.Unstructured)) error {
	before := obj.DeepCopy()
	mutate(obj)
	return d.Client.Patch(ctx, obj, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// setClaim is for use inside mutate: it sets AnnotationClaim to the session.
func (d Deps) setClaim(obj *unstructured.Unstructured) {
	annotations := obj.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[AnnotationClaim] = d.Session
	obj.SetAnnotations(annotations)
}

// release removes the claim of this session, sets AnnotationCompleted when
// completed, and applies mutate, all in one patch. Without the claim of this
// session it does nothing.
//
//nolint:unparam // The results are those of Release, so a connector returns them as they are.
func (d Deps) release(
	ctx context.Context, gvk schema.GroupVersionKind, completed bool, mutate func(*unstructured.Unstructured),
) (*Wait, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := d.Reader.Get(ctx, d.Cluster, obj); err != nil {
		return nil, err
	}
	if obj.GetAnnotations()[AnnotationClaim] != d.Session {
		return nil, nil
	}
	return nil, d.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
		annotations := o.GetAnnotations()
		delete(annotations, AnnotationClaim)
		if completed {
			annotations[AnnotationCompleted] = d.Session
		}
		o.SetAnnotations(annotations)
		if mutate != nil {
			mutate(o)
		}
	})
}

// upstream returns the PostgresCluster of the Percona upstream group with the
// name of the cluster. It must have a controller owner reference to owner,
// else the error is a Refusal with reason UpstreamNotOwned.
func (d Deps) upstream(ctx context.Context, owner *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(perconaUpstreamGVK)
	if err := d.Reader.Get(ctx, d.Cluster, obj); err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(obj, owner) {
		return nil, refuse(ReasonUpstreamNotOwned, "%s %s (group %s) is not controlled by %s %s (uid %s)",
			perconaUpstreamGVK.Kind, d.Cluster, perconaUpstreamGVK.Group, owner.GetKind(), owner.GetName(), owner.GetUID())
	}
	return obj, nil
}

// instanceSets returns the StatefulSets with the labels cluster=<cluster> and
// instance that ownerUID controls, sorted by name.
func (d Deps) instanceSets(ctx context.Context, ownerUID types.UID) ([]appsv1.StatefulSet, error) {
	list := &appsv1.StatefulSetList{}
	if err := d.Reader.List(ctx, list, client.InNamespace(d.Cluster.Namespace),
		client.MatchingLabels{labelCluster: d.Cluster.Name}, client.HasLabels{labelInstance}); err != nil {
		return nil, err
	}
	sets := slices.DeleteFunc(list.Items, func(sts appsv1.StatefulSet) bool { return !controlledBy(&sts, ownerUID) })
	slices.SortFunc(sets, func(a, b appsv1.StatefulSet) int { return strings.Compare(a.Name, b.Name) })
	return sets, nil
}

func controlledBy(obj metav1.Object, uid types.UID) bool {
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.UID == uid
}

// instance returns the name and the typed volumes of one instance StatefulSet.
// It refuses with VolumesUnsupported: no data or WAL claim, any other claim (a tablespace), and a claim
// that is missing, not Bound, without the labels of the instance, or not controlled by a set claimOwner.
func (d Deps) instance(ctx context.Context, sts *appsv1.StatefulSet, info Info, claimOwner types.UID) (v1beta1.ProxyInstance, error) {
	none := v1beta1.ProxyInstance{}
	claims := map[string]string{}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		switch {
		case v.PersistentVolumeClaim == nil:
		case v.Name == volumeData || v.Name == volumeWAL:
			claims[v.Name] = v.PersistentVolumeClaim.ClaimName
		default:
			return none, refuse(ReasonVolumesUnsupported,
				"instance %s mounts the claim %s as volume %s: only %s and %s can be copied, a tablespace cannot",
				sts.Name, v.PersistentVolumeClaim.ClaimName, v.Name, volumeData, volumeWAL)
		}
	}
	for _, volume := range []string{volumeData, volumeWAL} {
		name := claims[volume]
		if name == "" {
			return none, refuse(ReasonVolumesUnsupported, "instance %s has no claim for the volume %s", sts.Name, volume)
		}
		pvc := &corev1.PersistentVolumeClaim{}
		if err := d.Reader.Get(ctx, types.NamespacedName{Namespace: sts.Namespace, Name: name}, pvc); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return none, err
			}
			return none, refuse(ReasonVolumesUnsupported, "instance %s: the claim %s does not exist", sts.Name, name)
		}
		switch {
		case pvc.Status.Phase != corev1.ClaimBound:
			return none, refuse(ReasonVolumesUnsupported, "instance %s: the claim %s is %q, not Bound", sts.Name, name, pvc.Status.Phase)
		case pvc.Labels[labelCluster] != d.Cluster.Name || pvc.Labels[labelInstance] != sts.Name:
			return none, refuse(ReasonVolumesUnsupported,
				"instance %s: the claim %s does not carry the labels of cluster %s and of this instance", sts.Name, name, d.Cluster.Name)
		case claimOwner != "" && !controlledBy(pvc, claimOwner):
			return none, refuse(ReasonVolumesUnsupported, "instance %s: the claim %s is not controlled by the cluster object", sts.Name, name)
		}
	}
	return v1beta1.ProxyInstance{Name: sts.Name, Volumes: v1beta1.ProxyVolumes{
		PGData: v1beta1.ProxyVolume{ClaimName: claims[volumeData], Directory: info.DataDir},
		PGWAL:  &v1beta1.ProxyVolume{ClaimName: claims[volumeWAL], Directory: info.WALDir},
	}}, nil
}

// databasePods lists the pods with the labels cluster=<cluster> and instance.
func (d Deps) databasePods(ctx context.Context) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	err := d.Reader.List(ctx, list, client.InNamespace(d.Cluster.Namespace),
		client.MatchingLabels{labelCluster: d.Cluster.Name}, client.HasLabels{labelInstance})
	return list.Items, err
}

// StatementError is a statement that a database pod did not run, or answered in a form that the connector
// does not know. It can fail the same way in every pass, so the frame reports it as a wait.
type StatementError struct {
	Pod, Database, Statement string
	Err                      error
}

func (e *StatementError) Error() string {
	return fmt.Sprintf("pod %s, database %s: the statement %q failed: %v", e.Pod, e.Database, e.Statement, e.Err)
}

func (e *StatementError) Unwrap() error { return e.Err }

// sqlDatabase writes a database name as the value of -d. psql takes a value with "=" as a connection
// string, and a role with CREATEDB chooses the name. As a quoted parameter the name is a name and nothing else.
func sqlDatabase(name string) string {
	return "dbname='" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(name) + "'"
}

// sql runs one statement with psql in the database container of pod and returns the rows, fields
// separated by "|". ErrNoExec without an Execer, and a StatementError when the command fails.
func (d Deps) sql(ctx context.Context, pod, database, statement string) ([]string, error) {
	if d.Exec == nil {
		return nil, ErrNoExec
	}
	// An argument vector, never a shell: the statement reaches psql as one argument.
	out, err := d.Exec.InContainer(ctx, d.Cluster.Namespace, pod, containerDatabase,
		[]string{"psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-d", sqlDatabase(database), "-c", statement})
	if err != nil {
		return nil, &StatementError{Pod: pod, Database: database, Statement: statement, Err: err}
	}
	text := strings.TrimSpace(string(out))
	if text == "" {
		return nil, nil
	}
	return strings.Split(text, "\n"), nil
}

// conditionIs reports a condition of obj with this status and reason whose
// observedGeneration equals metadata.generation.
func conditionIs(obj *unstructured.Unstructured, conditionType, status, reason string) bool {
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, item := range conditions {
		c, ok := item.(map[string]any)
		if !ok || c["type"] != conditionType {
			continue
		}
		observed, _, _ := unstructured.NestedInt64(c, "observedGeneration")
		return c["status"] == status && c["reason"] == reason && observed == obj.GetGeneration()
	}
	return false
}

// hasClusterLabels reports the labels cluster=<cluster> and patroni=<cluster>-ha.
func hasClusterLabels(obj metav1.Object, cluster string) bool {
	labels := obj.GetLabels()
	return labels[labelCluster] == cluster && labels[labelPatroni] == cluster+"-ha"
}
