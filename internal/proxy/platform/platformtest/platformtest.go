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

// Package platformtest holds the fakes that the tests of the connectors and
// of the controller share: objects of the database operators as envtest
// stores them, and a pod exec that answers from a table. It does not import
// the package platform, so the tests of that package can use it.
package platformtest

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The label keys of Crunchy PGO, which the Percona operator kept.
const (
	labelCluster  = "postgres-operator.crunchydata.com/cluster"
	labelInstance = "postgres-operator.crunchydata.com/instance"
	labelPatroni  = "postgres-operator.crunchydata.com/patroni"
)

// Exec is a fake platform.Execer. Answer decides the output. Calls records every call.
type Exec struct {
	Answer func(pod, container string, argv []string) ([]byte, error)
	Calls  []Call
}

// Call is one call of Exec.InContainer.
type Call struct {
	Pod, Container string
	Argv           []string
}

// InContainer records the call and returns what Answer returns. Without Answer every call fails.
func (e *Exec) InContainer(_ context.Context, _, pod, container string, argv []string) ([]byte, error) {
	e.Calls = append(e.Calls, Call{Pod: pod, Container: container, Argv: argv})
	if e.Answer == nil {
		return nil, fmt.Errorf("platformtest: no answer for %v in %s/%s", argv, pod, container)
	}
	return e.Answer(pod, container, argv)
}

// SQL answers psql calls: pod, then statement (the last argument), give the output.
// A statement that is not in the map is an error, so a test sees an unexpected query.
func SQL(rows map[string]map[string]string) func(pod, container string, argv []string) ([]byte, error) {
	return func(pod, _ string, argv []string) ([]byte, error) {
		if len(argv) == 0 || argv[0] != "psql" {
			return nil, fmt.Errorf("platformtest: %v is not a psql call", argv)
		}
		out, ok := rows[pod][argv[len(argv)-1]]
		if !ok {
			return nil, fmt.Errorf("platformtest: pod %s has no answer for %q", pod, argv[len(argv)-1])
		}
		return []byte(out), nil
	}
}

func cluster(apiVersion, kind, namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": apiVersion,
		"kind":       kind,
		"metadata":   map[string]any{"namespace": namespace, "name": name},
		"spec":       map[string]any{"postgresVersion": int64(17)},
	}}
}

// CrunchyCluster is a PostgresCluster of Crunchy PGO with spec.postgresVersion 17.
func CrunchyCluster(namespace, name string) *unstructured.Unstructured {
	return cluster("postgres-operator.crunchydata.com/v1beta1", "PostgresCluster", namespace, name)
}

// PerconaCluster is a PerconaPGCluster with spec.postgresVersion 17 and one repository "repo1".
func PerconaCluster(namespace, name string) *unstructured.Unstructured {
	obj := cluster("pgv2.percona.com/v2", "PerconaPGCluster", namespace, name)
	repos := []any{map[string]any{"name": "repo1"}}
	if err := unstructured.SetNestedSlice(obj.Object, repos, "spec", "backups", "pgbackrest", "repos"); err != nil {
		panic(err)
	}
	return obj
}

// PerconaUpstream is the PostgresCluster that the Percona operator makes from
// owner: the same name, and a controller owner reference. Create owner first, because the reference needs its UID.
func PerconaUpstream(owner *unstructured.Unstructured) *unstructured.Unstructured {
	obj := cluster("upstream.pgv2.percona.com/v1beta1", "PostgresCluster", owner.GetNamespace(), owner.GetName())
	obj.SetOwnerReferences(controller(owner))
	return obj
}

func controller(owner client.Object) []metav1.OwnerReference {
	gvk := owner.GetObjectKind().GroupVersionKind()
	return []metav1.OwnerReference{{
		APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind, Name: owner.GetName(), UID: owner.GetUID(),
		Controller: ptr.To(true),
	}}
}

func instanceLabels(clusterName, instance string) map[string]string {
	return map[string]string{labelCluster: clusterName, labelInstance: instance}
}

// InstanceSet is the StatefulSet of one instance: the labels, owner as its
// controller, the volumes postgres-data and postgres-wal, and one replica.
func InstanceSet(owner client.Object, clusterName, instance string) *appsv1.StatefulSet {
	labels := instanceLabels(clusterName, instance)
	claim := func(volume, suffix string) corev1.Volume {
		return corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: instance + suffix},
		}}
	}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: owner.GetNamespace(), Name: instance, Labels: labels, OwnerReferences: controller(owner),
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "database", Image: "example.test/postgres:17"}},
					Volumes:    []corev1.Volume{claim("postgres-data", "-pgdata"), claim("postgres-wal", "-pgwal")},
				},
			},
		},
		Status: appsv1.StatefulSetStatus{Replicas: 1, ReadyReplicas: 1},
	}
}

// Claims are the Bound claims <instance>-pgdata and <instance>-pgwal. A nil owner gives claims
// without an owner reference and without a namespace, which the caller then sets.
func Claims(owner client.Object, clusterName, instance string) []*corev1.PersistentVolumeClaim {
	claims := make([]*corev1.PersistentVolumeClaim, 0, 2)
	for _, suffix := range []string{"-pgdata", "-pgwal"} {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: instance + suffix, Labels: instanceLabels(clusterName, instance)},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
		}
		if owner != nil {
			pvc.Namespace, pvc.OwnerReferences = owner.GetNamespace(), controller(owner)
		}
		claims = append(claims, pvc)
	}
	return claims
}

// DatabasePod is the running and ready pod <instance>-0 of an instance, with the container database.
func DatabasePod(namespace, clusterName, instance string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: instance + "-0", Labels: instanceLabels(clusterName, instance)},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "database", Image: "example.test/postgres:17"}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

// PatroniEndpoints are the objects in which Patroni keeps its state:
// <cluster>-ha with an optime, and <cluster>-ha-config with initialize and a config.
//
//nolint:staticcheck // Patroni writes Endpoints, not EndpointSlices.
func PatroniEndpoints(namespace, clusterName, initialize string) []*corev1.Endpoints {
	meta := func(name string, annotations map[string]string) metav1.ObjectMeta {
		return metav1.ObjectMeta{
			Namespace: namespace, Name: name, Annotations: annotations,
			Labels: map[string]string{labelCluster: clusterName, labelPatroni: clusterName + "-ha"},
		}
	}
	return []*corev1.Endpoints{
		{ObjectMeta: meta(clusterName+"-ha", map[string]string{"optime": "100663296"})},
		{ObjectMeta: meta(clusterName+"-ha-config", map[string]string{
			"initialize": initialize,
			"config":     `{"loop_wait":10,"ttl":30}`,
		})},
	}
}

// Apply creates each object and then writes its status when it has one
// (a Bound claim, the replicas of a StatefulSet, a Ready pod, a cluster status).
func Apply(ctx context.Context, c client.Client, objs ...client.Object) error {
	for _, obj := range objs {
		// Create drops the status and overwrites obj with the answer of the server.
		want := obj.DeepCopyObject()
		if err := c.Create(ctx, obj); err != nil {
			return fmt.Errorf("create %T %s: %w", obj, obj.GetName(), err)
		}
		switch o := obj.(type) {
		case *appsv1.StatefulSet:
			o.Status = want.(*appsv1.StatefulSet).Status
		case *corev1.PersistentVolumeClaim:
			o.Status = want.(*corev1.PersistentVolumeClaim).Status
		case *corev1.Pod:
			o.Status = want.(*corev1.Pod).Status
		case *unstructured.Unstructured:
			status, ok := want.(*unstructured.Unstructured).Object["status"]
			if !ok {
				continue
			}
			o.Object["status"] = status
		default:
			continue
		}
		if err := c.Status().Update(ctx, obj); err != nil {
			return fmt.Errorf("status of %T %s: %w", obj, obj.GetName(), err)
		}
	}
	return nil
}
