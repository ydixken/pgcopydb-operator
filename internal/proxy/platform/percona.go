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
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The wait reasons of the stop, the freeze, the start and the health check.
const (
	perconaReasonSynchronousMode    = "SynchronousModeUnsupported"
	perconaReasonUnmanaged          = "TargetUnmanaged"
	perconaReasonStopping           = "StoppingTarget"
	perconaReasonStarted            = "TargetAlreadyStarted"
	perconaReasonFreezing           = "FreezingTarget"
	perconaReasonUnfreezing         = "Unfreezing"
	perconaReasonWaitingForLeader   = "WaitingForLeader"
	perconaReasonWaitingForReplicas = "WaitingForReplicas"
	perconaReasonIdentifierMismatch = "IdentifierMismatch"
)

// percona is the Target for a cluster of the Percona Operator for PostgreSQL.
type percona struct{ Deps }

// Describe takes the system identifier from the upstream object: the status
// of the PerconaPGCluster has it in another place.
func (p *percona) Describe(ctx context.Context) (Info, error) {
	obj, info, err := p.describe(ctx, perconaClusterGVK)
	if err != nil {
		return Info{}, err
	}
	up, err := p.upstream(ctx, obj)
	if err != nil {
		return Info{}, err
	}
	info.SystemIdentifier, _, _ = unstructured.NestedString(up.Object, "status", "patroni", "systemIdentifier")
	return info, nil
}

// perconaObjects reads the PerconaPGCluster and the upstream PostgresCluster that it controls.
func (p *percona) perconaObjects(ctx context.Context) (obj, up *unstructured.Unstructured, info Info, err error) {
	if obj, info, err = p.describe(ctx, perconaClusterGVK); err != nil {
		return nil, nil, Info{}, err
	}
	if up, err = p.upstream(ctx, obj); err != nil {
		return nil, nil, Info{}, err
	}
	return obj, up, info, nil
}

// perconaFlag reads one switch of a spec. A missing field is false.
func perconaFlag(obj *unstructured.Unstructured, field string) bool {
	value, _, _ := unstructured.NestedBool(obj.Object, "spec", field)
	return value
}

// perconaSetFlag is a mutate function for patchCluster.
func perconaSetFlag(field string, value bool) func(*unstructured.Unstructured) {
	return func(o *unstructured.Unstructured) { _ = unstructured.SetNestedField(o.Object, value, "spec", field) }
}

// perconaSets returns the instance StatefulSets. A cluster keeps them while it
// is stopped, so none is refused: an empty list would read as "nothing runs".
func (p *percona) perconaSets(ctx context.Context, up *unstructured.Unstructured) ([]appsv1.StatefulSet, error) {
	sets, err := p.instanceSets(ctx, up.GetUID())
	if err != nil {
		return nil, err
	}
	if len(sets) == 0 {
		return nil, refuse(ReasonInstanceNotFound,
			"PerconaPGCluster %s has no instance StatefulSet that its upstream PostgresCluster (uid %s) controls", p.Cluster, up.GetUID())
	}
	return sets, nil
}

// perconaEndpoints returns the object <cluster><suffix> of Patroni, or nil when it does not exist.
//
//nolint:staticcheck // Patroni writes Endpoints, not EndpointSlices.
func (p *percona) perconaEndpoints(ctx context.Context, suffix string) (*corev1.Endpoints, error) {
	ep := &corev1.Endpoints{}
	err := p.Reader.Get(ctx, types.NamespacedName{Namespace: p.Cluster.Namespace, Name: p.Cluster.Name + suffix}, ep)
	if err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return ep, nil
}

// Stop sets spec.pause with the claim of this session, and is done when the
// upstream object has the stop, no instance runs, and Patroni gave up the leader key.
// It never stops a target that this session started.
func (p *percona) Stop(ctx context.Context) (*Wait, error) {
	obj, up, _, err := p.perconaObjects(ctx)
	if err != nil {
		return nil, err
	}
	if wait := p.claimed(obj); wait != nil {
		return wait, nil
	}
	if perconaFlag(obj, "unmanaged") && !perconaFlag(up, "shutdown") {
		return &Wait{perconaReasonUnmanaged, fmt.Sprintf(
			"PerconaPGCluster %s has spec.unmanaged true and its upstream PostgresCluster is not stopped: "+
				"the Percona operator does not act on spec.pause. Set spec.unmanaged to false", p.Cluster)}, nil
	}
	switch {
	case !perconaFlag(obj, "pause"):
		// Stop writes the claim and the stop in one patch, so a claimed cluster that is not stopped is one that Start or a person started.
		if obj.GetAnnotations()[AnnotationClaim] == p.Session {
			return &Wait{perconaReasonStarted, fmt.Sprintf(
				"PerconaPGCluster %s carries the claim of proxy session %q, and spec.pause is not true: this session stopped the cluster before, "+
					"and the start after its copy or a person lifted that stop. The operator does not stop it again, because it can run "+
					"the copied data. A new copy needs a new session id", p.Cluster, p.Session)}, nil
		}
		if wait, err := p.perconaStopBlocked(ctx); wait != nil || err != nil {
			return wait, err
		}
		err = p.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
			p.setClaim(o)
			perconaSetFlag("pause", true)(o)
		})
	case obj.GetAnnotations()[AnnotationClaim] != p.Session:
		// A cluster that an earlier Migration of the copy, or a human, stopped: only the claim is new.
		err = p.patchCluster(ctx, obj, p.setClaim)
	}
	if err != nil {
		return nil, err
	}
	return p.perconaStopped(ctx, up)
}

// perconaStopBlocked names a cluster that this connector cannot stop, and a
// backup that makes the Percona operator ignore a stop. It runs before spec.pause is written.
func (p *percona) perconaStopBlocked(ctx context.Context) (*Wait, error) {
	sync, err := p.perconaEndpoints(ctx, "-ha-sync")
	if err != nil {
		return nil, err
	}
	if sync != nil {
		return &Wait{perconaReasonSynchronousMode, fmt.Sprintf(
			"Endpoints %s-ha-sync exists, so Patroni of PerconaPGCluster %s runs in synchronous mode: a copy into such a cluster is not supported",
			p.Cluster, p.Cluster)}, nil
	}
	backups := &unstructured.UnstructuredList{}
	backups.SetGroupVersionKind(perconaBackupGVK.GroupVersion().WithKind(perconaBackupGVK.Kind + "List"))
	if err := p.Reader.List(ctx, backups, client.InNamespace(p.Cluster.Namespace)); err != nil {
		return nil, err
	}
	for _, backup := range backups.Items {
		cluster, _, _ := unstructured.NestedString(backup.Object, "spec", "pgCluster")
		state, _, _ := unstructured.NestedString(backup.Object, "status", "state")
		if cluster == p.Cluster.Name && (state == "Starting" || state == "Running") {
			return &Wait{ReasonBackupRunning, fmt.Sprintf(
				"PerconaPGBackup %s/%s is %s: the Percona operator ignores a stop of PerconaPGCluster %s while a backup runs",
				backup.GetNamespace(), backup.GetName(), state, p.Cluster.Name)}, nil
		}
	}
	return nil, nil
}

// perconaStopped waits until the stop reached the upstream object, no
// instance is left, and the leader key of Patroni is gone.
func (p *percona) perconaStopped(ctx context.Context, up *unstructured.Unstructured) (*Wait, error) {
	var left []string
	if !perconaFlag(up, "shutdown") {
		left = append(left, "the upstream PostgresCluster does not have spec.shutdown yet")
	}
	sets, err := p.perconaSets(ctx, up)
	if err != nil {
		return nil, err
	}
	for _, sts := range sets {
		if sts.Status.Replicas != 0 {
			left = append(left, fmt.Sprintf("StatefulSet %s has %d replicas", sts.Name, sts.Status.Replicas))
		}
	}
	pods, err := p.databasePods(ctx)
	if err != nil {
		return nil, err
	}
	for _, pod := range pods {
		left = append(left, fmt.Sprintf("pod %s exists", pod.Name))
	}
	leader, err := p.perconaEndpoints(ctx, "-ha")
	if err != nil {
		return nil, err
	}
	if leader != nil {
		// Patroni removes the key in an ordered stop. A member that finds its own name in it starts as a primary.
		if member, ok := leader.Annotations["leader"]; ok {
			left = append(left, fmt.Sprintf("Endpoints %s has the annotation leader (%q). If it stays after the last pod is gone, "+
				"the leader pod was killed: check the log of that pod, then remove the annotation", leader.Name, member))
		}
	}
	if len(left) > 0 {
		return &Wait{perconaReasonStopping, fmt.Sprintf("PerconaPGCluster %s is not stopped: %s", p.Cluster, strings.Join(left, "; "))}, nil
	}
	return nil, nil
}

// Freeze sets spec.unmanaged, and only on a cluster whose stop is observed:
// with both switches in one reconcile the stop never reaches the upstream object.
func (p *percona) Freeze(ctx context.Context) (*Wait, error) {
	obj, up, _, err := p.perconaObjects(ctx)
	if err != nil {
		return nil, err
	}
	if wait := p.claimed(obj); wait != nil {
		return wait, nil
	}
	if !perconaFlag(obj, "pause") {
		return &Wait{perconaReasonStopping, fmt.Sprintf(
			"PerconaPGCluster %s does not have spec.pause: it is not frozen while it can run", p.Cluster)}, nil
	}
	if wait, err := p.perconaStopped(ctx, up); wait != nil || err != nil {
		return wait, err
	}
	if !perconaFlag(obj, "unmanaged") {
		if err := p.patchCluster(ctx, obj, perconaSetFlag("unmanaged", true)); err != nil {
			return nil, err
		}
	}
	// While unmanaged the status of the PerconaPGCluster does not move, so the upstream object tells.
	if !perconaFlag(up, "paused") || !conditionIs(up, "Progressing", "False", "Paused") {
		return &Wait{perconaReasonFreezing, fmt.Sprintf(
			"spec.unmanaged of PerconaPGCluster %s is set: its upstream PostgresCluster does not report spec.paused and the condition Progressing=False/Paused yet",
			p.Cluster)}, nil
	}
	return nil, nil
}

// Instances names every instance and its two claims, and writes the fact instances.
func (p *percona) Instances(ctx context.Context) ([]v1beta1.ProxyInstance, error) {
	_, up, info, err := p.perconaObjects(ctx)
	if err != nil {
		return nil, err
	}
	sets, err := p.perconaSets(ctx, up)
	if err != nil {
		return nil, err
	}
	instances := make([]v1beta1.ProxyInstance, 0, len(sets))
	names := make([]string, 0, len(sets))
	for i := range sets {
		// The claims of a Percona instance have no owner reference, so the labels alone tie them to it.
		inst, err := p.instance(ctx, &sets[i], info, "")
		if err != nil {
			return nil, err
		}
		instances, names = append(instances, inst), append(names, inst.Name)
	}
	p.Facts[FactInstances] = strings.Join(names, ",")
	return instances, nil
}

// Start lifts the freeze, waits until the upstream object has that, and then
// lifts the stop. Nothing else in this package writes false to spec.pause.
func (p *percona) Start(ctx context.Context) (*Wait, error) {
	obj, up, _, err := p.perconaObjects(ctx)
	if err != nil {
		return nil, err
	}
	if wait := p.claimed(obj); wait != nil {
		return wait, nil
	}
	unfreezing := &Wait{perconaReasonUnfreezing, fmt.Sprintf(
		"spec.unmanaged of PerconaPGCluster %s is false: its upstream PostgresCluster still has spec.paused", p.Cluster)}
	switch {
	case perconaFlag(obj, "unmanaged"):
		if err := p.patchCluster(ctx, obj, perconaSetFlag("unmanaged", false)); err != nil {
			return nil, err
		}
		return unfreezing, nil
	case perconaFlag(up, "paused"):
		return unfreezing, nil
	case perconaFlag(obj, "pause"):
		return nil, p.patchCluster(ctx, obj, perconaSetFlag("pause", false))
	}
	return nil, nil
}

// Healthy is done when every instance has a ready pod, all report the copied
// system identifier, one is the leader, and every other one streams from it.
func (p *percona) Healthy(ctx context.Context, systemIdentifier string) (*Wait, error) {
	obj, up, _, err := p.perconaObjects(ctx)
	if err != nil {
		return nil, err
	}
	sets, err := p.perconaSets(ctx, up)
	if err != nil {
		return nil, err
	}
	pods, err := p.databasePods(ctx)
	if err != nil {
		return nil, err
	}
	var notReady []string
	for _, sts := range sets {
		name := sts.Name + "-0"
		if !perconaPodReady(pods, name) {
			notReady = append(notReady, name)
		}
	}
	if len(notReady) > 0 {
		return &Wait{perconaReasonWaitingForLeader, fmt.Sprintf(
			"these pods of PerconaPGCluster %s are not ready: %s. The log of their container %s names the cause",
			p.Cluster, strings.Join(notReady, ", "), containerDatabase)}, nil
	}
	// The state alone proves nothing: it was ready with one of three pods up.
	state, _, _ := unstructured.NestedString(obj.Object, "status", "state")
	ready, _, _ := unstructured.NestedInt64(obj.Object, "status", "postgres", "ready")
	size, _, _ := unstructured.NestedInt64(obj.Object, "status", "postgres", "size")
	if state != "ready" || ready != size {
		return &Wait{perconaReasonWaitingForLeader, fmt.Sprintf(
			"PerconaPGCluster %s has status.state %q with %d of %d instances ready", p.Cluster, state, ready, size)}, nil
	}
	var leaders []string
	for _, sts := range sets {
		pod := sts.Name + "-0"
		rows, err := p.sql(ctx, pod, "postgres", "select pg_is_in_recovery(), system_identifier from pg_control_system()")
		if errors.Is(err, ErrNoExec) {
			return nil, err
		}
		if err != nil || len(rows) != 1 {
			return &Wait{perconaReasonWaitingForLeader, fmt.Sprintf("pod %s does not answer SQL: rows %q, error %v", pod, rows, err)}, nil
		}
		recovery, identifier, _ := strings.Cut(rows[0], "|")
		if identifier != systemIdentifier {
			return &Wait{perconaReasonIdentifierMismatch, fmt.Sprintf(
				"pod %s reports the system identifier %q, and the copy has %q: this instance does not run the copied data",
				pod, identifier, systemIdentifier)}, nil
		}
		if recovery == "f" {
			leaders = append(leaders, pod)
		}
	}
	if len(leaders) != 1 {
		return &Wait{perconaReasonWaitingForLeader, fmt.Sprintf(
			"PerconaPGCluster %s needs exactly one instance out of recovery, and has %d: %s",
			p.Cluster, len(leaders), strings.Join(leaders, ", "))}, nil
	}
	rows, err := p.sql(ctx, leaders[0], "postgres", "select count(*) from pg_stat_replication where state = 'streaming'")
	if errors.Is(err, ErrNoExec) {
		return nil, err
	}
	if want := strconv.Itoa(len(sets) - 1); err != nil || len(rows) != 1 || rows[0] != want {
		return &Wait{perconaReasonWaitingForReplicas, fmt.Sprintf(
			"the leader %s must have %s streaming replicas: rows %q, error %v", leaders[0], want, rows, err)}, nil
	}
	return nil, nil
}

// perconaPodReady reports a pod of this name that has the condition Ready.
func perconaPodReady(pods []corev1.Pod, name string) bool {
	for _, pod := range pods {
		if pod.Name != name {
			continue
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodReady {
				return c.Status == corev1.ConditionTrue
			}
		}
	}
	return false
}

// Release removes the claim. The target stays as it is: stopped and frozen
// before the start, running after it.
func (p *percona) Release(ctx context.Context, completed bool) (*Wait, error) {
	return p.release(ctx, perconaClusterGVK, completed, nil)
}
