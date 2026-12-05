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
	"regexp"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The wait reasons of the replica mode.
const (
	crunchyReplicaSourceNotRunning       = "SourceNotRunning"
	crunchyReplicaNoReplica              = "NoReplica"
	crunchyReplicaSourceAlreadyPaused    = "SourceAlreadyPaused"
	crunchyReplicaFreezingSource         = "FreezingSource"
	crunchyReplicaWaitingForTransactions = "WaitingForTransactions"
	crunchyReplicaWaitingForReplay       = "WaitingForReplay"
	crunchyReplicaStoppingReplica        = "StoppingReplica"
)

// The statements of the replica mode. All run in the database postgres, but the one for the unlogged relations.
const (
	crunchyReplicaSQLRecovery  = "select pg_is_in_recovery()"
	crunchyReplicaSQLDatabases = "select datname from pg_database where datallowconn order by 1"
	crunchyReplicaSQLUnlogged  = "select n.nspname, c.relname, c.relkind from pg_class c join pg_namespace n on n.oid = c.relnamespace " +
		"where c.relpersistence = 'u' and c.relkind in ('r', 'p', 'S') order by 1, 2"
	crunchyReplicaSQLSubscriptions = "select subname from pg_subscription where subenabled order by 1"
	crunchyReplicaSQLReceiver      = "select status from pg_stat_wal_receiver"
	// The flush position and never the insert position: after a segment switch the insert position stays ahead.
	crunchyReplicaSQLCapture = "select pg_current_wal_flush_lsn(), pg_snapshot_xmin(pg_current_snapshot()), " +
		"pg_snapshot_xmax(pg_current_snapshot()), extract(epoch from clock_timestamp())::bigint"
	crunchyReplicaSQLXmax = "select pg_snapshot_xmax(pg_current_snapshot())"
)

const (
	// crunchyReplicaCaptureGap is the time between the two captures, in seconds. With synchronous_commit
	// off a commit is acknowledged before its WAL is flushed, and the WAL writer flushes it well inside this time.
	crunchyReplicaCaptureGap = 2
	// crunchyReplicaLossNames is how many unlogged relations the approval text names.
	crunchyReplicaLossNames = 10
)

// crunchyReplicaLSN is what a position must look like before it goes into a statement.
var crunchyReplicaLSN = regexp.MustCompile(`^[0-9A-F]+/[0-9A-F]+$`)

// crunchyReplica is the Source that stops one replica of a Crunchy PGO cluster
// and copies its volumes, while the primary keeps running.
type crunchyReplica struct{ Deps }

func (c *crunchyReplica) Describe(ctx context.Context) (Info, error) {
	_, info, err := c.describe(ctx, crunchyClusterGVK)
	return info, err
}

// crunchyReplicaPod names the one pod of an instance StatefulSet.
func crunchyReplicaPod(sts *appsv1.StatefulSet) string { return sts.Name + "-0" }

// crunchyReplicaUnknown is the error for an answer in a form that the connector does not know.
func crunchyReplicaUnknown(pod, database, statement, answer string) error {
	return &StatementError{Pod: pod, Database: database, Statement: statement, Err: fmt.Errorf("the answer %q has an unknown form", answer)}
}

// crunchyReplicaAnswer returns the one row of an answer of the database postgres, or an error that names the statement.
func crunchyReplicaAnswer(pod, statement string, rows []string) (string, error) {
	if len(rows) != 1 {
		return "", crunchyReplicaUnknown(pod, "postgres", statement, strings.Join(rows, "\n"))
	}
	return rows[0], nil
}

// held returns the StatefulSet that this session scaled to zero, or nil.
func (c *crunchyReplica) held(sets []appsv1.StatefulSet) *appsv1.StatefulSet {
	for i := range sets {
		if sets[i].Annotations[AnnotationHeld] == c.Session {
			return &sets[i]
		}
	}
	return nil
}

// roles asks the ready pod of every instance if it is in recovery. Both results are sorted by name.
// Only the pod of a StatefulSet of the cluster object is asked: the labels of a pod prove nothing.
func (c *crunchyReplica) roles(ctx context.Context, sets []appsv1.StatefulSet) (primaries, replicas []*appsv1.StatefulSet, err error) {
	pods, err := c.databasePods(ctx)
	if err != nil {
		return nil, nil, err
	}
	ready := map[string]bool{}
	for _, pod := range pods {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue && pod.DeletionTimestamp.IsZero() {
				ready[pod.Name] = true
			}
		}
	}
	for i := range sets {
		pod := crunchyReplicaPod(&sets[i])
		if !ready[pod] {
			continue
		}
		rows, err := c.sql(ctx, pod, "postgres", crunchyReplicaSQLRecovery)
		if err != nil {
			return nil, nil, err
		}
		switch answer, err := crunchyReplicaAnswer(pod, crunchyReplicaSQLRecovery, rows); {
		case err != nil:
			return nil, nil, err
		case answer == "f":
			primaries = append(primaries, &sets[i])
		case answer == "t":
			replicas = append(replicas, &sets[i])
		default:
			return nil, nil, crunchyReplicaUnknown(pod, "postgres", crunchyReplicaSQLRecovery, answer)
		}
	}
	return primaries, replicas, nil
}

func (c *crunchyReplica) noReplica(primaries, replicas int, why string) *Wait {
	return &Wait{crunchyReplicaNoReplica, fmt.Sprintf(
		"PostgresCluster %s has %d ready pods that answer as the primary and %d that answer as a replica: %s",
		c.Cluster, primaries, replicas, why)}
}

// Check has no side effect. It refuses a cluster whose volumes the copy cannot
// take, and lists what a copy from a replica does not hold.
func (c *crunchyReplica) Check(ctx context.Context) ([]string, *Wait, error) {
	obj, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return nil, nil, err
	}
	if shutdown, _, _ := unstructured.NestedBool(obj.Object, "spec", "shutdown"); shutdown {
		return nil, &Wait{crunchyReplicaSourceNotRunning, fmt.Sprintf(
			"PostgresCluster %s has spec.shutdown true: a copy from a replica needs a source that runs", c.Cluster)}, nil
	}
	sets, err := c.instanceSets(ctx, info.UID)
	if err != nil {
		return nil, nil, err
	}
	if len(sets) == 0 {
		return nil, nil, refuse(ReasonInstanceNotFound, "PostgresCluster %s has no instance StatefulSet", c.Cluster)
	}
	for i := range sets {
		if _, err := c.instance(ctx, &sets[i], info, info.UID); err != nil {
			return nil, nil, err
		}
	}
	primaries, replicas, err := c.roles(ctx, sets)
	if err != nil {
		return nil, nil, err
	}
	// A run that resumes finds its replica stopped already, so the primary alone is enough.
	if len(primaries) != 1 || (len(replicas) == 0 && c.held(sets) == nil) {
		return nil, c.noReplica(len(primaries), len(replicas), "the copy needs exactly one primary and at least one replica"), nil
	}
	primary := crunchyReplicaPod(primaries[0])
	databases, err := c.sql(ctx, primary, "postgres", crunchyReplicaSQLDatabases)
	if err != nil {
		return nil, nil, err
	}
	var unlogged []string
	for _, database := range databases {
		rows, err := c.sql(ctx, primary, database, crunchyReplicaSQLUnlogged)
		if err != nil {
			return nil, nil, err
		}
		for _, row := range rows {
			fields := strings.SplitN(row, "|", 3)
			if len(fields) != 3 {
				return nil, nil, crunchyReplicaUnknown(primary, database, crunchyReplicaSQLUnlogged, row)
			}
			unlogged = append(unlogged, database+"."+fields[0]+"."+fields[1])
		}
	}
	subscriptions, err := c.sql(ctx, primary, "postgres", crunchyReplicaSQLSubscriptions)
	if err != nil {
		return nil, nil, err
	}
	c.Facts[FactUnloggedRelations] = strconv.Itoa(len(unlogged))
	c.Facts[FactEnabledSubscriptions] = strconv.Itoa(len(subscriptions))

	losses := []string{"every change that the primary commits after the replica stopped is missing on the target"}
	if n := len(unlogged); n > 0 {
		losses = append(losses, fmt.Sprintf("%d unlogged relations are empty on the target, and unlogged sequences start again: %s",
			n, strings.Join(unlogged[:min(n, crunchyReplicaLossNames)], ", ")))
	}
	if n := len(subscriptions); n > 0 {
		losses = append(losses, fmt.Sprintf("%d enabled subscriptions start on the target and read the slots of the source: %s",
			n, strings.Join(subscriptions, ", ")))
	}
	return append(losses,
		"a sequence can be up to 32 values ahead, and the statistics are those of the replica",
		"the source has one replica less and Crunchy PGO does not reconcile it until the copy ends"), nil, nil
}

// Stop freezes the cluster object, proves that one streaming replica replayed
// every commit of the primary, scales its StatefulSet to zero, and waits for the pod to go.
func (c *crunchyReplica) Stop(ctx context.Context) (*Wait, error) {
	obj, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return nil, err
	}
	if wait := c.claimed(obj); wait != nil {
		return wait, nil
	}
	sets, err := c.instanceSets(ctx, info.UID)
	if err != nil {
		return nil, err
	}
	// A held StatefulSet is the mark of a stop that began: this call freezes nothing and scales nothing again.
	held := c.held(sets)
	if held == nil {
		if wait, err := c.freeze(ctx, obj); wait != nil || err != nil {
			return wait, err
		}
		var wait *Wait
		if held, wait, err = c.scale(ctx, sets); wait != nil || err != nil {
			return wait, err
		}
	} else if err := c.reclaim(ctx, obj); err != nil {
		return nil, err
	}
	// Written in every call: a status write that failed after the scale, and a Migration that resumes, have no such facts.
	c.Facts[FactSourceMode], c.Facts[FactSourceInstanceName] = v1beta1.ProxySourceReplica, held.Name
	c.restoreCapture(held)
	pod := &corev1.Pod{}
	err = c.Reader.Get(ctx, types.NamespacedName{Namespace: held.Namespace, Name: crunchyReplicaPod(held)}, pod)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	if err == nil || held.Status.Replicas != 0 {
		return &Wait{crunchyReplicaStoppingReplica, fmt.Sprintf(
			"StatefulSet %s has spec.replicas %d and status.replicas %d, and its pod exists: %t. "+
				"The volumes are free when the pod is gone. The operator does not scale a StatefulSet a second time",
			held.Name, ptr.Deref(held.Spec.Replicas, 1), held.Status.Replicas, err == nil)}, nil
	}
	return nil, nil
}

// reclaim sets the claim again on a cluster object that lost it. The caller found the held StatefulSet,
// which proves that the stop is the one of this session, and release gives nothing back without the claim.
func (c *crunchyReplica) reclaim(ctx context.Context, obj *unstructured.Unstructured) error {
	if obj.GetAnnotations()[AnnotationClaim] != "" {
		return nil
	}
	return c.patchCluster(ctx, obj, c.setClaim)
}

// freeze sets spec.paused with the claim of this session, and waits until Crunchy PGO reports the pause.
func (c *crunchyReplica) freeze(ctx context.Context, obj *unstructured.Unstructured) (*Wait, error) {
	freezing := &Wait{crunchyReplicaFreezingSource, fmt.Sprintf(
		"PostgresCluster %s waits for the condition Progressing=False with reason Paused: Crunchy PGO did not report the pause", c.Cluster)}
	paused, _, _ := unstructured.NestedBool(obj.Object, "spec", "paused")
	switch {
	case paused && obj.GetAnnotations()[AnnotationClaim] != c.Session:
		// The operator would lift this pause at the end, and it is not the pause of the operator.
		return &Wait{crunchyReplicaSourceAlreadyPaused, fmt.Sprintf(
			"PostgresCluster %s has spec.paused true and no claim of proxy session %q: "+
				"the person who paused the cluster must set spec.paused to false", c.Cluster, c.Session)}, nil
	case !paused:
		// One patch: the claim says whose pause this is, so it is never there without the claim.
		if err := c.patchCluster(ctx, obj, func(o *unstructured.Unstructured) {
			c.setClaim(o)
			_ = unstructured.SetNestedField(o.Object, true, "spec", "paused")
		}); err != nil {
			return nil, err
		}
		return freezing, nil
	case !conditionIs(obj, "Progressing", "False", "Paused"):
		return freezing, nil
	}
	return nil, nil
}

// scale picks the first streaming replica, proves that it replayed every commit
// of the primary, and scales its StatefulSet to zero in the same call.
func (c *crunchyReplica) scale(ctx context.Context, sets []appsv1.StatefulSet) (*appsv1.StatefulSet, *Wait, error) {
	primaries, replicas, err := c.roles(ctx, sets)
	if err != nil {
		return nil, nil, err
	}
	if len(primaries) != 1 {
		return nil, c.noReplica(len(primaries), len(replicas), "the copy needs exactly one primary"), nil
	}
	var replica *appsv1.StatefulSet
	for _, sts := range replicas {
		if ptr.Deref(sts.Spec.Replicas, 1) != 1 {
			continue
		}
		rows, err := c.sql(ctx, crunchyReplicaPod(sts), "postgres", crunchyReplicaSQLReceiver)
		if err != nil {
			return nil, nil, err
		}
		if len(rows) == 1 && rows[0] == "streaming" {
			replica = sts
			break
		}
	}
	if replica == nil {
		return nil, c.noReplica(len(primaries), len(replicas), "no replica streams from the primary"), nil
	}
	flush, wait, err := c.capture(ctx, crunchyReplicaPod(primaries[0]))
	if wait != nil || err != nil {
		return nil, wait, err
	}
	pod := crunchyReplicaPod(replica)
	statement := fmt.Sprintf("select pg_last_wal_replay_lsn() >= '%s'::pg_lsn, pg_last_wal_replay_lsn()", flush)
	rows, err := c.sql(ctx, pod, "postgres", statement)
	if err != nil {
		return nil, nil, err
	}
	answer, err := crunchyReplicaAnswer(pod, statement, rows)
	if err != nil {
		return nil, nil, err
	}
	caughtUp, replay, _ := strings.Cut(answer, "|")
	if caughtUp != "t" {
		return nil, &Wait{crunchyReplicaWaitingForReplay, fmt.Sprintf(
			"the replica %s replayed up to %q, and the primary flushed up to %s", pod, replay, flush)}, nil
	}
	c.Facts[FactPrimaryFlushLSN], c.Facts[FactReplicaReplayLSN] = flush, replay
	// The capture stays with the stop: the release of a Migration that resumes counts the transaction ids from it.
	capture, err := json.Marshal(map[string]string{
		FactPrimaryFlushLSN: flush, FactPrimaryXmax: c.Facts[FactPrimaryXmax], FactReplicaReplayLSN: replay,
	})
	if err != nil {
		return nil, nil, err
	}
	// One patch under the resourceVersion that was read: the mark and the scale go together, so a repeat finds the mark.
	before := replica.DeepCopy()
	if replica.Annotations == nil {
		replica.Annotations = map[string]string{}
	}
	replica.Annotations[AnnotationHeld], replica.Annotations[AnnotationCapture] = c.Session, string(capture)
	replica.Spec.Replicas = ptr.To(int32(0))
	if err := c.Client.Patch(ctx, replica, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return nil, nil, err
	}
	return replica, nil, nil
}

// capture reads the flush position of the primary. It returns the position of
// the second of two captures that saw no open transaction, have the same xmax,
// and are crunchyReplicaCaptureGap apart: every commit was then flushed before that position.
func (c *crunchyReplica) capture(ctx context.Context, primary string) (string, *Wait, error) {
	rows, err := c.sql(ctx, primary, "postgres", crunchyReplicaSQLCapture)
	if err != nil {
		return "", nil, err
	}
	answer, err := crunchyReplicaAnswer(primary, crunchyReplicaSQLCapture, rows)
	if err != nil {
		return "", nil, err
	}
	fields := strings.Split(answer, "|")
	if len(fields) != 4 || !crunchyReplicaLSN.MatchString(fields[0]) {
		return "", nil, crunchyReplicaUnknown(primary, "postgres", crunchyReplicaSQLCapture, answer)
	}
	flush, xmin, xmax := fields[0], fields[1], fields[2]
	epoch, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil {
		return "", nil, crunchyReplicaUnknown(primary, "postgres", crunchyReplicaSQLCapture, answer)
	}
	if xmin != xmax {
		delete(c.Facts, FactPrimaryFlushLSN)
		delete(c.Facts, FactPrimaryXmax)
		delete(c.Facts, FactPrimaryCaptureEpoch)
		return "", &Wait{crunchyReplicaWaitingForTransactions, fmt.Sprintf(
			"the primary %s has an open or prepared transaction with a transaction id (xmin %s, xmax %s): "+
				"the source must be read-only before the replica stops", primary, xmin, xmax)}, nil
	}
	first, err := strconv.ParseInt(c.Facts[FactPrimaryCaptureEpoch], 10, 64)
	if err != nil || c.Facts[FactPrimaryXmax] != xmax {
		c.Facts[FactPrimaryFlushLSN], c.Facts[FactPrimaryXmax], c.Facts[FactPrimaryCaptureEpoch] = flush, xmax, fields[3]
		return "", &Wait{crunchyReplicaWaitingForReplay, fmt.Sprintf(
			"the primary %s flushed up to %s with xmax %s: a second read after %d seconds must find the same xmax",
			primary, flush, xmax, crunchyReplicaCaptureGap)}, nil
	}
	if epoch-first < crunchyReplicaCaptureGap {
		return "", &Wait{crunchyReplicaWaitingForReplay, fmt.Sprintf(
			"the second read of the primary %s must be %d seconds after the first", primary, crunchyReplicaCaptureGap)}, nil
	}
	return flush, nil, nil
}

// restoreCapture writes the capture facts that the scale patch kept on the StatefulSet.
// They are evidence: an annotation that is absent or does not hold two positions and a number restores nothing.
func (c *crunchyReplica) restoreCapture(held *appsv1.StatefulSet) {
	var kept map[string]string
	if json.Unmarshal([]byte(held.Annotations[AnnotationCapture]), &kept) != nil {
		return
	}
	flush, xmax, replay := kept[FactPrimaryFlushLSN], kept[FactPrimaryXmax], kept[FactReplicaReplayLSN]
	if _, err := strconv.ParseUint(xmax, 10, 64); err != nil || !crunchyReplicaLSN.MatchString(flush) || !crunchyReplicaLSN.MatchString(replay) {
		return
	}
	c.Facts[FactPrimaryFlushLSN], c.Facts[FactPrimaryXmax], c.Facts[FactReplicaReplayLSN] = flush, xmax, replay
}

// Volumes names the volumes of the replica that this session stopped.
func (c *crunchyReplica) Volumes(ctx context.Context) (v1beta1.ProxyVolumes, error) {
	none := v1beta1.ProxyVolumes{}
	_, info, err := c.describe(ctx, crunchyClusterGVK)
	if err != nil {
		return none, err
	}
	sets, err := c.instanceSets(ctx, info.UID)
	if err != nil {
		return none, err
	}
	held := c.held(sets)
	if held == nil {
		return none, refuse(ReasonInstanceNotFound,
			"no instance StatefulSet of PostgresCluster %s carries the annotation %s of proxy session %q", c.Cluster, AnnotationHeld, c.Session)
	}
	inst, err := c.instance(ctx, held, info, info.UID)
	return inst.Volumes, err
}

// Release removes the mark of the stopped replica and lifts the pause. Crunchy
// PGO then starts the replica again. No call writes spec.replicas or spec.shutdown.
func (c *crunchyReplica) Release(ctx context.Context, completed bool) (*Wait, error) {
	// Not describe: a release must not stop on a cluster that describe refuses.
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(crunchyClusterGVK)
	if err := c.Reader.Get(ctx, c.Cluster, obj); err != nil {
		return nil, err
	}
	sets, err := c.instanceSets(ctx, obj.GetUID())
	if err != nil {
		return nil, err
	}
	c.xidsAfterStop(ctx, sets)
	// The mark goes before the claim: release does nothing without the claim, so the next call repairs a crash between the two.
	if held := c.held(sets); held != nil {
		// A claim that was lost during the copy comes back first, or the pause would stay for good.
		if err := c.reclaim(ctx, obj); err != nil {
			return nil, err
		}
		// Written out, so the patch holds these two keys and the resourceVersion, whatever else the object has.
		patch := fmt.Appendf(nil, `{"metadata":{"annotations":{%q:null,%q:null},"resourceVersion":%q}}`,
			AnnotationHeld, AnnotationCapture, held.ResourceVersion)
		if err := c.Client.Patch(ctx, held, client.RawPatch(types.MergePatchType, patch)); err != nil {
			return nil, err
		}
	}
	return c.release(ctx, crunchyClusterGVK, completed, func(o *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(o.Object, false, "spec", "paused")
	})
}

// xidsAfterStop writes how many transaction ids the primary used after the capture.
// It is evidence only: a read that fails leaves the fact absent and does not stop the release.
func (c *crunchyReplica) xidsAfterStop(ctx context.Context, sets []appsv1.StatefulSet) {
	before, err := strconv.ParseUint(c.Facts[FactPrimaryXmax], 10, 64)
	if err != nil {
		return
	}
	primaries, _, err := c.roles(ctx, sets)
	if err != nil || len(primaries) != 1 {
		return
	}
	rows, err := c.sql(ctx, crunchyReplicaPod(primaries[0]), "postgres", crunchyReplicaSQLXmax)
	if err != nil || len(rows) != 1 {
		return
	}
	if now, err := strconv.ParseUint(rows[0], 10, 64); err == nil && now >= before {
		c.Facts[FactPrimaryXidsAfterStop] = strconv.FormatUint(now-before, 10)
	}
}
