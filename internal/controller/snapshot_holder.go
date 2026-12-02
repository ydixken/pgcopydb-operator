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
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
)

// The RetryHeld reasons of spec.follow.holdSnapshot and spec.clone.startOver.
const (
	reasonSnapshotHolderStarting = "SnapshotHolderStarting"
	reasonSnapshotHolderFailed   = "SnapshotHolderFailed"
	reasonStartOverApproval      = "StartOverApprovalRequired"
)

const (
	// holderPollInterval paces the passes that wait for a holder to export its snapshot.
	holderPollInterval = 5 * time.Second
	// holderLogTail bounds the holder log read. The snapshot identifier is the
	// holder's last stdout line, after the setup's cleanup lines.
	holderLogTail int64 = 200
)

// snapshotHolderCaps bound what the holder takes from spec.runner.resources. It
// keeps one replication connection open and sleeps, and the worker must fit on
// the same node beside it.
var snapshotHolderCaps = corev1.ResourceList{
	corev1.ResourceCPU:    resource.MustParse("100m"),
	corev1.ResourceMemory: resource.MustParse("256Mi"),
}

func snapshotHolderJobName(m *v1beta1.Migration, attempt int32) string {
	return fmt.Sprintf("%s-snapshot-%d", m.Name, attempt)
}

// holdSnapshot reports spec.follow.holdSnapshot on a live migration.
func holdSnapshot(m *v1beta1.Migration) bool {
	return followEnabled(m) && m.Spec.Follow.HoldSnapshot
}

// holderReleased reports that the base copy is done and no holder is needed.
func holderReleased(m *v1beta1.Migration) bool {
	h := m.Status.SnapshotHolder
	return h != nil && h.Released
}

// heldSnapshot is the snapshot the next worker reads under, or "" when no holder
// holds one: before the holder exported it, after it was lost, and after the
// base copy released it.
func heldSnapshot(m *v1beta1.Migration) string {
	h := m.Status.SnapshotHolder
	if !holdSnapshot(m) || h == nil || h.Lost || h.Released {
		return ""
	}
	return h.Snapshot
}

// validateHoldSnapshot repeats the admission rules of holdSnapshot for CRDs
// that lack them. pgcopydb snapshot takes no --filters and no --publication,
// so the publication it creates covers every table, and only one slot.
func validateHoldSnapshot(m *v1beta1.Migration) error {
	f := m.Spec.Follow
	if f == nil || !f.HoldSnapshot {
		return nil
	}
	switch {
	case !f.Enabled:
		return fmt.Errorf("follow.holdSnapshot requires follow.enabled")
	case f.Publication != "":
		return fmt.Errorf("follow.holdSnapshot cannot be combined with follow.publication: the snapshot holder creates its own")
	case f.WalWorkers > 1:
		return fmt.Errorf("follow.holdSnapshot requires walWorkers unset or 1: the snapshot holder creates one slot")
	case len(f.UnloggedTables) > 0 || len(f.InsertOnlyTables) > 0:
		return fmt.Errorf("follow.holdSnapshot cannot be combined with unloggedTables or insertOnlyTables")
	}
	if c := m.Spec.Clone.Filters; c != nil &&
		len(c.IncludeOnlyTables)+len(c.ExcludeTables)+len(c.IncludeOnlySchemas)+len(c.ExcludeSchemas) > 0 {
		return fmt.Errorf("follow.holdSnapshot cannot be combined with table or schema filters: the snapshot holder creates the publication without them")
	}
	return nil
}

// holderDollarTag is named, not bare $$: kubelet's Command/Args expansion
// reduces "$$" to "$", which corrupts an anonymous DO $$ block.
const holderDollarTag = "$snapshot_holder$"

// snapshotHolderSetup clears what an earlier copy or an earlier holder of this
// Migration left, as --restart does for a worker: the slot, the origin and the
// work directory. Only then may pgcopydb snapshot create the slot and the
// publication again. Generated and CRD-validated slot names contain only [a-z0-9_].
func snapshotHolderSetup(m *v1beta1.Migration) string {
	slot := effectiveSlotName(m)
	return `mkdir -p ` + pgcopydb.WorkDir + `
pgcopydb ` + strings.Join(cleanupArgs(m), " ") + ` || echo "snapshot holder: stream cleanup failed, checking the slot" >&2
psql "$PGCOPYDB_SOURCE_PGURI" -Xq -v ON_ERROR_STOP=1 <<'SNAPSHOT_HOLDER'
DO ` + holderDollarTag + `
BEGIN
  IF EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = '` + slot + `') THEN
    RAISE EXCEPTION 'snapshot holder refused: source slot "` + slot + `" still exists after stream cleanup';
  END IF;
  DROP PUBLICATION IF EXISTS "` + slot + `";
END;
` + holderDollarTag + `;
SNAPSHOT_HOLDER
rm -rf ` + pgcopydb.WorkDir + `
`
}

// buildSnapshotHolderJob builds the holder whose snapshot attempt and every
// resume after it copy under. backoffLimit 0: a replacement pod cannot hold the
// same snapshot, so a holder that ends is lost and the operator decides.
func buildSnapshotHolderJob(m *v1beta1.Migration, runnerImage string, attempt int32) (*batchv1.Job, error) {
	// syncCommit as the worker: pgcopydb compares the target URI it registered in
	// the work-directory catalog, and the worker's URI carries the option.
	job, err := jobSkeleton(m, runnerImage, snapshotHolderJobName(m, attempt),
		pgcopydb.SnapshotArgs(&m.Spec, m.Namespace, m.Name), snapshotHolderSetup(m), 0, true)
	if err != nil {
		return nil, err
	}
	// The operator deletes the holder. A TTL could collect a failed one before
	// the operator read why it failed.
	job.Spec.TTLSecondsAfterFinished = nil
	c := &job.Spec.Template.Spec.Containers[0]
	c.Resources = capResources(c.Resources, snapshotHolderCaps)
	if performanceMode(m) {
		c.Env = append(c.Env, corev1.EnvVar{Name: "PGCOPYDB_FOLLOW_MODE", Value: v1beta1.FollowModePerformance})
	}
	return job, nil
}

// requireNode returns a copy of a with the node name ANDed into every required
// term, or a new single term. The worker and the holder mount the same
// ReadWriteOnce volume, so the worker must run on the holder's node.
func requireNode(a *corev1.Affinity, node string) *corev1.Affinity {
	out := a.DeepCopy()
	if out == nil {
		out = &corev1.Affinity{}
	}
	if out.NodeAffinity == nil {
		out.NodeAffinity = &corev1.NodeAffinity{}
	}
	if out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{}
	}
	sel := out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if len(sel.NodeSelectorTerms) == 0 {
		sel.NodeSelectorTerms = []corev1.NodeSelectorTerm{{}}
	}
	// metadata.name, not the hostname label: the two differ on some providers.
	req := corev1.NodeSelectorRequirement{
		Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{node},
	}
	for i := range sel.NodeSelectorTerms {
		sel.NodeSelectorTerms[i].MatchFields = append(sel.NodeSelectorTerms[i].MatchFields, req)
	}
	return out
}

// needsNewHolder reports that attempt copies from the start, under a holder of its own:
// the first attempt, and a start-over after a lost snapshot. A start-over needs
// dropIfExists, as buildJob does, because the target holds the earlier objects.
func needsNewHolder(m *v1beta1.Migration, attempt int32) bool {
	return holdSnapshot(m) && !holderReleased(m) &&
		(attempt == 1 || (snapshotLost(m) && m.Spec.Clone.DropIfExists))
}

// migrationEnded reports a Migration that is Complete or Failed.
func migrationEnded(m *v1beta1.Migration) bool {
	return meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete) ||
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed)
}

// ensureSnapshotHolder brings up the holder that attempt copies under. ready
// means status.snapshotHolder names its running pod, node and snapshot. While it
// is not ready, the pass holds the attempt and writes the hold.
func (r *MigrationReconciler) ensureSnapshotHolder(ctx context.Context, m, base *v1beta1.Migration, attempt int32) (ctrl.Result, bool, error) {
	name := snapshotHolderJobName(m, attempt)
	waiting := ctrl.Result{RequeueAfter: holderPollInterval}
	if h := m.Status.SnapshotHolder; h == nil || h.JobName != name {
		// An earlier holder ends first: no copy uses its snapshot any more, and its
		// pod mounts the work directory that the new holder empties.
		gone, err := r.stopSnapshotHolders(ctx, m, name)
		if err != nil {
			return ctrl.Result{}, false, err
		}
		if !gone {
			r.setHold(m, reasonSnapshotHolderStarting,
				fmt.Sprintf("Attempt %d waits for the earlier snapshot holder to end", attempt))
			return waiting, false, r.updateStatus(ctx, m, base)
		}
		m.Status.SnapshotHolder = &v1beta1.SnapshotHolderStatus{JobName: name, Attempt: attempt}
	}
	h := m.Status.SnapshotHolder
	starting := fmt.Sprintf("Attempt %d waits for snapshot holder Job %s to export the copy snapshot", attempt, name)

	job := &batchv1.Job{}
	err := r.uncached().Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: name}, job)
	switch {
	case apierrors.IsNotFound(err):
		job, err = buildSnapshotHolderJob(m, r.RunnerImage, attempt)
		if err != nil {
			return ctrl.Result{}, false, err
		}
		if err := controllerutil.SetControllerReference(m, job, r.Scheme); err != nil {
			return ctrl.Result{}, false, err
		}
		if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, false, err
		}
		h.PodName, h.NodeName, h.Snapshot = "", "", ""
		r.setHold(m, reasonSnapshotHolderStarting, starting)
		return waiting, false, r.updateStatus(ctx, m, base)
	case err != nil:
		return ctrl.Result{}, false, err
	case !job.DeletionTimestamp.IsZero():
		r.setHold(m, reasonSnapshotHolderStarting, fmt.Sprintf("Attempt %d waits for the failed snapshot holder Job %s to be removed", attempt, name))
		return waiting, false, r.updateStatus(ctx, m, base)
	}

	if done, _ := jobFinished(job); done {
		// It ended before a worker started, so no copy depends on it: a new
		// holder replaces it once the pause below has passed.
		msg := fmt.Sprintf("Snapshot holder Job %s ended before attempt %d started: %s", name, attempt, failureReason(job))
		if line := pgcopydb.LastErrorLine([]byte(r.jobLogTail(ctx, m.Namespace, name, holderLogTail))); line != "" {
			msg += "; last error: " + truncate(line, maxDetailLen)
		}
		r.setHold(m, reasonSnapshotHolderFailed, msg+"; a new holder starts after "+retryGateInterval.String())
		h.PodName, h.NodeName, h.Snapshot = "", "", ""
		if !r.currentTime().Before(jobFinishedAt(job).Add(retryGateInterval)) {
			policy := metav1.DeletePropagationBackground
			if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, false, err
			}
		}
		return ctrl.Result{RequeueAfter: retryGateInterval}, false, r.updateStatus(ctx, m, base)
	}

	pod, err := r.holderPod(ctx, job)
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if pod == nil || pod.Status.Phase != corev1.PodRunning {
		msg := starting
		if detail := r.podWaitDetail(ctx, m.Namespace, client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)}); detail != "" {
			msg += "; its pod cannot start: " + truncate(detail, maxDetailLen)
		}
		r.setHold(m, reasonSnapshotHolderStarting, msg)
		return waiting, false, r.updateStatus(ctx, m, base)
	}
	if h.Snapshot != "" && h.PodName != pod.Name {
		// Only the pod that exported a snapshot holds it.
		h.PodName, h.NodeName, h.Snapshot = "", "", ""
	}
	tail, err := r.readJobLog(ctx, m.Namespace, name, holderLogTail)
	id := pgcopydb.SnapshotID([]byte(tail))
	if err != nil || id == "" {
		r.setHold(m, reasonSnapshotHolderStarting, starting)
		return waiting, false, r.updateStatus(ctx, m, base)
	}
	if h.Snapshot != id {
		r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "SnapshotHeld", "StartAttempt",
			"snapshot holder Job %s holds snapshot %s on node %s; attempt %d and every resume after it copy under it",
			name, id, pod.Spec.NodeName, attempt)
	}
	h.PodName, h.NodeName, h.Snapshot = pod.Name, pod.Spec.NodeName, id
	return ctrl.Result{}, true, nil
}

// holderPod returns the running pod of a holder Job, else any pod of it that has
// not ended, else nil. It reads past the cache, like every holder decision.
func (r *MigrationReconciler) holderPod(ctx context.Context, job *batchv1.Job) (*corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := r.uncached().List(ctx, pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)}); err != nil {
		return nil, err
	}
	var waiting *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		if !p.DeletionTimestamp.IsZero() || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if p.Status.Phase == corev1.PodRunning {
			return p, nil
		}
		waiting = p
	}
	return waiting, nil
}

// snapshotHolderLost returns why the recorded holder no longer holds its
// snapshot, or "". It reads past the cache: a stale read must neither miss a
// lost holder nor report a live one lost.
func (r *MigrationReconciler) snapshotHolderLost(ctx context.Context, m *v1beta1.Migration) (string, error) {
	h := m.Status.SnapshotHolder
	if h == nil || h.PodName == "" {
		return "no snapshot holder pod is recorded", nil
	}
	pod := &corev1.Pod{}
	err := r.uncached().Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: h.PodName}, pod)
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Sprintf("snapshot holder pod %s is gone", h.PodName), nil
	case err != nil:
		return "", err
	case !pod.DeletionTimestamp.IsZero():
		return fmt.Sprintf("snapshot holder pod %s is terminating", h.PodName), nil
	case pod.Status.Phase != corev1.PodRunning:
		return fmt.Sprintf("snapshot holder pod %s is %s", h.PodName, strings.ToLower(string(pod.Status.Phase))), nil
	}
	return "", nil
}

// markHolderLost records a holder that ended before the base copy was done. The
// running worker keeps the snapshot it imported, but no later attempt can.
func (r *MigrationReconciler) markHolderLost(m *v1beta1.Migration, why string) {
	h := m.Status.SnapshotHolder
	if h == nil || h.Lost || h.Released {
		return
	}
	h.Lost = true
	r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "SnapshotHolderLost", "Observe",
		"%s before the base copy was done; a suspend or a failed worker now starts the copy over", why)
}

// checkSnapshotHolder records a lost holder while a worker copies under it.
// Best effort: a failed read must not stop the worker's observation.
func (r *MigrationReconciler) checkSnapshotHolder(ctx context.Context, m *v1beta1.Migration) error {
	if heldSnapshot(m) == "" || meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) {
		return nil
	}
	why, err := r.snapshotHolderLost(ctx, m)
	if err != nil || why == "" {
		return err
	}
	r.markHolderLost(m, why)
	return nil
}

// latchSnapshotLost decides the next attempt after a lost copy snapshot, as
// handleFailedJob does for pgcopydb's refusal to resume: a start-over with
// dropIfExists, else a terminal failure. failed reports the failure.
func (r *MigrationReconciler) latchSnapshotLost(m *v1beta1.Migration, why string) (failed bool) {
	next := m.Status.Attempts + 1
	if !m.Spec.Clone.DropIfExists {
		msg := fmt.Sprintf("attempt %d cannot resume the copy: %s; starting over needs spec.clone.dropIfExists because the target holds the earlier attempts' objects:"+
			" create a new Migration with spec.clone.dropIfExists: true, or one against an empty target", next, why)
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, "CloneFailed", msg)
		r.fail(m, reasonSnapshotLost, "Fail", msg)
		return true
	}
	r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonSnapshotLost,
		fmt.Sprintf("the copy snapshot is lost (%s); attempt %d starts over", why, next))
	r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reasonSnapshotLost, "Retry",
		"the copy snapshot is lost (%s); attempt %d starts over: it drops the slot and copies every table again", why, next)
	return false
}

// resumeUnderHolder checks, before a resumed attempt, that the holder still holds
// the copy snapshot, and latches a start-over when it does not. failed reports a
// terminal failure.
func (r *MigrationReconciler) resumeUnderHolder(ctx context.Context, m *v1beta1.Migration, attempt int32) (failed bool, err error) {
	if !holdSnapshot(m) || attempt == 1 || holderReleased(m) ||
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) {
		return false, nil
	}
	if snapshotLost(m) {
		// dropIfExists is mutable: without it, the start-over latched earlier cannot run.
		if m.Spec.Clone.DropIfExists {
			return false, nil
		}
		return r.latchSnapshotLost(m, "the copy snapshot is lost and spec.clone.dropIfExists is now false"), nil
	}
	h := m.Status.SnapshotHolder
	why := ""
	switch {
	case h == nil || h.Snapshot == "":
		why = "no snapshot holder holds the copy snapshot"
	case h.Lost:
		why = fmt.Sprintf("snapshot holder pod %s ended before the base copy was done", h.PodName)
	default:
		if why, err = r.snapshotHolderLost(ctx, m); err != nil {
			return false, err
		}
		if why != "" {
			r.markHolderLost(m, why)
		}
	}
	if why == "" {
		return false, nil
	}
	// pgcopydb logged the copy as done: a resume without the snapshot follows, as
	// after a released holder, and pgcopydb refuses it if a table is still owed.
	if cloneMarkerSeen(m) || tablesEmptySeen(m) || (m.Status.RetryGate != nil && m.Status.RetryGate.CloneDoneSeen) {
		if h == nil {
			h = &v1beta1.SnapshotHolderStatus{}
			m.Status.SnapshotHolder = h
		}
		h.Released = true
		return false, nil
	}
	return r.latchSnapshotLost(m, why), nil
}

// startOverHeld holds a start-over under spec.clone.startOver Manual until
// spec.clone.startOverApprovedAttempt names attempt.
func (r *MigrationReconciler) startOverHeld(m *v1beta1.Migration, attempt int32) bool {
	c := m.Spec.Clone
	if !snapshotLost(m) || c.StartOver != v1beta1.StartOverManual || c.StartOverApprovedAttempt == attempt {
		return false
	}
	r.setHold(m, reasonStartOverApproval, fmt.Sprintf(
		"The copy snapshot is lost, so attempt %d can only start the copy over: it drops the replication slot and copies every table again."+
			" Set spec.clone.startOverApprovedAttempt to %d to approve it, or delete the Migration to abort.", attempt, attempt))
	return true
}

// releaseSnapshotHolder stops the holder once the base copy is done: from then on
// no attempt reads under the snapshot, and VACUUM on the source can remove the
// rows it kept. The record stays, so later attempts resume as without holdSnapshot.
// A failed delete leaves released false, so the next pass tries again.
func (r *MigrationReconciler) releaseSnapshotHolder(ctx context.Context, m *v1beta1.Migration) {
	h := m.Status.SnapshotHolder
	if !holdSnapshot(m) || h == nil || h.Released ||
		!meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) {
		return
	}
	if _, err := r.stopSnapshotHolders(ctx, m, ""); err != nil {
		logf.FromContext(ctx).Info("snapshot holder release failed, retrying next pass", "error", err)
		return
	}
	h.Released = true
	r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "SnapshotReleased", "Observe",
		"the base copy is done; snapshot holder Job %s stopped, so VACUUM on the source can remove the rows the snapshot kept", h.JobName)
}

// stopEndedHolders stops the holders of a Migration that this pass ended: no later
// pass is due, and a running holder keeps VACUUM on the source from removing rows.
// A failed stop becomes the pass's error, so the pass is retried.
func (r *MigrationReconciler) stopEndedHolders(ctx context.Context, m *v1beta1.Migration, retErr *error) {
	if *retErr != nil || m.Status.SnapshotHolder == nil || !migrationEnded(m) {
		return
	}
	if _, err := r.stopSnapshotHolders(ctx, m, ""); err != nil {
		*retErr = err
	}
}

// stopSnapshotHolders deletes every holder Job of m except keep. gone reports
// that none other is left, so their pods no longer mount the work volume.
func (r *MigrationReconciler) stopSnapshotHolders(ctx context.Context, m *v1beta1.Migration, keep string) (gone bool, err error) {
	jobs := &batchv1.JobList{}
	if err := r.uncached().List(ctx, jobs, client.InNamespace(m.Namespace),
		client.MatchingLabels{labelMigration: m.Name}); err != nil {
		return false, err
	}
	gone = true
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if !strings.HasPrefix(j.Name, m.Name+"-snapshot-") || j.Name == keep {
			continue
		}
		gone = false
		if !j.DeletionTimestamp.IsZero() {
			continue
		}
		// Foreground: the Job object goes after its pod, so gone means the pod ended.
		policy := metav1.DeletePropagationForeground
		if err := r.Delete(ctx, j, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return gone, nil
}
