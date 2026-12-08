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
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/metrics"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
	"github.com/ydixken/pgcopydb-operator/internal/progress"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/sentinel"
)

// pollInterval is 10s, not the old 30s: a pass is one psql query per view
// now, not the five catalog-opening pgcopydb commands that bought 30s.
const pollInterval = 10 * time.Second

// retryGateInterval caps the requeue of a held retry and is how long a failed probe stays:
// deleting it sooner would let its delete event start the next probe right away.
const retryGateInterval = 30 * time.Second

// zombieGrace is not pollInterval: a worker inside Kubernetes' default 30s
// termination grace is still alive several polls in and is no zombie.
const zombieGrace = 30 * time.Second

const (
	// workerLogTail bounds the log window scanned for the terminal pgcopydb
	// error: the cause sits at the end, but shutdown chatter can follow it.
	workerLogTail = 200
	// preflightLogTail bounds the preflight verdict carried into the condition
	// message. 60, not 20: the fix lines sit behind a re-printed audit list.
	preflightLogTail = 60
	// failedLogGrace is how long after a preflight or worker Job fails a log
	// read error is retried: the verdict or terminal cause is only in that log.
	failedLogGrace = 2 * time.Minute
	// followWorkerExitGrace bounds the time between pgcopydb reaching endpos
	// and the worker exiting its post-drain sequence work.
	followWorkerExitGrace = 15 * time.Minute
	// preflightOkLogTail is the whole preflight log, a number only because the
	// API wants one: a missed remediated: line loses a grant's audit event.
	preflightOkLogTail = 10000
	// verifyLogTail bounds the log window scanned for the verify Job's copy
	// counters. Generous: a content-path compare pushes the line far up.
	verifyLogTail = 10000
	// maxDetailLen caps extracted log lines in condition/event messages
	// (events are server-limited to about 1KiB).
	maxDetailLen = 700
	// remediatedNoteLen keeps the per-tier PreflightRemediated bundle under the
	// events API's 1KiB note limit; the full follow battery is ~620 bytes.
	remediatedNoteLen = 950
)

// The CloneCompleted=False reasons of a running attempt. Two of them double
// as latches: see copySeen and tablesEmptySeen.
const (
	reasonCloneRunning        = "CloneRunning"
	reasonCopyingData         = "CopyingData"
	reasonCloneMarkerSeen     = "CloneMarkerSeen"
	reasonTablesEmptyOnTarget = "TablesEmptyOnTarget"
	reasonFollowDone          = "FollowDone"
	reasonFollowWorkerStalled = "FollowWorkerNotExited"
	reasonFollowWorkerExited  = "FollowWorkerExited"
	reasonFollowWorkerRestart = "FollowWorkerRestarted"
	reasonFollowWorkerSuspend = "FollowWorkerSuspended"
)

// reasonCloneIncomplete fails a plain clone whose worker exited 0 while
// pgcopydb's own catalog still counts tables not done (see finishClone).
const reasonCloneIncomplete = "CloneIncomplete"

// reasonSnapshotLost: pgcopydb refused to resume a follow copy. Between attempts
// it latches the start-over (see snapshotLost); without dropIfExists it is terminal.
const reasonSnapshotLost = "SnapshotLost"

// reasonLayoutRefused: pgcopydb refused a work directory that records the other
// follow mode. spec.follow is immutable, so every attempt brings the same mode back.
const reasonLayoutRefused = "WorkDirLayoutRefused"

// LogReader fetches worker pod logs so terminal errors reach status; nil
// degrades to the Job's own condition message (envtest has no pods). The
// timestamped stream is used for follow completion and zombie detection.
type LogReader interface {
	JobLogs(ctx context.Context, namespace, jobName string, tailLines int64) ([]byte, error)
	JobLogsByUID(ctx context.Context, namespace string, uid types.UID, tailLines int64) ([]byte, error)
	JobLogStream(
		ctx context.Context,
		namespace, jobName string,
		jobUID, previousPodUID types.UID,
		since *metav1.Time,
	) (io.ReadCloser, types.UID, error)
}

// ProgressOps samples a running worker; nil disables sampling (envtest injects a fake).
// Best effort throughout: a nil sample keeps the previous value, except CommitsBlocked,
// which reads it as unknown, never "not blocked", and an error never fails the pass.
type ProgressOps interface {
	// Sample reads both databases and the clone stage in one exec. Safe with a
	// live worker, which is what makes the progress fields move during a copy.
	Sample(ctx context.Context, namespace, jobName string, allDatabases bool) (*progress.Sample, error)
	// GateScript renders the version-gated `list progress` the verify Job
	// carries: the allowlist lives here, so both callers share one gate.
	GateScript() string
}

// MigrationReconciler reconciles a Migration object. Everything is derived
// from observable state, never from reconciler memory: any replica can crash
// between any two steps and the next pass converges. Only follow migrations
// carry a finalizer, for replication-slot cleanup.
type MigrationReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder

	// APIReader reads past the informer cache; nil falls back to the client.
	APIReader client.Reader

	// RunnerImage is the default worker image; spec.runner.image overrides.
	RunnerImage string

	// Sentinel drives follow migrations; nil disables follow handling.
	Sentinel SentinelOps

	// Logs reads worker pod logs for failure surfacing; nil disables it.
	Logs LogReader

	// Progress samples clone progress and database sizes; nil disables it.
	Progress ProgressOps

	// Sampler runs Progress on its own timer; nil, or not yet started, makes
	// each pass sample for itself.
	Sampler *Sampler

	// PodExec runs SQL and pgbackrest in pods of the database clusters; nil disables those steps.
	PodExec platform.Execer

	// now is overridden only by controlled-clock tests.
	now func() time.Time

	// proxyEnv replaces the environment as the source of the proxy settings, in tests only.
	proxyEnv func() proxySettings

	// proxySource and proxyTarget replace the connectors, in tests only.
	proxySource func(m *v1beta1.Migration, d platform.Deps) (platform.Source, error)
	proxyTarget func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error)
}

// +kubebuilder:rbac:groups=pgcopydb-operator.io,resources=migrations,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=pgcopydb-operator.io,resources=migrations/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=pgcopydb-operator.io,resources=migrations/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims;configmaps,verbs=get;list;watch;create
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get

// Reconcile drives one Migration toward completion. A residual write conflict
// (the Owns(Job) watch triggers overlapping passes) requeues silently: the
// next pass reads the fresh object and converges.
func (r *MigrationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		//nolint:staticcheck // Requeue preserves the intentional silent rate-limited conflict retry.
		return ctrl.Result{Requeue: true}, nil
	}
	return res, err
}

func (r *MigrationReconciler) reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, retErr error) {
	reconcileStart := r.currentTime()
	// Only a pass that observes a running worker keeps its sampler: deletion,
	// suspend, a finished or missing Job and a terminal state all stop it.
	observing := false
	defer func() {
		if !observing {
			r.stopSampling(req.NamespacedName)
		}
	}()

	m := &v1beta1.Migration{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		if apierrors.IsNotFound(err) {
			// Clone-only Migrations skip reconcileDeletion (no finalizer), so
			// this is where their series must die, after the sampler that writes them.
			r.stopSampling(req.NamespacedName)
			metrics.Forget(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// A pass that ends the Migration also stops its snapshot holder.
	defer r.stopEndedHolders(ctx, m, &retErr)
	// base is the object as fetched; every status write patches against it.
	base := m.DeepCopy()
	// Dispatch before lifecycle handling so an unavailable engine cannot reach legacy effects.
	if engine, err := backendFor(m); err != nil || engine != v1beta1.MigrationEnginePGCopyDB {
		msg := unsupportedEngineMessage(m, err)
		r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionFalse, "UnsupportedEngine", msg)
		r.fail(m, "UnsupportedEngine", "Validate", msg)
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}
	if m.Spec.Clone.Mode == v1beta1.CloneModeProxy {
		return r.reconcileProxy(ctx, m, base)
	}
	if !m.DeletionTimestamp.IsZero() {
		r.stopSampling(req.NamespacedName)
		// Live migrations route through slot cleanup (finalizer); everything
		// else goes with the CR via garbage collection.
		return r.reconcileDeletion(ctx, m)
	}

	// Terminal states are absorbing: a finished migration is history, not a
	// process to restart. Still recorded, so a restarted operator's empty
	// registry regains these series on its startup pass.
	if meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete) ||
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed) {
		// The one exception: a rehearsal still running would keep scanning both databases.
		if st := m.Status.VerificationRehearsal; st != nil && st.Outcome == v1beta1.RehearsalRunning {
			if err := r.cancelRehearsal(ctx, m, "the Migration ended"); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, r.updateStatus(ctx, m, base)
		}
		metrics.Record(m)
		return ctrl.Result{}, nil
	}
	if statusIsEmpty(m.Status) {
		m.Status.Phase = v1beta1.PhasePending
		m.Status.ObservedGeneration = m.Generation
		if err := r.Status().Patch(ctx, m,
			client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
		metrics.Record(m)
		return ctrl.Result{RequeueAfter: time.Nanosecond}, nil
	}

	// Before the suspend: a Migration suspended after its copy must not keep the
	// snapshot. Recorded with the status write of whichever path this pass takes.
	r.releaseSnapshotHolder(ctx, m)
	if m.Spec.Suspend {
		return r.reconcileSuspended(ctx, m, base)
	}

	// Validation catches deterministic connection and option errors, even with an older CRD.
	// InvalidSpec is terminal: retrying the same spec cannot help.
	if _, err := buildJob(m, r.RunnerImage, 1); err != nil {
		r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionFalse, "InvalidSpec", err.Error())
		r.fail(m, "InvalidSpec", "Validate", err.Error())
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}
	if err := r.ensureFinalizer(ctx, m); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureOwned(ctx, m); err != nil {
		return ctrl.Result{}, err
	}
	r.recordWorkNode(ctx, m)

	if res, handled, err := r.preflightGate(ctx, m, base); handled || err != nil {
		return res, err
	}
	// Only past the gate: while the preflight runs the condition stays Unknown,
	// so a stuck gate never reads as a validated migration.
	r.setValidatedConditions(m)

	if m.Spec.DryRun {
		return r.completeDryRun(ctx, m, base)
	}
	if m.Status.JobName == "" {
		return r.nextAttempt(ctx, m, base)
	}

	job := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Status.JobName}, job)
	switch {
	case apierrors.IsNotFound(err):
		// The Job vanished (TTL, manual delete, or a suspend cycle).
		return r.nextAttempt(ctx, m, base)
	case err != nil:
		return ctrl.Result{}, err
	}

	if done, ok := jobFinished(job); done {
		if ok {
			// Exit 0 means every commit pgcopydb sent returned. No sampler runs on the
			// finish path, so nothing else would clear a True.
			if meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCommitsBlocked) != nil {
				r.setCondition(m, v1beta1.ConditionCommitsBlocked, metav1.ConditionFalse, reasonWorkerSucceeded,
					"the worker exited 0, so every commit it sent has returned")
			}
			// Before the split: both paths finish here, and the summary is
			// logged where a clone creates the foreign keys, which with
			// several WAL workers is after endpos, not at the base copy.
			r.observeForeignKeys(ctx, m, job.Name)
			if followEnabled(m) {
				// Worker exit 0 in follow mode means endpos reached and
				// sequences synced; Complete waits for slot cleanup.
				return r.finishFollow(ctx, m, base)
			}
			// Sets CloneCompleted, runs verification when requested, then
			// Complete; see verification.go.
			return r.finishClone(ctx, m, base)
		}
		return r.handleFailedJob(ctx, m, base, job)
	}

	observing = true
	return r.observeRunningJob(ctx, m, base, job, reconcileStart)
}

func (r *MigrationReconciler) setValidatedConditions(m *v1beta1.Migration) {
	r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionTrue, "SpecValid", "connection and clone options materialize cleanly and the preflight passed")
	if hasPartialTables(m) {
		r.setCondition(m, unloggedCondition, metav1.ConditionTrue, "ExplicitPolicy", unloggedPolicyMessage(m))
	}
}

func (r *MigrationReconciler) stopSampling(key types.NamespacedName) {
	if r.Sampler != nil {
		r.Sampler.Stop(key)
	}
}

// completeDryRun ends a dry run once its preflight passed; the terminal check
// absorbs every later pass. Attempts stays 0, so a follow Migration's
// deletion skips the cleanup Job: no slot or origin was ever created.
func (r *MigrationReconciler) completeDryRun(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	const msg = "dry run: preflight passed, no worker Job created"
	now := metav1.Now()
	m.Status.CompletedAt = &now
	m.Status.Phase = v1beta1.PhaseCompleted
	r.setCondition(m, v1beta1.ConditionComplete, metav1.ConditionTrue, "DryRunSucceeded", msg)
	r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "DryRunSucceeded", "Complete", "%s", msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

func statusIsEmpty(status v1beta1.MigrationStatus) bool {
	return apiequality.Semantic.DeepEqual(status, v1beta1.MigrationStatus{})
}

func (r *MigrationReconciler) currentTime() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *MigrationReconciler) activePollDelay(reconcileStart time.Time) time.Duration {
	delay := pollInterval - r.currentTime().Sub(reconcileStart)
	if delay <= 0 {
		return time.Nanosecond
	}
	return delay
}

// preflightGate runs the one-shot probe Job before any worker starts.
// Failure is absorbing: these are configuration errors on the databases, so
// retrying the migration cannot fix them. handled=true ends the pass here.
func (r *MigrationReconciler) preflightGate(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, bool, error) {
	if m.Status.Attempts != 0 {
		return ctrl.Result{}, false, nil
	}
	passed, failMsg, err := r.ensurePreflight(ctx, m)
	switch {
	case err != nil:
		return ctrl.Result{}, true, err
	case failMsg != "":
		r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionFalse, "PreflightFailed", failMsg)
		r.fail(m, "PreflightFailed", "Preflight", failMsg)
		return ctrl.Result{}, true, r.updateStatus(ctx, m, base)
	case !passed:
		msg := "preflight Job " + preflightJobName(m) + " is running"
		if detail := r.preflightWaitDetail(ctx, m.Namespace, preflightJobName(m)); detail != "" {
			msg = "preflight Job " + preflightJobName(m) + " cannot start: " + truncate(detail, maxDetailLen)
		}
		r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionUnknown, "PreflightRunning", msg)
		m.Status.Phase = v1beta1.PhaseValidating
		if err := r.updateStatus(ctx, m, base); err != nil {
			return ctrl.Result{}, true, err
		}
		return ctrl.Result{RequeueAfter: pollInterval}, true, nil
	}
	// At-least-once: a pass that loses its status write re-emits, and a
	// duplicate event beats a grant with no audit trail.
	if !meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionValidated) {
		r.emitPreflightOutcome(ctx, m)
	}
	return ctrl.Result{}, false, nil
}

// emitPreflightOutcome turns the finished preflight's log into events, one
// PreflightRemediated (or, in a dry run, PreflightWouldRemediate) bundle per
// tier and one PreflightWarning bundle: the recorder collapses same
// reason-and-action events into a counter.
func (r *MigrationReconciler) emitPreflightOutcome(ctx context.Context, m *v1beta1.Migration) {
	checks := 0
	var clone, follow, wouldClone, wouldFollow, warns []string
	tail := r.jobLogTail(ctx, m.Namespace, preflightJobName(m), preflightOkLogTail)
	for line := range strings.SplitSeq(tail, "\n") {
		switch {
		case strings.HasPrefix(line, "ok: "):
			checks++
		case strings.HasPrefix(line, remPrefixClone):
			clone = append(clone, strings.TrimPrefix(line, remPrefixClone))
		case strings.HasPrefix(line, remPrefixFollow):
			follow = append(follow, strings.TrimPrefix(line, remPrefixFollow))
		case strings.HasPrefix(line, wouldPrefixClone):
			wouldClone = append(wouldClone, strings.TrimPrefix(line, wouldPrefixClone))
		case strings.HasPrefix(line, wouldPrefixFollow):
			wouldFollow = append(wouldFollow, strings.TrimPrefix(line, wouldPrefixFollow))
		case strings.HasPrefix(line, warnPrefix):
			warns = append(warns, strings.TrimPrefix(line, warnPrefix))
		}
	}
	if len(warns) > 0 {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "PreflightWarning", "Preflight",
			"%s", truncate(strings.Join(warns, "\n"), maxDetailLen))
	}
	for _, b := range []struct {
		reason, action string
		stmts          []string
	}{
		{"PreflightRemediated", "RemediateClone", clone},
		{"PreflightRemediated", "RemediateFollow", follow},
		{"PreflightWouldRemediate", "RemediateClone", wouldClone},
		{"PreflightWouldRemediate", "RemediateFollow", wouldFollow},
	} {
		if len(b.stmts) > 0 {
			r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, b.reason, b.action,
				"%s", truncate(strings.Join(b.stmts, "\n"), remediatedNoteLen))
		}
	}
	grants := len(clone) + len(follow)
	would := len(wouldClone) + len(wouldFollow)
	msg := "all preflight checks passed"
	switch {
	case would > 0:
		msg = fmt.Sprintf("%d checks passed, %d grants would be applied", checks, would)
	case checks > 0 || grants > 0:
		msg = fmt.Sprintf("%d checks passed, %d grants applied", checks, grants)
	}
	r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "PreflightPassed", "Preflight", "%s", msg)
}

// jobNameLabel is the Job controller's own pod label, the selector both the
// log reader and the pod inspectors use.
const jobNameLabel = "job-name"

// preflightWaitDetail is podWaitDetail for the preflight Job's pods.
func (r *MigrationReconciler) preflightWaitDetail(ctx context.Context, namespace, jobName string) string {
	return r.podWaitDetail(ctx, namespace, client.MatchingLabels{jobNameLabel: jobName})
}

// podWaitDetail reports why the selected pods are not progressing, or ""
// while they start normally. A pod that cannot start would otherwise leave a
// bare phase or condition, with the cause buried in pod events (seen live).
func (r *MigrationReconciler) podWaitDetail(ctx context.Context, namespace string, selector client.MatchingLabels) string {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(namespace), selector); err != nil {
		return ""
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
				cond.Reason == corev1.PodReasonUnschedulable {
				return "pod unschedulable: " + cond.Message
			}
		}
		statuses := append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...),
			p.Status.ContainerStatuses...)
		for _, cs := range statuses {
			w := cs.State.Waiting
			if w == nil {
				continue
			}
			switch w.Reason {
			// The transient reasons every healthy start passes through.
			case "", "ContainerCreating", "PodInitializing":
			default:
				if w.Message != "" {
					return w.Reason + ": " + w.Message
				}
				return w.Reason
			}
		}
	}
	return ""
}

// observeRunningJob samples a live worker (progress, sizes, follow state) and
// schedules the next look.
//
// The invariant: no pass exec-s a pgcopydb command into a live worker pod.
// There is no read-only one. Every invocation commits its own command line
// into the worker's SQLite catalog, invalidating a read snapshot the worker
// holds open and failing its next write with `SQLITE_BUSY_SNAPSHOT`, which no
// retry can clear (see
// docs/research/upstream-issues.md#why-the-operator-execs-no-pgcopydb-command-into-a-live-worker).
// A live worker gets psql and nothing else. The one exec that remains is
// `sentinel set endpos`, which is how a cutover is asked for and has no other
// route.
func (r *MigrationReconciler) observeRunningJob(
	ctx context.Context,
	m, base *v1beta1.Migration,
	job *batchv1.Job,
	reconcileStart time.Time,
) (res ctrl.Result, err error) {
	observationStart := r.currentTime()
	timings := []any{"scope", "active_worker_observation"}
	outcome := "normal"
	defer func() {
		total := r.currentTime().Sub(observationStart)
		timings = append(timings, "outcome", outcome, "total", total)
		log := logf.FromContext(ctx).V(1)
		if total > pollInterval {
			// Over budget is the case worth seeing without debug logging.
			log = logf.FromContext(ctx)
		}
		log.Info("active worker observation", timings...)
	}()
	record := func(name string, started time.Time) {
		timings = append(timings, name, r.currentTime().Sub(started))
	}
	follow := followEnabled(m)

	// One incremental log scan per pass serves both the clone-done and zombie
	// checks. The cursor is patched with status, so failed reads retry unchanged.
	var logScan pgcopydb.WorkerLogScan
	started := r.currentTime()
	if follow && r.Logs != nil {
		scan, err := r.scanWorkerLogs(ctx, m, job)
		if err != nil {
			logf.FromContext(ctx).V(1).Info("worker log fetch failed", "job", job.Name, "error", err)
		} else {
			logScan = scan
			if scan.CloneDone && !meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) &&
				!tablesEmptySeen(m) {
				r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonCloneMarkerSeen,
					"pgcopydb logged clone completion; waiting for a confirming database sample")
			}
			if scan.ForeignKeys != nil {
				r.applyForeignKeysViolated(m, *scan.ForeignKeys)
			}
			if scan.UnvalidatedKeys != nil {
				r.applyForeignKeysUnvalidated(m, *scan.UnvalidatedKeys)
			}
		}
		record("follow_log_fetch", started)
	}

	// The clone-done marker is checked against a sample, which must have seen every
	// copy transaction the marker follows commit: one taken now, after the log fetch,
	// not the sampler's last.
	cloneDone := meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
	judge := follow && !cloneDone && (logScan.CloneDone || cloneMarkerSeen(m) || tablesEmptySeen(m))
	started = r.currentTime()
	got := r.progressSample(ctx, m, job.Name, judge)
	record("progress_sample", started)
	if got.err != nil {
		logf.FromContext(ctx).V(1).Info("database sample failed", "job", job.Name, "error", got.err)
	}
	r.applyCommitsBlocked(m, got)
	var counts *progress.RelationCounts
	if s := got.sample; s != nil {
		r.applyStage(m, s, got.copySeen)
		if s.Counts != nil {
			counts = skippedDataDone(m, s.Counts)
			applyCounts(m, counts, got.at)
		}
	}

	if judge && got.sample != nil {
		cloneDone = r.confirmBaseCopy(m, counts)
	}
	if follow {
		// May advance the phase to Streaming/CutoverPending/CuttingOver and
		// trigger the cutover itself; see follow.go.
		started = r.currentTime()
		followDone := false
		if cursor := m.Status.WorkerLogCursor; cursor != nil &&
			cursor.JobUID == string(job.UID) && cursor.FollowDoneAt != nil {
			followDone = true
		}
		r.reconcileFollowRunning(ctx, m, job.Name, cloneDone, followDone)
		r.reconcileCutoverStalled(m, job, followDone)
		record("follow_control", started)
		// After the follow step, which may have started the cutover this pass.
		r.reconcileStreamingSteps(ctx, m, record)
	}
	// A pass working from a stale cache can rewrite the conditions after this worker started.
	r.endHold(m, reasonGatePassed, fmt.Sprintf("Attempt %d runs as Job %s", m.Status.Attempts, job.Name))
	if err := r.checkSnapshotHolder(ctx, m); err != nil {
		logf.FromContext(ctx).V(1).Info("snapshot holder check failed", "error", err)
	}
	started = r.currentTime()
	if err := r.updateStatus(ctx, m, base); err != nil {
		record("status_patch", started)
		outcome = "status_patch_error"
		return ctrl.Result{}, err
	}
	record("status_patch", started)
	started = r.currentTime()
	if res, handled, err := r.reapZombieWorker(ctx, m, job, m.Status.WorkerLogCursor); handled || err != nil {
		record("zombie_reap", started)
		switch {
		case err != nil:
			outcome = "zombie_reap_error"
		default:
			outcome = "zombie_reap_handled"
		}
		return res, err
	}
	record("zombie_reap", started)
	if err := r.deleteStrayProbes(ctx, m); err != nil {
		outcome = "stray_probe_error"
		return ctrl.Result{}, err
	}
	// The pass keeps pollInterval for status; the sampler times the size gauges.
	delay := r.activePollDelay(reconcileStart)
	timings = append(timings, "next_delay", delay)
	return ctrl.Result{RequeueAfter: delay}, nil
}

// copySeen reports whether the clone-stage probe has caught this attempt's
// copy moving data. The latch lives in the condition reason, so it survives
// an operator restart; startAttempt resets it per attempt.
func copySeen(m *v1beta1.Migration) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == reasonCopyingData
}

// tablesEmptySeen reports whether a refused clone-done marker still stands.
// Like copySeen, the latch lives in the condition reason.
func tablesEmptySeen(m *v1beta1.Migration) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == reasonTablesEmptyOnTarget
}

func cloneMarkerSeen(m *v1beta1.Migration) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == reasonCloneMarkerSeen
}

// snapshotLost reports whether handleFailedJob latched a start-over. Like
// copySeen, the latch lives in the condition reason.
func snapshotLost(m *v1beta1.Migration) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionCloneCompleted)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == reasonSnapshotLost
}

// confirmBaseCopy decides whether the worker's clone-done marker turns
// CloneCompleted true. The marker is pgcopydb's own bookkeeping and has called
// a table done that no rows ever reached
// (docs/research/measurements.md#the-clone-done-marker-reported-a-table-no-rows-had-reached),
// so this pass's own sample has the last word. The sample tests presence, not
// a row count: the source runs ahead of the copy's snapshot until the stream
// catches up, so a count can hold this gate shut for good. The refusal latches
// in the reason while a fresh sample is unavailable; only a sample that owes
// nothing clears it, and a pass without a sample neither causes nor lifts one.
func (r *MigrationReconciler) confirmBaseCopy(m *v1beta1.Migration, counts *progress.RelationCounts) bool {
	switch {
	case counts != nil && counts.TablesDone < counts.TablesTotal:
		msg := fmt.Sprintf("pgcopydb logged the base copy finished, but %d of %d in-scope tables hold rows on the source and none on the target",
			counts.TablesTotal-counts.TablesDone, counts.TablesTotal)
		if counts.EmptyOnTarget != "" {
			msg += ": " + truncate(counts.EmptyOnTarget, maxDetailLen)
		}
		msg += "; the copy is not reported complete until a sample finds a row in each of them"
		if !tablesEmptySeen(m) {
			r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reasonTablesEmptyOnTarget, "Clone", "%s", msg)
		}
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonTablesEmptyOnTarget, msg)
		return false
	case counts == nil && tablesEmptySeen(m):
		return false
	}
	r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionTrue, "BaseCopyDone",
		"base copy finished (worker logged clone completion), replaying changes")
	return true
}

// skippedDataDone counts a table whose data the clone skips (excludeTableData, SchemaOnly)
// as done, because it stays empty on the target by design. Only an exact entry exempts
// a table, and a list that does not split into the owed count comes back unchanged.
func skippedDataDone(m *v1beta1.Migration, c *progress.RelationCounts) *progress.RelationCounts {
	f := pgcopydb.CloneFilters(&m.Spec)
	owed := strings.Split(c.EmptyOnTarget, ", ")
	if f == nil || c.EmptyOnTarget == "" || int64(len(owed)) != c.TablesTotal-c.TablesDone {
		return c
	}
	skipped, _ := scopeEntries(f.ExcludeTableData, true)
	owed = slices.DeleteFunc(owed, func(name string) bool {
		schema, table, _ := strings.Cut(name, ".")
		return strings.Count(name, ".") == 1 && slices.ContainsFunc(skipped, func(e []any) bool {
			return e[0] == schema && e[1] == table
		})
	})
	out := *c
	out.TablesDone = c.TablesTotal - int64(len(owed))
	out.EmptyOnTarget = strings.Join(owed, ", ")
	return &out
}

// progressSample returns the sampler's latest sample, or one taken now when now is
// set or no sampler runs. It uses psql and nothing else, per the invariant on
// observeRunningJob, and is best effort: an error never fails the pass.
func (r *MigrationReconciler) progressSample(ctx context.Context, m *v1beta1.Migration, jobName string, now bool) sampled {
	if r.Progress == nil {
		return sampled{}
	}
	key := client.ObjectKeyFromObject(m)
	hint := hintFor(m)
	if r.Sampler != nil {
		got, ok := r.Sampler.Observe(key, jobName, m.Spec.Clone.AllDatabases, hint)
		switch {
		case ok && now:
			// The run owns the size gauges and orders this sample against its own.
			return r.Sampler.SampleNow(ctx, key, jobName, m.Spec.Clone.AllDatabases)
		case ok:
			return got
		}
	}
	// The pass can sample twice within one interval, so its samples never confirm a SyncRep wait.
	at := r.currentTime()
	s, err := r.Progress.Sample(ctx, m.Namespace, jobName, m.Spec.Clone.AllDatabases)
	got := sampled{sample: s, err: err, at: at, copySeen: s != nil && s.CopyStarted}
	recordSizes(m.Namespace, m.Name, s, hint.copyStarted || got.copySeen)
	metrics.RecordSyncRepWaits(m.Namespace, m.Name, syncRepWait(s))
	return got
}

// hintFor reads the copy's progress off status, the memory that survives a restart.
func hintFor(m *v1beta1.Migration) samplerHint {
	across := meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) || tablesEmptySeen(m)
	switch m.Status.Phase {
	case v1beta1.PhaseFinalizing, v1beta1.PhaseStreaming, v1beta1.PhaseCutoverPending, v1beta1.PhaseCuttingOver:
		across = true
	}
	return samplerHint{copyStarted: across || copySeen(m), dataAcross: across}
}

// applyStage reports the tail (index builds, a vacuum on the largest table) apart
// from the copy, which tells a slow tail from a stall. Finalizing needs the copy seen
// first, or a sample catching every worker between statements reports the tail mid-copy.
func (r *MigrationReconciler) applyStage(m *v1beta1.Migration, s *progress.Sample, started bool) {
	// A refused marker outranks the probe: its latch is the only
	// memory of the marker once that scrolls out of the log tail.
	if started && meta.IsStatusConditionFalse(m.Status.Conditions, v1beta1.ConditionCloneCompleted) && !tablesEmptySeen(m) {
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonCopyingData,
			"base copy started, pgcopydb's copy workers reached the target")
	}
	switch {
	case s.Copying:
		m.Status.Phase = v1beta1.PhaseCloning
	case s.Finalizing && copySeen(m):
		m.Status.Phase = v1beta1.PhaseFinalizing
	}
}

// applyCounts writes the newest estimate, stamped with when it was sampled, over whatever
// is there: keeping an earlier reading froze the tiles at the clone's first sample.
// pgcopydb's own catalog overwrites the field (see recordCloneProgress).
func applyCounts(m *v1beta1.Migration, c *progress.RelationCounts, at time.Time) {
	if m.Status.Progress == nil {
		m.Status.Progress = &v1beta1.CloneProgress{}
	}
	p := m.Status.Progress
	p.TablesTotal, p.TablesDone = c.TablesTotal, c.TablesDone
	p.IndexesTotal, p.IndexesDone = c.IndexesTotal, c.IndexesDone
	p.BytesTotal = resource.NewQuantity(c.BytesTotal, resource.BinarySI)
	p.BytesDone = resource.NewQuantity(c.BytesDone, resource.BinarySI)
	p.ObservedAt = &metav1.Time{Time: at}
}

func (r *MigrationReconciler) scanWorkerLogs(ctx context.Context, m *v1beta1.Migration, job *batchv1.Job) (pgcopydb.WorkerLogScan, error) {
	var scan pgcopydb.WorkerLogScan
	var previousPodUID types.UID
	var since *metav1.Time
	previous := m.Status.WorkerLogCursor
	if previous != nil && previous.JobUID == string(job.UID) {
		previousPodUID = types.UID(previous.PodUID)
		since = previous.LastTimestamp
	}

	stream, podUID, err := r.Logs.JobLogStream(ctx, m.Namespace, job.Name, job.UID, previousPodUID, since)
	if err != nil {
		return scan, err
	}
	if stream == nil {
		return scan, errors.New("log reader returned a nil worker log stream")
	}
	scan, scanErr := pgcopydb.ScanWorkerLogs(stream)
	closeErr := stream.Close()
	if err := errors.Join(scanErr, closeErr); err != nil {
		return pgcopydb.WorkerLogScan{}, err
	}

	cursor := &v1beta1.WorkerLogCursor{JobUID: string(job.UID), PodUID: string(podUID)}
	if previous != nil && previous.JobUID == string(job.UID) && previous.PodUID == string(podUID) {
		cursor.LastTimestamp = previous.LastTimestamp
		cursor.SupervisorDeathAt = previous.SupervisorDeathAt
		cursor.FollowDoneAt = previous.FollowDoneAt
	}
	if scan.LastTimestamp != nil && (cursor.LastTimestamp == nil || scan.LastTimestamp.After(cursor.LastTimestamp.Time)) {
		cursor.LastTimestamp = &metav1.Time{Time: *scan.LastTimestamp}
	}
	if cursor.SupervisorDeathAt == nil && scan.SupervisorDeathAt != nil {
		cursor.SupervisorDeathAt = &metav1.Time{Time: *scan.SupervisorDeathAt}
	}
	if previous != nil && previous.JobUID == string(job.UID) &&
		previous.PodUID != string(podUID) {
		r.clearCutoverStalled(m, reasonFollowWorkerRestart,
			"the follow worker pod changed; waiting for its endpos marker")
	}
	doneAt := scan.FollowDoneAt
	if m.Spec.Follow != nil && m.Spec.Follow.WalWorkers > 1 {
		doneAt = scan.AllWorkersDoneAt
	}
	if cursor.FollowDoneAt == nil && doneAt != nil {
		cursor.FollowDoneAt = &metav1.Time{Time: *doneAt}
	}
	m.Status.WorkerLogCursor = cursor
	return scan, nil
}

func (r *MigrationReconciler) reconcileCutoverStalled(m *v1beta1.Migration, job *batchv1.Job, followDone bool) {
	cursor := m.Status.WorkerLogCursor
	if !followDone || cursor == nil || cursor.JobUID != string(job.UID) || cursor.FollowDoneAt == nil {
		r.clearCutoverStalled(m, reasonFollowWorkerRestart,
			"the follow worker restarted before the endpos marker")
		return
	}
	if r.currentTime().Before(cursor.FollowDoneAt.Add(followWorkerExitGrace)) {
		return
	}
	message := "pgcopydb reached endpos, but the follow worker has not exited after 15 minutes; inspect the worker logs and database activity"
	if !meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled) {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, v1beta1.ConditionCutoverStalled, "ObserveFollow", "%s", message)
	}
	r.setCondition(m, v1beta1.ConditionCutoverStalled, metav1.ConditionTrue, reasonFollowWorkerStalled, message)
}

func (r *MigrationReconciler) clearCutoverStalled(m *v1beta1.Migration, reason, message string) {
	if meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverStalled) {
		r.setCondition(m, v1beta1.ConditionCutoverStalled, metav1.ConditionFalse, reason, message)
	}
}

// reapZombieWorker deletes a worker pod pgcopydb 0.18 leaves alive: the
// supervisor dies, but the streaming receive child survives and keeps pid 1
// waiting, so the Job never fails and the retry path never engages. The
// supervisor timestamp is persisted with the log cursor. handled=true ends the pass.
func (r *MigrationReconciler) reapZombieWorker(ctx context.Context, m *v1beta1.Migration, job *batchv1.Job, cursor *v1beta1.WorkerLogCursor) (ctrl.Result, bool, error) {
	if !followEnabled(m) || cursor == nil || cursor.JobUID != string(job.UID) || cursor.SupervisorDeathAt == nil {
		return ctrl.Result{}, false, nil
	}
	if r.currentTime().Sub(cursor.SupervisorDeathAt.Time) < zombieGrace {
		// Still inside the grace: let an ordinary shutdown use all of its
		// termination window to fail the Job before the survivor is a zombie.
		return ctrl.Result{RequeueAfter: pollInterval}, true, nil
	}
	if err := r.deleteJobPods(ctx, m.Namespace, job.Name); err != nil {
		return ctrl.Result{}, true, err
	}
	r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "WorkerZombie", "Reap",
		"pgcopydb supervisor died but a child process kept the pod alive (upstream defect); worker pod removed so the normal retry path resumes the migration")
	return ctrl.Result{RequeueAfter: pollInterval}, true, nil
}

// deleteJobPods foreground-deletes the Job's live pods. With backoffLimit 0
// the Job controller then marks the Job failed and handleFailedJob runs its
// normal retry flow.
func (r *MigrationReconciler) deleteJobPods(ctx context.Context, namespace, jobName string) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(namespace),
		client.MatchingLabels{jobNameLabel: jobName}); err != nil {
		return err
	}
	policy := metav1.DeletePropagationForeground
	for i := range pods.Items {
		p := &pods.Items[i]
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, p, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// reconcileSuspended deletes the active worker (keeping the PVC, so a later
// resume continues from the catalogs) and any retry gate probe, and parks the Migration.
func (r *MigrationReconciler) reconcileSuspended(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	if err := r.cancelRehearsal(ctx, m, "spec.suspend stopped the worker"); err != nil {
		return ctrl.Result{}, err
	}
	if m.Status.JobName != "" {
		job := &batchv1.Job{}
		err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: m.Status.JobName}, job)
		if err == nil {
			// An attempt that suspend stops did not fail, so it does not spend the
			// retry budget. It counts once: the same patch clears jobName.
			stopped, _ := jobFinished(job)
			// Foreground: pods are gone before the Job object is, so the
			// pgcopydb process is stopped (SIGTERM, clean shutdown) first.
			policy := metav1.DeletePropagationForeground
			if err := r.Delete(ctx, job, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Suspended", "Suspend", "worker Job deleted, work volume kept")
			if !stopped {
				m.Status.ExemptAttempts++
				r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Suspended", "Suspend",
					"attempt %d was stopped by spec.suspend and does not count against backoffLimit", m.Status.Attempts)
			}
			if followEnabled(m) {
				r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "SlotRetained", "Suspend",
					"the replication slot stays open while suspended and retains WAL on the source")
			}
			if heldSnapshot(m) != "" {
				r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "SnapshotRetained", "Suspend",
					"snapshot holder Job %s keeps the copy snapshot open while suspended, so the copy can resume;"+
						" VACUUM on the source cannot remove rows the snapshot can still see", m.Status.SnapshotHolder.JobName)
			}
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		m.Status.JobName = ""
	}
	// A gate-stage suspend must stop the preflight too: it may be applying
	// superuser remediation, and Suspended promises no further database
	// writes. The gate recreates the Job on resume.
	if m.Status.Attempts == 0 {
		pf := &batchv1.Job{}
		err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: preflightJobName(m)}, pf)
		if err == nil {
			policy := metav1.DeletePropagationBackground
			if err := r.Delete(ctx, pf, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Suspended", "Suspend", "preflight Job deleted; the gate re-runs on resume")
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
	// Suspended promises no further database writes, and the handover writes
	// catalog rows. A finished Job stays: it is the audit trail, and deleting
	// it would make resume run a completed handover again.
	if reownRequested(m) {
		rj := &batchv1.Job{}
		err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: reownJobName(m)}, rj)
		if err == nil {
			if done, _ := jobFinished(rj); !done {
				policy := metav1.DeletePropagationForeground
				if err := r.Delete(ctx, rj, &client.DeleteOptions{PropagationPolicy: &policy}); err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
				r.setCondition(m, v1beta1.ConditionOwnershipApplied, metav1.ConditionUnknown, "OwnershipSuspended",
					"ownership handover stopped by suspend; it re-runs on resume and picks up what is left")
				r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Suspended", "Suspend", "ownership handover Job deleted; it re-runs on resume")
			}
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
	// The probe's test commit writes too. retryGate stays, so a resume gates again and a
	// pending verdict stays pending.
	next := m.Status.Attempts + 1
	if err := r.deleteGateJob(ctx, m, next); err != nil {
		return ctrl.Result{}, err
	}
	r.clearCutoverStalled(m, reasonFollowWorkerSuspend, "the Migration is suspended; the worker is stopped")
	r.endHold(m, reasonHoldSuspended, fmt.Sprintf("Attempt %d waits for a resume: spec.suspend stopped the retry gate", next))
	m.Status.Phase = v1beta1.PhaseSuspended
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

// nextAttempt is where a pass lands with no worker Job to observe. It starts
// the next attempt unless only the finish path remains: restarting pgcopydb
// there would put a second writer on the target beside a handover still
// altering ownership.
//
// One window survives: a follow worker collected between its exit 0 and the
// first finish pass has no handover Job yet, so it restarts, finds endpos
// reached, and exits 0 again. Closing the window would break the mid-stream
// restart a vanished follow worker usually needs.
func (r *MigrationReconciler) nextAttempt(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// Every path to the next attempt, startAttempt included, runs through here.
	if err := r.cancelRehearsal(ctx, m, "the worker Job is gone"); err != nil {
		return ctrl.Result{}, err
	}
	exists, err := r.reownJobExists(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case !followEnabled(m) && (exists || meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted)):
		log.Info("worker Job gone after the copy finished, resuming the finish path", "job", m.Status.JobName)
		return r.finishClone(ctx, m, base)
	case exists:
		log.Info("worker Job gone after the handover started, resuming the finish path", "job", m.Status.JobName)
		return r.finishFollow(ctx, m, base)
	}
	if m.Status.JobName != "" {
		log.Info("worker Job missing, starting next attempt", "job", m.Status.JobName)
	}
	return r.startAttempt(ctx, m, base)
}

// startAttempt creates the next worker Job. Every attempt after the first waits for the
// retry gate (see retry_gate.go), and only a settled budget lets the worker start.
func (r *MigrationReconciler) startAttempt(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	attempt := m.Status.Attempts + 1
	if attempt > 1 {
		// A pass that crashed between creating this worker and recording it left a live worker
		// the gate would count as leftover sessions; the cache may not show it yet.
		job := &batchv1.Job{}
		err := r.uncached().Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: jobName(m, attempt)}, job)
		switch {
		case err == nil:
			return r.recordAttempt(ctx, m, base, job, false)
		case !apierrors.IsNotFound(err):
			return ctrl.Result{}, err
		}
	}
	// A spent budget fails here after a vanished Job, a resume, a retry pending across an
	// upgrade, or a failed attempt whose verdict is recorded; an undecided one waits for it.
	if (!onFailurePath(m) || m.Status.RetryGate.Exemption != "") && budgetSpent(m) {
		r.failBudget(m)
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}
	// A resume under holdSnapshot needs the holder that still holds the copy snapshot.
	if failed, err := r.resumeUnderHolder(ctx, m, attempt); err != nil || failed {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}
	if r.startOverHeld(m, attempt) {
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}
	if needsNewHolder(m, attempt) {
		// The previous worker may still stream from the slot the new holder drops.
		if attempt > 1 {
			pod, err := r.previousWorkerPod(ctx, m, attempt)
			if err != nil {
				return ctrl.Result{}, err
			}
			if pod != nil {
				r.setHold(m, reasonWorkerPodRemains, fmt.Sprintf(
					"Pod %s of attempt %d is %s on node %s; the snapshot holder of attempt %d waits until it has ended",
					pod.Name, attempt-1, podState(pod), podNode(pod), attempt))
				return ctrl.Result{RequeueAfter: retryGateInterval}, r.updateStatus(ctx, m, base)
			}
		}
		res, ready, err := r.ensureSnapshotHolder(ctx, m, base, attempt)
		if err != nil || !ready {
			return res, err
		}
	}
	if attempt > 1 {
		res, passed, err := r.retryGate(ctx, m, base, attempt)
		if err != nil || !passed {
			return res, err
		}
		if failed, err := r.settleBudget(ctx, m, base); err != nil || failed {
			return ctrl.Result{}, err
		}
	}
	// Without the held snapshot, the worker would copy under --restart and drop
	// the slot the holder created.
	if holdSnapshot(m) && !holderReleased(m) && heldSnapshot(m) == "" &&
		!meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) {
		return ctrl.Result{}, fmt.Errorf("attempt %d has no held copy snapshot to start under", attempt)
	}

	job, err := buildJob(m, r.RunnerImage, attempt)
	if err != nil {
		// buildJob was already exercised during validation; an error here is
		// transient environment trouble, let the reconcile retry.
		return ctrl.Result{}, err
	}
	if err := controllerutil.SetControllerReference(m, job, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	createErr := r.Create(ctx, job)
	if createErr != nil && !apierrors.IsAlreadyExists(createErr) {
		return ctrl.Result{}, createErr
	}
	// AlreadyExists means an overlapping pass created this Job and announced
	// the attempt; a second event would just be noise.
	return r.recordAttempt(ctx, m, base, job, createErr == nil)
}

// recordAttempt records job as the running attempt and ends the retry hold.
func (r *MigrationReconciler) recordAttempt(ctx context.Context, m, base *v1beta1.Migration, job *batchv1.Job, announce bool) (ctrl.Result, error) {
	attempt := m.Status.Attempts + 1
	note := fmt.Sprintf("attempt %d as Job %s", attempt, job.Name)
	if held := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionRetryHeld); held != nil && held.Status == metav1.ConditionTrue {
		note += fmt.Sprintf("; the retry gate held it for %s",
			max(r.currentTime().Sub(held.LastTransitionTime.Time), 0).Round(time.Second))
	}
	if rg := m.Status.RetryGate; rg != nil && rg.Exemption == v1beta1.RetryGateExempt {
		note += fmt.Sprintf("; attempt %d did not count against backoffLimit: its sessions waited for synchronous replication", rg.FailedAttempt)
	}
	if m.Status.StartedAt == nil {
		now := metav1.Now()
		m.Status.StartedAt = &now
	}
	m.Status.Attempts = attempt
	m.Status.JobName = job.Name
	m.Status.WorkerLogCursor = nil
	m.Status.Phase = attemptPhase(m)
	r.clearCutoverStalled(m, reasonFollowWorkerRestart, "a new worker attempt started")
	// A finished base copy does not un-happen when the worker is restarted;
	// only a copy still owed gets the fresh attempt's reason, which is also
	// what clears the Finalizing latch (see copySeen).
	if !meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted) {
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonCloneRunning,
			fmt.Sprintf("attempt %d running as Job %s", attempt, job.Name))
	}
	if attempt > 1 {
		m.Status.RetryGate = nil
		r.setCondition(m, v1beta1.ConditionRetryHeld, metav1.ConditionFalse, reasonGatePassed,
			fmt.Sprintf("Attempt %d runs as Job %s", attempt, job.Name))
	} else {
		// The first attempt passes no gate, but may have waited for its snapshot holder.
		r.endHold(m, reasonGatePassed, fmt.Sprintf("Attempt %d runs as Job %s", attempt, job.Name))
	}
	if announce {
		r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "AttemptStarted", "StartAttempt", "%s", note)
	}
	if err := r.updateStatus(ctx, m, base); err != nil {
		return ctrl.Result{}, err
	}
	if attempt > 1 {
		if err := r.deleteGateJob(ctx, m, attempt); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

// attemptPhase is where the next attempt picks up, read off the conditions
// rather than assumed: a resumed migration that has already cut over is not
// back at the base copy.
func attemptPhase(m *v1beta1.Migration) v1beta1.MigrationPhase {
	rep := m.Status.Replication
	switch {
	case rep != nil && sentinel.EndposSet(rep.Endpos),
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCutoverComplete):
		return v1beta1.PhaseCuttingOver
	case meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionStreaming):
		return v1beta1.PhaseStreaming
	}
	return v1beta1.PhaseCloning
}

// handleFailedJob either hands the next attempt to the retry gate or fails the Migration for
// good. The Job's condition only says that the pod failed, so the pgcopydb
// ERROR behind it is appended from the pod log when readable.
func (r *MigrationReconciler) handleFailedJob(ctx context.Context, m, base *v1beta1.Migration, job *batchv1.Job) (ctrl.Result, error) {
	if err := r.cancelRehearsal(ctx, m, fmt.Sprintf("worker attempt %d failed", m.Status.Attempts)); err != nil {
		return ctrl.Result{}, err
	}
	r.clearCutoverStalled(m, reasonFollowWorkerExited, "the follow worker exited; the retry or verification path will decide the outcome")
	reason := failureReason(job)
	tail, err := r.readJobLog(ctx, m.Namespace, job.Name, workerLogTail)
	switch {
	case err == nil || r.Logs == nil:
	case r.currentTime().Before(jobFailedAt(job).Add(failedLogGrace)):
		// Classifying without the log would spend a retry on a terminal cause.
		return ctrl.Result{}, fmt.Errorf("reading the log of worker Job %s: %w", job.Name, err)
	default:
		reason += "; the pod log was not readable (" + truncate(err.Error(), maxDetailLen) + ")"
	}
	if detail := truncate(pgcopydb.LastErrorLine([]byte(tail)), maxDetailLen); detail != "" {
		reason += "; last error: " + detail
	}
	// An attempt that tolerated post-data and then died leaves those
	// constraints on the target, and the next attempt does not repeat
	// post-data. Absence in 200 lines proves nothing, so no False here.
	if fk, ok := pgcopydb.ViolatedForeignKeys([]byte(tail)); ok {
		r.applyForeignKeysViolated(m, fk)
	}
	if fk, ok := pgcopydb.UnvalidatedForeignKeys([]byte(tail)); ok {
		r.applyForeignKeysUnvalidated(m, fk)
	}

	// Each cause below fails every retry alike, so the budget only delays the verdict:
	// a right revoked mid-run or a source SELECT the preflight cannot probe, a full
	// work volume a retry may bury (see DiskFullLine), or a missing target column.
	var remedy string
	terminal, what, line := "PermissionDenied", "a permission error", pgcopydb.PermissionDeniedLine([]byte(tail))
	if line == "" {
		terminal, what, line = "DiskFull", "a full work volume", pgcopydb.DiskFullLine([]byte(tail))
	}
	if line == "" {
		terminal, what, line = "SchemaDrift", "a missing target column", pgcopydb.SchemaDriftLine([]byte(tail))
		remedy = "; DDL is not replicated: create a new Migration, which copies the schema from the source again," +
			" and run no DDL during the migration window"
	}
	// The work directory records the follow mode it was started in, and spec.follow
	// is immutable, so the mode the next attempt brings is the one just refused.
	// It is checked before the lost snapshot so the startOver rule below cannot
	// reach it: a start-over keeps the volume, and so the recorded mode.
	if line == "" {
		terminal, what, line = reasonLayoutRefused, "a follow mode the work directory refuses",
			pgcopydb.LayoutRefusedLine([]byte(tail))
		remedy = "; the work directory was started in the other follow mode and spec.follow is immutable:" +
			" create a new Migration, which starts on a new work volume, or one whose spec.follow.mode matches the directory"
	}
	// A lost snapshot fails every resume alike, but a start-over can fix it once
	// dropIfExists lets the restore replace what the earlier attempts left.
	if line == "" {
		terminal, what, line = reasonSnapshotLost, "a lost copy snapshot", pgcopydb.SnapshotLostLine([]byte(tail))
		remedy = "; starting over needs spec.clone.dropIfExists because the target holds the earlier attempts' objects:" +
			" create a new Migration with spec.clone.dropIfExists: true, or one against an empty target"
	}
	// Under holdSnapshot, a worker that cannot import the held snapshot means the
	// holder ended: no later attempt can resume under it either.
	if line == "" && heldSnapshot(m) != "" {
		if line = pgcopydb.HeldSnapshotLostLine([]byte(tail)); line != "" {
			terminal, what = reasonSnapshotLost, "a lost copy snapshot"
			r.markHolderLost(m, "the worker could not import the held snapshot")
		}
	}
	// Last in the chain: a lost snapshot is a cause a start-over does fix, so
	// it wins when both lines sit in one tail. This one claims the verdict
	// only once nothing recoverable matched.
	if line == "" {
		terminal, what, line = reasonForeignKeyNotCreated, "a foreign key the target's own rows refuse",
			pgcopydb.ForeignKeyNotCreatedLine([]byte(tail))
		remedy = "; the report names the constraint: fix the rows on the target and create it by hand," +
			" fix them on the source so the next migration copies clean data," +
			" or migrate to PostgreSQL 18 or later, where the server accepts NOT VALID on a partitioned table." +
			" Starting over copies the same rows again"
	}
	startOver := line != "" && terminal == reasonSnapshotLost && m.Spec.Clone.DropIfExists
	if line != "" && !startOver {
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, "CloneFailed", reason)
		r.fail(m, terminal, "Fail", fmt.Sprintf(
			"attempt %d failed on %s retries cannot fix: %s%s",
			m.Status.Attempts, what, truncate(line, maxDetailLen), remedy))
		return ctrl.Result{}, r.updateStatus(ctx, m, base)
	}

	// The budget waits for the gate's verdict: an attempt cut by a standby outage does not count.
	if startOver {
		// buildJob reads the latch; startAttempt replaces it once the next Job exists.
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, reasonSnapshotLost,
			fmt.Sprintf("attempt %d failed (%s); the next attempt starts over", m.Status.Attempts, reason))
		how := "it drops the slot and runs --restart --drop-if-exists"
		if holdSnapshot(m) {
			how = "a new snapshot holder drops the slot, and the worker copies every table again with --drop-if-exists"
		}
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reasonSnapshotLost, "Retry",
			"attempt %d failed (%s); a retry waits for the retry gate and starts over: %s",
			m.Status.Attempts, reason, how)
	} else {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "AttemptFailed", "Retry",
			"attempt %d failed (%s); a retry with --resume waits for the retry gate", m.Status.Attempts, reason)
	}
	failedAt := jobFailedAt(job)
	if failedAt.IsZero() {
		failedAt = r.currentTime()
	}
	m.Status.RetryGate = &v1beta1.RetryGateStatus{
		FailedAttempt: m.Status.Attempts,
		FailedAt:      metav1.NewTime(failedAt),
		Failure:       truncate(reason, maxDetailLen),
		CloneDoneSeen: pgcopydb.CloneDone([]byte(tail)),
	}
	r.setHold(m, reasonGateProbing, fmt.Sprintf("Attempt %d waits for the retry gate to probe the target", m.Status.Attempts+1))
	// Clear jobName; the gate decides when attempt N+1 starts.
	m.Status.JobName = ""
	if err := r.updateStatus(ctx, m, base); err != nil {
		return ctrl.Result{}, err
	}
	//nolint:staticcheck // Requeue preserves the intentional rate-limited resume retry after the status patch.
	return ctrl.Result{Requeue: true}, nil
}

// ensureOwned creates the PVC and the filters ConfigMap when missing. Both are
// immutable in practice (spec source/target and filters cannot change to
// different storage needs mid-run), so create-if-absent is enough.
func (r *MigrationReconciler) ensureOwned(ctx context.Context, m *v1beta1.Migration) error {
	pvc := buildWorkPVC(m)
	if err := controllerutil.SetControllerReference(m, pvc, r.Scheme); err != nil {
		return err
	}
	if err := r.createStrictlyOwned(ctx, m, pvc); err != nil {
		return err
	}
	if cm := buildFiltersConfigMap(m); cm != nil {
		if err := controllerutil.SetControllerReference(m, cm, r.Scheme); err != nil {
			return err
		}
		if err := r.createStrictlyOwned(ctx, m, cm); err != nil {
			return err
		}
	}
	return nil
}

// createStrictlyOwned creates obj, and on AlreadyExists verifies the existing
// object is controlled by THIS Migration. Adopting a leftover from a deleted
// Migration would have it garbage collected under the running Job.
func (r *MigrationReconciler) createStrictlyOwned(ctx context.Context, m *v1beta1.Migration, obj client.Object) error {
	err := r.Create(ctx, obj)
	if err == nil || !apierrors.IsAlreadyExists(err) {
		return err
	}
	existing := obj.DeepCopyObject().(client.Object)
	if err := r.Get(ctx, client.ObjectKeyFromObject(obj), existing); err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, m) {
		return fmt.Errorf("%s %q exists but belongs to another owner (stale object awaiting garbage collection?)",
			existing.GetObjectKind().GroupVersionKind().Kind, obj.GetName())
	}
	return nil
}

// fail marks the Migration terminally failed and ends a retry hold; the probe TTL collects a
// probe left behind. The event note is capped by the server's ~1KiB limit; the condition
// keeps the full message.
func (r *MigrationReconciler) fail(m *v1beta1.Migration, reason, action, msg string) {
	m.Status.Phase = v1beta1.PhaseFailed
	r.setCondition(m, v1beta1.ConditionFailed, metav1.ConditionTrue, reason, msg)
	r.endHold(m, reasonHoldMigrationFailed,
		fmt.Sprintf("Attempt %d does not start: the Migration failed with %s", m.Status.Attempts+1, reason))
	r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reason, action, "%s", truncate(msg, maxDetailLen))
}

// ensureJob fetches the named child Job, creating it from build when absent.
// A nil job and a nil error mean the Job has just been created and has
// nothing to observe yet. created is false when an overlapping pass won the
// create race, so callers gating an announce event on it stay silent.
func (r *MigrationReconciler) ensureJob(ctx context.Context, m *v1beta1.Migration, name string, build func() (*batchv1.Job, error)) (*batchv1.Job, bool, error) {
	job := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: name}, job)
	if err == nil {
		return job, false, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, err
	}
	job, err = build()
	if err != nil {
		return nil, false, err
	}
	if err := controllerutil.SetControllerReference(m, job, r.Scheme); err != nil {
		return nil, false, err
	}
	if err := r.Create(ctx, job); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return nil, true, nil
}

// recordWorkNode stores, for runnerAffinity, the node of the newest scheduled pod that mounts
// the work PVC: a retry gate probe is newer than the worker but runs on an emptyDir.
// Best effort: the preference only saves a volume detach, so a failure must not stop a pass.
func (r *MigrationReconciler) recordWorkNode(ctx context.Context, m *v1beta1.Migration) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(m.Namespace),
		client.MatchingLabels{labelManagedBy: managerName, labelMigration: m.Name}); err != nil {
		logf.FromContext(ctx).V(1).Info("work node lookup failed", "error", err)
		return
	}
	claim := workPVCName(m)
	onClaim := func(v corev1.Volume) bool {
		return v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim
	}
	var newest *corev1.Pod
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != "" && slices.ContainsFunc(p.Spec.Volumes, onClaim) &&
			(newest == nil || newest.CreationTimestamp.Before(&p.CreationTimestamp)) {
			newest = p
		}
	}
	if newest == nil || m.Annotations[annotationWorkNode] == newest.Spec.NodeName {
		return
	}
	base := m.DeepCopy()
	metav1.SetMetaDataAnnotation(&m.ObjectMeta, annotationWorkNode, newest.Spec.NodeName)
	if err := r.Patch(ctx, m, client.MergeFrom(base)); err != nil {
		logf.FromContext(ctx).V(1).Info("work node annotation failed", "error", err)
	}
}

// jobFinished reports (finished, succeeded) from the Job's conditions.
func jobFinished(job *batchv1.Job) (bool, bool) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return true, true
		case batchv1.JobFailed:
			return true, false
		}
	}
	return false, false
}

// jobLogTail returns the trimmed tail of the Job's newest pod's logs, or ""
// when logs are unreadable (no reader wired, pod already gone, RBAC): callers
// degrade to the information they already have.
func (r *MigrationReconciler) jobLogTail(ctx context.Context, namespace, jobName string, lines int64) string {
	tail, err := r.readJobLog(ctx, namespace, jobName, lines)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("pod log fetch failed", "job", jobName, "error", err)
	}
	return tail
}

// readJobLog is jobLogTail keeping the read error, for a caller that must
// tell an unreadable log from an empty one.
func (r *MigrationReconciler) readJobLog(ctx context.Context, namespace, jobName string, lines int64) (string, error) {
	if r.Logs == nil {
		return "", errors.New("no pod log reader is configured")
	}
	raw, err := r.Logs.JobLogs(ctx, namespace, jobName, lines)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

// reconcileStreamingSteps runs the Jobs that work beside the follow worker: the
// verification rehearsal and the foreign key step. Best effort like the sample:
// a failed step must not stop the worker's observation.
func (r *MigrationReconciler) reconcileStreamingSteps(ctx context.Context, m *v1beta1.Migration, record func(string, time.Time)) {
	started := r.currentTime()
	if err := r.reconcileRehearsal(ctx, m); err != nil {
		logf.FromContext(ctx).Info("verification rehearsal step failed, retrying next pass", "error", err)
	}
	record("rehearsal", started)
	started = r.currentTime()
	if err := r.reconcileForeignKeyStep(ctx, m); err != nil {
		logf.FromContext(ctx).Info("foreign key step failed, retrying next pass", "error", err)
	}
	record("foreign_key_step", started)
}

// truncate caps s for contexts with server-side size limits (event notes).
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func failureReason(job *batchv1.Job) string {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			if c.Message != "" {
				return c.Message
			}
			return c.Reason
		}
	}
	return "worker Job failed"
}

func (r *MigrationReconciler) setCondition(m *v1beta1.Migration, t string, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{
		Type:               t,
		Status:             s,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: m.Generation,
	})
}

// updateStatus writes m's status as a merge patch against base. Unlike
// Update, the patch carries no resourceVersion, so a pass working from a copy
// another pass has moved on from still lands instead of conflicting.
func (r *MigrationReconciler) updateStatus(ctx context.Context, m, base *v1beta1.Migration) error {
	m.Status.ObservedGeneration = m.Generation
	metrics.Record(m)
	return r.Status().Patch(ctx, m, client.MergeFrom(base))
}

// migrationEvents drops the controller's own status writes from the Migration
// watch: the lag figure differs every pass, so each patch would wake the next
// pass at once and the loop would sustain itself (one to two passes per
// second through a cutover drain). Generation bumps still arrive.
var migrationEvents predicate.Predicate = predicate.GenerationChangedPredicate{}

// SetupWithManager wires the watches. The predicate is on the Migration watch
// alone; the owned Jobs must deliver every event.
func (r *MigrationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1beta1.Migration{}, builder.WithPredicates(migrationEvents)).
		Owns(&batchv1.Job{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Owns(&corev1.ConfigMap{}).
		Named("migration").
		Complete(r)
}
