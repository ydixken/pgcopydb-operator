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
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/metrics"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
)

// proxyReleaseFinalizer keeps a managed sender or receiver until it gave back what it took from the cluster.
const proxyReleaseFinalizer = "pgcopydb-operator.io/proxy-release"

// proxyRoleEmpty is the label value of the pod that empties the volumes of one target instance.
const proxyRoleEmpty = "empty"

// The values of status.proxy.step for the platforms crunchy-pgo and percona-pg.
const (
	proxyStepValidate          = "validate"
	proxyStepApproveDowntime   = "approve-downtime"
	proxyStepStopSource        = "stop-source"
	proxyStepCopy              = "copy"
	proxyStepReleaseSource     = "release-source"
	proxyStepApproveStopTarget = "approve-stop-target"
	proxyStepStopTarget        = "stop-target"
	proxyStepFreezeTarget      = "freeze-target"
	proxyStepApproveDataLoss   = "approve-data-loss"
	proxyStepEmptyTarget       = "empty-target"
	proxyStepRemoveHelpers     = "remove-helpers"
	proxyStepPatroniState      = "patroni-state"
	proxyStepStartTarget       = "start-target"
	proxyStepWaitHealthy       = "wait-healthy"
	proxyStepUpgradeStanza     = "upgrade-stanza"
	proxyStepResetStatus       = "reset-status"
	proxyStepWaitStatus        = "wait-status"
	proxyStepFullBackup        = "full-backup"
	proxyStepReleaseTarget     = "release-target"
	proxyStepCompleted         = "completed"
)

// The conditions of the two platforms. All are normal-true.
const (
	conditionApproved      = "Approved"
	conditionSourceStopped = "SourceStopped"
	conditionTargetStopped = "TargetStopped"
	conditionTargetEmptied = "TargetEmptied"
	conditionTargetStarted = "TargetStarted"
	conditionPostCopyDone  = "PostCopyDone"
)

const (
	reasonClusterNotFound         = "ClusterNotFound"
	reasonPlatformNotInstalled    = "PlatformNotInstalled"
	reasonClusterNotInitialized   = "ClusterNotInitialized"
	reasonSessionAlreadyCompleted = "SessionAlreadyCompleted"
	reasonSessionBusy             = "SessionBusy"
	reasonClusterReplaced         = "ClusterReplaced"
	reasonIdentifierUnknown       = "IdentifierUnknown"
	reasonEmptying                = "Emptying"
	reasonRemovingHelpers         = "RemovingHelpers"

	proxyGateDowntime    = "downtime"
	proxyGateReplicaLoss = "replicaLoss"
	proxyGateStopTarget  = "stopTarget"
	proxyGateDataLoss    = "dataLoss"

	actionApprove = "Approve"
)

// managedProxy reports platform crunchy-pgo or percona-pg.
func managedProxy(p *v1beta1.ProxySpec) bool {
	return p.Platform == v1beta1.ProxyPlatformCrunchyPGO || p.Platform == v1beta1.ProxyPlatformPerconaPG
}

// validateProxyPlatform checks what the platform of a sender or receiver requires and forbids.
func validateProxyPlatform(p *v1beta1.ProxySpec) (reason, msg string) {
	managed := managedProxy(p)
	switch {
	case p.Platform == v1beta1.ProxyPlatformCrunchyPGO && p.Role != v1beta1.ProxyRoleSender,
		p.Platform == v1beta1.ProxyPlatformPerconaPG && p.Role != v1beta1.ProxyRoleReceiver:
		return reasonPlatformUnsupported, fmt.Sprintf(
			"proxy.platform %q does not run for role %s: crunchy-pgo runs for a sender, percona-pg for a receiver", p.Platform, p.Role)
	case !managed && p.Platform != v1beta1.ProxyPlatformManual:
		return reasonPlatformUnsupported, fmt.Sprintf("proxy.platform %q is not supported", p.Platform)
	case managed && (p.ClusterRef == nil || p.Manual != nil):
		return reasonInvalidSpec, "platforms crunchy-pgo and percona-pg require clusterRef and forbid manual"
	case p.Platform == v1beta1.ProxyPlatformPerconaPG && !p.PostCopy.RecreateStanza:
		return reasonInvalidSpec, "platform percona-pg requires postCopy.recreateStanza: " +
			"the archive of the target fails without a sign until the stanza is upgraded"
	case p.SourceInstance != "" && p.Platform != v1beta1.ProxyPlatformCrunchyPGO:
		return reasonInvalidSpec, "sourceInstance requires role sender and platform crunchy-pgo"
	case p.SourceInstance != "" && p.SourceInstance != v1beta1.ProxySourcePrimary && p.SourceInstance != v1beta1.ProxySourceReplica:
		return reasonInvalidSpec, fmt.Sprintf("proxy.sourceInstance %q is neither primary nor replica", p.SourceInstance)
	case p.Link == nil || (!managed && p.Manual == nil):
		return reasonInvalidSpec, "proxy.link and proxy.manual are required"
	}
	return "", ""
}

func proxyEmptyName(m *v1beta1.Migration, instance string) string {
	return m.Name + "-proxy-empty-" + instance
}

// proxyBackupName names the full backup. It has no owner reference, so it stays when the Migration goes.
func proxyBackupName(m *v1beta1.Migration) string { return m.Name + "-proxy-full" }

// proxyTerminal ends the Migration. Only a step without a side effect, a
// failed helper Job and a replaced cluster object return one.
type proxyTerminal struct{ reason, msg string }

func (t *proxyTerminal) Error() string { return t.msg }

// proxyRun is one pass of a managed sender or receiver.
type proxyRun struct {
	r       *MigrationReconciler
	m, base *v1beta1.Migration
	image   string
	source  platform.Source // sender
	target  platform.Target // receiver
	info    platform.Info   // of the Describe of this pass
	// park makes a wait end the pass without a requeue: the spec change that gives an approval wakes the run.
	park bool
}

// platformStep is one row of a step table. A step that returns nil, nil is done.
type platformStep struct {
	name      string
	phase     v1beta1.MigrationPhase
	condition string // reports a wait of this step
	// doneReason and doneMessage make the condition true when the step is done.
	// Empty leaves it: a later step of the same condition does that.
	doneReason, doneMessage string
	// refusalEnds marks a step without a side effect, where a Refusal ends the Migration.
	refusalEnds bool
	run         func(*proxyRun, context.Context) (*platform.Wait, error)
}

var proxySenderSteps = []platformStep{
	{
		name: proxyStepValidate, phase: v1beta1.PhaseValidating, condition: v1beta1.ConditionValidated,
		doneReason: "SpecValid", doneMessage: "the proxy settings and the cluster object are valid", refusalEnds: true,
		run: (*proxyRun).validate,
	},
	{
		name: proxyStepApproveDowntime, phase: v1beta1.PhaseValidating, condition: conditionApproved,
		doneReason: conditionApproved, doneMessage: "every approval is given", refusalEnds: true,
		run: (*proxyRun).approveDowntime,
	},
	{
		name: proxyStepStopSource, phase: v1beta1.PhaseValidating, condition: conditionSourceStopped,
		doneReason: "Stopped", doneMessage: "the instance to copy is stopped and its volumes are free",
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.source.Stop(ctx) },
	},
	{
		name: proxyStepCopy, phase: v1beta1.PhaseCloning, condition: v1beta1.ConditionCloneCompleted,
		doneReason: "CloneSucceeded", doneMessage: "the send Job succeeded",
		run: (*proxyRun).copySource,
	},
	{
		name: proxyStepReleaseSource, phase: v1beta1.PhaseFinalizing, condition: v1beta1.ConditionComplete,
		run: (*proxyRun).releaseSource,
	},
	{name: proxyStepCompleted, phase: v1beta1.PhaseCompleted},
}

var proxyReceiverSteps = []platformStep{
	{
		name: proxyStepValidate, phase: v1beta1.PhaseValidating, condition: v1beta1.ConditionValidated,
		doneReason: "SpecValid", doneMessage: "the proxy settings and the cluster object are valid", refusalEnds: true,
		run: (*proxyRun).validate,
	},
	{
		name: proxyStepApproveStopTarget, phase: v1beta1.PhaseValidating, condition: conditionApproved,
		doneReason: conditionApproved, doneMessage: "the stop of the target is approved",
		run: (*proxyRun).approveStopTarget,
	},
	{
		name: proxyStepStopTarget, phase: v1beta1.PhaseValidating, condition: conditionTargetStopped,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.target.Stop(ctx) },
	},
	{
		name: proxyStepFreezeTarget, phase: v1beta1.PhaseValidating, condition: conditionTargetStopped,
		doneReason: "StoppedAndFrozen", doneMessage: "the target is stopped and its operator does not reconcile it",
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.target.Freeze(ctx) },
	},
	{
		name: proxyStepApproveDataLoss, phase: v1beta1.PhaseValidating, condition: conditionApproved,
		doneReason: conditionApproved, doneMessage: "every approval is given",
		run: (*proxyRun).approveDataLoss,
	},
	{
		name: proxyStepEmptyTarget, phase: v1beta1.PhaseValidating, condition: conditionTargetEmptied,
		doneReason: "Emptied", doneMessage: "the volumes of every target instance are empty",
		run: (*proxyRun).emptyTarget,
	},
	{
		name: proxyStepCopy, phase: v1beta1.PhaseCloning, condition: v1beta1.ConditionCloneCompleted,
		doneReason: "CloneSucceeded", doneMessage: "the receive Job succeeded: every writer verified and committed the copy",
		run: (*proxyRun).copyTarget,
	},
	{
		name: proxyStepRemoveHelpers, phase: v1beta1.PhaseFinalizing, condition: conditionTargetStarted,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.freeVolumes(ctx, false) },
	},
	{
		name: proxyStepPatroniState, phase: v1beta1.PhaseFinalizing, condition: conditionTargetStarted,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) {
			// A pod can take a volume after the step remove-helpers, so each pass on the way to the start looks again.
			if wait, err := run.freeVolumes(ctx, false); wait != nil || err != nil {
				return wait, err
			}
			return run.target.PrepareStart(ctx, run.m.Status.Proxy.SystemIdentifier)
		},
	},
	{
		name: proxyStepStartTarget, phase: v1beta1.PhaseFinalizing, condition: conditionTargetStarted,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) {
			// The pods of the instances do not count here: Start makes them, and a pass that lost its status write runs again.
			if wait, err := run.freeVolumes(ctx, true); wait != nil || err != nil {
				return wait, err
			}
			return run.target.Start(ctx)
		},
	},
	{
		name: proxyStepWaitHealthy, phase: v1beta1.PhaseFinalizing, condition: conditionTargetStarted,
		doneReason: "Healthy", doneMessage: "the target has one leader with the copied data and every other instance streams",
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) {
			return run.target.Healthy(ctx, run.m.Status.Proxy.SystemIdentifier)
		},
	},
	{
		name: proxyStepUpgradeStanza, phase: v1beta1.PhaseFinalizing, condition: conditionPostCopyDone,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.target.UpgradeStanza(ctx) },
	},
	{
		// The step is on the object before the reset, and past it before the next step: the reset runs at least once.
		name: proxyStepResetStatus, phase: v1beta1.PhaseFinalizing, condition: conditionPostCopyDone,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.target.ResetStatus(ctx) },
	},
	{
		name: proxyStepWaitStatus, phase: v1beta1.PhaseFinalizing, condition: conditionPostCopyDone,
		run: func(run *proxyRun, ctx context.Context) (*platform.Wait, error) { return run.target.StatusSettled(ctx) },
	},
	{
		name: proxyStepFullBackup, phase: v1beta1.PhaseFinalizing, condition: conditionPostCopyDone,
		doneReason: conditionPostCopyDone, doneMessage: "the steps after the copy are done",
		run: (*proxyRun).fullBackup,
	},
	{
		name: proxyStepReleaseTarget, phase: v1beta1.PhaseFinalizing, condition: v1beta1.ConditionComplete,
		run: (*proxyRun).releaseTarget,
	},
	{name: proxyStepCompleted, phase: v1beta1.PhaseCompleted},
}

func proxySteps(p *v1beta1.ProxySpec) []platformStep {
	if p.Role == v1beta1.ProxyRoleSender {
		return proxySenderSteps
	}
	return proxyReceiverSteps
}

// proxyCopyDone reports a run that is past step copy. The copy is then on the
// target for good: no Migration of the session can resume it, and none may
// stop or empty a cluster of the session again.
func proxyCopyDone(m *v1beta1.Migration) bool {
	if m.Status.Proxy == nil {
		return false
	}
	steps := proxySteps(m.Spec.Proxy)
	at := func(name string) int {
		return slices.IndexFunc(steps, func(s platformStep) bool { return s.name == name })
	}
	return at(m.Status.Proxy.Step) > at(proxyStepCopy)
}

// proxyDeps builds what a connector works with in one pass.
func (r *MigrationReconciler) proxyDeps(m *v1beta1.Migration, facts map[string]string) platform.Deps {
	return platform.Deps{
		Reader:  r.uncached(),
		Client:  r.Client,
		Exec:    r.PodExec,
		Cluster: types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.Proxy.ClusterRef.Name},
		Session: m.Spec.Proxy.Session.ID,
		Facts:   facts,
	}
}

// connect builds the connector of the role, or takes the one of a test.
func (r *MigrationReconciler) connect(m *v1beta1.Migration, d platform.Deps) (platform.Source, platform.Target, error) {
	p := m.Spec.Proxy
	if p.Role == v1beta1.ProxyRoleSender {
		if r.proxySource != nil {
			source, err := r.proxySource(m, d)
			return source, nil, err
		}
		source, err := platform.NewSource(p.Platform, p.SourceInstance, d)
		return source, nil, err
	}
	if r.proxyTarget != nil {
		target, err := r.proxyTarget(m, d)
		return nil, target, err
	}
	target, err := platform.NewTarget(p.Platform, d)
	return nil, target, err
}

// reconcileProxyPlatform runs one pass of a managed sender or receiver. One
// pass runs one step, and the step is on the object before its first side effect.
func (r *MigrationReconciler) reconcileProxyPlatform(ctx context.Context, cached *v1beta1.Migration, image string) (ctrl.Result, error) {
	// The step is the state of the run. A stale read would run a step again that is past.
	m := &v1beta1.Migration{}
	if err := r.uncached().Get(ctx, client.ObjectKeyFromObject(cached), m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !m.DeletionTimestamp.IsZero() {
		return r.releaseProxyPlatform(ctx, m)
	}
	if meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete) ||
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed) {
		return ctrl.Result{}, nil
	}
	base := m.DeepCopy()
	if m.Status.Proxy == nil {
		m.Status.Proxy = &v1beta1.ProxyStatus{}
	}
	st := m.Status.Proxy
	st.SessionID = m.Spec.Proxy.Session.ID
	if st.Facts == nil {
		st.Facts = map[string]string{}
	}
	if st.Step == "" {
		st.Step = proxyStepValidate
	}
	steps := proxySteps(m.Spec.Proxy)
	at := slices.IndexFunc(steps, func(s platformStep) bool { return s.name == st.Step })
	if at < 0 {
		return ctrl.Result{}, fmt.Errorf("status.proxy.step %q is not a step of a %s", st.Step, m.Spec.Proxy.Role)
	}
	step := steps[at]
	m.Status.Phase = step.phase
	if step.name == proxyStepCompleted {
		return r.completeProxyPlatform(ctx, m, base)
	}
	if step.name == proxyStepValidate {
		// This step writes the UID that the approvals must name. A connector holds every later read to that UID.
		delete(st.Facts, platform.FactClusterUID)
	}

	run := &proxyRun{r: r, m: m, base: base, image: image}
	var err error
	if run.source, run.target, err = r.connect(m, r.proxyDeps(m, st.Facts)); err != nil {
		if errors.Is(err, platform.ErrUnsupported) {
			return r.failProxy(ctx, m, base, reasonPlatformUnsupported, err.Error())
		}
		return ctrl.Result{}, err
	}
	wait, err := run.describe(ctx, step)
	if wait == nil && err == nil {
		wait, err = step.run(run, ctx)
	}
	if err != nil {
		terminal, ended := errors.AsType[*proxyTerminal](err)
		if refusal, ok := errors.AsType[*platform.Refusal](err); ok && step.refusalEnds {
			terminal, ended = &proxyTerminal{refusal.Reason, refusal.Error()}, true
		}
		// In step validate nothing names a UID yet: the next pass takes the object that is there.
		if errors.Is(err, platform.ErrClusterReplaced) && step.name != proxyStepValidate {
			terminal, ended = &proxyTerminal{reasonClusterReplaced, err.Error()}, true
		}
		if ended {
			return r.endProxyPlatform(ctx, m, base, terminal)
		}
		if wait = proxyWaitFor(err, step); wait == nil {
			return ctrl.Result{}, err
		}
	}
	if wait != nil {
		r.setCondition(m, step.condition, metav1.ConditionFalse, wait.Reason, wait.Message)
		res := ctrl.Result{RequeueAfter: pollInterval}
		if run.park {
			res = ctrl.Result{}
		}
		return res, r.updateStatus(ctx, m, base)
	}
	if step.doneReason != "" {
		r.setCondition(m, step.condition, metav1.ConditionTrue, step.doneReason, step.doneMessage)
	}
	st.Step, m.Status.Phase = steps[at+1].name, steps[at+1].phase
	// The watch on the Migration drops status writes, so the pass asks for the next one itself.
	return ctrl.Result{RequeueAfter: time.Nanosecond}, r.updateStatus(ctx, m, base)
}

// proxyWaitFor turns an error of a step into a wait, or returns nil for a
// transient error. After the first side effect a Refusal is a wait too,
// because a human can remove its cause and the run then goes on.
func proxyWaitFor(err error, step platformStep) *platform.Wait {
	if refusal, ok := errors.AsType[*platform.Refusal](err); ok {
		return &platform.Wait{Reason: refusal.Reason, Message: refusal.Error()}
	}
	if errors.Is(err, platform.ErrNoExec) {
		return &platform.Wait{Reason: platform.ReasonExecUnavailable, Message: fmt.Sprintf(
			"step %s runs a command in a pod of the database cluster, and this manager has no pod exec", step.name)}
	}
	// A statement can fail in every pass. As a transient error it would never reach a condition.
	if failed, ok := errors.AsType[*platform.StatementError](err); ok {
		return &platform.Wait{Reason: platform.ReasonStatementFailed, Message: failed.Error()}
	}
	return nil
}

// describe reads the cluster object in every pass and keeps the answer in
// run.info. After step validate it ends a run whose cluster object was replaced.
// It holds a run whose session completed elsewhere, or whose cluster another session holds.
func (run *proxyRun) describe(ctx context.Context, step platformStep) (*platform.Wait, error) {
	m, st := run.m, run.m.Status.Proxy
	var err error
	if run.source != nil {
		run.info, err = run.source.Describe(ctx)
	} else {
		run.info, err = run.target.Describe(ctx)
	}
	ref := fmt.Sprintf("%s/%s", m.Namespace, m.Spec.Proxy.ClusterRef.Name)
	switch {
	case apierrors.IsNotFound(err):
		return &platform.Wait{Reason: reasonClusterNotFound, Message: fmt.Sprintf(
			"the cluster object %s of platform %s does not exist: %v", ref, m.Spec.Proxy.Platform, err)}, nil
	case meta.IsNoMatchError(err):
		return &platform.Wait{Reason: reasonPlatformNotInstalled, Message: fmt.Sprintf(
			"the API of platform %s is not installed in this cluster: %v", m.Spec.Proxy.Platform, err)}, nil
	case err != nil:
		return nil, err
	}
	session := m.Spec.Proxy.Session.ID
	st.Claim = ""
	if run.info.Claim == session {
		st.Claim = run.info.Claim
	}
	if uid := st.Facts[platform.FactClusterUID]; step.name != proxyStepValidate && uid != string(run.info.UID) {
		return nil, &proxyTerminal{reasonClusterReplaced, fmt.Sprintf(
			"%s %s has uid %s, and this run started on uid %s: the cluster object was replaced", run.info.Kind, ref, run.info.UID, uid)}
	}
	// The marker is not the one of this run, which writes it only after its own copy. Stored approvals must not stop a migrated database.
	if run.info.Completed == session && !proxyCopyDone(m) {
		msg := fmt.Sprintf("proxy session %q completed on %s %s already: this Migration stops nothing and copies nothing. "+
			"A new copy needs a new session id", session, run.info.Kind, ref)
		if step.name == proxyStepValidate {
			return nil, &proxyTerminal{reasonSessionAlreadyCompleted, msg}
		}
		// After its first step a run waits: only a failed helper Job and a replaced cluster object end it.
		return &platform.Wait{Reason: reasonSessionAlreadyCompleted, Message: msg}, nil
	}
	// The steps of the frame wait as the steps of a connector do: an empty Job or a writer must not touch volumes that another session holds.
	if run.info.Claim != "" && run.info.Claim != session {
		return platform.ClaimedBy(run.info.Kind, types.NamespacedName{Namespace: m.Namespace, Name: m.Spec.Proxy.ClusterRef.Name}, run.info.Claim), nil
	}
	// The claim is the one of the session, so it does not keep two Migrations of the session apart. This does.
	if step.name == proxyStepValidate {
		first, err := run.r.proxyRunsFirst(ctx, m)
		if err != nil {
			return nil, err
		}
		if first != "" {
			return &platform.Wait{Reason: reasonSessionBusy, Message: fmt.Sprintf(
				"Migration %s of proxy session %q works on %s %s: this run waits until that Migration ends or is deleted",
				first, session, run.info.Kind, ref)}, nil
		}
	}
	return nil, nil
}

// proxySameCluster reports another Migration with the role and the session of m on the same cluster object.
func proxySameCluster(m, other *v1beta1.Migration) bool {
	p, o := m.Spec.Proxy, other.Spec.Proxy
	return other.UID != m.UID && o != nil && o.ClusterRef != nil && p.ClusterRef != nil &&
		o.Role == p.Role && o.Session.ID == p.Session.ID && o.Platform == p.Platform && o.ClusterRef.Name == p.ClusterRef.Name
}

// proxyRunnable reports a Migration that the proxy path runs and that did not fail.
func proxyRunnable(m *v1beta1.Migration) bool {
	engine, err := backendFor(m)
	return err == nil && engine == v1beta1.MigrationEnginePGCopyDB && m.Spec.Clone.Mode == v1beta1.CloneModeProxy &&
		!meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed)
}

// proxyRunsFirst names the Migration that m waits for in step validate, or "": one that is past
// that step, or an older one that is in it. So only one run of a session works on a cluster.
// shortcut: needs serial passes (the default), with MaxConcurrentReconciles above 1 the cluster object needs a mark of the Migration.
func (r *MigrationReconciler) proxyRunsFirst(ctx context.Context, m *v1beta1.Migration) (string, error) {
	list := &v1beta1.MigrationList{}
	// Not cached: the step of the other Migration decides.
	if err := r.uncached().List(ctx, list, client.InNamespace(m.Namespace)); err != nil {
		return "", err
	}
	for i := range list.Items {
		other := &list.Items[i]
		// One that ended works on nothing: a new run takes what a failed one left.
		if !proxySameCluster(m, other) || !proxyRunnable(other) ||
			meta.IsStatusConditionTrue(other.Status.Conditions, v1beta1.ConditionComplete) {
			continue
		}
		works := other.Status.Proxy != nil && other.Status.Proxy.Step != "" && other.Status.Proxy.Step != proxyStepValidate
		older := other.CreationTimestamp.Before(&m.CreationTimestamp) ||
			(other.CreationTimestamp.Equal(&m.CreationTimestamp) && other.UID < m.UID)
		if works || older {
			return other.Name, nil
		}
	}
	return "", nil
}

// endProxyPlatform ends the Migration. Nothing is released: a stopped
// instance stays stopped and the claim stays, for the Migration that resumes.
func (r *MigrationReconciler) endProxyPlatform(ctx context.Context, m, base *v1beta1.Migration, t *proxyTerminal) (ctrl.Result, error) {
	if t.reason == reasonProxyJobFailed {
		return r.failProxyJob(ctx, m, base, t.msg)
	}
	return r.failProxy(ctx, m, base, t.reason, t.msg)
}

func (r *MigrationReconciler) completeProxyPlatform(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	msg := "the proxy copy finished"
	if n := m.Status.Proxy.Facts[platform.FactPrimaryXidsAfterStop]; n != "" && n != "0" {
		msg += fmt.Sprintf(": the primary of the source used %s transaction ids after the replica stopped, and their changes are not in the copy", n)
	}
	now := metav1.NewTime(r.currentTime())
	m.Status.CompletedAt = &now
	m.Status.Phase = v1beta1.PhaseCompleted
	m.Status.Proxy.LastError = ""
	r.setCondition(m, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded", msg)
	r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Completed", "Complete", "%s", msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

// validate checks the cluster object before any side effect, writes the facts
// that later steps decide on, and adds the finalizer.
func (run *proxyRun) validate(ctx context.Context) (*platform.Wait, error) {
	r, m, info := run.r, run.m, run.info
	p, st := m.Spec.Proxy, m.Status.Proxy
	ref := fmt.Sprintf("%s %s/%s", info.Kind, m.Namespace, p.ClusterRef.Name)
	st.Facts[platform.FactClusterUID] = string(info.UID)
	st.Facts[platform.FactClusterKind] = info.Kind
	st.Facts[platform.FactPostgresVersion] = strconv.Itoa(info.PostgresVersion)
	st.Facts[platform.FactClusterSystemIdentifier] = info.SystemIdentifier
	if run.target != nil {
		// A target whose volumes the copy cannot take is refused here, before the stop.
		instances, err := run.target.Instances(ctx)
		if err != nil {
			return nil, err
		}
		names := []string{proxyBackupName(m)}
		for _, inst := range instances {
			names = append(names, proxyWriterName(m, inst.Name), proxyEmptyName(m, inst.Name))
		}
		for _, name := range names {
			if len(name) > 63 {
				return nil, &proxyTerminal{reasonInvalidSpec, fmt.Sprintf(
					"the child name %q is longer than 63 characters: use a shorter Migration name", name)}
			}
		}
		if info.SystemIdentifier == "" {
			return &platform.Wait{Reason: reasonClusterNotInitialized, Message: fmt.Sprintf(
				"%s has no system identifier in its status: the target must run once before a copy", ref)}, nil
		}
	}
	if !controllerutil.ContainsFinalizer(m, proxyReleaseFinalizer) {
		// A patch of the metadata alone, for the reason ensureFinalizer gives. It goes
		// through a copy, because the answer of the server would replace the status of this pass.
		patched := m.DeepCopy()
		controllerutil.AddFinalizer(patched, proxyReleaseFinalizer)
		if err := r.Patch(ctx, patched, client.MergeFromWithOptions(m, client.MergeFromWithOptimisticLock{})); err != nil {
			return nil, err
		}
		// base follows, so the status patch of this pass carries the status alone.
		for _, o := range []*v1beta1.Migration{m, run.base} {
			o.Finalizers, o.ResourceVersion = patched.Finalizers, patched.ResourceVersion
		}
	}
	return nil, nil
}

// approve opens the gates that are not approved, and is done when none is
// open. An approval is given when its value equals the UID of the cluster object.
func (run *proxyRun) approve(gates ...v1beta1.ProxyGate) (*platform.Wait, error) {
	r, m := run.r, run.m
	approvals, uid := m.Spec.Proxy.Approvals, m.Status.Proxy.Facts[platform.FactClusterUID]
	values := map[string]string{
		proxyGateDowntime: approvals.Downtime, proxyGateReplicaLoss: approvals.ReplicaLoss,
		proxyGateStopTarget: approvals.StopTarget, proxyGateDataLoss: approvals.DataLoss,
	}
	open := slices.DeleteFunc(gates, func(g v1beta1.ProxyGate) bool { return uid != "" && values[g.Name] == uid })
	if len(open) == 0 {
		m.Status.Proxy.Gates = nil
		return nil, nil
	}
	m.Status.Proxy.Gates = open
	messages := make([]string, 0, len(open))
	for _, g := range open {
		messages = append(messages, fmt.Sprintf("spec.proxy.approvals.%s must be %q: it allows %s", g.Name, uid, g.Allows))
	}
	reason := strings.ToUpper(open[0].Name[:1]) + open[0].Name[1:] + "ApprovalRequired"
	wait := &platform.Wait{Reason: reason, Message: strings.Join(messages, "\n")}
	// One event per reason, not one per pass.
	if c := meta.FindStatusCondition(m.Status.Conditions, conditionApproved); c == nil || c.Reason != reason {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reason, actionApprove, "%s", truncate(wait.Message, maxDetailLen))
	}
	run.park = true
	return wait, nil
}

// clusterRef names the cluster object for the text of a gate.
func (run *proxyRun) clusterRef() string {
	return fmt.Sprintf("%s %s/%s (uid %s)", run.info.Kind, run.m.Namespace, run.m.Spec.Proxy.ClusterRef.Name, run.info.UID)
}

func (run *proxyRun) approveDowntime(ctx context.Context) (*platform.Wait, error) {
	losses, wait, err := run.source.Check(ctx)
	if wait != nil || err != nil {
		return wait, err
	}
	if run.m.Spec.Proxy.SourceInstance != v1beta1.ProxySourceReplica {
		return run.approve(v1beta1.ProxyGate{Name: proxyGateDowntime, Allows: "stopping " + run.clusterRef() +
			": the operator sets spec.shutdown to true and never starts the cluster again"})
	}
	return run.approve(
		v1beta1.ProxyGate{Name: proxyGateDowntime, Allows: "stopping one replica of " + run.clusterRef() +
			": the operator sets spec.paused to true and scales one replica to zero until the copy ends"},
		v1beta1.ProxyGate{Name: proxyGateReplicaLoss, Allows: "copying from a replica of " + run.clusterRef() +
			": " + strings.Join(losses, "; ")},
	)
}

func (run *proxyRun) approveStopTarget(context.Context) (*platform.Wait, error) {
	return run.approve(v1beta1.ProxyGate{Name: proxyGateStopTarget, Allows: "stopping " + run.clusterRef() +
		": the operator sets spec.pause and spec.unmanaged to true, and lifts them only after a verified copy"})
}

func (run *proxyRun) approveDataLoss(ctx context.Context) (*platform.Wait, error) {
	instances, err := run.target.Instances(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(instances))
	for _, inst := range instances {
		names = append(names, inst.Name)
	}
	return run.approve(v1beta1.ProxyGate{Name: proxyGateDataLoss, Allows: "emptying the data and WAL volumes of " + run.clusterRef() +
		", instances " + strings.Join(names, ", ") +
		": every file is deleted except the configuration that Patroni owns, and the cluster then takes the system identifier of the source"})
}

// proxySourceLayout is what the send Job of a managed sender copies.
func proxySourceLayout(p *v1beta1.ProxySpec, volumes v1beta1.ProxyVolumes) proxyLayout {
	accept := proxyAcceptShutDown
	if p.SourceInstance == v1beta1.ProxySourceReplica {
		accept = proxyAcceptShutDownInRecovery
	}
	return proxyLayout{Volumes: &volumes, Exclude: platform.CopyExclude(), AcceptState: accept}
}

func (run *proxyRun) copySource(ctx context.Context) (*platform.Wait, error) {
	return run.copy(ctx, func() (proxyLayout, error) {
		volumes, err := run.source.Volumes(ctx)
		return proxySourceLayout(run.m.Spec.Proxy, volumes), err
	})
}

func (run *proxyRun) copyTarget(ctx context.Context) (*platform.Wait, error) {
	wait, err := run.copy(ctx, func() (proxyLayout, error) {
		instances, err := run.target.Instances(ctx)
		return proxyLayout{Instances: instances}, err
	})
	if wait != nil || err != nil {
		return wait, err
	}
	// Patroni gets this identifier, so the run does not go on without it.
	if run.m.Status.Proxy.SystemIdentifier == "" {
		return &platform.Wait{Reason: reasonIdentifierUnknown, Message: fmt.Sprintf(
			"Job %s succeeded, but no progress line in its log names the system identifier of the copy", proxyJobName(run.m))}, nil
	}
	return nil, nil
}

// copy does what reconcileProxyCopy does between its validation and its
// completion: it creates the children and follows the main Job to its end.
// It asks for the layout only while the Job can still need a child.
func (run *proxyRun) copy(ctx context.Context, layoutOf func() (proxyLayout, error)) (*platform.Wait, error) {
	r, m, st := run.r, run.m, run.m.Status.Proxy
	job, err := r.proxyJob(ctx, m, proxyJobName(m))
	if err != nil {
		return nil, err
	}
	done, ok := false, false
	if job != nil {
		done, ok = jobFinished(job)
	}
	// A finished Job needs no children: creating them again would start the writers again.
	// It also needs no volumes, so a connector that refuses them now does not keep a finished copy from its end.
	if !done {
		layout, err := layoutOf()
		if err != nil {
			return nil, err
		}
		ready, failure, err := r.ensureProxyChildren(ctx, m, run.image, layout)
		switch {
		case err != nil:
			return nil, err
		case failure != "":
			return nil, &proxyTerminal{reasonProxyJobFailed, failure}
		case !ready || job == nil:
			return &platform.Wait{Reason: reasonCloneRunning, Message: "the proxy Jobs start"}, nil
		}
	}
	tail := r.jobLogTail(ctx, m.Namespace, job.Name, proxyLogTail)
	progress, lastLine := scanProxyLog(tail)
	running := "the proxy Job is running"
	if progress != nil {
		applyProxyProgress(m, progress, r.currentTime())
		// The step of the helper goes into the message: status.proxy.step is the step of the run.
		st.Step = proxyStepCopy
		running += ", in step " + progress.Step
	}
	m.Status.JobName = job.Name
	if m.Status.StartedAt == nil {
		m.Status.StartedAt = &job.CreationTimestamp
	}
	switch {
	case !done:
		// A pod that cannot start has no log, so its cause is reported here.
		st.LastError = r.podWaitDetail(ctx, m.Namespace, client.MatchingLabels{jobNameLabel: job.Name})
		return &platform.Wait{Reason: reasonCloneRunning, Message: running}, nil
	case !ok:
		if lastLine == "" {
			lastLine = failureReason(job)
		}
		return nil, &proxyTerminal{reasonProxyJobFailed, fmt.Sprintf("Job %s failed: %s", job.Name, lastLine)}
	}
	st.LastError = ""
	return nil, nil
}

func (run *proxyRun) releaseSource(ctx context.Context) (*platform.Wait, error) {
	r, m := run.r, run.m
	if wait, err := run.source.Release(ctx, true); wait != nil || err != nil {
		return wait, err
	}
	m.Status.Proxy.Claim = ""
	if n := m.Status.Proxy.Facts[platform.FactPrimaryXidsAfterStop]; n != "" && n != "0" {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, "SourceWroteAfterStop", "Release",
			"the primary of the source used %s transaction ids after the replica stopped: their changes are not in the copy", n)
	}
	return nil, nil
}

func (run *proxyRun) releaseTarget(ctx context.Context) (*platform.Wait, error) {
	if wait, err := run.target.Release(ctx, true); wait != nil || err != nil {
		return wait, err
	}
	run.m.Status.Proxy.Claim = ""
	return nil, nil
}

// buildProxyEmptyJob builds the Job that empties the volumes of one target
// instance. Its pod is the pod of a writer, with the command of the emptying step.
func buildProxyEmptyJob(m *v1beta1.Migration, image string, inst v1beta1.ProxyInstance, walLink, identifier string) *batchv1.Job {
	keep, clear := platform.KeepList(), platform.ClearList()
	args := make([]string, 0, 16+2*len(keep)+2*len(clear))
	args = append(args, proxyName, proxyRoleEmpty, flagSession, m.Spec.Proxy.Session.ID)
	args = append(args, proxyVolumeArgs(inst.Volumes)...)
	args = append(args, "--expect-wal-link", walLink, "--expect-identifier", identifier)
	for _, glob := range keep {
		args = append(args, "--keep", glob)
	}
	for _, entry := range clear {
		args = append(args, "--clear", entry)
	}
	return proxyJobSkeleton(m, image, proxyEmptyName(m, inst.Name), proxyLabels(m, proxyRoleEmpty, inst.Name), args, &inst.Volumes, true)
}

// emptyTarget runs one empty Job per instance. The command keeps a marker on
// the data volume, so a Job of a resumed copy deletes nothing.
func (run *proxyRun) emptyTarget(ctx context.Context) (*platform.Wait, error) {
	r, m := run.r, run.m
	instances, err := run.target.Instances(ctx)
	if err != nil {
		return nil, err
	}
	identifier := m.Status.Proxy.Facts[platform.FactClusterSystemIdentifier]
	var running []string
	for _, inst := range instances {
		want := buildProxyEmptyJob(m, run.image, inst, run.info.WALLink, identifier)
		job, _, err := r.ensureJob(ctx, m, want.Name, func() (*batchv1.Job, error) { return want, nil })
		switch {
		case err != nil:
			return nil, err
		case job == nil:
			running = append(running, want.Name)
			continue
		case !metav1.IsControlledBy(job, m):
			return nil, fmt.Errorf("job %q exists but belongs to another owner", job.Name)
		}
		switch done, ok := jobFinished(job); {
		case !done:
			running = append(running, job.Name)
		case !ok:
			_, lastLine := scanProxyLog(r.jobLogTail(ctx, m.Namespace, job.Name, proxyLogTail))
			if lastLine == "" {
				lastLine = failureReason(job)
			}
			return nil, &proxyTerminal{reasonProxyJobFailed, fmt.Sprintf("Job %s failed: %s", job.Name, lastLine)}
		}
	}
	if len(running) > 0 {
		return &platform.Wait{Reason: reasonEmptying, Message: "the empty Jobs run: " + strings.Join(running, ", ")}, nil
	}
	return nil, nil
}

// proxyHelperPods lists the pods of this Migration that have one of the roles, or any role when none is given.
func (r *MigrationReconciler) proxyHelperPods(ctx context.Context, m *v1beta1.Migration, roles ...string) ([]string, error) {
	pods := &corev1.PodList{}
	// Not cached: a pod that the cache does not have yet would still hold a volume.
	if err := r.uncached().List(ctx, pods, client.InNamespace(m.Namespace),
		client.MatchingLabels{labelMigration: m.Name}, client.HasLabels{labelProxyRole}); err != nil {
		return nil, err
	}
	var names []string
	for _, pod := range pods.Items {
		if len(roles) == 0 || slices.Contains(roles, pod.Labels[labelProxyRole]) {
			names = append(names, pod.Name)
		}
	}
	return names, nil
}

// proxyClaimPods lists every pod of the namespace that mounts a claim of an
// instance, whoever made it: a writer of another Migration, or a database pod.
// starting leaves out the pods of the instance StatefulSets.
func (r *MigrationReconciler) proxyClaimPods(
	ctx context.Context, namespace string, instances []v1beta1.ProxyInstance, starting bool,
) ([]string, error) {
	claims, own := map[string]bool{}, map[string]bool{}
	for _, inst := range instances {
		own[inst.Name] = starting
		claims[inst.Volumes.PGData.ClaimName] = true
		if inst.Volumes.PGWAL != nil {
			claims[inst.Volumes.PGWAL.ClaimName] = true
		}
	}
	pods := &corev1.PodList{}
	// Not cached, for the reason proxyHelperPods gives.
	if err := r.uncached().List(ctx, pods, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	var names []string
	for _, pod := range pods.Items {
		if ref := metav1.GetControllerOf(&pod); ref != nil && ref.Kind == "StatefulSet" && own[ref.Name] {
			continue
		}
		if slices.ContainsFunc(pod.Spec.Volumes, func(v corev1.Volume) bool {
			return v.PersistentVolumeClaim != nil && claims[v.PersistentVolumeClaim.ClaimName]
		}) {
			names = append(names, pod.Name)
		}
	}
	return names, nil
}

// freeVolumes frees the target volumes: the writers and the empty Jobs go, and
// the step waits until no pod mounts a volume of an instance. The receive Job stays, for its log.
// starting is for the step that starts the target, see proxyClaimPods.
func (run *proxyRun) freeVolumes(ctx context.Context, starting bool) (*platform.Wait, error) {
	r, m := run.r, run.m
	instances, err := run.target.Instances(ctx)
	if err != nil {
		return nil, err
	}
	if err := r.deleteProxyWriters(ctx, m, instances); err != nil {
		return nil, err
	}
	for _, inst := range instances {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: m.Namespace, Name: proxyEmptyName(m, inst.Name)}}
		// Background: the default for a Job leaves its pod.
		if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return nil, err
		}
	}
	pods, err := r.proxyHelperPods(ctx, m, proxyRoleWriter, proxyRoleEmpty)
	if err != nil {
		return nil, err
	}
	// The helpers of this Migration are not all: a writer of an earlier Migration of the session serves until that Migration goes.
	mounting, err := r.proxyClaimPods(ctx, m.Namespace, instances, starting)
	if err != nil {
		return nil, err
	}
	hint := ""
	for _, name := range mounting {
		if !slices.Contains(pods, name) {
			pods = append(pods, name)
			hint = ". The operator removes only the helpers of this Migration: a pod of another Migration goes when that Migration is deleted"
		}
	}
	if len(pods) > 0 {
		return &platform.Wait{Reason: reasonRemovingHelpers, Message: "pods still hold the target volumes: " + strings.Join(pods, ", ") + hint}, nil
	}
	return nil, nil
}

func (run *proxyRun) fullBackup(ctx context.Context) (*platform.Wait, error) {
	if !run.m.Spec.Proxy.PostCopy.FullBackup {
		return nil, nil
	}
	return run.target.FullBackup(ctx, proxyBackupName(run.m))
}

// releaseProxyPlatform runs the deletion of a managed sender or receiver: the
// helpers go first, then the cluster gets back what this session took, unless
// another Migration of the session goes on with it.
func (r *MigrationReconciler) releaseProxyPlatform(ctx context.Context, cached *v1beta1.Migration) (ctrl.Result, error) {
	// Not cached: the step decides if the session is released as completed.
	m := &v1beta1.Migration{}
	if err := r.uncached().Get(ctx, client.ObjectKeyFromObject(cached), m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !controllerutil.ContainsFinalizer(m, proxyReleaseFinalizer) {
		return ctrl.Result{}, nil
	}
	log := logf.FromContext(ctx)
	in := []client.ListOption{client.InNamespace(m.Namespace), client.MatchingLabels{labelMigration: m.Name}}
	jobs, services := &batchv1.JobList{}, &corev1.ServiceList{}
	if err := r.uncached().List(ctx, jobs, in...); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.uncached().List(ctx, services, in...); err != nil {
		return ctrl.Result{}, err
	}
	children := make([]client.Object, 0, len(jobs.Items)+len(services.Items))
	for i := range jobs.Items {
		children = append(children, &jobs.Items[i])
	}
	for i := range services.Items {
		children = append(children, &services.Items[i])
	}
	for _, child := range children {
		if !metav1.IsControlledBy(child, m) || !child.GetDeletionTimestamp().IsZero() {
			continue
		}
		// Background: the default for a Job leaves its pod, and the pod holds a volume.
		if err := r.Delete(ctx, child, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, err
		}
	}
	pods, err := r.proxyHelperPods(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(pods) > 0 {
		log.Info("proxy release waits for the helper pods", "pods", pods)
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
	// After the copy nothing can resume it: the target is started, by the run or by hand, and the sender is done.
	// The marker keeps every Migration of the session from a second stop, of the target and of the source.
	completed, sibling := meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete) || proxyCopyDone(m), ""
	// A completed session has nothing to resume, so no sibling goes on with it.
	if !completed {
		if sibling, err = r.proxySibling(ctx, m); err != nil {
			return ctrl.Result{}, err
		}
	}
	// A sibling owns the stop, the freeze and the claim now.
	if sibling == "" && m.Spec.Proxy.ClusterRef != nil {
		wait, err := r.releaseProxyCluster(ctx, m, completed)
		if err != nil {
			return ctrl.Result{}, err
		}
		if wait != nil {
			log.Info("proxy release waits", "reason", wait.Reason, "message", wait.Message)
			return ctrl.Result{RequeueAfter: pollInterval}, nil
		}
	}
	before := m.DeepCopy()
	controllerutil.RemoveFinalizer(m, proxyReleaseFinalizer)
	if err := r.Patch(ctx, m, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	metrics.Forget(m.Namespace, m.Name)
	return ctrl.Result{}, nil
}

// releaseProxyCluster calls Release of the connector. A cluster object or a
// kind that does not exist has nothing to give back.
func (r *MigrationReconciler) releaseProxyCluster(ctx context.Context, m *v1beta1.Migration, completed bool) (*platform.Wait, error) {
	facts := map[string]string{}
	if m.Status.Proxy != nil && m.Status.Proxy.Facts != nil {
		facts = m.Status.Proxy.Facts
	}
	source, target, err := r.connect(m, r.proxyDeps(m, facts))
	if errors.Is(err, platform.ErrUnsupported) {
		// A pairing that does not run took nothing.
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var wait *platform.Wait
	if source != nil {
		wait, err = source.Release(ctx, completed)
	} else {
		wait, err = target.Release(ctx, completed)
	}
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	return wait, err
}

// proxySibling returns the name of another Migration that goes on with what
// this one took, or "": the same role and session on the same cluster object.
// It carries the finalizer when this returns, so its own deletion releases the cluster.
func (r *MigrationReconciler) proxySibling(ctx context.Context, m *v1beta1.Migration) (string, error) {
	list := &v1beta1.MigrationList{}
	if err := r.uncached().List(ctx, list, client.InNamespace(m.Namespace)); err != nil {
		return "", err
	}
	replica := func(m *v1beta1.Migration) bool { return m.Spec.Proxy.SourceInstance == v1beta1.ProxySourceReplica }
	for i := range list.Items {
		other := &list.Items[i]
		// One that is deleted too releases for itself, so it does not stand in.
		if !proxySameCluster(m, other) || !other.DeletionTimestamp.IsZero() {
			continue
		}
		// The release of a sender in primary mode only removes the claim: it cannot give back the replica and the pause of this one.
		if replica(m) && !replica(other) {
			continue
		}
		if controllerutil.ContainsFinalizer(other, proxyReleaseFinalizer) {
			return other.Name, nil
		}
		// Without the finalizer its deletion releases nothing. One that failed never takes it, and one
		// that the proxy path does not run never gives it back.
		if !proxyRunnable(other) {
			continue
		}
		// It did not finish its first step. It gets the finalizer here, because it can be deleted before it does.
		before := other.DeepCopy()
		controllerutil.AddFinalizer(other, proxyReleaseFinalizer)
		if err := r.Patch(ctx, other, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return "", err
		}
		return other.Name, nil
	}
	return "", nil
}
