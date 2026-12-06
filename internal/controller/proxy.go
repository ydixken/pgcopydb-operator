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
	"encoding/json"
	"fmt"
	"os"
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

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/metrics"
)

const (
	reasonUnsupportedMode     = "UnsupportedMode"
	reasonPlatformUnsupported = "PlatformUnsupported"
	reasonTakeoverUnsupported = "TakeoverUnsupported"
	reasonProxyImageUnset     = "ProxyImageUnset"
	reasonProxyJobFailed      = "ProxyJobFailed"
	reasonInvalidSpec         = "InvalidSpec"

	actionValidate = "Validate"

	// proxyLogTail is how many log lines a pass reads to find the last progress line.
	proxyLogTail = 50
)

// proxySettings is what the install allows proxy Migrations to use.
type proxySettings struct {
	enabled bool
	// image runs the helper Jobs. It contains /manager.
	image string
	// namespace is the manager's own, where the relay reads the session Secrets.
	namespace string
	// relay is nil when the install has no relay.
	relay relayClient
}

func proxySettingsFromEnv() proxySettings {
	s := proxySettings{
		enabled:   os.Getenv("PGCOPYDB_PROXY_MODE") == "enabled",
		image:     os.Getenv("PGCOPYDB_PROXY_IMAGE"),
		namespace: os.Getenv("POD_NAMESPACE"),
	}
	if base := os.Getenv("PGCOPYDB_RELAY_URL"); base != "" {
		s.relay = &httpRelay{base: strings.TrimRight(base, "/"), tokenFile: os.Getenv("PGCOPYDB_RELAY_TOKEN_FILE")}
	}
	return s
}

// proxyProgress is one progress line of a helper, in the JSON of wire.Progress.
type proxyProgress struct {
	Role        string `json:"role"`
	Step        string `json:"step"`
	ChunksTotal int64  `json:"chunksTotal"`
	ChunksDone  int64  `json:"chunksDone"`
	BytesTotal  int64  `json:"bytesTotal"`
	BytesDone   int64  `json:"bytesDone"`
	// The two below are empty in a line that has no manifest yet, and in every line of a writer.
	SystemIdentifier string `json:"systemIdentifier,omitempty"`
	ClusterState     string `json:"clusterState,omitempty"`
}

// reconcileProxy runs a Migration in proxy mode. Nothing here reaches the
// pgcopydb path: no work PVC, no filters ConfigMap, no libpq connection.
func (r *MigrationReconciler) reconcileProxy(ctx context.Context, m, base *v1beta1.Migration) (ctrl.Result, error) {
	env := proxySettingsFromEnv
	if r.proxyEnv != nil {
		env = r.proxyEnv
	}
	cfg := env()
	if !cfg.enabled {
		return r.rejectProxy(ctx, m, base, reasonUnsupportedMode, "proxy mode is not enabled in this operator")
	}
	if m.Spec.Proxy == nil {
		return r.failProxy(ctx, m, base, reasonInvalidSpec, "clone.mode proxy requires spec.proxy")
	}
	if m.Spec.Proxy.Role == v1beta1.ProxyRoleRelay {
		return r.reconcileProxyRelay(ctx, m, base, cfg)
	}
	if !m.DeletionTimestamp.IsZero() {
		if managedProxy(m.Spec.Proxy) {
			return r.releaseProxyPlatform(ctx, m)
		}
		// The children go with the Migration through their owner references.
		return ctrl.Result{}, nil
	}
	if meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionComplete) ||
		meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionFailed) {
		metrics.Record(m)
		return ctrl.Result{}, nil
	}
	if reason, msg := validateProxy(m); reason != "" {
		return r.failProxy(ctx, m, base, reason, msg)
	}
	if cfg.image == "" {
		return r.rejectProxy(ctx, m, base, reasonProxyImageUnset, "PGCOPYDB_PROXY_IMAGE is not set on the manager")
	}
	if managedProxy(m.Spec.Proxy) {
		return r.reconcileProxyPlatform(ctx, m, cfg.image)
	}
	return r.reconcileProxyCopy(ctx, m, base, cfg.image)
}

// rejectProxy answers a Migration this install cannot run now. It leaves the
// phase and Failed alone, because another install can own the run, and it
// requeues nothing: only a spec change or a restart wakes it again.
func (r *MigrationReconciler) rejectProxy(ctx context.Context, m, base *v1beta1.Migration, reason, msg string) (ctrl.Result, error) {
	// One event per rejection, not one per pass.
	if c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionValidated); c == nil || c.Reason != reason {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reason, actionValidate, "%s", msg)
	}
	r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionFalse, reason, msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

// failProxy ends a Migration whose spec can never run.
func (r *MigrationReconciler) failProxy(ctx context.Context, m, base *v1beta1.Migration, reason, msg string) (ctrl.Result, error) {
	r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionFalse, reason, msg)
	r.fail(m, reason, actionValidate, msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

// validateProxy returns the reason and message of a sender or receiver spec
// that cannot run. It repeats the CRD rules, because an older CRD lacks them.
func validateProxy(m *v1beta1.Migration) (reason, msg string) {
	p := m.Spec.Proxy
	if p.Role != v1beta1.ProxyRoleSender && p.Role != v1beta1.ProxyRoleReceiver {
		return reasonInvalidSpec, fmt.Sprintf("proxy.role %q is not relay, sender or receiver", p.Role)
	}
	managed := managedProxy(p)
	if reason, msg := validateProxyPlatform(p); reason != "" {
		return reason, msg
	}
	if p.Link.Takeover != nil {
		return reasonTakeoverUnsupported, "proxy.link.takeover is not supported: use proxy.link.service"
	}
	if p.Link.Mode == v1beta1.ProxyLinkDial && p.Link.Address == "" {
		return reasonInvalidSpec, "proxy.link.address is required with link.mode dial"
	}
	// A managed platform knows its instances only in step validate, which checks their names.
	names := []string{proxyJobName(m)}
	// A helper without a data volume or its directory exits with a usage error.
	named := func(v *v1beta1.ProxyVolumes) bool {
		return v != nil && v.PGData.ClaimName != "" && v.PGData.Directory != ""
	}
	if !managed && p.Role == v1beta1.ProxyRoleSender && !named(p.Manual.Volumes) {
		return reasonInvalidSpec, "proxy.manual.volumes.pgdata is required for a sender"
	}
	if !managed && p.Role == v1beta1.ProxyRoleReceiver {
		if len(p.Manual.Instances) == 0 {
			return reasonInvalidSpec, "proxy.manual.instances is required for a receiver"
		}
		for _, inst := range p.Manual.Instances {
			if !named(&inst.Volumes) {
				return reasonInvalidSpec, fmt.Sprintf("proxy.manual.instances: instance %q has no volumes.pgdata", inst.Name)
			}
			names = append(names, proxyWriterName(m, inst.Name))
		}
	}
	// Job and Service names are DNS labels.
	for _, name := range names {
		if len(name) > 63 {
			return reasonInvalidSpec, fmt.Sprintf("the child name %q is longer than 63 characters: use a shorter Migration or instance name", name)
		}
	}
	return "", ""
}

// reconcileProxyCopy creates the children of a sender or receiver and follows
// its Job to the end.
func (r *MigrationReconciler) reconcileProxyCopy(ctx context.Context, m, base *v1beta1.Migration, image string) (ctrl.Result, error) {
	job, err := r.proxyJob(ctx, m, proxyJobName(m))
	if err != nil {
		return ctrl.Result{}, err
	}
	done, ok := false, false
	if job != nil {
		done, ok = jobFinished(job)
	}
	r.setCondition(m, v1beta1.ConditionValidated, metav1.ConditionTrue, "SpecValid", "the proxy settings are valid")
	if m.Status.Proxy == nil {
		m.Status.Proxy = &v1beta1.ProxyStatus{}
	}
	m.Status.Proxy.SessionID = m.Spec.Proxy.Session.ID
	layout := manualProxyLayout(m.Spec.Proxy)

	// A finished Job needs no children: creating them again would start the writers again.
	if !done {
		ready, failure, err := r.ensureProxyChildren(ctx, m, image, layout)
		switch {
		case err != nil:
			return ctrl.Result{}, err
		case failure != "":
			return r.failProxyJob(ctx, m, base, failure)
		case !ready || job == nil:
			m.Status.Phase = v1beta1.PhaseValidating
			return ctrl.Result{RequeueAfter: pollInterval}, r.updateStatus(ctx, m, base)
		}
	}

	tail := r.jobLogTail(ctx, m.Namespace, job.Name, proxyLogTail)
	progress, lastLine := scanProxyLog(tail)
	if progress != nil {
		applyProxyProgress(m, progress, r.currentTime())
	}
	m.Status.JobName = job.Name
	if m.Status.StartedAt == nil {
		m.Status.StartedAt = &job.CreationTimestamp
	}
	switch {
	case !done:
		m.Status.Phase = v1beta1.PhaseCloning
		r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionFalse, "CloneRunning", "the proxy Job is running")
		// A pod that cannot start has no log, so its cause is reported here.
		m.Status.Proxy.LastError = r.podWaitDetail(ctx, m.Namespace, client.MatchingLabels{jobNameLabel: job.Name})
		return ctrl.Result{RequeueAfter: pollInterval}, r.updateStatus(ctx, m, base)
	case !ok:
		if lastLine == "" {
			lastLine = failureReason(job)
		}
		return r.failProxyJob(ctx, m, base, fmt.Sprintf("Job %s failed: %s", job.Name, lastLine))
	}
	if err := r.deleteProxyWriters(ctx, m, layout.Instances); err != nil {
		return ctrl.Result{}, err
	}
	const msg = "the proxy copy finished"
	now := metav1.NewTime(r.currentTime())
	m.Status.CompletedAt = &now
	m.Status.Phase = v1beta1.PhaseCompleted
	m.Status.Proxy.LastError = ""
	r.setCondition(m, v1beta1.ConditionCloneCompleted, metav1.ConditionTrue, "CloneSucceeded", msg)
	r.setCondition(m, v1beta1.ConditionComplete, metav1.ConditionTrue, "MigrationSucceeded", msg)
	r.Recorder.Eventf(m, nil, corev1.EventTypeNormal, "Completed", "Complete", msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

func (r *MigrationReconciler) failProxyJob(ctx context.Context, m, base *v1beta1.Migration, msg string) (ctrl.Result, error) {
	m.Status.Proxy.LastError = truncate(msg, maxDetailLen)
	r.fail(m, reasonProxyJobFailed, "Observe", msg)
	return ctrl.Result{}, r.updateStatus(ctx, m, base)
}

// proxyJob reads a child Job, or returns nil when it is absent. A Job of
// another owner is an error: its result must not end this Migration.
func (r *MigrationReconciler) proxyJob(ctx context.Context, m *v1beta1.Migration, name string) (*batchv1.Job, error) {
	job := &batchv1.Job{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: name}, job); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if !metav1.IsControlledBy(job, m) {
		return nil, fmt.Errorf("job %q exists but belongs to another owner", name)
	}
	return job, nil
}

// ensureProxyChildren creates what is missing. ready is false while a Job is
// new and has nothing to observe. failure names a writer Job that failed.
func (r *MigrationReconciler) ensureProxyChildren(
	ctx context.Context, m *v1beta1.Migration, image string, layout proxyLayout,
) (ready bool, failure string, err error) {
	p := m.Spec.Proxy
	if p.Link.Mode == v1beta1.ProxyLinkListen {
		if err := r.ensureProxyService(ctx, m, buildProxyLinkService(m)); err != nil {
			return false, "", err
		}
	}
	jobs := []*batchv1.Job{}
	if p.Role == v1beta1.ProxyRoleReceiver {
		for _, inst := range layout.Instances {
			if err := r.ensureProxyService(ctx, m, buildProxyWriterService(m, inst.Name)); err != nil {
				return false, "", err
			}
			jobs = append(jobs, buildProxyWriterJob(m, image, inst))
		}
	}
	jobs = append(jobs, buildProxyMainJob(m, image, layout))
	ready = true
	for _, want := range jobs {
		job, _, err := r.ensureJob(ctx, m, want.Name, func() (*batchv1.Job, error) { return want, nil })
		if err != nil {
			return false, "", err
		}
		if job == nil {
			ready = false
			continue
		}
		if !metav1.IsControlledBy(job, m) {
			return false, "", fmt.Errorf("job %q exists but belongs to another owner", job.Name)
		}
		// The head waits for its writers for a day, so a dead writer must end the run here.
		if done, ok := jobFinished(job); done && !ok && job.Name != proxyJobName(m) {
			return false, fmt.Sprintf("writer Job %s failed: %s", job.Name, failureReason(job)), nil
		}
	}
	return ready, "", nil
}

func (r *MigrationReconciler) ensureProxyService(ctx context.Context, m *v1beta1.Migration, svc *corev1.Service) error {
	if err := controllerutil.SetControllerReference(m, svc, r.Scheme); err != nil {
		return err
	}
	return r.createStrictlyOwned(ctx, m, svc)
}

// deleteProxyWriters removes the writers of a receiver: they hold the target
// volumes, and they serve until someone stops them.
func (r *MigrationReconciler) deleteProxyWriters(ctx context.Context, m *v1beta1.Migration, instances []v1beta1.ProxyInstance) error {
	if m.Spec.Proxy.Role != v1beta1.ProxyRoleReceiver {
		return nil
	}
	for _, inst := range instances {
		at := metav1.ObjectMeta{Namespace: m.Namespace, Name: proxyWriterName(m, inst.Name)}
		// Background: the default for a Job leaves its pod running.
		for _, obj := range []client.Object{&batchv1.Job{ObjectMeta: at}, &corev1.Service{ObjectMeta: at}} {
			if err := r.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				return err
			}
		}
	}
	return nil
}

// scanProxyLog returns the last progress line of a helper log, and its last
// other line, which is the error of a helper that failed.
func scanProxyLog(tail string) (progress *proxyProgress, lastLine string) {
	for line := range strings.Lines(tail) {
		line = strings.TrimSpace(line)
		p := &proxyProgress{}
		switch {
		case line == "":
		case strings.HasPrefix(line, "{") && json.Unmarshal([]byte(line), p) == nil && p.Role != "":
			progress = p
		default:
			lastLine = line
		}
	}
	return progress, lastLine
}

func applyProxyProgress(m *v1beta1.Migration, p *proxyProgress, at time.Time) {
	st := m.Status.Proxy
	st.Step = p.Step
	st.BytesTotal, st.BytesDone = p.BytesTotal, p.BytesDone
	st.ChunksTotal, st.ChunksDone = p.ChunksTotal, p.ChunksDone
	// A line of a new attempt has no manifest yet, and must not clear what an earlier line set.
	if p.SystemIdentifier != "" {
		st.SystemIdentifier = p.SystemIdentifier
	}
	if p.ClusterState != "" {
		st.ClusterState = p.ClusterState
	}
	observed := metav1.NewTime(at)
	m.Status.Progress = &v1beta1.CloneProgress{
		BytesTotal: resource.NewQuantity(p.BytesTotal, resource.BinarySI),
		BytesDone:  resource.NewQuantity(p.BytesDone, resource.BinarySI),
		ObservedAt: &observed,
	}
}
