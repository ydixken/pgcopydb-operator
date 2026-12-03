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

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const holdUnclassified = "unclassified"

// Only fixed categories are emitted: scheduler and kubelet messages can contain
// node names and other private infrastructure details.
func holdWorkerReasons(message string) string {
	message = strings.ToLower(message)
	var reasons []string
	for _, entry := range []struct{ match, category string }{
		{"insufficient cpu", "insufficient-cpu"},
		{"insufficient memory", "insufficient-memory"},
		{"insufficient ephemeral-storage", "insufficient-ephemeral-storage"},
		{"too many pods", "too-many-pods"},
		{"taint", "taint"},
		{"node affinity", "node-affinity"},
		{"node selector", "node-affinity"},
		{"unbound immediate persistentvolumeclaims", "unbound-pvc"},
		{"volume node affinity", "volume-affinity"},
		{"multi-attach", "multi-attach"},
		{"mount", "mount"},
		{"exceeded quota", "quota"},
		{"admission webhook", "admission"},
		{"forbidden", "forbidden"},
	} {
		if strings.Contains(message, entry.match) && !slices.Contains(reasons, entry.category) {
			reasons = append(reasons, entry.category)
		}
	}
	if len(reasons) == 0 {
		return holdUnclassified
	}
	return strings.Join(reasons, ",")
}

func holdContainerState(state corev1.ContainerState) string {
	switch {
	case state.Running != nil:
		return "running"
	case state.Terminated != nil:
		return "terminated"
	case state.Waiting != nil:
		switch state.Waiting.Reason {
		case "ContainerCreating", "PodInitializing", "ErrImagePull", "ImagePullBackOff",
			"CrashLoopBackOff", "CreateContainerConfigError", "CreateContainerError":
			return state.Waiting.Reason
		default:
			return "waiting-other"
		}
	default:
		return "state-unreported"
	}
}

func holdWorkerDiagnostics(parent context.Context, c client.Client, namespace, job string) string {
	diagCtx, cancel := context.WithTimeout(parent, e2eCommandTimeout)
	defer cancel()
	var b strings.Builder
	workerJob := &batchv1.Job{}
	if err := c.Get(diagCtx, client.ObjectKey{Namespace: namespace, Name: job}, workerJob); err != nil {
		b.WriteString("worker job unavailable (get failed)\n")
	} else {
		fmt.Fprintf(&b, "worker job: succeeded=%d failed=%d active=%d\n",
			workerJob.Status.Succeeded, workerJob.Status.Failed, workerJob.Status.Active)
	}
	pods := &corev1.PodList{}
	if err := c.List(diagCtx, pods, client.InNamespace(namespace),
		client.MatchingLabels{batchv1.JobNameLabel: job}); err != nil {
		b.WriteString("worker pods unavailable (list failed)\n")
		return b.String()
	}
	fmt.Fprintf(&b, "worker pods: %d\n", len(pods.Items))
	events := &corev1.EventList{}
	if err := c.List(diagCtx, events, client.InNamespace(namespace)); err != nil {
		b.WriteString("worker events unavailable (list failed)\n")
	}
	for _, event := range events.Items {
		if workerJob.UID != "" && event.InvolvedObject.UID == workerJob.UID && event.Type == corev1.EventTypeWarning {
			fmt.Fprintf(&b, "job warning causes=%s\n", holdWorkerReasons(event.Message))
		}
	}
	for _, pod := range pods.Items {
		phase := holdUnclassified
		switch pod.Status.Phase {
		case corev1.PodPending, corev1.PodRunning, corev1.PodSucceeded, corev1.PodFailed, corev1.PodUnknown:
			phase = string(pod.Status.Phase)
		}
		fmt.Fprintf(&b, "phase=%s node-assigned=%t\n", phase, pod.Spec.NodeName != "")
		scheduled := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled {
				scheduled = true
				status := "status-unreported"
				if condition.Status == corev1.ConditionTrue || condition.Status == corev1.ConditionFalse {
					status = string(condition.Status)
				}
				fmt.Fprintf(&b, "scheduled=%s", status)
				if condition.Status != corev1.ConditionTrue {
					fmt.Fprintf(&b, " causes=%s", holdWorkerReasons(condition.Message))
				}
				b.WriteByte('\n')
			}
		}
		if !scheduled {
			b.WriteString("scheduled=not-reported\n")
		}
		for _, status := range append(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses...) {
			fmt.Fprintf(&b, "container=%s restarts=%d\n", holdContainerState(status.State), status.RestartCount)
		}
		for _, event := range events.Items {
			if pod.UID == "" || event.InvolvedObject.UID != pod.UID || event.Type != corev1.EventTypeWarning {
				continue
			}
			reason := holdUnclassified
			switch event.Reason {
			case "FailedScheduling", "FailedMount", "FailedAttachVolume", "Failed", "BackOff":
				reason = event.Reason
			}
			fmt.Fprintf(&b, "warning=%s causes=%s\n", reason, holdWorkerReasons(event.Message))
		}
	}
	return b.String()
}

func TestHoldWorkerDiagnostics(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	const namespace, job = "test", "migration-run-1"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "worker", UID: types.UID("worker-uid"),
			Labels: map[string]string{batchv1.JobNameLabel: job}},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Message: "0/3 nodes: 1 Insufficient memory, 2 node affinity. private-node"}},
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating", Message: "private-node"},
			}}},
		},
	}
	event := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: namespace, Name: "warning"},
		InvolvedObject: corev1.ObjectReference{UID: pod.UID},
		Type:           corev1.EventTypeWarning,
		Reason:         "FailedScheduling",
		Message:        "Insufficient memory on private-node",
	}
	workerJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace, Name: job, UID: types.UID("job-uid"),
	}}
	jobEvent := &corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "job-warning"},
		InvolvedObject: corev1.ObjectReference{UID: workerJob.UID}, Type: corev1.EventTypeWarning,
		Message: "exceeded quota private-node"}
	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(workerJob, pod, event, jobEvent).Build()
	got := holdWorkerDiagnostics(context.Background(), c, namespace, job)
	for _, want := range []string{"worker job: succeeded=0 failed=0 active=0", "job warning causes=quota",
		"worker pods: 1", "phase=Pending node-assigned=false",
		"scheduled=False causes=insufficient-memory,node-affinity", "container=ContainerCreating",
		"warning=FailedScheduling causes=insufficient-memory"} {
		if !strings.Contains(got, want) {
			t.Errorf("diagnostics missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "private-node") {
		t.Errorf("diagnostics leaked node name:\n%s", got)
	}
	if got := holdWorkerDiagnostics(context.Background(), c, namespace, "other-job"); got !=
		"worker job unavailable (get failed)\nworker pods: 0\n" {
		t.Errorf("unexpected diagnostics for missing worker: %q", got)
	}
}
