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
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

func proxyMigration() *v1beta1.Migration {
	m := validProxyMigration("m", v1beta1.ProxyRoleRelay)
	m.Namespace, m.Generation = "ns", 7
	return m
}

func TestReconcileProxyDispatchRejectsWithoutEffects(t *testing.T) {
	states := []struct {
		name string
		init func(*v1beta1.Migration)
	}{
		{"new", func(*v1beta1.Migration) {}},
		{"cloning", func(m *v1beta1.Migration) { m.Status.Phase = v1beta1.PhaseCloning }},
		{"suspended", func(m *v1beta1.Migration) { m.Spec.Suspend = true }},
		{"deleting", func(m *v1beta1.Migration) {
			now := metav1.Now()
			m.DeletionTimestamp, m.Finalizers = &now, []string{finalizerName}
		}},
		{"completed", func(m *v1beta1.Migration) {
			m.Status.Phase = v1beta1.PhaseCompleted
			meta.SetStatusCondition(&m.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionComplete, Status: metav1.ConditionTrue, Reason: "Succeeded",
			})
		}},
	}
	for _, state := range states {
		t.Run(state.name, func(t *testing.T) {
			m := proxyMigration()
			state.init(m)
			r := failingReconciler(t, interceptor.Funcs{}, m)
			stored := r.Client
			// The shared hooks let the Migration read through and fail every other call.
			installFailureHooks(t, r, engineDispatchNoEffects(t))
			r.APIReader = r.Client
			sentinel, progress, logs := &fakeSentinel{}, &fakeProgress{}, &fakeLogs{}
			r.Sentinel, r.Progress, r.Logs = sentinel, progress, logs
			for range 2 {
				res, err := r.Reconcile(context.Background(), migrationRequest(m))
				if err != nil || res != (ctrl.Result{}) {
					t.Fatalf("reconcile = %+v, %v, want a rejection without requeue", res, err)
				}
			}
			got := &v1beta1.Migration{}
			if err := stored.Get(context.Background(), client.ObjectKeyFromObject(m), got); err != nil {
				t.Fatal(err)
			}
			c := meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionValidated)
			if c == nil || c.Status != metav1.ConditionFalse || c.Reason != reasonUnsupportedMode ||
				c.Message != "proxy mode is not enabled in this operator" || c.ObservedGeneration != 7 {
				t.Errorf("Validated = %+v, want False/UnsupportedMode at generation 7", c)
			}
			if meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionFailed) != nil {
				t.Error("rejection set Failed, which can end a run that another install owns")
			}
			if got.Status.Phase != m.Status.Phase || got.Status.ObservedGeneration != 7 || got.Status.Proxy != nil ||
				len(got.Finalizers) != len(m.Finalizers) {
				t.Errorf("rejection changed phase, proxy status or finalizers: %+v", got)
			}
			if n := len(r.Recorder.(*events.FakeRecorder).Events); n != 1 {
				t.Errorf("%d events over two passes, want 1", n)
			}
			if sentinel.callCount() != 0 || progress.counts() != 0 || logs.calls != 0 {
				t.Error("rejected proxy Migration reached SQL, exec or logs")
			}
		})
	}
}

func TestReconcileProxyDispatchStatusFailure(t *testing.T) {
	m := proxyMigration()
	r := failingReconciler(t, failStatusPatch(), m)
	if _, err := r.Reconcile(context.Background(), migrationRequest(m)); !errors.Is(err, errBoom) {
		t.Fatalf("status failure = %v, want the patch failure", err)
	}
}

// A Migration without clone.mode, or with pgcopydb, never reaches reconcileProxy.
func TestReconcileProxyDispatchKeepsPGCopyDB(t *testing.T) {
	for _, mode := range []string{"", v1beta1.CloneModePGCopyDB} {
		t.Run(mode, func(t *testing.T) {
			m := passwordMigration()
			m.Spec.Clone.Mode = mode
			r := failingReconciler(t, interceptor.Funcs{}, m, completeJob(preflightJobName(m)))
			for range 2 {
				if _, err := r.Reconcile(context.Background(), migrationRequest(m)); err != nil {
					t.Fatal(err)
				}
			}
			got := &v1beta1.Migration{}
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(m), got); err != nil {
				t.Fatal(err)
			}
			if c := meta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionValidated); c != nil && c.Reason == reasonUnsupportedMode {
				t.Fatal("pgcopydb Migration was answered as proxy mode")
			}
			if got.Status.Attempts != 1 || got.Status.JobName != workerJob {
				t.Fatalf("pgcopydb dispatch did not start the worker: %+v", got.Status)
			}
		})
	}
}
