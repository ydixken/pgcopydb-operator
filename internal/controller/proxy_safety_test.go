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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
)

// Each spec states what a session must never do to a database, so it fails on
// a build that can do it.
var _ = Describe("Proxy mode on a managed platform, what a session must never do", func() {
	ctx := context.Background()
	uid := string(testProxyClusterUID)

	create := func(m *v1beta1.Migration) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		DeferCleanup(removeProxyMigration, ctx, m.Name)
	}
	// once runs one reconcile, and returns the Migration or nil when it is gone.
	once := func(r *MigrationReconciler, name string) *v1beta1.Migration {
		GinkgoHelper()
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: testNS}})
		Expect(err).NotTo(HaveOccurred())
		m := &v1beta1.Migration{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: testNS}, m); err != nil {
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			return nil
		}
		return m
	}
	until := func(r *MigrationReconciler, name, step string) *v1beta1.Migration {
		GinkgoHelper()
		for range 16 {
			if m := once(r, name); m != nil && m.Status.Proxy != nil && m.Status.Proxy.Step == step {
				return m
			}
		}
		Fail(fmt.Sprintf("%s did not reach step %s: it is in %q", name, step, proxyStep(ctx, name)))
		return nil
	}
	approved := func(name, role string) *v1beta1.Migration {
		m := managedProxyMigration(name, role)
		a := &m.Spec.Proxy.Approvals
		a.Downtime, a.ReplicaLoss, a.StopTarget, a.DataLoss = uid, uid, uid, uid
		return m
	}
	It("runs no step of its own while another session holds the claim of the cluster object", func() {
		m := approved("sf-claim", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		f.info.Claim = testProxySession
		until(r, m.Name, proxyStepEmptyTarget)
		// A person removed the annotation while this session was at work, and another session took the cluster.
		f.info.Claim = "move-99"
		var got *v1beta1.Migration
		for range 2 {
			got = once(r, m.Name)
		}
		jobs, _ := proxyChildren(ctx, m.Name)
		Expect(jobs).To(BeEmpty(), "empty Jobs were created on the volumes of a cluster that session move-99 holds")
		c := expectCondition(got, conditionTargetEmptied, metav1.ConditionFalse, platform.ReasonClaimedByOtherSession)
		Expect(c.Message).To(And(ContainSubstring(`"move-99"`), ContainSubstring("only when no Migration of that session exists")))
		Expect(got.Status.Proxy.Claim).To(BeEmpty())

		f.info.Claim = testProxySession
		once(r, m.Name)
		jobs, _ = proxyChildren(ctx, m.Name)
		Expect(jobs).To(HaveLen(2), "the run goes on when the claim is its own again")
	})

	It("gives a connector the UID that the approvals name, and ends when a connector finds another object", func() {
		m := approved("sf-uid", v1beta1.ProxyRoleReceiver)
		create(m)
		f := newFakePlatform("PerconaPGCluster")
		r := managedReconciler(f)
		// seen is the UID fact that the connector of each pass got, with the step of that pass.
		var seen []string
		r.proxyTarget = func(m *v1beta1.Migration, d platform.Deps) (platform.Target, error) {
			f.name, f.deps = m.Name, d
			seen = append(seen, proxyStep(ctx, m.Name)+"="+d.Facts[platform.FactClusterUID])
			return f, nil
		}

		// A target that waits in validate can be created again: the next pass must take the new object.
		f.info.SystemIdentifier = ""
		for range 2 {
			expectRejected(once(r, m.Name), reasonClusterNotInitialized, false)
		}
		f.info.SystemIdentifier = testProxyOldSystem
		until(r, m.Name, proxyStepStopTarget)
		Expect(seen).To(Equal([]string{"=", proxyStepValidate + "=", proxyStepValidate + "=", proxyStepApproveStopTarget + "=" + uid}))

		f.errs["Stop"] = fmt.Errorf("%w: PerconaPGCluster default/sf-uid-db has uid 2, and this run started on uid 1", platform.ErrClusterReplaced)
		got := once(r, m.Name)
		expectRejected(got, reasonClusterReplaced, true)
		Expect(got.Status.Phase).To(Equal(v1beta1.PhaseFailed))
	})
})
