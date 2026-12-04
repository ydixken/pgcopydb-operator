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
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The fixture carries two foreign keys and the pair proves the mode does not
// stop at a schema boundary: public.orders.customer_id is nullable and in the
// same schema as its parent, audit.access_log.customer_id is NOT NULL and
// points across into public.customers.
//
// Each spec reads the source first and derives what the target must show, so a
// fixture that loses its foreign keys fails the spec instead of passing it with
// nothing to assert on.
//
// Not covered here: the SQLSTATE 42809 fallback, where PostgreSQL before 18
// refuses NOT VALID for a partitioned table and pgcopydb validates the key
// instead. The fixture's partitioned events table has no foreign key, and that
// path depends on the server major, which this suite does not choose. The
// fork's own matrix runs PostgreSQL 16 against 18 and covers it in both
// directions.
var _ = Describe("Foreign keys without the validation scan", func() {
	BeforeEach(resetMigrationPair)

	It("leaves every cloned foreign key NOT VALID and reports it", func() {
		name := "e2e-skip-fk-" + fmt.Sprint(time.Now().UnixNano())
		keys := expectSourceForeignKeys()
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{
			Skip: []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation},
		})
		create(m)
		reportResumedAttempts(m)

		By("expecting the operator to pass the flag, whatever the target shows below")
		waitWorkerRunning(name, 1)
		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-1"}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].Args).To(ContainElement("--skip-fk-validation"))

		completed := waitCompleted(name, nsE2E)

		By("asking the target, which is the only thing that answers for the target")
		Expect(psql(targetCluster, fkValidationStateSQL())).To(Equal(keys+"|"+keys),
			"foreign keys on the target: %s", psql(targetCluster, fkValidationDetailSQL()))

		By("expecting the condition, because compare schema cannot see any of this")
		expectConditionTrue(completed, v1beta1.ConditionForeignKeysUnvalidated)
		fk := completed.Status.ForeignKeysUnvalidated
		Expect(fk).NotTo(BeNil())
		Expect(fk.NotValid).To(BeNumerically(">=", 2), "both fixture foreign keys count")
		Expect(fk.Report).To(HaveSuffix("schema/fkeys-unvalidated.json"))
		Expect(fk.Attempt).To(Equal(completed.Status.Attempts))
		// The violation report belongs to the other mode and stays absent.
		Expect(completed.Status.ForeignKeysViolated).To(BeNil())
	})

	It("validates every cloned foreign key without the entry", func() {
		name := "e2e-keep-fk-" + fmt.Sprint(time.Now().UnixNano())
		keys := expectSourceForeignKeys()
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		create(m)
		reportResumedAttempts(m)

		waitWorkerRunning(name, 1)
		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-1"}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].Args).NotTo(ContainElement("--skip-fk-validation"))

		completed := waitCompleted(name, nsE2E)

		By("expecting the same foreign keys, validated")
		Expect(psql(targetCluster, fkValidationStateSQL())).To(Equal(keys+"|0"),
			"foreign keys on the target: %s", psql(targetCluster, fkValidationDetailSQL()))

		By("expecting no ForeignKeysUnvalidated condition, because nothing asked for it")
		Expect(apimeta.FindStatusCondition(completed.Status.Conditions, v1beta1.ConditionForeignKeysUnvalidated)).
			To(BeNil(), "the condition belongs to the skip entry alone")
		Expect(completed.Status.ForeignKeysUnvalidated).To(BeNil())
	})
})

// expectSourceForeignKeys returns how many foreign keys the fixture has on the
// source, and requires every one of them to be validated there. Without that
// the specs below would compare the target against nothing.
func expectSourceForeignKeys() string {
	GinkgoHelper()
	state := psql(sourceCluster, fkValidationStateSQL())
	count, notValid, ok := strings.Cut(state, "|")
	Expect(ok).To(BeTrue(), "unreadable foreign key state on the source: %q", state)
	Expect(notValid).To(Equal("0"),
		"the source fixture must carry validated foreign keys: %s", psql(sourceCluster, fkValidationDetailSQL()))
	Expect(count).To(MatchRegexp(`^[1-9][0-9]*$`),
		"the source fixture must carry foreign keys for this spec to prove anything")
	return count
}

// fkValidationStateSQL prints count|notValid over the fixture's foreign keys:
// how many there are, and how many of them are NOT VALID. Counting both ends
// pins every key rather than the worst one, so a run that skipped the scan for
// one key and not the others fails. An empty target prints 0|0, and the counts
// come from the source, which has at least one: a target that lost its foreign
// keys matches neither expectation.
func fkValidationStateSQL() string {
	return "SELECT count(*) || '|' || count(*) FILTER (WHERE NOT k.convalidated)" +
		" FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid" +
		" JOIN pg_namespace n ON n.oid = c.relnamespace" +
		" WHERE k.contype = 'f' AND n.nspname IN ('public', 'audit')"
}

// fkValidationDetailSQL names each of them, so a mismatch reports the
// constraint rather than a count.
func fkValidationDetailSQL() string {
	return "SELECT coalesce(string_agg(n.nspname || '.' || c.relname || '.' || k.conname ||" +
		" '=' || k.convalidated, ', ' ORDER BY n.nspname, c.relname, k.conname), 'none')" +
		" FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid" +
		" JOIN pg_namespace n ON n.oid = c.relnamespace" +
		" WHERE k.contype = 'f' AND n.nspname IN ('public', 'audit')"
}
