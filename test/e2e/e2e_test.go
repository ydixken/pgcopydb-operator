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
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

const (
	sourceKey          = "source"
	targetKey          = "target"
	compareSchemaCheck = "schema"
	compareDataCheck   = "data"
)

// Placement is configuration, and configuration that stops working fails
// silently: the suite would still pass on a single node, just slower and over
// loopback instead of the wire. Deliberately its own container rather than a
// spec inside the Ordered one below: a failure in an Ordered container skips
// every spec after it, and a check on where pods landed must never be able to
// take the functional suite down with it. Unlabeled on purpose, so it runs in
// every CNPG-mode functional run and never under task e2e:chaos, which deletes instance
// pods deliberately.
var _ = Describe("Fixture placement", func() {
	BeforeEach(requireCNPGFixtures)
	// The binding check. It reads what was rendered onto the pods rather than
	// where they ended up, which makes it namespaced (so it runs under the
	// confined CI identity, never skipped) and deterministic (no scheduler in
	// the loop). Drop the requests or the affinity block and this fails at
	// once. The node-count spec below would not notice: CNPG defaults to a
	// preferred hostname anti-affinity on its own, so the fixtures would still
	// spread and that spec would still pass.
	It("configures every fixture pod with anti-affinity and resource requests", func() {
		for _, cluster := range []string{sourceCluster, targetCluster} {
			for _, pod := range instancePods(cluster) {
				Expect(spreadsOverHostname(&pod.Spec)).To(BeTrue(),
					"an instance of CNPG cluster %s carries no preferred hostname"+
						" anti-affinity, so its instances may share a node", cluster)
				Expect(requestsCPUAndMemory(&pod.Spec)).To(BeTrue(),
					"an instance of CNPG cluster %s requests no cpu or memory, so the"+
						" scheduler cannot see it and every pod scores the same node highest", cluster)
			}
		}
		// WAL shares the data volume, so a max_wal_size that does not follow
		// the tier eats the space the restore needs. A quarter is the line:
		// walMaxSize targets a fifth, and anything approaching half means the
		// value was hardcoded for a bigger fixture than this one.
		for _, cluster := range []string{sourceCluster, targetCluster} {
			wal, volume := walHeadroom(cluster)
			Expect(wal*4 <= volume).To(BeTrue(),
				"CNPG cluster %s allows %dMB of WAL on a %dMB volume, leaving too little"+
					" for the data being loaded", cluster, wal>>20, volume>>20)
		}

		seed := seedPod()
		Expect(spreadsOverHostname(&seed.Spec)).To(BeTrue(),
			"the seed worker carries no anti-affinity away from the fixture primaries")
		Expect(requestsCPUAndMemory(&seed.Spec)).To(BeTrue(),
			"the seed worker requests no cpu or memory")
	})

	// The outcome check, and only a sanity check: it proves the cluster is
	// shaped the way the fixtures assume, not that this suite configured
	// anything. At least, never exactly: the node set is read now while the
	// pods were placed in BeforeSuite, so a node cordoned or gone NotReady in
	// between lowers the expectation without moving a single pod.
	It("spreads each CNPG fixture across as many nodes as the cluster has", func() {
		usable := schedulableNodes()
		if usable == 0 {
			Skip("this identity is confined to the fixture namespaces and may not list" +
				" nodes, so the expected spread cannot be computed here; task e2e checks it")
		}
		want := min(usable, cnpgInstances)
		for _, cluster := range []string{sourceCluster, targetCluster} {
			// Compare counts, never the slice. This repository is public and
			// its CI logs are public with it, and a failed matcher would print
			// the node names it matched against.
			got := len(instanceNodes(cluster))
			Expect(got).To(BeNumerically(">=", want),
				"CNPG cluster %s occupies %d nodes, want at least %d: instances are"+
					" co-located and the migration never leaves the node", cluster, got, want)
		}
	})
})

// The clone chain runs in order on one pair: the filter spec re-clones with
// dropIfExists onto the target the fresh clone populated.
// Every other Migration scenario stands alone in the containers below, so a
// failure here skips two specs, not the whole set. In a parallel run the
// longest units carry a SpecPriority so they start first and none of them
// starts last; the chain cannot be split, so its tier covers its whole length.
var _ = Describe("Migration", Ordered, SpecPriority(2), func() {
	// Ginkgo randomizes top-level container order per seed, so another
	// container may have populated the target or may still be dropping its
	// replication state; restore the clean slate the specs assume.
	BeforeAll(func() {
		Eventually(sourceSlotCount, 2*time.Minute, 2*time.Second).Should(Equal("0"),
			"pgcopydb replication slot left on the source by an earlier container")
		Eventually(targetOriginCount, 2*time.Minute, 2*time.Second).Should(Equal("0"),
			"pgcopydb replication origin left on the target by an earlier container")
		resetTargetObjects()
	})

	It("completes a fresh clone with matching rows and sequences", func() {
		By("accepting a selected source extension available but not installed on the target")
		Expect(psql(sourceCluster, "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'citext')")).To(Equal("t"))
		Expect(psql(targetCluster, "SELECT EXISTS (SELECT FROM pg_available_extensions "+
			"WHERE name = 'citext' AND default_version IS NOT NULL) AND NOT EXISTS "+
			"(SELECT FROM pg_extension WHERE extname = 'citext')")).To(Equal("t"))
		create(newMigration("e2e-fresh", nsE2E, v1beta1.CloneOptions{}))
		m := waitCompleted("e2e-fresh", nsE2E)
		Expect(m.Status.Attempts).To(Equal(int32(1)))
		Expect(psql(targetCluster, "SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'citext')")).To(Equal("t"))

		// The only clone in the suite that configures nothing, so it is the
		// one that exercises whatever the operator decided on the user's
		// behalf. Report what it cost rather than assert on it: a threshold
		// here would be a throughput assertion on a shared cluster, which is a
		// flake. Reported, two runs can be compared; asserted, neither can.
		reportCloneRate(m)

		By("checking the seeded source matches the scale-derived expectations")
		Expect(seedTableCounts(sourceCluster)).To(Equal(expectedSeedCounts()),
			"source row counts do not match the scale formula; seed and suite disagree")
		Expect(largeObjectCount(sourceCluster)).To(Equal(fmt.Sprint(scaled(40))))

		By("comparing table groups, matview, large objects, and sequences on both sides")
		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))
		Expect(matviewState(targetCluster)).To(Equal(matviewState(sourceCluster)),
			"materialized view not repopulated identically on the target")
		Expect(largeObjectCount(targetCluster)).To(Equal(largeObjectCount(sourceCluster)))
		Expect(sequenceValues(targetCluster)).To(Equal(sequenceValues(sourceCluster)))
	})

	It("excludes filtered schemas from the clone", func() {
		// The filtered dump carries no DROP for excluded objects, so the audit
		// schema left by the previous scenario must go by hand for the
		// absence check to mean anything.
		By("dropping the audit schema on the target")
		psql(targetCluster, "DROP SCHEMA IF EXISTS audit CASCADE")

		create(newMigration("e2e-filters", nsE2E, v1beta1.CloneOptions{
			DropIfExists: true,
			Filters:      &v1beta1.Filters{ExcludeSchemas: []string{"audit"}},
		}))
		m := waitCompleted("e2e-filters", nsE2E)
		Expect(m.Status.Attempts).To(Equal(int32(1)))

		By("checking audit stayed away while public tables arrived")
		Expect(psql(targetCluster, "SELECT to_regclass('audit.events') IS NULL")).To(Equal("t"))
		Expect(psql(targetCluster, "SELECT count(*) FROM customers")).To(Equal(fmt.Sprint(scaled(50000))))
		Expect(psql(targetCluster, "SELECT count(*) FROM orders")).To(Equal(fmt.Sprint(scaled(200000))))
	})
})

// resetMigrationPair gives a Migration spec the clean slate it needs on the
// process's own pair.
func resetMigrationPair() {
	Eventually(sourceSlotCount, 2*time.Minute, 2*time.Second).Should(Equal("0"),
		"pgcopydb replication slot left on the source by an earlier spec")
	Eventually(targetOriginCount, 2*time.Minute, 2*time.Second).Should(Equal("0"),
		"pgcopydb replication origin left on the target by an earlier spec")
	resetTargetObjects()
	// The rights specs restore what they revoke; this makes sure a missed
	// restore cannot fail an unrelated follow spec on the same pair.
	ensureFollowPrivileges()
}

// The two longest Migration specs get their own container, because a
// container's highest SpecPriority moves every spec in it. Same text as the
// containers around it, so the spec names do not change.
var _ = Describe("Migration", SpecPriority(3), func() {
	BeforeEach(resetMigrationPair)

	// Each follow scenario asserts the source is free of pgcopydb replication
	// slots when it finishes, and the next one on the same pair relies on that
	// clean slate for its own slot counting.
	It("holds early Manual approval until a paused backlog catches up", earlyManualCutover)

	It("loses no committed transaction when the source is written throughout", func() {
		const name = "e2e-follow-load"
		const marker = "live-load"

		// CaughtUp proves the stream was consumed, not that the data matches:
		// the lag converges the same whether the apply process changed
		// anything or not. Data verification proves equality instead of
		// inferring it from the lag.
		mig := newFollowMigration(name, v1beta1.CutoverManual)
		mig.Spec.Verification = &v1beta1.VerificationOptions{Data: true}

		By("writing to the source continuously, starting before the base copy")
		w := startLiveWriter(marker)
		// A writer that outlives this spec corrupts every later spec on this pair.
		DeferCleanup(func() {
			_, _ = w.stop()
			if CurrentSpecReport().Failed() {
				AddReportEntry("live writer after stop", w.diagnostics().String(), ReportEntryVisibilityFailureOrVerbose)
			}
		})
		create(mig)

		By("waiting for streaming with the source still moving")
		waitFollowStreaming(name)

		By("verifying status.replication fills in from the sentinel")
		m := &v1beta1.Migration{}
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
			rep := m.Status.Replication
			g.Expect(rep).NotTo(BeNil(), "status.replication not populated yet")
			g.Expect(rep.WriteLSN).NotTo(BeEmpty(), "writeLSN empty")
			g.Expect(rep.ReplayLSN).NotTo(BeEmpty(), "replayLSN empty")
			g.Expect(rep.LagBytes).NotTo(BeNil(), "lagBytes absent")
		}, 3*time.Minute, 2*time.Second).Should(Succeed())

		// Stop before approval, not at it: cutover freezes the source, and
		// the row compare below only means something once nothing can write
		// after it.
		By("stopping the writer, so the source is quiescent from the freeze onward")
		last, err := w.stop()
		Expect(publicationRetryProbeError(err)).NotTo(HaveOccurred(),
			"the live writer failed; see the live writer diagnostic report for final marker availability")
		Expect(last).To(BeNumerically(">", 100),
			"the writer committed only %d rows, too few to exercise a migration under load", last)
		sourceLast := psql(sourceCluster, liveMarkerQuery(marker))
		Expect(fmt.Sprint(last)).To(Equal(sourceLast),
			"writer returned marker %d but the source reports %s for %q", last, sourceLast, marker)

		By("waiting for CutoverPending (caught up, Manual gate holds)")
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseCutoverPending)

		approveCutover(name)
		// A follow migration with data verification can run two whole
		// compares, the drain's fallback and the one Verifying does, so
		// this spec gets the follow budget, not the clone one.
		logs := map[string]jobPodLog{}
		m = waitCompletedCapturing(mig, followTimeout, logs, name+"-verify")
		expectSingleAttempt(m)
		expectConditionTrue(m, v1beta1.ConditionVerified)
		expectConditionTrue(m, v1beta1.ConditionCutoverComplete)
		expectCleanupSucceeded(name)
		verifyLog, err := succeededJobLog(logs, name+"-verify")
		Expect(err).NotTo(HaveOccurred())
		expectDrainProgress(m, verifyLog)
		expectFinalProgress(m, v1beta1.VerificationProgressData, name+"-compare-"+compareDataCheck)

		By("checking every committed row arrived, with no gaps")
		// last is the source maximum after the psql child exits. Keep the count
		// comparison to prove every row for this marker reached the target.
		srcRows := psql(sourceCluster, fmt.Sprintf(
			"SELECT count(*) FROM orders WHERE note LIKE '%s-%%'", marker))
		Expect(psql(targetCluster, fmt.Sprintf(
			"SELECT count(*) FROM orders WHERE note LIKE '%s-%%'", marker))).To(Equal(srcRows),
			func() string { return writeLoadDiagnosis(marker, last, srcRows) })

		firstGap := psql(targetCluster, fmt.Sprintf(
			"SELECT coalesce(min(g), 0) FROM generate_series(1, %d) g"+
				" WHERE NOT EXISTS (SELECT 1 FROM orders WHERE note = '%s-' || g)", last, marker))
		Expect(firstGap).To(Equal("0"),
			"target is missing row %s of %d: a gap proves a lost transaction, not a slow one", firstGap, last)

		By("comparing all orders and sequences after cutover")
		srcOrders := psql(sourceCluster, "SELECT count(*) FROM orders")
		Expect(psql(targetCluster, "SELECT count(*) FROM orders")).To(Equal(srcOrders),
			"target orders count differs from source after cutover")
		Expect(sequenceValues(targetCluster)).To(Equal(sequenceValues(sourceCluster)))

		Eventually(sourceSlotCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"replication slot leaked on the source by the write-load cutover")
		Eventually(targetOriginCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"pgcopydb replication origin leaked on the target by the write-load cutover")

		By("restoring the fixture for the specs that follow")
		psql(sourceCluster, fmt.Sprintf("DELETE FROM orders WHERE note LIKE '%s-%%'", marker))
		psql(targetCluster, fmt.Sprintf("DELETE FROM orders WHERE note LIKE '%s-%%'", marker))
	})
})

// Same text as the chain above, so the spec names do not change. Each spec
// here runs on whichever process is free, against that process's own pair,
// in any order: the BeforeEach gives it the clean slate it needs.
var _ = Describe("Migration", func() {
	BeforeEach(resetMigrationPair)

	It("cuts over an empty database and verifies its data", func() {
		requireCNPGFixtures()
		db := fmt.Sprintf("e2e_empty_%d", time.Now().UnixNano())
		name := "e2e-empty-database"
		DeferCleanup(func() {
			deleteMigration(name)
			for _, cluster := range []string{sourceCluster, targetCluster} {
				psqlDB(cluster, postgresContainer, "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)")
			}
		})
		for _, cluster := range []string{sourceCluster, targetCluster} {
			psqlDB(cluster, postgresContainer,
				"CREATE DATABASE "+db+" OWNER "+sqlIdent(appRole(cluster))+" TEMPLATE template0")
		}
		// The origin function grants are per-database; the source needs only the role-wide REPLICATION.
		grantTargetFollowPrivileges(db)
		m := newFollowMigration(name, v1beta1.CutoverManual)
		m.Spec.Source.Database = db
		m.Spec.Target.Database = db
		m.Spec.Verification = &v1beta1.VerificationOptions{Data: true}
		create(m)
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseCutoverPending)
		approveCutover(name)
		logs := map[string]jobPodLog{}
		done := waitCompletedCapturing(m, migrationTimeout, logs, name+"-compare-"+compareDataCheck)
		expectConditionTrue(done, v1beta1.ConditionCutoverComplete)
		expectConditionTrue(done, v1beta1.ConditionVerified)
		Expect(succeededJobLog(logs, name+"-compare-"+compareDataCheck)).To(ContainSubstring("empty databases verified"))
		Expect(sourceSlotCount()).To(Equal("0"))
		Expect(targetOriginCount()).To(Equal("0"))
	})

	// Extension filters alone leave pgcopydb's work-dir catalog marked as
	// unfiltered, and pgcopydb then refuses the compares in that directory.
	It("verifies a clone whose filters exclude only an extension", func() {
		requireCNPGFixtures()
		db := fmt.Sprintf("e2e_extfilter_%d", time.Now().UnixNano())
		name := "e2e-extension-filters"
		DeferCleanup(func() {
			deleteMigration(name)
			for _, cluster := range []string{sourceCluster, targetCluster} {
				psqlDB(cluster, postgresContainer, "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)")
			}
		})
		for _, cluster := range []string{sourceCluster, targetCluster} {
			psqlDB(cluster, postgresContainer,
				"CREATE DATABASE "+db+" OWNER "+sqlIdent(appRole(cluster))+" TEMPLATE template0")
		}
		psqlDB(sourceCluster, db, "CREATE EXTENSION pg_trgm; "+
			"CREATE TABLE ext_rows (id int PRIMARY KEY, v text); "+
			"INSERT INTO ext_rows SELECT g, md5(g::text) FROM generate_series(1, 1000) g; "+
			"ALTER TABLE ext_rows OWNER TO "+sqlIdent(appRole(sourceCluster)))
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{
			Filters: &v1beta1.Filters{ExcludeExtensions: []string{"pg_trgm"}},
		})
		m.Spec.Source.Database = db
		m.Spec.Target.Database = db
		m.Spec.Verification = &v1beta1.VerificationOptions{Schema: true, Data: true}
		create(m)
		done := waitCompleted(name, nsE2E)
		expectConditionTrue(done, v1beta1.ConditionVerified)
		Expect(psqlDB(targetCluster, db, "SELECT count(*) FROM ext_rows")).To(Equal("1000"))
		Expect(psqlDB(targetCluster, db, "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'")).To(Equal("0"))
	})

	// The foreign key step validates the keys that the skip left NOT VALID
	// while the migration streams, and the cutover gate opens only after it.
	It("validates the foreign keys before a manual cutover", func() {
		requireCNPGFixtures()
		db := fmt.Sprintf("e2e_fkstep_%d", time.Now().UnixNano())
		name := "e2e-foreign-key-step"
		DeferCleanup(func() {
			deleteMigration(name)
			for _, cluster := range []string{sourceCluster, targetCluster} {
				psqlDB(cluster, postgresContainer, "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)")
			}
		})
		for _, cluster := range []string{sourceCluster, targetCluster} {
			psqlDB(cluster, postgresContainer,
				"CREATE DATABASE "+db+" OWNER "+sqlIdent(appRole(cluster))+" TEMPLATE template0")
		}
		// EXECUTE on the replication origin functions is granted per database,
		// so the fresh target database needs what the follow preflight checks.
		psqlDB(targetCluster, db, "DO $grant$ DECLARE f regprocedure; BEGIN "+
			"FOR f IN SELECT p.oid::regprocedure FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "+
			"WHERE n.nspname = 'pg_catalog' AND p.proname IN ('pg_replication_origin_oid', 'pg_replication_origin_create', "+
			"'pg_replication_origin_drop', 'pg_replication_origin_session_setup', 'pg_replication_origin_xact_setup', "+
			"'pg_replication_origin_advance', 'pg_replication_origin_progress') LOOP "+
			"EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, "+sqlLiteral(appRole(targetCluster))+"); "+
			"END LOOP; END $grant$")
		owner := sqlIdent(appRole(sourceCluster))
		psqlDB(sourceCluster, db, "CREATE TABLE fk_ref (id int PRIMARY KEY); "+
			"CREATE TABLE fk_child (id int PRIMARY KEY, ref_id int REFERENCES fk_ref (id)); "+
			"INSERT INTO fk_ref SELECT g FROM generate_series(1, 1000) g; "+
			"INSERT INTO fk_child SELECT g, g FROM generate_series(1, 1000) g; "+
			"ALTER TABLE fk_ref OWNER TO "+owner+"; ALTER TABLE fk_child OWNER TO "+owner)
		m := newFollowMigration(name, v1beta1.CutoverManual)
		m.Spec.Source.Database = db
		m.Spec.Target.Database = db
		m.Spec.Clone.Skip = []v1beta1.SkipOption{v1beta1.SkipForeignKeyValidation}
		m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
		create(m)

		pending := waitPhase(name, nsE2E, lagConvergeTimeout, v1beta1.PhaseCutoverPending)
		expectConditionTrue(pending, v1beta1.ConditionForeignKeysReady)
		Expect(pending.Status.ForeignKeyStep).NotTo(BeNil())
		Expect(pending.Status.ForeignKeyStep.Validated).To(Equal(int32(1)))
		Expect(psqlDB(targetCluster, db,
			"SELECT bool_and(convalidated) FROM pg_constraint WHERE contype = 'f'")).To(Equal("t"))

		approveCutover(name)
		waitCompleted(name, nsE2E)
	})

	// Labelled flaky, not skipped: it fails about three runs in four at
	// E2E_SCALE=0.1 (see issue 88), which is often enough to stop every
	// automated release, and it still passes reliably enough by hand to be
	// worth keeping. CI filters the label out; task e2e does not.
	It("resumes with a second attempt after the runner pod dies", Label("flaky"), func() {
		create(newMigration("e2e-resume", nsE2E, v1beta1.CloneOptions{DropIfExists: true}))

		// A Running attempt-1 pod means the Migration is mid-clone; poll fast
		// because the whole clone only takes about a minute.
		By("waiting for the attempt-1 runner pod to run")
		var pod corev1.Pod
		Eventually(func(g Gomega) {
			pods := &corev1.PodList{}
			g.Expect(k8sClient.List(ctx, pods, client.InNamespace(nsE2E), client.MatchingLabels{
				"pgcopydb-operator.io/migration": "e2e-resume",
				"batch.kubernetes.io/job-name":   "e2e-resume-run-1",
			})).To(Succeed())
			g.Expect(pods.Items).NotTo(BeEmpty(), "attempt-1 pod not created yet")
			pod = pods.Items[0]
			g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
		}, 2*time.Minute, 250*time.Millisecond).Should(Succeed())

		// Kill the pod, not the Job: the Job has backoffLimit 0 and fails,
		// and the operator owns the retry.
		By("killing the runner pod")
		Expect(k8sClient.Delete(ctx, &pod, client.GracePeriodSeconds(1))).To(Succeed())

		m := waitCompleted("e2e-resume", nsE2E)
		Expect(m.Status.Attempts).To(BeNumerically(">=", int32(2)))

		By("checking attempt 2 ran with --resume")
		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: "e2e-resume-run-2"}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].Args).To(ContainElement("--resume"))

		Expect(rowCounts(targetCluster)).To(Equal(rowCounts(sourceCluster)))
	})

	It("clones across namespaces using local secrets and remote hosts", func() {
		// Stand-in for cross-cluster: the Migration and its secrets live in
		// one namespace, the databases are reached by service DNS in another.
		// Both sides may share one Secret under different keys, so copySecret merges.
		By("copying the app passwords into " + nsX)
		for _, cluster := range []string{sourceCluster, targetCluster} {
			ref := e2eConn(cluster).PasswordSecretRef
			copySecret(nsX, ref.Name, ref.Key, appPassword(cluster))
		}

		// One plain table is enough: the subject is reaching the databases
		// from another namespace, and the fresh clone already covers the data.
		create(newMigration("e2e-xns", nsX, v1beta1.CloneOptions{
			DropIfExists: true,
			Filters:      &v1beta1.Filters{IncludeOnlyTables: []string{"public.customers"}},
		}))
		waitCompleted("e2e-xns", nsX)
	})

	It("rejects a spec with both uriSecretRef and inline host", func() {
		m := newMigration("e2e-invalid", nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source.URISecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "does-not-matter"},
			Key:                  "uri",
		}
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred(), "CEL validation should reject uriSecretRef combined with host")
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected an Invalid API error, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("set exactly one of secretRef, uriSecretRef"))

		By("rejecting secretRef combined with inline host the same way")
		m = newMigration("e2e-invalid", nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source.SecretRef = &v1beta1.ConnectionSecret{Name: "does-not-matter"}
		err = k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred(), "CEL validation should reject secretRef combined with host")
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected an Invalid API error, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("set exactly one of secretRef, uriSecretRef"))
	})

	It("rejects synchronousCommit on the source or beside a target uriSecretRef, "+
		"and lets only it change on the target", func() {
		const invalid, name = "e2e-sync-commit-invalid", "e2e-sync-commit-cel"
		// Nothing is left behind unless a create wrongly succeeds.
		DeferCleanup(func() {
			deleteMigration(invalid)
			deleteMigration(name)
		})
		m := newMigration(invalid, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source.SynchronousCommit = v1beta1.SynchronousCommitLocal
		err := k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred(), "CEL validation should reject synchronousCommit on the source")
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected an Invalid API error, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("synchronousCommit applies to the target only"))

		By("rejecting synchronousCommit beside a target uriSecretRef")
		m = newMigration(invalid, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Target = v1beta1.PostgresConnection{
			URISecretRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: invalid},
				Key:                  "uri",
			},
			SynchronousCommit: v1beta1.SynchronousCommitLocal,
		}
		err = k8sClient.Create(ctx, m)
		Expect(err).To(HaveOccurred(), "CEL validation should reject synchronousCommit with a target uriSecretRef")
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected an Invalid API error, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("synchronousCommit cannot be combined with uriSecretRef: " +
			"the operator never reads that Secret, so it cannot add the option; use secretRef or the inline fields"))

		By("changing only synchronousCommit on a suspended Migration's target")
		// Suspended from the start, so no Job runs against the fixtures.
		m = newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Suspend = true
		Expect(k8sClient.Create(ctx, m)).To(Succeed())
		// A merge patch carries no resourceVersion, so status writes cannot conflict with it.
		patchTarget := func(change func(*v1beta1.PostgresConnection)) error {
			GinkgoHelper()
			cur := &v1beta1.Migration{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, cur)).To(Succeed())
			patch := client.MergeFrom(cur.DeepCopy())
			change(&cur.Spec.Target)
			return k8sClient.Patch(ctx, cur, patch)
		}
		Expect(patchTarget(func(t *v1beta1.PostgresConnection) {
			t.SynchronousCommit = v1beta1.SynchronousCommitLocal
		})).To(Succeed())
		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, got)).To(Succeed())
		Expect(got.Spec.Target.SynchronousCommit).To(Equal(v1beta1.SynchronousCommitLocal))

		By("rejecting a change to any other target field")
		err = patchTarget(func(t *v1beta1.PostgresConnection) { t.Host = "elsewhere.example.com" })
		Expect(err).To(HaveOccurred(), "CEL validation should keep target.host immutable")
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected an Invalid API error, got: %v", err)
		Expect(err.Error()).To(ContainSubstring("target is immutable except synchronousCommit"))
	})

	It("clones with uriSecretRef connections built from the app credentials", func() {
		const uriSecretName = "e2e-uris"
		By("building libpq URIs from the app credentials and storing them in one Secret")
		data := map[string][]byte{}
		for key, cluster := range map[string]string{sourceKey: sourceCluster, targetKey: targetCluster} {
			data[key] = []byte(appURL(cluster, appPassword(cluster)))
		}
		uriSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: nsE2E, Name: uriSecretName}}
		_, err := controllerutil.CreateOrUpdate(ctx, k8sClient, uriSecret, func() error {
			uriSecret.Data = data
			return nil
		})
		Expect(err).NotTo(HaveOccurred(), "failed to store the URI secret")

		m := newMigration("e2e-uri", nsE2E, v1beta1.CloneOptions{DropIfExists: true})
		m.Spec.Source = v1beta1.PostgresConnection{URISecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: uriSecretName}, Key: sourceKey}}
		m.Spec.Target = v1beta1.PostgresConnection{URISecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: uriSecretName}, Key: "target"}}
		create(m)
		waitCompleted("e2e-uri", nsE2E)

		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))
	})

	It("clones with connection details from a single Secret", func() {
		requirePlainSecretRefNames()
		const name = "e2e-details"
		By("packing the app credentials into per-side detail Secrets")
		// Source uses the convention keys with DB holding a password-free URI
		// (the authoritative-URI branch); target remaps the keys and composes
		// from parts, portless on 5432 to exercise the default.
		tgt := e2eConn(targetCluster)
		tgtHost := tgt.Host
		if tgt.Port != 0 && tgt.Port != 5432 {
			tgtHost = net.JoinHostPort(tgt.Host, strconv.Itoa(int(tgt.Port)))
		}
		details := map[string]map[string][]byte{
			name + "-source": {
				"DB": []byte(appURL(sourceCluster, nil)),
				"PW": appPassword(sourceCluster),
			},
			name + "-target": {
				"db":   []byte(tgt.Database),
				"pw":   appPassword(targetCluster),
				"host": []byte(tgtHost),
				"role": []byte(tgt.Username),
			},
		}
		for secName, data := range details {
			sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: nsE2E, Name: secName}}
			_, err := controllerutil.CreateOrUpdate(ctx, k8sClient, sec, func() error {
				sec.Data = data
				return nil
			})
			Expect(err).NotTo(HaveOccurred(), "failed to store the detail secret %s", secName)
		}

		m := newMigration(name, nsE2E, v1beta1.CloneOptions{DropIfExists: true})
		m.Spec.Source = v1beta1.PostgresConnection{
			SecretRef: &v1beta1.ConnectionSecret{Name: name + "-source"},
		}
		m.Spec.Target = v1beta1.PostgresConnection{
			SecretRef: &v1beta1.ConnectionSecret{
				Name: name + "-target",
				Keys: &v1beta1.ConnectionSecretKeys{Database: "db", Password: "pw", URL: "host", Username: "role"},
			},
			SSLMode: tgt.SSLMode,
		}
		m.Spec.Verification = &v1beta1.VerificationOptions{Schema: true, Data: true}
		create(m)

		// The data compare re-reads every table on both sides, so this
		// scenario gets the follow budget, not the clone one.
		m = waitPhase(name, nsE2E, followTimeout, v1beta1.PhaseCompleted)
		expectConditionTrue(m, v1beta1.ConditionVerified)
		expectFinalProgress(m, v1beta1.VerificationProgressData, name+"-compare-"+compareDataCheck)

		By("checking both compare Jobs succeeded")
		for _, check := range []string{compareSchemaCheck, compareDataCheck} {
			job := &batchv1.Job{}
			Expect(k8sClient.Get(ctx,
				client.ObjectKey{Namespace: nsE2E, Name: name + "-compare-" + check}, job)).To(Succeed())
			Expect(job.Status.Succeeded).To(BeNumerically(">=", 1),
				"compare %s Job did not succeed", check)
		}

		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))
	})

	It("fails preflight fast on wrong credentials", func() {
		const name = "e2e-badpw"
		DeferCleanup(func() { deleteMigration(name) })

		By("pointing the source at a Secret holding a wrong password")
		copySecret(nsE2E, name, passwordKey, []byte("not-the-password"))
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source.PasswordSecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
			Key:                  passwordKey,
		}
		create(m)

		By("waiting for the connectivity tier to fail the Migration before any attempt")
		failed := waitFailed(name, "PreflightFailed")
		msg := failureMessage(failed)
		Expect(msg).To(ContainSubstring("cannot connect to the source database"))
		// A stopwatch here would time the node's warmth and the image pull,
		// not the ladder. The log tail the condition carries measures the
		// thing itself: an auth failure repeated on the second probe ends it
		// after one retry, where the six-probe ladder would leave five.
		Expect(strings.Count(msg, "retry: source connectivity attempt")).To(BeNumerically("<=", 1),
			"the connectivity ladder was walked instead of ending on the repeated auth failure:\n%s", msg)
		Expect(failed.Status.Attempts).To(Equal(int32(0)), "a worker attempt started despite the failed preflight")
		err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-1"}, &batchv1.Job{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "worker Job exists despite the failed preflight")
	})

	It("surfaces why the preflight cannot start", func() {
		const name = "e2e-ghost"
		DeferCleanup(func() { deleteMigration(name) })

		By("referencing a connection Secret that does not exist")
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source = v1beta1.PostgresConnection{
			SecretRef: &v1beta1.ConnectionSecret{Name: name + "-missing"},
		}
		create(m)

		By("waiting for the gate to report the pod-level reason on the Validated condition")
		Eventually(func(g Gomega) {
			cur := &v1beta1.Migration{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, cur)).To(Succeed())
			c := apimeta.FindStatusCondition(cur.Status.Conditions, v1beta1.ConditionValidated)
			g.Expect(c).NotTo(BeNil(), "Validated condition missing")
			g.Expect(c.Status).To(Equal(metav1.ConditionUnknown))
			g.Expect(c.Reason).To(Equal("PreflightRunning"))
			g.Expect(c.Message).To(ContainSubstring("CreateContainerConfigError"),
				"the kubelet's reason for the stuck pod must reach the condition")
		}, 3*time.Minute, 2*time.Second).Should(Succeed())
	})

	It("runs an Automatic cutover to completion unattended", func() {
		const name = "e2e-follow-auto"
		// Schema verification on top: after cutover and cleanup the compare
		// runs against a quiesced pair, so CutoverCompleted and Verified
		// must both come out True on one Migration.
		mig := newFollowMigration(name, v1beta1.CutoverAutomatic)
		mig.Spec.Verification = &v1beta1.VerificationOptions{Schema: true}
		create(mig)

		// Unattended, so nothing else here would notice a lag that never
		// converges: the spec would sit at Streaming until followTimeout.
		By("waiting for streaming and the lag to converge")
		waitFollowStreaming(name)

		m := waitPhase(name, nsE2E, followTimeout, v1beta1.PhaseCompleted)
		expectSingleAttempt(m)
		expectConditionTrue(m, v1beta1.ConditionCutoverComplete)
		expectConditionTrue(m, v1beta1.ConditionVerified)
		expectCleanupSucceeded(name)

		By("comparing data and slot state after the unattended cutover")
		Expect(rowCounts(targetCluster)).To(Equal(rowCounts(sourceCluster)))
		Expect(sourceSlotCount()).To(Equal("0"), "replication slot left behind on the source")
		Expect(targetOriginCount()).To(Equal("0"), "pgcopydb replication origin left behind on the target after cleanup")
	})

	It("drops the replication slot when a streaming Migration is deleted", func() {
		const name = "e2e-follow-del"
		// Slot cleanup does not depend on how much the base copy moved, and
		// one table reaches Streaming sooner at larger E2E_SCALE values.
		mig := newFollowMigration(name, v1beta1.CutoverManual)
		mig.Spec.Clone.Filters = &v1beta1.Filters{IncludeOnlyTables: []string{"public.customers"}}
		create(mig)

		By("waiting for streaming so the slot exists on the source")
		m := waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseStreaming, v1beta1.PhaseCutoverPending)
		Expect(sourceSlotCount()).To(Equal("1"), "expected exactly the streaming migration's slot")

		By("deleting the Migration mid-stream")
		Expect(k8sClient.Delete(ctx, m)).To(Succeed())

		By("waiting for cleanup to run and the finalizer to release the CR")
		Eventually(func(g Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, &v1beta1.Migration{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
				"Migration still present (finalizer not released), get error: %v", err)
		}, 3*time.Minute, 2*time.Second).Should(Succeed())
		Eventually(sourceSlotCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"replication slot leaked on the source after deletion")
		Eventually(targetOriginCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"pgcopydb replication origin leaked on the target after deletion")
	})

	// Labelled flaky for the same reason as the pod-death resume above: both
	// resume through pgcopydb's SQLite catalogs, which intermittently answer
	// "database is locked" and cost the attempt (issue 88). It failed the
	// v0.8.1-rc.1 gate on exactly that assertion, so CI filters it out and
	// task e2e still runs it.
	It("suspends a streaming Migration and resumes it through cutover", Label("flaky"), func() {
		const name = "e2e-suspend"
		mig := newFollowMigration(name, v1beta1.CutoverManual)
		create(mig)

		By("waiting for streaming so the slot exists on the source")
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseStreaming, v1beta1.PhaseCutoverPending)
		Expect(sourceSlotCount()).To(Equal("1"), "expected exactly the streaming migration's slot")

		By("suspending the Migration")
		setSuspend(name, true)
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseSuspended)

		By("waiting for the worker Job to be gone (foreground deletion)")
		Eventually(func(g Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-1"}, &batchv1.Job{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "worker Job still present, get error: %v", err)
		}, 2*time.Minute, 2*time.Second).Should(Succeed())

		By("checking the work PVC and the source slot survive suspension")
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-work"},
			&corev1.PersistentVolumeClaim{})).To(Succeed(), "work PVC gone while suspended")
		Expect(sourceSlotCount()).To(Equal("1"), "replication slot must be retained while suspended")

		By("checking the SlotRetained warning event fired on suspend")
		// Matched by UID: kept fixtures mean an earlier run's e2e-suspend events
		// may still be in the namespace.
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(nsE2E))).To(Succeed())
			var found bool
			for _, e := range events.Items {
				if e.InvolvedObject.UID == mig.UID && e.Reason == "SlotRetained" &&
					e.Type == corev1.EventTypeWarning {
					found = true
					break
				}
			}
			g.Expect(found).To(BeTrue(), "SlotRetained warning event not recorded")
		}, time.Minute, 2*time.Second).Should(Succeed())

		By("writing 500 rows on the source while suspended")
		psql(sourceCluster, fmt.Sprintf("INSERT INTO orders (customer_id, amount, note) SELECT (g %% %d) + 1,"+
			" (g %% 60)::numeric / 2, 'live-susp-' || g FROM generate_series(1, 500) g", scaled(50000)))

		By("resuming the Migration")
		setSuspend(name, false)

		By("waiting for streaming to recover on a fresh attempt")
		waitGatePassed(name, 2)
		m := waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseStreaming, v1beta1.PhaseCutoverPending)
		Expect(m.Status.Attempts).To(Equal(int32(2)))

		By("checking attempt 2 ran with --resume")
		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-2"}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].Args).To(ContainElement("--resume"))

		By("waiting for CutoverPending and approving the cutover")
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseCutoverPending)
		approveCutover(name)

		m = waitPhase(name, nsE2E, followTimeout, v1beta1.PhaseCompleted)
		expectConditionTrue(m, v1beta1.ConditionCutoverComplete)
		expectCleanupSucceeded(name)

		By("comparing data and slot state after the resumed cutover")
		Expect(rowCounts(targetCluster)).To(Equal(rowCounts(sourceCluster)))
		Expect(psql(targetCluster, "SELECT count(*) FROM orders WHERE note LIKE 'live-susp-%'")).To(Equal("500"),
			"rows written while suspended did not arrive after resume")
		Expect(sequenceValues(targetCluster)).To(Equal(sequenceValues(sourceCluster)))
		Expect(sourceSlotCount()).To(Equal("0"), "replication slot left behind on the source")
		Expect(targetOriginCount()).To(Equal("0"), "pgcopydb replication origin left behind on the target after cleanup")

		By("removing the suspend-window rows so the source matches the seeded fixture again")
		psql(sourceCluster, "DELETE FROM orders WHERE note LIKE 'live-susp-%'")
	})

	// The rights-manipulation specs each break a prerequisite on purpose and
	// restore it (via DeferCleanup or, for the remediation scenario, through
	// the operator itself); the BeforeEach re-grants in case a restore was
	// missed. The asserted hints are substrings of the message constants in
	// internal/controller/resources.go (preflightScript).
	It("fails preflight when the migration role lacks REPLICATION", func() {
		const name = "e2e-norepl"
		DeferCleanup(func() {
			deleteMigration(name)
			ensureFollowPrivileges()
			resetSourceReplication()
			resetTargetReplication()
		})

		By("revoking REPLICATION from the app role on the source")
		psql(sourceCluster, "ALTER ROLE "+sqlIdent(appRole(sourceCluster))+" NOREPLICATION")

		create(newFollowMigration(name, v1beta1.CutoverManual))
		m := waitFailed(name, "PreflightFailed")
		Expect(failureMessage(m)).To(ContainSubstring("ALTER ROLE "+sqlIdent(appRole(sourceCluster))+" REPLICATION"),
			"preflight verdict must carry the exact re-grant hint")
	})

	It("fails preflight when the target role lacks EXECUTE on the origin functions", func() {
		const name = "e2e-noorigin"
		DeferCleanup(func() {
			deleteMigration(name)
			ensureFollowPrivileges()
			resetSourceReplication()
			resetTargetReplication()
		})

		By("revoking EXECUTE on the pg_replication_origin functions on the target")
		psql(targetCluster, "DO $$ DECLARE f oid; BEGIN FOR f IN SELECT p.oid FROM pg_proc p"+
			" JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pg_catalog'"+
			" AND p.proname LIKE 'pg_replication_origin%' LOOP"+
			" EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM %I', f::regprocedure, "+
			sqlLiteral(appRole(targetCluster))+"); END LOOP; END $$")

		create(newFollowMigration(name, v1beta1.CutoverManual))
		m := waitFailed(name, "PreflightFailed")
		Expect(failureMessage(m)).To(ContainSubstring("lacks EXECUTE on replication origin functions"))
		Expect(failureMessage(m)).To(ContainSubstring("GRANT EXECUTE ON FUNCTION"),
			"preflight verdict must carry the ready-to-run GRANT statements")
	})

	It("fails preflight when the target role cannot SET session_replication_role", func() {
		const name = "e2e-nosrr"
		DeferCleanup(func() {
			deleteMigration(name)
			ensureFollowPrivileges()
			resetSourceReplication()
			resetTargetReplication()
		})

		By("revoking SET on session_replication_role on the target")
		psql(targetCluster, "REVOKE SET ON PARAMETER session_replication_role FROM "+sqlIdent(appRole(targetCluster)))

		create(newFollowMigration(name, v1beta1.CutoverManual))
		m := waitFailed(name, "PreflightFailed")
		Expect(failureMessage(m)).To(
			ContainSubstring("GRANT SET ON PARAMETER session_replication_role TO "+sqlIdent(appRole(targetCluster))),
			"preflight verdict must carry the exact re-grant hint")
	})

	It("hints at superuserSecretRef when follow rights are missing", func() {
		const name = "e2e-hint"
		DeferCleanup(func() {
			deleteMigration(name)
			ensureFollowPrivileges()
			resetSourceReplication()
			resetTargetReplication()
		})

		By("revoking all three grantable follow rights from the app role")
		psql(sourceCluster, "ALTER ROLE "+sqlIdent(appRole(sourceCluster))+" NOREPLICATION")
		psql(targetCluster, "DO $$ DECLARE f oid; BEGIN FOR f IN SELECT p.oid FROM pg_proc p"+
			" JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pg_catalog'"+
			" AND p.proname LIKE 'pg_replication_origin%' LOOP"+
			" EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM %I', f::regprocedure, "+
			sqlLiteral(appRole(targetCluster))+"); END LOOP; END $$")
		psql(targetCluster, "REVOKE SET ON PARAMETER session_replication_role FROM "+sqlIdent(appRole(targetCluster)))

		create(newFollowMigration(name, v1beta1.CutoverManual))
		m := waitFailed(name, "PreflightFailed")
		Expect(failureMessage(m)).To(ContainSubstring("hint: spec.source.superuserSecretRef"),
			"a failed source right without a superuser ref must hint at the field")
		Expect(failureMessage(m)).To(ContainSubstring("hint: spec.target.superuserSecretRef"),
			"a failed target right without a superuser ref must hint at the field")
	})

	It("remediates follow rights through superuserSecretRef and completes", SpecPriority(1), func() {
		const name = "e2e-remediate"
		DeferCleanup(func() {
			deleteMigration(name)
			clearSuperuserPassword(sourceCluster, name+"-super-src")
			clearSuperuserPassword(targetCluster, name+"-super-tgt")
			ensureFollowPrivileges()
			resetSourceReplication()
			resetTargetReplication()
		})

		By("packing superuser Secrets for both sides")
		// In CNPG mode the generated pg_hba ends in a host-all scram rule, so a
		// password-enabled postgres authenticates over the rw service exactly
		// like the app role does.
		supers := map[string]string{name + "-super-src": sourceCluster, name + "-super-tgt": targetCluster}
		for secName, cluster := range supers {
			packSuperuserSecret(cluster, secName)
		}

		By("revoking all three grantable follow rights from the app role")
		psql(sourceCluster, "ALTER ROLE "+sqlIdent(appRole(sourceCluster))+" NOREPLICATION")
		psql(targetCluster, "DO $$ DECLARE f oid; BEGIN FOR f IN SELECT p.oid FROM pg_proc p"+
			" JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pg_catalog'"+
			" AND p.proname LIKE 'pg_replication_origin%' LOOP"+
			" EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM %I', f::regprocedure, "+
			sqlLiteral(appRole(targetCluster))+"); END LOOP; END $$")
		psql(targetCluster, "REVOKE SET ON PARAMETER session_replication_role FROM "+sqlIdent(appRole(targetCluster)))

		mig := newFollowMigration(name, v1beta1.CutoverManual)
		mig.Spec.Source.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: name + "-super-src"}
		mig.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: name + "-super-tgt"}
		create(mig)

		By("waiting for the remediated preflight to clear and streaming to start")
		waitFollowStreaming(name)

		By("checking the applied grants were re-granted and recorded as events")
		Expect(psql(sourceCluster, "SELECT rolreplication::int FROM pg_roles WHERE rolname = "+
			sqlLiteral(appRole(sourceCluster)))).To(Equal("1"),
			"remediation must restore the REPLICATION attribute")
		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, got)).To(Succeed())
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(nsE2E))).To(Succeed())
			var alterRole, grantExec bool
			for _, e := range events.Items {
				if e.InvolvedObject.UID != got.UID || e.Reason != "PreflightRemediated" {
					continue
				}
				if strings.Contains(e.Message, "ALTER ROLE "+sqlIdent(appRole(sourceCluster))+" REPLICATION") {
					alterRole = true
				}
				if strings.Contains(e.Message, "GRANT EXECUTE ON FUNCTION") {
					grantExec = true
				}
			}
			g.Expect(alterRole).To(BeTrue(), "no PreflightRemediated event for the REPLICATION attribute")
			g.Expect(grantExec).To(BeTrue(), "no PreflightRemediated event for the origin grants")
		}, time.Minute, 2*time.Second).Should(Succeed())

		By("driving the Manual cutover to completion")
		waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseCutoverPending)
		approveCutover(name)
		m := waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseCompleted)
		expectSingleAttempt(m)
		expectConditionTrue(m, v1beta1.ConditionCutoverComplete)
		expectCleanupSucceeded(name)
		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))
		Expect(sourceSlotCount()).To(Equal("0"), "replication slot left behind on the source")
		Expect(targetOriginCount()).To(Equal("0"), "replication origin left behind on the target")
	})

	It("fails preflight naming the missing schema grant", func() {
		const name = "e2e-clonegrant"
		DeferCleanup(func() {
			deleteMigration(name)
			dropLimitedRole()
			resetTargetObjects()
		})

		By("recreating the managed-Postgres matrix: db CREATE granted, schema CREATE missing")
		makeLimitedTarget(name)

		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Target.Username = limitedRole
		m.Spec.Target.PasswordSecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
			Key:                  passwordKey,
		}
		create(m)

		By("waiting for the clone tier to fail the Migration before any attempt")
		failed := waitFailed(name, "PreflightFailed")
		// format %I leaves simple identifiers unquoted, so the statement
		// reads exactly as an operator would type it.
		Expect(failureMessage(failed)).To(ContainSubstring("GRANT CREATE ON SCHEMA public TO "+limitedRole),
			"the exact missing grant must reach the condition")
		Expect(failureMessage(failed)).To(ContainSubstring("hint: spec.target.superuserSecretRef"),
			"a failed clone right without a superuser ref must hint at the field")
		Expect(failureMessage(failed)).To(ContainSubstring("clone.skip: [dbProperties]"),
			"the non-owner role must also trip the db-properties probe with its way out")
		Expect(failed.Status.Attempts).To(Equal(int32(0)), "a worker attempt started despite the failed preflight")
		err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-1"}, &batchv1.Job{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "worker Job exists despite the failed preflight")
	})

	It("remediates the clone schema grant and completes", func() {
		const name = "e2e-clonegrant-fix"
		DeferCleanup(func() {
			deleteMigration(name)
			clearSuperuserPassword(targetCluster, name+"-super")
			dropLimitedRole()
			resetTargetObjects()
		})

		By("recreating the managed-Postgres matrix plus a target superuser Secret")
		makeLimitedTarget(name)
		packSuperuserSecret(targetCluster, name+"-super")

		// noOwner/noACL is the documented non-superuser restore shape, and the
		// db-properties step stays skipped because a grant cannot confer
		// database ownership.
		m := newMigration(name, nsE2E, v1beta1.CloneOptions{
			NoOwner: true,
			NoACL:   true,
			Skip:    []v1beta1.SkipOption{"dbProperties"},
		})
		m.Spec.Target.Username = limitedRole
		m.Spec.Target.PasswordSecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
			Key:                  passwordKey,
		}
		m.Spec.Target.SuperuserSecretRef = &v1beta1.ConnectionSecret{Name: name + "-super"}
		create(m)

		By("waiting for the remediated clone to complete")
		waitCompleted(name, nsE2E)
		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))
		Expect(psql(targetCluster, "SELECT has_schema_privilege('"+limitedRole+"', 'public', 'CREATE')::int")).To(Equal("1"),
			"remediation must leave the schema grant in place")

		By("checking the applied grant was recorded as a PreflightRemediated event")
		got := &v1beta1.Migration{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, got)).To(Succeed())
		Eventually(func(g Gomega) {
			events := &corev1.EventList{}
			g.Expect(k8sClient.List(ctx, events, client.InNamespace(nsE2E))).To(Succeed())
			var schemaGrant bool
			for _, e := range events.Items {
				if e.InvolvedObject.UID == got.UID && e.Reason == "PreflightRemediated" &&
					strings.Contains(e.Message, "GRANT CREATE ON SCHEMA public TO "+limitedRole) {
					schemaGrant = true
				}
			}
			g.Expect(schemaGrant).To(BeTrue(), "no PreflightRemediated event for the schema grant")
		}, time.Minute, 2*time.Second).Should(Succeed())
	})

	It("fails fast when the clone hits a permission error it cannot fix", func() {
		const name = "e2e-permdenied"
		DeferCleanup(func() {
			deleteMigration(name)
			psql(sourceCluster, dropRoleSQL(noSelectRole))
		})

		By("creating a source role that can connect but not read")
		// The clone tier probes target rights only, so a source role without
		// SELECT still passes the gate and fails the copy itself: exactly the
		// deterministic permission error the classifier must terminate on the
		// first attempt instead of burning the budget.
		psql(sourceCluster, dropRoleSQL(noSelectRole))
		psql(sourceCluster, "CREATE ROLE "+noSelectRole+" LOGIN PASSWORD 'e2e-noselect-pw'")
		stampRole(sourceCluster, noSelectRole)
		copySecret(nsE2E, name, passwordKey, []byte("e2e-noselect-pw"))

		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.Source.Username = noSelectRole
		m.Spec.Source.PasswordSecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
			Key:                  passwordKey,
		}
		m.Spec.BackoffLimit = 3
		create(m)

		By("waiting for the terminal permission failure after a single attempt")
		failed := waitFailed(name, "PermissionDenied")
		Expect(failed.Status.Attempts).To(Equal(int32(1)), "the classifier must stop after the first attempt")
		Expect(failureMessage(failed)).To(ContainSubstring("permission denied"))

		By("checking the budget stays unspent: no second attempt within two poll intervals")
		Consistently(func(g Gomega) {
			cur := &v1beta1.Migration{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1beta1.PhaseFailed))
			g.Expect(cur.Status.Attempts).To(Equal(int32(1)))
			err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-2"}, &batchv1.Job{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
				"a second attempt Job appeared despite the permission classification")
		}, 20*time.Second, 2*time.Second).Should(Succeed())
	})

	It("exhausts the retry budget on a failure the classifier does not know", SpecPriority(1), func() {
		const name = "e2e-backoff"
		DeferCleanup(func() {
			deleteMigration(name)
			resetTargetObjects()
		})

		By("planting a conflicting target table so pg_restore fails outside the permission class")
		// Without dropIfExists pg_restore cannot replace an existing table,
		// and the incompatible definition keeps every retry failing the same
		// way; "already exists" is outside the classifier's class, so the
		// budget burns exactly as before the classifier existed. A tiny work
		// volume cannot carry this spec: a clone's work dir holds only
		// catalogs and schema dumps (see the chaos suite's spool note).
		resetTargetObjects()
		psql(targetCluster, "CREATE TABLE public.customers (mismatch int)")

		m := newMigration(name, nsE2E, v1beta1.CloneOptions{})
		m.Spec.BackoffLimit = 1
		create(m)

		By("waiting for the terminal failure after exactly two attempts")
		failed := waitFailed(name, "BackoffLimitExceeded")
		Expect(failed.Status.Attempts).To(Equal(int32(2)))
		Expect(failureMessage(failed)).NotTo(ContainSubstring("permission denied"),
			"the budget carrier must fail on a class the classifier ignores")

		By("checking the retry gate counted both attempts and ended its hold on the failure")
		Expect(failed.Status.ExemptAttempts).To(BeZero())
		expectConditionReason(Default, failed, v1beta1.ConditionRetryHeld, metav1.ConditionFalse, "MigrationFailed")
		Expect(failureMessage(failed)).To(ContainSubstring("(0 exempt)"))

		By("checking Failed is absorbing: no third attempt within two poll intervals")
		Consistently(func(g Gomega) {
			cur := &v1beta1.Migration{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1beta1.PhaseFailed))
			g.Expect(cur.Status.Attempts).To(Equal(int32(2)))
			err := k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-3"}, &batchv1.Job{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
				"a third attempt Job appeared in the absorbing Failed state")
		}, 20*time.Second, 2*time.Second).Should(Succeed())
	})
})

// limitedRole mirrors the managed-Postgres application role from issue #119:
// LOGIN and CONNECT, CREATE on the database, USAGE but not CREATE on public.
const limitedRole = "e2e_limited"

// makeLimitedTarget rebuilds the target's public schema in the PostgreSQL 15+
// managed shape (owned by pg_database_owner, USAGE for PUBLIC, no CREATE) and
// creates the limited role with its password Secret. The audit schema is
// dropped so only public exists on the target for the schema probe.
func makeLimitedTarget(secretName string) {
	GinkgoHelper()
	dropLimitedRole()
	// The canonical reset also unlinks large objects: earlier completed
	// migrations leave OID-preserved blobs that would collide with the
	// no-dropIfExists remediation clone (pg_restore only drops what the
	// incoming dump carries).
	resetTargetObjects()
	pw := secretName + "-pw"
	psql(targetCluster, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", limitedRole, pw))
	stampRole(targetCluster, limitedRole)
	psql(targetCluster, fmt.Sprintf("GRANT CONNECT, CREATE ON DATABASE %s TO %s",
		sqlIdent(appDatabase(targetCluster)), limitedRole))
	copySecret(nsE2E, secretName, passwordKey, []byte(pw))
}

// packSuperuserSecret stores a side's superuser credentials in secretName, for
// a superuserSecretRef to name. In CNPG mode it first gives postgres a
// password, which callers remove with clearSuperuserPassword.
func packSuperuserSecret(cluster, secretName string) {
	GinkgoHelper()
	pw := secretName + "-pw"
	if external != nil {
		pw = external.side(cluster).AdminPassword
	} else {
		psql(cluster, fmt.Sprintf("ALTER ROLE postgres PASSWORD '%s'", pw))
	}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: nsE2E, Name: secretName}}
	_, err := controllerutil.CreateOrUpdate(ctx, k8sClient, sec, func() error {
		sec.Data = map[string][]byte{"USER": []byte(adminRole(cluster)), "PW": []byte(pw)}
		return nil
	})
	Expect(err).NotTo(HaveOccurred(), "failed to store the superuser secret %s", secretName)
}

// clearSuperuserPassword undoes packSuperuserSecret. An external admin role
// keeps its password, so the Secret holding it goes instead.
func clearSuperuserPassword(cluster, secretName string) {
	GinkgoHelper()
	if external != nil {
		deleteSuiteObjects(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: nsE2E, Name: secretName}})
		return
	}
	psql(cluster, "ALTER ROLE postgres PASSWORD NULL")
}

// dropLimitedRole removes the limited role and everything it restored.
func dropLimitedRole() {
	GinkgoHelper()
	psql(targetCluster, dropRoleSQL(limitedRole))
}

// e2eConn is the app connection to one side: the fixture's rw service, fully
// qualified so the same spec works from pgcopydb-e2e-x, or the external pair's
// app URI with its password in the suite's credentials Secret.
func e2eConn(cluster string) v1beta1.PostgresConnection {
	conn := v1beta1.PostgresConnection{
		Host:     cluster + "-rw." + nsE2E + ".svc",
		Database: appDatabase(cluster),
		Username: appRole(cluster),
		PasswordSecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: cluster + "-app"},
			Key:                  passwordKey,
		},
	}
	if external != nil {
		s := external.side(cluster)
		conn.Host, conn.Port, conn.SSLMode = s.Host, s.Port, s.SSLMode
		conn.PasswordSecretRef = &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: externalCredentialsSecret},
			Key:                  externalAppPasswordKey(cluster),
		}
	}
	return conn
}

// appURL renders e2eConn as a libpq URI. A nil password gives the
// password-free form a secretRef DB key requires.
func appURL(cluster string, password []byte) string {
	c := e2eConn(cluster)
	port := c.Port
	if port == 0 {
		port = defaultPGPort
	}
	u := url.URL{
		Scheme: "postgresql",
		User:   url.User(c.Username),
		Host:   net.JoinHostPort(c.Host, strconv.Itoa(int(port))),
		Path:   "/" + c.Database,
	}
	if password != nil {
		u.User = url.UserPassword(c.Username, string(password))
	}
	if c.SSLMode != "" {
		u.RawQuery = url.Values{"sslmode": {c.SSLMode}}.Encode()
	}
	return u.String()
}

// appPassword reads the password e2eConn references. An empty value fails
// here, so a missing key cannot pass as a blank password.
func appPassword(cluster string) []byte {
	GinkgoHelper()
	ref := e2eConn(cluster).PasswordSecretRef
	sec := &corev1.Secret{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: ref.Name}, sec)).To(Succeed())
	Expect(sec.Data[ref.Key]).NotTo(BeEmpty(), "Secret %s has no %s key", ref.Name, ref.Key)
	return sec.Data[ref.Key]
}

// reportCloneRate records how long a completed clone took, against the size of
// the source it copied, as a Ginkgo report entry. Deliberately not an
// assertion: identical clones minutes apart vary by enough that any threshold
// would fail for reasons that have nothing to do with the operator.
//
// The divisor is the source database size, not what crossed the wire: a
// relation's size counts its indexes, page and tuple headers, alignment padding
// and free space, and a COPY stream carries none of those. That runs roughly
// 16% high, so this is a number comparable between runs of the same scale and
// not a transfer rate.
//
// pgcopydb's own COPY figure would be the honest divisor and is not reachable
// here: status.progress stays empty for a plain clone even after it finishes,
// because the catalog poll that fills it is gated off during the copy (it kills
// workers) and gated on a runner-version allowlist besides.
//
// Nothing here names a node, because this repository's CI logs are public.
func reportCloneRate(m *v1beta1.Migration) {
	GinkgoHelper()
	if m.Status.StartedAt == nil || m.Status.CompletedAt == nil {
		AddReportEntry("clone rate", "unavailable: the Migration carries no start or completion time")
		return
	}
	elapsed := m.Status.CompletedAt.Sub(m.Status.StartedAt.Time)
	if elapsed <= 0 {
		AddReportEntry("clone rate", "unavailable: completion is not after start")
		return
	}
	bytes, err := strconv.ParseFloat(psql(sourceCluster, "SELECT pg_database_size(current_database())"), 64)
	if err != nil {
		AddReportEntry("clone rate", fmt.Sprintf("%s for the clone; source size unreadable: %v", elapsed, err))
		return
	}
	AddReportEntry("clone wall clock", fmt.Sprintf(
		"%s for a %.0f MiB source at scale %s: %.1f fixture MiB/s"+
			" (not transfer throughput; see the helper comment)",
		elapsed.Round(time.Second), bytes/(1<<20), scaleArg(), bytes/(1<<20)/elapsed.Seconds()))
}

func newMigration(name, ns string, clone v1beta1.CloneOptions) *v1beta1.Migration {
	// The work volume follows the tier: it holds the schema dump, catalogs,
	// and (for follow) buffered change files, not the table data itself.
	wv := v1beta1.WorkVolume{Size: resource.MustParse(workVolumeSize)}
	if fixtureStorageClass != "" {
		sc := fixtureStorageClass
		wv.StorageClassName = &sc
	}
	m := &v1beta1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1beta1.MigrationSpec{
			Source:     e2eConn(sourceCluster),
			Target:     e2eConn(targetCluster),
			WorkVolume: wv,
			Clone:      clone,
			// Placement is the suite's business, because it depends on where
			// the fixtures landed. Sizing is not: leaving resources unset is
			// what makes these Jobs run on the operator's own default, which
			// is the configuration every user gets and the only way the suite
			// exercises it. Pinning a number here would test one nobody runs.
			Runner: v1beta1.RunnerSpec{
				Affinity: fixtureAntiAffinity(),
			},
		},
	}
	// Except in a parallel run: a default-sized runner per pair next to the
	// fixtures does not fit the cluster, so it pins a smaller request.
	if _, _, runner := suiteRequests(parallelProcs()); runner.cpu != "" {
		m.Spec.Runner.Resources = workerResources(runner.cpu, runner.memory)
	}
	return m
}

func create(m *v1beta1.Migration) {
	GinkgoHelper()
	Expect(k8sClient.Create(ctx, m)).To(Succeed(), "failed to create Migration %s/%s", m.Namespace, m.Name)
	waitWorkVolumeReady(m)
}

func waitWorkVolumeReady(m *v1beta1.Migration) {
	GinkgoHelper()
	Expect(m.Spec.WorkVolume.Size.IsZero()).To(BeFalse(),
		"Migration %s/%s has no explicit work volume size", m.Namespace, m.Name)
	Eventually(func() error {
		pvc := &corev1.PersistentVolumeClaim{}
		if err := k8sClient.Get(ctx, client.ObjectKey{
			Namespace: m.Namespace,
			Name:      m.Name + "-work",
		}, pvc); err != nil {
			return fmt.Errorf("get work PVC for Migration %s/%s: %w", m.Namespace, m.Name, err)
		}
		return pvcStorageReady(pvc, m.Spec.WorkVolume.Size)
	}, storageReadyTimeout, storageReadyPollInterval).Should(Succeed(),
		"work volume for Migration %s/%s did not converge to %s",
		m.Namespace, m.Name, m.Spec.WorkVolume.Size.String())
}

// waitCompleted waits for phase Completed within the standard clone budget.
func waitCompleted(name, ns string) *v1beta1.Migration {
	GinkgoHelper()
	return waitPhase(name, ns, migrationTimeout, v1beta1.PhaseCompleted)
}

// waitPhase waits until the Migration reaches one of the wanted phases and
// bails out early on Failed so a broken run reports the operator's failure
// message instead of a timeout.
func waitPhase(name, ns string, timeout time.Duration, want ...v1beta1.MigrationPhase) *v1beta1.Migration {
	GinkgoHelper()
	m := &v1beta1.Migration{}
	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, m)).To(Succeed())
		if m.Status.Phase == v1beta1.PhaseFailed {
			StopTrying(fmt.Sprintf("migration %s/%s failed: %s", ns, name, failureMessage(m))).Now()
		}
		g.Expect(want).To(ContainElement(m.Status.Phase),
			"migration %s/%s at phase %q, attempts %d", ns, name, m.Status.Phase, m.Status.Attempts)
	}, timeout, time.Second).Should(Succeed())
	return m
}

// waitGatePassed waits until the retry gate started attempt, or a later one, with no attempt exempt.
// A phase wait cannot tell: a resume the gate holds already reads the next attempt's phase.
func waitGatePassed(name string, attempt int32) {
	GinkgoHelper()
	waitGatePassedWithExempt(name, attempt, 0)
}

func waitGatePassedWithExempt(name string, attempt, exempt int32) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		m := &v1beta1.Migration{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
		if m.Status.Phase == v1beta1.PhaseFailed {
			StopTrying(fmt.Sprintf("migration %s failed before attempt %d started: %s",
				name, attempt, failureMessage(m))).Now()
		}
		g.Expect(m.Status.Attempts).To(BeNumerically(">=", attempt), "the retry gate has not started attempt %d", attempt)
		expectConditionReason(g, m, v1beta1.ConditionRetryHeld, metav1.ConditionFalse, "GatePassed")
		g.Expect(m.Status.ExemptAttempts).To(Equal(exempt))
	}, migrationTimeout, time.Second).Should(Succeed())
}

// waitWorkerRunning waits for the worker pod of attempt, or of a retry that replaced it, to run
// and returns its name. Windows timed after it pay for no scheduling, and a pod that never gets
// a node fails here with the scheduler's reason.
func waitWorkerRunning(name string, attempt int32) string {
	GinkgoHelper()
	var pod string
	Eventually(func(g Gomega) {
		m := &v1beta1.Migration{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
		if m.Status.Phase == v1beta1.PhaseFailed {
			StopTrying(fmt.Sprintf("migration %s failed while waiting for the worker pod of attempt %d: %s",
				name, attempt, failureMessage(m))).Now()
		}
		g.Expect(m.Status.Attempts).To(BeNumerically(">=", attempt),
			"%s has not started attempt %d, it is at phase %q", name, attempt, m.Status.Phase)
		job := fmt.Sprintf("%s-run-%d", name, m.Status.Attempts)
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(ctx, pods, client.InNamespace(nsE2E),
			client.MatchingLabels{migrationLabel: name, batchv1.JobNameLabel: job})).To(Succeed())
		g.Expect(pods.Items).To(HaveLen(1), "no single pod of Job %s yet", job)
		p := &pods.Items[0]
		g.Expect(p.Status.Phase).To(Equal(corev1.PodRunning), "pod %s is %s, PodScheduled %s",
			p.Name, p.Status.Phase, podScheduled(p))
		pod = p.Name
	}, workerRunningTimeout, time.Second).Should(Succeed())
	return pod
}

// podScheduled reads p's PodScheduled condition: "True" once bound, else "Reason: message",
// which for a pod without a node is the scheduler's account of why.
func podScheduled(p *corev1.Pod) string {
	for _, c := range p.Status.Conditions {
		if c.Type != corev1.PodScheduled {
			continue
		}
		if c.Status == corev1.ConditionTrue {
			return string(c.Status)
		}
		return c.Reason + ": " + c.Message
	}
	return "not reported"
}

func TestPodScheduled(t *testing.T) {
	const unschedulable = "0/3 nodes are available: 3 Insufficient memory."
	for _, tc := range []struct {
		name string
		cond []corev1.PodCondition
		want string
	}{
		{"unschedulable", []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ContainersNotReady"},
			{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
				Message: unschedulable},
		}, "Unschedulable: " + unschedulable},
		{"scheduled", []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}, "True"},
		{"no condition yet", nil, "not reported"},
	} {
		p := &corev1.Pod{Status: corev1.PodStatus{Conditions: tc.cond}}
		if got := podScheduled(p); got != tc.want {
			t.Errorf("%s: podScheduled=%q, want %q", tc.name, got, tc.want)
		}
	}
}

func failureMessage(m *v1beta1.Migration) string {
	if c := apimeta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionFailed); c != nil {
		return c.Message
	}
	return "(no Failed condition message)"
}

// writeLoadDiagnosis explains a short cutover rather than only reporting one.
// It runs only from the failed assertion, and separates the ways a live
// migration can come out short: whether rows are missing or merely altered,
// whether the missing ones are a contiguous tail or a hole, and whether they
// are lost or still arriving. Without it a failure names a count and nothing
// that says which mechanism produced it.
func writeLoadDiagnosis(marker string, last int, srcRows string) string {
	markerCount := fmt.Sprintf("SELECT count(*) FROM orders WHERE note LIKE '%s-%%'", marker)
	var b strings.Builder
	fmt.Fprintf(&b, "target holds a different number of live rows than the source, which committed %d\n", last)
	for _, c := range []string{sourceCluster, targetCluster} {
		fmt.Fprintf(&b, "  %-12s orders total=%s marker=%s timeline=%s\n", c,
			psqlDiag(c, "SELECT count(*) FROM orders"),
			psqlDiag(c, markerCount),
			psqlDiag(c, "SELECT timeline_id FROM pg_control_checkpoint()"))
	}
	// Equal totals with unequal marker counts is corruption, not loss, and
	// sends the reader somewhere completely different.
	fmt.Fprintf(&b, "  source marker count was %s when the compare passed\n", srcRows)
	fmt.Fprintf(&b, "  target missing markers: %s\n", psqlDiag(targetCluster, fmt.Sprintf(
		"SELECT coalesce(string_agg(g::text, ','), 'none') FROM generate_series(1, %d) g"+
			" WHERE NOT EXISTS (SELECT 1 FROM orders WHERE note = '%s-' || g)", last, marker)))
	// A target that catches up after the migration reported Completed is a
	// different defect from one that never receives the rows at all.
	time.Sleep(30 * time.Second)
	fmt.Fprintf(&b, "  target marker count 30s later: %s (unchanged means lost, higher means applied late)",
		psqlDiag(targetCluster, markerCount))
	return b.String()
}

// rowCounts returns customers/orders/audit.events counts in one round trip:
// the tables the live-write scenarios touch.
func rowCounts(cluster string) string {
	GinkgoHelper()
	return psql(cluster, "SELECT (SELECT count(*) FROM customers) || '/' ||"+
		" (SELECT count(*) FROM orders) || '/' || (SELECT count(*) FROM audit.events)")
}

// seedCountSQL flattens every seeded table's count into one string, in the
// order of expectedSeedCounts. events is the partitioned parent, so its count
// is the total across all partitions. A named constant so the chaos fan-out
// scenario can run the same query against a second target database.
const seedCountSQL = "SELECT (SELECT count(*) FROM customers) || '/' ||" +
	" (SELECT count(*) FROM orders) || '/' || (SELECT count(*) FROM audit.events) || '/' ||" +
	" (SELECT count(*) FROM audit.access_log) || '/' || (SELECT count(*) FROM app_users) || '/' ||" +
	" (SELECT count(*) FROM events) || '/' || (SELECT count(*) FROM readings) || '/' ||" +
	" (SELECT count(*) FROM documents)"

// seedTableCounts returns every seeded table's count in one round trip.
func seedTableCounts(cluster string) string {
	GinkgoHelper()
	return psql(cluster, seedCountSQL)
}

// expectedSeedCounts derives the seedTableCounts string from the scale; the
// base counts match the CALL arguments in fixtures/seed.sql.
func expectedSeedCounts() string {
	return fmt.Sprintf("%d/%d/%d/%d/%d/%d/%d/%d",
		scaled(50000), scaled(200000), scaled(1000), scaled(100000),
		scaled(20000), scaled(8000000), scaled(2500000), scaled(350000))
}

// matviewState reports whether event_daily_counts is populated and how many
// rows it holds. pg_restore repopulates it with REFRESH on the target, so
// both sides must agree.
func matviewState(cluster string) string {
	GinkgoHelper()
	return psql(cluster, "SELECT ispopulated || '/' || (SELECT count(*) FROM event_daily_counts)"+
		" FROM pg_matviews WHERE matviewname = 'event_daily_counts'")
}

// largeObjectCount counts large objects; pg_largeobject_metadata is
// per-database, so this sees exactly the fixture LOs.
func largeObjectCount(cluster string) string {
	GinkgoHelper()
	return psql(cluster, "SELECT count(*) FROM pg_largeobject_metadata")
}

// sequenceValues flattens every sequence and its last_value into one line, so
// source and target compare as plain strings.
func sequenceValues(cluster string) string {
	GinkgoHelper()
	return psql(cluster, "SELECT string_agg(schemaname || '.' || sequencename || '=' ||"+
		" coalesce(last_value::text, 'null'), ',' ORDER BY schemaname, sequencename) FROM pg_sequences")
}

// newFollowMigration builds a live migration against the shared fixtures.
// dropIfExists is mandatory here: earlier scenarios leave the target populated
// and a follow clone onto leftover objects would fail its base copy.
func newFollowMigration(name string, mode v1beta1.CutoverMode) *v1beta1.Migration {
	m := newMigration(name, nsE2E, v1beta1.CloneOptions{DropIfExists: true})
	m.Spec.Follow = &v1beta1.FollowOptions{Enabled: true, Plugin: "pgoutput"}
	m.Spec.Cutover = v1beta1.CutoverSpec{Mode: mode}
	return m
}

// setSuspend flips spec.suspend, the pause/resume switch.
func setSuspend(name string, suspend bool) {
	GinkgoHelper()
	m := &v1beta1.Migration{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
	patch := client.MergeFrom(m.DeepCopy())
	m.Spec.Suspend = suspend
	Expect(k8sClient.Patch(ctx, m, patch)).To(Succeed(), "failed to set suspend=%v on %s", suspend, name)
}

// approveCutover flips spec.cutover.approved, the Manual-mode trigger.
func approveCutover(name string) {
	GinkgoHelper()
	m := &v1beta1.Migration{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
	patch := client.MergeFrom(m.DeepCopy())
	m.Spec.Cutover.Approved = true
	Expect(k8sClient.Patch(ctx, m, patch)).To(Succeed(), "failed to approve cutover for %s", name)
}

func expectConditionTrue(m *v1beta1.Migration, condType string) {
	GinkgoHelper()
	c := apimeta.FindStatusCondition(m.Status.Conditions, condType)
	Expect(c).NotTo(BeNil(), "condition %s missing on %s", condType, m.Name)
	Expect(c.Status).To(Equal(metav1.ConditionTrue), "condition %s is %s: %s", condType, c.Status, c.Message)
}

// followStreamingPhases are the phases waitFollowStreaming is defined over:
// Streaming, plus the ones only CaughtUp opens the way to. Both the wait and
// the check below read this list, so neither can accept a phase the other
// rejects. A migration outside it is not converging, whatever put it there.
var followStreamingPhases = []v1beta1.MigrationPhase{
	v1beta1.PhaseStreaming, v1beta1.PhaseCutoverPending, v1beta1.PhaseCuttingOver,
	v1beta1.PhaseVerifying, v1beta1.PhaseCompleted,
}

// waitFollowStreaming waits for the stream to start and then requires the lag
// the operator reports to fall to or under the migration's maxCatchupLag. That
// threshold is what sets CaughtUp, and CaughtUp is what both cutover modes
// wait on, so a lag that cannot converge parks the migration at Streaming
// until the spec's own budget expires and reports a timeout instead of a
// cause. Every follow spec that cuts over goes through here for that reason.
//
// The phase set runs past CutoverPending because an Automatic migration cuts
// over the instant CaughtUp goes True and would otherwise race this wait.
func waitFollowStreaming(name string) {
	GinkgoHelper()
	m := waitPhase(name, nsE2E, migrationTimeout, followStreamingPhases...)

	// Read the threshold off the object rather than restating the CRD default,
	// which would be a second copy of it that could drift.
	Expect(m.Spec.Follow).NotTo(BeNil(), "waitFollowStreaming is for follow migrations, %s is not one", name)
	Expect(m.Spec.Follow.MaxCatchupLag).NotTo(BeNil(),
		"maxCatchupLag unset on %s; the CRD default did not apply", name)
	want := m.Spec.Follow.MaxCatchupLag.Value()

	Eventually(func(g Gomega) {
		g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
		if m.Status.Phase == v1beta1.PhaseFailed {
			StopTrying(fmt.Sprintf("migration %s/%s failed while its lag was still converging: %s",
				nsE2E, name, failureMessage(m))).Now()
		}
		// Every exit below this line is an assertion or the one guarded return,
		// because a bare return from here reads as a pass.
		g.Expect(followStreamingPhases).To(ContainElement(m.Status.Phase),
			"%s is at phase %q, which is not converging", name, m.Status.Phase)
		if m.Status.Phase != v1beta1.PhaseStreaming {
			// Past the gate, and the line above proved which gate: CaughtUp is
			// the only way into these phases, so convergence already happened.
			return
		}
		// An absent sample is not a converged one: the failure this guards
		// against looks identical from the outside if absence counts as pass.
		rep := m.Status.Replication
		g.Expect(rep).NotTo(BeNil(), "%s: no replication sample yet, so no lag to converge", name)
		g.Expect(rep.LagBytes).NotTo(BeNil(), "%s: replication sample carries no lagBytes", name)
		g.Expect(*rep.LagBytes).To(BeNumerically("<=", want),
			"%s: lag stuck at %d bytes, threshold %d (maxCatchupLag); CaughtUp cannot go True and no cutover will start",
			name, *rep.LagBytes, want)
	}, lagConvergeTimeout, time.Second).Should(Succeed())
}

// expectSingleAttempt asserts the Migration finished on its first worker
// attempt. A retry hides a worker that died mid-run, so read the failed
// attempt's pod log instead of raising backoffLimit.
func expectSingleAttempt(m *v1beta1.Migration) {
	GinkgoHelper()
	// A Migration a later attempt completed keeps no trace of why the first
	// one failed: the reason lives in the AttemptFailed event and the dead
	// Job. v0.14.0-rc.2 failed here with both already gone (issue #292).
	if m.Status.Attempts > 1 {
		reportFailedAttempt(m)
	}
	Expect(m.Status.Attempts).To(Equal(int32(1)), "migration %s needed %d attempts", m.Name, m.Status.Attempts)
}

// attemptLogTail bounds the dead worker's log to where its failure is named:
// pgcopydb's error lines come last, and the copy chatter would bury them.
const attemptLogTail = 60

// reportFailedAttempt gathers what explains a retry: the Migration's events,
// carrying handleFailedJob's reason and any WorkerZombie reap, and the first
// attempt's terminal Job. Every read reports rather than asserts, so a reaped
// pod cannot replace the attempt-count failure with its own.
func reportFailedAttempt(m *v1beta1.Migration) {
	GinkgoHelper()
	var b strings.Builder
	events := &corev1.EventList{}
	if err := k8sClient.List(ctx, events, client.InNamespace(m.Namespace)); err != nil {
		fmt.Fprintf(&b, "events unavailable: %v\n", err)
	} else {
		mine := make([]corev1.Event, 0, len(events.Items))
		for _, e := range events.Items {
			if e.InvolvedObject.UID == m.UID {
				mine = append(mine, e)
			}
		}
		// Chronological: the order is what tells the retry's story.
		slices.SortFunc(mine, func(a, b corev1.Event) int {
			return eventTime(a).Compare(eventTime(b))
		})
		for _, e := range mine {
			fmt.Fprintf(&b, "%s %s/%s: %s\n",
				eventTime(e).UTC().Format(time.RFC3339), e.Type, e.Reason, e.Message)
		}
		if len(mine) == 0 {
			b.WriteString("no events on the Migration; the TTL may have collected them\n")
		}
	}

	first := m.Name + "-run-1"
	job := &batchv1.Job{}
	if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: first}, job); err != nil {
		fmt.Fprintf(&b, "\nJob %s unavailable: %v\n", first, err)
	} else {
		fmt.Fprintf(&b, "\nJob %s: %d succeeded, %d failed\n", first, job.Status.Succeeded, job.Status.Failed)
		for _, c := range job.Status.Conditions {
			fmt.Fprintf(&b, "  condition %s=%s %s: %s\n", c.Type, c.Status, c.Reason, c.Message)
		}
	}
	fmt.Fprintf(&b, "\nJob %s log tail:\n%s\n", first, jobLogs(first, attemptLogTail))

	AddReportEntry("first attempt failure", b.String(), ReportEntryVisibilityFailureOrVerbose)
}

// expectCleanupSucceeded asserts the <name>-cleanup Job ran pgcopydb stream
// cleanup to success; Complete gates on it, so it must exist by now.
func expectCleanupSucceeded(name string) {
	GinkgoHelper()
	job := &batchv1.Job{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-cleanup"}, job)).
		To(Succeed(), "cleanup Job %s-cleanup not found", name)
	Expect(job.Status.Succeeded).To(BeNumerically(">=", 1), "cleanup Job %s-cleanup did not succeed", name)
}

// sourceSlotCount counts pgcopydb-created replication slots on the source;
// generated names always start with pgcopydb_.
func sourceSlotCount() string {
	GinkgoHelper()
	return psql(sourceCluster, "SELECT count(*) FROM pg_replication_slots WHERE "+slotFilter())
}

// targetOriginCount counts pgcopydb-created replication origins on the target.
// stream cleanup drops the generated origin (alpha.11's cleanup-origin fix), so
// a completed or deleted follow migration must leave none behind.
// pg_replication_origin is a shared catalog, so the app-database connection
// sees it.
func targetOriginCount() string {
	GinkgoHelper()
	return targetOriginCountOn(targetCluster)
}

// targetOriginCountOn is targetOriginCount on another target cluster.
func targetOriginCountOn(cluster string) string {
	GinkgoHelper()
	return psql(cluster, "SELECT count(*) FROM pg_replication_origin WHERE "+originFilter())
}

// copySecret merges one key into a secret, keeping any other key; CreateOrUpdate
// keeps reruns with kept fixtures from tripping over AlreadyExists.
func copySecret(ns, name, key string, value []byte) {
	GinkgoHelper()
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	_, err := controllerutil.CreateOrUpdate(ctx, k8sClient, sec, func() error {
		if sec.Data == nil {
			sec.Data = map[string][]byte{}
		}
		sec.Data[key] = value
		return nil
	})
	Expect(err).NotTo(HaveOccurred(), "failed to copy secret %s into %s", name, ns)
}
