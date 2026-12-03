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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
)

var _ = Describe("Migration", func() {
	BeforeEach(resetMigrationPair)

	// spec.follow.holdSnapshot: a suspend in the middle of the copy resumes under
	// the snapshot the holder keeps, so no attempt starts over and the rows written
	// after the slot arrive exactly once.
	It("resumes a held follow copy after a suspend without starting over", func() {
		if scale < 0.05 {
			Skip("the held snapshot spec needs the documents COPY to outlast the poll round trip;" +
				" E2E_SCALE=" + scaleArg() + " is below 0.05")
		}
		const (
			name   = "e2e-hold-snapshot"
			marker = "held-snapshot"
			rows   = 1000
			// Above the ids of the post-slot rows of the snapshot spec, below resetSourceReplication's bound.
			firstID = postSlotFirstID + 100000
		)
		DeferCleanup(resetTargetReplication)
		DeferCleanup(resetSourceReplication)
		DeferCleanup(deleteMigration, name)

		mig := newFollowMigration(name, v1beta1.CutoverManual)
		mig.Spec.Follow.HoldSnapshot = true
		// A lost snapshot holds the next attempt instead of starting over, so a
		// start-over cannot pass this spec unseen.
		mig.Spec.Clone.StartOver = v1beta1.StartOverManual

		get := func() *v1beta1.Migration {
			GinkgoHelper()
			m := &v1beta1.Migration{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name}, m)).To(Succeed())
			return m
		}

		By("writing to orders on the source throughout")
		w := startLiveWriter(marker)
		DeferCleanup(func() {
			_, _ = w.stop()
			if CurrentSpecReport().Failed() {
				AddReportEntry("live writer after stop", w.diagnostics().String(), ReportEntryVisibilityFailureOrVerbose)
			}
		})
		create(mig)
		DeferCleanup(func() {
			if !CurrentSpecReport().Failed() {
				return
			}
			AddReportEntry("worker pod diagnostics",
				holdWorkerDiagnostics(ctx, k8sClient, mig.Namespace, mig.Name+"-run-1"),
				ReportEntryVisibilityFailureOrVerbose)
			m := &v1beta1.Migration{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(mig), m); err != nil {
				AddReportEntry("snapshot holder", "Migration unavailable (get failed)", ReportEntryVisibilityFailureOrVerbose)
				return
			}
			h := m.Status.SnapshotHolder
			AddReportEntry("snapshot holder", fmt.Sprintf("recorded=%t snapshot-exported=%t",
				h != nil, h != nil && h.Snapshot != ""), ReportEntryVisibilityFailureOrVerbose)
		})

		// Finalizing still counts as the copy: a sample between two COPY statements can report it.
		copyPhases := []v1beta1.MigrationPhase{"", v1beta1.PhasePending, v1beta1.PhaseValidating,
			v1beta1.PhaseCloning, v1beta1.PhaseFinalizing}

		By("waiting until the holder holds the snapshot and the documents COPY runs on the target")
		Eventually(func(g Gomega) {
			cur := get()
			if cur.Status.Attempts > 1 || !slices.Contains(copyPhases, cur.Status.Phase) {
				StopTrying(fmt.Sprintf("missed the documents copy window: attempt %d at phase %q",
					cur.Status.Attempts, cur.Status.Phase)).Now()
			}
			g.Expect(cur.Status.SnapshotHolder).NotTo(BeNil(), "no snapshot holder recorded yet")
			g.Expect(cur.Status.SnapshotHolder.Snapshot).NotTo(BeEmpty(), "the holder has not exported its snapshot yet")
			g.Expect(psql(targetCluster, "SELECT coalesce(sum(tuples_processed), 0) > 0"+
				" FROM pg_stat_progress_copy WHERE relid = to_regclass('public.documents')")).
				To(Equal("t"), "no COPY on documents in progress yet")
		}, migrationTimeout, 500*time.Millisecond).Should(Succeed())
		held := get().Status.SnapshotHolder
		snapshot, holder := held.Snapshot, held.JobName

		By("inserting documents rows on the source after the slot, while documents is still copying")
		psqlBulk(sourceCluster, fmt.Sprintf("INSERT INTO documents (id, title, body, attachment, checksum)"+
			" SELECT %d + g, 'held ' || g, md5(g::text), decode(md5(g::text), 'hex'), md5(g::text)"+
			" FROM generate_series(0, %d) g", firstID, rows-1))

		By("suspending in the middle of the copy")
		setSuspend(name, true)
		m := waitPhase(name, nsE2E, migrationTimeout, v1beta1.PhaseSuspended)
		Expect(m.Status.ExemptAttempts).To(Equal(int32(1)), "the stopped attempt must not spend the budget")
		Expect(m.Status.SnapshotHolder.Snapshot).To(Equal(snapshot))
		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: holder}, job)).To(Succeed(),
			"the snapshot holder must outlive the suspend")

		By("resuming")
		setSuspend(name, false)
		m = waitPhase(name, nsE2E, followTimeout, v1beta1.PhaseCutoverPending)
		Expect(m.Status.Attempts).To(Equal(int32(2)), "a resume under the held snapshot takes one attempt")

		By("checking attempt 2 resumed under the held snapshot")
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: name + "-run-2"}, job)).To(Succeed())
		args := strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
		Expect(args).To(ContainSubstring("--resume"))
		Expect(args).To(ContainSubstring("--snapshot " + snapshot))
		Expect(args).NotTo(ContainSubstring("--not-consistent"))
		Expect(args).NotTo(ContainSubstring("--restart"))

		By("checking no start-over happened and the holder was released")
		events := &corev1.EventList{}
		Expect(k8sClient.List(ctx, events, client.InNamespace(nsE2E))).To(Succeed())
		for _, e := range events.Items {
			if e.InvolvedObject.UID == mig.UID {
				Expect(e.Reason).NotTo(BeElementOf("SnapshotLost", "SnapshotHolderLost"), e.Message)
			}
		}
		Expect(m.Status.SnapshotHolder.Released).To(BeTrue(), "the holder must stop once the base copy is done")
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKey{Namespace: nsE2E, Name: holder}, &batchv1.Job{}))
		}, 3*time.Minute, 2*time.Second).Should(BeTrue(), "the released holder Job is still there")

		By("stopping the writer, so the source is quiescent from the freeze onward")
		last, err := w.stop()
		Expect(publicationRetryProbeError(err)).NotTo(HaveOccurred(),
			"the live writer failed; see the live writer diagnostic report for final marker availability")
		Expect(last).To(BeNumerically(">", 0), "the writer committed no row, so the gap check would pass on nothing")

		approveCutover(name)
		m = waitPhase(name, nsE2E, followTimeout, v1beta1.PhaseCompleted)
		expectConditionTrue(m, v1beta1.ConditionCutoverComplete)
		expectCleanupSucceeded(name)

		By("checking every post-slot documents row arrived exactly once")
		Expect(psql(targetCluster, fmt.Sprintf("SELECT count(*), count(DISTINCT id) FROM documents WHERE id >= %d",
			firstID))).To(Equal(fmt.Sprintf("%d|%d", rows, rows)))
		Expect(seedTableCounts(targetCluster)).To(Equal(seedTableCounts(sourceCluster)))

		By("checking every committed live row arrived, with no gaps")
		srcRows := psql(sourceCluster, fmt.Sprintf("SELECT count(*) FROM orders WHERE note LIKE '%s-%%'", marker))
		Expect(psql(targetCluster, fmt.Sprintf("SELECT count(*) FROM orders WHERE note LIKE '%s-%%'", marker))).
			To(Equal(srcRows), func() string { return writeLoadDiagnosis(marker, last, srcRows) })
		firstGap := psql(targetCluster, fmt.Sprintf(
			"SELECT coalesce(min(g), 0) FROM generate_series(1, %d) g"+
				" WHERE NOT EXISTS (SELECT 1 FROM orders WHERE note = '%s-' || g)", last, marker))
		Expect(firstGap).To(Equal("0"),
			"target is missing row %s of %d: a gap proves a lost transaction, not a slow one", firstGap, last)

		Eventually(sourceSlotCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"replication slot leaked on the source")
		Expect(psql(sourceCluster, publicationRetryPubCount+pgcopydb.SlotName(nsE2E, name)+"'")).To(Equal("0"),
			"the holder's publication leaked on the source")
		Eventually(targetOriginCount, 3*time.Minute, 2*time.Second).Should(Equal("0"),
			"pgcopydb replication origin leaked on the target")
	})
})
