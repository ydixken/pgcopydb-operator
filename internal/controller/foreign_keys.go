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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
	"github.com/ydixken/pgcopydb-operator/internal/pgcopydb"
)

const (
	// reasonForeignKeyNotCreated: pgcopydb finished its work and then exited
	// 122, because PostgreSQL refuses NOT VALID for a foreign key the target's
	// rows violate. The report file outlives the attempt, so no retry clears it.
	reasonForeignKeyNotCreated = "ForeignKeyNotCreated"
	// reasonTargetRowsViolate reports the target's own rows, not the log.
	reasonTargetRowsViolate = "TargetRowsViolate"
	// reasonNoViolationReported reports the LOG: an attempt that finds a
	// tolerated constraint already in place reports nothing, so this reason
	// must not read as a target whose every foreign key is valid.
	reasonNoViolationReported = "NoViolationReported"
)

// observeForeignKeys reads the worker log once per Migration for pgcopydb's
// summary. The guard is the presence of the condition, not its value: absence
// must not read as success, so a read error sets nothing and a later pass
// retries. A clone that completes in the same pass has no later pass.
func (r *MigrationReconciler) observeForeignKeys(ctx context.Context, m *v1beta1.Migration, jobName string) {
	if meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionForeignKeysViolated) != nil {
		return
	}
	// verifyLogTail, not workerLogTail: pgcopydb's timing table and one line
	// per affected foreign key follow the summary.
	tail, err := r.readJobLog(ctx, m.Namespace, jobName, verifyLogTail)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("foreign-key summary log read failed", "job", jobName, "error", err)
		return
	}
	fk, ok := pgcopydb.ViolatedForeignKeys([]byte(tail))
	if !ok {
		r.setCondition(m, v1beta1.ConditionForeignKeysViolated, metav1.ConditionFalse, reasonNoViolationReported,
			"the worker reported no foreign key that rows of the target violate")
		return
	}
	r.applyForeignKeysViolated(m, fk)
}

// applyForeignKeysViolated records one attempt's summary. True is absorbing:
// the constraints the summary describes stay on the target as that attempt
// left them, and a later attempt reports nothing about them (pgcopydb logs
// the existing constraint at INFO and writes no summary line).
func (r *MigrationReconciler) applyForeignKeysViolated(m *v1beta1.Migration, fk pgcopydb.ForeignKeysViolated) {
	if meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionForeignKeysViolated) {
		return
	}
	if fk.NotValid == 0 && fk.NotCreated == 0 {
		r.setCondition(m, v1beta1.ConditionForeignKeysViolated, metav1.ConditionFalse, reasonNoViolationReported,
			"the worker reported no foreign key that rows of the target violate")
		return
	}
	message := truncate(foreignKeysViolatedMessage(m.Status.Attempts, fk), maxDetailLen)
	now := r.currentTime()
	m.Status.ForeignKeysViolated = &v1beta1.ForeignKeysViolatedStatus{
		NotValid:   fk.NotValid,
		NotCreated: fk.NotCreated,
		Attempt:    m.Status.Attempts,
		// Capped like every other log-derived string in status.
		Report:     truncate(fk.Report, maxDetailLen),
		ObservedAt: &metav1.Time{Time: now},
	}
	// One note, both counts: the event correlator collapses a burst of
	// same-key events into a single series.
	r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, v1beta1.ConditionForeignKeysViolated, "ObserveWorker", "%s", message)
	r.setCondition(m, v1beta1.ConditionForeignKeysViolated, metav1.ConditionTrue, reasonTargetRowsViolate, message)
}

// foreignKeysViolatedMessage spells out both outcomes, because they ask for
// different work: a NOT VALID constraint is on the target, a missing one is not.
func foreignKeysViolatedMessage(attempt int32, fk pgcopydb.ForeignKeysViolated) string {
	var outcomes []string
	if fk.NotValid > 0 {
		outcomes = append(outcomes, fmt.Sprintf(
			"%d were created NOT VALID: they are on the target and enforce new writes, not the rows already there, so fix those rows and then run ALTER TABLE ... VALIDATE CONSTRAINT",
			fk.NotValid))
	}
	if fk.NotCreated > 0 {
		outcomes = append(outcomes, fmt.Sprintf(
			"%d are not on the target at all and enforce nothing: fix the rows, then create each one from the source definition",
			fk.NotCreated))
	}
	return fmt.Sprintf("rows of the target violate foreign keys of the source; attempt %d reported them in %s on the work volume: %s",
		attempt, fk.Report, strings.Join(outcomes, "; "))
}
