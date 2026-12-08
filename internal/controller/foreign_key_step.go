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
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

// The foreign key step (spec.foreignKeys.mode Operator) validates the foreign
// keys on the target after the base copy, while the stream keeps the target
// current, so the cutover no longer waits for a serial validation. It writes
// status.foreignKeyStep and the ForeignKeysReady condition, and the cutover
// waits for that condition (see foreignKeyStepReady in follow.go).

const (
	reasonForeignKeyStepWaiting = "WaitingForBaseCopy"
	reasonForeignKeyStepRunning = "StepRunning"
	reasonForeignKeyStepRetry   = "RetryPending"
	reasonForeignKeyStepFailed  = "StepFailed"
	reasonForeignKeysNotValid   = "ForeignKeysNotValid"
	reasonForeignKeysAllValid   = "AllValid"
	reasonForeignKeysAccepted   = "NotValidAccepted"

	defaultForeignKeyJobs        = 4
	defaultForeignKeyLockTimeout = "5s"
	maxForeignKeyProblems        = 10
)

// foreignKeyStepScript runs in the runner image. The body needs bash; the Job
// shell is /bin/sh, so it writes the body to a file first. See the comment at
// the top of the body for the lines the operator reads back.
const foreignKeyStepScript = `set -eu
d=$(mktemp -d)
cat >"$d/fkeys.sh" <<'FKEYS_STEP'
` + foreignKeyStepBody + `FKEYS_STEP
exec bash "$d/fkeys.sh"
`

const foreignKeyStepBody = `set -u
# Foreign key step: validates, and with FK_CREATE=1 creates, the foreign keys of
# the source on the target while the migration streams. One line per unit:
#   FKUNIT<TAB>outcome<TAB>key<TAB>relation<TAB>detail
# and one closing line:
#   FKSUMMARY<TAB>keys<TAB>validated<TAB>violated<TAB>failed<TAB>deferred
# With FK_ANALYZE=1, one line per partitioned table and one count line come first:
#   FKANALYZE<TAB>ok|failed<TAB>relation[<TAB>error]
#   FKANALYZED<TAB>analyzed<TAB>failed
# The script exits 0 whenever it wrote the summary.
: "${FK_JOBS:=4}" "${FK_LOCK_TIMEOUT:=5s}" "${FK_LOCK_RETRIES:=30}" "${FK_CREATE:=0}" "${FK_NESTED_LOOP:=auto}"
work=$(mktemp -d)
export FK_LOCK_TIMEOUT FK_LOCK_RETRIES work

# The source's own keys, top level only. A key the source holds NOT VALID stays
# with pgcopydb, which restores it as it is.
psql "$PGCOPYDB_SOURCE_PGURI" -Xq -v ON_ERROR_STOP=1 -At -F "$(printf '\t')" -c "
SELECT n.nspname, c.relname, k.conname, pg_catalog.pg_get_constraintdef(k.oid),
       rn.nspname, rc.relname, rc.relkind = 'p'
  FROM pg_catalog.pg_constraint k
  JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_catalog.pg_class rc ON rc.oid = k.confrelid
  JOIN pg_catalog.pg_namespace rn ON rn.oid = rc.relnamespace
 WHERE k.contype = 'f' AND k.conparentid = 0 AND k.convalidated
   AND n.nspname NOT IN ('pg_catalog', 'information_schema')" >"$work/source.tsv" || {
  printf 'FKERROR\tcannot read the foreign keys of the source\n'; exit 1; }

# The plan, one unit per line: phase, group, size, key, relation, kind, nested, sql.
# Phase 1 runs the units of one group in order, the groups in parallel.
# Phase 2 adds a partitioned key on its parent once every leaf holds it valid:
# PostgreSQL then adopts the leaf keys and scans nothing.
sed "s|SOURCE_FILE|$work/source.tsv|" <<'PLAN' |
CREATE TEMP TABLE src_fk (nsp name, rel name, con name, def text, ref_nsp name, ref_rel name, ref_part bool);
\copy src_fk FROM 'SOURCE_FILE'
WITH fk AS (
  SELECT s.*, format('%I.%I', s.nsp, s.rel) AS qrel,
         to_regclass(format('%I.%I', s.nsp, s.rel)) AS relid,
         to_regclass(format('%I.%I', s.ref_nsp, s.ref_rel)) AS refid,
         CASE :'nested' WHEN 'always' THEN true WHEN 'never' THEN false ELSE s.ref_part END AS nested
    FROM src_fk s
), present AS (
  SELECT fk.*, c.relkind, k.convalidated
    FROM fk
    JOIN pg_catalog.pg_class c ON c.oid = fk.relid
    LEFT JOIN pg_catalog.pg_constraint k
      ON k.conrelid = fk.relid AND k.conname = fk.con AND k.contype = 'f'
   WHERE fk.refid IS NOT NULL
), leaf AS (
  SELECT p.*, t.relid AS leafid, lk.convalidated AS leaf_valid
    FROM present p
    CROSS JOIN LATERAL pg_catalog.pg_partition_tree(p.relid) t
    LEFT JOIN pg_catalog.pg_constraint lk
      ON lk.conrelid = t.relid AND lk.conname = p.con AND lk.contype = 'f'
   WHERE p.relkind = 'p' AND p.convalidated IS NULL AND t.isleaf AND :create = 1
)
SELECT 0, '', 0, format('%s.%I', qrel, con), qrel, 'done', false, ''
  FROM present WHERE convalidated
UNION ALL
SELECT 0, '', 0, format('%s.%I', qrel, con), qrel, 'deferred', false, ''
  FROM present WHERE convalidated IS NULL AND :create <> 1
UNION ALL
SELECT 1, relid::text, pg_catalog.pg_total_relation_size(relid), format('%s.%I', qrel, con), qrel,
       'validate', nested, format('ALTER TABLE %s VALIDATE CONSTRAINT %I', qrel, con)
  FROM present WHERE NOT convalidated
UNION ALL
SELECT 1, relid::text, pg_catalog.pg_total_relation_size(relid), format('%s.%I', qrel, con), qrel,
       u.kind, nested, u.sql
  FROM present,
       LATERAL (VALUES ('add', format('ALTER TABLE %s ADD CONSTRAINT %I %s NOT VALID', qrel, con, def)),
                       ('validate', format('ALTER TABLE %s VALIDATE CONSTRAINT %I', qrel, con))) u(kind, sql)
 WHERE convalidated IS NULL AND relkind <> 'p' AND :create = 1
UNION ALL
SELECT 1, leafid::text, pg_catalog.pg_total_relation_size(leafid), format('%s.%I', qrel, con), leafid::regclass::text,
       u.kind, nested, u.sql
  FROM leaf,
       LATERAL (VALUES ('add', format('ALTER TABLE %s ADD CONSTRAINT %I %s NOT VALID', leafid::regclass, con, def)),
                       ('validate', format('ALTER TABLE %s VALIDATE CONSTRAINT %I', leafid::regclass, con))) u(kind, sql)
 WHERE leaf_valid IS NOT TRUE AND (u.kind = 'validate' OR leaf_valid IS NULL)
UNION ALL
SELECT 2, relid::text, 0, format('%s.%I', qrel, con), qrel, 'attach', false,
       format('ALTER TABLE %s ADD CONSTRAINT %I %s', qrel, con, def)
  FROM present WHERE relkind = 'p' AND convalidated IS NULL AND :create = 1
ORDER BY 1, 3 DESC, 2, 4, 6;
PLAN
psql "$PGCOPYDB_TARGET_PGURI" -Xq -v ON_ERROR_STOP=1 -At -F "$(printf '\t')" \
  -v create="$FK_CREATE" -v nested="$FK_NESTED_LOOP" >"$work/plan.tsv" || {
  printf 'FKERROR\tcannot plan the foreign keys on the target\n'; exit 1; }

# run_unit kind key relation nested sql runs one statement in its own session
# and transaction, and retries it while it waits for a lock.
# The application_name must not start with pgcopydb: the progress sampler
# counts those backends as pgcopydb workers.
run_unit() {
  local kind=$1 key=$2 rel=$3 nested=$4 sql=$5 try=0 out set
  set="SET lock_timeout = '$FK_LOCK_TIMEOUT'; SET statement_timeout = 0; SET application_name = 'operator-fkeys-step';"
  [ "$nested" = t ] && set="$set SET enable_hashjoin = off; SET enable_mergejoin = off;"
  while :; do
    if out=$(psql "$PGCOPYDB_TARGET_PGURI" -Xq -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$set" -c "$sql" 2>&1); then
      [ "$kind" = add ] || printf 'FKUNIT\tvalidated\t%s\t%s\t\n' "$key" "$rel"
      return 0
    fi
    case "$out" in
      *"ERROR:  55P03"*)
        try=$((try + 1))
        if [ "$try" -ge "$FK_LOCK_RETRIES" ]; then
          printf 'FKUNIT\tfailed\t%s\t%s\tno lock after %s tries of lock_timeout %s\n' "$key" "$rel" "$try" "$FK_LOCK_TIMEOUT"
          return 1
        fi
        sleep $((try < 6 ? 1 << try : 60)) ;;
      *"ERROR:  23503"*)
        printf 'FKUNIT\tviolated\t%s\t%s\t%s\n' "$key" "$rel" "$(printf '%s\n' "$out" | grep -m1 '^DETAIL:' | tr '\t' ' ')"
        return 1 ;;
      *)
        printf 'FKUNIT\tfailed\t%s\t%s\t%s\n' "$key" "$rel" "$(printf '%s\n' "$out" | grep -m1 'ERROR:' | tr '\t' ' ')"
        return 1 ;;
    esac
  done
}
export -f run_unit

# run_group group runs the units of one relation in order. A failed add skips
# the validate of the same key.
run_group() {
  local skip= phase group size key rel kind nested sql
  while IFS=$'\t' read -r phase group size key rel kind nested sql; do
    [ "$phase" = 1 ] && [ "$group" = "$1" ] || continue
    [ "$skip" = "$key" ] && continue
    run_unit "$kind" "$key" "$rel" "$nested" "$sql" || skip=$key
  done <"$work/plan.tsv"
}
export -f run_group

# analyze_table relation: Phase 0 with FK_ANALYZE=1. Autovacuum never analyzes
# a partitioned table, and the plans of the validation need its statistics.
# ANALYZE and VALIDATE lock the same partitions, so all of phase 0 comes first.
analyze_table() {
  local try=0 out
  while :; do
    if out=$(psql "$PGCOPYDB_TARGET_PGURI" -Xq -v ON_ERROR_STOP=1 -v VERBOSITY=verbose \
      -c "SET lock_timeout = '$FK_LOCK_TIMEOUT'; SET statement_timeout = 0; SET application_name = 'operator-fkeys-step';" \
      -c "ANALYZE $1" 2>&1); then
      printf 'FKANALYZE\tok\t%s\n' "$1"
      return 0
    fi
    case "$out" in
      *"ERROR:  55P03"*)
        try=$((try + 1))
        if [ "$try" -lt "$FK_LOCK_RETRIES" ]; then
          sleep $((try < 6 ? 1 << try : 60))
          continue
        fi ;;
    esac
    printf 'FKANALYZE\tfailed\t%s\t%s\n' "$1" "$(printf '%s\n' "$out" | grep -m1 'ERROR:' | tr '\t' ' ')"
    return 1
  done
}
export -f analyze_table

if [ "${FK_ANALYZE:-0}" = 1 ]; then
  psql "$PGCOPYDB_TARGET_PGURI" -Xq -v ON_ERROR_STOP=1 -At -c "
SELECT format('%I.%I', n.nspname, c.relname)
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE c.relkind = 'p' AND NOT c.relispartition
   AND n.nspname NOT IN ('pg_catalog', 'information_schema')
 ORDER BY (SELECT sum(pg_catalog.pg_total_relation_size(t.relid))
             FROM pg_catalog.pg_partition_tree(c.oid) t) DESC NULLS LAST" >"$work/analyze.txt" || {
    printf 'FKERROR\tcannot list the partitioned tables of the target\n'; exit 1; }
  xargs -r -d '\n' -P "$FK_JOBS" -I{} bash -c 'analyze_table "$1"' _ {} <"$work/analyze.txt" | tee "$work/analyze.tsv"
  awk -F'\t' '{n[$2]++} END {printf "FKANALYZED\t%d\t%d\n", n["ok"], n["failed"]}' "$work/analyze.tsv"
fi

awk -F'\t' '$1 == 0 && $6 == "done"     {print "FKUNIT\tvalidated\t" $4 "\t" $5 "\t"}
            $1 == 0 && $6 == "deferred" {print "FKUNIT\tdeferred\t" $4 "\t" $5 "\tpgcopydb creates it at endpos"}' \
  "$work/plan.tsv" | tee "$work/units.tsv"
awk -F'\t' '$1 == 1 && !seen[$2]++ {print $2}' "$work/plan.tsv" |
  xargs -r -P "$FK_JOBS" -I{} bash -c 'run_group "$1"' _ {} | tee -a "$work/units.tsv"

while IFS=$'\t' read -r phase group size key rel kind nested sql; do
  [ "$phase" = 2 ] || continue
  if awk -F'\t' -v k="$key" '$3 == k && ($2 == "violated" || $2 == "failed") {f = 1} END {exit !f}' "$work/units.tsv"; then
    printf 'FKUNIT\tfailed\t%s\t%s\tnot added on the parent: a partition does not hold it valid\n' "$key" "$rel"
    continue
  fi
  run_unit attach "$key" "$rel" f "$sql"
done <"$work/plan.tsv" | tee -a "$work/units.tsv"

# Each key counts once, with its worst unit.
awk -F'\t' '$1 == "FKUNIT" {
    r = $2 == "violated" ? 4 : $2 == "failed" ? 3 : $2 == "deferred" ? 2 : 1
    if (r > w[$3]) w[$3] = r }
  END { for (k in w) { n++; c[w[k]]++ }
        printf "FKSUMMARY\t%d\t%d\t%d\t%d\t%d\n", n, c[1], c[4], c[3], c[2] }' "$work/units.tsv"
`

func foreignKeyStepRequested(m *v1beta1.Migration) bool {
	return m.Spec.ForeignKeys != nil && m.Spec.ForeignKeys.Mode == v1beta1.ForeignKeysOperator
}

// foreignKeyStepJobName is run n's Job. A name per run keeps ensureJob from
// adopting a finished run as the next one.
func foreignKeyStepJobName(m *v1beta1.Migration, run int32) string {
	return fmt.Sprintf("%s-fkeys-%d", m.Name, run)
}

// foreignKeyStepReady reports whether the step lets the cutover start: always
// without the step, otherwise once the latest run for the current retry
// finished with every key valid or with acceptNotValid.
func foreignKeyStepReady(m *v1beta1.Migration) bool {
	if !foreignKeyStepRequested(m) {
		return true
	}
	st := m.Status.ForeignKeyStep
	return st != nil && st.Outcome == v1beta1.ForeignKeyStepCompleted && st.Retry == m.Spec.ForeignKeys.Retry &&
		(st.Violated+st.Failed == 0 || m.Spec.ForeignKeys.AcceptNotValid)
}

func buildForeignKeyStepJob(m *v1beta1.Migration, runnerImage string, run int32) (*batchv1.Job, error) {
	job, err := scriptJob(m, runnerImage, foreignKeyStepJobName(m, run), foreignKeyStepScript, false)
	if err != nil {
		return nil, err
	}
	fk := m.Spec.ForeignKeys
	jobs := fk.Jobs
	if jobs == 0 {
		jobs = defaultForeignKeyJobs
	}
	lockTimeout := fk.LockTimeout
	if lockTimeout == "" {
		lockTimeout = defaultForeignKeyLockTimeout
	}
	create := "0"
	if fk.CreateWhileStreaming {
		create = "1"
	}
	analyze := "0"
	if fk.AnalyzePartitionedTables {
		analyze = "1"
	}
	nested := strings.ToLower(fk.NestedLoop)
	if nested == "" {
		nested = "auto"
	}
	c := &job.Spec.Template.Spec.Containers[0]
	c.Env = append(c.Env,
		corev1.EnvVar{Name: "FK_JOBS", Value: strconv.Itoa(int(jobs))},
		corev1.EnvVar{Name: "FK_LOCK_TIMEOUT", Value: lockTimeout},
		corev1.EnvVar{Name: "FK_CREATE", Value: create},
		corev1.EnvVar{Name: "FK_NESTED_LOOP", Value: nested},
		corev1.EnvVar{Name: "FK_ANALYZE", Value: analyze},
	)
	return job, nil
}

// reconcileForeignKeyStep starts and observes the step beside the running
// follow worker. One run starts per value of spec.foreignKeys.retry, once the
// base copy is complete and while the migration streams.
func (r *MigrationReconciler) reconcileForeignKeyStep(ctx context.Context, m *v1beta1.Migration) error {
	if !foreignKeyStepRequested(m) {
		meta.RemoveStatusCondition(&m.Status.Conditions, v1beta1.ConditionForeignKeysReady)
		return nil
	}
	st := m.Status.ForeignKeyStep
	if st != nil && st.Outcome == v1beta1.ForeignKeyStepRunning {
		if m.Status.Phase == v1beta1.PhaseCuttingOver {
			// Only a spec change can let the cutover pass a running step; its
			// statements must not compete with the drain.
			if err := r.cancelForeignKeyStep(ctx, m, "the cutover started"); err != nil {
				return err
			}
		} else if err := r.observeForeignKeyStep(ctx, m); err != nil {
			return err
		}
	}
	switch {
	case m.Status.Phase != v1beta1.PhaseStreaming && m.Status.Phase != v1beta1.PhaseCutoverPending:
	case !meta.IsStatusConditionTrue(m.Status.Conditions, v1beta1.ConditionCloneCompleted):
	case st == nil || (st.Outcome != v1beta1.ForeignKeyStepRunning && st.Retry != m.Spec.ForeignKeys.Retry):
		if err := r.startForeignKeyStep(ctx, m); err != nil {
			return err
		}
	}
	r.setForeignKeysReady(m)
	return nil
}

func (r *MigrationReconciler) startForeignKeyStep(ctx context.Context, m *v1beta1.Migration) error {
	prev := m.Status.ForeignKeyStep
	run := int32(1)
	if prev != nil {
		run = prev.Run + 1
	}
	name := foreignKeyStepJobName(m, run)
	if prev != nil && prev.JobName != "" && prev.JobName != name {
		// A finished run's Job goes, so the namespace holds one Job of the step.
		if err := r.deleteRehearsalJob(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Namespace: m.Namespace, Name: prev.JobName,
		}}); err != nil {
			return err
		}
	}
	if _, _, err := r.ensureJob(ctx, m, name, func() (*batchv1.Job, error) {
		return buildForeignKeyStepJob(m, r.RunnerImage, run)
	}); err != nil {
		return err
	}
	m.Status.ForeignKeyStep = &v1beta1.ForeignKeyStepStatus{
		Run: run, Retry: m.Spec.ForeignKeys.Retry, JobName: name, Outcome: v1beta1.ForeignKeyStepRunning,
		Message: "the foreign key step runs as Job " + name + " while the migration streams",
	}
	return nil
}

// observeForeignKeyStep records the run's start and, once its Job finished,
// what the summary line says.
func (r *MigrationReconciler) observeForeignKeyStep(ctx context.Context, m *v1beta1.Migration) error {
	st := m.Status.ForeignKeyStep
	job, err := r.rehearsalJob(ctx, m, st.JobName)
	if err != nil {
		return err
	}
	if job == nil {
		st.Outcome = v1beta1.ForeignKeyStepFailed
		st.Message = "foreign key step Job " + st.JobName + " was deleted before it finished; raise spec.foreignKeys.retry to run it again"
		st.CompletedAt = statusTime(r.currentTime())
		return nil
	}
	st.StartedAt = job.Status.StartTime
	done, _ := jobFinished(job)
	if !done {
		return nil
	}
	tail, err := r.readJobLog(ctx, m.Namespace, job.Name, verifyLogTail)
	if err != nil {
		// The next pass reads again; the outcome waits for the log.
		return err
	}
	st.CompletedAt = statusTime(jobFinishedAt(job))
	recordForeignKeyStep(st, tail, failureReason(job))
	if st.Outcome == v1beta1.ForeignKeyStepCompleted && st.Violated+st.Failed > 0 {
		r.Recorder.Eventf(m, nil, corev1.EventTypeWarning, reasonForeignKeysNotValid, "ForeignKeyStep", "%s", st.Message)
	}
	return nil
}

func (r *MigrationReconciler) cancelForeignKeyStep(ctx context.Context, m *v1beta1.Migration, reason string) error {
	st := m.Status.ForeignKeyStep
	if err := r.deleteRehearsalJob(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Namespace: m.Namespace, Name: st.JobName,
	}}); err != nil {
		return err
	}
	st.Outcome = v1beta1.ForeignKeyStepFailed
	st.Message = "canceled: " + reason
	st.CompletedAt = statusTime(r.currentTime())
	return nil
}

// recordForeignKeyStep reads the FKUNIT and FKSUMMARY lines of the step's log.
// A log without a summary is a failed run, whatever the Job says.
func recordForeignKeyStep(st *v1beta1.ForeignKeyStepStatus, tail, jobFailure string) {
	st.Problems = nil
	var summary []string
	var lastError, analyzeNote string
	for line := range strings.SplitSeq(tail, "\n") {
		f := strings.Split(strings.TrimRight(line, "\r"), "\t")
		switch f[0] {
		case "FKSUMMARY":
			summary = f
		case "FKANALYZED":
			if len(f) == 3 {
				analyzed, _ := strconv.ParseInt(f[1], 10, 32)
				failed, _ := strconv.ParseInt(f[2], 10, 32)
				st.AnalyzedTables = int32(analyzed)
				analyzeNote = fmt.Sprintf("; analyzed %d partitioned tables", analyzed)
				if failed > 0 {
					analyzeNote += fmt.Sprintf(", %d failed (see the Job log)", failed)
				}
			}
		case "FKERROR":
			if len(f) > 1 {
				lastError = f[1]
			}
		case "FKUNIT":
			if len(f) < 5 || f[1] == "validated" || f[1] == "deferred" || len(st.Problems) >= maxForeignKeyProblems {
				continue
			}
			st.Problems = append(st.Problems, v1beta1.ForeignKeyProblem{
				Key: f[2], Relation: f[3], Outcome: f[1], Detail: truncate(strings.TrimSpace(f[4]), 300),
			})
		}
	}
	counts := make([]int32, 5)
	ok := len(summary) == 6
	for i := 0; ok && i < 5; i++ {
		n, err := strconv.ParseInt(summary[i+1], 10, 32)
		ok = err == nil
		counts[i] = int32(n)
	}
	if !ok {
		st.Outcome = v1beta1.ForeignKeyStepFailed
		st.Message = "foreign key step Job wrote no summary: " + jobFailure
		if lastError != "" {
			st.Message += "; " + lastError
		}
		st.Message = truncate(st.Message+"; raise spec.foreignKeys.retry to run it again", maxDetailLen)
		return
	}
	st.Outcome = v1beta1.ForeignKeyStepCompleted
	st.Keys, st.Validated, st.Violated, st.Failed, st.Deferred = counts[0], counts[1], counts[2], counts[3], counts[4]
	took := ""
	if st.StartedAt != nil && st.CompletedAt != nil {
		took = " in " + st.CompletedAt.Sub(st.StartedAt.Time).Round(time.Second).String()
	}
	st.Message = fmt.Sprintf("the foreign key step finished%s: %d keys, %d valid, %d violated, %d failed, %d left to pgcopydb at endpos",
		took, st.Keys, st.Validated, st.Violated, st.Failed, st.Deferred) + analyzeNote
}

// setForeignKeysReady derives the condition the cutover waits for from the
// step's status.
func (r *MigrationReconciler) setForeignKeysReady(m *v1beta1.Migration) {
	st := m.Status.ForeignKeyStep
	set := func(s metav1.ConditionStatus, reason, msg string) {
		r.setCondition(m, v1beta1.ConditionForeignKeysReady, s, reason, msg)
	}
	switch {
	case st == nil:
		set(metav1.ConditionFalse, reasonForeignKeyStepWaiting,
			"the foreign key step starts once the base copy is complete; the cutover waits for it")
	case st.Outcome == v1beta1.ForeignKeyStepRunning:
		set(metav1.ConditionFalse, reasonForeignKeyStepRunning, st.Message)
	case st.Retry != m.Spec.ForeignKeys.Retry:
		set(metav1.ConditionFalse, reasonForeignKeyStepRetry,
			"spec.foreignKeys.retry changed; the next run starts while the migration streams")
	case st.Outcome == v1beta1.ForeignKeyStepFailed:
		set(metav1.ConditionFalse, reasonForeignKeyStepFailed, st.Message)
	case st.Violated+st.Failed == 0:
		set(metav1.ConditionTrue, reasonForeignKeysAllValid, st.Message)
	case m.Spec.ForeignKeys.AcceptNotValid:
		set(metav1.ConditionTrue, reasonForeignKeysAccepted,
			st.Message+"; spec.foreignKeys.acceptNotValid lets the cutover start with them")
	default:
		set(metav1.ConditionFalse, reasonForeignKeysNotValid, truncate(st.Message+
			"; the cutover waits: repair the rows (status.foreignKeyStep.problems) and raise spec.foreignKeys.retry, "+
			"or set spec.foreignKeys.acceptNotValid", maxDetailLen))
	}
}
