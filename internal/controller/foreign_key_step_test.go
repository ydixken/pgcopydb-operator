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
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/ydixken/pgcopydb-operator/api/v1beta1"
)

func TestRecordForeignKeyStep(t *testing.T) {
	violated := "FKUNIT\tviolated\tpublic.t.t_fk\tpublic.t\tDETAIL:  Key (r)=(7) is not present in table \"r\".\n"
	for name, tc := range map[string]struct {
		tail                     string
		outcome                  string
		valid, violated, problem int32
		message                  string
	}{
		"every key valid": {"FKUNIT\tvalidated\tpublic.t.t_fk\tpublic.t\t\nFKSUMMARY\t3\t2\t0\t0\t1", v1beta1.ForeignKeyStepCompleted, 2, 0, 0,
			"3 keys, 2 valid, 0 violated, 0 failed, 1 left to pgcopydb"},
		"a violated key": {violated + "FKSUMMARY\t3\t2\t1\t0\t0", v1beta1.ForeignKeyStepCompleted, 2, 1, 1, "1 violated"},
		"no summary": {"FKERROR\tcannot plan the foreign keys on the target", v1beta1.ForeignKeyStepFailed, 0, 0, 0,
			"wrote no summary: BackoffLimitExceeded; cannot plan"},
		"partitioned tables analyzed": {"FKANALYZE\tok\tpublic.cp\nFKANALYZED\t2\t1\nFKSUMMARY\t1\t1\t0\t0\t0", v1beta1.ForeignKeyStepCompleted, 1, 0, 0,
			"analyzed 2 partitioned tables, 1 failed"},
		"more problems than status keeps": {strings.Repeat(violated, 12) + "FKSUMMARY\t12\t0\t12\t0\t0",
			v1beta1.ForeignKeyStepCompleted, 0, 12, maxForeignKeyProblems, "12 violated"},
	} {
		t.Run(name, func(t *testing.T) {
			st := &v1beta1.ForeignKeyStepStatus{Outcome: v1beta1.ForeignKeyStepRunning}
			recordForeignKeyStep(st, tc.tail, "BackoffLimitExceeded")
			if st.Outcome != tc.outcome || st.Validated != tc.valid || st.Violated != tc.violated ||
				int32(len(st.Problems)) != tc.problem || !strings.Contains(st.Message, tc.message) {
				t.Fatalf("got %+v", st)
			}
		})
	}
}

func TestForeignKeyStepReady(t *testing.T) {
	step := func(outcome string, retry, violated int32) *v1beta1.ForeignKeyStepStatus {
		return &v1beta1.ForeignKeyStepStatus{Outcome: outcome, Retry: retry, Violated: violated}
	}
	for name, tc := range map[string]struct {
		spec *v1beta1.ForeignKeyStepOptions
		st   *v1beta1.ForeignKeyStepStatus
		want bool
	}{
		"no step":                {nil, nil, true},
		"pgcopydb mode":          {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysPgcopydb}, nil, true},
		"not started":            {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}, nil, false},
		"step running":           {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}, step(v1beta1.ForeignKeyStepRunning, 0, 0), false},
		"all valid":              {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}, step(v1beta1.ForeignKeyStepCompleted, 0, 0), true},
		"violated":               {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}, step(v1beta1.ForeignKeyStepCompleted, 0, 1), false},
		"violated and accepted":  {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, AcceptNotValid: true}, step(v1beta1.ForeignKeyStepCompleted, 0, 1), true},
		"valid for an old retry": {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, Retry: 1}, step(v1beta1.ForeignKeyStepCompleted, 0, 0), false},
		"failed run":             {&v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, AcceptNotValid: true}, step(v1beta1.ForeignKeyStepFailed, 0, 0), false},
	} {
		t.Run(name, func(t *testing.T) {
			m := validMigration("fk-ready")
			m.Spec.ForeignKeys = tc.spec
			m.Status.ForeignKeyStep = tc.st
			if got := foreignKeyStepReady(m); got != tc.want {
				t.Fatalf("foreignKeyStepReady = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBuildForeignKeyStepJob(t *testing.T) {
	m := validMigration("fk-job")
	m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator}
	job, err := buildForeignKeyStepJob(m, testRunnerImage, 3)
	if err != nil {
		t.Fatal(err)
	}
	env := job.Spec.Template.Spec.Containers[0].Env
	if job.Name != "fk-job-fkeys-3" || envValue(env, "FK_JOBS") != "4" || envValue(env, "FK_LOCK_TIMEOUT") != "5s" ||
		envValue(env, "FK_CREATE") != "0" || envValue(env, "FK_NESTED_LOOP") != "auto" {
		t.Fatalf("defaults: %s %v", job.Name, env)
	}
	m.Spec.ForeignKeys = &v1beta1.ForeignKeyStepOptions{Mode: v1beta1.ForeignKeysOperator, Jobs: 16, LockTimeout: "2s",
		NestedLoop: "Never", CreateWhileStreaming: true, AnalyzePartitionedTables: true}
	job, err = buildForeignKeyStepJob(m, testRunnerImage, 1)
	if err != nil {
		t.Fatal(err)
	}
	env = job.Spec.Template.Spec.Containers[0].Env
	if envValue(env, "FK_JOBS") != "16" || envValue(env, "FK_LOCK_TIMEOUT") != "2s" ||
		envValue(env, "FK_CREATE") != "1" || envValue(env, "FK_NESTED_LOOP") != "never" || envValue(env, "FK_ANALYZE") != "1" {
		t.Fatalf("set: %v", env)
	}
}

// The progress sampler counts backends named pgcopydb% as pgcopydb workers, so
// a step session with such a name would read as a copy still running.
func TestForeignKeyStepSessionsAreNoPgcopydbWorkers(t *testing.T) {
	for line := range strings.SplitSeq(foreignKeyStepBody, "\n") {
		if _, name, ok := strings.Cut(line, "application_name = '"); ok && strings.HasPrefix(name, "pgcopydb") {
			t.Fatalf("step session named like a pgcopydb worker: %s", line)
		}
	}
}

const fkSchemaSQL = `CREATE TABLE ref (id int PRIMARY KEY);
CREATE TABLE ref_p (id int PRIMARY KEY) PARTITION BY HASH (id);
CREATE TABLE ref_p0 PARTITION OF ref_p FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE ref_p1 PARTITION OF ref_p FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE TABLE c1 (id int PRIMARY KEY, ref_id int);
CREATE TABLE cp (id int, ref_id int, refp_id int, PRIMARY KEY (id)) PARTITION BY HASH (id);
CREATE TABLE cp0 PARTITION OF cp FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE cp1 PARTITION OF cp FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE cp2 PARTITION OF cp FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE cp3 PARTITION OF cp FOR VALUES WITH (MODULUS 4, REMAINDER 3);
CREATE TABLE cnv (id int PRIMARY KEY, ref_id int);
CREATE TABLE corph (id int PRIMARY KEY, ref_id int);
INSERT INTO ref SELECT g FROM generate_series(1, 1000) g;
INSERT INTO ref_p SELECT g FROM generate_series(1, 1000) g;
INSERT INTO c1 SELECT g, g FROM generate_series(1, 1000) g;
INSERT INTO cp SELECT g, g, g FROM generate_series(1, 1000) g;
INSERT INTO cnv SELECT g, g FROM generate_series(1, 1000) g;
INSERT INTO corph SELECT g, g FROM generate_series(1, 1000) g;`

const fkSourceKeysSQL = `ALTER TABLE c1 ADD CONSTRAINT c1_ref_fk FOREIGN KEY (ref_id) REFERENCES ref (id);
ALTER TABLE cp ADD CONSTRAINT cp_ref_fk FOREIGN KEY (ref_id) REFERENCES ref (id) ON DELETE CASCADE;
ALTER TABLE cp ADD CONSTRAINT cp_refp_fk FOREIGN KEY (refp_id) REFERENCES ref_p (id);
ALTER TABLE cnv ADD CONSTRAINT cnv_ref_fk FOREIGN KEY (ref_id) REFERENCES ref (id);
ALTER TABLE corph ADD CONSTRAINT corph_ref_fk FOREIGN KEY (ref_id) REFERENCES ref (id);`

// fkTargetSQL leaves one orphan row and one key NOT VALID, as pgcopydb's skip
// mode does.
const fkTargetSQL = `INSERT INTO corph VALUES (5000, 4242);
ALTER TABLE cnv ADD CONSTRAINT cnv_ref_fk FOREIGN KEY (ref_id) REFERENCES ref (id) NOT VALID;`

// TestForeignKeyStepScript runs the step against two scratch databases: the
// keys pgcopydb would create at endpos, a partitioned table (per leaf, then
// attached to the parent), a partitioned reference, a key already NOT VALID,
// and a key that an orphan row violates.
func TestForeignKeyStepScript(t *testing.T) {
	admin := os.Getenv("PGCOPYDB_TEST_PGURI")
	if admin == "" {
		t.Skip("set PGCOPYDB_TEST_PGURI to exercise the foreign key step SQL")
	}
	psql := func(t *testing.T, uri, sql string) string {
		t.Helper()
		out, err := exec.Command("psql", uri, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", sql).CombinedOutput()
		if err != nil {
			t.Fatalf("psql: %v\n%s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	uris := map[string]string{}
	for _, side := range []string{"src", "tgt"} {
		db := fmt.Sprintf("pgm_fk_%s_%d", side, time.Now().UnixNano())
		psql(t, admin, "CREATE DATABASE "+db+" TEMPLATE template0")
		t.Cleanup(func() { psql(t, admin, "DROP DATABASE "+db+" WITH (FORCE)") })
		u, err := url.Parse(admin)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + db
		uris[side] = u.String()
		psql(t, uris[side], fkSchemaSQL)
	}
	psql(t, uris["src"], fkSourceKeysSQL)
	psql(t, uris["tgt"], fkTargetSQL)

	step := func(t *testing.T, create string, extra ...string) string {
		t.Helper()
		cmd := exec.Command("bash", "-c", foreignKeyStepBody)
		cmd.Env = append(os.Environ(), "PGCOPYDB_SOURCE_PGURI="+uris["src"], "PGCOPYDB_TARGET_PGURI="+uris["tgt"],
			"FK_CREATE="+create, "FK_JOBS=3", "FK_LOCK_TIMEOUT=2s")
		cmd.Env = append(cmd.Env, extra...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("step: %v\n%s", err, out)
		}
		return string(out)
	}

	// Without createWhileStreaming only the key already on the target runs.
	if out := step(t, "0"); !strings.Contains(out, "FKSUMMARY\t5\t1\t0\t0\t4") {
		t.Fatalf("validate only:\n%s", out)
	}
	// Autovacuum never analyzes a partitioned table: before the step, neither parent has statistics.
	parentStats := `SELECT count(DISTINCT tablename) FROM pg_stats WHERE tablename IN ('cp', 'ref_p') AND inherited`
	if got := psql(t, uris["tgt"], parentStats); got != "0" {
		t.Fatalf("parents with statistics before the step: %s", got)
	}
	out := step(t, "1", "FK_ANALYZE=1")
	if !strings.Contains(out, "FKANALYZED\t2\t0") || psql(t, uris["tgt"], parentStats) != "2" {
		t.Fatalf("analyze:\n%s", out)
	}
	if !strings.Contains(out, "FKSUMMARY\t5\t4\t1\t0\t0") ||
		!strings.Contains(out, "FKUNIT\tviolated\tpublic.corph.corph_ref_fk\tpublic.corph\tDETAIL:  Key (ref_id)=(4242)") {
		t.Fatalf("create:\n%s", out)
	}
	// Each leaf key belongs to its parent's key: PostgreSQL adopted it rather
	// than adding a second key with a scan.
	got := psql(t, uris["tgt"], `SELECT string_agg(format('%s %s %s %s', conrelid::regclass, conname, convalidated, conparentid <> 0), ',' ORDER BY conrelid::regclass::text, conname)
		FROM pg_constraint WHERE contype = 'f' AND conname IN ('cp_ref_fk', 'corph_ref_fk')`)
	want := "corph corph_ref_fk f f,cp cp_ref_fk t f,cp0 cp_ref_fk t t,cp1 cp_ref_fk t t," +
		"cp2 cp_ref_fk t t,cp3 cp_ref_fk t t"
	if got != want {
		t.Fatalf("target keys:\n got %s\nwant %s", got, want)
	}
	// A second run finds the work done and reports the same violation.
	if out := step(t, "1"); !strings.Contains(out, "FKSUMMARY\t5\t4\t1\t0\t0") {
		t.Fatalf("rerun:\n%s", out)
	}
}
