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

package progress

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ydixken/pgcopydb-operator/internal/conn"
)

// patchedVersion is the allowlisted fixture version across these tests.
const patchedVersion = "0.18.396.g9dce9c8"

const fkHardeningPatchedVersion = "0.18.379.g85d487d"

const fkViolationPatchedVersion = "0.18.363.g7e51038"

const rawSpoolPatchedVersion = "0.18.357.gbed9234"

const applyStmtCachePatchedVersion = "0.18.168.ge8eec0f"

const publicationSkipPatchedVersion = "0.18.159.g9d8b660"

const walWorkersPatchedVersion = "0.18.157.g5fa0950"

const comparePatchedVersion = "0.18.144.g86bf908"

const deferIndexesPatchedVersion = "0.18.136.gb42f560"

const constraintPatchedVersion = "0.18.132.gd4a2db1"

const allDatabasesPatchedVersion = "0.18.129.gd7547b5"

const splitResumePatchedVersion = "0.18.112.g4c61e97"

const tcpKeepalivePatchedVersion = "0.18.109.gbec4ebb"

const snapshotPatchedVersion = "0.18.104.g362a559"

const outputDBPatchedVersion = "0.18.98.g944abcc"

const applyGroupPatchedVersion = "0.18.94.gbaa94ee"

const statusIntervalPatchedVersion = "0.18.76.gf9b328b"

const identifySystemPatchedVersion = "0.18.74.gc682dce"

const receiveDrainPatchedVersion = "0.18.72.g2aa91e7"

const followFixesPatchedVersion = "0.18.70.gbb8dbfc"

const nullMatchPatchedVersion = "0.18.39.g93eda1d"

const resumeErrorPatchedVersion = "0.18.36.g972e221"

const rlsPatchedVersion = "0.18.34.g7fddd6f"

const partitionPatchedVersion = "0.18.22.g22e29c3"

const bootstrapPatchedVersion = "0.18.15.gea2dc96"

const keepalivePatchedVersion = "0.18.13.g4873c18"

const previousPatchedVersion = "0.18.10.gaadc4bf"

const oldestPatchedVersion = "0.18.5.ge37d2bd"

// fakeExec scripts the podexec surface: tests choose the pod lookup result
// and the exec output, and read back what was executed.
type fakeExec struct {
	pod          string
	podErr       error
	out          []byte
	execErr      error
	argv         []string
	calls        int
	goneOnExec   bool
	podErrOnExec error
}

func (f *fakeExec) RunningPod(context.Context, string, string) (string, error) {
	f.calls++
	return f.pod, f.podErr
}

func (f *fakeExec) InPod(_ context.Context, _, _ string, argv []string) ([]byte, error) {
	f.calls++
	f.argv = argv
	if f.goneOnExec {
		f.pod = ""
	}
	if f.podErrOnExec != nil {
		f.podErr = f.podErrOnExec
	}
	return f.out, f.execErr
}

func TestNewFromExec_DropsInvalidVersions(t *testing.T) {
	p := NewFromExec(&fakeExec{}, []string{
		patchedVersion,
		"1.0-beta_2",
		"0.18;rm -rf /",
		"$(reboot)",
		"a b",
		"*",
		"",
	})
	want := []string{patchedVersion, "1.0-beta_2"}
	if len(p.allowed) != len(want) {
		t.Fatalf("allowed = %v, want %v", p.allowed, want)
	}
	for i, v := range want {
		if p.allowed[i] != v {
			t.Fatalf("allowed = %v, want %v", p.allowed, want)
		}
	}
}

func TestGateScript(t *testing.T) {
	p := NewFromExec(&fakeExec{}, []string{patchedVersion, fkHardeningPatchedVersion, fkViolationPatchedVersion, rawSpoolPatchedVersion, applyStmtCachePatchedVersion, publicationSkipPatchedVersion, walWorkersPatchedVersion, comparePatchedVersion, deferIndexesPatchedVersion, constraintPatchedVersion, allDatabasesPatchedVersion, splitResumePatchedVersion, tcpKeepalivePatchedVersion, snapshotPatchedVersion, outputDBPatchedVersion, applyGroupPatchedVersion, statusIntervalPatchedVersion, identifySystemPatchedVersion, receiveDrainPatchedVersion, followFixesPatchedVersion, nullMatchPatchedVersion, resumeErrorPatchedVersion, rlsPatchedVersion, partitionPatchedVersion, bootstrapPatchedVersion, keepalivePatchedVersion, previousPatchedVersion, oldestPatchedVersion})
	s := p.GateScript()
	for _, want := range []string{
		// The pattern list opens with "(", and that is asserted on the text
		// rather than by parsing the script, because the shells that reject
		// the bare form are not the ones a CI runner has: bash 3.2 refuses
		// it, bash 4.0 and everything after parse it, and so does dash
		// (measured). A parse check would therefore pass on a tree that has
		// the bug, which is the one thing this test exists to prevent. The
		// verify Job embeds this script inside $( ), where the bare form is
		// ambiguous, so the leading "(" is the property, not the parse.
		"\n(0.18.396.g9dce9c8|0.18.379.g85d487d|0.18.363.g7e51038|0.18.357.gbed9234|0.18.168.ge8eec0f|0.18.159.g9d8b660|0.18.157.g5fa0950|0.18.144.g86bf908|0.18.136.gb42f560|0.18.132.gd4a2db1|0.18.129.gd7547b5|0.18.112.g4c61e97|0.18.109.gbec4ebb|0.18.104.g362a559|0.18.98.g944abcc|0.18.94.gbaa94ee|0.18.76.gf9b328b|0.18.74.gc682dce|0.18.72.g2aa91e7|0.18.70.gbb8dbfc|0.18.39.g93eda1d|0.18.36.g972e221|0.18.34.g7fddd6f|0.18.22.g22e29c3|0.18.15.gea2dc96|0.18.13.g4873c18|0.18.10.gaadc4bf|0.18.5.ge37d2bd) pgcopydb list progress",
		"pgcopydb list progress --json --dir /work/pgcopydb",
		"v=${v#pgcopydb version }",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("gate script misses %q:\n%s", want, s)
		}
	}
}

// stubPgcopydb drops a pgcopydb stand-in on PATH that reports the given
// version and answers `list progress` with canned JSON.
func stubPgcopydb(t *testing.T, version string) string {
	t.Helper()
	dir := t.TempDir()
	stub := `#!/bin/sh
case "$1" in
--version)
  echo "pgcopydb version ` + version + `"
  echo "compiled with PostgreSQL 18.0"
  ;;
list)
  echo '{"tables":{"total":2,"done":1}}'
  ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "pgcopydb"), []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestGateScript_Disabled: an empty allowlist renders no script. Rendering
// the case statement with no pattern would be a syntax error, and the verify
// Job embeds whatever comes back into a larger script, so "the poll is off"
// has to mean nothing is emitted rather than something that cannot parse.
func TestGateScript_Disabled(t *testing.T) {
	for name, versions := range map[string][]string{
		"nil":                 nil,
		"empty":               {},
		"all entries invalid": {"; rm -rf /", "$(id)"},
	} {
		if s := NewFromExec(&fakeExec{}, versions).GateScript(); s != "" {
			t.Errorf("%s allowlist must render nothing, got:\n%s", name, s)
		}
	}
}

// TestGateScript_UnderSh proves the gate on a real shell: an allowlisted
// version opens it, any other version produces no output and a zero exit,
// and every allowlist shape renders something a shell will accept.
func TestGateScript_UnderSh(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("no sh available: %v", err)
	}
	p := NewFromExec(&fakeExec{}, []string{patchedVersion, fkHardeningPatchedVersion, fkViolationPatchedVersion, rawSpoolPatchedVersion, applyStmtCachePatchedVersion, publicationSkipPatchedVersion, walWorkersPatchedVersion, comparePatchedVersion, deferIndexesPatchedVersion, constraintPatchedVersion, allDatabasesPatchedVersion, splitResumePatchedVersion, tcpKeepalivePatchedVersion, snapshotPatchedVersion, outputDBPatchedVersion, applyGroupPatchedVersion, statusIntervalPatchedVersion, identifySystemPatchedVersion, receiveDrainPatchedVersion, followFixesPatchedVersion, nullMatchPatchedVersion, resumeErrorPatchedVersion, rlsPatchedVersion, partitionPatchedVersion, bootstrapPatchedVersion, keepalivePatchedVersion, previousPatchedVersion, oldestPatchedVersion})
	for version, want := range map[string]string{
		patchedVersion:                `{"tables":{"total":2,"done":1}}` + "\n",
		fkHardeningPatchedVersion:     `{"tables":{"total":2,"done":1}}` + "\n",
		fkViolationPatchedVersion:     `{"tables":{"total":2,"done":1}}` + "\n",
		rawSpoolPatchedVersion:        `{"tables":{"total":2,"done":1}}` + "\n",
		applyStmtCachePatchedVersion:  `{"tables":{"total":2,"done":1}}` + "\n",
		publicationSkipPatchedVersion: `{"tables":{"total":2,"done":1}}` + "\n",
		walWorkersPatchedVersion:      `{"tables":{"total":2,"done":1}}` + "\n",
		comparePatchedVersion:         `{"tables":{"total":2,"done":1}}` + "\n",
		deferIndexesPatchedVersion:    `{"tables":{"total":2,"done":1}}` + "\n",
		constraintPatchedVersion:      `{"tables":{"total":2,"done":1}}` + "\n",
		allDatabasesPatchedVersion:    `{"tables":{"total":2,"done":1}}` + "\n",
		splitResumePatchedVersion:     `{"tables":{"total":2,"done":1}}` + "\n",
		tcpKeepalivePatchedVersion:    `{"tables":{"total":2,"done":1}}` + "\n",
		snapshotPatchedVersion:        `{"tables":{"total":2,"done":1}}` + "\n",
		outputDBPatchedVersion:        `{"tables":{"total":2,"done":1}}` + "\n",
		applyGroupPatchedVersion:      `{"tables":{"total":2,"done":1}}` + "\n",
		statusIntervalPatchedVersion:  `{"tables":{"total":2,"done":1}}` + "\n",
		identifySystemPatchedVersion:  `{"tables":{"total":2,"done":1}}` + "\n",
		receiveDrainPatchedVersion:    `{"tables":{"total":2,"done":1}}` + "\n",
		followFixesPatchedVersion:     `{"tables":{"total":2,"done":1}}` + "\n",
		nullMatchPatchedVersion:       `{"tables":{"total":2,"done":1}}` + "\n",
		resumeErrorPatchedVersion:     `{"tables":{"total":2,"done":1}}` + "\n",
		rlsPatchedVersion:             `{"tables":{"total":2,"done":1}}` + "\n",
		partitionPatchedVersion:       `{"tables":{"total":2,"done":1}}` + "\n",
		bootstrapPatchedVersion:       `{"tables":{"total":2,"done":1}}` + "\n",
		keepalivePatchedVersion:       `{"tables":{"total":2,"done":1}}` + "\n",
		previousPatchedVersion:        `{"tables":{"total":2,"done":1}}` + "\n",
		oldestPatchedVersion:          `{"tables":{"total":2,"done":1}}` + "\n",
		"0.18":                        "",
		"0.18.396.g9dce9c8-extra":     "",
		"0.18.379.g85d487d-extra":     "",
		"0.18.363.g7e51038-extra":     "",
		"0.18.357.gbed9234-extra":     "",
		"0.18.168.ge8eec0f-extra":     "",
		"0.18.159.g9d8b660-extra":     "",
		"0.18.157.g5fa0950-extra":     "",
		"0.18.144.g86bf908-extra":     "",
		"0.18.136.gb42f560-extra":     "",
		"0.18.132.gd4a2db1-extra":     "",
		"0.18.129.gd7547b5-extra":     "",
		"0.18.112.g4c61e97-extra":     "",
		"0.18.109.gbec4ebb-extra":     "",
		"0.18.104.g362a559-extra":     "",
		"0.18.98.g944abcc-extra":      "",
		"0.18.94.gbaa94ee-extra":      "",
		"0.18.76.gf9b328b-extra":      "",
		"0.18.74.gc682dce-extra":      "",
		"0.18.72.g2aa91e7-extra":      "",
		"0.18.70.gbb8dbfc-extra":      "",
		"0.18.39.g93eda1d-extra":      "",
		"0.18.36.g972e221-extra":      "",
		"0.18.34.g7fddd6f-extra":      "",
		"0.18.22.g22e29c3-extra":      "",
		"0.18.15.gea2dc96-extra":      "",
		"0.18.13.g4873c18-extra":      "",
		"0.18.10.gaadc4bf-extra":      "",
		"0.18.5.ge37d2bd-extra":       "",
	} {
		cmd := exec.Command(sh, "-c", p.GateScript())
		cmd.Env = append(os.Environ(), "PATH="+stubPgcopydb(t, version)+":"+os.Getenv("PATH"))
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("version %s: %v", version, err)
		}
		if string(out) != want {
			t.Errorf("version %s: output %q, want %q", version, out, want)
		}
	}
	// The disabled gate has to parse too: it is pasted into the verify Job's
	// script, where a syntax error would be the whole file's problem.
	for _, versions := range [][]string{nil, {patchedVersion}, {patchedVersion, fkHardeningPatchedVersion, fkViolationPatchedVersion, rawSpoolPatchedVersion, applyStmtCachePatchedVersion, publicationSkipPatchedVersion, walWorkersPatchedVersion, comparePatchedVersion, deferIndexesPatchedVersion, constraintPatchedVersion, allDatabasesPatchedVersion, splitResumePatchedVersion, tcpKeepalivePatchedVersion, snapshotPatchedVersion, outputDBPatchedVersion, applyGroupPatchedVersion, statusIntervalPatchedVersion, identifySystemPatchedVersion, receiveDrainPatchedVersion, followFixesPatchedVersion, nullMatchPatchedVersion, resumeErrorPatchedVersion, rlsPatchedVersion, partitionPatchedVersion, bootstrapPatchedVersion, keepalivePatchedVersion, previousPatchedVersion, oldestPatchedVersion}} {
		script := NewFromExec(&fakeExec{}, versions).GateScript()
		if err := exec.Command(sh, "-n", "-c", script).Run(); err != nil {
			t.Errorf("allowlist %v renders a script sh rejects: %v\n%s", versions, err, script)
		}
	}
}

func ptr(n int64) *int64 { return &n }

// noWaits is the syncrep= line of a target where no session waits for a standby.
const noWaits = "syncrep=0 0 0\n"

func eq(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func TestSample(t *testing.T) {
	ctx := context.Background()
	// Five fields a side: database size, tables, tables holding rows, indexes,
	// table bytes; the source adds a sixth, the tables it holds rows in that
	// the target holds none in, and names them on a third line.
	none := &SyncRepWait{}
	// A healthy pair of sides with no schema yet, for the cases about the syncrep= line.
	sides := "source=1 0 0 0 0 0\ntarget=1 0 0 0 0\n"
	for name, tc := range map[string]struct {
		out        string
		src, tgt   *int64
		wantCounts *RelationCounts
		syncRep    *SyncRepWait
		lost       map[string]string
	}{
		"mid copy": {
			out:     "source=1073741824 60 60 85 48000000000 37\ntarget=536870912 60 23 0 12000000000\nowed=public.a, public.b\n" + noWaits,
			syncRep: none,
			src:     ptr(1073741824), tgt: ptr(536870912),
			wantCounts: &RelationCounts{
				TablesTotal: 60, TablesDone: 23,
				IndexesTotal: 85, IndexesDone: 0,
				BytesTotal: 48000000000, BytesDone: 12000000000,
				EmptyOnTarget: "public.a, public.b",
			},
		},
		"index build under way": {
			out:     "source=1073741824 60 60 85 48000000000 0\ntarget=1000000000 60 60 41 47000000000\nowed=\n" + noWaits,
			syncRep: none,
			src:     ptr(1073741824), tgt: ptr(1000000000),
			wantCounts: &RelationCounts{
				TablesTotal: 60, TablesDone: 60,
				IndexesTotal: 85, IndexesDone: 41,
				BytesTotal: 48000000000, BytesDone: 47000000000,
			},
		},
		// The shape of issue #277: pgcopydb called every table done while
		// one, populated on the source, held no rows on the target. Storage
		// read 57 of 57 for it, since a TOAST relation occupies a page from
		// the schema restore on; the owed count reads 56, and the name rides
		// along for the condition message.
		"table empty on the target": {
			out:     "source=10134634496 57 57 81 10134634496 1\ntarget=9247000000 57 56 81 9247000000\nowed=public.documents\n" + noWaits,
			syncRep: none,
			src:     ptr(10134634496), tgt: ptr(9247000000),
			wantCounts: &RelationCounts{
				TablesTotal: 57, TablesDone: 56,
				IndexesTotal: 81, IndexesDone: 81,
				BytesTotal: 10134634496, BytesDone: 9247000000,
				EmptyOnTarget: "public.documents",
			},
		},
		// A table empty on both sides owes nothing and counts done, so a
		// finished copy reads whole without anything rounding it up.
		"table empty on both sides": {
			out:     "source=1000 3 2 4 500 0\ntarget=900 3 2 4 480\nowed=\n" + noWaits,
			syncRep: none,
			src:     ptr(1000), tgt: ptr(900),
			wantCounts: &RelationCounts{
				TablesTotal: 3, TablesDone: 3,
				IndexesTotal: 4, IndexesDone: 4,
				BytesTotal: 500, BytesDone: 480,
			},
		},
		// The all-databases script prints no owed line; nothing is named.
		"no owed line": {
			out:     "source=1000 3 3 4 500 0\ntarget=900 3 3 4 480\n" + noWaits,
			syncRep: none,
			src:     ptr(1000), tgt: ptr(900),
			wantCounts: &RelationCounts{
				TablesTotal: 3, TablesDone: 3,
				IndexesTotal: 4, IndexesDone: 4,
				BytesTotal: 500, BytesDone: 480,
			},
		},
		// The schema restore has not run yet, so there is a size but nothing
		// to count. 0 of 0 is an absent sample, not progress.
		"target has no schema": {
			out:     "source=1073741824 60 60 85 48000000000 0\ntarget=8388608 0 0 0 0\nowed=\n" + noWaits,
			syncRep: none,
			src:     ptr(1073741824), tgt: ptr(8388608),
		},
		// One side unreadable: its size goes too, and counts need both, so a
		// name on the owed line has no count to ride with.
		"source failed": {
			out:     "source=\ntarget=536870912 60 23 0 12000000000\nowed=\n" + noWaits,
			syncRep: none,
			tgt:     ptr(536870912),
			lost:    map[string]string{sourceSide: ""},
		},
		"target failed": {
			out:     "source=1073741824 60 60 85 48000000000 1\ntarget=\nowed=public.orders\n" + noWaits,
			syncRep: none,
			src:     ptr(1073741824),
			lost:    map[string]string{targetSide: ""},
		},
		// The script names what psql said, so the log can carry it.
		"target timed out": {
			out:     "target_error=ERROR:  canceling statement due to statement timeout \nsource=1073741824 0 0 0 0 0\ntarget=\nowed=\n" + noWaits,
			syncRep: none,
			src:     ptr(1073741824),
			lost:    map[string]string{targetSide: "ERROR:  canceling statement due to statement timeout"},
		},
		"target refused the connection": {
			out:     "target_error=psql: error: connection to server at \"db\" (10.0.0.1), port 5432 failed: Connection refused \nsource=1 0 0 0 0 0\ntarget=\n" + noWaits,
			syncRep: none,
			src:     ptr(1),
			lost:    map[string]string{targetSide: `psql: error: connection to server at "db" (10.0.0.1), port 5432 failed: Connection refused`},
		},
		"source rejected the password": {
			out:     "source_error=FATAL:  password authentication failed for user \"app\"\nsource=\ntarget=1 0 0 0 0\n" + noWaits,
			syncRep: none,
			tgt:     ptr(1),
			lost:    map[string]string{sourceSide: `FATAL:  password authentication failed for user "app"`},
		},
		// libpq echoes a URI it cannot parse, password and all; the log must not.
		"target URI unparsable": {
			out:     "target_error=psql: error: invalid percent-encoded token: \"hunter%zz2\"\nsource=1 0 0 0 0 0\ntarget=\n" + noWaits,
			syncRep: none,
			src:     ptr(1),
			lost:    map[string]string{targetSide: withheldReason},
		},
		// dash reports a SIGKILLed child on stderr; that is not a server error.
		"target killed": {
			out:     "target_error=Killed \nsource=1 0 0 0 0 0\ntarget=\n" + noWaits,
			syncRep: none,
			src:     ptr(1),
			lost:    map[string]string{targetSide: withheldReason},
		},
		// A source row that is short or not numeric kills the counts, which
		// need both sides, but the target answered and its size still stands.
		"short source row":    {out: "source=1 60 60 85 48\ntarget=1 60 23 0 12\n" + noWaits, syncRep: none, tgt: ptr(1), lost: map[string]string{sourceSide: ""}},
		"source not a number": {out: "source=1 60 60 85 48 oom\ntarget=1 60 23 0 12\n" + noWaits, syncRep: none, tgt: ptr(1), lost: map[string]string{sourceSide: ""}},
		"no output":           {out: "", lost: map[string]string{sourceSide: "", targetSide: "", syncRepKey: ""}},
		// Three integers or nothing: a line that is missing, empty, short or not numeric
		// is unknown, never zero waiters.
		"syncrep waits":       {out: sides + "syncrep=2 45 1\n", src: ptr(1), tgt: ptr(1), syncRep: &SyncRepWait{Waiting: 2, OldestSeconds: 45, PgcopydbNamed: 1}},
		"syncrep missing":     {out: sides, src: ptr(1), tgt: ptr(1), lost: map[string]string{syncRepKey: ""}},
		"syncrep empty":       {out: sides + "syncrep=\n", src: ptr(1), tgt: ptr(1), lost: map[string]string{syncRepKey: ""}},
		"syncrep short":       {out: sides + "syncrep=1 2\n", src: ptr(1), tgt: ptr(1), lost: map[string]string{syncRepKey: ""}},
		"syncrep not numbers": {out: sides + "syncrep=a b c\n", src: ptr(1), tgt: ptr(1), lost: map[string]string{syncRepKey: ""}},
		"syncrep timed out": {
			out: "syncrep_error=ERROR:  canceling statement due to statement timeout \n" + sides + "syncrep=\n",
			src: ptr(1), tgt: ptr(1),
			lost: map[string]string{syncRepKey: "ERROR:  canceling statement due to statement timeout"},
		},
		"syncrep URI unparsable": {
			out: "syncrep_error=psql: error: invalid percent-encoded token: \"hunter%zz2\"\n" + sides + "syncrep=\n",
			src: ptr(1), tgt: ptr(1),
			lost: map[string]string{syncRepKey: withheldReason},
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeExec{pod: "p", out: []byte(tc.out)}
			got, err := NewFromExec(f, nil).Sample(ctx, "ns", "job", false)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got == nil {
				t.Fatal("got no sample at all")
			}
			if !eq(got.SourceSize, tc.src) || !eq(got.TargetSize, tc.tgt) {
				t.Errorf("sizes = %v/%v, want %v/%v", got.SourceSize, got.TargetSize, tc.src, tc.tgt)
			}
			switch {
			case tc.wantCounts == nil && got.Counts != nil:
				t.Errorf("counts = %+v, want none", got.Counts)
			case tc.wantCounts != nil && got.Counts == nil:
				t.Errorf("no counts, want %+v", tc.wantCounts)
			case tc.wantCounts != nil && *got.Counts != *tc.wantCounts:
				t.Errorf("counts = %+v, want %+v", got.Counts, tc.wantCounts)
			}
			switch {
			case tc.syncRep == nil && got.SyncRep != nil:
				t.Errorf("syncrep = %+v, want unknown", *got.SyncRep)
			case tc.syncRep != nil && got.SyncRep == nil:
				t.Errorf("syncrep unknown, want %+v", *tc.syncRep)
			case tc.syncRep != nil && *got.SyncRep != *tc.syncRep:
				t.Errorf("syncrep = %+v, want %+v", *got.SyncRep, *tc.syncRep)
			}
			if !maps.Equal(got.Lost, tc.lost) {
				t.Errorf("lost = %q, want %q", got.Lost, tc.lost)
			}
		})
	}
}

// A lost side logs once when it stops answering and once when it answers
// again, not on every pass: the sampler runs every ten seconds.
func TestSample_LogsLostSidesOnTransition(t *testing.T) {
	var buf bytes.Buffer
	ctx := logf.IntoContext(context.Background(), zap.New(zap.WriteTo(&buf)))
	f := &fakeExec{pod: "p"}
	p := NewFromExec(f, nil)
	healthy := "source=1 1 1 0 8 0\ntarget=1 1 1 0 8\nowed=\n" + noWaits
	timedOut := "target_error=ERROR:  canceling statement due to statement timeout\nsource=1 0 0 0 0 0\ntarget=\nowed=\n" + noWaits
	syncRepTimedOut := "syncrep_error=ERROR:  canceling statement due to statement timeout\nsource=1 1 1 0 8 0\ntarget=1 1 1 0 8\nowed=\nsyncrep=\n"
	for i, step := range []struct {
		out  string
		want []string
	}{
		{healthy, nil},
		{timedOut, []string{`"msg":"progress sample lost a side; status keeps its last progress until it answers again","job":"ns/job","side":"target","reason":"ERROR:  canceling statement due to statement timeout"`}},
		{timedOut, nil},
		{healthy, []string{`"msg":"progress sample side answers again","job":"ns/job","side":"target"`}},
		{healthy, nil},
		{syncRepTimedOut, []string{`"msg":"progress sample lost the SyncRep count; until it answers again, CommitsBlocked stays True or turns Unknown","job":"ns/job","side":"syncrep","reason":"ERROR:  canceling statement due to statement timeout"`}},
		{syncRepTimedOut, nil},
		{healthy, []string{`"msg":"progress sample side answers again","job":"ns/job","side":"syncrep"`}},
		{"", []string{`"side":"source","reason":""`, `"side":"target","reason":""`, `"side":"syncrep","reason":""`}},
	} {
		buf.Reset()
		f.out = []byte(step.out)
		if _, err := p.Sample(ctx, "ns", "job", false); err != nil {
			t.Fatal(err)
		}
		logs := strings.FieldsFunc(buf.String(), func(r rune) bool { return r == '\n' })
		if len(logs) != len(step.want) {
			t.Fatalf("step %d logged %q, want %d lines", i, logs, len(step.want))
		}
		for j, want := range step.want {
			if !strings.Contains(logs[j], want) {
				t.Errorf("step %d line %d = %s, want it to contain %s", i, j, logs[j], want)
			}
		}
	}
}

// The URI recovery prelude has to be in front of the script, or psql runs
// with whatever the pod's environment happens to hold.
func TestSample_RunsWithTheURIPrelude(t *testing.T) {
	f := &fakeExec{pod: "p", out: []byte("source=\ntarget=\n")}
	if _, err := NewFromExec(f, nil).Sample(context.Background(), "ns", "job", false); err != nil {
		t.Fatal(err)
	}
	if len(f.argv) != 3 || f.argv[0] != "sh" || f.argv[1] != "-c" {
		t.Fatalf("argv = %q, want sh -c <script>", f.argv)
	}
	if !strings.HasPrefix(f.argv[2], conn.URIRecover()) {
		t.Error("the script does not start with the URI recovery prelude")
	}
	if !strings.Contains(f.argv[2], sampleScript) {
		t.Error("the script is not sampleScript")
	}
}

func TestSample_NoPodOrError(t *testing.T) {
	ctx := context.Background()
	if got, err := NewFromExec(&fakeExec{pod: ""}, nil).Sample(ctx, "ns", "job", false); got != nil || err != nil {
		t.Fatalf("no pod: got %+v, %v; want nil, nil", got, err)
	}
	if _, err := NewFromExec(&fakeExec{podErr: errors.New("api down")}, nil).Sample(ctx, "ns", "job", false); err == nil {
		t.Fatal("a pod lookup failure must surface")
	}
	execErr := errors.New("refused")
	if _, err := NewFromExec(&fakeExec{pod: "p", execErr: execErr}, nil).Sample(ctx, "ns", "job", false); !errors.Is(err, execErr) {
		t.Fatalf("exec failure = %v, want original error", err)
	}
}

func TestSample_ContainerExitDuringExecIsNoSample(t *testing.T) {
	f := &fakeExec{pod: "p", execErr: errors.New("container gone"), goneOnExec: true}
	got, err := NewFromExec(f, nil).Sample(context.Background(), "ns", "job", false)
	if got != nil || err != nil {
		t.Fatalf("got %+v, %v; want nil, nil", got, err)
	}
}

func TestSample_PodRecheckFailurePreservesExecError(t *testing.T) {
	execErr := errors.New("exec refused")
	f := &fakeExec{pod: "p", execErr: execErr, podErrOnExec: errors.New("API unavailable")}
	_, err := NewFromExec(f, nil).Sample(context.Background(), "ns", "job", false)
	if !errors.Is(err, execErr) {
		t.Fatalf("got %v; want original exec error", err)
	}
	if f.calls != 3 {
		t.Fatalf("calls = %d, want pod lookup, exec, and pod recheck", f.calls)
	}
}

func TestSample_AllDatabases(t *testing.T) {
	f := &fakeExec{pod: "p", out: []byte("source=7000 0 0 0 0 0\ntarget=6000 0 0 0 0\n")}
	got, err := NewFromExec(f, nil).Sample(context.Background(), "ns", "job", true)
	if err != nil || got == nil || !eq(got.SourceSize, ptr(7000)) || !eq(got.TargetSize, ptr(6000)) || got.Counts != nil {
		t.Fatalf("sample = %+v, %v; want sizes without counts", got, err)
	}
	script := f.argv[2]
	// The source row keeps the single-database shape, owed count included. Its
	// extra figure appends to the select list, which is why the FROM lives in
	// $dbs: inside $row the append lands on the WHERE clause (issue #277).
	for _, want := range []string{
		conn.URIRecover(), progressSQL,
		"PGCOPYDB_SOURCE_PGURI", "PGCOPYDB_TARGET_PGURI",
		"not in ('template0', 'template1')",
		`row="select sum(pg_database_size(oid)) || ' 0 0 0 0'"` + "\n",
		`"$row || ' 0' $dbs"`,
		`"$row $dbs"`,
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("script missing %q", want)
		}
	}
	if strings.Contains(script, "current_database()") || strings.Contains(script, "pg_class") {
		t.Fatal("all-databases sampler queries only the maintenance database")
	}
	if err := exec.Command("sh", "-n", "-c", script).Run(); err != nil {
		t.Fatal(err)
	}
}

// Counting a TOAST or system relation is wrong in a way that still looks
// plausible on a tile, so the query has to exclude them by name.
func TestRelationCountsScript_ExcludesSystemSchemas(t *testing.T) {
	for _, want := range []string{"pg_catalog", "information_schema", "pg_toast", "relkind"} {
		if !strings.Contains(sampleScript, want) {
			t.Errorf("sampleScript does not mention %q", want)
		}
	}
}

// pg_total_relation_size adds indexes and TOAST to the table's own bytes, so
// an empty table carrying a primary key reads as copied and the byte
// denominator counts indexes the target has not built. Verified against a real
// pair: a target holding one populated table of three reported two.
func TestRelationCountsScript_MeasuresTheTableAndItsToast(t *testing.T) {
	// Both alternatives were measured against a real server, and both are
	// wrong in a way that reached a dashboard.
	if strings.Contains(sampleScript, "pg_total_relation_size") {
		t.Error("sampleScript uses pg_total_relation_size; it adds the indexes, so an " +
			"empty table carrying a primary key counts as copied. Use pg_table_size.")
	}
	if strings.Contains(sampleScript, "pg_relation_size") {
		t.Error("sampleScript uses pg_relation_size; it counts only the main fork, so a " +
			"table of documents measured 256kB where pg_table_size measured 66MB. " +
			"Use pg_table_size.")
	}
	if !strings.Contains(sampleScript, "pg_table_size") {
		t.Error("sampleScript measures no table size at all")
	}
}

// A table owes the copy while it holds rows on the source and none on the
// target: presence, not a row count, and a table in flight owes it unprobed
// (docs/research/measurements.md#an-exact-row-count-held-the-follow-gate-against-a-live-source).
func TestRelationCountsScript_TestsPresenceNotCount(t *testing.T) {
	for _, want := range []string{
		`populated="query_to_xml(format('select 1 from %I.%I limit 1', t.nspname, t.relname), false, true, '')::text <> ''"`,
		`present="case when t.copying then false when t.held then true else $populated end"`, // a table in flight owes the copy unprobed, a locked one is not probed
		"(select count(*) from t where $present)",
		"|| ',' || ($present)::text || ')'",                                                                  // the target's row carries the flag per table
		"join ($landed) as landed(name, populated)",                                                          // and the source joins it
		"from t where not t.populated and $populated)",                                                       // owed: rows on the source, none on the target
		"string_agg(t.nspname || '.' || t.relname, ', ' order by t.nspname, t.relname)",                      // named, for the condition message
		`*\|?*) landed="values ${t#*|}"`,                                                                     // the list rides the row as a second column
		`*) landed="select null::text, false where false"`,                                                   // and a target that did not answer joins nothing
		`printf 'stage=%s\nsource=%s\ntarget=%s\nowed=%s\nsyncrep=%s\n' "$g" "${s%%|*}" "$t" "${s#*|}" "$r"`, // the names leave the source row for a line of their own
	} {
		if !strings.Contains(sampleScript, want) {
			t.Errorf("sampleScript is missing %q", want)
		}
	}
	for _, forbidden := range []string{
		"pg_table_size(t.oid) > 0",   // storage, which a TOAST relation occupies before any row lands
		"select count(*) from %I.%I", // a row count, which a live source moves ahead of the snapshot
		"target_rowcount",
	} {
		if strings.Contains(sampleScript, forbidden) {
			t.Errorf("sampleScript decides by %q", forbidden)
		}
	}
}

// The source must be asked about the target's tables, not its own. pgcopydb
// restores only the in-scope schema, so an unscoped source count reports
// indexes and bytes for tables this migration was told to leave behind, and a
// filtered migration then shows a denominator it can never reach.
func TestRelationCountsScript_ScopesTheSourceToTheTarget(t *testing.T) {
	// query returns the SQL one side is sent: from its marked progress_sql call
	// to the quote and paren that end every such call in the script.
	query := func(side string) string {
		t.Helper()
		start := strings.Index(sampleScript, `progress_sql "$PGCOPYDB_`+side+`_PGURI" "`+SamplerMarker)
		if start < 0 {
			t.Fatalf("sampleScript never asks the %s", side)
		}
		rest := sampleScript[start:]
		return rest[:strings.Index(rest, `") ||`)]
	}
	// The list is built on the target, quoted, and the source joins it in
	// place of reading its own catalog unscoped.
	if target := query("TARGET"); !strings.Contains(target, "string_agg('(' || quote_literal(") {
		t.Errorf("the target's row does not carry the table list:\n%s", target)
	}
	source := query("SOURCE")
	if !strings.Contains(source, "join ($landed) as landed(name, populated) on landed.name = n.nspname || '.' || c.relname") {
		t.Errorf("the source is not scoped to the target's tables:\n%s", source)
	}
	// The source names the tables it owes, but never builds a scope list of
	// its own, which is what quote_literal is for.
	if strings.Contains(source, "quote_literal") {
		t.Errorf("the source builds a table list of its own:\n%s", source)
	}
}

// The stage decides a user-visible phase, so every way the probe can fail has
// to land on "unknown" rather than on a confident wrong answer. Unknown is
// both flags false, which leaves the caller reporting Cloning.
func TestSampleStage(t *testing.T) {
	for _, tc := range []struct {
		name, out                    string
		copying, finalizing, started bool
	}{
		{name: "copy workers busy", out: "stage=4 0 0\n", copying: true, started: true},
		{name: "only the tail left", out: "stage=0 1 1\n", finalizing: true, started: true},
		// Active pgcopydb backends but no worker: the schema restore, which
		// runs before pgcopydb cleans the target, so the copy has not started.
		{name: "schema restore", out: "stage=0 1 0\n", finalizing: true},
		// Both counts zero is a worker that holds no backend the query
		// counts: not connected yet, or already gone. Neither state.
		{name: "no counted backends", out: "stage=0 0 0\n"},
		// Index or vacuum workers idle between statements: the copy is over.
		{name: "tail workers idle", out: "stage=0 0 2\n", started: true},
		// The copy is winding down while the tail has started. Still
		// copying, because data is still moving.
		{name: "both kinds active", out: "stage=2 3 1\n", copying: true, started: true},
		{name: "two counts", out: "stage=4 0\n"},
		{name: "stage query failed", out: "stage=\nsource=1 1 1 1 1 0\n"},
		{name: "unparseable output", out: "stage=ERROR: nope\n"},
		{name: "no stage line", out: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := parseSample([]byte(tc.out))
			if s.Copying != tc.copying || s.Finalizing != tc.finalizing || s.CopyStarted != tc.started {
				t.Errorf("copying=%v finalizing=%v started=%v, want copying=%v finalizing=%v started=%v",
					s.Copying, s.Finalizing, s.CopyStarted, tc.copying, tc.finalizing, tc.started)
			}
		})
	}
}

// stageQuery returns the stage probe's SQL as the sample exec sends it.
func stageQuery(t *testing.T) string {
	t.Helper()
	f := &fakeExec{pod: "w", out: []byte("stage=0 1 0\n")}
	if _, err := NewFromExec(f, nil).Sample(context.Background(), "ns", "job", false); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(f.argv, " ")
	_, rest, ok := strings.Cut(joined, `g=$(progress_sql "$PGCOPYDB_TARGET_PGURI" "`)
	if !ok {
		t.Fatalf("sample exec carries no stage probe: %s", joined)
	}
	query, _, ok := strings.Cut(rest, `") || g=`)
	if !ok {
		t.Fatalf("cannot find the end of the stage probe: %s", rest)
	}
	return query
}

// The probe must never open pgcopydb's SQLite catalog: doing that during a
// copy is what killed workers and made the poll conditional in the first
// place. It must also only count this worker's own backends, or another
// migration's compare workers read as this clone's tail.
func TestStageQueryIsCatalogFreeAndScoped(t *testing.T) {
	joined := stageQuery(t)
	for _, forbidden := range []string{"--dir", "list progress"} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("probe runs %q; it must not touch the pgcopydb catalog: %s", forbidden, joined)
		}
	}
	if !strings.Contains(joined, "pg_stat_activity") {
		t.Errorf("probe does not read pg_stat_activity: %s", joined)
	}
	if !strings.Contains(joined, "client_addr = inet_client_addr()") {
		t.Errorf("probe is not scoped to this worker's own backends: %s", joined)
	}
}

// The two counts are asked differently on purpose, so the predicate is pinned
// by shape rather than by text: on a live worker all four copy workers stayed
// connected for the whole base copy, and counting only the active ones read as
// the tail while data was still moving.
//
// Both narrowings are pinned by absence, because a narrowing can be spelled
// any number of ways and only its absence is checkable. The copy count may
// name state exactly once, in the arm that falls back to the statement text,
// and the row filter may not name it at all. The edit this guards against is
// a likely one: anyone acting on a copy worker that lingers connected after
// its queue drains reaches for exactly such a conjunction.
func TestStageCountsCopyWorkersByConnection(t *testing.T) {
	// Case folded: SQL is case insensitive, so a narrowing spelled STATE has
	// to fail these checks the same way a lowercase one does.
	flat := strings.ToLower(strings.Join(strings.Fields(stageQuery(t)), " "))

	copyCount, rest, ok := strings.Cut(flat, "|| ' ' ||")
	if !ok {
		t.Fatalf("probe no longer asks for two counts: %s", flat)
	}
	tailCount, where, ok := strings.Cut(rest, "from pg_stat_activity")
	if !ok {
		t.Fatalf("probe no longer reads pg_stat_activity: %s", flat)
	}

	// A copy worker counts while it is connected, so the first arm of the
	// copy count tests the name and nothing else.
	primary, _, ok := strings.Cut(copyCount, " or ")
	if !ok {
		t.Fatalf("the copy count lost its statement-text fallback: %s", copyCount)
	}
	if !strings.Contains(primary, "application_name ilike '%copy worker%'") || strings.Contains(primary, "state") {
		t.Errorf("copy workers are not counted by connection: %s", primary)
	}
	// One mention of state in the whole copy count, the fallback arm's own.
	// A second one narrows the count however it is parenthesized, including
	// a conjunction wrapped around every arm at once.
	if n := strings.Count(copyCount, "state"); n != 1 {
		t.Errorf("copy count names state %d times, want 1 (the fallback arm alone): %s", n, copyCount)
	}
	if !strings.Contains(tailCount, "state = 'active'") {
		t.Errorf("the tail count dropped its active test: %s", tailCount)
	}
	if strings.Contains(where, "state") {
		t.Errorf("the row filter narrows by state, which is the bug this fixed: %s", where)
	}
	// Index and vacuum workers idle between statements, and still prove the copy started.
	if _, workers, ok := strings.Cut(tailCount, "|| ' ' ||"); !ok || strings.Contains(workers, "state") {
		t.Errorf("index and vacuum workers are not counted by connection: %s", tailCount)
	}
}

// The e2e lock specs find the sampler's backend by SamplerMarker as a LIKE prefix, and
// pg_stat_activity keeps only a query's first 1023 bytes by default.
func TestSampleScript_BothQueriesLeadWithSamplerMarker(t *testing.T) {
	if strings.ContainsAny(SamplerMarker, `%_\'`) {
		t.Fatalf("%q is not a literal LIKE prefix", SamplerMarker)
	}
	if !strings.HasPrefix(sampleScript, sampleSQL) {
		t.Fatal("sampleScript no longer opens with sampleSQL, so the stub below cannot replace it")
	}
	// The stub records each query as the shell expands it and fails the side.
	stub := `progress_sql() { printf '%s\036' "$2" >&2; return 1; }
syncrep_sql() { progress_sql "$@"; }
why() { :; }
err=` + filepath.Join(t.TempDir(), "err") + "\n"
	cmd := exec.Command("sh", "-c", stub+strings.TrimPrefix(sampleScript, sampleSQL))
	var sent bytes.Buffer
	cmd.Stderr = &sent
	if err := cmd.Run(); err != nil {
		t.Fatalf("sampleScript failed: %v\n%s", err, sent.String())
	}
	queries := strings.Split(strings.TrimSuffix(sent.String(), "\036"), "\036")
	if len(queries) != 4 {
		t.Fatalf("sampleScript sent %d queries, want the stage probe's, the SyncRep count's, the target's and the source's", len(queries))
	}
	// The stage probe and the SyncRep count take no relation lock, so the specs have no reason to find them.
	for i, query := range queries {
		seen := query[:min(len(query), 1023)]
		name := []string{"stage", syncRepKey, targetSide, sourceSide}[i]
		if marked := strings.HasPrefix(seen, SamplerMarker+" "); marked != (i >= 2) {
			t.Errorf("the %s query opens with %q: %t, want %t:\n%s", name, SamplerMarker, marked, i >= 2, seen)
		}
	}
}

// The SyncRep count is scoped by the role alone. Each filter pinned absent here can under-match
// (client_addr behind a proxy, datname in all-databases mode), and under-matching reads as not blocked.
func TestSampleScript_SyncRepShape(t *testing.T) {
	statement := syncRepStatement("IPC", "SyncRep")
	call := `r=$(syncrep_sql "$PGCOPYDB_TARGET_PGURI" "` + statement + `")`
	for name, script := range map[string]string{"single-database": sampleScript, "all-databases": allDatabasesSampleScript} {
		at := strings.Index(script, call)
		if at < 0 {
			t.Fatalf("the %s script does not run the SyncRep count:\n%s", name, script)
		}
		stage := strings.Index(script, `g=$(progress_sql "$PGCOPYDB_TARGET_PGURI"`)
		size := strings.Index(script, `t=$(progress_sql "$PGCOPYDB_TARGET_PGURI"`)
		if stage < 0 || size < 0 || stage > at || at > size {
			t.Errorf("the %s script runs the SyncRep count at %d, want it between the stage probe (%d) and the target size query (%d)", name, at, stage, size)
		}
		if !strings.Contains(script, `{ r=; printf 'syncrep_error=%s\n' "$(why)"; }`) {
			t.Errorf("the %s script prints no syncrep_error= line for a failed count", name)
		}
		if last := script[strings.LastIndex(script, "printf 'stage="):]; !strings.Contains(last, `syncrep=%s\n`) || !strings.HasSuffix(last, ` "$r"`+"\n") {
			t.Errorf("the %s script's closing printf does not print syncrep=$r: %s", name, last)
		}
	}
	for _, want := range []string{
		"from pg_stat_activity",
		"usename = session_user",
		"wait_event_type = 'IPC' and wait_event = 'SyncRep'",
		"application_name like 'pgcopydb[%'",
		"pid <> pg_backend_pid()",
	} {
		if !strings.Contains(statement, want) {
			t.Errorf("the SyncRep count is missing %q:\n%s", want, statement)
		}
	}
	for _, forbidden := range []string{"client_addr", "backend_type", "datname"} {
		if strings.Contains(statement, forbidden) {
			t.Errorf("the SyncRep count filters on %s:\n%s", forbidden, statement)
		}
	}
}
