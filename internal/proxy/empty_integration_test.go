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

package proxy_test

import (
	"context"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/empty"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/platform"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/send"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	// The database that the target has before the copy is another sample of the reader package.
	targetControl = "pgcontrol/testdata/pg18-shutdown.control"
	targetSystem  = "7715852962749762290"
	targetWALLink = "/pgwal/pg17_wal"
)

// What Patroni and the platform write into the data directory of an instance. Both sides have these files.
var patroniFiles = []string{
	"postgresql.conf", "postgresql.base.conf", "postgresql.auto.conf", "postgresql.conf.backup", "pg_hba.conf", "pg_ident.conf",
	"patroni.dynamic.json", "postmaster.opts", "standby.signal", "current_logfiles", "log/postgresql-Sat.log",
}

func writeFiles(t *testing.T, dir, content string, names ...string) {
	t.Helper()
	for _, name := range names {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content+" "+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// patroniSource is the source of the other tests with the files that a Patroni
// instance has next to its database, and that must not go to another platform.
func patroniSource(t *testing.T) side {
	t.Helper()
	src := newSource(t, true)
	writeFiles(t, src.dataDir(), "source", patroniFiles...)
	writeFiles(t, src.dataDir(), "source", "backup_label.old", "pg_replslot/slot_a/state")
	return src
}

// stoppedTarget is the volumes of a target instance that ran: its own
// database, its Patroni files, its WAL, and the record of an earlier copy. A
// writer refuses these volumes as they are.
func stoppedTarget(t *testing.T) side {
	t.Helper()
	target := newSide(t, "pg17", "pg17_wal")
	writeFiles(t, target.dataDir(), "target", patroniFiles...)
	writeFiles(t, target.dataDir(), "target", "PG_VERSION", "base/1/1259", "base/5/only-here", "backup_manifest")
	control, err := os.ReadFile(filepath.FromSlash(targetControl))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(target.dataDir(), "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target.dataDir(), "global", "pg_control"), control, 0o600); err != nil {
		t.Fatal(err)
	}
	// The link is what a database pod sees. Nothing follows it here.
	if err := os.Symlink(targetWALLink, filepath.Join(target.dataDir(), "pg_wal")); err != nil {
		t.Fatal(err)
	}
	// A segment with the name of a segment of the source: PostgreSQL would replay the wrong one.
	writeFiles(t, target.walDir(), "target", redoSegment, "00000007.history", archiveStatus+"/"+redoSegment+".done")
	writeFiles(t, target.dataVolume, "target", recordDir+"/committed", "latest_commit_timestamp.txt", "lost+found/junk")
	writeFiles(t, target.walVolume, "target", "pgbackrest-spool/archive/db/out/"+redoSegment+".ok")
	return target
}

func emptyTarget(t *testing.T, id string, target side) bool {
	t.Helper()
	emptied, err := empty.Run(empty.Config{
		Session: id, PGDataVolume: target.dataVolume, PGDataDirectory: target.dataDirectory,
		PGWALVolume: target.walVolume, PGWALDirectory: target.walDirectory,
		WALLink: targetWALLink, SystemIdentifier: targetSystem, Keep: platform.KeepList(), Clear: platform.ClearList(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return emptied
}

// withoutExcluded takes out of the snapshot of a source what the default exclude list of the platforms leaves behind.
func withoutExcluded(t *testing.T, source map[string]string) map[string]string {
	t.Helper()
	maps.DeleteFunc(source, func(p string, _ string) bool {
		name, ok := strings.CutPrefix(p, manifest.RootPGData+":")
		// A pattern drops an entry and all below it.
		for ; ok && name != "."; name = path.Dir(name) {
			for _, pattern := range platform.CopyExclude() {
				if match, _ := path.Match(strings.TrimPrefix(pattern, manifest.RootPGData+":"), name); match {
					return true
				}
			}
		}
		return false
	})
	for p, want := range map[string]bool{
		"pgdata:PG_VERSION": true, "pgdata:global/pg_control": true, "pgdata:pg_replslot": true,
		"pgdata:postgresql.conf": false, "pgdata:log": false, "pgdata:log/postgresql-Sat.log": false, "pgdata:pg_replslot/slot_a": false,
		"pgdata:backup_label.old": false,
	} {
		if _, ok := source[p]; ok != want {
			t.Fatalf("the test expects the wrong copy: %s is in it: %t", p, ok)
		}
	}
	return source
}

// volumeFiles maps every path of the volumes of a side to its size, or to -1 for what is no regular file.
func volumeFiles(t *testing.T, s side) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, volume := range s.volumes() {
		err := filepath.WalkDir(volume, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == volume {
				return err
			}
			size := int64(-1)
			if d.Type().IsRegular() {
				info, err := d.Info()
				if err != nil {
					return err
				}
				size = info.Size()
			}
			out[p] = size
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// platformSender is a sender with the exclude list that the operator gives to the send Job of a Crunchy source.
func (r *rig) platformSender(l link.Link, progress func(wire.Progress)) *task {
	r.t.Helper()
	cfg := r.senderConfig(l)
	cfg.Exclude, cfg.Progress, cfg.RetryFor = platform.CopyExclude(), progress, retryFor
	return start(r.t, func(ctx context.Context) error { return send.Run(ctx, cfg) })
}

// copied compares the target with the copy plus what the emptying step kept, and checks what must be around it.
func (r *rig) copied(kept map[string]string) {
	r.t.Helper()
	target := r.targets[0]
	want := withoutExcluded(r.t, selected(snapshot(r.t, r.src)))
	for p, value := range kept {
		if _, both := want[p]; both && !strings.HasPrefix(value, "d") {
			r.t.Errorf("%s is a kept file of the target and a file of the copy", p)
		}
		want[p] = value
	}
	equalTrees(r.t, "target", want, snapshot(r.t, target))
	for _, name := range patroniFiles {
		if content, err := os.ReadFile(filepath.Join(target.dataDir(), filepath.FromSlash(name))); err != nil || string(content) != "target "+name {
			r.t.Errorf("%s: %q, %v, want the file of the target", name, content, err)
		}
	}
	if got, err := os.Readlink(filepath.Join(target.dataDir(), "pg_wal")); err != nil || got != targetWALLink {
		r.t.Errorf("pg_wal = %q, %v, want the link of the target", got, err)
	}
	// The database on the target is the one of the source now.
	if control, err := pgcontrol.ReadFile(filepath.Join(target.dataDir(), "global", "pg_control")); err != nil ||
		control.SystemIdentifier != 7715852956029782674 {
		r.t.Errorf("pg_control of the target: identifier %d, %v, want %s", control.SystemIdentifier, err, sampleSystem)
	}
	for name, want := range map[string]bool{
		filepath.Join(target.dataVolume, recordDir, "committed"):                    true,
		filepath.Join(target.dataVolume, empty.Marker):                              true,
		filepath.Join(target.dataVolume, "lost+found", "junk"):                      true,
		filepath.Join(target.walVolume, "pgbackrest-spool", "archive", "db", "out"): true,
		filepath.Join(target.dataVolume, "latest_commit_timestamp.txt"):             false,
		filepath.Join(target.walDir(), "00000007.history"):                          false,
		filepath.Join(target.walDir(), archiveStatus):                               false,
		filepath.Join(target.dataDir(), "base", "5"):                                false,
	} {
		if _, err := os.Lstat(name); (err == nil) != want {
			r.t.Errorf("%s: exists is %t, want %t", name, err == nil, want)
		}
	}
}

// The emptying step and the copy as a Percona target gets them: the step keeps
// the files of the target platform, the sender leaves the same files of the
// source behind, and the writer accepts the emptied volumes.
func TestCopyIntoEmptiedTarget(t *testing.T) {
	t.Parallel()
	src, target := patroniSource(t), stoppedTarget(t)
	if !emptyTarget(t, "emptied-copy", target) {
		t.Fatal("the emptying step deleted nothing")
	}
	kept := snapshot(t, target)
	if len(kept) != len(patroniFiles)+1 {
		t.Fatalf("the emptied target holds %v, want the Patroni files and the directory log", kept)
	}
	r := newRigFor(t, "emptied-copy", src, target)
	r.connect(topology{})
	r.wait(r.platformSender(r.senderLink, nil), r.startHead())
	r.copied(kept)
}

// A copy that failed is resumed by new Jobs of the same session, and the Job
// of the emptying step runs again before the writers. It must delete nothing:
// the chunks that the writers acknowledged are not sent again.
func TestResumedCopyIsNotEmptiedAgain(t *testing.T) {
	t.Parallel()
	const id = "emptied-resume"
	src, target := patroniSource(t), stoppedTarget(t)
	emptyTarget(t, id, target)
	kept := snapshot(t, target)

	r := newRigFor(t, id, src, target)
	r.connect(topology{})
	first, firstEvents := newGate(r.senderLink, gateLimit), newEvents()
	head := r.startHead()
	sender := r.platformSender(first, firstEvents.add)
	select {
	case <-first.reached:
	case <-time.After(waitFor):
		t.Fatal("the sender never reached the gate")
	}
	r.headEvents.await(t, "chunks acknowledged by the writer", func(p wire.Progress) bool {
		return p.Step == "copy" && p.ChunksDone >= minAcked
	})
	// The copy fails: every helper of the first attempt goes.
	_ = sender.stop()
	_ = head.stop()
	_ = r.writerRuns[0].stop()
	first.release()

	before := volumeFiles(t, target)
	if emptyTarget(t, id, target) {
		t.Error("the emptying step of the resumed copy reports that it emptied the volumes")
	}
	if after := volumeFiles(t, target); !maps.Equal(before, after) {
		t.Errorf("the emptying step of the resumed copy changed the volumes: %d entries before, %d after", len(before), len(after))
	}

	r.startWriter(0)
	second := newEvents()
	r.wait(r.platformSender(r.senderLink, second.add), r.startHead())
	r.copied(kept)
	reports := second.list()
	total := reports[0].ChunksTotal
	if attempt, chunks := lastRound(reports); chunks == 0 || chunks > total-minAcked {
		t.Errorf("attempt %d of the resumed sender sent %d of %d chunks, want at most %d: the writer lost what it had", attempt, chunks, total, total-minAcked)
	}
}
