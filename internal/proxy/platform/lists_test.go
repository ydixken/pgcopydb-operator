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

package platform

import (
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/empty"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
)

// The lists decide which files of the target survive and which files of the
// source never arrive. A changed entry must be a decision, so the sets are fixed here.
func TestListsAreTheAgreedSets(t *testing.T) {
	for name, tc := range map[string]struct{ got, want []string }{
		"KeepList": {KeepList(), []string{
			"current_logfiles", "log", "patroni.dynamic.json", "pg_hba*", "pg_ident*", "postgresql*.conf*", "postmaster.opts", "standby.signal",
		}},
		"CopyExclude": {CopyExclude(), []string{
			"pgdata:backup_label.old", "pgdata:current_logfiles", "pgdata:log", "pgdata:patroni.dynamic.json", "pgdata:pg_hba*",
			"pgdata:pg_ident*", "pgdata:pg_replslot/*", "pgdata:postgresql*.conf*", "pgdata:postmaster.opts", "pgdata:postmaster.pid",
			"pgdata:recovery.signal", "pgdata:skip-wal-recovery", "pgdata:standby.signal",
		}},
		"ClearList": {ClearList(), []string{"pgdata:latest_commit_timestamp.txt"}},
	} {
		if got := slices.Sorted(slices.Values(tc.got)); !slices.Equal(got, tc.want) {
			t.Errorf("%s = %q, want %q", name, got, tc.want)
		}
	}
	// A caller that changes its copy must not change the list of the next caller.
	KeepList()[0], CopyExclude()[0], ClearList()[0] = "*", "pgdata:*", "pgdata:*"
	if slices.Contains(KeepList(), "*") || slices.Contains(CopyExclude(), "pgdata:*") || slices.Contains(ClearList(), "pgdata:*") {
		t.Error("the lists share their memory with the callers")
	}
}

// A writer refuses a file that exists on the target, so a file that the target keeps must never be in the copy.
func TestListsExcludeEveryKeptEntry(t *testing.T) {
	exclude := CopyExclude()
	for _, glob := range KeepList() {
		if !slices.Contains(exclude, "pgdata:"+glob) {
			t.Errorf("the target keeps %q, and the sender does not exclude it", glob)
		}
	}
}

// The transport owns these entries: it never copies pg_wal of the data
// directory, it holds pg_control and PG_VERSION back, and it reads nothing outside the two directories.
func TestListsLeaveTheEntriesOfTheTransportAlone(t *testing.T) {
	names := []string{"pg_wal", "global", "global/pg_control", "PG_VERSION", "base", "lost+found", "pgbackrest-spool", ".pgcopydb-proxy"}
	for _, pattern := range CopyExclude() {
		glob, ok := strings.CutPrefix(pattern, "pgdata:")
		if !ok {
			t.Errorf("the exclude pattern %q is not relative to the data directory", pattern)
		}
		for _, name := range names {
			if match, err := path.Match(glob, name); match || err != nil {
				t.Errorf("the exclude pattern %q matches %q (%v)", pattern, name, err)
			}
		}
	}
	for _, glob := range KeepList() {
		for _, name := range names {
			if match, err := path.Match(glob, name); match || err != nil {
				t.Errorf("the keep glob %q matches %q (%v)", glob, name, err)
			}
		}
	}
	// The command of the emptying step accepts the lists as they are.
	cfg := empty.Config{
		Session: testSession, PGDataVolume: "/volumes/pgdata", PGDataDirectory: testDataDir, PGWALVolume: "/volumes/pgwal",
		PGWALDirectory: testWALDir, WALLink: listsWALLink, SystemIdentifier: testIdentifier, Keep: KeepList(), Clear: ClearList(),
	}
	if err := cfg.Validate(); err != nil {
		t.Error(err)
	}
}

const listsWALLink = "/pgwal/pg17_wal"

func listsWrite(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, name := range names {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// What both sides have in the data directory of a Patroni instance, next to the database.
var listsPatroniFiles = []string{
	"pg17/postgresql.conf", "pg17/postgresql.base.conf", "pg17/postgresql.auto.conf", "pg17/postgresql.conf.backup",
	"pg17/pg_hba.conf", "pg17/pg_hba.conf.backup", "pg17/pg_ident.conf", "pg17/pg_ident.conf.backup", "pg17/patroni.dynamic.json",
	"pg17/postmaster.opts", "pg17/standby.signal", "pg17/log/postgresql-Sat.log", "pg17/current_logfiles",
}

// The two lists must fit: after the emptying step with KeepList, no file that
// a sender with CopyExclude sends may exist on the target, and the WAL directory must be empty.
func TestListsEmptiedTargetTakesTheCopy(t *testing.T) {
	database := []string{"pg17/PG_VERSION", "pg17/global/pg_control", "pg17/base/1/1259", "pg17/pg_xact/0000"}
	sourceData, sourceWAL := t.TempDir(), t.TempDir()
	listsWrite(t, sourceData, slices.Concat(database, listsPatroniFiles, []string{
		"pg17/backup_label.old", "pg17/recovery.signal", "pg17/skip-wal-recovery", "pg17/postmaster.pid",
		"pg17/pg_replslot/slot_a/state", "lost+found/junk",
	})...)
	listsWrite(t, sourceWAL, "pg17_wal/000000020000000000000011", "pg17_wal/00000002.history")

	targetData, targetWAL := t.TempDir(), t.TempDir()
	listsWrite(t, targetData, slices.Concat(database[:1], database[2:], listsPatroniFiles, []string{
		"pg17/backup_label.old", "pg17/backup_manifest", "pg17/pg_replslot/slot_b/state", "latest_commit_timestamp.txt", "pgbackrest/log/x.log",
	})...)
	listsWrite(t, targetWAL, "pg17_wal/000000070000000000000028", "pg17_wal/00000007.history", "pg17_wal/archive_status/x.done")
	if err := os.Symlink(listsWALLink, filepath.Join(targetData, "pg17", "pg_wal")); err != nil {
		t.Fatal(err)
	}

	emptied, err := empty.Run(empty.Config{
		Session: testSession, PGDataVolume: targetData, PGDataDirectory: testDataDir, PGWALVolume: targetWAL, PGWALDirectory: testWALDir,
		WALLink: listsWALLink, SystemIdentifier: testIdentifier, Keep: KeepList(), Clear: ClearList(),
	})
	if err != nil || !emptied {
		t.Fatalf("empty.Run = %t, %v", emptied, err)
	}
	for _, name := range listsPatroniFiles {
		if content, err := os.ReadFile(filepath.Join(targetData, filepath.FromSlash(name))); err != nil || string(content) != name {
			t.Errorf("the target lost %s: %v", name, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(targetData, "latest_commit_timestamp.txt")); !os.IsNotExist(err) {
		t.Errorf("latest_commit_timestamp.txt is still there: %v", err)
	}

	copied, err := manifest.Walk(filepath.Join(sourceData, testDataDir), filepath.Join(sourceWAL, testWALDir), manifest.Options{Exclude: CopyExclude()})
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]string, 0, len(copied.Entries))
	for _, entry := range copied.Entries {
		paths = append(paths, entry.Root+":"+entry.Path)
		dir := filepath.Join(targetData, testDataDir)
		if entry.Root == manifest.RootPGWAL {
			dir = filepath.Join(targetWAL, testWALDir)
		}
		// This is the check of a writer without a record: only a directory may be there already.
		if info, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(entry.Path))); err == nil && (!entry.Dir || !info.IsDir()) {
			t.Errorf("%s:%s of the copy exists on the emptied target", entry.Root, entry.Path)
		}
	}
	want := []string{
		"pgdata:PG_VERSION", "pgdata:base", "pgdata:base/1", "pgdata:base/1/1259", "pgdata:global", "pgdata:global/pg_control",
		"pgdata:pg_replslot", "pgdata:pg_xact", "pgdata:pg_xact/0000", "pgwal:00000002.history", "pgwal:000000020000000000000011",
	}
	if slices.Sort(paths); !slices.Equal(paths, want) {
		t.Errorf("the copy holds %q, want %q", paths, want)
	}
	if left, err := os.ReadDir(filepath.Join(targetWAL, testWALDir)); err != nil || len(left) > 0 {
		t.Errorf("the WAL directory of the target holds %d entries (%v), and a writer refuses one that is not empty", len(left), err)
	}
}
