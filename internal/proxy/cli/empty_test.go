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

package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/empty"
)

const emptyIdentifier = "7715852962749762290" // of pg18-shutdown.control

// emptyVolumes makes the volumes of a stopped target instance: a database with
// a WAL link, one file that the target keeps, and one file to clear.
func emptyVolumes(t *testing.T) (data, wal string) {
	t.Helper()
	data, wal = dataVolume(t, "pg18-shutdown.control"), t.TempDir()
	dir := filepath.Join(data, "pg14")
	// dataVolume makes pg_wal a directory. This instance has a WAL volume.
	if err := os.Remove(filepath.Join(dir, "pg_wal")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/pgwal/pg14_wal", filepath.Join(dir, "pg_wal")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(wal, "pg14_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		filepath.Join(dir, "PG_VERSION"), filepath.Join(dir, "postgresql.conf"), filepath.Join(data, "latest_commit_timestamp.txt"),
		filepath.Join(wal, "pg14_wal", "000000010000000300000002"),
	} {
		if err := os.WriteFile(name, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return data, wal
}

const emptyLine = "empty --session move-01 --pgdata-volume %s --pgdata-directory pg14 --pgwal-volume %s --pgwal-directory pg14_wal" +
	" --expect-wal-link /pgwal/pg14_wal --expect-identifier " + emptyIdentifier

func exists(name string) bool {
	_, err := os.Lstat(name)
	return err == nil
}

func TestEmpty(t *testing.T) {
	data, wal := emptyVolumes(t)
	args := argv(emptyLine+" --keep postgresql*.conf* --keep pg_hba* --clear pgdata:latest_commit_timestamp.txt", data, wal)
	for _, want := range []string{`{"role":"empty","step":"emptied"}`, `{"role":"empty","step":"skipped"}`} {
		var stdout, stderr bytes.Buffer
		if code := Main(args, &stdout, &stderr); code != 0 || stdout.String() != want+"\n" || stderr.Len() > 0 {
			t.Fatalf("exit code %d, stdout %q, stderr %q, want 0 and %s", code, &stdout, &stderr, want)
		}
		// The second run must keep what a writer put there after the first one.
		if err := os.WriteFile(filepath.Join(data, "pg14", "PG_VERSION"), []byte("copied"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, want := range map[string]bool{
		filepath.Join(data, "pg14", "PG_VERSION"):                  true, // of the copy
		filepath.Join(data, "pg14", "postgresql.conf"):             true,
		filepath.Join(data, "pg14", "pg_wal"):                      true,
		filepath.Join(data, empty.Marker):                          true,
		filepath.Join(wal, "pg14_wal"):                             true,
		filepath.Join(data, "pg14", "global"):                      false,
		filepath.Join(data, "latest_commit_timestamp.txt"):         false,
		filepath.Join(wal, "pg14_wal", "000000010000000300000002"): false,
	} {
		if exists(name) != want {
			t.Errorf("%s: exists is %t, want %t", name, !want, want)
		}
	}
}

// A command line that is wrong exits with 2 before it reads or changes a volume.
func TestEmptyUsage(t *testing.T) {
	data, wal := emptyVolumes(t)
	without := func(flag string) []string {
		args := argv(emptyLine, data, wal)
		for i, a := range args {
			if a == flag {
				return append(args[:i:i], args[i+2:]...)
			}
		}
		t.Fatalf("no flag %s", flag)
		return nil
	}
	cases := map[string]struct {
		args []string
		want string
	}{
		"a directory above":       {append(without("--pgdata-directory"), "--pgdata-directory", "../pg14"), "is not a path inside the volume"},
		"the volume itself":       {append(without("--pgwal-directory"), "--pgwal-directory", "."), "is not a directory inside a volume"},
		"a keep glob with a path": {argv(emptyLine+" --keep base/*", data, wal), `keep "base/*"`},
		"a malformed keep glob":   {argv(emptyLine+" --keep [a", data, wal), `keep "[a"`},
		"a clear of no volume":    {argv(emptyLine+" --clear data:x", data, wal), `clear "data:x": want pgdata:PATH or pgwal:PATH`},
		"a flag of a writer":      {argv(emptyLine+" --listen 127.0.0.1:0", data, wal), "flag provided but not defined: -listen"},
	}
	// Every flag but the two lists is required.
	for _, flag := range []string{
		"--session", "--pgdata-volume", "--pgdata-directory", "--pgwal-volume", "--pgwal-directory", "--expect-wal-link", "--expect-identifier",
	} {
		cases["without "+flag] = struct {
			args []string
			want string
		}{without(flag), flag + " is required"}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := Main(tc.args, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), tc.want) || stdout.Len() > 0 {
				t.Errorf("exit code %d, stderr %q, stdout %q, want 2 and %q", code, &stderr, &stdout, tc.want)
			}
			if !exists(filepath.Join(data, "pg14", "global", "pg_control")) || exists(filepath.Join(data, empty.Marker)) {
				t.Error("the command changed the volume")
			}
		})
	}
}

// The last line on stderr goes into the status of the Migration, so it must say what is wrong.
func TestEmptyRefusal(t *testing.T) {
	data, wal := emptyVolumes(t)
	args := argv(strings.Replace(emptyLine, emptyIdentifier, "7700000000000000001", 1), data, wal)
	var stdout, stderr bytes.Buffer
	want := "manager proxy empty: empty: " + filepath.Join("pg14", "global", "pg_control") + " has the system identifier " + emptyIdentifier +
		", want 7700000000000000001: the volume holds another database: nothing was deleted\n"
	if code := Main(args, &stdout, &stderr); code != 1 || stderr.String() != want || stdout.Len() > 0 {
		t.Errorf("exit code %d, stderr %q, stdout %q, want 1 and %q", code, &stderr, &stdout, want)
	}
	if !exists(filepath.Join(data, "pg14", "PG_VERSION")) || exists(filepath.Join(data, empty.Marker)) {
		t.Error("the command changed the volume")
	}
}
