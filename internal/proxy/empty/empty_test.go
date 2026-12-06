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

package empty

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	session    = "move-01"
	linkTarget = "/pgwal/pg17_wal"

	// The control files are samples of the reader package, each of another database.
	oldControl    = "../pgcontrol/testdata/pg18-shutdown.control"
	oldIdentifier = "7715852962749762290"
	newControl    = "../pgcontrol/testdata/pg14-shutdown.control"
)

// What the Percona target keeps in its data directory, as the platform package lists it.
var keep = []string{
	"postgresql*.conf*", "pg_hba*", "pg_ident*", "patroni.dynamic.json", "postmaster.opts", "standby.signal", "log", "current_logfiles",
}

// instance is the two volumes of one stopped target instance.
type instance struct {
	t         *testing.T
	data, wal string
}

func (i instance) write(volume, name, content string) {
	i.t.Helper()
	p := filepath.Join(volume, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		i.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		i.t.Fatal(err)
	}
}

func (i instance) control(sample string) {
	i.t.Helper()
	content, err := os.ReadFile(filepath.FromSlash(sample))
	if err != nil {
		i.t.Fatal(err)
	}
	i.write(i.data, "pg17/global/pg_control", string(content))
}

func (i instance) symlink(target, name string) {
	i.t.Helper()
	if err := os.Symlink(target, filepath.Join(i.data, filepath.FromSlash(name))); err != nil {
		i.t.Fatal(err)
	}
}

// newInstance makes the volumes of a replica of a Percona cluster that ran: a
// database, the files that Patroni owns, a record of an earlier copy, and what
// the platform keeps in the volume roots.
func newInstance(t *testing.T) instance {
	t.Helper()
	i := instance{t: t, data: t.TempDir(), wal: t.TempDir()}
	for _, name := range []string{
		"pg17/PG_VERSION", "pg17/base/1/1259", "pg17/base/16384/2619", "pg17/pg_replslot/slot/state",
		"pg17/backup_label.old", "pg17/backup_manifest", "pg17/postmaster.opts", "pg17/standby.signal",
		"pg17/postgresql.conf", "pg17/postgresql.base.conf", "pg17/postgresql.auto.conf", "pg17/postgresql.conf.backup",
		"pg17/pg_hba.conf", "pg17/pg_hba.conf.backup", "pg17/pg_ident.conf", "pg17/patroni.dynamic.json",
		"pg17/log/postgresql-Mon.log", "pg17/current_logfiles",
		"lost+found/junk", "pgbackrest/log/db-archive-push.log", "latest_commit_timestamp.txt",
		".pgcopydb-proxy/committed", ".pgcopydb-proxy/held/PG_VERSION",
	} {
		i.write(i.data, name, "old "+name)
	}
	i.control(oldControl)
	i.symlink(linkTarget, "pg17/pg_wal")
	i.symlink("/pgwal/pgbackrest-spool", "pgbackrest-spool")
	for _, name := range []string{
		"pg17_wal/000000010000000000000007", "pg17_wal/00000002.history", "pg17_wal/archive_status/000000010000000000000007.done",
		"pg17_wal/summaries/x.summary", "pgbackrest-spool/archive/db/out/000000010000000000000007.ok", "lost+found/junk",
		".pgcopydb-proxy/stray",
	} {
		i.write(i.wal, name, "old "+name)
	}
	return i
}

func (i instance) config() Config {
	return Config{
		Session: session, PGDataVolume: i.data, PGDataDirectory: "pg17", PGWALVolume: i.wal, PGWALDirectory: "pg17_wal",
		WALLink: linkTarget, SystemIdentifier: oldIdentifier, Keep: keep, Clear: []string{"pgdata:latest_commit_timestamp.txt"},
	}
}

// tree lists every path of both volumes, each with its content or the target of its link.
func (i instance) tree() []string {
	i.t.Helper()
	var out []string
	for volume, dir := range map[string]string{"pgdata": i.data, "pgwal": i.wal} {
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == dir {
				return err
			}
			rel, _ := filepath.Rel(dir, p)
			line := volume + ":" + filepath.ToSlash(rel)
			switch {
			case d.Type()&fs.ModeSymlink != 0:
				target, err := os.Readlink(p)
				if err != nil {
					return err
				}
				line += " -> " + target
			case d.IsDir():
				line += "/"
			default:
				content, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				// A control file is binary and long: its length is enough to see a change.
				if len(content) > 100 {
					content = []byte(strings.Repeat("#", len(content)/1000))
				}
				line += " = " + string(content)
			}
			out = append(out, line)
			return nil
		})
		if err != nil {
			i.t.Fatal(err)
		}
	}
	slices.Sort(out)
	return out
}

func (i instance) run(cfg Config) bool {
	i.t.Helper()
	emptied, err := Run(cfg)
	if err != nil {
		i.t.Fatal(err)
	}
	return emptied
}

// emptied is what Run leaves of newInstance, with the marker of the session.
func emptied(marker string) []string {
	old := func(volume, name string) string { return volume + ":" + name + " = old " + name }
	want := make([]string, 0, 32)
	want = append(want,
		"pgdata:"+Marker+" = "+marker+"\n",
		"pgdata:lost+found/", old("pgdata", "lost+found/junk"),
		"pgdata:pgbackrest/", "pgdata:pgbackrest/log/", old("pgdata", "pgbackrest/log/db-archive-push.log"),
		"pgdata:pgbackrest-spool -> /pgwal/pgbackrest-spool",
		"pgdata:pg17/", "pgdata:pg17/log/", "pgdata:pg17/pg_wal -> "+linkTarget,
		"pgwal:lost+found/", old("pgwal", "lost+found/junk"), "pgwal:pg17_wal/",
		"pgwal:pgbackrest-spool/", "pgwal:pgbackrest-spool/archive/", "pgwal:pgbackrest-spool/archive/db/",
		"pgwal:pgbackrest-spool/archive/db/out/", old("pgwal", "pgbackrest-spool/archive/db/out/000000010000000000000007.ok"),
	)
	for _, name := range []string{
		"postmaster.opts", "standby.signal", "postgresql.conf", "postgresql.base.conf", "postgresql.auto.conf",
		"postgresql.conf.backup", "pg_hba.conf", "pg_hba.conf.backup", "pg_ident.conf", "patroni.dynamic.json",
		"log/postgresql-Mon.log", "current_logfiles",
	} {
		want = append(want, old("pgdata", "pg17/"+name))
	}
	slices.Sort(want)
	return want
}

func wantTree(t *testing.T, got, want []string) {
	t.Helper()
	if slices.Equal(got, want) {
		return
	}
	for _, line := range want {
		if !slices.Contains(got, line) {
			t.Errorf("missing: %s", line)
		}
	}
	for _, line := range got {
		if !slices.Contains(want, line) {
			t.Errorf("not expected: %s", line)
		}
	}
}

func TestRunKeepsWhatTheTargetOwns(t *testing.T) {
	i := newInstance(t)
	if !i.run(i.config()) {
		t.Fatal("Run reports that it deleted nothing")
	}
	// The kept files and the link stay, the WAL directory exists and is empty, both records are gone.
	wantTree(t, i.tree(), emptied(session))
}

// A copy that resumes has its files on the volumes. The marker of its session keeps all of them.
func TestRunEmptiesOncePerSession(t *testing.T) {
	i := newInstance(t)
	i.run(i.config())
	// What a writer of this session left: files of the copy, its record, and the control file of the source.
	i.write(i.data, "pg17/base/1/1259", "copied")
	i.write(i.data, ".pgcopydb-proxy/acked.log", "1")
	i.write(i.wal, "pg17_wal/000000020000000000000012", "copied")
	i.write(i.data, "pg17/postmaster.pid", "a check would refuse this file")
	i.control(newControl)
	before := i.tree()

	if i.run(i.config()) {
		t.Error("the second run of the session reports that it emptied the volumes")
	}
	wantTree(t, i.tree(), before)

	// Another session finds the database of the source, which is not the one that its owner gave up.
	other := i.config()
	other.Session = "move-02"
	if err := os.Remove(filepath.Join(i.data, "pg17", "postmaster.pid")); err != nil {
		t.Fatal(err)
	}
	before = i.tree()
	if _, err := Run(other); err == nil || !strings.Contains(err.Error(), "the volume holds another database: nothing was deleted") {
		t.Errorf("Run of another session on a copied database = %v, want a refusal", err)
	}
	wantTree(t, i.tree(), before)

	// With the database that it expects, another session empties again and takes the marker.
	i.control(oldControl)
	if !i.run(other) {
		t.Error("the run of another session deleted nothing")
	}
	wantTree(t, i.tree(), emptied("move-02"))
}

func TestRunRefusesBeforeTheFirstDelete(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(i instance, cfg *Config)
		want   string
	}{
		"pg_wal points to another directory": {
			func(_ instance, cfg *Config) { cfg.WALLink = "/pgwal/pg16_wal" }, `points to "/pgwal/pg17_wal", want "/pgwal/pg16_wal"`,
		},
		"pg_wal is a directory": {
			func(i instance, _ *Config) {
				_ = os.Remove(filepath.Join(i.data, "pg17", "pg_wal"))
				i.write(i.data, "pg17/pg_wal/000000010000000000000007", "wal")
			}, "must be a symbolic link to /pgwal/pg17_wal",
		},
		"a postmaster.pid": {
			func(i instance, _ *Config) { i.write(i.data, "pg17/postmaster.pid", "1") }, "postmaster.pid exists",
		},
		"the control file of another database": {
			func(i instance, _ *Config) { i.control(newControl) },
			"has the system identifier 7715852956029782674, want " + oldIdentifier + ": the volume holds another database",
		},
		"a damaged control file": {
			func(i instance, _ *Config) { i.write(i.data, "pg17/global/pg_control", "short") }, "pg_control is not 8192 bytes long",
		},
		"no data directory": {
			func(_ instance, cfg *Config) { cfg.PGDataDirectory = "pg16" }, "pg16: no such file or directory",
		},
		"no WAL directory": {
			func(_ instance, cfg *Config) { cfg.PGWALDirectory = "pg16_wal" }, "pg16_wal: no such file or directory",
		},
		"the data directory is a link": {
			func(i instance, cfg *Config) {
				i.symlink("pg17", "current")
				cfg.PGDataDirectory = "current"
			}, "current is not a directory",
		},
		"a directory in the clear list": {
			func(_ instance, cfg *Config) { cfg.Clear = []string{"pgdata:pgbackrest"} }, "pgdata:pgbackrest is not a regular file",
		},
		"a clear path through a link that leaves the volume": {
			func(i instance, cfg *Config) {
				outside := t.TempDir()
				i.symlink(outside, "outside")
				cfg.Clear = []string{"pgdata:outside/file"}
			}, "path escapes from parent",
		},
		"a marker that is not a file": {
			func(i instance, _ *Config) { i.write(i.data, Marker+"/x", "") }, "the marker of an earlier run",
		},
	} {
		t.Run(name, func(t *testing.T) {
			i := newInstance(t)
			cfg := i.config()
			tc.change(i, &cfg)
			before := i.tree()
			emptied, err := Run(cfg)
			if emptied || err == nil || !strings.Contains(err.Error(), tc.want) || !strings.HasSuffix(err.Error(), ": nothing was deleted") {
				t.Errorf("Run = %t, %v, want an error with %q that says that nothing was deleted", emptied, err, tc.want)
			}
			wantTree(t, i.tree(), before)
		})
	}
}

func TestValidate(t *testing.T) {
	valid := newInstance(t).config()
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(cfg *Config){
		"no session":                       func(cfg *Config) { cfg.Session = "" },
		"no WAL volume":                    func(cfg *Config) { cfg.PGWALVolume = "" },
		"no link target":                   func(cfg *Config) { cfg.WALLink = "" },
		"no identifier":                    func(cfg *Config) { cfg.SystemIdentifier = "" },
		"a data directory above":           func(cfg *Config) { cfg.PGDataDirectory = "../pg17" },
		"the volume as the data directory": func(cfg *Config) { cfg.PGDataDirectory = "." },
		"an absolute WAL directory":        func(cfg *Config) { cfg.PGWALDirectory = "/pg17_wal" },
		"a keep glob with a path":          func(cfg *Config) { cfg.Keep = []string{"base/1"} },
		"a keep glob that is malformed":    func(cfg *Config) { cfg.Keep = []string{"[a"} },
		"an empty keep glob":               func(cfg *Config) { cfg.Keep = []string{""} },
		"a clear entry without a volume":   func(cfg *Config) { cfg.Clear = []string{"latest_commit_timestamp.txt"} },
		"a clear entry of another volume":  func(cfg *Config) { cfg.Clear = []string{"data:x"} },
		"a clear path above the volume":    func(cfg *Config) { cfg.Clear = []string{"pgwal:../x"} },
	} {
		t.Run(name, func(t *testing.T) {
			i := newInstance(t)
			cfg := i.config()
			change(&cfg)
			before := i.tree()
			if err := cfg.Validate(); err == nil {
				t.Error("Validate accepts the configuration")
			}
			if emptied, err := Run(cfg); emptied || err == nil {
				t.Errorf("Run = %t, %v, want an error", emptied, err)
			}
			wantTree(t, i.tree(), before)
		})
	}
}

// The writers hold global/pg_control back until the commit, so a copy that was
// not committed has none. A new session must be able to empty such a volume.
func TestRunWithoutControlFile(t *testing.T) {
	i := newInstance(t)
	if err := os.Remove(filepath.Join(i.data, "pg17", "global", "pg_control")); err != nil {
		t.Fatal(err)
	}
	if !i.run(i.config()) {
		t.Fatal("Run deleted nothing")
	}
	wantTree(t, i.tree(), emptied(session))
}

// A run that stopped before its marker left a part of the database. The next run does the rest.
func TestRunFinishesAStoppedRun(t *testing.T) {
	i := newInstance(t)
	for _, name := range []string{
		filepath.Join(i.data, ".pgcopydb-proxy"), filepath.Join(i.data, "pg17", "global"), filepath.Join(i.data, "pg17", "PG_VERSION"),
		filepath.Join(i.wal, "pg17_wal", "archive_status"),
	} {
		if err := os.RemoveAll(name); err != nil {
			t.Fatal(err)
		}
	}
	if !i.run(i.config()) {
		t.Fatal("Run deleted nothing")
	}
	wantTree(t, i.tree(), emptied(session))
}

// The data directory of a database can hold links, and pg_wal is one. Run
// removes a link and never what it points to.
func TestRunStaysInsideTheVolumes(t *testing.T) {
	i := newInstance(t)
	outside := t.TempDir()
	kept := filepath.Join(outside, "000000010000000000000001")
	if err := os.WriteFile(kept, []byte("of another instance"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(i.data, "pg17", "pg_wal")); err != nil {
		t.Fatal(err)
	}
	i.symlink(outside, "pg17/pg_wal")
	i.symlink(outside, "pg17/pg_tblspc")
	if err := os.Symlink(outside, filepath.Join(i.wal, "pg17_wal", "elsewhere")); err != nil {
		t.Fatal(err)
	}
	cfg := i.config()
	cfg.WALLink = outside
	i.run(cfg)

	if content, err := os.ReadFile(kept); err != nil || string(content) != "of another instance" {
		t.Errorf("the file outside the volumes: %q, %v", content, err)
	}
	for _, link := range []string{filepath.Join(i.data, "pg17", "pg_tblspc"), filepath.Join(i.wal, "pg17_wal", "elsewhere")} {
		if _, err := os.Lstat(link); !os.IsNotExist(err) {
			t.Errorf("the link %s is still there: %v", link, err)
		}
	}
	if target, err := os.Readlink(filepath.Join(i.data, "pg17", "pg_wal")); err != nil || target != outside {
		t.Errorf("pg_wal = %q, %v, want the link as it was", target, err)
	}
}
