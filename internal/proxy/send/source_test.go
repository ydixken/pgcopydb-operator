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

package send

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
)

// The control files of three real PostgreSQL 14 clusters, which the reader package owns.
// Shut down: REDO at 3/250DCD8. Recovery: REDO at 2/FF000028, minimum recovery point 3/50D578.
const (
	sampleShutDown   = "pg14-shutdown.control"
	sampleRecovery   = "pg14-recovery.control"
	sampleProduction = "pg14-production.control"

	seg301        = "000000010000000300000001" // below the REDO segment of the shut down sample
	seg302        = "000000010000000300000002" // its REDO segment
	seg302Later   = "000000020000000300000002" // the same segment after a timeline change
	seg303        = "000000010000000300000003" // renamed by PostgreSQL for later use
	history       = "00000002.history"
	archiveStatus = "archive_status"
	done301       = archiveStatus + "/" + seg301 + ".done"

	noRedo302 = "send: the WAL directory holds no segment " + seg302 + ": the REDO segment of the latest checkpoint is missing"
)

// source is a stopped database on disk.
type source struct {
	cfg       Config
	data, wal string // the data directory and the WAL directory
}

// newSource makes a data volume with the data directory pg14 in it. With
// walVolume the WAL is in pg14_wal of a second volume, and pg_wal is a link to
// it, as initdb --waldir leaves it. Else the WAL is in pg_wal.
func newSource(t *testing.T, control string, walVolume bool) *source {
	t.Helper()
	s := &source{cfg: Config{PGDataVolume: t.TempDir(), PGDataDirectory: "pg14", ChunkSize: 4096}}
	s.data = filepath.Join(s.cfg.PGDataVolume, "pg14")
	s.wal = filepath.Join(s.data, "pg_wal")
	if walVolume {
		s.cfg.PGWALVolume, s.cfg.PGWALDirectory = t.TempDir(), "pg14_wal"
		s.wal = filepath.Join(s.cfg.PGWALVolume, "pg14_wal")
	}
	raw, err := os.ReadFile(filepath.Join("..", "pgcontrol", "testdata", control))
	if err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(s.data, "global", "pg_control"), string(raw))
	put(t, filepath.Join(s.data, "PG_VERSION"), "14\n")
	put(t, filepath.Join(s.data, "base", "1", "1259"), "a table")
	put(t, filepath.Join(s.data, "pg_replslot", "slot", "state"), "a slot")
	// A volume holds more than the PostgreSQL directory. The copy must not see it.
	put(t, filepath.Join(s.cfg.PGDataVolume, "lost+found", "junk"), "junk")
	if walVolume {
		put(t, filepath.Join(s.cfg.PGWALVolume, "lost+found", "junk"), "junk")
		if err := os.Symlink(s.wal, filepath.Join(s.data, "pg_wal")); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{
		redoFF, next300, seg301, seg302, seg302Later, seg303,
		history, seg302 + ".partial", seg301 + ".00000028.backup", "xlogtemp.4711", done301,
	} {
		put(t, filepath.Join(s.wal, filepath.FromSlash(name)), "wal")
	}
	return s
}

func put(t *testing.T, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// entries lists the paths of one root of the manifest of a scan.
func entries(t *testing.T, s *sender, root string) []string {
	t.Helper()
	var out []string
	for _, e := range s.m.Entries {
		if e.Root == root {
			out = append(out, e.Path)
		}
	}
	return out
}

func mustScan(t *testing.T, cfg Config) *sender {
	t.Helper()
	s, err := scan(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.m.Validate(); err != nil {
		t.Fatalf("the manifest of a scan must validate: %v", err)
	}
	return s
}

func TestScanTakesTheWALThatAStartNeeds(t *testing.T) {
	for name, walVolume := range map[string]bool{"pg_wal in the data directory": false, "a WAL volume behind a link": true} {
		t.Run(name, func(t *testing.T) {
			src := newSource(t, sampleShutDown, walVolume)
			src.cfg.Exclude = []string{"pgdata:pg_replslot/*"}
			s := mustScan(t, src.cfg)
			if got, want := entries(t, s, manifest.RootPGWAL), []string{seg302, seg303, history, seg302Later}; !slices.Equal(got, want) {
				t.Errorf("root pgwal: got %v, want %v", got, want)
			}
			// Paths are relative to the directory: no pg14, no pg_wal, nothing of the volume around it.
			want := []string{"PG_VERSION", "base", "base/1", "base/1/1259", "global", "global/pg_control", "pg_replslot"}
			if got := entries(t, s, manifest.RootPGData); !slices.Equal(got, want) {
				t.Errorf("root pgdata: got %v, want %v", got, want)
			}
			for _, e := range s.m.Entries {
				if held := e.Path == "PG_VERSION" || e.Path == "global/pg_control"; e.Held != held {
					t.Errorf("%s:%s held = %v, want %v", e.Root, e.Path, e.Held, held)
				}
			}
			if s.dirs[manifest.RootPGData] != src.data || s.dirs[manifest.RootPGWAL] != src.wal {
				t.Errorf("directories %v, want %s and %s", s.dirs, src.data, src.wal)
			}
			if id, state := s.m.Identity[manifest.IdentitySystemIdentifier], s.m.Identity[manifest.IdentityClusterState]; id != testSystem || state != pgcontrol.StateShutDown {
				t.Errorf("identity %v", s.m.Identity)
			}
		})
	}
}

func TestScanOfAStandbyStartsAtItsRestartPoint(t *testing.T) {
	src := newSource(t, sampleRecovery, true)
	s := mustScan(t, src.cfg)
	want := []string{redoFF, next300, seg301, seg302, seg303, history, seg302Later}
	if got := entries(t, s, manifest.RootPGWAL); !slices.Equal(got, want) {
		t.Errorf("root pgwal: got %v, want %v", got, want)
	}
	if state := s.m.Identity[manifest.IdentityClusterState]; state != pgcontrol.StateShutDownInRecovery {
		t.Errorf("cluster state %q", state)
	}
}

func TestScanTakesTheWholeWALDirectory(t *testing.T) {
	for name, walVolume := range map[string]bool{"pg_wal in the data directory": false, "a WAL volume": true} {
		t.Run(name, func(t *testing.T) {
			src := newSource(t, sampleShutDown, walVolume)
			src.cfg.AllWAL = true
			src.cfg.Exclude = []string{"pgwal:xlogtemp.*"}
			got := entries(t, mustScan(t, src.cfg), manifest.RootPGWAL)
			want := []string{
				redoFF, next300, seg301, seg301 + ".00000028.backup",
				seg302, seg302 + ".partial", seg303, history, seg302Later, archiveStatus, done301,
			}
			if !slices.Equal(got, want) {
				t.Errorf("root pgwal: got %v, want %v", got, want)
			}
		})
	}
}

// Every state that a control file can name, against the three values of AcceptState.
func TestAcceptState(t *testing.T) {
	const (
		stopped, standby = pgcontrol.StateShutDown, pgcontrol.StateShutDownInRecovery
		refused          = `send: cluster state "%s" is not accepted: want `
		wantBoth         = `"shut down" or "shut down in recovery"`
	)
	for _, state := range []string{
		"starting up", stopped, standby, "shutting down", "in crash recovery", "in archive recovery", "in production",
	} {
		for accept, want := range map[string]string{"": wantBoth, stopped: `"shut down"`, standby: `"shut down in recovery"`} {
			text := strings.Replace(refused, "%s", state, 1) + want
			if state == accept || (accept == "" && (state == stopped || state == standby)) {
				text = ""
			}
			if got := errText(acceptState(state, accept)); got != text {
				t.Errorf("state %q with accept %q: got %q, want %q", state, accept, got, text)
			}
		}
	}
}

func TestScanRefusesADatabaseThatIsNotStopped(t *testing.T) {
	const stopped, standby = pgcontrol.StateShutDown, pgcontrol.StateShutDownInRecovery
	for _, tc := range []struct {
		control, accept, want string
	}{
		{sampleShutDown, "", ""},
		{sampleShutDown, stopped, ""},
		{sampleShutDown, standby, `send: cluster state "shut down" is not accepted: want "shut down in recovery"`},
		{sampleRecovery, "", ""},
		{sampleRecovery, standby, ""},
		{sampleRecovery, stopped, `send: cluster state "shut down in recovery" is not accepted: want "shut down"`},
		// A database that runs and one that crashed both leave this state.
		{sampleProduction, "", `send: cluster state "in production" is not accepted: want "shut down" or "shut down in recovery"`},
		{sampleProduction, stopped, `send: cluster state "in production" is not accepted: want "shut down"`},
		{sampleProduction, standby, `send: cluster state "in production" is not accepted: want "shut down in recovery"`},
	} {
		t.Run(tc.control+" "+tc.accept, func(t *testing.T) {
			src := newSource(t, tc.control, false)
			src.cfg.AcceptState = tc.accept
			_, err := scan(src.cfg)
			if got := errText(err); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestScanChecksWherePGWALIs(t *testing.T) {
	const (
		isLink  = "send: pg_wal in the data directory is a symbolic link: name the WAL volume"
		isDir   = "send: pg_wal in the data directory is a directory, but a WAL volume is named: the WAL is in one place only"
		missing = "send: the data directory has no pg_wal directory"
	)
	for name, tc := range map[string]struct {
		walVolume bool
		change    func(t *testing.T, s *source)
		want      string
	}{
		"a link and a WAL volume": {true, func(*testing.T, *source) {}, ""},
		"no pg_wal and a WAL volume": {true, func(t *testing.T, s *source) {
			remove(t, filepath.Join(s.data, "pg_wal"))
		}, ""},
		"a link and no WAL volume": {true, func(_ *testing.T, s *source) {
			s.cfg.PGWALVolume, s.cfg.PGWALDirectory = "", ""
		}, isLink},
		"a directory and a WAL volume": {false, func(t *testing.T, s *source) {
			s.cfg.PGWALVolume, s.cfg.PGWALDirectory = t.TempDir(), "."
		}, isDir},
		"no pg_wal and no WAL volume": {false, func(t *testing.T, s *source) {
			remove(t, s.wal)
		}, missing},
		"a file and no WAL volume": {false, func(t *testing.T, s *source) {
			remove(t, s.wal)
			put(t, s.wal, "not a directory")
		}, missing},
	} {
		t.Run(name, func(t *testing.T) {
			src := newSource(t, sampleShutDown, tc.walVolume)
			tc.change(t, src)
			s, err := scan(src.cfg)
			if got := errText(err); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			if err == nil && slices.Contains(entries(t, s, manifest.RootPGData), "pg_wal") {
				t.Error("root pgdata holds pg_wal")
			}
		})
	}
}

func remove(t *testing.T, name string) {
	t.Helper()
	if err := os.RemoveAll(name); err != nil {
		t.Fatal(err)
	}
}

func TestScanFailsBeforeACopyThatCannotStart(t *testing.T) {
	link := func(t *testing.T, target, name string) {
		t.Helper()
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		control string
		change  func(t *testing.T, s *source)
		want    string // the whole message, or with a colon at its end the start of it
	}{
		"the REDO segment is missing": {sampleShutDown, func(t *testing.T, s *source) {
			remove(t, filepath.Join(s.wal, seg302))
			remove(t, filepath.Join(s.wal, seg302Later))
		}, noRedo302},
		"the REDO segment is missing from the whole directory": {sampleShutDown, func(t *testing.T, s *source) {
			remove(t, filepath.Join(s.wal, seg302))
			remove(t, filepath.Join(s.wal, seg302Later))
			s.cfg.AllWAL = true
		}, noRedo302},
		"an exclude drops the REDO segment": {sampleShutDown, func(_ *testing.T, s *source) {
			s.cfg.Exclude = []string{"pgwal:0000000?0000000300000002"}
		}, noRedo302},
		"the segment of the minimum recovery point is missing": {sampleRecovery, func(t *testing.T, s *source) {
			remove(t, filepath.Join(s.wal, next300))
		}, "send: the WAL directory holds no segment " + next300 + ": the segment of the minimum recovery point is missing"},
		"a history file is a directory": {sampleShutDown, func(t *testing.T, s *source) {
			put(t, filepath.Join(s.wal, "00000003.history", "x"), "x")
		}, "send: 00000003.history in the WAL directory is not a regular file"},
		"a segment is a link": {sampleShutDown, func(t *testing.T, s *source) {
			link(t, seg303, filepath.Join(s.wal, "000000010000000300000004"))
		}, "send: 000000010000000300000004 in the WAL directory is not a regular file"},
		"an exclude drops a held file": {sampleShutDown, func(_ *testing.T, s *source) {
			s.cfg.Exclude = []string{"pgdata:PG_VERSION"}
		}, "manifest: held path pgdata:PG_VERSION is not a file of the copy"},
		"the control file is missing": {sampleShutDown, func(t *testing.T, s *source) {
			remove(t, filepath.Join(s.data, "global", "pg_control"))
		}, "send: global/pg_control:"},
		"the control file is damaged": {sampleShutDown, func(t *testing.T, s *source) {
			put(t, filepath.Join(s.data, "global", "pg_control"), strings.Repeat("x", 8192))
		}, "send: global/pg_control:"},
		"the data directory is a link": {sampleShutDown, func(t *testing.T, s *source) {
			link(t, "pg14", filepath.Join(s.cfg.PGDataVolume, "current"))
			s.cfg.PGDataDirectory = "current"
		}, "send: the data directory:"},
		"the data directory is missing": {sampleShutDown, func(_ *testing.T, s *source) {
			s.cfg.PGDataDirectory = "pg15"
		}, "send: the data directory:"},
		"the WAL directory is missing": {sampleShutDown, func(_ *testing.T, s *source) {
			s.cfg.PGWALDirectory = "pg15_wal"
		}, "send: the WAL directory:"},
		"a tablespace link": {sampleShutDown, func(t *testing.T, s *source) {
			if err := os.Mkdir(filepath.Join(s.data, "pg_tblspc"), 0o700); err != nil {
				t.Fatal(err)
			}
			link(t, t.TempDir(), filepath.Join(s.data, "pg_tblspc", "16385"))
		}, "manifest: root pgdata:"},
		"a backup label": {sampleShutDown, func(t *testing.T, s *source) {
			put(t, filepath.Join(s.data, "backup_label"), "START WAL LOCATION: 2/FF000028")
		}, "send: the data directory holds backup_label, so a start reads WAL from before the latest checkpoint: take the whole WAL directory"},
	} {
		t.Run(name, func(t *testing.T) {
			src := newSource(t, tc.control, true)
			tc.change(t, src)
			_, err := scan(src.cfg)
			got := errText(err)
			if strings.HasSuffix(tc.want, ":") {
				got = got[:min(len(got), len(tc.want))]
			}
			if got != tc.want {
				t.Errorf("got %q, want %q", errText(err), tc.want)
			}
		})
	}

	t.Run("what the selection does not take may be anything", func(t *testing.T) {
		src := newSource(t, sampleShutDown, true)
		put(t, filepath.Join(src.wal, next300+".d", "x"), "x")
		remove(t, filepath.Join(src.wal, seg301))
		link(t, seg302, filepath.Join(src.wal, seg301))
		mustScan(t, src.cfg)
	})
	t.Run("the whole WAL directory with a backup label", func(t *testing.T) {
		src := newSource(t, sampleShutDown, true)
		put(t, filepath.Join(src.data, "backup_label"), "START WAL LOCATION: 2/FF000028")
		src.cfg.AllWAL = true
		mustScan(t, src.cfg)
	})
	t.Run("a missing control file is told apart", func(t *testing.T) {
		src := newSource(t, sampleShutDown, true)
		remove(t, filepath.Join(src.data, "global", "pg_control"))
		if _, err := scan(src.cfg); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("got %v, want fs.ErrNotExist", err)
		}
	})
}
