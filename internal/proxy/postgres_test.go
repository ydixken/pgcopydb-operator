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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/send"
)

const (
	pgUser = "postgres"
	// What a row costs is of no interest. The table must only be larger than a page or two.
	pgRows = "SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 5000) g"
)

// postgres is one server of the test. Every server of a test has its socket
// in the same directory, under its own port number.
type postgres struct {
	side
	sock, port string
}

// pgRun runs a tool of PostgreSQL and returns what it printed.
func pgRun(t *testing.T, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr = exit.Stderr
		}
		t.Fatalf("%s %s: %v\n%s%s", name, strings.Join(args, " "), err, out, stderr)
	}
	return strings.TrimSpace(string(out))
}

// initdb makes a cluster that listens on its socket only and keeps old WAL
// segments, so the test can see that a copy leaves them behind.
func initdb(t *testing.T, s side, sock string, options ...string) *postgres {
	t.Helper()
	args := append([]string{"-A", "trust", "-U", pgUser, "--no-sync", "-D", s.dataDir()}, options...)
	if s.walVolume != "" {
		args = append(args, "--waldir", s.walDir())
	}
	pgRun(t, "initdb", args...)
	conf, err := os.OpenFile(filepath.Join(s.dataDir(), "postgresql.conf"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fmt.Fprintf(conf, "\nlisten_addresses = ''\nunix_socket_directories = '%s'\nwal_keep_size = '64MB'\n"+
		"max_connections = 20\nshared_buffers = '16MB'\nfsync = off\n", sock)
	if err := errors.Join(err, conf.Close()); err != nil {
		t.Fatal(err)
	}
	return &postgres{side: s, sock: sock, port: "5491"}
}

// start starts the server and waits until it takes connections. The log is
// outside the data directory, so it is no file of a copy.
func (p *postgres) start(t *testing.T, options ...string) {
	t.Helper()
	log := filepath.Join(p.sock, "postgres-"+p.port+".log")
	cmd := exec.Command("pg_ctl", "-D", p.dataDir(), "-w", "-t", "120", "-l", log,
		"-o", strings.Join(append([]string{"-p", p.port}, options...), " "), "start")
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	if out, err := cmd.CombinedOutput(); err != nil {
		serverLog, _ := os.ReadFile(log)
		t.Fatalf("pg_ctl start of %s: %v\n%s\n%s", p.dataDir(), err, out, serverLog)
	}
	t.Cleanup(func() {
		// The server may be stopped already, and then this fails.
		_ = exec.Command("pg_ctl", "-D", p.dataDir(), "-m", "immediate", "-w", "stop").Run()
	})
}

func (p *postgres) stop(t *testing.T, mode string) {
	t.Helper()
	pgRun(t, "pg_ctl", "-D", p.dataDir(), "-m", mode, "-w", "stop")
}

func (p *postgres) sql(t *testing.T, query string) string {
	t.Helper()
	return pgRun(t, "psql", "-X", "-h", p.sock, "-p", p.port, "-U", pgUser, "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-Atc", query)
}

// until polls a query until it answers t. A fixed wait would be too short on a loaded machine.
func (p *postgres) until(t *testing.T, query string) {
	t.Helper()
	for deadline := time.Now().Add(waitFor); p.sql(t, query) != "t"; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still not true after %s: %s", waitFor, query)
		}
	}
}

// fill writes rows and forces three WAL switches, so the WAL directory holds
// segments from before the checkpoint that the server writes last.
func (p *postgres) fill(t *testing.T) {
	t.Helper()
	p.sql(t, "CREATE TABLE IF NOT EXISTS t (id int, pad text)")
	for range 3 {
		p.sql(t, "INSERT INTO t "+pgRows)
		p.sql(t, "SELECT pg_switch_wal()")
	}
	p.sql(t, "CHECKPOINT")
	p.sql(t, "INSERT INTO t "+pgRows)
}

func (p *postgres) control(t *testing.T) pgcontrol.Data {
	t.Helper()
	d, err := pgcontrol.ReadFile(filepath.Join(p.dataDir(), "global", "pg_control"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// walFiles maps the regular files of a WAL directory to their sizes.
func walFiles(t *testing.T, dir string) (files map[string]int64, bytes int64) {
	t.Helper()
	files = map[string]int64{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		files[filepath.ToSlash(rel)] = info.Size()
		bytes += info.Size()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files, bytes
}

// copyAndStart copies a stopped server through the loopback transport with the
// default WAL selection, checks what arrived, and starts PostgreSQL on the copy.
func copyAndStart(t *testing.T, source *postgres, target side, acceptState string) *postgres {
	t.Helper()
	d := source.control(t)
	if d.State != acceptState {
		t.Fatalf("the source is in state %q, want %q", d.State, acceptState)
	}
	r := newRigFor(t, "postgres", source.side, target)
	r.connect(topology{})
	cfg, senderEvents := r.senderConfig(r.senderLink), newEvents()
	// The files of a cluster are many and small, so large chunks only save time on the WAL.
	cfg.ChunkSize, cfg.AcceptState, cfg.Progress, cfg.RetryFor = 8<<20, acceptState, senderEvents.add, retryFor
	r.wait(start(t, func(ctx context.Context) error { return send.Run(ctx, cfg) }), r.startHead())
	committed(t, "the target", target)

	redo := d.RedoLSN / uint64(d.WALSegmentSize)
	sourceWAL, sourceBytes := walFiles(t, source.walDir())
	targetWAL, targetBytes := walFiles(t, target.walDir())
	left := 0
	for name := range sourceWAL {
		_, segment, isSegment := pgcontrol.ParseWALFileName(name, d.WALSegmentSize)
		_, copied := targetWAL[name]
		switch {
		case isSegment && segment < redo:
			left++
			fallthrough
		case !isSegment && !strings.HasSuffix(name, ".history"):
			if copied {
				t.Errorf("the copy holds %s, which no start needs", name)
			}
		case !copied:
			t.Errorf("the copy lacks %s", name)
		}
	}
	for name := range targetWAL {
		if _, ok := sourceWAL[name]; !ok {
			t.Errorf("the copy holds %s, which the source does not have", name)
		}
	}
	if left == 0 {
		t.Errorf("the source has no segment below the REDO segment %s, so the selection was not tested: %v", d.RedoWALFile, sourceWAL)
	}
	if _, err := os.Lstat(filepath.Join(target.walDir(), "archive_status")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("archive_status in the WAL directory of the copy: %v", err)
	}
	t.Logf("%s, state %q, timeline %d, REDO segment %s, %d MiB segments: the copy took %d of %d bytes of the WAL directory (%d of %d files)",
		pgRun(t, "postgres", "--version"), d.State, d.Timeline, d.RedoWALFile, d.WALSegmentSize>>20,
		targetBytes, sourceBytes, len(targetWAL), len(sourceWAL))

	// The writer makes no link. A target with a WAL volume keeps its own link, or its owner makes it.
	if target.walVolume != "" {
		if err := os.Symlink(target.walDir(), filepath.Join(target.dataDir(), "pg_wal")); err != nil {
			t.Fatal(err)
		}
	}
	started := &postgres{side: target, sock: source.sock, port: "5499"}
	started.start(t)
	first := senderEvents.list()[0]
	if id := started.sql(t, "SELECT system_identifier FROM pg_control_system()"); id != first.SystemIdentifier || first.ClusterState != d.State {
		t.Errorf("the copy has the system identifier %s, and the first line of the sender is %+v", id, first)
	}
	return started
}

// socketDir is short: the path of a Unix socket has a limit that t.TempDir() of macOS exceeds.
func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "pgcopy")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestCopyOfStoppedPostgres(t *testing.T) {
	for _, tool := range []string{"initdb", "pg_ctl", "psql", "postgres"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("no %s in the PATH: this test copies a real PostgreSQL and starts it", tool)
		}
	}
	if os.Geteuid() == 0 {
		t.Skip("PostgreSQL does not start as root: this test copies a real PostgreSQL and starts it")
	}

	t.Run("pg_wal in the data directory to a WAL volume", func(t *testing.T) {
		source := initdb(t, newSide(t, "pg", ""), socketDir(t))
		source.start(t)
		source.fill(t)
		// A server that crashed leaves the state of a server that runs. Its directory is no source of a copy.
		source.stop(t, "immediate")
		crashed := newRigFor(t, "crashed", source.side)
		crashed.connect(topology{})
		err := send.Run(t.Context(), crashed.senderConfig(crashed.senderLink))
		if want := `send: cluster state "in production" is not accepted: want "shut down" or "shut down in recovery"`; err == nil || err.Error() != want {
			t.Fatalf("a crashed source: got %v, want %q", err, want)
		}
		source.start(t)
		source.fill(t)
		rows := source.sql(t, "SELECT count(*) FROM t")
		source.stop(t, "fast")

		started := copyAndStart(t, source, newTarget(t, true), pgcontrol.StateShutDown)
		if got := started.sql(t, "SELECT count(*) FROM t"); got != rows {
			t.Errorf("the copy has %s rows, want %s", got, rows)
		}
		// A copy of a primary is a primary: it takes writes at once.
		started.sql(t, "INSERT INTO t VALUES (0, 'written on the copy')")
	})

	t.Run("a WAL volume on timeline 2 to pg_wal", func(t *testing.T) {
		source := initdb(t, newSide(t, "pg", "pg_wal"), socketDir(t), "--wal-segsize=1")
		source.start(t)
		source.fill(t)
		source.stop(t, "fast")
		// An archive recovery that finds no archive ends on a new timeline, with a history file.
		if err := os.WriteFile(filepath.Join(source.dataDir(), "recovery.signal"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		source.start(t, "-c", "restore_command=false")
		source.until(t, "SELECT NOT pg_is_in_recovery()")
		source.stop(t, "fast")
		source.start(t)
		source.fill(t)
		rows := source.sql(t, "SELECT count(*) FROM t")
		source.stop(t, "fast")
		if d := source.control(t); d.Timeline != 2 {
			t.Fatalf("the source is on timeline %d, want 2", d.Timeline)
		}

		started := copyAndStart(t, source, newTarget(t, false), pgcontrol.StateShutDown)
		if got := started.sql(t, "SELECT count(*) FROM t"); got != rows {
			t.Errorf("the copy has %s rows, want %s", got, rows)
		}
		if got := started.sql(t, "SELECT timeline_id FROM pg_control_checkpoint()"); got != "2" {
			t.Errorf("the copy is on timeline %s, want 2", got)
		}
		if _, err := os.Stat(filepath.Join(started.walDir(), "00000002.history")); err != nil {
			t.Errorf("the copy has no history file of its timeline: %v", err)
		}
		started.sql(t, "INSERT INTO t VALUES (0, 'written on the copy')")
	})

	// One claim can hold the WAL directory beside the data directory, with pg_wal a
	// link to it. Both volume flags of a helper then name that one volume.
	t.Run("one volume with the WAL directory beside the data directory", func(t *testing.T) {
		source := initdb(t, oneVolume(t, "pg17", "pg17_wal"), socketDir(t), "--wal-segsize=1")
		source.start(t)
		source.fill(t)
		rows := source.sql(t, "SELECT count(*) FROM t")
		source.stop(t, "fast")

		started := copyAndStart(t, source, oneVolume(t, "db/pg17", "db/pg17_wal"), pgcontrol.StateShutDown)
		if got := started.sql(t, "SELECT count(*) FROM t"); got != rows {
			t.Errorf("the copy has %s rows, want %s", got, rows)
		}
		started.sql(t, "INSERT INTO t VALUES (0, 'written on the copy')")
	})

	t.Run("a standby that was stopped cleanly", func(t *testing.T) {
		if _, err := exec.LookPath("pg_basebackup"); err != nil {
			t.Skip("no pg_basebackup in the PATH: it makes the standby")
		}
		sock := socketDir(t)
		primary := initdb(t, newSide(t, "pg", ""), sock, "--wal-segsize=1")
		primary.start(t)
		primary.fill(t)
		standby := &postgres{side: newSide(t, "pg", "pg_wal"), sock: sock, port: "5492"}
		pgRun(t, "pg_basebackup", "-D", standby.dataDir(), "--waldir", standby.walDir(), "-R", "-X", "stream", "--no-sync", "--checkpoint=fast",
			"-h", sock, "-p", primary.port, "-U", pgUser)
		standby.start(t)
		replayed := func() {
			t.Helper()
			standby.until(t, "SELECT pg_last_wal_replay_lsn() >= '"+primary.sql(t, "SELECT pg_current_wal_flush_lsn()")+"'::pg_lsn")
		}
		// A restartpoint after these switches leaves segments behind that the copy does not need.
		primary.fill(t)
		primary.sql(t, "CHECKPOINT")
		replayed()
		standby.sql(t, "CHECKPOINT")
		// These rows come after the last restartpoint: the copy has them only when it replays its WAL.
		primary.sql(t, "INSERT INTO t "+pgRows)
		rows := primary.sql(t, "SELECT count(*) FROM t")
		replayed()
		if got := standby.sql(t, "SELECT count(*) FROM t"); got != rows {
			t.Fatalf("the standby has %s rows, want %s", got, rows)
		}
		standby.stop(t, "fast")
		// The copy must reach a consistent state from its own WAL, so no primary may feed it.
		primary.stop(t, "fast")
		if d := standby.control(t); d.MinRecoveryLSN <= d.RedoLSN {
			t.Fatalf("the standby has nothing to replay: REDO %X, minimum recovery point %X", d.RedoLSN, d.MinRecoveryLSN)
		}

		started := copyAndStart(t, standby, newTarget(t, true), pgcontrol.StateShutDownInRecovery)
		if got := started.sql(t, "SELECT pg_is_in_recovery()"); got != "t" {
			t.Errorf("the copy of a standby is in recovery: %s, want t", got)
		}
		if got := started.sql(t, "SELECT count(*) FROM t"); got != rows {
			t.Errorf("the copy has %s rows, want the %s that the standby had replayed", got, rows)
		}
	})
}
