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

package write

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"io/fs"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testSession  = "s1"
	roleReceiver = "receiver"
	rootData     = manifest.RootPGData
	rootWAL      = manifest.RootPGWAL
	// The PostgreSQL directories in the volumes of a target.
	dataDir     = "pg17"
	walDir      = "pg17_wal"
	gate        = manifest.PathControl
	version     = manifest.PathVersion
	heldGate    = heldDir + "/" + gate
	heldVersion = heldDir + "/" + version
	fileA       = "sub/a"
	fileRO      = "sub/ro"
	fileEmpty   = "empty"
	fileSeg     = "000000010000000300000002"
	gateContent = "control"

	// headBeat is the heartbeat interval that the fake head names, in milliseconds.
	headBeat = 15000

	prune       = ": the target has no record and must be pruned"
	walNotEmpty = "write: the WAL directory of the target is not empty" + prune
)

// fixture is a source tree with its manifest. With a chunk size of 4 the ids
// are: the gate 0-1 (held), sub/a 2-4, sub/ro 5-7, and the segment 8-10 in root pgwal.
// PG_VERSION is held too and is empty, so it has no chunk.
type fixture struct {
	dir map[string]string
	m   *manifest.Manifest
}

func source(t *testing.T) fixture {
	t.Helper()
	f := fixture{dir: map[string]string{rootData: t.TempDir(), rootWAL: t.TempDir()}}
	if err := os.Mkdir(filepath.Join(f.dir[rootData], "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(f.dir[rootData], "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	files := []struct {
		root, name, content string
		mode                fs.FileMode
	}{
		{rootData, fileA, "0123456789", 0o640},
		{rootData, fileRO, "read only", 0o400},
		{rootData, fileEmpty, "", 0o600},
		{rootData, gate, gateContent, 0o600},
		{rootData, version, "", 0o600},
		{rootWAL, fileSeg, "walwalwal", 0o600},
	}
	for _, file := range files {
		name := filepath.Join(f.dir[file.root], file.name)
		if err := os.WriteFile(name, []byte(file.content), 0o600); err != nil {
			t.Fatal(err)
		}
		// Chmod, because the umask may cut the mode that WriteFile got.
		if err := os.Chmod(name, file.mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(f.dir[rootData], "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	m, err := manifest.Walk(f.dir[rootData], f.dir[rootWAL], manifest.Options{
		ChunkSize: 4,
		Held:      []string{rootData + ":" + gate, rootData + ":" + version},
		Identity: map[string]string{
			manifest.IdentitySystemIdentifier: "7715852956029782674", manifest.IdentityClusterState: "shut down",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	if m.NumChunks() != 11 {
		t.Fatalf("fixture has %d chunks, want 11", m.NumChunks())
	}
	f.m = m
	return f
}

func (f fixture) chunk(t *testing.T, id uint64) []byte {
	t.Helper()
	i, offset, n, err := f.m.Locate(id)
	if err != nil {
		t.Fatal(err)
	}
	e := f.m.Entries[i]
	raw, err := os.ReadFile(filepath.Join(f.dir[e.Root], e.Path))
	if err != nil {
		t.Fatal(err)
	}
	return raw[offset : offset+int64(n)]
}

// send writes the chunks of the ids and wants AckOK for each.
func (f fixture) send(t *testing.T, conn net.Conn, ids ...uint64) {
	t.Helper()
	for _, id := range ids {
		payload := f.chunk(t, id)
		if status := put(t, conn, id, payload, sha256.Sum256(payload)); status != wire.AckOK {
			t.Fatalf("chunk %d: status %d, want AckOK", id, status)
		}
	}
}

func all(f fixture) []uint64 {
	ids := make([]uint64, f.m.NumChunks())
	for i := range ids {
		ids[i] = uint64(i)
	}
	return ids
}

// site is one target with the key material of its session.
type site struct {
	keys      string
	data, wal string // the mounts of the volumes. wal is empty when the WAL goes to pg_wal
	progress  func(wire.Progress)
	pace      func() // runs before the verification reads a chunk
}

// newSite makes a target with a WAL volume.
func newSite(t *testing.T) *site {
	t.Helper()
	s := &site{keys: t.TempDir(), data: t.TempDir(), wal: t.TempDir()}
	if err := session.Generate(testSession, s.keys); err != nil {
		t.Fatal(err)
	}
	return s
}

// newPlainSite makes a target that keeps its WAL in pg_wal in the data directory.
func newPlainSite(t *testing.T) *site {
	t.Helper()
	s := newSite(t)
	s.wal = ""
	return s
}

func (s *site) config() Config {
	cfg := Config{
		Listen: "127.0.0.1:0", Session: testSession, PGDataVolume: s.data, PGDataDirectory: dataDir,
		Progress: s.progress, VerifyPace: s.pace,
	}
	if s.wal != "" {
		cfg.PGWALVolume, cfg.PGWALDirectory = s.wal, walDir
	}
	return cfg
}

// path is where a path of a root must be in the finished copy.
func (s *site) path(root, name string) string {
	switch {
	case root == rootData:
		return filepath.Join(s.data, dataDir, filepath.FromSlash(name))
	case s.wal != "":
		return filepath.Join(s.wal, walDir, filepath.FromSlash(name))
	}
	return filepath.Join(s.data, dataDir, "pg_wal", filepath.FromSlash(name))
}

// record is a path of the record, which is at the top of the data volume.
func (s *site) record(name string) string {
	return filepath.Join(s.data, filepath.FromSlash(name))
}

func (s *site) volumes() []string {
	if s.wal == "" {
		return []string{s.data}
	}
	return []string{s.data, s.wal}
}

// start runs a writer. The returned function stops it and waits for Run.
func (s *site) start(t *testing.T) (w *Writer, stop func()) {
	t.Helper()
	peer, err := session.Load(s.keys, "writer")
	if err != nil {
		t.Fatal(err)
	}
	cfg := s.config()
	cfg.Keys = peer
	w, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	t.Cleanup(stop)
	return w, stop
}

// dial is the fake head: one TLS connection to the writer that starts with open.
func (s *site) dial(t *testing.T, w *Writer, role, sessionID string, channel int) net.Conn {
	t.Helper()
	return s.open(t, w, role, &wire.Envelope{Type: msgOpen, Session: sessionID, Channel: channel, Heartbeat: headBeat})
}

func (s *site) open(t *testing.T, w *Writer, role string, open *wire.Envelope) net.Conn {
	t.Helper()
	peer, err := session.Load(s.keys, role)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.Dial("tcp", w.Addr().String(), peer.ClientTLS("writer", testSession))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	// The writer may have turned the certificate down already, the next read shows it.
	_ = wire.WriteMessage(conn, open)
	return conn
}

// answer reads the next message of the writer that is no heartbeat.
func answer(conn net.Conn) (*wire.Envelope, error) {
	for {
		e, err := wire.ReadMessage(conn)
		if err != nil || e.Type != wire.TypeHeartbeat {
			return e, err
		}
	}
}

// ack reads the next answer to a chunk, past the heartbeats of the writer.
func ack(conn net.Conn) (id uint64, status byte, err error) {
	for {
		id, status, err = wire.ReadAck(conn)
		if err != nil || id != wire.HeartbeatID {
			return id, status, err
		}
	}
}

func (s *site) head(t *testing.T, w *Writer, channel int) net.Conn {
	t.Helper()
	return s.dial(t, w, roleReceiver, testSession, channel)
}

// call sends a heartbeat ahead of the request, so the writer meets one at every step.
func call(t *testing.T, conn net.Conn, e *wire.Envelope) *wire.Envelope {
	t.Helper()
	for _, msg := range []*wire.Envelope{{Type: wire.TypeHeartbeat}, e} {
		if err := wire.WriteMessage(conn, msg); err != nil {
			t.Fatal(err)
		}
	}
	out, err := answer(conn)
	if err != nil {
		t.Fatalf("answer to %s: %v", e.Type, err)
	}
	return out
}

// want runs one control step and fails unless the answer has the type.
func want(t *testing.T, conn net.Conn, e *wire.Envelope, typ string) *wire.Envelope {
	t.Helper()
	out := call(t, conn, e)
	if out.Type != typ {
		t.Fatalf("%s: got %s (%s), want %s", e.Type, out.Type, out.Error, typ)
	}
	return out
}

// put sends a heartbeat ahead of the chunk, so the writer meets one between any two frames.
func put(t *testing.T, conn net.Conn, id uint64, payload []byte, sum [32]byte) byte {
	t.Helper()
	if err := wire.WriteChunk(conn, wire.HeartbeatID, nil, [32]byte{}); err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteChunk(conn, id, payload, sum); err != nil {
		t.Fatal(err)
	}
	got, status, err := ack(conn)
	if err != nil {
		t.Fatalf("ack of chunk %d: %v", id, err)
	}
	if got != id {
		t.Fatalf("ack names chunk %d, want %d", got, id)
	}
	return status
}

func read(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func absent(t *testing.T, name string) {
	t.Helper()
	if _, err := os.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s: got %v, want it not to exist", name, err)
	}
}

func equal(t *testing.T, what string, got, wanted []uint64) {
	t.Helper()
	if !slices.Equal(got, wanted) {
		t.Fatalf("%s: got %v, want %v", what, got, wanted)
	}
}

func begin(f fixture) *wire.Envelope { return &wire.Envelope{Type: msgBegin, Manifest: f.m} }

func TestBeginLaysOutAnEmptyTarget(t *testing.T) {
	for name, newTarget := range map[string]func(*testing.T) *site{"a WAL volume": newSite, "pg_wal in the data directory": newPlainSite} {
		t.Run(name, func(t *testing.T) {
			f, s := source(t), newTarget(t)
			w, _ := s.start(t)
			ready := want(t, s.head(t, w, 0), begin(f), msgReady)
			if len(ready.Chunks) != 0 || ready.Committed {
				t.Fatalf("ready on an empty target: %+v", ready)
			}
			for _, c := range []struct {
				name string
				mode fs.FileMode
				size int64
			}{
				// The writer made the directory of each root, with the mode that PostgreSQL accepts.
				{s.path(rootData, ""), fs.ModeDir | 0o700, -1},
				{s.path(rootWAL, ""), fs.ModeDir | 0o700, -1},
				{s.path(rootData, "sub"), fs.ModeDir | 0o750, -1},
				{s.path(rootData, fileA), 0o640, 10},
				{s.path(rootData, fileRO), 0o400, 9},
				{s.path(rootData, fileEmpty), 0o600, 0},
				{s.path(rootWAL, fileSeg), 0o600, 9},
				{s.record(heldGate), 0o600, 7},
				{s.record(heldVersion), 0o600, 0},
				{s.record(logFile), 0o600, 0},
			} {
				st, err := os.Lstat(c.name)
				if err != nil {
					t.Fatal(err)
				}
				if st.Mode() != c.mode || (c.size >= 0 && st.Size() != c.size) {
					t.Errorf("%s: mode %v size %d, want %v and %d", c.name, st.Mode(), st.Size(), c.mode, c.size)
				}
			}
			absent(t, s.path(rootData, gate))
			absent(t, s.path(rootData, version))
			absent(t, s.record(markerFile))
			// The record is outside the PostgreSQL directory, and only the data volume has one.
			absent(t, s.path(rootData, recordDir))
			absent(t, s.path(rootWAL, recordDir))
			absent(t, filepath.Join(s.wal, recordDir))
			hash := f.m.Hash()
			if got := read(t, s.record(hashFile)); got != hex.EncodeToString(hash[:]) {
				t.Errorf("manifest.sha256 holds %q", got)
			}
		})
	}
}

func TestBeginRefusesATargetWithoutRecord(t *testing.T) {
	f := source(t)
	file := func(name string) error {
		return errors.Join(os.MkdirAll(filepath.Dir(name), 0o700), os.WriteFile(name, []byte("foreign"), 0o600))
	}
	exists := func(s *site, name string) string { return "write: " + name + " exists in " + s.data + prune }
	for name, tc := range map[string]struct {
		newTarget func(*testing.T) *site
		spoil     func(s *site) error
		want      func(s *site) string
	}{
		"a file of the manifest exists": {
			newSite, func(s *site) error { return file(s.path(rootData, fileA)) },
			func(s *site) string { return exists(s, "pg17/sub/a") },
		},
		"a held file exists at its real path": {
			newSite, func(s *site) error { return file(s.path(rootData, gate)) },
			func(s *site) string { return exists(s, "pg17/global/pg_control") },
		},
		"a file sits where a directory belongs": {
			newSite, func(s *site) error { return file(s.path(rootData, "sub")) },
			func(s *site) string { return exists(s, "pg17/sub") },
		},
		"a record directory without a hash": {
			newSite, func(s *site) error { return os.Mkdir(s.record(recordDir), 0o700) },
			func(s *site) string { return exists(s, recordDir) },
		},
		"pg_wal is a directory and a WAL volume is named": {
			newSite, func(s *site) error { return os.MkdirAll(s.path(rootData, "pg_wal"), 0o700) },
			func(*site) string {
				return "write: pg_wal in the data directory of the target is a directory, but a WAL volume is named"
			},
		},
		"pg_wal is a link and no WAL volume is named": {
			newPlainSite, func(s *site) error {
				return errors.Join(os.Mkdir(s.path(rootData, ""), 0o700), os.Symlink(t.TempDir(), s.path(rootData, "pg_wal")))
			},
			func(*site) string {
				return "write: pg_wal in the data directory of the target is a symbolic link: name the WAL volume of this instance"
			},
		},
		"the WAL volume holds a file of the earlier life of the target": {
			newSite, func(s *site) error { return file(s.path(rootWAL, "00000002.history")) },
			func(*site) string { return walNotEmpty },
		},
		"pg_wal holds a file of the earlier life of the target": {
			newPlainSite, func(s *site) error { return file(s.path(rootWAL, "000000010000000300000001")) },
			func(*site) string { return walNotEmpty },
		},
		"pg_wal holds only a directory": {
			newPlainSite, func(s *site) error { return os.MkdirAll(s.path(rootWAL, "archive_status"), 0o700) },
			func(*site) string { return walNotEmpty },
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := tc.newTarget(t)
			if err := tc.spoil(s); err != nil {
				t.Fatal(err)
			}
			w, _ := s.start(t)
			if got, wanted := want(t, s.head(t, w, 0), begin(f), msgError).Error, tc.want(s); got != wanted {
				t.Errorf("got %q, want %q", got, wanted)
			}
			// The refusal comes before the first change.
			absent(t, s.record(hashFile))
			absent(t, s.path(rootData, fileEmpty))
			absent(t, s.path(rootWAL, fileSeg))
		})
	}
}

// links lists every symbolic link under the volumes of a target.
func links(t *testing.T, s *site) []string {
	t.Helper()
	var out []string
	for _, vol := range s.volumes() {
		err := filepath.WalkDir(vol, func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.Type()&fs.ModeSymlink != 0 {
				out = append(out, p)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// A target volume holds more than the copy: what the file system and the
// platform keep there, and the link that leads PostgreSQL to its WAL.
func TestCopyLeavesTheRestOfTheVolumes(t *testing.T) {
	f, s := source(t), newSite(t)
	keep := map[string]string{
		filepath.Join(s.data, "lost+found", "junk"):         "junk",
		filepath.Join(s.data, "pgbackrest", "backup.info"):  "a backup",
		filepath.Join(s.data, "pg17_old", "PG_VERSION"):     "16",
		filepath.Join(s.wal, "lost+found", "junk"):          "junk",
		filepath.Join(s.wal, "pg17_old_wal", "00000001"):    "old",
		filepath.Join(s.data, dataDir, "postgresql.conf"):   "kept by the platform",
		filepath.Join(s.data, dataDir, "pg_tblspc", "keep"): "not named by the manifest",
	}
	for name, content := range keep {
		if err := errors.Join(os.MkdirAll(filepath.Dir(name), 0o700), os.WriteFile(name, []byte(content), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	// The data directory is there with its own mode, and its link is the one of the target.
	if err := os.Chmod(s.path(rootData, ""), 0o750); err != nil {
		t.Fatal(err)
	}
	link, linkTarget := s.path(rootData, "pg_wal"), s.path(rootWAL, "")
	if err := os.Symlink(linkTarget, link); err != nil {
		t.Fatal(err)
	}

	w, stop := s.start(t)
	control := s.head(t, w, 0)
	want(t, control, begin(f), msgReady)
	f.send(t, s.head(t, w, 1), all(f)...)
	if v := want(t, control, &wire.Envelope{Type: msgVerify}, msgVerified); !v.OK {
		t.Fatalf("verify: %+v", v)
	}
	want(t, control, &wire.Envelope{Type: msgCommit}, msgCommitted)
	stop()

	for name, content := range keep {
		if got := read(t, name); got != content {
			t.Errorf("%s holds %q, want %q", name, got, content)
		}
	}
	if got, err := os.Readlink(link); err != nil || got != linkTarget {
		t.Errorf("pg_wal leads to %q (%v), want %q", got, err, linkTarget)
	}
	if got := links(t, s); !slices.Equal(got, []string{link}) {
		t.Errorf("the links of the target are %v, want only %s", got, link)
	}
	if st, err := os.Stat(s.path(rootData, "")); err != nil || st.Mode().Perm() != 0o750 {
		t.Errorf("the data directory that was there changed its mode: %v %v", st.Mode(), err)
	}
	if st, err := os.Stat(s.path(rootWAL, "")); err != nil || st.Mode().Perm() != 0o700 {
		t.Errorf("the WAL directory that the writer made: %v %v", st.Mode(), err)
	}
	// The WAL went through the volume, not through the link, and both held files are in place.
	for _, c := range [][2]string{{rootWAL, fileSeg}, {rootData, gate}, {rootData, version}, {rootData, fileA}} {
		if got, src := read(t, s.path(c[0], c[1])), read(t, filepath.Join(f.dir[c[0]], c[1])); got != src {
			t.Errorf("%s: got %q, want %q", c[1], got, src)
		}
	}
	if _, err := os.Stat(s.record(markerFile)); err != nil {
		t.Error(err)
	}
	absent(t, filepath.Join(s.wal, recordDir))
}

func TestChunksLandAtTheirOffsets(t *testing.T) {
	f, s := source(t), newSite(t)
	w, _ := s.start(t)
	// The head opens its data connections before it sends begin.
	data := []net.Conn{s.head(t, w, 1), s.head(t, w, 2)}
	first := f.chunk(t, 2)
	if status := put(t, data[0], 2, first, sha256.Sum256(first)); status != wire.AckWriteFail {
		t.Fatalf("chunk before begin: status %d, want AckWriteFail", status)
	}
	control := s.head(t, w, 0)
	want(t, control, begin(f), msgReady)

	for name, c := range map[string]struct {
		id      uint64
		payload []byte
		sum     [32]byte
		status  byte
	}{
		"wrong sum":       {2, first, sha256.Sum256([]byte("other")), wire.AckBadSum},
		"wrong length":    {2, []byte("01"), sha256.Sum256([]byte("01")), wire.AckWriteFail},
		"id out of range": {11, first, sha256.Sum256(first), wire.AckWriteFail},
	} {
		if status := put(t, data[0], c.id, c.payload, c.sum); status != c.status {
			t.Errorf("%s: status %d, want %d", name, status, c.status)
		}
	}
	if got := read(t, s.record(logFile)); got != "" {
		t.Fatalf("a refused chunk is in the record: %q", got)
	}
	if got := read(t, s.path(rootData, fileA)); got != string(make([]byte, 10)) {
		t.Fatalf("a refused chunk reached the file: %q", got)
	}

	// Backwards and over two connections: the offset comes from the id alone.
	for i, id := range slices.Backward(all(f)) {
		f.send(t, data[i%2], id)
	}
	for _, c := range [][2]string{{rootData, fileA}, {rootData, fileRO}, {rootData, fileEmpty}, {rootWAL, fileSeg}} {
		if got, src := read(t, s.path(c[0], c[1])), read(t, filepath.Join(f.dir[c[0]], c[1])); got != src {
			t.Errorf("%s: got %q, want %q", c[1], got, src)
		}
	}
	if got, src := read(t, s.record(heldGate)), read(t, filepath.Join(f.dir[rootData], gate)); got != src {
		t.Errorf("held gate: got %q, want %q", got, src)
	}
	if st, err := os.Stat(s.path(rootData, fileRO)); err != nil || st.Mode() != 0o400 {
		t.Errorf("read-only file after its chunks: %v %v", st.Mode(), err)
	}
	equal(t, "acknowledged", want(t, control, begin(f), msgReady).Chunks, all(f))
}

func TestRestartKeepsTheRecord(t *testing.T) {
	f, s := source(t), newSite(t)
	w, stop := s.start(t)
	want(t, s.head(t, w, 0), begin(f), msgReady)
	f.send(t, s.head(t, w, 1), 9, 0, 3)
	stop()

	// A crash in the middle of an append leaves a partial record.
	log, err := os.OpenFile(s.record(logFile), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Write(make([]byte, 17)); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	w, stop = s.start(t)
	equal(t, "after a restart", want(t, s.head(t, w, 0), begin(f), msgReady).Chunks, []uint64{0, 3, 9})
	f.send(t, s.head(t, w, 1), 5)
	stop()

	// The record after the torn one must not sit at a shifted offset.
	w, stop = s.start(t)
	control := s.head(t, w, 0)
	equal(t, "after the torn record", want(t, control, begin(f), msgReady).Chunks, []uint64{0, 3, 5, 9})

	other := *f.m
	other.Identity = maps.Clone(f.m.Identity)
	other.Identity["sender.files"] = "another"
	refusal := want(t, control, &wire.Envelope{Type: msgBegin, Manifest: &other}, msgError)
	if !strings.Contains(refusal.Error, "holds the record of another copy") {
		t.Errorf("a begin with another manifest: %q", refusal.Error)
	}
	stop()

	for _, vol := range s.volumes() {
		entries, err := os.ReadDir(vol)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := os.RemoveAll(filepath.Join(vol, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	w, _ = s.start(t)
	ready := want(t, s.head(t, w, 0), begin(f), msgReady)
	if len(ready.Chunks) != 0 || ready.Committed {
		t.Fatalf("ready on an emptied target: %+v", ready)
	}
}

func TestVerifyAndCommit(t *testing.T) {
	f, s := source(t), newSite(t)
	var mu sync.Mutex
	var last wire.Progress
	s.progress = func(p wire.Progress) {
		mu.Lock()
		defer mu.Unlock()
		last = p
	}
	w, stop := s.start(t)
	control, data := s.head(t, w, 0), s.head(t, w, 1)
	verify, commit := &wire.Envelope{Type: msgVerify}, &wire.Envelope{Type: msgCommit}
	want(t, control, verify, msgError) // no begin yet
	want(t, control, begin(f), msgReady)
	want(t, control, commit, msgError)

	v := want(t, control, verify, msgVerified)
	if v.OK {
		t.Fatal("verify passed on an empty record")
	}
	equal(t, "nothing sent", v.Chunks, all(f))

	f.send(t, data, slices.DeleteFunc(all(f), func(id uint64) bool { return id == 4 })...)
	v = want(t, control, verify, msgVerified)
	equal(t, "one chunk missing from the record", v.Chunks, []uint64{4})
	want(t, control, commit, msgError)
	f.send(t, data, 4)
	if v = want(t, control, verify, msgVerified); !v.OK || len(v.Chunks) != 0 {
		t.Fatalf("verify of a complete copy: %+v", v)
	}

	// A chunk that arrives after the verify takes the permission to commit away.
	f.send(t, data, 8)
	want(t, control, commit, msgError)

	// Chunk 2 changes on disk behind the writer.
	if err := os.WriteFile(s.path(rootData, fileA), []byte("X123456789"), 0o640); err != nil {
		t.Fatal(err)
	}
	v = want(t, control, verify, msgVerified)
	if v.OK {
		t.Fatal("verify passed on changed bytes")
	}
	equal(t, "one chunk changed on disk", v.Chunks, []uint64{2})
	want(t, control, commit, msgError)

	// A new begin reads the record from disk: the bad id is gone from it for good.
	next := s.head(t, w, 0)
	ready := want(t, next, begin(f), msgReady)
	equal(t, "after the failed verify", ready.Chunks, slices.DeleteFunc(all(f), func(id uint64) bool { return id == 2 }))
	// It also ends what the previous head connection was doing.
	if _, err := answer(control); err == nil {
		t.Fatal("the previous control connection is still open")
	}
	payload := f.chunk(t, 2)
	if err := wire.WriteChunk(data, 2, payload, sha256.Sum256(payload)); err == nil {
		if _, _, err := ack(data); err == nil {
			t.Fatal("a data connection of the previous attempt got an ack")
		}
	}
	control, data = next, s.head(t, w, 1)
	want(t, control, commit, msgError) // the verify of the previous begin does not count
	f.send(t, data, 2)
	if v = want(t, control, verify, msgVerified); !v.OK {
		t.Fatalf("verify after the repair: %+v", v)
	}

	absent(t, s.path(rootData, gate))
	absent(t, s.path(rootData, version))
	want(t, control, commit, msgCommitted)
	if got := read(t, s.path(rootData, gate)); got != gateContent {
		t.Fatalf("gate after commit: %q", got)
	}
	// The held file without a chunk arrives too.
	if got := read(t, s.path(rootData, version)); got != "" {
		t.Fatalf("PG_VERSION after commit: %q", got)
	}
	absent(t, s.record(heldGate))
	absent(t, s.record(heldVersion))
	if _, err := os.Stat(s.record(markerFile)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if last.Role != "writer" || last.Step != stepCommit || last.ChunksDone != 11 || last.BytesDone != f.m.TotalBytes() {
		t.Errorf("last progress: %+v", last)
	}
	mu.Unlock()

	// A committed target is final: it answers, and it changes nothing.
	ready = want(t, control, begin(f), msgReady)
	if !ready.Committed {
		t.Fatal("begin after commit does not report committed")
	}
	equal(t, "after commit", ready.Chunks, all(f))
	data = s.head(t, w, 1)
	f.send(t, data, 0)
	if status := put(t, data, 0, []byte("XXXX"), sha256.Sum256([]byte("XXXX"))); status != wire.AckWriteFail {
		t.Fatalf("other bytes for a committed chunk: status %d, want AckWriteFail", status)
	}
	if v = want(t, control, verify, msgVerified); !v.OK {
		t.Fatalf("verify of a committed copy: %+v", v)
	}
	want(t, control, commit, msgCommitted)
	if got := read(t, s.path(rootData, gate)); got != gateContent {
		t.Fatalf("gate after a second commit: %q", got)
	}
	stop()

	w, _ = s.start(t)
	if !want(t, s.head(t, w, 0), begin(f), msgReady).Committed {
		t.Fatal("begin after a restart does not report committed")
	}
}

func TestBeginUndoesAHalfCommit(t *testing.T) {
	f, s := source(t), newSite(t)
	w, stop := s.start(t)
	want(t, s.head(t, w, 0), begin(f), msgReady)
	f.send(t, s.head(t, w, 1), all(f)...)
	stop()
	// What a writer leaves behind when it dies between the move and the marker.
	if err := os.Rename(s.record(heldGate), s.path(rootData, gate)); err != nil {
		t.Fatal(err)
	}
	w, _ = s.start(t)
	control := s.head(t, w, 0)
	ready := want(t, control, begin(f), msgReady)
	if ready.Committed {
		t.Fatal("a half commit counts as committed")
	}
	equal(t, "acknowledged", ready.Chunks, all(f))
	absent(t, s.path(rootData, gate))
	if v := want(t, control, &wire.Envelope{Type: msgVerify}, msgVerified); !v.OK {
		t.Fatalf("verify after the undo: %+v", v)
	}
	want(t, control, &wire.Envelope{Type: msgCommit}, msgCommitted)
	if got := read(t, s.path(rootData, gate)); got != gateContent {
		t.Fatalf("gate after commit: %q", got)
	}
}

func TestChannelsWriteAtTheSameTime(t *testing.T) {
	f, s := source(t), newSite(t)
	w, stop := s.start(t)
	want(t, s.head(t, w, 0), begin(f), msgReady)
	// Other bytes come first for chunk 8. The record must end with the sum of the bytes that came last.
	stale := []byte("XXXX")
	if status := put(t, s.head(t, w, 1), 8, stale, sha256.Sum256(stale)); status != wire.AckOK {
		t.Fatalf("first bytes of chunk 8: status %d", status)
	}
	var channels sync.WaitGroup
	for k := range 3 {
		conn := s.head(t, w, k+1)
		channels.Go(func() {
			for id := uint64(k); id < f.m.NumChunks(); id += 3 {
				payload := f.chunk(t, id)
				if err := wire.WriteChunk(conn, id, payload, sha256.Sum256(payload)); err != nil {
					t.Error(err)
					return
				}
				if got, status, err := ack(conn); err != nil || got != id || status != wire.AckOK {
					t.Errorf("chunk %d: ack %d, status %d, %v", id, got, status, err)
					return
				}
			}
		})
	}
	channels.Wait()
	stop()

	w, _ = s.start(t)
	control := s.head(t, w, 0)
	equal(t, "acknowledged", want(t, control, begin(f), msgReady).Chunks, all(f))
	if v := want(t, control, &wire.Envelope{Type: msgVerify}, msgVerified); !v.OK {
		t.Fatalf("verify: %+v", v)
	}
}

func TestRejects(t *testing.T) {
	f, s := source(t), newSite(t)
	w, _ := s.start(t)

	t.Run("wrong session", func(t *testing.T) {
		conn := s.dial(t, w, roleReceiver, "s2", 0)
		out, err := wire.ReadMessage(conn)
		if err != nil || out.Type != msgError {
			t.Fatalf("got %+v, %v, want an error message", out, err)
		}
		if _, err := wire.ReadMessage(conn); err == nil {
			t.Fatal("the connection is still open")
		}
		data := s.dial(t, w, roleReceiver, "s2", 1)
		if _, _, err := wire.ReadAck(data); err == nil {
			t.Fatal("a data connection of another session is served")
		}
	})
	// A head of a version without heartbeats would let the connections go idle.
	t.Run("head without heartbeats", func(t *testing.T) {
		conn := s.open(t, w, roleReceiver, &wire.Envelope{Type: msgOpen, Session: testSession})
		out, err := wire.ReadMessage(conn)
		if err != nil || out.Type != msgError || !strings.Contains(out.Error, "same version") {
			t.Fatalf("got %+v, %v, want an error message that names the version", out, err)
		}
		if _, err := wire.ReadMessage(conn); err == nil {
			t.Fatal("the connection is still open")
		}
		data := s.open(t, w, roleReceiver, &wire.Envelope{Type: msgOpen, Session: testSession, Channel: 1})
		if _, _, err := wire.ReadAck(data); err == nil {
			t.Fatal("a data connection without heartbeats is served")
		}
	})
	t.Run("certificate of the wrong role", func(t *testing.T) {
		conn := s.dial(t, w, "sender", testSession, 0)
		_ = wire.WriteMessage(conn, begin(f))
		if out, err := wire.ReadMessage(conn); err == nil {
			t.Fatalf("a sender certificate got the answer %+v", out)
		}
	})
	t.Run("first message is not open", func(t *testing.T) {
		peer, err := session.Load(s.keys, roleReceiver)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := tls.Dial("tcp", w.Addr().String(), peer.ClientTLS("writer", testSession))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		_ = wire.WriteMessage(conn, begin(f))
		if out, err := wire.ReadMessage(conn); err == nil {
			t.Fatalf("got the answer %+v", out)
		}
	})

	control := s.head(t, w, 0)
	old, escape, root, inData := *f.m, *f.m, *f.m, *f.m
	old.Version = 1
	escape.Entries = slices.Clone(f.m.Entries)
	escape.Entries[0].Path = "../outside"
	root.Roots = []string{rootData, rootWAL, "tablespace"}
	// With a WAL volume this path would go through the link of the target, into its WAL volume.
	inData.Entries = slices.Clone(f.m.Entries)
	inData.Entries[len(inData.Entries)-1].Root, inData.Entries[len(inData.Entries)-1].Path = rootData, "pg_wal/"+fileSeg
	for name, e := range map[string]*wire.Envelope{
		"no manifest":                    {Type: msgBegin},
		"manifest of the old shape":      {Type: msgBegin, Manifest: &old},
		"path leaves the root":           {Type: msgBegin, Manifest: &escape},
		"root the writer lacks":          {Type: msgBegin, Manifest: &root},
		"WAL file in the data directory": {Type: msgBegin, Manifest: &inData},
		"unknown message":                {Type: "hello"},
		"commit without a begin":         {Type: msgCommit},
	} {
		t.Run(name, func(t *testing.T) { want(t, control, e, msgError) })
	}
	for _, vol := range s.volumes() {
		if entries, err := os.ReadDir(vol); err != nil || len(entries) != 0 {
			t.Errorf("a rejected request changed %s: %v %v", vol, entries, err)
		}
	}
	// The connection survives a refusal, so the head decides what comes next.
	want(t, control, begin(f), msgReady)
}

func TestNew(t *testing.T) {
	s := newSite(t)
	peer, err := session.Load(s.keys, "writer")
	if err != nil {
		t.Fatal(err)
	}
	good := s.config()
	good.Keys = peer
	for name, change := range map[string]func(c *Config){
		"no keys":             func(c *Config) { c.Keys = nil },
		"bad session":         func(c *Config) { c.Session = "Not A Label" },
		"no data volume":      func(c *Config) { c.PGDataVolume = "" },
		"no data directory":   func(c *Config) { c.PGDataDirectory = "" },
		"WAL volume alone":    func(c *Config) { c.PGWALDirectory = "" },
		"WAL directory alone": func(c *Config) { c.PGWALVolume = "" },
		"missing data volume": func(c *Config) { c.PGDataVolume = filepath.Join(s.keys, "none") },
		"missing WAL volume":  func(c *Config) { c.PGWALVolume = filepath.Join(s.keys, "none") },
		"listen address":      func(c *Config) { c.Listen = "not an address" },
	} {
		cfg := good
		change(&cfg)
		if w, err := New(cfg); err == nil {
			t.Errorf("%s: New returned %v, want an error", name, w.Addr())
		}
	}
	w, stop := s.start(t)
	if _, ok := w.Addr().(*net.TCPAddr); !ok {
		t.Fatalf("Addr: %v", w.Addr())
	}
	stop()
	// Run closed the listener, so nobody connects to a stopped writer.
	if conn, err := net.Dial("tcp", w.Addr().String()); err == nil {
		_ = conn.Close()
		t.Fatal("the listener is open after Run returned")
	}
}

// fast is a head that names a heartbeat interval of 20 ms, and that sends its
// own heartbeats on a control connection, so the writer never finds it silent.
func (s *site) fast(t *testing.T, w *Writer, channel int) net.Conn {
	t.Helper()
	conn := s.open(t, w, roleReceiver, &wire.Envelope{Type: msgOpen, Session: testSession, Channel: channel, Heartbeat: 20})
	if channel > 0 {
		return conn
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			if wire.WriteMessage(conn, &wire.Envelope{Type: wire.TypeHeartbeat}) != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
	return conn
}

// A writer that works on a request, or that waits for one, sends nothing of
// the copy. Its connections must still carry a byte within every interval.
func TestHeartbeats(t *testing.T) {
	f, s := source(t), newSite(t)
	w, _ := s.start(t)
	control, data := s.fast(t, w, 0), s.fast(t, w, 1)
	for range 3 {
		if e, err := wire.ReadMessage(control); err != nil || e.Type != wire.TypeHeartbeat || e.Count != 0 {
			t.Fatalf("control connection: got %+v, %v, want a heartbeat without progress", e, err)
		}
		if id, _, err := wire.ReadAck(data); err != nil || id != wire.HeartbeatID {
			t.Fatalf("data connection: got an answer for chunk %d, %v, want a heartbeat", id, err)
		}
	}
	// The ready answer names the interval again, so the head knows that this writer sends heartbeats.
	if ready := want(t, control, begin(f), msgReady); ready.Heartbeat != 20 {
		t.Errorf("ready names the heartbeat interval %d, want the 20 of the head", ready.Heartbeat)
	}
}

// The verification of a large copy takes minutes. The heartbeats of the
// writer tell the head how far it is.
func TestHeartbeatsCarryTheVerifyProgress(t *testing.T) {
	f, s := source(t), newSite(t)
	step := make(chan struct{})
	s.pace = func() { <-step }
	w, _ := s.start(t)
	control, data := s.fast(t, w, 0), s.fast(t, w, 1)
	want(t, control, begin(f), msgReady)
	f.send(t, data, all(f)...)
	if err := wire.WriteMessage(control, &wire.Envelope{Type: msgVerify}); err != nil {
		t.Fatal(err)
	}
	// Four chunks pass, and the verification waits before the fifth.
	const passed = 4
	var bytes uint64
	for id := range uint64(passed) {
		step <- struct{}{}
		bytes += uint64(len(f.chunk(t, id)))
	}
	var last wire.Envelope
	for last.Count != passed {
		e, err := wire.ReadMessage(control)
		if err != nil || e.Type != wire.TypeHeartbeat || e.Count < last.Count || e.Count > passed {
			t.Fatalf("got %+v, %v after a heartbeat with %d chunks, want heartbeats that count up to %d", e, err, last.Count, passed)
		}
		last = *e
	}
	if last.Bytes != bytes {
		t.Errorf("the heartbeat counts %d bytes for %d chunks, want %d", last.Bytes, passed, bytes)
	}
	// The writer reads while it verifies, so the heartbeats of the head do not fill the connection.
	// This one is larger than the buffers of a connection, and its write ends only when the writer has read it.
	large := &wire.Envelope{Type: wire.TypeHeartbeat, Error: strings.Repeat("x", 16<<20)}
	if err := wire.WriteMessage(control, large); err != nil {
		t.Fatalf("a heartbeat for a writer that verifies: %v", err)
	}
	close(step)
	if v, err := answer(control); err != nil || v.Type != msgVerified || !v.OK {
		t.Fatalf("verify: %+v, %v", v, err)
	}
	// No verification runs now, so a heartbeat carries no progress.
	for range 2 {
		if e, err := wire.ReadMessage(control); err != nil || e.Type != wire.TypeHeartbeat || e.Count != 0 || e.Bytes != 0 {
			t.Fatalf("after the verification: got %+v, %v, want a heartbeat without progress", e, err)
		}
	}
}

// A head that sends nothing is gone, also when no connection broke. The
// writer must close its connections after the silence that the interval of the head allows.
func TestSilentHeadIsDropped(t *testing.T) {
	s := newSite(t)
	w, _ := s.start(t)
	start := time.Now()
	for channel := range 2 {
		conn := s.open(t, w, roleReceiver, &wire.Envelope{Type: msgOpen, Session: testSession, Channel: channel, Heartbeat: 100})
		// The heartbeats of the writer come until it closes the connection.
		var err error
		if channel == 0 {
			_, err = answer(conn)
		} else {
			_, _, err = ack(conn)
		}
		if ne, ok := errors.AsType[net.Error](err); err == nil || ok && ne.Timeout() {
			t.Fatalf("channel %d: got %v, want the writer to close the connection", channel, err)
		}
	}
	if took, limit := time.Since(start), wire.Silence(100*time.Millisecond); took < limit || took > 5*limit {
		t.Errorf("the writer closed the connections after %s, want it after the %s that the head may be silent", took, limit)
	}
}

// A request that comes while the writer verifies waits for its turn. The end
// of the writer must end that wait, or Run would never return.
func TestRequestBehindAVerificationDoesNotOutliveTheWriter(t *testing.T) {
	f, s := source(t), newSite(t)
	step := make(chan struct{})
	s.pace = func() { <-step }
	w, stop := s.start(t)
	control, data := s.fast(t, w, 0), s.fast(t, w, 1)
	want(t, control, begin(f), msgReady)
	f.send(t, data, all(f)...)
	if err := wire.WriteMessage(control, &wire.Envelope{Type: msgVerify}); err != nil {
		t.Fatal(err)
	}
	// The verification waits before its first chunk, so the commit stays behind it.
	// It is larger than the buffers of a connection, and its write ends only when the writer has read it.
	if err := wire.WriteMessage(control, &wire.Envelope{Type: msgCommit, Error: strings.Repeat("x", 16<<20)}); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		stop()
	}()
	// The writer answers neither request. It sends heartbeats until it closes the connection.
	e, err := answer(control)
	if ne, ok := errors.AsType[net.Error](err); err == nil || ok && ne.Timeout() {
		t.Fatalf("got %+v, %v, want the writer to close the connection", e, err)
	}
	close(step)
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return while a request waited behind the verification")
	}
	absent(t, s.record(markerFile))
}
