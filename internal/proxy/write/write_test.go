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
	"net"
	"os"
	"path/filepath"
	"slices"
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
	rootData     = "pgdata"
	rootWAL      = "wal"
	gate         = "gate"
	heldGate     = heldDir + "/" + gate
	fileA        = "sub/a"
	fileRO       = "sub/ro"
	fileEmpty    = "empty"
	fileSeg      = "seg"
	gateContent  = "control"
)

// fixture is a source tree with its manifest. With a chunk size of 4 the ids
// are: gate 0-1 (held), sub/a 2-4, sub/ro 5-7, and seg 8-10 in the second root.
type fixture struct {
	dir map[string]string
	m   *manifest.Manifest
}

func source(t *testing.T) fixture {
	t.Helper()
	f := fixture{dir: map[string]string{rootData: t.TempDir(), rootWAL: t.TempDir()}}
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
	m, err := manifest.Walk(
		[]manifest.RootDir{{Name: rootData, Dir: f.dir[rootData]}, {Name: rootWAL, Dir: f.dir[rootWAL]}},
		manifest.Options{ChunkSize: 4, Held: []string{rootData + ":" + gate}},
	)
	if err != nil {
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
	keys     string
	roots    []manifest.RootDir
	progress func(wire.Progress)
}

func newSite(t *testing.T) *site {
	t.Helper()
	s := &site{keys: t.TempDir(), roots: []manifest.RootDir{{Name: rootData, Dir: t.TempDir()}, {Name: rootWAL, Dir: t.TempDir()}}}
	if err := session.Generate(testSession, s.keys); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *site) path(root, name string) string {
	i := slices.IndexFunc(s.roots, func(r manifest.RootDir) bool { return r.Name == root })
	return filepath.Join(s.roots[i].Dir, filepath.FromSlash(name))
}

// start runs a writer. The returned function stops it and waits for Run.
func (s *site) start(t *testing.T) (w *Writer, stop func()) {
	t.Helper()
	peer, err := session.Load(s.keys, "writer")
	if err != nil {
		t.Fatal(err)
	}
	w, err = New(Config{Listen: "127.0.0.1:0", Keys: peer, Session: testSession, Roots: s.roots, Progress: s.progress})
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
	_ = wire.WriteMessage(conn, &wire.Envelope{Type: msgOpen, Session: sessionID, Channel: channel})
	return conn
}

func (s *site) head(t *testing.T, w *Writer, channel int) net.Conn {
	t.Helper()
	return s.dial(t, w, roleReceiver, testSession, channel)
}

func call(t *testing.T, conn net.Conn, e *wire.Envelope) *wire.Envelope {
	t.Helper()
	if err := wire.WriteMessage(conn, e); err != nil {
		t.Fatal(err)
	}
	out, err := wire.ReadMessage(conn)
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

func put(t *testing.T, conn net.Conn, id uint64, payload []byte, sum [32]byte) byte {
	t.Helper()
	if err := wire.WriteChunk(conn, id, payload, sum); err != nil {
		t.Fatal(err)
	}
	got, status, err := wire.ReadAck(conn)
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
	f, s := source(t), newSite(t)
	w, _ := s.start(t)
	ready := want(t, s.head(t, w, 0), begin(f), msgReady)
	if len(ready.Chunks) != 0 || ready.Committed {
		t.Fatalf("ready on an empty target: %+v", ready)
	}
	for _, c := range []struct {
		root, name string
		mode       fs.FileMode
		size       int64
	}{
		{rootData, "sub", fs.ModeDir | 0o750, -1},
		{rootData, fileA, 0o640, 10},
		{rootData, fileRO, 0o400, 9},
		{rootData, fileEmpty, 0o600, 0},
		{rootData, heldGate, 0o600, 7},
		{rootWAL, fileSeg, 0o600, 9},
		{rootData, logFile, 0o600, 0},
	} {
		st, err := os.Lstat(s.path(c.root, c.name))
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode() != c.mode || (c.size >= 0 && st.Size() != c.size) {
			t.Errorf("%s: mode %v size %d, want %v and %d", c.name, st.Mode(), st.Size(), c.mode, c.size)
		}
	}
	absent(t, s.path(rootData, gate))
	absent(t, s.path(rootData, markerFile))
	absent(t, s.path(rootWAL, recordDir))
	hash := f.m.Hash()
	if got := read(t, s.path(rootData, hashFile)); got != hex.EncodeToString(hash[:]) {
		t.Errorf("manifest.sha256 holds %q", got)
	}
}

func TestBeginRefusesATargetWithoutRecord(t *testing.T) {
	f := source(t)
	for name, spoil := range map[string]func(s *site) error{
		"a file of the manifest exists": func(s *site) error {
			if err := os.Mkdir(s.path(rootData, "sub"), 0o700); err != nil {
				return err
			}
			return os.WriteFile(s.path(rootData, fileA), []byte("foreign"), 0o600)
		},
		"a held file exists at its real path": func(s *site) error {
			return os.WriteFile(s.path(rootData, gate), []byte("foreign"), 0o600)
		},
		"a file sits where a directory belongs": func(s *site) error {
			return os.WriteFile(s.path(rootData, "sub"), nil, 0o600)
		},
		"a record directory without a hash": func(s *site) error {
			return os.Mkdir(s.path(rootWAL, recordDir), 0o700)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSite(t)
			if err := spoil(s); err != nil {
				t.Fatal(err)
			}
			w, _ := s.start(t)
			want(t, s.head(t, w, 0), begin(f), msgError)
			// The refusal comes before the first change.
			absent(t, s.path(rootData, hashFile))
			absent(t, s.path(rootData, fileEmpty))
			absent(t, s.path(rootWAL, fileSeg))
		})
	}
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
	if got := read(t, s.path(rootData, logFile)); got != "" {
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
	if got, src := read(t, s.path(rootData, heldGate)), read(t, filepath.Join(f.dir[rootData], gate)); got != src {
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
	log, err := os.OpenFile(s.path(rootData, logFile), os.O_WRONLY|os.O_APPEND, 0)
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
	other.Identity = map[string]string{"system": "another"}
	want(t, control, &wire.Envelope{Type: msgBegin, Manifest: &other}, msgError)
	stop()

	for _, root := range s.roots {
		entries, err := os.ReadDir(root.Dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := os.RemoveAll(filepath.Join(root.Dir, e.Name())); err != nil {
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
	if _, err := wire.ReadMessage(control); err == nil {
		t.Fatal("the previous control connection is still open")
	}
	payload := f.chunk(t, 2)
	if err := wire.WriteChunk(data, 2, payload, sha256.Sum256(payload)); err == nil {
		if _, _, err := wire.ReadAck(data); err == nil {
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
	want(t, control, commit, msgCommitted)
	if got := read(t, s.path(rootData, gate)); got != gateContent {
		t.Fatalf("gate after commit: %q", got)
	}
	absent(t, s.path(rootData, heldGate))
	if _, err := os.Stat(s.path(rootData, markerFile)); err != nil {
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
	if err := os.Rename(s.path(rootData, heldGate), s.path(rootData, gate)); err != nil {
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
				if got, status, err := wire.ReadAck(conn); err != nil || got != id || status != wire.AckOK {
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
	version, escape, root := *f.m, *f.m, *f.m
	version.Version = 2
	escape.Entries = slices.Clone(f.m.Entries)
	escape.Entries[0].Path = "../outside"
	root.Roots = []string{rootData, rootWAL, "tablespace"}
	for name, e := range map[string]*wire.Envelope{
		"no manifest":            {Type: msgBegin},
		"unsupported version":    {Type: msgBegin, Manifest: &version},
		"path leaves the root":   {Type: msgBegin, Manifest: &escape},
		"root the writer lacks":  {Type: msgBegin, Manifest: &root},
		"unknown message":        {Type: "hello"},
		"commit without a begin": {Type: msgCommit},
	} {
		t.Run(name, func(t *testing.T) { want(t, control, e, msgError) })
	}
	for _, r := range s.roots {
		if entries, err := os.ReadDir(r.Dir); err != nil || len(entries) != 0 {
			t.Errorf("a rejected request changed %s: %v %v", r.Name, entries, err)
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
	good := Config{Listen: "127.0.0.1:0", Keys: peer, Session: testSession, Roots: s.roots}
	for name, change := range map[string]func(c *Config){
		"no keys":        func(c *Config) { c.Keys = nil },
		"bad session":    func(c *Config) { c.Session = "Not A Label" },
		"no roots":       func(c *Config) { c.Roots = nil },
		"repeated root":  func(c *Config) { c.Roots = []manifest.RootDir{s.roots[0], s.roots[0]} },
		"unnamed root":   func(c *Config) { c.Roots = []manifest.RootDir{{Dir: s.roots[0].Dir}} },
		"missing root":   func(c *Config) { c.Roots = []manifest.RootDir{{Name: rootData, Dir: filepath.Join(s.keys, "none")}} },
		"listen address": func(c *Config) { c.Listen = "not an address" },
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
