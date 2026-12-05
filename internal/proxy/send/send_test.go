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
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testSession = "move-01"
	wait        = 10 * time.Second
	// The identifier of the control file samples, which the fixture uses too.
	testSystem = "7715852956029782674"
	roleSender = "sender"
	// headBeat is the heartbeat interval that the fake head names, in milliseconds.
	headBeat = 15000
)

// fakeLink reaches the fake head over loopback. The channel number travels as
// two bytes ahead of TLS, where a real link runs the preamble.
type fakeLink struct{ addr string }

func (l fakeLink) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", l.addr)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(binary.BigEndian.AppendUint16(nil, channel)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func (fakeLink) Addr() net.Addr { return nil }
func (fakeLink) Close() error   { return nil }

// blockedLink never pairs.
type blockedLink struct{ fakeLink }

func (blockedLink) Open(ctx context.Context, _ uint16) (net.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type frame struct {
	channel uint16
	id      uint64
	data    []byte
	sum     [32]byte
}

// fixture is a source directory, a sender config and a fake head. The test
// goroutine plays the head on the control channel, so it may fail the test.
type fixture struct {
	t     *testing.T
	cfg   Config
	root  string // the data directory
	wal   string // the WAL directory, which is empty
	files map[string]string

	ln     net.Listener
	tls    *tls.Config
	ctrl   chan *tls.Conn  // one per attempt of the sender
	frames chan frame      // every frame of every data channel
	beats  [4]atomic.Int64 // heartbeats of the sender, by channel
	// muteData stops the answers of the head to the heartbeats on the data channels.
	muteData atomic.Bool
	wg       sync.WaitGroup

	mu       sync.Mutex
	conns    []net.Conn
	progress []wire.Progress
}

// The source has 7 chunks of at most 4 bytes: a is 0 to 2, d/b is 3 and 4, z is 5 and 6.
// The two held files are empty, so they add no chunk and the ids stay small.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		t:    t,
		root: t.TempDir(),
		wal:  t.TempDir(),
		files: map[string]string{
			"a": "0123456789", "d/b": "abcdefgh", "d/empty": "", "z": "xyz12",
			manifest.PathVersion: "", manifest.PathControl: "",
		},
		ctrl:   make(chan *tls.Conn, 8),
		frames: make(chan frame, 1024),
	}
	for name, content := range f.files {
		p := filepath.Join(f.root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	keys := t.TempDir()
	if err := session.Generate(testSession, keys); err != nil {
		t.Fatal(err)
	}
	senderKeys, err := session.Load(keys, "sender")
	if err != nil {
		t.Fatal(err)
	}
	headKeys, err := session.Load(keys, "receiver")
	if err != nil {
		t.Fatal(err)
	}
	f.tls = headKeys.ServerTLS("sender", testSession)
	if f.ln, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	f.wg.Go(f.accept)
	t.Cleanup(func() {
		_ = f.ln.Close()
		f.drop()
		f.wg.Wait()
	})
	f.cfg = Config{
		Link:      fakeLink{f.ln.Addr().String()},
		Keys:      senderKeys,
		Session:   testSession,
		Channels:  3,
		ChunkSize: 4,
		Progress: func(p wire.Progress) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.progress = append(f.progress, p)
		},
	}
	return f
}

func (f *fixture) accept() {
	for {
		raw, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, raw)
		f.mu.Unlock()
		f.wg.Go(func() { f.serve(raw) })
	}
}

func (f *fixture) serve(raw net.Conn) {
	var head [2]byte
	if _, err := io.ReadFull(raw, head[:]); err != nil {
		return
	}
	channel := binary.BigEndian.Uint16(head[:])
	conn := tls.Server(raw, f.tls)
	// A sender that ends its attempt gives up the channels it was still opening.
	if err := conn.Handshake(); err != nil {
		return
	}
	if channel == 0 {
		f.ctrl <- conn
		return
	}
	// A heartbeat of the head comes back on every data channel, and the sender must take it.
	if err := wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK); err != nil {
		return
	}
	for {
		id, data, sum, err := wire.ReadChunk(conn, nil)
		if err != nil {
			return
		}
		if id == wire.HeartbeatID {
			// The answer goes out before the count, so a test that saw the count knows the answer is on its way.
			if !f.muteData.Load() && wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK) != nil {
				return
			}
			f.beats[channel].Add(1)
			continue
		}
		f.frames <- frame{channel, id, data, sum}
	}
}

// drop breaks every connection the head has accepted so far.
func (f *fixture) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range f.conns {
		_ = conn.Close()
	}
	f.conns = nil
}

// walk records the fixture as a sender does, without a control file.
func (f *fixture) walk(cfg Config) (*manifest.Manifest, error) {
	return manifest.Walk(f.root, f.wal, manifest.Options{
		ChunkSize: cfg.ChunkSize, Exclude: cfg.Exclude, Identity: cfg.Identity,
		Held: []string{"pgdata:PG_VERSION", "pgdata:global/pg_control"},
	})
}

// send is Run after its scan. The conversation needs no real control file,
// and without the 8192 bytes of one the chunk ids of the tests stay small.
func (f *fixture) send(ctx context.Context, cfg Config) error {
	m, err := f.walk(cfg)
	if err != nil {
		return err
	}
	id, err := strconv.ParseUint(testSystem, 10, 64)
	if err != nil {
		return err
	}
	dirs := map[string]string{manifest.RootPGData: f.root, manifest.RootPGWAL: f.wal}
	s, err := newSender(cfg, m, dirs, pgcontrol.Data{SystemIdentifier: id, State: pgcontrol.StateShutDown})
	if err != nil {
		return err
	}
	return s.run(ctx)
}

// run starts the sender. The returned function waits for its result.
func (f *fixture) run(change func(*Config)) func() error {
	f.t.Helper()
	cfg := f.cfg
	if change != nil {
		change(&cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*wait)
	f.t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- f.send(ctx, cfg) }()
	return func() error {
		f.t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(wait):
			f.t.Fatal("the sender did not return")
			return nil
		}
	}
}

// attempt waits for the control channel of the next attempt.
func (f *fixture) attempt() *tls.Conn {
	f.t.Helper()
	select {
	case conn := <-f.ctrl:
		return conn
	case <-time.After(wait):
		f.t.Fatal("no control channel")
		return nil
	}
}

func (f *fixture) read(conn *tls.Conn, typ string) *wire.Envelope {
	f.t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(wait)); err != nil {
		f.t.Fatal(err)
	}
	for {
		e, err := wire.ReadMessage(conn)
		if err != nil {
			f.t.Fatalf("read %q: %v", typ, err)
		}
		if e.Type == wire.TypeHeartbeat {
			f.beats[0].Add(1)
			if typ == wire.TypeHeartbeat {
				return e
			}
			continue
		}
		if e.Type != typ {
			f.t.Fatalf("got %q (%+v), want %q", e.Type, e, typ)
		}
		return e
	}
}

// write sends a heartbeat ahead of every message, so the sender meets one at every step.
func (f *fixture) write(conn *tls.Conn, e *wire.Envelope) {
	f.t.Helper()
	for _, msg := range []*wire.Envelope{{Type: wire.TypeHeartbeat}, e} {
		if err := wire.WriteMessage(conn, msg); err != nil {
			f.t.Fatalf("write %q: %v", e.Type, err)
		}
	}
}

// keepAlive sends the heartbeats of the head on the control channel until the
// sender is gone. The test must not write to the channel after this call.
func (f *fixture) keepAlive(conn *tls.Conn) {
	stop := make(chan struct{})
	f.t.Cleanup(func() { close(stop) })
	f.wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			if wire.WriteMessage(conn, &wire.Envelope{Type: wire.TypeHeartbeat}) != nil {
				return
			}
		}
	})
}

// open plays the head up to the manifest.
func (f *fixture) open(conn *tls.Conn) *manifest.Manifest {
	f.t.Helper()
	f.read(conn, msgHello)
	f.write(conn, &wire.Envelope{Type: msgHello, Session: testSession, Heartbeat: headBeat})
	m := f.read(conn, msgManifest).Manifest
	if m == nil {
		f.t.Fatal("manifest message without a manifest")
	}
	if err := m.Validate(); err != nil {
		f.t.Fatal(err)
	}
	return m
}

// round takes one round off the data channels and its "sent". The frames must
// be exactly the chunks in want, each with the bytes of its file.
func (f *fixture) round(conn *tls.Conn, m *manifest.Manifest, want ...uint64) []frame {
	f.t.Helper()
	var frames []frame
	var ids []uint64
	for range want {
		select {
		case fr := <-f.frames:
			frames = append(frames, fr)
			ids = append(ids, fr.id)
			entry, offset, length, err := m.Locate(fr.id)
			if err != nil {
				f.t.Fatal(err)
			}
			if content := f.files[m.Entries[entry].Path][offset : offset+int64(length)]; string(fr.data) != content {
				f.t.Errorf("chunk %d carries %q, want %q", fr.id, fr.data, content)
			}
			if fr.sum != sha256.Sum256(fr.data) {
				f.t.Errorf("chunk %d has a wrong sum", fr.id)
			}
		case <-time.After(wait):
			f.t.Fatalf("got chunks %v, want %v", ids, want)
		}
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		f.t.Errorf("got chunks %v, want %v", ids, want)
	}
	if sent := f.read(conn, msgSent); sent.Count != uint64(len(want)) {
		f.t.Errorf("sent counts %d frames, want %d", sent.Count, len(want))
	}
	return frames
}

// finish plays the head from a good verification to the end.
func (f *fixture) finish(conn *tls.Conn) *wire.Envelope {
	f.t.Helper()
	f.write(conn, &wire.Envelope{Type: msgVerified, OK: true})
	f.write(conn, &wire.Envelope{Type: msgAttestRequest})
	attest := f.read(conn, msgAttest)
	if !attest.OK || attest.Error != "" {
		f.t.Fatalf("attest was refused: %+v", attest)
	}
	f.write(conn, &wire.Envelope{Type: msgDone})
	return attest
}

// settle waits until the sender has closed every data channel, and fails when
// a frame arrived that no round took.
func (f *fixture) settle() {
	f.t.Helper()
	_ = f.ln.Close()
	idle := make(chan struct{})
	go func() {
		f.wg.Wait()
		close(idle)
	}()
	select {
	case <-idle:
	case <-time.After(wait):
		f.t.Fatal("the sender left a channel open")
	}
	if n := len(f.frames); n > 0 {
		f.t.Errorf("%d frames that no round asked for", n)
	}
}

func (f *fixture) reports() []wire.Progress {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.progress)
}

func all(m *manifest.Manifest) []uint64 {
	ids := make([]uint64, m.NumChunks())
	for i := range ids {
		ids[i] = uint64(i)
	}
	return ids
}

func wantFatal(t *testing.T, err error, text string) {
	t.Helper()
	if !isFatal(err) {
		t.Fatalf("got %v, want a *wire.Fatal", err)
	}
	if !strings.Contains(err.Error(), text) {
		t.Errorf("got %q, want it to hold %q", err, text)
	}
}

func TestRunCopiesEverything(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) {
		cfg.Facts = map[string]string{"side": "source"}
		// The caller cannot set what the sender read from the control file.
		cfg.Identity = map[string]string{"system": "42", manifest.IdentitySystemIdentifier: "1", manifest.IdentityClusterState: "in production"}
	})
	conn := f.attempt()

	hello := f.read(conn, msgHello)
	if hello.Session != testSession || hello.Channels != 3 || hello.Facts["side"] != "source" ||
		hello.Heartbeat != wire.DefaultHeartbeat.Milliseconds() {
		t.Errorf("hello is %+v", hello)
	}
	f.write(conn, &wire.Envelope{Type: msgHello, Facts: map[string]string{"side": "target"}, Heartbeat: headBeat})
	m := f.read(conn, msgManifest).Manifest
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	walked, err := f.walk(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(m.Entries, walked.Entries) || m.ChunkSize != 4 || m.NumChunks() != 7 {
		t.Errorf("manifest is %+v, want the entries of %+v", m, walked)
	}
	for key, want := range map[string]string{
		"system": "42", manifest.IdentitySystemIdentifier: testSystem, manifest.IdentityClusterState: pgcontrol.StateShutDown,
	} {
		if m.Identity[key] != want {
			t.Errorf("identity %s is %q, want %q", key, m.Identity[key], want)
		}
	}
	if m.Identity[stateKey] == "" {
		t.Errorf("identity is %v", m.Identity)
	}

	f.write(conn, &wire.Envelope{Type: msgReady})
	perChannel := map[uint16]int{}
	for _, fr := range f.round(conn, m, all(m)...) {
		perChannel[fr.channel]++
		f.write(conn, &wire.Envelope{Type: msgAck, Chunks: []uint64{fr.id}})
	}
	if !maps.Equal(perChannel, map[uint16]int{1: 3, 2: 2, 3: 2}) {
		t.Errorf("frames per data channel are %v", perChannel)
	}
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.finish(conn)
	if err := result(); err != nil {
		t.Fatal(err)
	}
	f.settle()

	reports := f.reports()
	if len(reports) < 5 {
		t.Fatalf("only %d progress reports", len(reports))
	}
	// The first report comes before any attempt, so the database is known while no peer is there.
	fixed := wire.Progress{
		Role: roleSender, Step: "walk", ChunksTotal: 7, BytesTotal: 23,
		SystemIdentifier: testSystem, ClusterState: pgcontrol.StateShutDown,
	}
	if reports[0] != fixed {
		t.Errorf("first report %+v, want %+v", reports[0], fixed)
	}
	// Every later report has the same totals and the same database.
	fixed.Attempt = 1
	var last wire.Progress
	for _, p := range reports[1:] {
		fixed.Step, fixed.ChunksDone, fixed.BytesDone = p.Step, p.ChunksDone, p.BytesDone
		if p != fixed {
			t.Errorf("report %+v", p)
		}
		if p.ChunksDone < last.ChunksDone || p.BytesDone < last.BytesDone {
			t.Errorf("counters fall from %+v to %+v", last, p)
		}
		last = p
	}
	if reports[1].ChunksDone != 0 || last.Step != "done" || last.ChunksDone != 7 || last.BytesDone != 23 {
		t.Errorf("second report %+v, last report %+v", reports[1], last)
	}
}

func TestRunSkipsAcknowledged(t *testing.T) {
	f := newFixture(t)
	result := f.run(nil)
	conn := f.attempt()
	m := f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady, Chunks: []uint64{0, 2, 5}})
	f.round(conn, m, 1, 3, 4, 6)
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.finish(conn)
	if err := result(); err != nil {
		t.Fatal(err)
	}
	f.settle()
}

func TestRunSendsFailedAndBadAgain(t *testing.T) {
	f := newFixture(t)
	result := f.run(nil)
	conn := f.attempt()
	m := f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady})
	f.round(conn, m, all(m)...)
	f.write(conn, &wire.Envelope{Type: msgReceived, Chunks: []uint64{3, 1, 3}})
	f.round(conn, m, 1, 3)
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.write(conn, &wire.Envelope{Type: msgVerified, Chunks: []uint64{4}})
	f.round(conn, m, 4)
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.finish(conn)
	if err := result(); err != nil {
		t.Fatal(err)
	}
	f.settle()
	if last := f.reports()[len(f.reports())-1]; last.ChunksDone != 7 || last.BytesDone != 23 {
		t.Errorf("last report %+v", last)
	}
}

func TestRunRoundLimit(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
	conn := f.attempt()
	m := f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady})
	f.round(conn, m, all(m)...)
	for range maxRounds - 1 {
		f.write(conn, &wire.Envelope{Type: msgReceived, Chunks: []uint64{6}})
		f.round(conn, m, 6)
	}
	f.write(conn, &wire.Envelope{Type: msgReceived, Chunks: []uint64{6}})
	if e := f.read(conn, msgError); e.Error == "" {
		t.Error("the sender gave no reason")
	}
	wantFatal(t, result(), "rounds")
	f.settle()
}

func TestRunVerifyLimit(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
	conn := f.attempt()
	m := f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady})
	f.round(conn, m, all(m)...)
	for range maxVerifyLoops {
		f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
		f.write(conn, &wire.Envelope{Type: msgVerified, Chunks: []uint64{2}})
		f.round(conn, m, 2)
	}
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.write(conn, &wire.Envelope{Type: msgVerified, Chunks: []uint64{2}})
	f.read(conn, msgError)
	wantFatal(t, result(), "verifications")
	f.settle()
}

// acknowledged plays the head for a target that holds every chunk but has not
// committed, up to the point where the head asks for the attest.
func (f *fixture) acknowledged(conn *tls.Conn) *manifest.Manifest {
	f.t.Helper()
	m := f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady, Chunks: all(m)})
	f.round(conn, m)
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	return m
}

func TestDefaultAttestRefusesChangedFile(t *testing.T) {
	changes := map[string]func(t *testing.T, name string){
		"size": func(t *testing.T, name string) {
			if err := os.WriteFile(name, []byte("0123456789+"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"mtime": func(t *testing.T, name string) {
			if err := os.Chtimes(name, time.Time{}, time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
		},
		"type": func(t *testing.T, name string) {
			if err := os.Rename(name, name+".moved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(name+".moved", name); err != nil {
				t.Fatal(err)
			}
		},
	}
	for what, change := range changes {
		t.Run(what, func(t *testing.T) {
			f := newFixture(t)
			result := f.run(nil)
			conn := f.attempt()
			f.acknowledged(conn)
			change(t, filepath.Join(f.root, "a"))
			f.write(conn, &wire.Envelope{Type: msgVerified, OK: true})
			f.write(conn, &wire.Envelope{Type: msgAttestRequest})
			if attest := f.read(conn, msgAttest); attest.OK || attest.Error == "" {
				t.Errorf("attest is %+v, want a refusal", attest)
			}
			wantFatal(t, result(), "attest refused")
		})
	}
}

func TestCustomAttest(t *testing.T) {
	f := newFixture(t)
	var seen *manifest.Manifest
	result := f.run(func(cfg *Config) {
		cfg.Attest = func(_ context.Context, m *manifest.Manifest) (map[string]string, error) {
			seen = m
			return map[string]string{"state": "shut down"}, nil
		}
	})
	conn := f.attempt()
	m := f.acknowledged(conn)
	if attest := f.finish(conn); attest.Facts["state"] != "shut down" {
		t.Errorf("attest is %+v", attest)
	}
	if err := result(); err != nil {
		t.Fatal(err)
	}
	if seen == nil || seen.Hash() != m.Hash() {
		t.Error("the hook did not get the manifest of the copy")
	}
}

func TestRunReturnsHeadError(t *testing.T) {
	t.Run("after hello", func(t *testing.T) {
		f := newFixture(t)
		result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
		conn := f.attempt()
		f.read(conn, msgHello)
		f.write(conn, &wire.Envelope{Type: msgError, Error: "facts differ"})
		f.drop()
		wantFatal(t, result(), "facts differ")
		f.settle()
	})
	t.Run("while chunks flow", func(t *testing.T) {
		f := newFixture(t)
		result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
		conn := f.attempt()
		f.open(conn)
		f.write(conn, &wire.Envelope{Type: msgReady})
		f.write(conn, &wire.Envelope{Type: msgError, Error: "writer is full"})
		f.drop()
		wantFatal(t, result(), "writer is full")
	})
}

func TestRunRetriesBrokenConnection(t *testing.T) {
	t.Run("within RetryFor", func(t *testing.T) {
		f := newFixture(t)
		result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
		first := f.open(f.attempt())
		f.drop()
		conn := f.attempt()
		second := f.acknowledged(conn)
		f.finish(conn)
		if err := result(); err != nil {
			t.Fatal(err)
		}
		if first.Hash() != second.Hash() {
			t.Error("the second attempt sent another manifest")
		}
		reports := f.reports()
		if reports[1].Attempt != 1 || reports[len(reports)-1].Attempt != 2 {
			t.Errorf("attempts run from %d to %d, want 1 to 2", reports[1].Attempt, reports[len(reports)-1].Attempt)
		}
	})
	t.Run("RetryFor 0", func(t *testing.T) {
		f := newFixture(t)
		result := f.run(nil)
		f.open(f.attempt())
		f.drop()
		err := result()
		if err == nil || isFatal(err) {
			t.Fatalf("got %v, want an error that is not fatal", err)
		}
		f.settle()
		if len(f.ctrl) != 0 {
			t.Error("the sender tried again")
		}
	})
}

func TestRunEndsWhenCommitted(t *testing.T) {
	f := newFixture(t)
	result := f.run(nil)
	conn := f.attempt()
	m := f.open(conn)
	if m.NumChunks() != 7 {
		t.Fatalf("manifest has %d chunks, want 7", m.NumChunks())
	}
	f.write(conn, &wire.Envelope{Type: msgReady, Committed: true})
	f.write(conn, &wire.Envelope{Type: msgDone})
	if err := result(); err != nil {
		t.Fatal(err)
	}
	f.settle()
	if last := f.reports()[len(f.reports())-1]; last.Step != "done" || last.ChunksDone != 7 {
		t.Errorf("last report %+v", last)
	}
}

// A file that lost bytes after the walk cannot give its chunks. The sender
// must stop and say so, not send what is left.
func TestRunStopsOnShrunkFile(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
	conn := f.attempt()
	f.open(conn)
	if err := os.Truncate(filepath.Join(f.root, "a"), 2); err != nil {
		t.Fatal(err)
	}
	f.write(conn, &wire.Envelope{Type: msgReady})
	f.read(conn, msgError)
	wantFatal(t, result(), "pgdata:a")
}

func TestRunRefusesUnknownChunk(t *testing.T) {
	f := newFixture(t)
	result := f.run(nil)
	conn := f.attempt()
	f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady, Chunks: []uint64{7}})
	f.read(conn, msgError)
	wantFatal(t, result(), "unknown chunk")
}

// The writers resume by manifest hash, so a source that changed between two
// runs must not have the hash of the run before.
func TestManifestHashFollowsSource(t *testing.T) {
	f := newFixture(t)
	hash := func() [32]byte {
		t.Helper()
		result := f.run(nil)
		conn := f.attempt()
		m := f.open(conn)
		f.write(conn, &wire.Envelope{Type: msgReady, Chunks: all(m), Committed: true})
		f.write(conn, &wire.Envelope{Type: msgDone})
		if err := result(); err != nil {
			t.Fatal(err)
		}
		return m.Hash()
	}
	before := hash()
	if hash() != before {
		t.Error("the hash of an unchanged source changed")
	}
	if err := os.Chtimes(filepath.Join(f.root, "z"), time.Time{}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if hash() == before {
		t.Error("a rewritten file kept the manifest hash")
	}
}

func TestRunChecksConfig(t *testing.T) {
	f := newFixture(t)
	src := newSource(t, sampleShutDown, true)
	f.cfg.PGDataVolume, f.cfg.PGDataDirectory = src.cfg.PGDataVolume, src.cfg.PGDataDirectory
	f.cfg.PGWALVolume, f.cfg.PGWALDirectory = src.cfg.PGWALVolume, src.cfg.PGWALDirectory
	bad := map[string]func(*Config){
		"no link":                 func(cfg *Config) { cfg.Link = nil },
		"no keys":                 func(cfg *Config) { cfg.Keys = nil },
		"bad session":             func(cfg *Config) { cfg.Session = "Not_A_Label" },
		"no data channel":         func(cfg *Config) { cfg.Channels = 0 },
		"too many":                func(cfg *Config) { cfg.Channels = 1 << 16 },
		"no data volume":          func(cfg *Config) { cfg.PGDataVolume = "" },
		"no data directory":       func(cfg *Config) { cfg.PGDataDirectory = "" },
		"WAL volume alone":        func(cfg *Config) { cfg.PGWALDirectory = "" },
		"WAL directory alone":     func(cfg *Config) { cfg.PGWALVolume = "" },
		"huge chunks":             func(cfg *Config) { cfg.ChunkSize = wire.MaxChunk + 1 },
		"database is not stopped": func(cfg *Config) { cfg.AcceptState = pgcontrol.StateShutDownInRecovery },
	}
	for name, change := range bad {
		t.Run(name, func(t *testing.T) {
			cfg := f.cfg
			change(&cfg)
			// A config that passes would wait for the head. The refusal must come before that.
			ctx, cancel := context.WithTimeout(t.Context(), wait)
			defer cancel()
			if err := Run(ctx, cfg); err == nil || ctx.Err() != nil {
				t.Errorf("got %v, want a refusal before the first attempt", err)
			}
		})
	}
	if len(f.ctrl) != 0 {
		t.Error("a bad config reached the head")
	}
}

// The interval travels in milliseconds, so a shorter one would reach the head as no interval.
func TestRunRefusesAHeartbeatBelowAMillisecond(t *testing.T) {
	f := newFixture(t)
	src := newSource(t, sampleShutDown, false)
	f.cfg.PGDataVolume, f.cfg.PGDataDirectory = src.cfg.PGDataVolume, src.cfg.PGDataDirectory
	f.cfg.Heartbeat = 999 * time.Microsecond
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	if err := Run(ctx, f.cfg); err == nil || !strings.Contains(err.Error(), "send: heartbeat interval 999µs") {
		t.Errorf("got %v, want a refusal that names the interval", err)
	}
	if len(f.ctrl) != 0 {
		t.Error("a bad config reached the head")
	}
}

// Run reads the control file itself: the first report and the manifest name the database.
func TestRunReadsTheControlFile(t *testing.T) {
	f := newFixture(t)
	src := newSource(t, sampleShutDown, true)
	cfg := src.cfg
	cfg.Link, cfg.Keys, cfg.Session, cfg.Channels, cfg.Progress = f.cfg.Link, f.cfg.Keys, testSession, 1, f.cfg.Progress
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), cfg) }()
	conn := f.attempt()
	m := f.open(conn)
	if m.Identity[manifest.IdentitySystemIdentifier] != testSystem || m.Identity[manifest.IdentityClusterState] != pgcontrol.StateShutDown {
		t.Errorf("identity is %v", m.Identity)
	}
	f.write(conn, &wire.Envelope{Type: msgReady, Committed: true})
	f.write(conn, &wire.Envelope{Type: msgDone})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(wait):
		t.Fatal("the sender did not return")
	}
	reports := f.reports()
	walk := wire.Progress{
		Role: roleSender, Step: "walk", ChunksTotal: m.NumChunks(), BytesTotal: m.TotalBytes(),
		SystemIdentifier: testSystem, ClusterState: pgcontrol.StateShutDown,
	}
	if reports[0] != walk {
		t.Errorf("first report %+v, want %+v", reports[0], walk)
	}
}

func TestRunEndsWithContext(t *testing.T) {
	f := newFixture(t)
	cfg := f.cfg
	cfg.Link = blockedLink{}
	cfg.RetryFor = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.send(ctx, cfg) }()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v, want context.Canceled", err)
		}
	case <-time.After(wait):
		t.Fatal("the sender did not return")
	}
}

// While the head works on its answer, nothing of the copy moves. Every channel
// of the sender must still carry a byte within every interval.
func TestHeartbeatsOnEveryChannel(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.Heartbeat = 20 * time.Millisecond })
	conn := f.attempt()
	m := f.open(conn)
	for range 3 {
		f.read(conn, wire.TypeHeartbeat)
	}
	for deadline := time.Now().Add(wait); ; time.Sleep(5 * time.Millisecond) {
		counts := []int64{f.beats[1].Load(), f.beats[2].Load(), f.beats[3].Load()}
		if slices.Min(counts) >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("heartbeats on the data channels: %v, want 3 on each", counts)
		}
	}
	// The heartbeats went between the frames of no chunk: the copy still passes.
	f.write(conn, &wire.Envelope{Type: msgReady})
	f.round(conn, m, all(m)...)
	f.write(conn, &wire.Envelope{Type: msgReceived, OK: true})
	f.finish(conn)
	if err := result(); err != nil {
		t.Fatal(err)
	}
	f.settle()
}

// A head that sends nothing is gone, also when no connection broke. The
// attempt must end after the silence that the interval of the head allows.
func TestSilentHeadEndsTheAttempt(t *testing.T) {
	f := newFixture(t)
	result := f.run(nil)
	conn := f.attempt()
	f.read(conn, msgHello)
	start := time.Now()
	f.write(conn, &wire.Envelope{Type: msgHello, Session: testSession, Heartbeat: 100})
	err := result()
	if !errors.Is(err, wire.ErrSilent) || isFatal(err) {
		t.Fatalf("got %v, want the silence of the head as an error that a new attempt may follow", err)
	}
	if took, limit := time.Since(start), wire.Silence(100*time.Millisecond); took < limit || took > 5*limit {
		t.Errorf("the attempt ended after %s, want it after the %s that the head may be silent", took, limit)
	}
}

// A head of a version without heartbeats would let the connections go idle.
// The sender must name the cause and must not try again.
func TestHeadWithoutHeartbeats(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.RetryFor = time.Minute })
	conn := f.attempt()
	f.read(conn, msgHello)
	f.write(conn, &wire.Envelope{Type: msgHello, Session: testSession})
	if told := f.read(conn, msgError); !strings.Contains(told.Error, "same version") {
		t.Errorf("the head was told %q, want the version mismatch", told.Error)
	}
	wantFatal(t, result(), "same version")
}

// The head can go silent on a data channel alone, for example when one path
// through a load balancer fails. Its heartbeats on the control channel hide
// that, so the reader of the data channel must end the attempt.
func TestSilentDataChannelEndsTheAttempt(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.Heartbeat = 20 * time.Millisecond })
	conn := f.attempt()
	f.read(conn, msgHello)
	f.write(conn, &wire.Envelope{Type: msgHello, Session: testSession, Heartbeat: 100})
	f.read(conn, msgManifest)
	// The sender has the limit of the head now. An answer that comes after this
	// point makes every data channel start its next read with that limit.
	seen := []int64{f.beats[1].Load(), f.beats[2].Load(), f.beats[3].Load()}
	for deadline := time.Now().Add(wait); ; time.Sleep(5 * time.Millisecond) {
		if f.beats[1].Load() > seen[0] && f.beats[2].Load() > seen[1] && f.beats[3].Load() > seen[2] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no heartbeat of the sender on every data channel after the hello")
		}
	}
	f.muteData.Store(true)
	start := time.Now()
	f.keepAlive(conn)
	err := result()
	if !errors.Is(err, wire.ErrSilent) || isFatal(err) || !strings.Contains(err.Error(), "send: data channel ") {
		t.Fatalf("got %v, want the silence on a data channel as an error that a new attempt may follow", err)
	}
	if took, limit := time.Since(start), wire.Silence(100*time.Millisecond); took < limit/2 || took > 5*limit {
		t.Errorf("the attempt ended after %s, want it after the %s that the head may be silent", took, limit)
	}
}

// noDataLink opens the control channel only.
type noDataLink struct{ fakeLink }

var errNoData = errors.New("no route for a data channel")

func (l noDataLink) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	if channel > 0 {
		return nil, errNoData
	}
	return l.fakeLink.Open(ctx, channel)
}

// After a failure the sender waits for the reason of the head. A head that
// has none stays connected and sends heartbeats, and they must not make the
// sender wait longer than the grace.
func TestRunWaitsOnlyTheGraceForTheReasonOfTheHead(t *testing.T) {
	f := newFixture(t)
	result := f.run(func(cfg *Config) { cfg.Link = noDataLink{cfg.Link.(fakeLink)} })
	conn := f.attempt()
	f.open(conn)
	f.write(conn, &wire.Envelope{Type: msgReady})
	start := time.Now()
	f.keepAlive(conn)
	err := result()
	if !errors.Is(err, errNoData) || isFatal(err) {
		t.Fatalf("got %v, want the failure of the data channels as an error that a new attempt may follow", err)
	}
	if took := time.Since(start); took < grace/2 || took > 5*grace {
		t.Errorf("the sender returned after %s, want it after the grace of %s", took, grace)
	}
}

// slowConn is a data channel that takes its time for every write, so a second
// writer has the time to come between the three writes of one frame.
type slowConn struct {
	net.Conn // nil: the sender only writes, reads and closes a data channel
	mu       sync.Mutex
	stream   bytes.Buffer
	closed   chan struct{}
}

func (c *slowConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	c.stream.Write(p)
	c.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	return len(p), nil
}

func (c *slowConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *slowConn) Close() error {
	close(c.closed)
	return nil
}

// A chunk frame is three writes. A heartbeat that is due in that time must
// wait for the end of the frame, and a chunk must wait for the end of a
// heartbeat, or the head reads a broken frame.
func TestHeartbeatWaitsForTheFrame(t *testing.T) {
	f := newFixture(t)
	cfg := f.cfg
	cfg.Heartbeat = time.Millisecond
	m, err := f.walk(cfg)
	if err != nil {
		t.Fatal(err)
	}
	dirs := map[string]string{manifest.RootPGData: f.root, manifest.RootPGWAL: f.wal}
	s, err := newSender(cfg, m, dirs, pgcontrol.Data{State: pgcontrol.StateShutDown})
	if err != nil {
		t.Fatal(err)
	}
	conn := &slowConn{closed: make(chan struct{})}
	ctx, cancel := context.WithCancelCause(context.Background())
	c := &conv{sender: s, cancel: cancel, data: []net.Conn{conn}, dataMu: make([]sync.Mutex, 1)}
	c.keep(ctx, 0)
	buf := make([]byte, m.ChunkSize)
	for _, id := range all(m) {
		if err := c.sendChunk(0, id, buf); err != nil {
			t.Fatal(err)
		}
	}
	cancel(nil)
	_ = conn.Close()
	c.wg.Wait()

	var chunks []uint64
	beats := 0
	for r := bytes.NewReader(conn.stream.Bytes()); r.Len() > 0; {
		id, payload, sum, err := wire.ReadChunk(r, nil)
		switch {
		case err != nil:
			t.Fatalf("after the chunks %v and %d heartbeats, the stream does not hold a whole frame: %v", chunks, beats, err)
		case sum == [sha256.Size]byte{} && id == wire.HeartbeatID && len(payload) == 0:
			beats++
		case sum == sha256.Sum256(payload):
			chunks = append(chunks, id)
		default:
			t.Fatalf("after the chunks %v and %d heartbeats, the frame with the id %d is broken", chunks, beats, id)
		}
	}
	if !slices.Equal(chunks, all(m)) || beats == 0 {
		t.Errorf("the stream holds the chunks %v and %d heartbeats, want the chunks %v in order and a heartbeat", chunks, beats, all(m))
	}
}
