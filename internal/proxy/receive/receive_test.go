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

package receive

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testSession = "move-01"
	loopback    = "127.0.0.1:0"
	testTimeout = 20 * time.Second
	// quiet is how long a test watches for a message that must not come.
	quiet = 200 * time.Millisecond

	testSystem   = "7715852956029782674"
	testState    = "shut down in recovery"
	roleReceiver = "receiver"
	// peerBeat is the heartbeat interval that the fake sender names, in milliseconds.
	peerBeat = 15000
)

// env holds the key material and the manifest of one test.
type env struct {
	t                        *testing.T
	sender, receiver, writer *session.Peer
	m                        *manifest.Manifest
	link                     *fakeLink
	progress                 chan wire.Progress
}

// newEnv makes a copy with one file per size, in id order. The two held files
// that every copy has are empty, so they take no chunk id.
func newEnv(t *testing.T, chunkSize int64, sizes ...int64) *env {
	t.Helper()
	keys := t.TempDir()
	if err := session.Generate(testSession, keys); err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, link: &fakeLink{peers: map[uint16]chan net.Conn{}}, progress: make(chan wire.Progress, 4096)}
	for role, p := range map[string]**session.Peer{"sender": &e.sender, roleReceiver: &e.receiver, "writer": &e.writer} {
		peer, err := session.Load(keys, role)
		if err != nil {
			t.Fatal(err)
		}
		*p = peer
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	files := map[string]int64{manifest.PathVersion: 0, manifest.PathControl: 0}
	for i, size := range sizes {
		files[fmt.Sprintf("f%02d", i)] = size
	}
	for name, size := range files {
		name = filepath.Join(root, filepath.FromSlash(name))
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(name, size); err != nil {
			t.Fatal(err)
		}
	}
	m, err := manifest.Walk(root, t.TempDir(), manifest.Options{
		ChunkSize: chunkSize,
		Held:      []string{"pgdata:" + manifest.PathVersion, "pgdata:" + manifest.PathControl},
		Identity:  map[string]string{manifest.IdentitySystemIdentifier: testSystem, manifest.IdentityClusterState: testState},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	e.m = m
	return e
}

func (e *env) config(writers ...*fakeWriter) Config {
	cfg := Config{
		Link:     e.link,
		Keys:     e.receiver,
		Session:  testSession,
		Facts:    map[string]string{"side": "target"},
		Progress: func(p wire.Progress) { e.progress <- p },
	}
	for _, w := range writers {
		cfg.Writers = append(cfg.Writers, w.ln.Addr().String())
	}
	return cfg
}

// running is one call of Run. err is set when done is closed.
type running struct {
	done chan struct{}
	err  error
}

// start runs the head. The context ends with the test, so a head never outlives it.
func (e *env) start(cfg Config) *running {
	ctx, cancel := context.WithCancel(context.Background())
	run := &running{done: make(chan struct{})}
	go func() {
		defer close(run.done)
		run.err = Run(ctx, cfg)
	}()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-run.done:
		case <-time.After(testTimeout):
			e.t.Error("Run did not return after its context ended")
		}
	})
	return run
}

func (e *env) result(run *running) error {
	e.t.Helper()
	select {
	case <-run.done:
		return run.err
	case <-time.After(testTimeout):
		e.t.Fatal("Run did not return")
		return nil
	}
}

func (e *env) wantFatal(run *running) {
	e.t.Helper()
	err := e.result(run)
	if _, fatal := errors.AsType[*wire.Fatal](err); !fatal {
		e.t.Fatalf("Run returned %v, want a *wire.Fatal", err)
	}
}

// lastProgress drains the reports. Run has returned, so no more come. Every
// report of a head that has the manifest must name the database of the copy.
func (e *env) lastProgress() (last wire.Progress, n int) {
	e.t.Helper()
	for {
		select {
		case p := <-e.progress:
			if p.SystemIdentifier != testSystem || p.ClusterState != testState {
				e.t.Errorf("report %+v does not name the database", p)
			}
			last, n = p, n+1
		default:
			return last, n
		}
	}
}

// fakeLink pairs like the relay does: Open returns when the sender has taken its half.
type fakeLink struct {
	mu    sync.Mutex
	peers map[uint16]chan net.Conn
}

func (l *fakeLink) peer(channel uint16) chan net.Conn {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.peers[channel] == nil {
		l.peers[channel] = make(chan net.Conn)
	}
	return l.peers[channel]
}

func (l *fakeLink) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	ln, err := net.Listen("tcp", loopback)
	if err != nil {
		return nil, err
	}
	defer func() { _ = ln.Close() }()
	far, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		return nil, err
	}
	near, err := ln.Accept()
	if err != nil {
		return nil, errors.Join(err, far.Close())
	}
	select {
	case l.peer(channel) <- far:
		return near, nil
	case <-ctx.Done():
		return nil, errors.Join(ctx.Err(), far.Close(), near.Close())
	}
}

func (*fakeLink) Addr() net.Addr { return nil }
func (*fakeLink) Close() error   { return nil }

// fakeSender speaks the sender side of the conversation, step by step.
type fakeSender struct {
	e    *env
	ctl  *tls.Conn
	data []*tls.Conn
	msgs chan *wire.Envelope // closed when the control channel ends
	// beats counts the heartbeats of the head: index 0 is the control channel, then the data channels.
	beats [3]atomic.Int64
}

func (e *env) take(channel int) *tls.Conn {
	e.t.Helper()
	select {
	case raw := <-e.link.peer(uint16(channel)):
		conn := tls.Client(raw, e.sender.ClientTLS("receiver", testSession))
		e.t.Cleanup(func() { _ = conn.Close() })
		if err := conn.Handshake(); err != nil {
			e.t.Fatalf("channel %d: %v", channel, err)
		}
		return conn
	case <-time.After(testTimeout):
		e.t.Fatalf("the head did not open channel %d", channel)
		return nil
	}
}

// connect opens the control channel and says hello.
func (e *env) connect(sessionID string, channels int) *fakeSender {
	e.t.Helper()
	return e.connectWith(&wire.Envelope{
		Type: msgHello, Session: sessionID, Channels: channels, Facts: map[string]string{"side": "source"}, Heartbeat: peerBeat,
	})
}

// connectWith opens the control channel and says the given hello.
func (e *env) connectWith(hello *wire.Envelope) *fakeSender {
	e.t.Helper()
	s := &fakeSender{e: e, ctl: e.take(0), msgs: make(chan *wire.Envelope, 4096)}
	go func() {
		defer close(s.msgs)
		for {
			msg, err := wire.ReadMessage(s.ctl)
			if err != nil {
				return
			}
			if msg.Type == wire.TypeHeartbeat {
				s.beats[0].Add(1)
				continue
			}
			s.msgs <- msg
		}
	}()
	s.send(hello)
	return s
}

// open takes data channel k and counts the heartbeats that the head sends back on it.
func (s *fakeSender) open(k int) {
	s.e.t.Helper()
	conn := s.e.take(k)
	s.data = append(s.data, conn)
	go func() {
		for {
			id, _, err := wire.ReadAck(conn)
			if err != nil {
				return
			}
			if id != wire.HeartbeatID {
				s.e.t.Errorf("the head sent an answer for chunk %d on data channel %d, want heartbeats only", id, k)
			}
			if k < len(s.beats) {
				s.beats[k].Add(1)
			}
		}
	}()
}

// begin runs the conversation up to ready and opens the data channels.
func (e *env) begin(channels int) (*fakeSender, *wire.Envelope) {
	e.t.Helper()
	s := e.connect(testSession, channels)
	_, hello := s.until(msgHello)
	if hello.Facts["side"] != "target" || hello.Session != testSession {
		e.t.Fatalf("hello of the head: %+v", hello)
	}
	for k := 1; k <= channels; k++ {
		s.open(k)
	}
	s.send(&wire.Envelope{Type: msgManifest, Manifest: e.m})
	_, ready := s.until(msgReady)
	return s, ready
}

// send puts a heartbeat ahead of every message but the hello, so the head meets one at every step.
func (s *fakeSender) send(msg *wire.Envelope) {
	s.e.t.Helper()
	if msg.Type != msgHello {
		if err := wire.WriteMessage(s.ctl, &wire.Envelope{Type: wire.TypeHeartbeat}); err != nil {
			s.e.t.Fatal(err)
		}
	}
	if err := wire.WriteMessage(s.ctl, msg); err != nil {
		s.e.t.Fatal(err)
	}
}

func (s *fakeSender) payload(id uint64) []byte {
	s.e.t.Helper()
	_, _, n, err := s.e.m.Locate(id)
	if err != nil {
		s.e.t.Fatal(err)
	}
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(id)
	}
	return p
}

// frame puts a heartbeat ahead of every chunk, so the head meets one between any two frames.
func (s *fakeSender) frame(channel int, id uint64) {
	s.e.t.Helper()
	p := s.payload(id)
	err := wire.WriteChunk(s.data[channel-1], wire.HeartbeatID, nil, [sha256.Size]byte{})
	if err == nil {
		err = wire.WriteChunk(s.data[channel-1], id, p, sha256.Sum256(p))
	}
	if err != nil {
		s.e.t.Fatal(err)
	}
}

// until reads up to the message of the wanted type and returns the ids of the acks before it.
func (s *fakeSender) until(want string) (acked []uint64, msg *wire.Envelope) {
	s.e.t.Helper()
	for {
		select {
		case msg, ok := <-s.msgs:
			switch {
			case !ok:
				s.e.t.Fatalf("control channel closed, want %q", want)
			case msg.Type == want:
				return acked, msg
			case msg.Type == msgAck:
				acked = append(acked, msg.Chunks...)
			default:
				s.e.t.Fatalf("head sent %+v, want %q", msg, want)
			}
		case <-time.After(testTimeout):
			s.e.t.Fatalf("no %q from the head", want)
		}
	}
}

// none proves that the head holds its next message back.
func (s *fakeSender) none() {
	s.e.t.Helper()
	select {
	case msg, ok := <-s.msgs:
		s.e.t.Fatalf("head sent %+v (open %v), want nothing yet", msg, ok)
	case <-time.After(quiet):
	}
}

// finish runs the conversation from a clean received to done.
func (s *fakeSender) finish() {
	s.e.t.Helper()
	if _, v := s.until(msgVerified); !v.OK {
		s.e.t.Fatalf("verified: %+v", v)
	}
	s.until(msgAttestRequest)
	s.send(&wire.Envelope{Type: msgAttest, OK: true, Facts: map[string]string{"stopped": "yes"}})
	s.until(msgDone)
}

type gotFrame struct {
	ID      uint64
	Channel int
	SumOK   bool
}

// fakeWriter is a writer without a disk. The setup of newWriter sets its fields before it serves.
type fakeWriter struct {
	ln net.Listener
	wg sync.WaitGroup

	beginErr   string
	status     func(id uint64, seen int) byte // nil: AckOK
	holdRead   chan struct{}                  // when set, no frame is read until it is closed
	holdAck    chan struct{}                  // when set, no ack is written until it is closed
	holdCommit chan struct{}                  // when set, commit waits until it is closed
	holdVerify chan struct{}                  // when set, verify waits until it is closed
	twice      bool                           // every answer to a frame is written two times
	noBeat     bool                           // the ready answer names no heartbeat interval, as an older version
	mute       bool                           // no heartbeat between the answers
	stop       chan struct{}                  // closed when the test ends
	// checked is the progress that the writer reports in heartbeats before it answers its first verify: chunks and bytes.
	checked [][2]uint64

	// beats counts the heartbeats of the head: index 0 is the control connection, then the data connections.
	beats [3]atomic.Int64

	mu        sync.Mutex
	conns     []net.Conn
	acked     map[uint64]bool
	committed bool
	verifyBad [][]uint64 // the answers of the first verify calls. After them, verify is clean
	seen      map[uint64]int
	frames    []gotFrame
	opens     []int
	events    []string
}

func (e *env) newWriter(addr string, setup ...func(*fakeWriter)) *fakeWriter {
	e.t.Helper()
	ln, err := tls.Listen("tcp", addr, e.writer.ServerTLS("receiver", testSession))
	if err != nil {
		e.t.Fatal(err)
	}
	w := &fakeWriter{ln: ln, acked: map[uint64]bool{}, seen: map[uint64]int{}, stop: make(chan struct{})}
	for _, f := range setup {
		f(w)
	}
	w.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			w.mu.Lock()
			w.conns = append(w.conns, conn)
			w.mu.Unlock()
			w.wg.Go(func() { w.serve(conn) })
		}
	})
	e.t.Cleanup(func() {
		_ = ln.Close()
		close(w.stop)
		w.mu.Lock()
		for _, c := range w.conns {
			_ = c.Close()
		}
		w.mu.Unlock()
		for _, hold := range []chan struct{}{w.holdRead, w.holdAck, w.holdCommit, w.holdVerify} {
			release(hold)
		}
		w.wg.Wait()
	})
	return w
}

// acked is a setup: the writer holds these chunks from an earlier attempt.
func acked(ids ...uint64) func(*fakeWriter) {
	return func(w *fakeWriter) {
		for _, id := range ids {
			w.acked[id] = true
		}
	}
}

// release opens a hold once, also when the test has opened it already.
func release(hold chan struct{}) {
	if hold == nil {
		return
	}
	select {
	case <-hold:
	default:
		close(hold)
	}
}

func wait(hold chan struct{}) {
	if hold != nil {
		<-hold
	}
}

func (w *fakeWriter) serve(conn net.Conn) {
	open, err := wire.ReadMessage(conn)
	if err != nil || open.Type != msgOpen || open.Session != testSession {
		_ = conn.Close()
		return
	}
	w.mu.Lock()
	w.opens = append(w.opens, open.Channel)
	w.mu.Unlock()
	if every, ok := open.Interval(); ok && !w.mute {
		w.wg.Go(func() { w.beat(conn, open.Channel, every) })
	}
	if open.Channel == 0 {
		w.control(conn, open.Heartbeat)
		return
	}
	var buf []byte
	for {
		wait(w.holdRead)
		id, payload, sum, err := wire.ReadChunk(conn, buf)
		if err != nil {
			return
		}
		buf = payload
		if id == wire.HeartbeatID {
			if open.Channel < len(w.beats) {
				w.beats[open.Channel].Add(1)
			}
			continue
		}
		status := wire.AckOK
		w.mu.Lock()
		w.seen[id]++
		w.frames = append(w.frames, gotFrame{ID: id, Channel: open.Channel, SumOK: sha256.Sum256(payload) == sum})
		if w.status != nil {
			status = w.status(id, w.seen[id])
		}
		w.mu.Unlock()
		wait(w.holdAck)
		w.mu.Lock()
		if status == wire.AckOK {
			w.acked[id] = true
		}
		w.mu.Unlock()
		// A heartbeat ahead of every answer, so the head meets one between any two answers.
		if err := wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK); err != nil {
			return
		}
		for range 1 + map[bool]int{true: 1}[w.twice] {
			if err := wire.WriteAck(conn, id, status); err != nil {
				return
			}
		}
	}
}

// beat sends the heartbeats of a writer at the interval of the head, also while a hold keeps an answer back.
func (w *fakeWriter) beat(conn net.Conn, channel int, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-tick.C:
		}
		var err error
		if channel == 0 {
			err = wire.WriteMessage(conn, &wire.Envelope{Type: wire.TypeHeartbeat})
		} else {
			err = wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK)
		}
		if err != nil {
			return
		}
	}
}

// control answers the requests of the head. beat is the interval that the head named.
func (w *fakeWriter) control(conn net.Conn, beat int64) {
	if w.noBeat {
		beat = 0
	}
	for {
		req, err := wire.ReadMessage(conn)
		if err != nil {
			return
		}
		if req.Type == wire.TypeHeartbeat {
			w.beats[0].Add(1)
			continue
		}
		// A heartbeat ahead of every answer. For a verify it tells how far the writer is.
		progress := [][2]uint64{{}}
		if req.Type == msgVerify && len(w.checked) > 0 {
			// A later verification reports nothing, so it shows what the head kept of this one.
			progress, w.checked = w.checked, nil
		}
		for _, p := range progress {
			if err := wire.WriteMessage(conn, &wire.Envelope{Type: wire.TypeHeartbeat, Count: p[0], Bytes: p[1]}); err != nil {
				return
			}
		}
		switch req.Type {
		case msgCommit:
			wait(w.holdCommit)
		case msgVerify:
			wait(w.holdVerify)
		}
		w.mu.Lock()
		w.events = append(w.events, req.Type)
		var answer wire.Envelope
		switch {
		case req.Type == msgBegin && (w.beginErr != "" || req.Manifest == nil):
			answer = wire.Envelope{Type: msgError, Error: w.beginErr}
		case req.Type == msgBegin:
			answer = wire.Envelope{Type: msgReady, Chunks: slices.Sorted(maps.Keys(w.acked)), Committed: w.committed, Heartbeat: beat}
		case req.Type == msgVerify && len(w.verifyBad) > 0 && len(w.verifyBad[0]) > 0:
			answer = wire.Envelope{Type: msgVerified, Chunks: w.verifyBad[0]}
			for _, id := range w.verifyBad[0] {
				delete(w.acked, id)
			}
			w.verifyBad = w.verifyBad[1:]
		case req.Type == msgVerify:
			answer = wire.Envelope{Type: msgVerified, OK: true}
		case req.Type == msgCommit:
			w.committed = true
			answer = wire.Envelope{Type: msgCommitted}
		default:
			answer = wire.Envelope{Type: msgError, Error: "unknown request " + req.Type}
		}
		w.mu.Unlock()
		if err := wire.WriteMessage(conn, &answer); err != nil {
			return
		}
	}
}

func (w *fakeWriter) got() (frames []gotFrame, events []string, opens []int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	opens = slices.Clone(w.opens)
	slices.Sort(opens)
	return slices.Clone(w.frames), slices.Clone(w.events), opens
}

// awaitFrames polls, because the writer has no other way to tell the test.
func (w *fakeWriter) awaitFrames(t *testing.T, n int) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); ; time.Sleep(5 * time.Millisecond) {
		if frames, _, _ := w.got(); len(frames) >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("writer did not get %d frames", n)
		}
	}
}

func sortFrames(frames []gotFrame) []gotFrame {
	slices.SortFunc(frames, func(a, b gotFrame) int { return int(a.ID) - int(b.ID) })
	return frames
}

func TestCopy(t *testing.T) {
	// Chunks of 4 bytes: ids 0..2 in the first file, 3 and 4 in the second, none in the third.
	e := newEnv(t, 4, 10, 8, 0)
	w1, w2 := e.newWriter(loopback, acked(0, 1, 2)), e.newWriter(loopback, acked(1, 2, 3))
	cfg := e.config(w1, w2)
	var compared map[string]string
	cfg.Compare = func(facts map[string]string) error {
		compared = facts
		return nil
	}
	run := e.start(cfg)

	s, ready := e.begin(2)
	if ready.Committed || !slices.Equal(ready.Chunks, []uint64{1, 2}) {
		t.Fatalf("ready: %+v, want the chunks 1 and 2 that both writers hold", ready)
	}
	s.frame(1, 0)
	s.frame(2, 3)
	s.frame(1, 4)
	s.send(&wire.Envelope{Type: msgSent, Count: 3})
	acked, received := s.until(msgReceived)
	slices.Sort(acked)
	if !received.OK || !slices.Equal(acked, []uint64{0, 3, 4}) {
		t.Fatalf("received %+v after the acks %v", received, acked)
	}
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}

	if compared["side"] != "source" {
		t.Errorf("Compare got %v", compared)
	}
	wantFrames := []gotFrame{{0, 1, true}, {3, 2, true}, {4, 1, true}}
	for i, w := range []*fakeWriter{w1, w2} {
		frames, events, opens := w.got()
		if !slices.Equal(sortFrames(frames), wantFrames) {
			t.Errorf("writer %d got the frames %+v, want %+v", i, frames, wantFrames)
		}
		if !slices.Equal(events, []string{msgBegin, msgVerify, msgCommit}) {
			t.Errorf("writer %d got the requests %v", i, events)
		}
		if !slices.Equal(opens, []int{0, 1, 2}) {
			t.Errorf("writer %d got the channels %v", i, opens)
		}
	}
	last, n := e.lastProgress()
	want := wire.Progress{
		Role: roleReceiver, Step: msgDone, Attempt: 1, ChunksTotal: 5, ChunksDone: 5, BytesTotal: 18, BytesDone: 18,
		SystemIdentifier: testSystem, ClusterState: testState,
	}
	if n < 4 || last != want {
		t.Errorf("%d progress reports, the last is %+v, want %+v", n, last, want)
	}
}

// A head without the manifest knows no database, so its report names none.
func TestReportBeforeTheManifest(t *testing.T) {
	var got wire.Progress
	h := &head{cfg: Config{Progress: func(p wire.Progress) { got = p }}, attempt: 2}
	h.report("connect")
	if want := (wire.Progress{Role: roleReceiver, Step: "connect", Attempt: 2}); got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestRunRefusesBadConfig(t *testing.T) {
	e := newEnv(t, 4, 4)
	good := e.config(e.newWriter(loopback))
	for name, change := range map[string]func(*Config){
		"no link":    func(c *Config) { c.Link = nil },
		"no keys":    func(c *Config) { c.Keys = nil },
		"no writers": func(c *Config) { c.Writers = nil },
		"bad id":     func(c *Config) { c.Session = "Not A Label" },
	} {
		cfg := good
		change(&cfg)
		if err := Run(t.Context(), cfg); err == nil {
			t.Errorf("%s: Run returned nil", name)
		}
	}
}

// The interval travels in milliseconds, so a shorter one would reach the peers as no interval.
func TestRunRefusesAHeartbeatBelowAMillisecond(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback)
	cfg := e.config(w)
	cfg.Heartbeat = 999 * time.Microsecond
	if err := Run(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "receive: heartbeat interval 999µs") {
		t.Errorf("got %v, want a refusal that names the interval", err)
	}
	if _, _, opens := w.got(); len(opens) != 0 {
		t.Errorf("a bad config reached the writer: %v", opens)
	}
}

// A frame that comes before the writers are open waits for them. The end of
// the attempt must end that wait, or Run would never return.
func TestEarlyFrameDoesNotOutliveTheAttempt(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback)
	cfg := e.config(w)
	cfg.Heartbeat = 20 * time.Millisecond
	run := e.start(cfg)
	s := e.connect(testSession, 1)
	s.until(msgHello)
	s.open(1)
	s.frame(1, 0)
	// Two heartbeats of the head later it has read the frame.
	for seen, deadline := s.beats[1].Load(), time.Now().Add(testTimeout); s.beats[1].Load() < seen+2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the head sent no heartbeat on the data channel")
		}
	}
	s.send(&wire.Envelope{Type: msgError, Error: "a file vanished"})
	e.wantFatal(run)
	if frames, _, opens := w.got(); len(frames) != 0 || len(opens) != 0 {
		t.Errorf("the writer got %d frames on the connections %v, want nothing before the manifest", len(frames), opens)
	}
}

func TestAckOnlyAfterEveryWriter(t *testing.T) {
	e := newEnv(t, 4, 8)
	hold := make(chan struct{})
	w1, w2 := e.newWriter(loopback), e.newWriter(loopback, func(w *fakeWriter) { w.holdAck = hold })
	e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	s.frame(1, 0)
	w1.awaitFrames(t, 1)
	w2.awaitFrames(t, 1)
	// The first writer has answered and the second has the frame, but has not answered.
	s.none()
	close(hold)
	s.send(&wire.Envelope{Type: msgSent, Count: 1})
	if acked, _ := s.until(msgReceived); !slices.Equal(acked, []uint64{0}) {
		t.Fatalf("acks %v, want chunk 0", acked)
	}
}

func TestTwoAnswersOfOneWriterDoNotCountForAnother(t *testing.T) {
	e := newEnv(t, 4, 4)
	hold := make(chan struct{})
	w1 := e.newWriter(loopback, func(w *fakeWriter) { w.twice = true })
	w2 := e.newWriter(loopback, func(w *fakeWriter) { w.holdAck = hold })
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	s.frame(1, 0)
	if acks, _ := s.until(msgError); len(acks) != 0 {
		t.Fatalf("the head acknowledged %v, but the second writer never answered", acks)
	}
	e.wantFatal(run)
}

func TestFailedChunkGoesBackToTheSender(t *testing.T) {
	for _, status := range []byte{wire.AckBadSum, wire.AckWriteFail} {
		t.Run(fmt.Sprint("status ", status), func(t *testing.T) {
			e := newEnv(t, 4, 8)
			w1, w2 := e.newWriter(loopback), e.newWriter(loopback, func(w *fakeWriter) {
				w.status = func(id uint64, seen int) byte {
					if id == 1 && seen == 1 {
						return status
					}
					return wire.AckOK
				}
			})
			run := e.start(e.config(w1, w2))

			s, _ := e.begin(1)
			s.frame(1, 0)
			s.frame(1, 1)
			s.send(&wire.Envelope{Type: msgSent, Count: 2})
			acked, received := s.until(msgReceived)
			if received.OK || !slices.Equal(received.Chunks, []uint64{1}) || !slices.Equal(acked, []uint64{0}) {
				t.Fatalf("received %+v after the acks %v, want chunk 1 failed and only chunk 0 acked", received, acked)
			}
			// No writer may verify while a chunk is open.
			s.none()
			if _, events, _ := w1.got(); !slices.Equal(events, []string{msgBegin}) {
				t.Fatalf("writer got the requests %v before a clean received", events)
			}
			s.frame(1, 1)
			s.send(&wire.Envelope{Type: msgSent, Count: 1})
			acked, received = s.until(msgReceived)
			if !received.OK || !slices.Equal(acked, []uint64{1}) {
				t.Fatalf("second received %+v after the acks %v", received, acked)
			}
			s.finish()
			if err := e.result(run); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFailingChunkIsFatalAfterFiveRounds(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback, func(w *fakeWriter) {
		w.status = func(uint64, int) byte { return wire.AckWriteFail }
	})
	run := e.start(e.config(w))

	s, _ := e.begin(1)
	for round := 1; round <= maxRounds; round++ {
		s.frame(1, 0)
		s.send(&wire.Envelope{Type: msgSent, Count: 1})
		if round < maxRounds {
			if _, received := s.until(msgReceived); received.OK {
				t.Fatalf("round %d: received is OK", round)
			}
		}
	}
	s.until(msgError)
	e.wantFatal(run)
	if _, events, _ := w.got(); !slices.Equal(events, []string{msgBegin}) {
		t.Errorf("writer got the requests %v", events)
	}
}

func TestReceivedWaitsForCount(t *testing.T) {
	e := newEnv(t, 4, 8)
	e.start(e.config(e.newWriter(loopback)))

	s, _ := e.begin(2)
	s.frame(1, 0)
	s.send(&wire.Envelope{Type: msgSent, Count: 2})
	select {
	case msg := <-s.msgs:
		if msg == nil || msg.Type != msgAck {
			t.Fatalf("head sent %+v, want the ack of chunk 0", msg)
		}
	case <-time.After(testTimeout):
		t.Fatal("no ack of chunk 0")
	}
	// One frame of the two is still on its way.
	s.none()
	s.frame(2, 1)
	if acked, received := s.until(msgReceived); !received.OK || !slices.Equal(acked, []uint64{1}) {
		t.Fatalf("received %+v after the acks %v", received, acked)
	}
}

func TestVerifyForwardsBadChunksOfAnyWriter(t *testing.T) {
	e := newEnv(t, 4, 12)
	w1 := e.newWriter(loopback, func(w *fakeWriter) { w.verifyBad = [][]uint64{{2}} })
	w2 := e.newWriter(loopback, func(w *fakeWriter) { w.verifyBad = [][]uint64{{0}} })
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	for id := range uint64(3) {
		s.frame(1, id)
	}
	s.send(&wire.Envelope{Type: msgSent, Count: 3})
	s.until(msgReceived)
	if _, verified := s.until(msgVerified); verified.OK || !slices.Equal(verified.Chunks, []uint64{0, 2}) {
		t.Fatalf("verified %+v, want the bad chunks 0 and 2", verified)
	}
	s.frame(1, 0)
	s.frame(1, 2)
	s.send(&wire.Envelope{Type: msgSent, Count: 2})
	if _, received := s.until(msgReceived); !received.OK {
		t.Fatalf("received %+v", received)
	}
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}
	if _, events, _ := w1.got(); !slices.Equal(events, []string{msgBegin, msgVerify, msgVerify, msgCommit}) {
		t.Errorf("writer got the requests %v", events)
	}
}

func TestBadVerifyIsFatalAfterThreeLoops(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback, func(w *fakeWriter) { w.verifyBad = [][]uint64{{0}, {0}, {0}} })
	run := e.start(e.config(w))

	s, _ := e.begin(1)
	for loop := 1; loop <= maxVerifyLoops; loop++ {
		s.frame(1, 0)
		s.send(&wire.Envelope{Type: msgSent, Count: 1})
		s.until(msgReceived)
		if loop < maxVerifyLoops {
			s.until(msgVerified)
		}
	}
	s.until(msgError)
	e.wantFatal(run)
}

func TestAttestRefusalIsFatal(t *testing.T) {
	e := newEnv(t, 4, 4)
	w1, w2 := e.newWriter(loopback), e.newWriter(loopback)
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	s.frame(1, 0)
	s.send(&wire.Envelope{Type: msgSent, Count: 1})
	s.until(msgReceived)
	s.until(msgVerified)
	s.until(msgAttestRequest)
	s.send(&wire.Envelope{Type: msgAttest, Error: "the source changed"})
	e.wantFatal(run)
	for i, w := range []*fakeWriter{w1, w2} {
		if _, events, _ := w.got(); !slices.Equal(events, []string{msgBegin, msgVerify}) {
			t.Errorf("writer %d got the requests %v, want no commit", i, events)
		}
	}
}

func TestDoneOnlyAfterEveryCommit(t *testing.T) {
	e := newEnv(t, 4, 4)
	hold := make(chan struct{})
	w1, w2 := e.newWriter(loopback), e.newWriter(loopback, func(w *fakeWriter) { w.holdCommit = hold })
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	s.frame(1, 0)
	s.send(&wire.Envelope{Type: msgSent, Count: 1})
	s.until(msgReceived)
	s.until(msgVerified)
	s.until(msgAttestRequest)
	s.send(&wire.Envelope{Type: msgAttest, OK: true})
	// The first writer commits, the second holds its answer back.
	s.none()
	if _, events, _ := w1.got(); !slices.Equal(events, []string{msgBegin, msgVerify, msgCommit}) {
		t.Fatalf("first writer got the requests %v", events)
	}
	close(hold)
	s.until(msgDone)
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}
}

func TestCompareErrorIsSentAndFatal(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback)
	cfg := e.config(w)
	cfg.Compare = func(map[string]string) error { return errors.New("other major version") }
	run := e.start(cfg)

	s := e.connect(testSession, 1)
	s.until(msgHello)
	if _, msg := s.until(msgError); msg.Error != "other major version" {
		t.Fatalf("error message %+v", msg)
	}
	e.wantFatal(run)
	if _, _, opens := w.got(); len(opens) != 0 {
		t.Errorf("the head opened the writer channels %v", opens)
	}
}

func TestSessionMismatchIsFatal(t *testing.T) {
	e := newEnv(t, 4, 4)
	run := e.start(e.config(e.newWriter(loopback)))
	s := e.connect("move-02", 1)
	s.until(msgError)
	e.wantFatal(run)
}

func TestSenderErrorIsFatal(t *testing.T) {
	e := newEnv(t, 4, 4)
	run := e.start(e.config(e.newWriter(loopback)))
	s, _ := e.begin(1)
	s.frame(1, 0)
	s.send(&wire.Envelope{Type: msgError, Error: "a file vanished"})
	e.wantFatal(run)
}

func TestWriterErrorIsSentAndFatal(t *testing.T) {
	e := newEnv(t, 4, 4)
	w1 := e.newWriter(loopback)
	w2 := e.newWriter(loopback, func(w *fakeWriter) { w.beginErr = "the target holds another copy" })
	run := e.start(e.config(w1, w2))

	s := e.connect(testSession, 1)
	s.until(msgHello)
	s.send(&wire.Envelope{Type: msgManifest, Manifest: e.m})
	s.until(msgError)
	e.wantFatal(run)
}

func TestCommitted(t *testing.T) {
	t.Run("every writer", func(t *testing.T) {
		e := newEnv(t, 4, 8)
		committed := func(w *fakeWriter) { w.committed = true }
		w1, w2 := e.newWriter(loopback, acked(0, 1), committed), e.newWriter(loopback, acked(0, 1), committed)
		run := e.start(e.config(w1, w2))

		s, ready := e.begin(1)
		if !ready.Committed {
			t.Fatalf("ready: %+v, want committed", ready)
		}
		s.until(msgDone)
		if err := e.result(run); err != nil {
			t.Fatal(err)
		}
		if _, events, _ := w1.got(); !slices.Equal(events, []string{msgBegin}) {
			t.Errorf("writer got the requests %v", events)
		}
	})
	t.Run("one writer", func(t *testing.T) {
		e := newEnv(t, 4, 8)
		w1 := e.newWriter(loopback, acked(0, 1), func(w *fakeWriter) { w.committed = true })
		w2 := e.newWriter(loopback, acked(0))
		run := e.start(e.config(w1, w2))

		s, ready := e.begin(1)
		if ready.Committed || !slices.Equal(ready.Chunks, []uint64{0}) {
			t.Fatalf("ready: %+v, want chunk 0 and not committed", ready)
		}
		s.frame(1, 1)
		s.send(&wire.Envelope{Type: msgSent, Count: 1})
		if _, received := s.until(msgReceived); !received.OK {
			t.Fatalf("received %+v", received)
		}
		s.finish()
		if err := e.result(run); err != nil {
			t.Fatal(err)
		}
		// The committed writer may already run its database, so nothing more may reach it.
		if frames, events, opens := w1.got(); len(frames) != 0 || !slices.Equal(events, []string{msgBegin}) || !slices.Equal(opens, []int{0}) {
			t.Errorf("committed writer got the frames %v, the requests %v and the channels %v", frames, events, opens)
		}
		if frames, events, _ := w2.got(); len(frames) != 1 || !slices.Equal(events, []string{msgBegin, msgVerify, msgCommit}) {
			t.Errorf("open writer got the frames %v and the requests %v", frames, events)
		}
	})
}

func TestUnreachableWriter(t *testing.T) {
	reserve := func(t *testing.T) string {
		ln, err := net.Listen("tcp", loopback)
		if err != nil {
			t.Fatal(err)
		}
		if err := ln.Close(); err != nil {
			t.Fatal(err)
		}
		return ln.Addr().String()
	}
	// failedAttempt plays the sender of an attempt that ends when the head dials the writer.
	failedAttempt := func(e *env) {
		s := e.connect(testSession, 1)
		s.until(msgHello)
		s.send(&wire.Envelope{Type: msgManifest, Manifest: e.m})
		select {
		case msg, ok := <-s.msgs:
			if ok {
				t.Fatalf("head sent %+v, want it to close the attempt", msg)
			}
		case <-time.After(testTimeout):
			t.Fatal("the head did not close the attempt")
		}
	}

	t.Run("one attempt", func(t *testing.T) {
		e := newEnv(t, 4, 4)
		cfg := e.config()
		cfg.Writers = []string{reserve(t)}
		run := e.start(cfg)
		failedAttempt(e)
		err := e.result(run)
		if _, fatal := errors.AsType[*wire.Fatal](err); err == nil || fatal {
			t.Fatalf("Run returned %v, want an error that a retry may fix", err)
		}
	})
	t.Run("retried", func(t *testing.T) {
		e := newEnv(t, 4, 4)
		addr := reserve(t)
		cfg := e.config()
		cfg.Writers = []string{addr}
		cfg.RetryFor = time.Minute
		run := e.start(cfg)
		failedAttempt(e)

		w := e.newWriter(addr)
		s, _ := e.begin(1)
		s.frame(1, 0)
		s.send(&wire.Envelope{Type: msgSent, Count: 1})
		s.until(msgReceived)
		s.finish()
		if err := e.result(run); err != nil {
			t.Fatal(err)
		}
		if frames, _, _ := w.got(); len(frames) != 1 {
			t.Errorf("writer got the frames %v", frames)
		}
		if last, _ := e.lastProgress(); last.Attempt != 2 || last.Step != msgDone {
			t.Errorf("last progress %+v, want done in attempt 2", last)
		}
	})
}

func TestSlowWriterSlowsTheStream(t *testing.T) {
	const chunks, chunkSize = 64, 1 << 20
	e := newEnv(t, chunkSize, chunks*chunkSize)
	hold := make(chan struct{})
	w1, w2 := e.newWriter(loopback), e.newWriter(loopback, func(w *fakeWriter) { w.holdRead = hold })
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	payload := s.payload(0)
	sum := sha256.Sum256(payload)
	var written atomic.Int64
	writeErr := make(chan error, 1)
	go func() {
		for id := range uint64(chunks) {
			if err := wire.WriteChunk(s.data[0], id, payload, sum); err != nil {
				writeErr <- err
				return
			}
			written.Add(1)
		}
		writeErr <- nil
	}()
	// The second writer reads nothing, so the buffers fill and the sender must stall.
	stalled := int64(-1)
	for n := written.Load(); n != stalled; n = written.Load() {
		stalled = n
		time.Sleep(quiet)
	}
	frames, _, _ := w1.got()
	t.Logf("stalled after %d of %d frames, the fast writer has %d", stalled, chunks, len(frames))
	if stalled == chunks || len(frames) == chunks {
		t.Fatalf("the sender wrote %d and the fast writer got %d of %d frames while a writer did not read", stalled, len(frames), chunks)
	}
	close(hold)
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	s.send(&wire.Envelope{Type: msgSent, Count: chunks})
	acked, received := s.until(msgReceived)
	slices.Sort(acked)
	if !received.OK || len(acked) != chunks || len(slices.Compact(acked)) != chunks {
		t.Fatalf("received %+v after %d acks", received, len(acked))
	}
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}
	for i, w := range []*fakeWriter{w1, w2} {
		frames, _, _ := w.got()
		if len(frames) != chunks {
			t.Fatalf("writer %d got %d frames, want %d", i, len(frames), chunks)
		}
		for id, f := range frames {
			if f != (gotFrame{ID: uint64(id), Channel: 1, SumOK: true}) {
				t.Fatalf("writer %d: frame %d is %+v", i, id, f)
			}
		}
	}
}

// While the sender reads its files or the writers verify, nothing of the copy
// moves. Every connection of the head must still carry a byte within every interval.
func TestHeartbeatsOnEveryConnection(t *testing.T) {
	e := newEnv(t, 4, 8)
	w1, w2 := e.newWriter(loopback), e.newWriter(loopback)
	cfg := e.config(w1, w2)
	cfg.Heartbeat = 20 * time.Millisecond
	run := e.start(cfg)

	s, _ := e.begin(2)
	counters := map[string]*[3]atomic.Int64{"the sender": &s.beats, "writer 1": &w1.beats, "writer 2": &w2.beats}
	for deadline := time.Now().Add(testTimeout); ; time.Sleep(5 * time.Millisecond) {
		least, where := int64(3), ""
		for name, beats := range counters {
			for k := range beats {
				if n := beats[k].Load(); n < least {
					least, where = n, fmt.Sprintf("%s, channel %d", name, k)
				}
			}
		}
		if where == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d heartbeats of the head to %s, want 3", least, where)
		}
	}
	// A heartbeat went between the frames of no chunk: every writer gets every frame whole.
	s.frame(1, 0)
	s.frame(2, 1)
	s.send(&wire.Envelope{Type: msgSent, Count: 2})
	if _, received := s.until(msgReceived); !received.OK {
		t.Fatalf("received %+v", received)
	}
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}
	for i, w := range []*fakeWriter{w1, w2} {
		if frames, _, _ := w.got(); !slices.Equal(sortFrames(frames), []gotFrame{{0, 1, true}, {1, 2, true}}) {
			t.Errorf("writer %d got the frames %+v", i, frames)
		}
	}
}

// wantSilent fails unless Run ended because a peer sent nothing for the limit
// of a 100 ms heartbeat, with an error that a new attempt may follow.
func (e *env) wantSilent(run *running, start time.Time, who string) {
	e.t.Helper()
	err := e.result(run)
	if _, fatal := errors.AsType[*wire.Fatal](err); !errors.Is(err, wire.ErrSilent) || fatal {
		e.t.Fatalf("Run returned %v, want the silence of %s as an error that a new attempt may follow", err, who)
	}
	if took, limit := time.Since(start), wire.Silence(100*time.Millisecond); took < limit || took > 5*limit {
		e.t.Errorf("Run returned after %s, want it after the %s that %s may be silent", took, limit, who)
	}
}

// A sender that sends nothing is gone, also when no connection broke.
func TestSilentSenderEndsTheAttempt(t *testing.T) {
	e := newEnv(t, 4, 4)
	run := e.start(e.config(e.newWriter(loopback)))
	start := time.Now()
	s := e.connectWith(&wire.Envelope{Type: msgHello, Session: testSession, Channels: 1, Heartbeat: 100})
	s.until(msgHello)
	e.wantSilent(run, start, "the sender")
}

// A writer that sends nothing after its ready is gone, also when no connection broke.
func TestSilentWriterEndsTheAttempt(t *testing.T) {
	e := newEnv(t, 4, 4)
	w := e.newWriter(loopback, func(w *fakeWriter) { w.mute = true })
	cfg := e.config(w)
	cfg.Heartbeat = 100 * time.Millisecond
	run := e.start(cfg)
	start := time.Now()
	e.begin(1)
	e.wantSilent(run, start, "the writer")
	if err := run.err.Error(); !strings.Contains(err, w.ln.Addr().String()) {
		t.Errorf("the error %q does not name the writer", err)
	}
}

// A peer of a version without heartbeats would let the connections go idle.
// The head must name the cause to the sender and must not try again.
func TestPeerWithoutHeartbeats(t *testing.T) {
	t.Run("sender", func(t *testing.T) {
		e := newEnv(t, 4, 4)
		cfg := e.config(e.newWriter(loopback))
		cfg.RetryFor = time.Minute
		run := e.start(cfg)
		s := e.connectWith(&wire.Envelope{Type: msgHello, Session: testSession, Channels: 1})
		if _, msg := s.until(msgError); !strings.Contains(msg.Error, "the sender names no heartbeat interval") {
			t.Errorf("the sender was told %q", msg.Error)
		}
		e.wantFatal(run)
	})
	t.Run("writer", func(t *testing.T) {
		e := newEnv(t, 4, 4)
		w := e.newWriter(loopback, func(w *fakeWriter) { w.noBeat = true })
		cfg := e.config(w)
		cfg.RetryFor = time.Minute
		run := e.start(cfg)
		s := e.connect(testSession, 1)
		s.until(msgHello)
		s.send(&wire.Envelope{Type: msgManifest, Manifest: e.m})
		if _, msg := s.until(msgError); !strings.Contains(msg.Error, "writer "+w.ln.Addr().String()+" names no heartbeat interval") {
			t.Errorf("the sender was told %q", msg.Error)
		}
		e.wantFatal(run)
	})
}

// During the verification the reports count what the slowest writer has
// verified, so the progress of a long verification moves.
func TestVerifyReportsTheSlowestWriter(t *testing.T) {
	// Chunks of 4 bytes: 5 chunks in 18 bytes.
	e := newEnv(t, 4, 10, 8)
	hold := make(chan struct{})
	w1 := e.newWriter(loopback, func(w *fakeWriter) { w.holdVerify, w.checked = hold, [][2]uint64{{2, 8}, {5, 18}} })
	w2 := e.newWriter(loopback, func(w *fakeWriter) { w.holdVerify, w.checked = hold, [][2]uint64{{1, 4}, {3, 12}} })
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	for id := range uint64(5) {
		s.frame(1, id)
	}
	s.send(&wire.Envelope{Type: msgSent, Count: 5})
	s.until(msgReceived)
	var last wire.Progress
	for first := true; last.ChunksDone != 3; {
		select {
		case p := <-e.progress:
			if p.Step != msgVerify {
				continue
			}
			if first && p.ChunksDone != 0 || p.ChunksDone < last.ChunksDone || p.BytesDone < last.BytesDone || p.ChunksTotal != 5 {
				t.Errorf("verify report %+v after %+v", p, last)
			}
			first, last = false, p
		case <-time.After(testTimeout):
			t.Fatalf("the last verify report is %+v, want one with the 3 chunks that both writers have verified", last)
		}
	}
	if last.BytesDone != 12 {
		t.Errorf("verify report %+v, want the 12 bytes of the slowest writer", last)
	}
	// Both writers still verify, so the sender has no answer yet.
	s.none()
	close(hold)
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}
	// After the verification the reports count the acknowledged chunks again.
	if done, _ := e.lastProgress(); done.Step != msgDone || done.ChunksDone != 5 || done.BytesDone != 18 {
		t.Errorf("last report %+v", done)
	}
}

// A second verification in one attempt counts from zero, in the head and for
// every writer: nothing that the first verification counted may show in it.
func TestEveryVerificationCountsFromZero(t *testing.T) {
	// Chunks of 4 bytes: 3 chunks in 12 bytes.
	e := newEnv(t, 4, 12)
	checked := func(w *fakeWriter) { w.checked = [][2]uint64{{3, 12}} }
	w1 := e.newWriter(loopback, checked, func(w *fakeWriter) { w.verifyBad = [][]uint64{{1}} })
	w2 := e.newWriter(loopback, checked)
	run := e.start(e.config(w1, w2))

	s, _ := e.begin(1)
	for id := range uint64(3) {
		s.frame(1, id)
	}
	s.send(&wire.Envelope{Type: msgSent, Count: 3})
	s.until(msgReceived)
	if _, verified := s.until(msgVerified); !slices.Equal(verified.Chunks, []uint64{1}) {
		t.Fatalf("verified %+v, want the bad chunk 1", verified)
	}
	s.frame(1, 1)
	s.send(&wire.Envelope{Type: msgSent, Count: 1})
	s.until(msgReceived)
	s.finish()
	if err := e.result(run); err != nil {
		t.Fatal(err)
	}

	// The verify reports of each verification, as chunks and bytes. The copy report of chunk 1 is between them.
	var first, second [][2]uint64
	which := &first
	for last := ""; len(e.progress) > 0; {
		p := <-e.progress
		switch {
		case p.Step == msgVerify:
			*which = append(*which, [2]uint64{p.ChunksDone, p.BytesDone})
		case last == msgVerify:
			which = &second
		}
		last = p.Step
	}
	if !slices.Equal(first, [][2]uint64{{0, 0}, {3, 12}}) {
		t.Errorf("the first verification reported %v, want zero and then the 3 chunks of both writers", first)
	}
	// The writers report nothing in the second verification, so only its first report comes.
	if !slices.Equal(second, [][2]uint64{{0, 0}}) {
		t.Errorf("the second verification reported %v, want one report of zero", second)
	}
}

// The report of a writer heartbeat can come when its verification has ended.
// It would show a count of zero in a later step, so the head drops it.
func TestVerifyReportAfterTheVerificationIsDropped(t *testing.T) {
	var got []string
	h := &head{cfg: Config{Progress: func(p wire.Progress) { got = append(got, p.Step) }}}
	h.setVerifying(true)
	h.report(msgVerify)
	h.setVerifying(false)
	h.report(msgVerify)
	h.report(msgAttest)
	if want := []string{msgVerify, msgAttest}; !slices.Equal(got, want) {
		t.Errorf("got the reports %v, want %v", got, want)
	}
}
