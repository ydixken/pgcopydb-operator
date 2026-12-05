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
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/cli"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/receive"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/relay"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/send"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/write"
)

const (
	chunkSize    = 32 << 10
	dataChannels = 2
	loopback     = "127.0.0.1:0"
	retryFor     = 2 * time.Minute
	waitFor      = time.Minute

	// The gate of a resume test holds the sender after this many bytes, and the
	// test goes on once the head has acknowledged minAcked chunks of them.
	gateLimit = 16 * chunkSize
	minAcked  = 8

	modeListen = "listen"
	modeDial   = "dial"
	stepSend   = "send"
	stepVerify = "verify"

	recordDir = ".pgcopydb-proxy"
	heldFile  = "global/pg_control"
	bigFile   = "base/16384/big"
)

// keys is the material of one session, loaded for every role.
type keys struct {
	id                       string
	dir                      string
	relayKey                 []byte
	sender, receiver, writer *session.Peer
}

func newKeys(t *testing.T, id string) *keys {
	t.Helper()
	k := &keys{id: id, dir: t.TempDir()}
	if err := session.Generate(id, k.dir); err != nil {
		t.Fatal(err)
	}
	var err error
	if k.relayKey, err = session.LoadRelayKey(filepath.Join(k.dir, "relay")); err != nil {
		t.Fatal(err)
	}
	for role, peer := range map[string]**session.Peer{"sender": &k.sender, "receiver": &k.receiver, "writer": &k.writer} {
		if *peer, err = session.Load(k.dir, role); err != nil {
			t.Fatal(err)
		}
	}
	return k
}

// newSource writes two roots of about 3 MiB: nested directories, an empty
// directory, empty files, a read-only file and sizes around the chunk borders.
func newSource(t *testing.T) []manifest.RootDir {
	t.Helper()
	roots := []manifest.RootDir{{Name: "data", Dir: t.TempDir()}, {Name: "wal", Dir: t.TempDir()}}
	random := rand.NewChaCha8([32]byte{1})
	dir := func(root int, name string, mode fs.FileMode) {
		p := filepath.Join(roots[root].Dir, filepath.FromSlash(name))
		if err := errors.Join(os.MkdirAll(p, 0o700), os.Chmod(p, mode)); err != nil {
			t.Fatal(err)
		}
	}
	file := func(root int, name string, size int, mode fs.FileMode) {
		data := make([]byte, size)
		_, _ = random.Read(data) // it never fails
		p := filepath.Join(roots[root].Dir, filepath.FromSlash(name))
		// The umask must not decide the mode, so it is set again.
		if err := errors.Join(os.WriteFile(p, data, 0o600), os.Chmod(p, mode)); err != nil {
			t.Fatal(err)
		}
	}
	dir(0, "global", 0o700)
	dir(0, "base/1", 0o700)
	dir(0, "base/16384", 0o750)
	dir(0, "base/empty", 0o755)
	file(0, "PG_VERSION", 3, 0o600)
	file(0, heldFile, 8192, 0o600)
	file(0, "base/1/1259", 5*chunkSize+123, 0o600)
	file(0, "base/1/exact", 2*chunkSize, 0o640)
	file(0, "base/1/none", 0, 0o600)
	file(0, bigFile, 1<<20+17, 0o600)
	file(0, "base/16384/short", chunkSize-1, 0o644)
	file(0, "base/16384/readonly", chunkSize+1, 0o400)
	dir(1, "archive_status", 0o700)
	file(1, "000000010000000000000001", 1<<20, 0o600)
	file(1, "000000010000000000000002", 512<<10+1, 0o600)
	file(1, "archive_status/000000010000000000000001.done", 0, 0o600)
	return roots
}

// snapshot maps every path under the roots to its mode and content. The
// record of a writer is left out, it is not part of the copy.
func snapshot(t *testing.T, roots []manifest.RootDir) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, r := range roots {
		err := filepath.WalkDir(r.Dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == r.Dir {
				return err
			}
			rel, err := filepath.Rel(r.Dir, p)
			if err != nil {
				return err
			}
			if rel == recordDir {
				return fs.SkipDir
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			value := info.Mode().String()
			if !d.IsDir() {
				data, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				sum := sha256.Sum256(data)
				value += " " + hex.EncodeToString(sum[:])
			}
			out[r.Name+":"+filepath.ToSlash(rel)] = value
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// task is a role that runs until it ends or the test stops it.
type task struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func start(t *testing.T, run func(context.Context) error) *task {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	k := &task{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(k.done)
		k.err = run(ctx)
	}()
	t.Cleanup(func() { _ = k.stop() })
	return k
}

func (k *task) stop() error {
	k.cancel()
	<-k.done
	return k.err
}

func (k *task) wait(t *testing.T, name string) error {
	t.Helper()
	select {
	case <-k.done:
	case <-time.After(waitFor):
		t.Fatalf("the %s is still running after %s", name, waitFor)
	}
	return k.err
}

// events collects the progress reports of one role.
type events struct {
	mu   sync.Mutex
	all  []wire.Progress
	more chan struct{}
}

func newEvents() *events { return &events{more: make(chan struct{})} }

func (e *events) add(p wire.Progress) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.all = append(e.all, p)
	close(e.more)
	e.more = make(chan struct{})
}

func (e *events) list() []wire.Progress {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.all)
}

// await blocks until a report matches.
func (e *events) await(t *testing.T, what string, match func(wire.Progress) bool) {
	t.Helper()
	timeout := time.After(waitFor)
	for {
		e.mu.Lock()
		found, more := slices.ContainsFunc(e.all, match), e.more
		e.mu.Unlock()
		if found {
			return
		}
		select {
		case <-more:
		case <-timeout:
			t.Fatalf("no progress report: %s", what)
		}
	}
}

// lastRound returns the last attempt of a sender and how many chunks it had to
// send. The first "send" report of an attempt counts what the writers hold, and
// the sender sends exactly the rest.
func lastRound(reports []wire.Progress) (attempt int, chunks uint64) {
	for _, p := range reports {
		if p.Step == stepSend && p.Attempt != attempt {
			attempt, chunks = p.Attempt, p.ChunksTotal-p.ChunksDone
		}
	}
	return attempt, chunks
}

// gate wraps the link of a sender. It counts the bytes the sender puts on its
// data channels, and it can hold them at a limit, so a test stops a component
// at a known point in the middle of a copy.
type gate struct {
	link.Link
	limit   int64 // 0: count only
	sent    atomic.Int64
	once    sync.Once
	reached chan struct{} // closed when the limit holds the first write
	open    chan struct{} // closed by release
}

func newGate(l link.Link, limit int64) *gate {
	return &gate{Link: l, limit: limit, reached: make(chan struct{}), open: make(chan struct{})}
}

func (g *gate) release() { close(g.open) }

func (g *gate) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	conn, err := g.Link.Open(ctx, channel)
	if err != nil || channel == 0 {
		return conn, err
	}
	return &gatedConn{Conn: conn, gate: g, closed: make(chan struct{})}, nil
}

type gatedConn struct {
	net.Conn
	gate   *gate
	once   sync.Once
	closed chan struct{}
}

func (c *gatedConn) Write(p []byte) (int, error) {
	g := c.gate
	// A small write passes: the close alert of TLS must not wait at the gate, or Close would hang.
	if g.limit > 0 && g.sent.Load() >= g.limit && len(p) > 256 {
		g.once.Do(func() { close(g.reached) })
		select {
		case <-g.open:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	g.sent.Add(int64(len(p)))
	return c.Conn.Write(p)
}

func (c *gatedConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// topology says which peers listen, so that the relay dials them.
type topology struct{ senderListens, receiverListens bool }

// rig is one session with its source, its writers and its relay.
type rig struct {
	t    *testing.T
	keys *keys
	src  []manifest.RootDir
	opts manifest.Options

	relayCfg relay.Config
	relay    *relay.Relay
	relayRun *task

	writerRoots [][]manifest.RootDir
	writerAddrs []string
	writerRuns  []*task

	senderLink, headLink link.Link
	headEvents           *events
	headHook             func(wire.Progress) // runs inside the head, before it goes on
}

// newRig makes the keys and the source and starts the writers. The relay and
// the links come with connect, or from the test itself.
func newRig(t *testing.T, id string, writers int) *rig {
	t.Helper()
	r := &rig{
		t: t, keys: newKeys(t, id), src: newSource(t),
		opts:       manifest.Options{ChunkSize: chunkSize},
		relayCfg:   relay.Config{Listen: loopback, JournalDir: t.TempDir()},
		headEvents: newEvents(),
	}
	for i := range writers {
		roots := make([]manifest.RootDir, 0, len(r.src))
		for _, root := range r.src {
			roots = append(roots, manifest.RootDir{Name: root.Name, Dir: t.TempDir()})
		}
		r.writerRoots = append(r.writerRoots, roots)
		r.writerAddrs = append(r.writerAddrs, loopback)
		r.writerRuns = append(r.writerRuns, nil)
		r.startWriter(i)
	}
	return r
}

// startWriter binds the address of the writer before it, so a head finds it again.
func (r *rig) startWriter(i int) {
	r.t.Helper()
	w, err := write.New(write.Config{Listen: r.writerAddrs[i], Keys: r.keys.writer, Session: r.keys.id, Roots: r.writerRoots[i]})
	if err != nil {
		r.t.Fatal(err)
	}
	r.writerAddrs[i] = w.Addr().String()
	r.writerRuns[i] = start(r.t, w.Run)
}

// startRelay binds the address of the relay before it, so the peers find it again.
func (r *rig) startRelay() {
	r.t.Helper()
	var err error
	if r.relay, err = relay.New(r.relayCfg); err != nil {
		r.t.Fatal(err)
	}
	r.relayCfg.Listen = r.relay.Addr().String()
	r.relayRun = start(r.t, r.relay.Run)
}

func (r *rig) newLink(mode, address string, role wire.Role, key []byte) link.Link {
	r.t.Helper()
	l, err := link.New(link.Config{Mode: mode, Address: address, Session: r.keys.id, Role: role, Key: key})
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = l.Close() })
	return l
}

// connect starts the relay with the session of the rig and makes both links.
func (r *rig) connect(topo topology, more ...relay.Session) {
	r.t.Helper()
	s := relay.Session{
		ID: r.keys.id, Key: r.keys.relayKey, Channels: dataChannels,
		Sender: relay.Leg{Mode: modeListen}, Receiver: relay.Leg{Mode: modeListen},
	}
	if topo.senderListens {
		r.senderLink = r.newLink(modeListen, loopback, wire.RoleSender, r.keys.relayKey)
		s.Sender = relay.Leg{Mode: modeDial, Address: r.senderLink.Addr().String()}
	}
	if topo.receiverListens {
		r.headLink = r.newLink(modeListen, loopback, wire.RoleReceiver, r.keys.relayKey)
		s.Receiver = relay.Leg{Mode: modeDial, Address: r.headLink.Addr().String()}
	}
	r.relayCfg.Sessions = append([]relay.Session{s}, more...)
	r.startRelay()
	r.dialLinks(topo)
}

// dialLinks makes the links of the peers that dial the relay.
func (r *rig) dialLinks(topo topology) {
	r.t.Helper()
	if !topo.senderListens {
		r.senderLink = r.newLink(modeDial, r.relayCfg.Listen, wire.RoleSender, r.keys.relayKey)
	}
	if !topo.receiverListens {
		r.headLink = r.newLink(modeDial, r.relayCfg.Listen, wire.RoleReceiver, r.keys.relayKey)
	}
}

func (r *rig) startHead() *task {
	r.t.Helper()
	// A copy, because a writer that starts again writes its address while the head reads the list.
	writers := slices.Clone(r.writerAddrs)
	return start(r.t, func(ctx context.Context) error {
		return receive.Run(ctx, receive.Config{
			Link: r.headLink, Keys: r.keys.receiver, Session: r.keys.id, Writers: writers,
			Facts:    map[string]string{"side": "target"},
			RetryFor: retryFor,
			Progress: func(p wire.Progress) {
				if r.headHook != nil {
					r.headHook(p)
				}
				r.headEvents.add(p)
			},
		})
	})
}

func (r *rig) startSender(l link.Link, progress func(wire.Progress)) *task {
	r.t.Helper()
	return start(r.t, func(ctx context.Context) error {
		return send.Run(ctx, send.Config{
			Link: l, Keys: r.keys.sender, Session: r.keys.id, Channels: dataChannels,
			Roots: r.src, Manifest: r.opts,
			Facts:    map[string]string{"side": "source"},
			Progress: progress, RetryFor: retryFor,
		})
	})
}

// finish waits for the end of the copy, stops the servers and compares every
// writer with the source.
func (r *rig) finish(sender, head *task) {
	r.t.Helper()
	if err := sender.wait(r.t, "sender"); err != nil {
		r.t.Fatalf("sender: %v", err)
	}
	if err := head.wait(r.t, "head"); err != nil {
		r.t.Fatalf("head: %v", err)
	}
	// A stopped writer has no write in flight, so the trees are final.
	for i, w := range r.writerRuns {
		if err := w.stop(); err != nil {
			r.t.Errorf("writer %d: %v", i, err)
		}
	}
	if r.relayRun != nil {
		if err := r.relayRun.stop(); err != nil {
			r.t.Errorf("relay: %v", err)
		}
	}
	want := snapshot(r.t, r.src)
	for i, roots := range r.writerRoots {
		equalTrees(r.t, fmt.Sprintf("writer %d", i), want, snapshot(r.t, roots))
	}
}

func equalTrees(t *testing.T, name string, want, got map[string]string) {
	t.Helper()
	if maps.Equal(want, got) {
		return
	}
	for _, p := range slices.Sorted(maps.Keys(want)) {
		if got[p] != want[p] {
			t.Errorf("%s: %s is %q, want %q", name, p, got[p], want[p])
		}
	}
	for _, p := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[p]; !ok {
			t.Errorf("%s: %s is not in the source", name, p)
		}
	}
}

// empty fails unless the roots of a writer hold nothing at all.
func (r *rig) empty(writer int) {
	r.t.Helper()
	for _, root := range r.writerRoots[writer] {
		entries, err := os.ReadDir(root.Dir)
		if err != nil {
			r.t.Fatal(err)
		}
		if len(entries) > 0 {
			r.t.Errorf("writer %d: root %s holds %d entries, want none", writer, root.Name, len(entries))
		}
	}
}

func TestCopy(t *testing.T) {
	t.Parallel()
	for name, topo := range map[string]topology{
		"the relay listens for both peers": {},
		"the relay dials both peers":       {senderListens: true, receiverListens: true},
		"the relay dials the sender only":  {senderListens: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, "copy", 3)
			r.connect(topo)
			sender := r.startSender(r.senderLink, nil)
			r.finish(sender, r.startHead())
		})
	}
}

// interrupted is a copy that the test has stopped in the middle.
type interrupted struct {
	*rig
	sender, head *task
	gate         *gate
	senderEvents *events
	before       int64 // bytes on the data channels of gate that belong to the time before the stop
}

// interrupt runs a copy until the sender stands at the gate and the head has
// acknowledged some chunks, and then lets stop do its work on the still copy.
func interrupt(t *testing.T, id string, topo topology, stop func(c *interrupted)) *interrupted {
	t.Helper()
	r := newRig(t, id, 3)
	r.connect(topo)
	first := newGate(r.senderLink, gateLimit)
	c := &interrupted{rig: r, gate: first, senderEvents: newEvents()}
	c.head = r.startHead()
	c.sender = r.startSender(first, c.senderEvents.add)
	select {
	case <-first.reached:
	case <-time.After(waitFor):
		t.Fatal("the sender never reached the gate")
	}
	r.headEvents.await(t, "chunks acknowledged by every writer", func(p wire.Progress) bool {
		return p.Step == "copy" && p.ChunksDone >= minAcked
	})
	stop(c)
	// A sender that the stop has started counts from zero at its own gate. The
	// sender that went on has to end its broken attempt first: a write of that
	// attempt would still fill a socket buffer and count as sent.
	if c.gate == first {
		c.senderEvents.await(t, "a second attempt of the sender", func(p wire.Progress) bool { return p.Attempt > 1 })
		c.before = first.sent.Load()
	}
	first.release()
	return c
}

func TestResume(t *testing.T) {
	t.Parallel()
	// The measure: what the sender puts on the wire for a copy that nothing stops.
	full := newRig(t, "full", 1)
	full.connect(topology{})
	fullGate, fullEvents := newGate(full.senderLink, 0), newEvents()
	full.finish(full.startSender(fullGate, fullEvents.add), full.startHead())
	fullBytes := fullGate.sent.Load()
	_, fullChunks := lastRound(fullEvents.list())
	if fullChunks == 0 || fullBytes < int64(fullChunks)*chunkSize/2 {
		t.Fatalf("a full copy sent %d chunks in %d bytes", fullChunks, fullBytes)
	}

	newHead := func(c *interrupted) {
		_ = c.head.stop()
		c.head = c.startHead()
	}
	for name, tc := range map[string]struct {
		topo topology
		stop func(c *interrupted)
	}{
		"a new head": {stop: newHead},
		// A listening link parks the connections of the relay, also those of an attempt that is gone.
		"a new head while the relay dials both peers": {topo: topology{senderListens: true, receiverListens: true}, stop: newHead},
		"a writer starts again": {stop: func(c *interrupted) {
			_ = c.writerRuns[1].stop()
			c.startWriter(1)
		}},
		"the relay starts again": {stop: func(c *interrupted) {
			_ = c.relayRun.stop()
			c.startRelay()
		}},
		"the sender starts again": {stop: func(c *interrupted) {
			_ = c.sender.stop()
			c.gate, c.senderEvents = newGate(c.senderLink, 0), newEvents()
			c.sender = c.startSender(c.gate, c.senderEvents.add)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := interrupt(t, "resume", tc.topo, tc.stop)
			c.finish(c.sender, c.head)
			if sent := c.gate.sent.Load() - c.before; sent >= fullBytes {
				t.Errorf("the sender sent %d bytes after the stop, a full copy takes %d", sent, fullBytes)
			}
			attempt, chunks := lastRound(c.senderEvents.list())
			t.Logf("after the stop: %d bytes, and attempt %d sent %d chunks. A full copy: %d bytes in %d chunks",
				c.gate.sent.Load()-c.before, attempt, chunks, fullBytes, fullChunks)
			if chunks == 0 || chunks > fullChunks-minAcked {
				t.Errorf("attempt %d of the sender sent %d chunks, want 1 to %d", attempt, chunks, fullChunks-minAcked)
			}
		})
	}
}

// A writer that lost its volumes has no record, so the ready set is empty and
// every chunk goes to every writer again.
func TestWriterEmptied(t *testing.T) {
	t.Parallel()
	c := interrupt(t, "emptied", topology{}, func(c *interrupted) {
		_ = c.writerRuns[2].stop()
		for _, root := range c.writerRoots[2] {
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
		c.startWriter(2)
	})
	c.finish(c.sender, c.head)
	reports := c.senderEvents.list()
	if attempt, chunks := lastRound(reports); attempt < 2 || chunks != reports[0].ChunksTotal {
		t.Errorf("attempt %d of the sender sent %d chunks, want all %d in a later attempt", attempt, chunks, reports[0].ChunksTotal)
	}
}

func TestChangedFileIsSentAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t, "verify", 3)
	r.connect(topology{})
	target := filepath.Join(r.writerRoots[1][0].Dir, filepath.FromSlash(bigFile))
	changed := false
	// The head reports "verify" after every chunk is acknowledged and before it asks the writers.
	r.headHook = func(p wire.Progress) {
		if p.Step != stepVerify || changed {
			return
		}
		changed = true
		f, err := os.OpenFile(target, os.O_WRONLY, 0)
		if err != nil {
			t.Error(err)
			return
		}
		_, err = f.WriteAt(bytes.Repeat([]byte{0xff}, 100), 3*chunkSize+5)
		if err := errors.Join(err, f.Close()); err != nil {
			t.Error(err)
		}
	}
	senderEvents := newEvents()
	sender := r.startSender(r.senderLink, senderEvents.add)
	r.finish(sender, r.startHead())

	verifies := 0
	for _, p := range r.headEvents.list() {
		if p.Step == stepVerify {
			verifies++
		}
	}
	if !changed || verifies != 2 {
		t.Errorf("the head verified %d times (file changed: %v), want 2", verifies, changed)
	}
	// The verification named one chunk, so the sender opened exactly that one again.
	reports := senderEvents.list()
	verified := slices.IndexFunc(reports, func(p wire.Progress) bool { return p.Step == stepVerify })
	if verified < 0 || !slices.ContainsFunc(reports[verified:], func(p wire.Progress) bool {
		return p.Step == stepSend && p.ChunksDone == p.ChunksTotal-1
	}) {
		t.Errorf("the sender did not send the changed chunk again: %+v", reports)
	}
}

func TestHeldFilesArriveAtCommit(t *testing.T) {
	t.Parallel()
	r := newRig(t, "held", 3)
	const walFile = "000000010000000000000002"
	r.opts.Held = []string{"data:" + heldFile, "wal:" + walFile}
	r.connect(topology{})
	checks := 0
	// Every report but the last comes before the head asks for the commit.
	r.headHook = func(p wire.Progress) {
		if p.Step == "done" {
			return
		}
		checks++
		for i, roots := range r.writerRoots {
			for root, name := range map[int]string{0: heldFile, 1: walFile} {
				if _, err := os.Lstat(filepath.Join(roots[root].Dir, filepath.FromSlash(name))); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("step %s: writer %d has %s in place before the commit (%v)", p.Step, i, name, err)
				}
				if _, err := os.Lstat(filepath.Join(roots[root].Dir, recordDir, "held", filepath.FromSlash(name))); err != nil {
					t.Errorf("step %s: writer %d: %v", p.Step, i, err)
				}
			}
		}
	}
	sender := r.startSender(r.senderLink, nil)
	r.finish(sender, r.startHead())
	if !slices.ContainsFunc(r.headEvents.list(), func(p wire.Progress) bool { return p.Step == "commit" }) || checks < 4 {
		t.Errorf("the held files were checked %d times and not right before the commit", checks)
	}
}

func TestForeignMaterial(t *testing.T) {
	t.Parallel()
	r := newRig(t, "mine", 2)
	other := newKeys(t, "other")
	r.connect(topology{}, relay.Session{
		ID: other.id, Key: other.relayKey, Channels: dataChannels,
		Sender: relay.Leg{Mode: modeListen}, Receiver: relay.Leg{Mode: modeListen},
	})

	// A head with the certificates of the other session passes the relay, and the sender refuses its TLS.
	foreign := start(t, func(ctx context.Context) error {
		return receive.Run(ctx, receive.Config{Link: r.headLink, Keys: other.receiver, Session: r.keys.id, Writers: r.writerAddrs})
	})
	once := send.Config{
		Link: r.senderLink, Keys: r.keys.sender, Session: r.keys.id, Channels: dataChannels, Roots: r.src, Manifest: r.opts,
	}
	err := send.Run(context.Background(), once)
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); !ok {
		t.Errorf("sender: %v, want a certificate verification error", err)
	}
	if err := foreign.wait(t, "head"); err == nil {
		t.Error("a head with the certificates of another session ran to its end")
	}

	// A sender with the relay key of the other session: the relay rejects its
	// preamble, so the head that waits for a sender is not paired with it.
	before := r.relay.Status(r.keys.id)
	head := r.startHead()
	once.Link = r.newLink(modeDial, r.relayCfg.Listen, wire.RoleSender, other.relayKey)
	if err := send.Run(context.Background(), once); err == nil {
		t.Error("a sender with the relay key of another session ran to its end")
	}
	if st := r.relay.Status(r.keys.id); st.Pairings != before.Pairings {
		t.Errorf("the relay paired the stranger: %d pairings, %d before it came", st.Pairings, before.Pairings)
	}
	if st := r.relay.Status(other.id); st != (relay.Status{}) {
		t.Errorf("session %s: %+v, want no pairing", other.id, st)
	}
	_ = head.stop()
	for i := range r.writerRoots {
		r.empty(i)
	}
}

func TestRuntimeRegistration(t *testing.T) {
	t.Parallel()
	r := newRig(t, "runtime", 2)
	r.startRelay()
	const token, secret = "admin-token", "runtime-keys"
	var loaded atomic.Int32
	admin := httptest.NewServer(r.relay.AdminHandler(token, func(_ context.Context, name string) ([]byte, error) {
		if name != secret {
			return nil, fmt.Errorf("no secret %s", name)
		}
		loaded.Add(1)
		return r.keys.relayKey, nil
	}))
	t.Cleanup(admin.Close)
	call := func(method, body string) (int, relay.Status) {
		t.Helper()
		req, err := http.NewRequest(method, admin.URL+"/v1/sessions/"+r.keys.id, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var st relay.Status
		// A 204 has no body, and an error body has other fields: the caller checks the code.
		_ = json.NewDecoder(resp.Body).Decode(&st)
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, st
	}

	if code, _ := call(http.MethodGet, ""); code != http.StatusNotFound {
		t.Fatalf("GET before the registration: %d, want 404", code)
	}
	body := fmt.Sprintf(`{"secretName": %q, "channels": %d, "sender": {"mode": "listen"}, "receiver": {"mode": "listen"}}`,
		secret, dataChannels)
	if code, _ := call(http.MethodPut, body); code != http.StatusOK || loaded.Load() != 1 {
		t.Fatalf("PUT: %d after %d key loads, want 200 after 1", code, loaded.Load())
	}
	r.dialLinks(topology{})
	sender, head := r.startSender(r.senderLink, nil), r.startHead()
	if err := errors.Join(sender.wait(t, "sender"), head.wait(t, "head")); err != nil {
		t.Fatal(err)
	}
	if code, st := call(http.MethodGet, ""); code != http.StatusOK || st.Pairings < dataChannels+1 {
		t.Errorf("GET after the copy: %d %+v, want 200 and a pairing per channel", code, st)
	}
	saved, err := os.ReadFile(filepath.Join(r.relayCfg.JournalDir, "sessions.json"))
	if err != nil || !bytes.Contains(saved, []byte(secret)) || bytes.Contains(saved, []byte(hex.EncodeToString(r.keys.relayKey))) {
		t.Errorf("sessions.json must name the secret and never hold the key: %s (%v)", saved, err)
	}
	if code, _ := call(http.MethodDelete, ""); code != http.StatusNoContent {
		t.Errorf("DELETE: %d, want 204", code)
	}
	if code, _ := call(http.MethodGet, ""); code != http.StatusNotFound {
		t.Errorf("GET after DELETE: %d, want 404", code)
	}
	r.finish(sender, head)
}

// freeAddr returns a loopback address that was free a moment ago. The cli
// takes addresses as flags, so the test cannot ask it which port it bound.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", loopback)
	if err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return ln.Addr().String()
}

// command is one `manager proxy` process, run in this one.
type command struct {
	done           chan struct{}
	code           int
	stdout, stderr bytes.Buffer
}

// run splits a command line at its spaces and then puts the values in place
// of each %s, so a path may hold a space.
func run(line string, values ...string) *command {
	args := strings.Fields(line)
	for i, a := range args {
		if strings.Contains(a, "%s") {
			args[i], values = strings.Replace(a, "%s", values[0], 1), values[1:]
		}
	}
	c := &command{done: make(chan struct{})}
	go func() {
		defer close(c.done)
		c.code = cli.Main(args, &c.stdout, &c.stderr)
	}()
	return c
}

func (c *command) wait(t *testing.T, name string) {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(waitFor):
		t.Fatalf("%s is still running after %s", name, waitFor)
	}
	if c.code != 0 {
		t.Fatalf("%s: exit code %d: %s", name, c.code, c.stderr.String())
	}
}

func TestCLI(t *testing.T) {
	keysDir := filepath.Join(t.TempDir(), "keys")
	run("keygen --session cli --out %s", keysDir).wait(t, "keygen")

	src := newSource(t)
	want := snapshot(t, src)
	// Made after the snapshot: the exclude must keep it out of the copy.
	if err := os.Mkdir(filepath.Join(src[1].Dir, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src[1].Dir, "lost+found", "junk"), []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}

	relayAddr := freeAddr(t)
	config := filepath.Join(t.TempDir(), "relay.json")
	file := fmt.Sprintf(`{"listen": %q, "journalDir": %q, "sessions": [{"id": "cli", "keyDir": %q, "channels": 2,
		"sender": {"mode": "listen"}, "receiver": {"mode": "listen"}}]}`, relayAddr, t.TempDir(), filepath.Join(keysDir, "relay"))
	if err := os.WriteFile(config, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}

	// The servers end with the signal a pod gets. The channel keeps it from ending the test binary.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)

	servers := map[string]*command{"relay": run("relay --config %s", config)}
	writers := [2]string{freeAddr(t), freeAddr(t)}
	var targets [len(writers)][]manifest.RootDir
	for i, addr := range writers {
		targets[i] = []manifest.RootDir{{Name: "data", Dir: t.TempDir()}, {Name: "wal", Dir: t.TempDir()}}
		servers[fmt.Sprintf("writer %d", i)] = run("write --session cli --keys %s --listen %s --root data=%s --root wal=%s",
			keysDir, addr, targets[i][0].Dir, targets[i][1].Dir)
	}
	head := run("receive --session cli --keys %s --link-mode dial --link-address %s --writer %s --writer %s"+
		" --fact side=target --retry-for 2m", keysDir, relayAddr, writers[0], writers[1])
	sender := run("send --session cli --keys %s --link-mode dial --link-address %s --channels 2 --chunk-size 32768"+
		" --root data=%s --root wal=%s --exclude wal:lost+found --hold data:global/pg_control"+
		" --identity system=1 --fact side=source --retry-for 2m", keysDir, relayAddr, src[0].Dir, src[1].Dir)
	sender.wait(t, "send")
	head.wait(t, "receive")

	for name, c := range map[string]*command{"send": sender, "receive": head} {
		lines := bytes.Split(bytes.TrimSpace(c.stdout.Bytes()), []byte("\n"))
		var last wire.Progress
		if err := json.Unmarshal(lines[len(lines)-1], &last); err != nil {
			t.Fatalf("%s: last progress line %q: %v", name, lines[len(lines)-1], err)
		}
		if last.Step != "done" || last.ChunksTotal == 0 || last.ChunksDone != last.ChunksTotal || last.BytesDone != last.BytesTotal {
			t.Errorf("%s: last progress line is %+v, want a finished copy", name, last)
		}
	}

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	for name, c := range servers {
		c.wait(t, name)
	}
	for i, roots := range targets {
		equalTrees(t, fmt.Sprintf("writer %d", i), want, snapshot(t, roots))
	}

	installed := filepath.Join(t.TempDir(), "manager")
	run("install --to %s", installed).wait(t, "install")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	wantBinary, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	gotBinary, err := os.ReadFile(installed)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(installed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBinary, wantBinary) || info.Mode().Perm() != 0o755 {
		t.Errorf("install wrote %d bytes with mode %v, want the %d bytes of this binary with mode 0755",
			len(gotBinary), info.Mode().Perm(), len(wantBinary))
	}
}
