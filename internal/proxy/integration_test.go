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
	stepDone   = "done"

	recordDir = ".pgcopydb-proxy"
	bigFile   = "base/16384/big"

	// The control file of the source is a sample of the reader package: a
	// PostgreSQL 14 that was shut down with its REDO location in redoSegment.
	controlSample = "pgcontrol/testdata/pg14-shutdown.control"
	sampleSystem  = "7715852956029782674"
	stateShutDown = "shut down"
	oldSegment    = "000000010000000300000001"
	redoSegment   = "000000010000000300000002"
	nextSegment   = "000000010000000300000003"
	historyFile   = "00000002.history"
	archiveStatus = "archive_status"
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

// side is the volumes of one database instance and the PostgreSQL directory in
// each, as a helper pod sees them.
type side struct {
	dataVolume, dataDirectory string
	walVolume, walDirectory   string // empty when the WAL is in pg_wal in the data directory
}

// newSide makes the volumes. The directories in them are the business of the test.
func newSide(t *testing.T, dataDirectory, walDirectory string) side {
	t.Helper()
	s := side{dataVolume: t.TempDir(), dataDirectory: dataDirectory}
	if walDirectory != "" {
		s.walVolume, s.walDirectory = t.TempDir(), walDirectory
	}
	return s
}

// newTarget makes the empty volumes of a target. Its directories have other
// names than those of the source, and the writer has to make them.
func newTarget(t *testing.T, walVolume bool) side {
	t.Helper()
	if walVolume {
		return newSide(t, "db/pg17", "db/pg17_wal")
	}
	return newSide(t, "db/pg17", "")
}

// oneVolume makes a side whose WAL directory is beside its data directory in
// one volume. A helper pod mounts such a volume at both of its paths.
func oneVolume(t *testing.T, dataDirectory, walDirectory string) side {
	t.Helper()
	volume := t.TempDir()
	return side{dataVolume: volume, dataDirectory: dataDirectory, walVolume: volume, walDirectory: walDirectory}
}

func (s side) dataDir() string {
	return filepath.Join(s.dataVolume, filepath.FromSlash(s.dataDirectory))
}

func (s side) walDir() string {
	if s.walVolume == "" {
		return filepath.Join(s.dataDir(), "pg_wal")
	}
	return filepath.Join(s.walVolume, filepath.FromSlash(s.walDirectory))
}

func (s side) volumes() []string {
	if s.walVolume == "" {
		return []string{s.dataVolume}
	}
	return []string{s.dataVolume, s.walVolume}
}

// newSource makes the volumes of a source and fills them.
func newSource(t *testing.T, walVolume bool) side {
	t.Helper()
	if walVolume {
		return fillSource(t, newSide(t, "pg17", "pg17_wal"))
	}
	return fillSource(t, newSide(t, "pg17", ""))
}

// fillSource writes a stopped database of about 5 MiB: nested directories, an
// empty directory, empty files, a read-only file and sizes around the chunk
// borders. With a WAL volume its pg_wal is a link, as initdb --waldir leaves it.
func fillSource(t *testing.T, src side) side {
	t.Helper()
	random := rand.NewChaCha8([32]byte{1})
	dir := func(name string, mode fs.FileMode) {
		if err := errors.Join(os.MkdirAll(name, 0o700), os.Chmod(name, mode)); err != nil {
			t.Fatal(err)
		}
	}
	file := func(name string, size int, mode fs.FileMode) {
		data := make([]byte, size)
		_, _ = random.Read(data) // it never fails
		// The umask must not decide the mode, so it is set again.
		if err := errors.Join(os.WriteFile(name, data, 0o600), os.Chmod(name, mode)); err != nil {
			t.Fatal(err)
		}
	}
	data := func(name string) string { return filepath.Join(src.dataDir(), filepath.FromSlash(name)) }
	wal := func(name string) string { return filepath.Join(src.walDir(), filepath.FromSlash(name)) }
	dir(data("global"), 0o700)
	dir(data("base/1"), 0o700)
	dir(data("base/16384"), 0o750)
	dir(data("base/empty"), 0o755)
	dir(data("pg_replslot"), 0o700)
	file(data("PG_VERSION"), 3, 0o600)
	control, err := os.ReadFile(filepath.FromSlash(controlSample))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(data("global/pg_control"), control, 0o600); err != nil {
		t.Fatal(err)
	}
	file(data("base/1/1259"), 5*chunkSize+123, 0o600)
	file(data("base/1/exact"), 2*chunkSize, 0o640)
	file(data("base/1/none"), 0, 0o600)
	file(data(bigFile), 1<<20+17, 0o600)
	file(data("base/16384/short"), chunkSize-1, 0o644)
	file(data("base/16384/readonly"), chunkSize+1, 0o400)

	dir(wal(archiveStatus), 0o700)
	if src.walVolume != "" {
		if err := os.Symlink(src.walDir(), data("pg_wal")); err != nil {
			t.Fatal(err)
		}
	}
	file(wal(oldSegment), 1<<20, 0o600)
	file(wal(redoSegment), 1<<20, 0o600)
	file(wal(nextSegment), 512<<10+1, 0o600)
	file(wal(historyFile), 41, 0o600)
	file(wal(redoSegment+".partial"), 100, 0o600)
	file(wal(archiveStatus+"/"+oldSegment+".done"), 0, 0o600)
	// A volume holds more than the PostgreSQL directory, and the copy must not see it.
	for _, volume := range src.volumes() {
		dir(filepath.Join(volume, "lost+found"), 0o700)
		file(filepath.Join(volume, "lost+found", "junk"), 100, 0o600)
	}
	return src
}

// snapshot maps every path of the two roots of a side to its mode and content.
// The directory of a root is no path of it, and neither is pg_wal in the data directory.
func snapshot(t *testing.T, s side) map[string]string {
	t.Helper()
	out := map[string]string{}
	for root, dir := range map[string]string{manifest.RootPGData: s.dataDir(), manifest.RootPGWAL: s.walDir()} {
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil || p == dir {
				return err
			}
			rel, err := filepath.Rel(dir, p)
			if err != nil {
				return err
			}
			if root == manifest.RootPGData && rel == "pg_wal" {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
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
			out[root+":"+filepath.ToSlash(rel)] = value
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// selected takes out of the snapshot of a source what the default WAL
// selection leaves behind: everything but the segments from the REDO segment up
// and the history files.
func selected(source map[string]string) map[string]string {
	maps.DeleteFunc(source, func(p string, _ string) bool {
		name, isWAL := strings.CutPrefix(p, manifest.RootPGWAL+":")
		return isWAL && name != redoSegment && name != nextSegment && name != historyFile
	})
	return source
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
	t      *testing.T
	keys   *keys
	src    side
	want   map[string]string // what every target holds after the copy
	allWAL bool              // the sender takes the whole WAL directory

	relayCfg relay.Config
	relay    *relay.Relay
	relayRun *task

	targets     []side
	writerAddrs []string
	writerRuns  []*task

	senderLink, headLink link.Link
	headEvents           *events
	headHook             func(wire.Progress) // runs inside the head, before it goes on
	// pace is how long every writer waits before it verifies a chunk, in nanoseconds.
	pace atomic.Int64
	// heartbeat is the interval of the sender and of the head. 0 is the default, which no test lives to see.
	heartbeat time.Duration
}

// newRig makes a source with a WAL volume and starts the writers. Every second
// target has no WAL volume, so one copy fills both layouts of a target.
func newRig(t *testing.T, id string, writers int) *rig {
	t.Helper()
	src := newSource(t, true)
	targets := make([]side, writers)
	for i := range targets {
		targets[i] = newTarget(t, i%2 == 0)
	}
	r := newRigFor(t, id, src, targets...)
	r.want = selected(snapshot(t, src))
	return r
}

// newRigFor makes the keys and starts one writer per target. The relay and the
// links come with connect, or from the test itself.
func newRigFor(t *testing.T, id string, src side, targets ...side) *rig {
	t.Helper()
	r := &rig{
		t: t, keys: newKeys(t, id), src: src, targets: targets,
		relayCfg:   relay.Config{Listen: loopback, JournalDir: t.TempDir()},
		headEvents: newEvents(),
	}
	for i := range targets {
		r.writerAddrs = append(r.writerAddrs, loopback)
		r.writerRuns = append(r.writerRuns, nil)
		r.startWriter(i)
	}
	return r
}

// startWriter binds the address of the writer before it, so a head finds it again.
func (r *rig) startWriter(i int) {
	r.t.Helper()
	w, err := write.New(write.Config{
		Listen: r.writerAddrs[i], Keys: r.keys.writer, Session: r.keys.id,
		PGDataVolume: r.targets[i].dataVolume, PGDataDirectory: r.targets[i].dataDirectory,
		PGWALVolume: r.targets[i].walVolume, PGWALDirectory: r.targets[i].walDirectory,
		VerifyPace: func() { time.Sleep(time.Duration(r.pace.Load())) },
	})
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
			RetryFor: retryFor, Heartbeat: r.heartbeat,
			Progress: func(p wire.Progress) {
				if r.headHook != nil {
					r.headHook(p)
				}
				r.headEvents.add(p)
			},
		})
	})
}

// senderConfig is a sender of the source of the rig that makes one attempt.
func (r *rig) senderConfig(l link.Link) send.Config {
	return send.Config{
		Link: l, Keys: r.keys.sender, Session: r.keys.id, Channels: dataChannels,
		PGDataVolume: r.src.dataVolume, PGDataDirectory: r.src.dataDirectory,
		PGWALVolume: r.src.walVolume, PGWALDirectory: r.src.walDirectory,
		AllWAL: r.allWAL, ChunkSize: chunkSize,
		Facts:     map[string]string{"side": "source"},
		Heartbeat: r.heartbeat,
	}
}

func (r *rig) startSender(l link.Link, progress func(wire.Progress)) *task {
	r.t.Helper()
	cfg := r.senderConfig(l)
	cfg.Progress, cfg.RetryFor = progress, retryFor
	return start(r.t, func(ctx context.Context) error { return send.Run(ctx, cfg) })
}

// wait waits for the end of the copy and stops the servers.
func (r *rig) wait(sender, head *task) {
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
}

// finish waits for the end of the copy and compares every target with what
// the copy must hold.
func (r *rig) finish(sender, head *task) {
	r.t.Helper()
	r.wait(sender, head)
	for i, target := range r.targets {
		name := fmt.Sprintf("writer %d", i)
		equalTrees(r.t, name, r.want, snapshot(r.t, target))
		committed(r.t, name, target)
	}
}

// committed checks what a writer leaves around the copy: its record at the top
// of the data volume and nowhere else, and no symbolic link at all.
func committed(t *testing.T, name string, target side) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(target.dataVolume, recordDir, "committed")); err != nil {
		t.Errorf("%s: %v", name, err)
	}
	for _, volume := range target.volumes() {
		err := filepath.WalkDir(volume, func(p string, d fs.DirEntry, err error) error {
			switch {
			case err != nil:
				return err
			case d.Type()&fs.ModeSymlink != 0:
				t.Errorf("%s: %s is a symbolic link", name, p)
			case d.Name() == recordDir && p != filepath.Join(target.dataVolume, recordDir):
				t.Errorf("%s: a record at %s", name, p)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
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

// empty fails unless the volumes of a writer hold nothing at all.
func (r *rig) empty(writer int) {
	r.t.Helper()
	for _, volume := range r.targets[writer].volumes() {
		entries, err := os.ReadDir(volume)
		if err != nil {
			r.t.Fatal(err)
		}
		if len(entries) > 0 {
			r.t.Errorf("writer %d: volume %s holds %d entries, want none", writer, volume, len(entries))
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
			senderEvents := newEvents()
			sender := r.startSender(r.senderLink, senderEvents.add)
			r.finish(sender, r.startHead())
			// Both sides name the database: the sender from its first line, the head with every line.
			reports := senderEvents.list()
			if first := reports[0]; first.Step != "walk" || first.Attempt != 0 || first.ChunksTotal == 0 || first.ChunksDone != 0 {
				t.Errorf("the first report of the sender is %+v", first)
			}
			for _, p := range append(reports, r.headEvents.list()...) {
				if p.SystemIdentifier != sampleSystem || p.ClusterState != stateShutDown {
					t.Errorf("the %s report %+v does not name the database", p.Role, p)
				}
			}
		})
	}
}

// The WAL travels in a root of its own, so each side keeps it where it wants.
func TestCopyBetweenLayouts(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ source, target, allWAL bool }{
		"WAL volume to WAL volume":         {source: true, target: true},
		"WAL volume to pg_wal":             {source: true},
		"pg_wal to WAL volume":             {target: true},
		"pg_wal to pg_wal":                 {},
		"the whole WAL volume to pg_wal":   {source: true, allWAL: true},
		"the whole pg_wal to a WAL volume": {target: true, allWAL: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			src := newSource(t, tc.source)
			r := newRigFor(t, "layouts", src, newTarget(t, tc.target))
			r.allWAL, r.want = tc.allWAL, snapshot(t, src)
			_, whole := r.want[manifest.RootPGWAL+":"+archiveStatus+"/"+oldSegment+".done"]
			if !tc.allWAL {
				r.want = selected(r.want)
			}
			if _, old := r.want[manifest.RootPGWAL+":"+oldSegment]; !whole || old != tc.allWAL || len(r.want) < 15 {
				t.Fatalf("the test expects the wrong WAL files: %v", slices.Sorted(maps.Keys(r.want)))
			}
			r.connect(topology{})
			r.finish(r.startSender(r.senderLink, nil), r.startHead())
			// The writer made the directory of each root, with the mode that PostgreSQL accepts.
			for _, dir := range []string{r.targets[0].dataDir(), r.targets[0].walDir()} {
				if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
					t.Errorf("%s: mode %v (%v), want 0700", dir, info.Mode().Perm(), err)
				}
			}
		})
	}
}

// One claim can hold both directories. Its helper pod then has that one volume
// at both mounts, so both volume flags of a helper lead to the same volume.
func TestCopyWithinOneVolume(t *testing.T) {
	t.Parallel()
	src := fillSource(t, oneVolume(t, "pg17", "pg17_wal"))
	r := newRigFor(t, "one-volume", src, oneVolume(t, "db/pg17", "db/pg17_wal"))
	r.want = selected(snapshot(t, src))
	r.connect(topology{})
	r.finish(r.startSender(r.senderLink, nil), r.startHead())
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
		for _, volume := range c.targets[2].volumes() {
			entries, err := os.ReadDir(volume)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if err := os.RemoveAll(filepath.Join(volume, e.Name())); err != nil {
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
	target := filepath.Join(r.targets[1].dataDir(), filepath.FromSlash(bigFile))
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

	// A verification starts with a report of no verified chunk. More reports can follow it.
	verifies := 0
	for _, p := range r.headEvents.list() {
		if p.Step == stepVerify && p.ChunksDone == 0 {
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

// No option asks for it: the two files without which PostgreSQL does not start
// are held back on every target until the verification passed.
func TestHeldFilesArriveAtCommit(t *testing.T) {
	t.Parallel()
	r := newRig(t, "held", 3)
	r.connect(topology{})
	checks := 0
	// Every report but the last comes before the head asks for the commit.
	r.headHook = func(p wire.Progress) {
		if p.Step == stepDone {
			return
		}
		checks++
		for i, target := range r.targets {
			for _, name := range []string{manifest.PathControl, manifest.PathVersion} {
				if _, err := os.Lstat(filepath.Join(target.dataDir(), filepath.FromSlash(name))); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("step %s: writer %d has %s in place before the commit (%v)", p.Step, i, name, err)
				}
				if _, err := os.Lstat(filepath.Join(target.dataVolume, recordDir, "held", filepath.FromSlash(name))); err != nil {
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
	once := r.senderConfig(r.senderLink)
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
	for i := range r.targets {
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

// end waits for the command and returns its exit code.
func (c *command) end(t *testing.T, name string) int {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(waitFor):
		t.Fatalf("%s is still running after %s", name, waitFor)
	}
	return c.code
}

func (c *command) wait(t *testing.T, name string) {
	t.Helper()
	if c.end(t, name) != 0 {
		t.Fatalf("%s: exit code %d: %s", name, c.code, c.stderr.String())
	}
}

// cliKeys makes the keys of the session "cli". The servers of a test end with
// the signal a pod gets, so it also keeps that signal from ending the test binary.
func cliKeys(t *testing.T) string {
	t.Helper()
	keysDir := filepath.Join(t.TempDir(), "keys")
	run("keygen --session cli --out %s", keysDir).wait(t, "keygen")
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	t.Cleanup(func() { signal.Stop(signals) })
	return keysDir
}

// relayFile writes the configuration of a relay that listens for both peers of the session "cli".
func relayFile(t *testing.T, keysDir string) (addr, config string) {
	t.Helper()
	addr, config = freeAddr(t), filepath.Join(t.TempDir(), "relay.json")
	file := fmt.Sprintf(`{"listen": %q, "journalDir": %q, "sessions": [{"id": "cli", "keyDir": %q, "channels": 2,
		"sender": {"mode": "listen"}, "receiver": {"mode": "listen"}}]}`, addr, t.TempDir(), filepath.Join(keysDir, "relay"))
	if err := os.WriteFile(config, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	return addr, config
}

func TestCLI(t *testing.T) {
	keysDir := cliKeys(t)

	// The arguments of send and of write are those of the Jobs that the operator builds, in their order.
	const excludes = " --exclude pgdata:postmaster.opts --exclude pgdata:pg_replslot/*"
	for name, tc := range map[string]struct {
		source  bool   // the source has a WAL volume
		targets []bool // for each writer: the target has a WAL volume
		options string // of send, between the volumes and the chunk size
	}{
		"the WAL that a start needs, from a WAL volume": {true, []bool{true, false}, " --accept-state shut-down" + excludes},
		// The operator does not set the heartbeat interval. An owner who runs a helper by hand can.
		"the whole WAL directory, from pg_wal": {false, []bool{true}, " --wal-files all" + excludes + " --heartbeat-interval 200ms"},
	} {
		t.Run(name, func(t *testing.T) {
			src := newSource(t, tc.source)
			want := snapshot(t, src)
			if !strings.Contains(tc.options, "--wal-files all") {
				want = selected(want)
			}
			// Made after the snapshot: the excludes must keep them out of the copy.
			for _, name := range []string{"postmaster.opts", "pg_replslot/slot/state"} {
				name = filepath.Join(src.dataDir(), filepath.FromSlash(name))
				if err := errors.Join(os.MkdirAll(filepath.Dir(name), 0o700), os.WriteFile(name, []byte("left behind"), 0o600)); err != nil {
					t.Fatal(err)
				}
			}

			relayAddr, config := relayFile(t, keysDir)
			volumes := func(s side) (string, []string) {
				if s.walVolume == "" {
					return " --pgdata-volume %s --pgdata-directory %s", []string{s.dataVolume, s.dataDirectory}
				}
				return " --pgdata-volume %s --pgdata-directory %s --pgwal-volume %s --pgwal-directory %s",
					[]string{s.dataVolume, s.dataDirectory, s.walVolume, s.walDirectory}
			}

			servers := map[string]*command{"relay": run("relay --config %s", config)}
			targets := make([]side, len(tc.targets))
			receive := "receive --session cli --keys %s --link-mode dial --link-address %s"
			addrs := append(make([]string, 0, 2+len(tc.targets)), keysDir, relayAddr)
			for i, walVolume := range tc.targets {
				targets[i] = newTarget(t, walVolume)
				addr := freeAddr(t)
				flags, values := volumes(targets[i])
				servers[fmt.Sprintf("writer %d", i)] = run("write --session cli --keys %s --listen %s"+flags,
					append([]string{keysDir, addr}, values...)...)
				receive, addrs = receive+" --writer %s", append(addrs, addr)
			}
			head := run(receive+" --fact side=target --retry-for 2m --heartbeat-interval 200ms", addrs...)
			flags, values := volumes(src)
			sender := run("send --session cli --keys %s --link-mode dial --link-address %s --channels 2"+flags+tc.options+
				" --chunk-size 32768 --retry-for 2m", append([]string{keysDir, relayAddr}, values...)...)
			sender.wait(t, "send")
			head.wait(t, "receive")

			for name, c := range map[string]*command{"send": sender, "receive": head} {
				lines := bytes.Split(bytes.TrimSpace(c.stdout.Bytes()), []byte("\n"))
				var first, last wire.Progress
				if err := errors.Join(json.Unmarshal(lines[0], &first), json.Unmarshal(lines[len(lines)-1], &last)); err != nil {
					t.Fatalf("%s: progress lines %q and %q: %v", name, lines[0], lines[len(lines)-1], err)
				}
				if last.Step != stepDone || last.ChunksTotal == 0 || last.ChunksDone != last.ChunksTotal || last.BytesDone != last.BytesTotal {
					t.Errorf("%s: last progress line is %+v, want a finished copy", name, last)
				}
				// The operator copies these two fields of a line into the status of the Migration.
				for _, p := range []wire.Progress{first, last} {
					if p.SystemIdentifier != sampleSystem || p.ClusterState != stateShutDown {
						t.Errorf("%s: the progress line %+v does not name the database", name, p)
					}
				}
				if name == "send" && (first.Step != "walk" || first.Attempt != 0 || first.BytesTotal != last.BytesTotal) {
					t.Errorf("send: first progress line is %+v, want the walk", first)
				}
			}

			if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			for name, c := range servers {
				c.wait(t, name)
			}
			for i, target := range targets {
				equalTrees(t, fmt.Sprintf("writer %d", i), want, snapshot(t, target))
				committed(t, fmt.Sprintf("writer %d", i), target)
			}
		})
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

// A writer that refuses its target answers the head and serves on. Its own log
// stays empty: the message is the last line of the head, which names the writer.
func TestCLIWriterRefusal(t *testing.T) {
	keysDir := cliKeys(t)
	src, target := newSource(t, false), newTarget(t, false)
	stale := filepath.Join(target.walDir(), historyFile)
	if err := errors.Join(os.MkdirAll(target.walDir(), 0o700), os.WriteFile(stale, nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	relayAddr, config := relayFile(t, keysDir)
	writerAddr := freeAddr(t)
	server := run("relay --config %s", config)
	writer := run("write --session cli --keys %s --listen %s --pgdata-volume %s --pgdata-directory %s",
		keysDir, writerAddr, target.dataVolume, target.dataDirectory)
	head := run("receive --session cli --keys %s --link-mode dial --link-address %s --writer %s --retry-for 2m", keysDir, relayAddr, writerAddr)
	sender := run("send --session cli --keys %s --link-mode dial --link-address %s --channels 2 --pgdata-volume %s --pgdata-directory %s"+
		" --retry-for 2m", keysDir, relayAddr, src.dataVolume, src.dataDirectory)

	// The operator copies the last line of the receive Job into the status of the receiver.
	refusal := "receive: writer " + writerAddr + ": write: the WAL directory of the target is not empty: the target has no record and must be pruned\n"
	for c, want := range map[*command]string{head: "manager proxy receive: " + refusal, sender: "manager proxy send: send: receiver: " + refusal} {
		if code := c.end(t, want); code != 1 || c.stderr.String() != want {
			t.Errorf("exit code %d and stderr %q, want 1 and %q", code, &c.stderr, want)
		}
	}
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	server.wait(t, "relay")
	writer.wait(t, "writer")
	// docs/troubleshooting.md sends the reader to the log of the receive Job for this reason.
	if writer.stdout.Len() != 0 || writer.stderr.Len() != 0 {
		t.Errorf("writer: stdout %q and stderr %q, want an empty log", &writer.stdout, &writer.stderr)
	}
}
