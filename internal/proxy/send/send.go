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

// Package send is the sender role of a proxy copy. It reads the control file
// of a stopped database, walks its directories once, offers the manifest to
// the receiver head, and sends every chunk until the head reports the commit.
package send

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	maxRounds      = 5 // sends of one chunk set before the head must have received it
	maxVerifyLoops = 3 // times a failed verification may send chunks again
	minBackoff     = 500 * time.Millisecond
	maxBackoff     = 5 * time.Second
	// How long a last message to or from the head may take when an attempt ends.
	grace = time.Second

	// stepWalk is the progress step of the one report before the first attempt.
	stepWalk = "walk"
	// stepSend is the progress step while chunks are open.
	stepSend = "send"

	// stateKey is the identity entry that carries the mtimes of the source files.
	// A source that changed between two runs then has another manifest hash.
	stateKey = "sender.files"
)

// Types of the control messages between the sender and the head.
const (
	msgHello         = "hello"
	msgManifest      = "manifest"
	msgReady         = "ready"
	msgSent          = "sent"
	msgAck           = "ack"
	msgReceived      = "received"
	msgVerified      = "verified"
	msgAttestRequest = "attest-request"
	msgAttest        = "attest"
	msgDone          = "done"
	msgError         = "error"
)

// Config describes one copy from the sender side.
type Config struct {
	Link     link.Link
	Keys     *session.Peer
	Session  string
	Channels int // data channels, at least 1
	// The mount of the data volume and the PostgreSQL directory in it.
	PGDataVolume, PGDataDirectory string
	// The same for the WAL volume. Both are empty when the WAL is in pg_wal in the data directory.
	PGWALVolume, PGWALDirectory string
	// AllWAL takes the whole WAL directory, not only the files that a start of the copy needs.
	AllWAL bool
	// AcceptState is the one cluster state to accept, in the text of pgcontrol. Empty accepts both stopped states.
	AcceptState string
	ChunkSize   int64             // default 64 MiB
	Exclude     []string          // "root:glob", relative to the directory of the root
	Identity    map[string]string // part of the identity of the copy
	Facts       map[string]string
	// Attest runs before the target may start. nil means: every file still has its size and mtime.
	Attest   func(ctx context.Context, m *manifest.Manifest) (map[string]string, error)
	Progress func(wire.Progress)
	RetryFor time.Duration // 0: one attempt
	// Heartbeat is how often every connection carries a byte of this side. 0: wire.DefaultHeartbeat.
	Heartbeat time.Duration
}

type sender struct {
	cfg    Config
	m      *manifest.Manifest
	dirs   map[string]string // the local directory of each root
	stamps []time.Time       // mtime of every file entry, read right after the walk
}

// Run copies a stopped database to the receiver head behind the link. It
// returns nil once the head reports that every writer has committed.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Link == nil || cfg.Keys == nil {
		return errors.New("send: a link and keys are required")
	}
	if err := session.ValidID(cfg.Session); err != nil {
		return err
	}
	if cfg.Channels < 1 || cfg.Channels > math.MaxUint16 {
		return fmt.Errorf("send: %d data channels, want 1 to %d", cfg.Channels, math.MaxUint16)
	}
	if cfg.PGDataVolume == "" || cfg.PGDataDirectory == "" || (cfg.PGWALVolume == "") != (cfg.PGWALDirectory == "") {
		return errors.New("send: the data volume needs its directory, and a WAL volume comes with its directory or not at all")
	}
	// The interval travels in milliseconds.
	if cfg.Heartbeat != 0 && cfg.Heartbeat < time.Millisecond {
		return fmt.Errorf("send: heartbeat interval %s, want 0 for the default or at least 1ms", cfg.Heartbeat)
	}
	s, err := scan(cfg)
	if err != nil {
		return err
	}
	return s.run(ctx)
}

// newSender fixes what the copy is: the walked files with their mtimes, and
// the database that the control file names.
func newSender(cfg Config, m *manifest.Manifest, dirs map[string]string, d pgcontrol.Data) (*sender, error) {
	if m.ChunkSize > wire.MaxChunk {
		return nil, fmt.Errorf("send: chunk size %d is over the frame limit of %d", m.ChunkSize, wire.MaxChunk)
	}
	s := &sender{cfg: cfg, m: m, dirs: dirs}
	var err error
	if s.stamps, err = s.fileTimes(); err != nil {
		return nil, err
	}
	// The writers resume by manifest hash alone, and a rewritten page changes neither path nor size.
	state := sha256.New()
	for i, t := range s.stamps {
		if !m.Entries[i].Dir {
			state.Write(binary.BigEndian.AppendUint64(nil, uint64(t.UnixNano())))
		}
	}
	if m.Identity == nil {
		m.Identity = map[string]string{}
	}
	m.Identity[stateKey] = hex.EncodeToString(state.Sum(nil))
	// These come last, so a value of the caller under the same key never survives.
	m.Identity[manifest.IdentitySystemIdentifier] = strconv.FormatUint(d.SystemIdentifier, 10)
	m.Identity[manifest.IdentityClusterState] = d.State
	if s.cfg.Attest == nil {
		s.cfg.Attest = s.unchanged
	}
	if s.cfg.Heartbeat == 0 {
		s.cfg.Heartbeat = wire.DefaultHeartbeat
	}
	return s, nil
}

// progress is the report of an attempt that has no chunk acknowledged yet.
func (s *sender) progress(attempt int, step string) wire.Progress {
	return wire.Progress{
		Role: "sender", Step: step, Attempt: attempt, ChunksTotal: s.m.NumChunks(), BytesTotal: s.m.TotalBytes(),
		SystemIdentifier: s.m.Identity[manifest.IdentitySystemIdentifier],
		ClusterState:     s.m.Identity[manifest.IdentityClusterState],
	}
}

// run makes attempts until the copy is committed or cannot go on.
func (s *sender) run(ctx context.Context) error {
	// This report comes before any peer connects, so the database is known while the sender waits.
	if s.cfg.Progress != nil {
		s.cfg.Progress(s.progress(0, stepWalk))
	}
	start, backoff := time.Now(), minBackoff
	for attempt := 1; ; attempt++ {
		err := s.attempt(ctx, attempt)
		if err == nil || isFatal(err) || ctx.Err() != nil || time.Since(start) >= s.cfg.RetryFor {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func isFatal(err error) bool {
	_, ok := errors.AsType[*wire.Fatal](err)
	return ok
}

func (s *sender) path(e *manifest.Entry) string {
	return filepath.Join(s.dirs[e.Root], filepath.FromSlash(e.Path))
}

// fileTimes returns the mtime of every file entry. It fails when a path is no
// longer a regular file of the size in the manifest.
func (s *sender) fileTimes() ([]time.Time, error) {
	times := make([]time.Time, len(s.m.Entries))
	for i := range s.m.Entries {
		e := &s.m.Entries[i]
		if e.Dir {
			continue
		}
		info, err := os.Lstat(s.path(e))
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() != e.Size {
			return nil, fmt.Errorf("send: %s:%s changed after the walk", e.Root, e.Path)
		}
		times[i] = info.ModTime()
	}
	return times, nil
}

// unchanged is the default attest: the chunks were read after the walk, so a
// file with the size and mtime of the walk is the file that was sent.
func (s *sender) unchanged(context.Context, *manifest.Manifest) (map[string]string, error) {
	now, err := s.fileTimes()
	if err != nil {
		return nil, err
	}
	for i, t := range now {
		if !t.Equal(s.stamps[i]) {
			e := &s.m.Entries[i]
			return nil, fmt.Errorf("send: %s:%s was modified after the walk", e.Root, e.Path)
		}
	}
	return nil, nil
}

// conv is one attempt: its connections and what the head has acknowledged.
type conv struct {
	*sender
	cancel context.CancelCauseFunc
	ctrl   net.Conn
	msgs   chan *wire.Envelope // from the reader. Closed when it ends, then readErr is set
	// readErr is why the reader ended.
	readErr error
	// silent is how long the head may send nothing on a connection, in nanoseconds. Its hello sets it.
	silent atomic.Int64

	opening sync.WaitGroup // the data channels open while the control channel talks
	data    []net.Conn
	dataMu  []sync.Mutex // a chunk frame is three writes, and no heartbeat may come between them
	dataErr []error
	wg      sync.WaitGroup // the reader, the heartbeats, and the close of every connection

	mu    sync.Mutex // guards acked and p. Progress is called under it, so reports keep their order
	acked []bool
	p     wire.Progress
}

func (s *sender) attempt(ctx context.Context, n int) error {
	actx, cancel := context.WithCancelCause(ctx)
	c := &conv{
		sender:  s,
		cancel:  cancel,
		msgs:    make(chan *wire.Envelope),
		data:    make([]net.Conn, s.cfg.Channels),
		dataMu:  make([]sync.Mutex, s.cfg.Channels),
		dataErr: make([]error, s.cfg.Channels),
		acked:   make([]bool, s.m.NumChunks()),
		p:       s.progress(n, ""),
	}
	// The head learns the channel count from the hello, so it may pair the data channels late.
	for i := range c.data {
		c.opening.Go(func() {
			if c.data[i], c.dataErr[i] = c.dial(actx, i+1); c.dataErr[i] == nil {
				c.keep(actx, i)
			}
		})
	}
	err := c.mark("connect", nil, nil)
	if err == nil {
		c.ctrl, err = c.dial(actx, 0)
	}
	if err == nil {
		c.wg.Go(func() { c.read(actx) })
		err = c.converse(actx)
		if cause := context.Cause(actx); err != nil && !isFatal(err) && cause != nil {
			err = cause
		} else if err != nil && !isFatal(err) {
			// The head may have said why before it closed, and its fatal answer must not be retried.
			// A read deadline cannot end the wait: the next heartbeat of the head moves it.
			stop := time.AfterFunc(grace, func() { _ = c.ctrl.Close() })
			for range c.msgs {
			}
			stop.Stop()
			if isFatal(c.readErr) {
				err = c.readErr
			}
		}
	}
	cancel(nil)
	c.opening.Wait()
	c.wg.Wait()
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// dial opens one channel and runs TLS on it. The attempt owns the connection:
// the end of its context closes it, which unblocks any reader or writer.
func (c *conv) dial(ctx context.Context, channel int) (net.Conn, error) {
	raw, err := c.cfg.Link.Open(ctx, uint16(channel))
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, c.cfg.Keys.ClientTLS("receiver", c.cfg.Session))
	c.wg.Add(1)
	context.AfterFunc(ctx, func() {
		defer c.wg.Done()
		_ = conn.Close()
	})
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return wire.Guard{Conn: conn, Limit: &c.silent}, nil
}

// beat sends a heartbeat every interval, so no connection of the attempt is
// idle in the direction of the head.
func (c *conv) beat(ctx context.Context, send func() error) {
	c.wg.Go(func() { wire.Beat(ctx, c.cfg.Heartbeat, send) })
}

// keep holds data channel k+1 in use in both directions while no chunk moves.
func (c *conv) keep(ctx context.Context, k int) {
	conn := c.data[k]
	c.beat(ctx, func() error {
		c.dataMu[k].Lock()
		defer c.dataMu[k].Unlock()
		return wire.WriteChunk(conn, wire.HeartbeatID, nil, [sha256.Size]byte{})
	})
	c.wg.Go(func() {
		// Only heartbeats come back. A channel that ends in another way fails its next write.
		if _, err := io.Copy(io.Discard, conn); errors.Is(err, wire.ErrSilent) {
			c.cancel(fmt.Errorf("send: data channel %d: %w", k+1, err))
		}
	})
}

// read takes every control message off the wire, so an ack or an error of the
// head is seen while the chunks are still being written.
func (c *conv) read(ctx context.Context) {
	defer close(c.msgs)
	for {
		e, err := wire.ReadMessage(c.ctrl)
		switch {
		case err != nil:
		case e.Type == wire.TypeHeartbeat:
			continue
		case e.Type == msgHello:
			// Set here, so the read of the next message has the limit.
			if every, ok := e.Interval(); ok {
				c.silent.Store(int64(wire.Silence(every)))
			}
		case e.Type == msgError:
			err = &wire.Fatal{Err: fmt.Errorf("send: receiver: %s", e.Error)}
		case e.Type == msgAck:
			if err = c.mark(stepSend, e.Chunks, nil); err == nil {
				continue
			}
			err = &wire.Fatal{Err: err}
		}
		if err != nil {
			c.readErr = err
			c.cancel(err)
			return
		}
		select {
		case c.msgs <- e:
		case <-ctx.Done():
			c.readErr = context.Cause(ctx)
			return
		}
	}
}

func (c *conv) expect(ctx context.Context, typ string) (*wire.Envelope, error) {
	select {
	case e, ok := <-c.msgs:
		if !ok {
			return nil, c.readErr
		}
		if e.Type != typ {
			return nil, c.abort(fmt.Errorf("send: receiver sent %q, want %q", e.Type, typ))
		}
		return e, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

// abort tells the head why the sender gives up, so the head does not wait for
// another attempt.
func (c *conv) abort(err error) error {
	// Best effort: the head may be gone, and err is what the caller must see.
	_ = c.ctrl.SetWriteDeadline(time.Now().Add(grace))
	_ = wire.WriteMessage(c.ctrl, &wire.Envelope{Type: msgError, Error: err.Error()})
	return &wire.Fatal{Err: err}
}

// open lists the chunks that are not acknowledged.
func (c *conv) open() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for id, acked := range c.acked {
		if !acked {
			ids = append(ids, uint64(id))
		}
	}
	return ids
}

// mark records chunks as acknowledged (ok) or as open again (bad) and reports.
func (c *conv) mark(step string, ok, bad []uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	set := func(ids []uint64, acked bool) error {
		for _, id := range ids {
			_, _, n, err := c.m.Locate(id)
			if err != nil {
				return fmt.Errorf("send: receiver named an unknown chunk: %w", err)
			}
			switch {
			case c.acked[id] == acked:
			case acked:
				c.p.ChunksDone++
				c.p.BytesDone += uint64(n)
			default:
				c.p.ChunksDone--
				c.p.BytesDone -= uint64(n)
			}
			c.acked[id] = acked
		}
		return nil
	}
	if err := errors.Join(set(ok, true), set(bad, false)); err != nil {
		return err
	}
	c.p.Step = step
	if c.cfg.Progress != nil {
		c.cfg.Progress(c.p)
	}
	return nil
}

func (c *conv) converse(ctx context.Context) error {
	hello := &wire.Envelope{
		Type: msgHello, Session: c.cfg.Session, Channels: c.cfg.Channels, Facts: c.cfg.Facts,
		Heartbeat: c.cfg.Heartbeat.Milliseconds(),
	}
	if err := wire.WriteMessage(c.ctrl, hello); err != nil {
		return err
	}
	e, err := c.expect(ctx, msgHello)
	if err != nil {
		return err
	}
	if e.Session != "" && e.Session != c.cfg.Session {
		return c.abort(fmt.Errorf("send: receiver is in session %q, want %q", e.Session, c.cfg.Session))
	}
	if _, ok := e.Interval(); !ok {
		return c.abort(errors.New("send: the receiver names no heartbeat interval, so it has another version: " +
			"the send Job and the receive Job must run the same version of the operator"))
	}
	// A receiver without heartbeats would take this message for a step of the conversation, so it starts here.
	c.beat(ctx, func() error { return wire.WriteMessage(c.ctrl, &wire.Envelope{Type: wire.TypeHeartbeat}) })
	if err := wire.WriteMessage(c.ctrl, &wire.Envelope{Type: msgManifest, Manifest: c.m}); err != nil {
		return err
	}
	ready, err := c.expect(ctx, msgReady)
	if err != nil {
		return err
	}
	if ready.Committed {
		if err := c.mark(msgDone, c.open(), nil); err != nil {
			return err
		}
		// Every writer holds the committed copy. The read only lets the head finish its "done".
		select {
		case <-c.msgs:
		case <-ctx.Done():
		}
		return nil
	}
	if err := c.mark(stepSend, ready.Chunks, nil); err != nil {
		return c.abort(err)
	}
	if err := c.copyChunks(ctx); err != nil {
		return err
	}

	if _, err := c.expect(ctx, msgAttestRequest); err != nil {
		return err
	}
	if err := c.mark(msgAttest, nil, nil); err != nil {
		return err
	}
	facts, err := c.cfg.Attest(ctx, c.m)
	if err != nil {
		// Best effort, as in abort: the refusal itself is what the caller must see.
		_ = c.ctrl.SetWriteDeadline(time.Now().Add(grace))
		_ = wire.WriteMessage(c.ctrl, &wire.Envelope{Type: msgAttest, Error: err.Error()})
		return &wire.Fatal{Err: fmt.Errorf("send: attest refused: %w", err)}
	}
	if err := wire.WriteMessage(c.ctrl, &wire.Envelope{Type: msgAttest, OK: true, Facts: facts}); err != nil {
		return err
	}
	if _, err := c.expect(ctx, msgDone); err != nil {
		return err
	}
	return c.mark(msgDone, nil, nil)
}

// copyChunks sends what is not acknowledged until the head has received and
// verified every chunk.
func (c *conv) copyChunks(ctx context.Context) error {
	pending := c.open()
	for loops := 0; ; loops++ {
		for round := 1; ; round++ {
			if round > maxRounds {
				return c.abort(fmt.Errorf("send: %d chunks still failed after %d rounds", len(pending), maxRounds))
			}
			if err := c.sendChunks(pending); err != nil {
				if fatal, ok := errors.AsType[*wire.Fatal](err); ok {
					return c.abort(fatal.Err)
				}
				return err
			}
			sent := &wire.Envelope{Type: msgSent, Count: uint64(len(pending))}
			if err := wire.WriteMessage(c.ctrl, sent); err != nil {
				return err
			}
			failed, err := c.answer(ctx, msgReceived)
			if err != nil {
				return err
			}
			step := stepSend
			if failed == nil {
				step = "verify"
			}
			if err := c.mark(step, pending, failed); err != nil {
				return c.abort(err)
			}
			if failed == nil {
				break
			}
			pending = failed
		}
		bad, err := c.answer(ctx, msgVerified)
		if err != nil || bad == nil {
			return err
		}
		if loops == maxVerifyLoops {
			return c.abort(fmt.Errorf("send: %d chunks still bad after %d verifications", len(bad), loops+1))
		}
		if err := c.mark(stepSend, nil, bad); err != nil {
			return c.abort(err)
		}
		pending = bad
	}
}

// answer reads a "received" or "verified". It returns nil for OK, else the
// chunks to send again, sorted and without repeats.
func (c *conv) answer(ctx context.Context, typ string) ([]uint64, error) {
	e, err := c.expect(ctx, typ)
	if err != nil {
		return nil, err
	}
	ids := slices.Compact(slices.Sorted(slices.Values(e.Chunks)))
	if e.OK == (len(ids) > 0) {
		return nil, c.abort(fmt.Errorf("send: %q must either be ok or name chunks", typ))
	}
	return ids, nil
}

// sendChunks writes one round. Each channel takes every n-th chunk of ids, so
// all channels carry the same share and hold one chunk in memory each.
func (c *conv) sendChunks(ids []uint64) error {
	if len(ids) == 0 {
		return nil
	}
	c.opening.Wait()
	if err := errors.Join(c.dataErr...); err != nil {
		return err
	}
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	n := min(len(c.data), len(ids))
	for k := range n {
		wg.Go(func() {
			buf := make([]byte, c.m.ChunkSize)
			for i := k; i < len(ids); i += n {
				if err := c.sendChunk(k, ids[i], buf); err != nil {
					// A failed round ends the attempt, and the close stops the other channels.
					once.Do(func() {
						first = err
						for _, d := range c.data {
							_ = d.Close()
						}
					})
					return
				}
			}
		})
	}
	wg.Wait()
	return first
}

// sendChunk reads a chunk once, hashes it and writes the frame. A file that
// cannot give the chunk is fatal: the manifest is fixed, so a retry reads the same.
func (c *conv) sendChunk(k int, id uint64, buf []byte) error {
	entry, offset, length, err := c.m.Locate(id)
	if err != nil {
		return &wire.Fatal{Err: err}
	}
	e := &c.m.Entries[entry]
	f, err := os.Open(c.path(e))
	if err != nil {
		return &wire.Fatal{Err: err}
	}
	payload := buf[:length]
	_, err = io.ReadFull(io.NewSectionReader(f, offset, int64(length)), payload)
	if err = errors.Join(err, f.Close()); err != nil {
		return &wire.Fatal{Err: fmt.Errorf("send: read chunk %d of %s:%s: %w", id, e.Root, e.Path, err)}
	}
	sum := sha256.Sum256(payload)
	c.dataMu[k].Lock()
	defer c.dataMu[k].Unlock()
	return wire.WriteChunk(c.data[k], id, payload, sum)
}
