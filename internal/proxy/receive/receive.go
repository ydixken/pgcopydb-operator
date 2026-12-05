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

// Package receive is the head of the receiving side. It takes the chunk
// stream of the sender and fans it out to every writer. A chunk counts as
// done only when every writer has answered that it is durable.
package receive

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	maxRounds      = 5
	maxVerifyLoops = 3
	dialTimeout    = 10 * time.Second

	// The message types of the conversation. Some also name a progress step.
	msgHello         = "hello"
	msgError         = "error"
	msgManifest      = "manifest"
	msgReady         = "ready"
	msgSent          = "sent"
	msgAck           = "ack"
	msgReceived      = "received"
	msgVerify        = "verify"
	msgVerified      = "verified"
	msgAttestRequest = "attest-request"
	msgAttest        = "attest"
	msgCommit        = "commit"
	msgCommitted     = "committed"
	msgDone          = "done"
	msgOpen          = "open"
	msgBegin         = "begin"
)

// Config describes one receiving head.
type Config struct {
	Link     link.Link
	Keys     *session.Peer
	Session  string
	Writers  []string // addresses, at least 1
	Facts    map[string]string
	Compare  func(senderFacts map[string]string) error
	Progress func(wire.Progress)
	RetryFor time.Duration
	// Heartbeat is how often every connection carries a byte of this side. 0: wire.DefaultHeartbeat.
	// The writers take the same interval.
	Heartbeat time.Duration
}

// Run copies until every writer is committed. An error that is not a
// *wire.Fatal starts a new attempt until RetryFor has passed.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Link == nil || cfg.Keys == nil {
		return errors.New("receive: Link and Keys are required")
	}
	if err := session.ValidID(cfg.Session); err != nil {
		return err
	}
	if len(cfg.Writers) == 0 {
		return errors.New("receive: at least one writer is required")
	}
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = wire.DefaultHeartbeat
	}
	// The interval travels in milliseconds.
	if cfg.Heartbeat < time.Millisecond {
		return fmt.Errorf("receive: heartbeat interval %s, want 0 for the default or at least 1ms", cfg.Heartbeat)
	}
	start, backoff := time.Now(), 500*time.Millisecond
	for attempt := 1; ; attempt++ {
		err := runAttempt(ctx, cfg, attempt)
		_, fatal := errors.AsType[*wire.Fatal](err)
		if err == nil || fatal || ctx.Err() != nil || time.Since(start) >= cfg.RetryFor {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 5*time.Second)
	}
}

type writer struct {
	addr string
	ctl  net.Conn
	in   chan *wire.Envelope // the answers on ctl
	data []net.Conn          // index is the channel number minus one
	// dataMu is per data connection: a chunk frame is three writes, and no heartbeat may come between them.
	dataMu []sync.Mutex
	// What the writer has verified in the running verification. head.mu guards both.
	checked, checkedBytes uint64
}

// answers counts what the writers still owe for the frames of one chunk id.
// It counts per writer, so two answers of one writer never stand in for another.
type answers struct {
	owed   []int // by index in head.writers
	left   int
	failed bool
}

type head struct {
	cfg     Config
	attempt int
	ctx     context.Context
	cancel  context.CancelCauseFunc
	wg      sync.WaitGroup

	ctl net.Conn            // control channel of the sender
	in  chan *wire.Envelope // its messages, so an error of the sender is seen at any time
	// How long the sender and a writer may send nothing on a connection, in nanoseconds.
	// The hello of the sender sets the first, the interval of this head sets the second.
	senderSilent, writerSilent atomic.Int64
	// ctlMu keeps an ack batch and the message that follows it in order.
	ctlMu      sync.Mutex
	progressMu sync.Mutex
	m          *manifest.Manifest
	writers    []*writer     // the writers that are not committed, fixed before streaming closes
	streaming  chan struct{} // closed when every writer connection of the data channels is open
	wake       chan struct{} // tells the acker that batch has grown

	mu        sync.Mutex
	cond      *sync.Cond
	closed    bool
	conns     []io.Closer
	pending   map[uint64]*answers
	frames    uint64 // frames taken from the sender in this round
	failed    map[uint64]struct{}
	batch     []uint64 // acknowledged by every writer, not yet told to the sender
	done      map[uint64]struct{}
	bytesDone uint64
	// While verifying is set, the reports of the step verify count what every writer has verified.
	verifying             bool
	checked, checkedBytes uint64
}

func runAttempt(ctx context.Context, cfg Config, attempt int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	h := &head{
		cfg: cfg, attempt: attempt, ctx: ctx, cancel: cancel,
		in:        make(chan *wire.Envelope),
		streaming: make(chan struct{}),
		wake:      make(chan struct{}, 1),
		pending:   map[uint64]*answers{},
		failed:    map[uint64]struct{}{},
	}
	h.cond = sync.NewCond(&h.mu)
	h.writerSilent.Store(int64(wire.Silence(cfg.Heartbeat)))
	// Closing the connections is what ends a blocked read or write.
	stop := context.AfterFunc(ctx, h.closeAll)
	err := h.run()
	cause := context.Cause(ctx)
	cancel(nil)
	stop()
	h.closeAll()
	h.wg.Wait()
	if _, fatal := errors.AsType[*wire.Fatal](err); err != nil && cause != nil && !fatal {
		return cause
	}
	return err
}

func (h *head) closeAll() {
	h.mu.Lock()
	conns := h.conns
	h.closed, h.conns = true, nil
	h.cond.Broadcast()
	h.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (h *head) track(c io.Closer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		_ = c.Close()
		return
	}
	h.conns = append(h.conns, c)
}

// fatal tells the sender why the copy ends, so it does not retry in vain.
func (h *head) fatal(err error) error {
	_ = h.send(&wire.Envelope{Type: msgError, Error: err.Error()})
	return &wire.Fatal{Err: err}
}

func (h *head) send(e *wire.Envelope) error {
	h.ctlMu.Lock()
	defer h.ctlMu.Unlock()
	return wire.WriteMessage(h.ctl, e)
}

func (h *head) recv(want string) (*wire.Envelope, error) {
	select {
	case e := <-h.in:
		if e.Type != want {
			return nil, h.fatal(fmt.Errorf("receive: sender sent %q, want %q", e.Type, want))
		}
		return e, nil
	case <-h.ctx.Done():
		return nil, context.Cause(h.ctx)
	}
}

// beat sends a heartbeat every interval, so no connection of the attempt is
// idle in the direction away from the head.
func (h *head) beat(send func() error) {
	h.wg.Go(func() { wire.Beat(h.ctx, h.cfg.Heartbeat, send) })
}

// readControl is the only reader of the sender's control channel.
func (h *head) readControl() {
	for {
		e, err := wire.ReadMessage(h.ctl)
		if err != nil {
			h.cancel(fmt.Errorf("receive: control channel: %w", err))
			return
		}
		switch e.Type {
		case wire.TypeHeartbeat:
			continue
		case msgHello:
			// Set here, so the read of the next message has the limit.
			if every, ok := e.Interval(); ok {
				h.senderSilent.Store(int64(wire.Silence(every)))
			}
		case msgError:
			h.cancel(&wire.Fatal{Err: fmt.Errorf("receive: sender: %s", e.Error)})
			return
		}
		select {
		case h.in <- e:
		case <-h.ctx.Done():
			return
		}
	}
}

func (h *head) report(step string) {
	if h.cfg.Progress == nil {
		return
	}
	p := wire.Progress{Role: "receiver", Step: step, Attempt: h.attempt}
	h.progressMu.Lock()
	defer h.progressMu.Unlock()
	h.mu.Lock()
	if h.m != nil {
		p.ChunksTotal, p.BytesTotal = h.m.NumChunks(), h.m.TotalBytes()
		p.ChunksDone, p.BytesDone = uint64(len(h.done)), h.bytesDone
		p.SystemIdentifier = h.m.Identity[manifest.IdentitySystemIdentifier]
		p.ClusterState = h.m.Identity[manifest.IdentityClusterState]
	}
	// A report of a heartbeat that comes after its verification has ended would step back.
	late := step == msgVerify && !h.verifying
	if step == msgVerify {
		p.ChunksDone, p.BytesDone = h.checked, h.checkedBytes
	}
	h.mu.Unlock()
	if !late {
		h.cfg.Progress(p)
	}
}

// setDone keeps the progress counters in step with the acknowledged set. The caller holds mu.
func (h *head) setDone(id uint64, done bool) {
	length, err := h.locate(id)
	if _, was := h.done[id]; was == done || err != nil {
		return
	}
	if done {
		h.done[id] = struct{}{}
		h.bytesDone += length
	} else {
		delete(h.done, id)
		h.bytesDone -= length
	}
}

func (h *head) locate(id uint64) (length uint64, err error) {
	_, _, n, err := h.m.Locate(id)
	return uint64(n), err
}

func (h *head) run() error {
	raw, err := h.cfg.Link.Open(h.ctx, 0)
	if err != nil {
		return err
	}
	ctl := tls.Server(raw, h.cfg.Keys.ServerTLS("sender", h.cfg.Session))
	h.track(ctl)
	if err := ctl.HandshakeContext(h.ctx); err != nil {
		return err
	}
	h.ctl = wire.Guard{Conn: ctl, Limit: &h.senderSilent}
	h.wg.Go(h.readControl)

	hello, err := h.recv(msgHello)
	if err != nil {
		return err
	}
	if hello.Session != h.cfg.Session {
		return h.fatal(fmt.Errorf("receive: sender is in session %q, want %q", hello.Session, h.cfg.Session))
	}
	if hello.Channels < 1 || hello.Channels > math.MaxUint16 {
		return h.fatal(fmt.Errorf("receive: sender asks for %d data channels", hello.Channels))
	}
	if _, ok := hello.Interval(); !ok {
		return h.fatal(errors.New("receive: the sender names no heartbeat interval, so it has another version: " +
			"the send Job and the receive Job must run the same version of the operator"))
	}
	answer := &wire.Envelope{Type: msgHello, Session: h.cfg.Session, Facts: h.cfg.Facts, Heartbeat: h.cfg.Heartbeat.Milliseconds()}
	if err := h.send(answer); err != nil {
		return err
	}
	// A sender without heartbeats would take this message for a step of the conversation, so it starts here.
	h.beat(func() error { return h.send(&wire.Envelope{Type: wire.TypeHeartbeat}) })
	if h.cfg.Compare != nil {
		if err := h.cfg.Compare(hello.Facts); err != nil {
			return h.fatal(err)
		}
	}
	// The channels pair now, because a sender may wait for all of them before it goes on.
	for k := 1; k <= hello.Channels; k++ {
		h.wg.Go(func() { h.forward(k) })
	}

	msg, err := h.recv(msgManifest)
	if err != nil {
		return err
	}
	if msg.Manifest == nil {
		return h.fatal(errors.New("receive: manifest message without a manifest"))
	}
	if err := msg.Manifest.Validate(); err != nil {
		return h.fatal(err)
	}
	h.mu.Lock()
	h.m = msg.Manifest
	h.mu.Unlock()

	ready, err := h.begin(hello.Channels)
	if err != nil {
		return err
	}
	if len(h.writers) == 0 {
		if err := h.send(&wire.Envelope{Type: msgReady, Committed: true}); err != nil {
			return err
		}
		return h.finish()
	}
	h.wg.Go(h.acker)
	close(h.streaming)
	if err := h.send(&wire.Envelope{Type: msgReady, Chunks: ready}); err != nil {
		return err
	}
	h.report(msgReady)

	if err := h.copyAndVerify(); err != nil {
		return err
	}

	h.report(msgAttest)
	if err := h.send(&wire.Envelope{Type: msgAttestRequest}); err != nil {
		return err
	}
	attest, err := h.recv(msgAttest)
	if err != nil {
		return err
	}
	if !attest.OK || attest.Error != "" {
		return &wire.Fatal{Err: fmt.Errorf("receive: sender refused to attest: %s", attest.Error)}
	}

	h.report(msgCommit)
	if _, err := h.askAll(&wire.Envelope{Type: msgCommit}, msgCommitted); err != nil {
		return err
	}
	return h.finish()
}

func (h *head) finish() error {
	if err := h.send(&wire.Envelope{Type: msgDone}); err != nil {
		return err
	}
	h.report(msgDone)
	return nil
}

// begin opens every writer and returns the chunk ids that all of them hold.
// A committed writer may already run its database, so it gets nothing more.
func (h *head) begin(channels int) ([]uint64, error) {
	for _, addr := range h.cfg.Writers {
		ctl, err := h.dial(addr, 0)
		if err != nil {
			return nil, err
		}
		w := &writer{addr: addr, ctl: ctl, in: make(chan *wire.Envelope), dataMu: make([]sync.Mutex, channels)}
		h.writers = append(h.writers, w)
		h.wg.Go(func() { h.readWriter(w) })
		h.beat(func() error { return wire.WriteMessage(ctl, &wire.Envelope{Type: wire.TypeHeartbeat}) })
	}
	answers, err := h.askAll(&wire.Envelope{Type: msgBegin, Manifest: h.m}, msgReady)
	if err != nil {
		return nil, err
	}
	var open []*writer
	var held map[uint64]struct{}
	for i, a := range answers {
		if _, ok := a.Interval(); !ok {
			return nil, h.fatal(fmt.Errorf("receive: writer %s names no heartbeat interval, so it has another version: "+
				"the receive Job and the writer Jobs must run the same version of the operator", h.writers[i].addr))
		}
		if a.Committed {
			continue
		}
		open = append(open, h.writers[i])
		// A set per writer: an id that one writer names twice must not stand in for another writer.
		set := make(map[uint64]struct{}, len(a.Chunks))
		for _, id := range a.Chunks {
			set[id] = struct{}{}
		}
		if held == nil {
			held = set
			continue
		}
		maps.DeleteFunc(held, func(id uint64, _ struct{}) bool {
			_, ok := set[id]
			return !ok
		})
	}
	h.writers = open
	// The data connections come after begin, so the writer knows the manifest at the first frame.
	for i, w := range open {
		for k := 1; k <= channels; k++ {
			conn, err := h.dial(w.addr, k)
			if err != nil {
				return nil, err
			}
			w.data = append(w.data, conn)
			h.wg.Go(func() { h.readAcks(i, w, conn) })
			h.beat(func() error {
				w.dataMu[k-1].Lock()
				defer w.dataMu[k-1].Unlock()
				return wire.WriteChunk(conn, wire.HeartbeatID, nil, [sha256.Size]byte{})
			})
		}
	}
	h.mu.Lock()
	h.done = map[uint64]struct{}{}
	for id := range held {
		h.setDone(id, true)
	}
	ready := slices.Sorted(maps.Keys(h.done))
	h.mu.Unlock()
	return ready, nil
}

func (h *head) dial(addr string, channel int) (net.Conn, error) {
	d := tls.Dialer{
		NetDialer: &net.Dialer{Timeout: dialTimeout},
		Config:    h.cfg.Keys.ClientTLS("writer", h.cfg.Session),
	}
	conn, err := d.DialContext(h.ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("receive: writer %s: %w", addr, err)
	}
	h.track(conn)
	open := &wire.Envelope{Type: msgOpen, Session: h.cfg.Session, Channel: channel, Heartbeat: h.cfg.Heartbeat.Milliseconds()}
	if err := wire.WriteMessage(conn, open); err != nil {
		return nil, fmt.Errorf("receive: writer %s: %w", addr, err)
	}
	return wire.Guard{Conn: conn, Limit: &h.writerSilent}, nil
}

// readWriter is the only reader of the control connection of one writer. It
// takes the heartbeats at any time, so a writer never waits for the head to read.
func (h *head) readWriter(w *writer) {
	for {
		e, err := wire.ReadMessage(w.ctl)
		if err != nil {
			h.cancel(fmt.Errorf("receive: writer %s: %w", w.addr, err))
			return
		}
		if e.Type == wire.TypeHeartbeat {
			h.noteVerified(w, e)
			continue
		}
		select {
		case w.in <- e:
		case <-h.ctx.Done():
			return
		}
	}
}

// noteVerified takes the verification progress out of a heartbeat and reports
// when the slowest writer has moved.
func (h *head) noteVerified(w *writer, e *wire.Envelope) {
	h.mu.Lock()
	moved := false
	if h.verifying {
		w.checked, w.checkedBytes = max(w.checked, e.Count), max(w.checkedBytes, e.Bytes)
		chunks, bytes := w.checked, w.checkedBytes
		for _, other := range h.writers {
			chunks, bytes = min(chunks, other.checked), min(bytes, other.checkedBytes)
		}
		moved = chunks > h.checked
		h.checked, h.checkedBytes = max(h.checked, chunks), max(h.checkedBytes, bytes)
	}
	h.mu.Unlock()
	if moved {
		h.report(msgVerify)
	}
}

// askAll sends one request to every writer first, so they work at the same time.
func (h *head) askAll(req *wire.Envelope, want string) ([]*wire.Envelope, error) {
	for _, w := range h.writers {
		if err := wire.WriteMessage(w.ctl, req); err != nil {
			return nil, fmt.Errorf("receive: writer %s: %w", w.addr, err)
		}
	}
	answers := make([]*wire.Envelope, 0, len(h.writers))
	for _, w := range h.writers {
		var a *wire.Envelope
		select {
		case a = <-w.in:
		case <-h.ctx.Done():
			return nil, context.Cause(h.ctx)
		}
		switch {
		case a.Type == msgError:
			return nil, h.fatal(fmt.Errorf("receive: writer %s: %s", w.addr, a.Error))
		case a.Type != want:
			return nil, h.fatal(fmt.Errorf("receive: writer %s sent %q, want %q", w.addr, a.Type, want))
		}
		answers = append(answers, a)
	}
	return answers, nil
}

// copyAndVerify runs the rounds until every writer has verified every chunk.
func (h *head) copyAndVerify() error {
	for round, loop := 1, 1; ; round++ {
		sent, err := h.recv(msgSent)
		if err != nil {
			return err
		}
		failed, err := h.awaitRound(sent.Count)
		if err != nil {
			return err
		}
		if err := h.flushAcks(); err != nil {
			return err
		}
		if len(failed) > 0 {
			if round == maxRounds {
				return h.fatal(fmt.Errorf("receive: %d chunks still fail after %d rounds", len(failed), maxRounds))
			}
			if err := h.send(&wire.Envelope{Type: msgReceived, Chunks: failed}); err != nil {
				return err
			}
			continue
		}
		if err := h.send(&wire.Envelope{Type: msgReceived, OK: true}); err != nil {
			return err
		}

		bad, err := h.verify()
		if err != nil {
			return err
		}
		if len(bad) == 0 {
			return h.send(&wire.Envelope{Type: msgVerified, OK: true})
		}
		if loop == maxVerifyLoops {
			return h.fatal(fmt.Errorf("receive: %d chunks still fail the verification after %d loops", len(bad), maxVerifyLoops))
		}
		if err := h.send(&wire.Envelope{Type: msgVerified, Chunks: bad}); err != nil {
			return err
		}
		round, loop = 0, loop+1
	}
}

// awaitRound blocks until count frames went out and every writer answered each of them.
func (h *head) awaitRound(count uint64) ([]uint64, error) {
	h.mu.Lock()
	for (h.frames < count || len(h.pending) > 0) && h.ctx.Err() == nil {
		h.cond.Wait()
	}
	frames, failed := h.frames, slices.Sorted(maps.Keys(h.failed))
	h.frames = 0
	clear(h.failed)
	h.mu.Unlock()
	if err := context.Cause(h.ctx); err != nil {
		return nil, err
	}
	if frames != count {
		return nil, h.fatal(fmt.Errorf("receive: sender announced %d frames and sent %d", count, frames))
	}
	return failed, nil
}

// verify returns the ids that any writer found bad or missing.
func (h *head) verify() ([]uint64, error) {
	h.setVerifying(true)
	h.report(msgVerify)
	answers, err := h.askAll(&wire.Envelope{Type: msgVerify}, msgVerified)
	h.setVerifying(false)
	if err != nil {
		return nil, err
	}
	bad := map[uint64]struct{}{}
	for i, a := range answers {
		if !a.OK && len(a.Chunks) == 0 {
			return nil, h.fatal(fmt.Errorf("receive: writer %s failed the verification and named no chunk", h.writers[i].addr))
		}
		for _, id := range a.Chunks {
			bad[id] = struct{}{}
		}
	}
	h.mu.Lock()
	for id := range bad {
		h.setDone(id, false)
	}
	h.mu.Unlock()
	return slices.Sorted(maps.Keys(bad)), nil
}

// setVerifying starts and ends the time in which the reports count verified
// chunks. Every verification counts from zero.
func (h *head) setVerifying(on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.verifying, h.checked, h.checkedBytes = on, 0, 0
	for _, w := range h.writers {
		w.checked, w.checkedBytes = 0, 0
	}
}

// forward takes the frames of one sender channel and writes each to the same
// channel of every writer. The writes block, so a slow writer slows the sender.
func (h *head) forward(channel int) {
	raw, err := h.cfg.Link.Open(h.ctx, uint16(channel))
	if err != nil {
		h.cancel(fmt.Errorf("receive: data channel %d: %w", channel, err))
		return
	}
	secure := tls.Server(raw, h.cfg.Keys.ServerTLS("sender", h.cfg.Session))
	h.track(secure)
	if err := secure.HandshakeContext(h.ctx); err != nil {
		h.cancel(fmt.Errorf("receive: data channel %d: %w", channel, err))
		return
	}
	conn := wire.Guard{Conn: secure, Limit: &h.senderSilent}
	// Nothing else goes back to the sender on a data channel.
	h.beat(func() error { return wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK) })
	var buf []byte
	for {
		// The read starts before the writers are open, so the heartbeats of the sender do not pile up.
		id, payload, sum, err := wire.ReadChunk(conn, buf)
		if err == io.EOF {
			// The sender closed the channel between two frames. The control channel tells why.
			return
		}
		if err != nil {
			h.cancel(fmt.Errorf("receive: data channel %d: %w", channel, err))
			return
		}
		buf = payload
		if id == wire.HeartbeatID {
			continue
		}
		select {
		case <-h.streaming:
		case <-h.ctx.Done():
			return
		}
		if length, err := h.locate(id); err != nil || length != uint64(len(payload)) {
			h.cancel(h.fatal(fmt.Errorf("receive: frame of chunk %d with %d bytes does not fit the manifest", id, len(payload))))
			return
		}
		// The answers are owed before the first writer can give one.
		h.mu.Lock()
		a := h.pending[id]
		if a == nil {
			a = &answers{owed: make([]int, len(h.writers))}
			h.pending[id] = a
		}
		for i := range a.owed {
			a.owed[i]++
		}
		a.left += len(h.writers)
		h.frames++
		h.mu.Unlock()
		for _, w := range h.writers {
			w.dataMu[channel-1].Lock()
			err := wire.WriteChunk(w.data[channel-1], id, payload, sum)
			w.dataMu[channel-1].Unlock()
			if err != nil {
				h.cancel(fmt.Errorf("receive: writer %s: %w", w.addr, err))
				return
			}
		}
	}
}

// readAcks takes the answers of one writer on one data connection.
func (h *head) readAcks(i int, w *writer, conn net.Conn) {
	for {
		id, status, err := wire.ReadAck(conn)
		if err != nil {
			h.cancel(fmt.Errorf("receive: writer %s: %w", w.addr, err))
			return
		}
		if id == wire.HeartbeatID {
			continue
		}
		h.mu.Lock()
		a := h.pending[id]
		if a == nil || a.owed[i] == 0 {
			h.mu.Unlock()
			h.cancel(h.fatal(fmt.Errorf("receive: writer %s answered for chunk %d, which is not on its way to it", w.addr, id)))
			return
		}
		a.owed[i]--
		a.left--
		if status != wire.AckOK {
			a.failed = true
		}
		if a.left == 0 {
			delete(h.pending, id)
			if a.failed {
				h.failed[id] = struct{}{}
			} else {
				h.batch = append(h.batch, id)
				select {
				case h.wake <- struct{}{}:
				default:
				}
			}
			h.setDone(id, !a.failed)
			h.cond.Broadcast()
		}
		h.mu.Unlock()
	}
}

// acker tells the sender what is done while the frames still arrive. It is
// apart from readAcks, so a sender that reads slowly does not hold the writers.
func (h *head) acker() {
	for {
		select {
		case <-h.wake:
			if err := h.flushAcks(); err != nil {
				h.cancel(fmt.Errorf("receive: control channel: %w", err))
				return
			}
		case <-h.ctx.Done():
			return
		}
	}
}

func (h *head) flushAcks() error {
	h.ctlMu.Lock()
	defer h.ctlMu.Unlock()
	h.mu.Lock()
	ids := h.batch
	h.batch = nil
	h.mu.Unlock()
	if len(ids) == 0 {
		return nil
	}
	if err := wire.WriteMessage(h.ctl, &wire.Envelope{Type: msgAck, Chunks: ids}); err != nil {
		return err
	}
	h.report("copy")
	return nil
}
