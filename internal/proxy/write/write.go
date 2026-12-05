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

// Package write is the writer role of proxy mode. A writer owns the volumes of
// one target instance: it writes the chunks the head forwards, keeps the record
// of what is durable, verifies the copy and commits it.
package write

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	handshakeTimeout = 10 * time.Second

	msgOpen      = "open"
	msgBegin     = "begin"
	msgReady     = "ready"
	msgVerify    = "verify"
	msgVerified  = "verified"
	msgCommit    = "commit"
	msgCommitted = "committed"
	msgError     = "error"

	stepBegin  = msgBegin
	stepWrite  = "write"
	stepVerify = msgVerify
	stepCommit = msgCommit
)

// Config describes one writer.
type Config struct {
	Listen  string
	Keys    *session.Peer // loaded with role "writer"
	Session string
	// The mount of the data volume and the PostgreSQL directory in it.
	PGDataVolume, PGDataDirectory string
	// The same for the WAL volume. Both are empty when the WAL goes to pg_wal in the data directory.
	PGWALVolume, PGWALDirectory string

	Progress func(wire.Progress)
	// VerifyPace runs before the verification reads a chunk. A test makes the verification slow with it.
	VerifyPace func()
}

// head is one control connection. cancel ends everything it is doing.
type head struct {
	cancel context.CancelFunc
	// heartbeat is the interval that the head named, in milliseconds. The ready answer names it again.
	heartbeat int64
}

// Writer serves the head of one session.
type Writer struct {
	cfg Config
	ln  net.Listener
	tls *tls.Config
	vol volumes

	headMu sync.Mutex
	head   *head // the control connection that ran the last begin
	begins int

	// begin, verify and commit hold mu alone, chunk writes share it.
	mu  sync.RWMutex
	cur *target
	// verifying is the target of the running verification. A heartbeat reads it without mu, which verify holds.
	verifying atomic.Pointer[target]
}

// New opens the volumes and binds the listener. Every later file access goes
// through os.Root, so no path of a manifest and no symlink leaves a volume.
func New(cfg Config) (*Writer, error) {
	if cfg.Keys == nil {
		return nil, errors.New("write: no key material")
	}
	if err := session.ValidID(cfg.Session); err != nil {
		return nil, err
	}
	if cfg.PGDataVolume == "" || cfg.PGDataDirectory == "" || (cfg.PGWALVolume == "") != (cfg.PGWALDirectory == "") {
		return nil, errors.New("write: the data volume needs its directory, and a WAL volume comes with its directory or not at all")
	}
	w := &Writer{cfg: cfg, tls: cfg.Keys.ServerTLS("receiver", cfg.Session)}
	w.vol.dataDir, w.vol.walDir = filepath.ToSlash(cfg.PGDataDirectory), filepath.ToSlash(cfg.PGWALDirectory)
	var err error
	if w.vol.data, err = os.OpenRoot(cfg.PGDataVolume); err != nil {
		return nil, err
	}
	if cfg.PGWALVolume != "" {
		if w.vol.wal, err = os.OpenRoot(cfg.PGWALVolume); err != nil {
			return nil, errors.Join(err, w.close())
		}
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, errors.Join(err, w.close())
	}
	w.ln = ln
	return w, nil
}

// Addr is the bound address.
func (w *Writer) Addr() net.Addr { return w.ln.Addr() }

func (w *Writer) close() error {
	var errs []error
	if w.cur != nil {
		errs = append(errs, w.cur.log.Close())
		w.cur = nil
	}
	errs = append(errs, w.vol.data.Close())
	if w.vol.wal != nil {
		errs = append(errs, w.vol.wal.Close())
	}
	return errors.Join(errs...)
}

// Run serves until the context ends. It returns after the last connection is
// done, so no write is in flight when the caller goes on.
func (w *Writer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var conns sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { _ = w.ln.Close() })
	defer func() {
		cancel()
		conns.Wait()
		stop()
		_ = w.ln.Close()
		_ = w.close()
	}()
	for {
		conn, err := w.ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		conns.Go(func() { w.serve(ctx, conn) })
	}
}

// serve runs one connection of the head. Only the head holds a certificate
// that the TLS config accepts.
func (w *Writer) serve(ctx context.Context, raw net.Conn) {
	ctx, cancel := context.WithCancel(ctx)
	// Closing is what interrupts a blocked read, at the end of Run and on a newer begin.
	context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer cancel()
	if err := raw.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return
	}
	conn := tls.Server(raw, w.tls)
	if err := conn.HandshakeContext(ctx); err != nil {
		return
	}
	open, err := wire.ReadMessage(conn)
	if err != nil || open.Type != msgOpen || open.Channel < 0 {
		return
	}
	every, beats := open.Interval()
	refusal := ""
	switch {
	case open.Session != w.cfg.Session:
		refusal = "write: this writer serves another session"
	case !beats:
		refusal = "write: the head names no heartbeat interval, so it has another version: " +
			"the receive Job and the writer Jobs must run the same version of the operator"
	}
	if refusal != "" {
		// A data connection carries acknowledgements only, so it gets no message.
		if open.Channel == 0 {
			_ = wire.WriteMessage(conn, &wire.Envelope{Type: msgError, Error: refusal})
		}
		return
	}
	if err := raw.SetDeadline(time.Time{}); err != nil {
		return
	}
	var silent atomic.Int64
	silent.Store(int64(wire.Silence(every)))
	guarded := wire.Guard{Conn: conn, Limit: &silent}
	beat := func() error { return wire.WriteAck(conn, wire.HeartbeatID, wire.AckOK) }
	if open.Channel == 0 {
		beat = func() error { return wire.WriteMessage(conn, w.heartbeat()) }
	}
	// The heartbeats go on while this connection works on a request, which can take long.
	var side sync.WaitGroup
	side.Go(func() { wire.Beat(ctx, every, beat) })
	defer func() {
		cancel()
		side.Wait()
	}()
	if open.Channel == 0 {
		requests := make(chan *wire.Envelope)
		side.Go(func() { readRequests(ctx, guarded, requests) })
		w.control(ctx, &head{cancel, open.Heartbeat}, conn, requests)
		return
	}
	w.data(guarded)
}

// readRequests reads the control connection while a request is at work. A
// verification can take hours, and the heartbeats of the head must not fill
// the buffers of the connection in that time.
func readRequests(ctx context.Context, conn net.Conn, requests chan<- *wire.Envelope) {
	defer close(requests)
	for {
		in, err := wire.ReadMessage(conn)
		if err != nil {
			return
		}
		if in.Type == wire.TypeHeartbeat {
			continue
		}
		select {
		case requests <- in:
		case <-ctx.Done():
			return
		}
	}
}

// heartbeat is the heartbeat of a control connection. During a verification
// it tells the head how far this writer is.
func (w *Writer) heartbeat() *wire.Envelope {
	e := &wire.Envelope{Type: wire.TypeHeartbeat}
	if t := w.verifying.Load(); t != nil {
		e.Count, e.Bytes = t.checked.Load(), t.checkedBytes.Load()
	}
	return e
}

func (w *Writer) control(ctx context.Context, h *head, conn net.Conn, requests <-chan *wire.Envelope) {
	for in := range requests {
		var out *wire.Envelope
		var err error
		switch in.Type {
		case msgBegin:
			out, err = w.begin(ctx, h, in.Manifest)
		case msgVerify, msgCommit:
			out, err = w.finish(ctx, h, in.Type)
		default:
			err = fmt.Errorf("write: unexpected message %q", in.Type)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			out = &wire.Envelope{Type: msgError, Error: err.Error()}
		}
		if wire.WriteMessage(conn, out) != nil {
			return
		}
	}
}

// begin makes h the head in charge and reads the state of the target from
// disk again, so the answer never rests on what an earlier head left in memory.
func (w *Writer) begin(ctx context.Context, h *head, m *manifest.Manifest) (*wire.Envelope, error) {
	if m == nil {
		return nil, errors.New("write: begin without a manifest")
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	w.headMu.Lock()
	if w.head != nil && w.head != h {
		w.head.cancel()
	}
	w.head = h
	w.begins++
	attempt := w.begins
	w.headMu.Unlock()

	w.mu.Lock()
	defer w.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w.cur != nil {
		_ = w.cur.log.Close()
		w.cur = nil
	}
	t, err := openTarget(w.vol, m)
	if err != nil {
		return nil, err
	}
	t.progress, t.attempt, t.pace = w.cfg.Progress, attempt, w.cfg.VerifyPace
	w.cur = t
	t.report(stepBegin, 0)
	return &wire.Envelope{Type: msgReady, Chunks: slices.Sorted(maps.Keys(t.acked)), Committed: t.committed, Heartbeat: h.heartbeat}, nil
}

// finish runs verify or commit for the head in charge.
func (w *Writer) finish(ctx context.Context, h *head, step string) (*wire.Envelope, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.headMu.Lock()
	inCharge := w.head == h
	w.headMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t := w.cur
	if !inCharge || t == nil {
		return nil, fmt.Errorf("write: %s without a begin on this connection", step)
	}
	if step == msgVerify {
		w.verifying.Store(t)
		defer w.verifying.Store(nil)
		bad, err := t.verify(ctx)
		if err != nil {
			return nil, err
		}
		return &wire.Envelope{Type: msgVerified, OK: len(bad) == 0, Chunks: bad}, nil
	}
	if !t.verified.Load() {
		return nil, errors.New("write: commit needs a verify without findings first")
	}
	if err := t.commit(); err != nil {
		// Some held files may have moved. The next begin puts them back, nothing else may run.
		_ = t.log.Close()
		w.cur = nil
		return nil, err
	}
	return &wire.Envelope{Type: msgCommitted}, nil
}

// data answers every chunk frame with an Ack. A connection belongs to the copy
// of its first frame and ends when a begin replaces that copy, so a frame of
// an old attempt never lands in a new copy.
func (w *Writer) data(conn net.Conn) {
	var bound *target
	var buf []byte
	for {
		id, payload, sum, err := wire.ReadChunk(conn, buf)
		if err != nil {
			return
		}
		buf = payload
		if id == wire.HeartbeatID {
			continue
		}
		status, ok := w.store(&bound, id, payload, sum)
		if !ok || wire.WriteAck(conn, id, status) != nil {
			return
		}
	}
}

func (w *Writer) store(bound **target, id uint64, payload []byte, sum [32]byte) (status byte, ok bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	t := w.cur
	if *bound != nil && *bound != t {
		return 0, false
	}
	if t == nil {
		return wire.AckWriteFail, true
	}
	*bound = t
	return t.store(id, payload, sum), true
}
