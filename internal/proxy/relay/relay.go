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

// Package relay pairs the channels of a sender and a receiver and forwards
// their bytes. It holds only the relay key of a session, so it can pair and
// count, and can never read what it forwards.
package relay

import (
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	handshakeTimeout   = 10 * time.Second
	maxUnauthenticated = 64
	copyChunk          = 32 << 20
	minBackoff         = 200 * time.Millisecond
	maxBackoff         = 2 * time.Second
	minKey             = 32
	// Every channel is a goroutine and, on a dialing leg, a standing connection.
	maxChannels = 256

	modeListen = "listen"
	modeDial   = "dial"

	sender   = 0
	receiver = 1
)

// Leg says how the relay reaches one peer of a session.
type Leg struct {
	Mode    string `json:"mode"` // "listen": the peer dials the relay. "dial": the relay dials Address
	Address string `json:"address,omitempty"`
}

// Session is one sender and one receiver that the relay pairs.
type Session struct {
	ID       string
	Key      []byte
	Sender   Leg
	Receiver Leg
	Channels int // data channels. The relay serves channels 0..Channels
}

// Config is what a relay starts with. Sessions may also come later, through Register.
type Config struct {
	Listen     string // bound when set. A listening leg needs it
	JournalDir string // optional
	Sessions   []Session
}

// Status is the state of one session.
type Status struct {
	Paired          int    `json:"paired"`   // channels spliced right now
	Pairings        uint64 `json:"pairings"` // pairings since the session was registered
	BytesToReceiver uint64 `json:"bytesToReceiver"`
	BytesToSender   uint64 `json:"bytesToSender"`
}

// Relay pairs and forwards the channels of its sessions.
type Relay struct {
	journalDir string
	ln         *net.TCPListener // nil when nothing listens
	sem        chan struct{}    // one token per connection that has not passed the preamble
	// copyN is io.CopyN. It is a field so a test can see what the forwarding passes to it.
	copyN func(dst io.Writer, src io.Reader, n int64) (int64, error)

	mu         sync.Mutex
	running    bool // Run has started, so a new session starts at once
	stopped    bool
	sessions   map[string]*sess
	journalErr error // the first one. Run returns it

	adminMu sync.Mutex // serializes the admin requests that change specs
	specs   map[string]spec
}

// slot is the state of one channel of a session, indexed by side.
type slot struct {
	waiting [2]*net.TCPConn // the newest connection of a listening leg that is in no pair
	active  [2]*net.TCPConn // the pair that forwards right now
	arrived chan struct{}   // wakes the channel loop when waiting changes
}

type sess struct {
	Session
	relay *Relay

	journalMu sync.Mutex
	journal   *os.File // nil without a journal directory

	paired     atomic.Int64
	pairings   atomic.Uint64
	toReceiver atomic.Uint64
	toSender   atomic.Uint64

	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
	cancel context.CancelFunc // nil until the session has started
	slots  []slot
}

// New binds the listener and registers the sessions of the configuration.
func New(cfg Config) (*Relay, error) {
	r := &Relay{
		journalDir: cfg.JournalDir,
		sem:        make(chan struct{}, maxUnauthenticated),
		copyN:      io.CopyN,
		sessions:   map[string]*sess{},
		specs:      map[string]spec{},
	}
	if cfg.JournalDir != "" {
		if err := os.MkdirAll(cfg.JournalDir, 0o700); err != nil {
			return nil, err
		}
	}
	if cfg.Listen != "" {
		ln, err := net.Listen("tcp", cfg.Listen)
		if err != nil {
			return nil, err
		}
		tcp, ok := ln.(*net.TCPListener)
		if !ok {
			return nil, errors.Join(fmt.Errorf("relay: %s is not a TCP listener", cfg.Listen), ln.Close())
		}
		r.ln = tcp
	}
	for i, s := range cfg.Sessions {
		err := r.Register(s)
		// Register would take a repeated id as a replacement, and in a file that is a mistake.
		if err == nil && len(r.sessions) != i+1 {
			err = fmt.Errorf("relay: session %q is repeated in the configuration", s.ID)
		}
		if err != nil {
			return nil, errors.Join(err, r.close())
		}
	}
	return r, nil
}

// Addr is the bound address, or nil when nothing listens.
func (r *Relay) Addr() net.Addr {
	if r.ln == nil {
		return nil
	}
	return r.ln.Addr()
}

// Run serves until the context ends, then closes every pair. It returns the
// first journal error, because the journal is the only record of a pairing.
func (r *Relay) Run(ctx context.Context) error {
	r.mu.Lock()
	if r.running || r.stopped {
		r.mu.Unlock()
		return errors.New("relay: Run was called before")
	}
	r.running = true
	for _, s := range r.sessions {
		s.start()
	}
	r.mu.Unlock()

	var wg sync.WaitGroup
	if r.ln != nil {
		wg.Go(func() { r.accept(ctx, &wg) })
	}
	<-ctx.Done()
	err := r.close()
	wg.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	return errors.Join(err, r.journalErr)
}

// close stops the listener and every session, and refuses later registrations.
func (r *Relay) close() error {
	r.mu.Lock()
	r.stopped = true
	sessions := r.sessions
	r.sessions = map[string]*sess{}
	r.mu.Unlock()
	var err error
	if r.ln != nil {
		err = r.ln.Close()
	}
	for _, s := range sessions {
		s.stop()
	}
	return err
}

// Status reports a session. An unknown session has the zero Status.
func (r *Relay) Status(id string) Status {
	s := r.lookup(id)
	if s == nil {
		return Status{}
	}
	return Status{
		Paired:          int(s.paired.Load()),
		Pairings:        s.pairings.Load(),
		BytesToReceiver: s.toReceiver.Load(),
		BytesToSender:   s.toSender.Load(),
	}
}

func (r *Relay) lookup(id string) *sess {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[id]
}

// Register adds a session. The same session again changes nothing. A changed
// session replaces the old one, closes its pairs and starts its counters at zero.
func (r *Relay) Register(s Session) error {
	if err := r.check(s); err != nil {
		return err
	}
	s.Key = append([]byte(nil), s.Key...)
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return errors.New("relay: stopped")
	}
	old := r.sessions[s.ID]
	if old != nil && old.Sender == s.Sender && old.Receiver == s.Receiver && old.Channels == s.Channels && hmac.Equal(old.Key, s.Key) {
		r.mu.Unlock()
		return nil
	}
	// With a shared key a peer of one session would pass the preamble of the other.
	for id, other := range r.sessions {
		if id != s.ID && hmac.Equal(other.Key, s.Key) {
			r.mu.Unlock()
			return fmt.Errorf("relay: session %q has the relay key of another session", s.ID)
		}
	}
	n := &sess{Session: s, relay: r, slots: make([]slot, s.Channels+1)}
	for i := range n.slots {
		n.slots[i].arrived = make(chan struct{}, 1)
	}
	if r.journalDir != "" {
		f, err := os.OpenFile(filepath.Join(r.journalDir, s.ID+".journal"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			r.mu.Unlock()
			return err
		}
		n.journal = f
	}
	r.sessions[s.ID] = n
	if r.running {
		n.start()
	}
	r.mu.Unlock()
	if old != nil {
		old.stop()
	}
	return nil
}

func (r *Relay) check(s Session) error {
	if err := session.ValidID(s.ID); err != nil {
		return err
	}
	if len(s.Key) < minKey {
		return fmt.Errorf("relay: session %q: relay key shorter than %d bytes", s.ID, minKey)
	}
	if s.Channels < 1 || s.Channels > maxChannels {
		return fmt.Errorf("relay: session %q: channels must be 1 to %d, got %d", s.ID, maxChannels, s.Channels)
	}
	for name, leg := range map[string]Leg{"sender": s.Sender, "receiver": s.Receiver} {
		switch leg.Mode {
		case modeListen:
			if r.ln == nil {
				return fmt.Errorf("relay: session %q: the %s leg listens, but the relay has no listen address", s.ID, name)
			}
		case modeDial:
			if _, _, err := net.SplitHostPort(leg.Address); err != nil {
				return fmt.Errorf("relay: session %q: %s leg: %w", s.ID, name, err)
			}
		default:
			return fmt.Errorf("relay: session %q: %s leg: mode %q is neither dial nor listen", s.ID, name, leg.Mode)
		}
	}
	return nil
}

// Unregister closes the pairs of a session and rejects its later connections.
// It does not touch sessions.json: only the admin endpoint writes that file.
func (r *Relay) Unregister(id string) {
	r.mu.Lock()
	s := r.sessions[id]
	delete(r.sessions, id)
	r.mu.Unlock()
	if s != nil {
		s.stop()
	}
}

func (r *Relay) noteJournal(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.journalErr == nil {
		r.journalErr = err
	}
}

func (r *Relay) accept(ctx context.Context, wg *sync.WaitGroup) {
	for {
		// Taking the token first leaves the connections over the cap in the kernel backlog.
		select {
		case r.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		conn, err := r.ln.AcceptTCP()
		if err != nil {
			<-r.sem
			// For example out of file descriptors: wait, do not spin.
			if errors.Is(err, net.ErrClosed) || !sleep(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		wg.Go(func() { r.admit(ctx, conn) })
	}
}

// admit authenticates one connection of a peer and hands it to its session.
func (r *Relay) admit(ctx context.Context, conn *net.TCPConn) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	var s *sess
	h, err := wire.ServerHandshake(conn, func(id string) ([]byte, bool) {
		if s = r.lookup(id); s == nil {
			return nil, false
		}
		return s.Key, true
	}, handshakeTimeout)
	<-r.sem
	stop()
	if err != nil || !s.deliver(h, conn) {
		_ = conn.Close()
	}
}

// start runs one loop per channel. The caller holds the relay lock, so a
// session starts at most once and never after stop.
func (s *sess) start() {
	ctx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	for ch := range s.slots {
		s.wg.Go(func() { s.serve(ctx, uint16(ch)) })
	}
}

// stop closes every connection of the session and waits for its loops.
func (s *sess) stop() {
	s.mu.Lock()
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	for i := range s.slots {
		closeAll(s.slots[i].waiting)
		closeAll(s.slots[i].active)
	}
	s.mu.Unlock()
	s.wg.Wait()
	if s.journal != nil {
		s.relay.noteJournal(s.journal.Close())
	}
}

// deliver parks an authenticated connection of a listening leg. It reports
// false when the session has no use for the connection.
func (s *sess) deliver(h wire.Hello, conn *net.TCPConn) bool {
	side, leg := sender, s.Sender
	switch h.Role {
	case wire.RoleSender:
	case wire.RoleReceiver:
		side, leg = receiver, s.Receiver
	default:
		return false
	}
	if leg.Mode != modeListen || int(h.Channel) >= len(s.slots) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	sl := &s.slots[h.Channel]
	// A peer that connects again has given up its older connection, so that one and its pair go.
	if sl.waiting[side] != nil {
		_ = sl.waiting[side].Close()
	}
	if sl.active[side] != nil {
		closeAll(sl.active)
	}
	sl.waiting[side] = conn
	select {
	case sl.arrived <- struct{}{}:
	default:
	}
	return true
}

// serve pairs one channel again and again until the session stops.
func (s *sess) serve(ctx context.Context, ch uint16) {
	wait := minBackoff
	for {
		pair, err := s.obtain(ctx, ch)
		if err != nil {
			return
		}
		began := time.Now()
		s.forward(ch, pair)
		// A pair that breaks at once must not turn into a storm of new connections.
		if time.Since(began) >= maxBackoff {
			wait = minBackoff
			continue
		}
		if !sleep(ctx, wait) {
			return
		}
		wait = min(2*wait, maxBackoff)
	}
}

// obtain returns both halves of a channel. The listening legs come first,
// because a dialed connection would go stale while it waits for a peer.
func (s *sess) obtain(ctx context.Context, ch uint16) (pair [2]*net.TCPConn, err error) {
	legs := [2]Leg{s.Sender, s.Receiver}
	sl := &s.slots[ch]
	for {
		s.mu.Lock()
		ready := true
		for side, leg := range legs {
			ready = ready && (leg.Mode != modeListen || sl.waiting[side] != nil)
		}
		s.mu.Unlock()
		if ready && ctx.Err() == nil {
			break
		}
		select {
		case <-ctx.Done():
			return pair, ctx.Err()
		case <-sl.arrived:
		}
	}
	defer func() {
		if err != nil {
			closeAll(pair)
		}
	}()
	for side, leg := range legs {
		if leg.Mode == modeDial {
			if pair[side], err = s.dial(ctx, leg.Address, ch); err != nil {
				return pair, err
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return pair, net.ErrClosed
	}
	// Only this loop empties a waiting place, so it still holds the newest connection.
	for side, leg := range legs {
		if leg.Mode == modeListen {
			pair[side], sl.waiting[side] = sl.waiting[side], nil
		}
	}
	sl.active = pair
	return pair, nil
}

// dial connects to a listening peer and retries until it has passed the preamble.
func (s *sess) dial(ctx context.Context, address string, ch uint16) (*net.TCPConn, error) {
	for wait := minBackoff; ; wait = min(2*wait, maxBackoff) {
		conn, err := s.dialOnce(ctx, address, ch)
		if err == nil {
			return conn, nil
		}
		if !sleep(ctx, wait) {
			return nil, ctx.Err()
		}
	}
}

func (s *sess) dialOnce(ctx context.Context, address string, ch uint16) (*net.TCPConn, error) {
	d := net.Dialer{Timeout: handshakeTimeout}
	c, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	conn, ok := c.(*net.TCPConn)
	if !ok {
		return nil, errors.Join(fmt.Errorf("relay: %s is not a TCP connection", address), c.Close())
	}
	// The handshake has its own deadline, but a stopped session must not wait for it.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	err = wire.ClientHandshake(conn, s.Key, wire.Hello{Session: s.ID, Role: wire.RoleRelay, Channel: ch}, handshakeTimeout)
	if !stop() {
		return nil, ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// forward confirms the pair to both peers and copies until either side ends.
func (s *sess) forward(ch uint16, pair [2]*net.TCPConn) {
	defer func() {
		closeAll(pair)
		s.mu.Lock()
		s.slots[ch].active = [2]*net.TCPConn{}
		s.mu.Unlock()
	}()
	for _, conn := range pair {
		if err := wire.SendPaired(conn); err != nil {
			return
		}
	}
	s.pairings.Add(1)
	s.paired.Add(1)
	s.record("paired", ch, 0, 0)
	var toReceiver, toSender uint64
	var wg sync.WaitGroup
	wg.Go(func() {
		toReceiver = s.relay.pump(pair[receiver], pair[sender], &s.toReceiver)
		closeAll(pair)
	})
	wg.Go(func() {
		toSender = s.relay.pump(pair[sender], pair[receiver], &s.toSender)
		closeAll(pair)
	})
	wg.Wait()
	s.paired.Add(-1)
	s.record("closed", ch, toReceiver, toSender)
}

// pump copies one direction. Both arguments reach copyN as they are, so the
// kernel can splice from one socket to the other.
func (r *Relay) pump(dst, src *net.TCPConn, total *atomic.Uint64) (sent uint64) {
	for {
		n, err := r.copyN(dst, src, copyChunk)
		total.Add(uint64(n))
		sent += uint64(n)
		if err != nil {
			return sent
		}
	}
}

type journalLine struct {
	Time            time.Time `json:"time"`
	Event           string    `json:"event"` // "paired" or "closed"
	Channel         uint16    `json:"channel"`
	BytesToReceiver uint64    `json:"bytesToReceiver,omitempty"`
	BytesToSender   uint64    `json:"bytesToSender,omitempty"`
}

// record appends one line to the journal of the session and syncs it.
func (s *sess) record(event string, ch uint16, toReceiver, toSender uint64) {
	if s.journal == nil {
		return
	}
	line, err := json.Marshal(journalLine{time.Now().UTC(), event, ch, toReceiver, toSender})
	if err == nil {
		s.journalMu.Lock()
		if _, err = s.journal.Write(append(line, '\n')); err == nil {
			err = s.journal.Sync()
		}
		s.journalMu.Unlock()
	}
	s.relay.noteJournal(err)
}

// closeAll ignores the errors: a connection may be closed from both ends of a pair.
func closeAll(conns [2]*net.TCPConn) {
	for _, conn := range conns {
		if conn != nil {
			_ = conn.Close()
		}
	}
}

// sleep reports false when the context ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
