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

// Package link opens the channels between a peer and the relay, by dialing the
// relay or by listening for it. A channel it returns has passed the preamble
// and is paired; the caller runs TLS on it.
package link

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	handshakeTimeout   = 10 * time.Second
	maxUnauthenticated = 64
	minKey             = 32
	maxSession         = 32
)

// Config describes how one peer reaches the relay.
type Config struct {
	Mode    string // "dial" or "listen"
	Address string // dial: the relay address. listen: the address to bind, for example ":5432"
	Session string
	Role    wire.Role // RoleSender or RoleReceiver
	Key     []byte    // relay key
}

// Link hands out paired channels to the relay.
type Link interface {
	Open(ctx context.Context, channel uint16) (net.Conn, error)
	Addr() net.Addr // listen mode: the bound address. dial mode: nil
	Close() error
}

// New checks the configuration. In listen mode it also binds and starts to accept.
func New(cfg Config) (Link, error) {
	if cfg.Role != wire.RoleSender && cfg.Role != wire.RoleReceiver {
		return nil, fmt.Errorf("link: role %d is neither sender nor receiver", cfg.Role)
	}
	if len(cfg.Key) < minKey {
		return nil, fmt.Errorf("link: relay key shorter than %d bytes", minKey)
	}
	if len(cfg.Session) == 0 || len(cfg.Session) > maxSession {
		return nil, fmt.Errorf("link: session must have 1 to %d bytes", maxSession)
	}
	switch cfg.Mode {
	case "dial":
		return dialLink{cfg}, nil
	case "listen":
		ln, err := net.Listen("tcp", cfg.Address)
		if err != nil {
			return nil, err
		}
		l := &listenLink{
			cfg:     cfg,
			ln:      ln,
			sem:     make(chan struct{}, maxUnauthenticated),
			done:    make(chan struct{}),
			pending: map[net.Conn]struct{}{},
			slots:   map[uint16]*slot{},
			changed: make(chan struct{}),
		}
		l.wg.Go(l.accept)
		return l, nil
	}
	return nil, fmt.Errorf("link: mode %q is neither dial nor listen", cfg.Mode)
}

type dialLink struct{ cfg Config }

func (dialLink) Addr() net.Addr { return nil }
func (dialLink) Close() error   { return nil }

func (d dialLink) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", d.cfg.Address)
	if err != nil {
		return nil, err
	}
	// The wait for the paired byte has no deadline, so the context ends it by closing.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	err = wire.ClientHandshake(conn, d.cfg.Key, wire.Hello{Session: d.cfg.Session, Role: d.cfg.Role, Channel: channel}, handshakeTimeout)
	if err == nil {
		err = wire.AwaitPaired(conn)
	}
	if !stop() {
		return nil, ctx.Err()
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// slot is the newest authenticated connection of one channel that no Open has taken.
type slot struct {
	conn   net.Conn
	paired bool
}

type listenLink struct {
	cfg  Config
	ln   net.Listener
	sem  chan struct{} // one token per connection that has not passed the preamble
	done chan struct{} // closed by Close
	wg   sync.WaitGroup

	mu      sync.Mutex
	closed  bool
	pending map[net.Conn]struct{} // every accepted connection that no Open has taken
	slots   map[uint16]*slot
	changed chan struct{} // closed and replaced when a slot becomes paired
}

func (l *listenLink) Addr() net.Addr { return l.ln.Addr() }

func (l *listenLink) Open(ctx context.Context, channel uint16) (net.Conn, error) {
	for {
		l.mu.Lock()
		s, changed := l.slots[channel], l.changed
		if s != nil && s.paired {
			delete(l.slots, channel)
			delete(l.pending, s.conn)
			l.mu.Unlock()
			return s.conn, nil
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.done:
			return nil, net.ErrClosed
		case <-changed:
		}
	}
}

// Close stops the listener and closes every connection that no Open has taken.
func (l *listenLink) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.done)
	err := l.ln.Close()
	for conn := range l.pending {
		_ = conn.Close()
	}
	l.mu.Unlock()
	l.wg.Wait()
	return err
}

func (l *listenLink) accept() {
	for {
		// Taking the token first leaves the connections over the cap in the kernel backlog.
		select {
		case l.sem <- struct{}{}:
		case <-l.done:
			return
		}
		conn, err := l.ln.Accept()
		if err != nil {
			<-l.sem
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// For example out of file descriptors: wait, do not spin.
			select {
			case <-time.After(100 * time.Millisecond):
			case <-l.done:
				return
			}
			continue
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			<-l.sem
			_ = conn.Close()
			return
		}
		l.pending[conn] = struct{}{}
		l.mu.Unlock()
		l.wg.Go(func() { l.serve(conn) })
	}
}

// serve authenticates one connection from the relay and parks it until Open takes it.
func (l *listenLink) serve(conn net.Conn) {
	h, err := wire.ServerHandshake(conn, func(session string) ([]byte, bool) {
		return l.cfg.Key, session == l.cfg.Session
	}, handshakeTimeout)
	<-l.sem
	if err != nil || h.Role != wire.RoleRelay {
		l.drop(conn)
		return
	}

	s := &slot{conn: conn}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	// A relay that connects again has given up the older connection of this channel.
	if old := l.slots[h.Channel]; old != nil {
		delete(l.pending, old.conn)
		_ = old.conn.Close()
	}
	l.slots[h.Channel] = s
	l.mu.Unlock()

	err = wire.AwaitPaired(conn)
	l.mu.Lock()
	switch current := l.slots[h.Channel] == s; {
	case current && err == nil:
		s.paired = true
		close(l.changed)
		l.changed = make(chan struct{})
	case current:
		delete(l.slots, h.Channel)
	}
	l.mu.Unlock()
	if err != nil {
		l.drop(conn)
	}
}

// drop closes a connection that will never reach Open.
func (l *listenLink) drop(conn net.Conn) {
	l.mu.Lock()
	delete(l.pending, conn)
	l.mu.Unlock()
	_ = conn.Close()
}
