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

package link

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testSession = "move-01"
	testTimeout = 5 * time.Second
)

var testKey = bytes.Repeat([]byte{0x33}, 32)

func newLink(t *testing.T, mode, address string) Link {
	t.Helper()
	l, err := New(Config{Mode: mode, Address: address, Session: testSession, Role: wire.RoleSender, Key: testKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return l
}

// relayDial is the fake relay of a listening peer: it dials and runs the client preamble.
func relayDial(t *testing.T, l Link, session string, role wire.Role, channel uint16) (net.Conn, error) {
	t.Helper()
	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, wire.ClientHandshake(conn, testKey, wire.Hello{Session: session, Role: role, Channel: channel}, testTimeout)
}

func mustRelayDial(t *testing.T, l Link, channel uint16) net.Conn {
	t.Helper()
	conn, err := relayDial(t, l, testSession, wire.RoleRelay, channel)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func mustSendPaired(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := wire.SendPaired(conn); err != nil {
		t.Fatal(err)
	}
}

// wantClosed proves that the link closed its end of a relay connection.
func wantClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read = %d, %v, want a closed connection", n, err)
	}
}

func wantNoOpen(t *testing.T, l Link, channel uint16) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if conn, err := l.Open(ctx, channel); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Open = %v, %v, want %v", conn, err, context.DeadlineExceeded)
	}
}

func mustOpen(t *testing.T, l Link, channel uint16) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	conn, err := l.Open(ctx, channel)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func wantBytes(t *testing.T, conn net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	if err := conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != want {
		t.Fatalf("read %q, %v, want %q", got, err, want)
	}
}

func TestNewRejects(t *testing.T) {
	good := Config{Mode: "dial", Address: "127.0.0.1:1", Session: testSession, Role: wire.RoleReceiver, Key: testKey}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Config){
		"unknown mode":   func(c *Config) { c.Mode = "both" },
		"relay role":     func(c *Config) { c.Role = wire.RoleRelay },
		"short key":      func(c *Config) { c.Key = testKey[:31] },
		"empty session":  func(c *Config) { c.Session = "" },
		"long session":   func(c *Config) { c.Session = string(bytes.Repeat([]byte("a"), 33)) },
		"unbindable":     func(c *Config) { c.Mode, c.Address = "listen", "127.0.0.1" },
		"listen as role": func(c *Config) { c.Mode, c.Address, c.Role = "listen", "127.0.0.1:0", 0 },
	} {
		cfg := good
		change(&cfg)
		if l, err := New(cfg); err == nil {
			_ = l.Close()
			t.Errorf("%s: New accepted the configuration", name)
		}
	}
}

func TestDialMode(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	hello := make(chan wire.Hello, 1)
	go func() {
		// The fake relay: authenticate the peer, pair it, then echo. A failure here fails Open.
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close() //nolint:errcheck
		h, err := wire.ServerHandshake(conn, func(session string) ([]byte, bool) {
			return testKey, session == testSession
		}, testTimeout)
		if err != nil || wire.SendPaired(conn) != nil {
			return
		}
		hello <- h
		_, _ = io.Copy(conn, conn)
	}()

	l := newLink(t, "dial", ln.Addr().String())
	if l.Addr() != nil {
		t.Fatalf("Addr = %v, want nil in dial mode", l.Addr())
	}
	conn := mustOpen(t, l, 2)
	if got, want := <-hello, (wire.Hello{Session: testSession, Role: wire.RoleSender, Channel: 2}); got != want {
		t.Fatalf("relay saw %+v, want %+v", got, want)
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	wantBytes(t, conn, "ping")
}

func TestDialModeFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	go func() {
		// A relay that holds another key.
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close() //nolint:errcheck
		_, _ = wire.ServerHandshake(conn, func(string) ([]byte, bool) {
			return bytes.Repeat([]byte{0x44}, 32), true
		}, testTimeout)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if conn, err := newLink(t, "dial", ln.Addr().String()).Open(ctx, 0); err == nil || ctx.Err() != nil {
		t.Fatalf("Open = %v, %v, want a handshake error", conn, err)
	}
}

func TestListenMode(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")
	relay := mustRelayDial(t, l, 3)

	// Authenticated is not enough: the channel exists only once the relay has paired it.
	wantNoOpen(t, l, 3)
	mustSendPaired(t, relay)
	if _, err := relay.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	wantNoOpen(t, l, 4)
	conn := mustOpen(t, l, 3)
	wantBytes(t, conn, "hi")
	if _, err := conn.Write([]byte("yo")); err != nil {
		t.Fatal(err)
	}
	wantBytes(t, relay, "yo")

	// A channel is handed out once.
	wantNoOpen(t, l, 3)
}

func TestListenModeWaitingOpen(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")
	opened := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		conn, err := l.Open(ctx, 1)
		if err == nil {
			err = conn.Close()
		}
		opened <- err
	}()
	mustSendPaired(t, mustRelayDial(t, l, 1))
	if err := <-opened; err != nil {
		t.Fatalf("Open that waited for the relay: %v", err)
	}
}

func TestListenModeRejects(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")

	if _, err := relayDial(t, l, "other", wire.RoleRelay, 1); err == nil {
		t.Fatal("the link accepted another session")
	}

	// The role is known only after the preamble, so the link closes instead of rejecting.
	for _, role := range []wire.Role{wire.RoleSender, wire.RoleReceiver} {
		conn, err := relayDial(t, l, testSession, role, 1)
		if err != nil {
			t.Fatal(err)
		}
		wantClosed(t, conn)
	}
	wantNoOpen(t, l, 1)
}

func TestListenModeReplacesUnclaimed(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")

	paired := mustRelayDial(t, l, 1)
	mustSendPaired(t, paired)
	waiting := mustRelayDial(t, l, 1)
	wantClosed(t, paired)
	newest := mustRelayDial(t, l, 1)
	wantClosed(t, waiting)

	wantNoOpen(t, l, 1)
	mustSendPaired(t, newest)
	if _, err := newest.Write([]byte("new")); err != nil {
		t.Fatal(err)
	}
	wantBytes(t, mustOpen(t, l, 1), "new")

	// A claimed connection belongs to its caller and survives a newer one.
	claimed := mustRelayDial(t, l, 2)
	mustSendPaired(t, claimed)
	conn := mustOpen(t, l, 2)
	mustSendPaired(t, mustRelayDial(t, l, 2))
	if _, err := claimed.Write([]byte("old")); err != nil {
		t.Fatal(err)
	}
	wantBytes(t, conn, "old")
}

func TestListenModeCapsUnauthenticated(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")
	silent := make([]net.Conn, maxUnauthenticated)
	for i := range silent {
		conn, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close() //nolint:errcheck
		silent[i] = conn
		// The challenge proves that this connection holds one of the tokens.
		wantBytes(t, conn, wire.Magic)
	}

	extra, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close() //nolint:errcheck
	if err := extra.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if n, err := extra.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("connection over the cap read %d, %v, want no challenge yet", n, err)
	}

	if err := silent[0].Close(); err != nil {
		t.Fatal(err)
	}
	err = wire.ClientHandshake(extra, testKey, wire.Hello{Session: testSession, Role: wire.RoleRelay, Channel: 1}, testTimeout)
	if err != nil {
		t.Fatalf("handshake after a token came free: %v", err)
	}
	mustSendPaired(t, extra)
	mustOpen(t, l, 1)
}

func TestOpenReturnsWhenContextEnds(t *testing.T) {
	t.Run("listen", func(t *testing.T) {
		l := newLink(t, "listen", "127.0.0.1:0")
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(100*time.Millisecond, cancel)
		if conn, err := l.Open(ctx, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("Open = %v, %v, want %v", conn, err, context.Canceled)
		}
	})
	t.Run("dial", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close() //nolint:errcheck
		authenticated := make(chan struct{})
		closed := make(chan error, 1)
		go func() {
			// A relay that authenticates the peer and then never pairs it.
			conn, err := ln.Accept()
			if err != nil {
				closed <- err
				return
			}
			defer conn.Close() //nolint:errcheck
			if _, err := wire.ServerHandshake(conn, func(string) ([]byte, bool) { return testKey, true }, testTimeout); err != nil {
				closed <- err
				return
			}
			close(authenticated)
			_, err = conn.Read(make([]byte, 1))
			closed <- err
		}()

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-authenticated
			cancel()
		}()
		start := time.Now()
		conn, err := newLink(t, "dial", ln.Addr().String()).Open(ctx, 0)
		if !errors.Is(err, context.Canceled) || time.Since(start) > testTimeout {
			t.Fatalf("Open = %v, %v after %v, want %v", conn, err, time.Since(start), context.Canceled)
		}
		// Open must not leave the connection behind. The relay sees an end or a reset,
		// which depends on whether the peer had read the whole preamble.
		select {
		case err := <-closed:
			if err == nil {
				t.Fatal("relay read a byte, want a closed connection")
			}
		case <-time.After(testTimeout):
			t.Fatal("Open left its connection open")
		}
	})
}

func TestCloseListen(t *testing.T) {
	l := newLink(t, "listen", "127.0.0.1:0")
	unclaimed := mustRelayDial(t, l, 1)
	mustSendPaired(t, unclaimed)
	waiting := mustRelayDial(t, l, 2)
	silent, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close() //nolint:errcheck
	wantBytes(t, silent, wire.Magic)
	if _, err := io.CopyN(io.Discard, silent, 32); err != nil {
		t.Fatalf("rest of the challenge: %v", err)
	}
	claimed := mustRelayDial(t, l, 3)
	mustSendPaired(t, claimed)
	conn := mustOpen(t, l, 3)

	opened := make(chan error, 1)
	go func() {
		_, err := l.Open(context.Background(), 9)
		opened <- err
	}()
	time.Sleep(50 * time.Millisecond)
	for range 2 {
		if err := l.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	if err := <-opened; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Open on a closed link = %v, want %v", err, net.ErrClosed)
	}
	for _, c := range []net.Conn{unclaimed, waiting, silent} {
		wantClosed(t, c)
	}
	if c, err := net.DialTimeout("tcp", l.Addr().String(), time.Second); err == nil {
		_ = c.Close()
		t.Fatal("the listener still accepts after Close")
	}

	// Close leaves a claimed connection to its caller.
	if _, err := claimed.Write([]byte("up")); err != nil {
		t.Fatal(err)
	}
	wantBytes(t, conn, "up")
}
