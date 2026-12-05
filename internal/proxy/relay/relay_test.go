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

package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/link"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testID      = "move-01"
	testTimeout = 5 * time.Second
	loopback    = "127.0.0.1:0"
)

func keyOf(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

var testKey = keyOf(0x33)

// run starts the relay and returns a function that stops it and checks what Run returned.
func run(t *testing.T, r *Relay) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var once sync.Once
	var result error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case result = <-done:
			case <-time.After(testTimeout):
				result = errors.New("Run did not return")
			}
		})
		return result
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return stop
}

func start(t *testing.T, cfg Config) *Relay {
	t.Helper()
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	run(t, r)
	return r
}

func peer(t *testing.T, cfg link.Config) link.Link {
	t.Helper()
	l, err := link.New(cfg)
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

// dialPeer is a peer of a listening leg: it dials the relay.
func dialPeer(t *testing.T, r *Relay, id string, role wire.Role, key []byte) link.Link {
	t.Helper()
	return peer(t, link.Config{Mode: "dial", Address: r.Addr().String(), Session: id, Role: role, Key: key})
}

// listenPeer is a peer of a dialing leg: the relay dials it.
func listenPeer(t *testing.T, role wire.Role) link.Link {
	t.Helper()
	return peer(t, link.Config{Mode: "listen", Address: loopback, Session: testID, Role: role, Key: testKey})
}

// setup runs a relay with one session of two data channels and makes both peers.
// The modes are those of the relay legs.
func setup(t *testing.T, senderMode, receiverMode string) (r *Relay, snd, rcv link.Link) {
	t.Helper()
	s := Session{ID: testID, Key: testKey, Channels: 2, Sender: Leg{Mode: senderMode}, Receiver: Leg{Mode: receiverMode}}
	// A peer that the relay dials must exist first, and must outlive the relay.
	if senderMode == modeDial {
		snd = listenPeer(t, wire.RoleSender)
		s.Sender.Address = snd.Addr().String()
	}
	if receiverMode == modeDial {
		rcv = listenPeer(t, wire.RoleReceiver)
		s.Receiver.Address = rcv.Addr().String()
	}
	r = start(t, Config{Listen: loopback, Sessions: []Session{s}})
	if senderMode == modeListen {
		snd = dialPeer(t, r, testID, wire.RoleSender, testKey)
	}
	if receiverMode == modeListen {
		rcv = dialPeer(t, r, testID, wire.RoleReceiver, testKey)
	}
	return r, snd, rcv
}

func tryOpen(l link.Link, channel uint16) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	return l.Open(ctx, channel)
}

func open(t *testing.T, l link.Link, channel uint16) net.Conn {
	t.Helper()
	conn, err := tryOpen(l, channel)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// openPair opens both halves at once, because a dialing peer waits for the other half.
func openPair(t *testing.T, snd, rcv link.Link, channel uint16) (a, b net.Conn) {
	t.Helper()
	var errA, errB error
	var wg sync.WaitGroup
	wg.Go(func() { a, errA = tryOpen(snd, channel) })
	wg.Go(func() { b, errB = tryOpen(rcv, channel) })
	wg.Wait()
	for _, conn := range []net.Conn{a, b} {
		if conn != nil {
			t.Cleanup(func() { _ = conn.Close() })
		}
	}
	if err := errors.Join(errA, errB); err != nil {
		t.Fatalf("open channel %d: %v", channel, err)
	}
	return a, b
}

// transfer proves that n random bytes arrive unchanged from one end at the other.
func transfer(dst, src net.Conn, n int) error {
	want := make([]byte, n)
	if _, err := rand.Read(want); err != nil {
		return err
	}
	written := make(chan error, 1)
	go func() {
		_, err := src.Write(want)
		written <- err
	}()
	got := make([]byte, n)
	if err := dst.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		return err
	}
	if _, err := io.ReadFull(dst, got); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return errors.New("the bytes changed on the way")
	}
	return <-written
}

// tryExchange sends toB bytes from a to b and toA bytes back, both at the same time.
func tryExchange(a, b net.Conn, toB, toA int) error {
	var errB, errA error
	var wg sync.WaitGroup
	wg.Go(func() { errB = transfer(b, a, toB) })
	wg.Go(func() { errA = transfer(a, b, toA) })
	wg.Wait()
	return errors.Join(errB, errA)
}

func exchange(t *testing.T, a, b net.Conn, toB, toA int) {
	t.Helper()
	if err := tryExchange(a, b, toB, toA); err != nil {
		t.Fatal(err)
	}
}

// openLater starts an Open that can only end when the other half arrives.
// The returned function waits for it.
func openLater(t *testing.T, l link.Link, channel uint16) (wait func() net.Conn) {
	t.Helper()
	var conn net.Conn
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err = tryOpen(l, channel)
	}()
	return func() net.Conn {
		t.Helper()
		<-done
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
}

// wantClosed proves that the relay closed its end of a connection.
func wantClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read = %d, %v, want a closed connection", n, err)
	}
}

// wantRejected proves that the relay refuses the preamble of a peer.
func wantRejected(t *testing.T, l link.Link) {
	t.Helper()
	conn, err := tryOpen(l, 0)
	if err == nil {
		_ = conn.Close()
		t.Fatal("Open passed, want a rejected preamble")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Open = %v, want a rejected preamble", err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func wantStatus(t *testing.T, r *Relay, id string, want Status) {
	t.Helper()
	eventually(t, fmt.Sprintf("status %+v, have %+v", want, r.Status(id)), func() bool { return r.Status(id) == want })
}

func TestPairsInEveryDirection(t *testing.T) {
	for _, tc := range []struct{ name, sender, receiver string }{
		{"both legs listen", modeListen, modeListen},
		{"both legs dial", modeDial, modeDial},
		{"only the sender leg listens", modeListen, modeDial},
		{"only the receiver leg listens", modeDial, modeListen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, snd, rcv := setup(t, tc.sender, tc.receiver)
			for channel := range uint16(3) {
				a, b := openPair(t, snd, rcv, channel)
				exchange(t, a, b, 1<<20, 300_000)
			}
			wantStatus(t, r, testID, Status{Paired: 3, Pairings: 3})
		})
	}
}

func TestWrongKeyIsRejected(t *testing.T) {
	r, _, _ := setup(t, modeListen, modeListen)
	wantRejected(t, dialPeer(t, r, testID, wire.RoleSender, keyOf(0x44)))
	wantRejected(t, dialPeer(t, r, "move-02", wire.RoleSender, testKey))
	if got := r.Status(testID); got != (Status{}) {
		t.Fatalf("status = %+v, want nothing paired", got)
	}
}

func TestConnectionsWithoutUseAreClosed(t *testing.T) {
	sndPeer := listenPeer(t, wire.RoleSender)
	r := start(t, Config{Listen: loopback, Sessions: []Session{{
		ID: testID, Key: testKey, Channels: 1,
		Sender: Leg{Mode: modeDial, Address: sndPeer.Addr().String()}, Receiver: Leg{Mode: modeListen},
	}}})
	for name, h := range map[string]wire.Hello{
		"a leg that the relay dials": {Session: testID, Role: wire.RoleSender, Channel: 0},
		"a channel beyond the last":  {Session: testID, Role: wire.RoleReceiver, Channel: 2},
		"a relay as the peer":        {Session: testID, Role: wire.RoleRelay, Channel: 0},
		"a role that does not exist": {Session: testID, Role: 9, Channel: 0},
	} {
		conn, err := net.Dial("tcp", r.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		if err := wire.ClientHandshake(conn, testKey, h, testTimeout); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		wantClosed(t, conn)
	}
}

func TestNewerConnectionReplacesThePair(t *testing.T) {
	r, snd, rcv := setup(t, modeListen, modeListen)
	a1, b1 := openPair(t, snd, rcv, 1)
	exchange(t, a1, b1, 1000, 1000)

	second := openLater(t, snd, 1)
	wantClosed(t, a1)
	wantClosed(t, b1)
	b2 := open(t, rcv, 1)
	a2 := second()
	exchange(t, a2, b2, 1000, 1000)
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 2, BytesToReceiver: 1000, BytesToSender: 1000})
}

func TestNewerWaitingConnectionReplacesTheOlder(t *testing.T) {
	r, snd, rcv := setup(t, modeListen, modeListen)
	older, err := net.Dial("tcp", r.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = older.Close() })
	if err := wire.ClientHandshake(older, testKey, wire.Hello{Session: testID, Role: wire.RoleSender, Channel: 2}, testTimeout); err != nil {
		t.Fatal(err)
	}
	// The receiver comes last, or it could pair with the older connection first.
	newer := openLater(t, snd, 2)
	wantClosed(t, older)
	b := open(t, rcv, 2)
	exchange(t, newer(), b, 1000, 1000)
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 1})
}

func TestChannelPairsAgainAfterAClose(t *testing.T) {
	for _, mode := range []string{modeListen, modeDial} {
		t.Run(mode, func(t *testing.T) {
			r, snd, rcv := setup(t, mode, mode)
			a, b := openPair(t, snd, rcv, 0)
			exchange(t, a, b, 1000, 1000)
			if err := a.Close(); err != nil {
				t.Fatal(err)
			}
			wantClosed(t, b)
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			a, b = openPair(t, snd, rcv, 0)
			exchange(t, a, b, 1000, 1000)
			if got := r.Status(testID).Pairings; got < 2 {
				t.Fatalf("pairings = %d, want at least 2", got)
			}
		})
	}
}

func TestStatusCounts(t *testing.T) {
	r, snd, rcv := setup(t, modeListen, modeListen)
	if got := r.Status("unknown"); got != (Status{}) {
		t.Fatalf("status of an unknown session = %+v", got)
	}
	a0, b0 := openPair(t, snd, rcv, 0)
	a1, b1 := openPair(t, snd, rcv, 1)
	wantStatus(t, r, testID, Status{Paired: 2, Pairings: 2})
	exchange(t, a0, b0, 3000, 500)
	exchange(t, a1, b1, 70_000, 0)
	// The counters move when a copy call returns, so the pairs must end first.
	for _, conn := range []net.Conn{a0, b1} {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	wantClosed(t, b0)
	wantClosed(t, a1)
	wantStatus(t, r, testID, Status{Pairings: 2, BytesToReceiver: 73_000, BytesToSender: 500})
}

func TestJournalHasALinePerPairingAndClose(t *testing.T) {
	dir := t.TempDir()
	s := Session{ID: testID, Key: testKey, Channels: 2, Sender: Leg{Mode: modeListen}, Receiver: Leg{Mode: modeListen}}
	r, err := New(Config{Listen: loopback, JournalDir: dir, Sessions: []Session{s}})
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, r)
	snd := dialPeer(t, r, testID, wire.RoleSender, testKey)
	rcv := dialPeer(t, r, testID, wire.RoleReceiver, testKey)
	a0, b0 := openPair(t, snd, rcv, 0)
	exchange(t, a0, b0, 3000, 500)
	a2, b2 := openPair(t, snd, rcv, 2)
	wantStatus(t, r, testID, Status{Paired: 2, Pairings: 2})
	if err := a0.Close(); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, b0)
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 2, BytesToReceiver: 3000, BytesToSender: 500})
	// Stopping the relay closes the pair of channel 2.
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, a2)
	wantClosed(t, b2)

	f, err := os.Open(filepath.Join(dir, testID+".journal"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var got []string
	for lines := bufio.NewScanner(f); lines.Scan(); {
		var line journalLine
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			t.Fatalf("journal line %q: %v", lines.Text(), err)
		}
		if line.Time.IsZero() {
			t.Fatalf("journal line %q has no time", lines.Text())
		}
		got = append(got, fmt.Sprintf("%s %d %d %d", line.Event, line.Channel, line.BytesToReceiver, line.BytesToSender))
	}
	// The channels write on their own, so only the set of lines is fixed.
	slices.Sort(got)
	want := []string{"closed 0 3000 500", "closed 2 0 0", "paired 0 0 0", "paired 2 0 0"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("journal:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSessionsOnOneListenerDoNotCross(t *testing.T) {
	const otherID = "move-02"
	otherKey := keyOf(0x55)
	legs := Leg{Mode: modeListen}
	r := start(t, Config{Listen: loopback, Sessions: []Session{
		{ID: testID, Key: testKey, Channels: 1, Sender: legs, Receiver: legs},
		{ID: otherID, Key: otherKey, Channels: 1, Sender: legs, Receiver: legs},
	}})
	// The halves of the two sessions arrive interleaved on the same channel.
	first := openLater(t, dialPeer(t, r, testID, wire.RoleSender, testKey), 1)
	a2, b2 := openPair(t, dialPeer(t, r, otherID, wire.RoleSender, otherKey), dialPeer(t, r, otherID, wire.RoleReceiver, otherKey), 1)
	b1 := open(t, dialPeer(t, r, testID, wire.RoleReceiver, testKey), 1)
	a1 := first()

	var err1, err2 error
	var wg sync.WaitGroup
	wg.Go(func() { err1 = tryExchange(a1, b1, 200_000, 1000) })
	wg.Go(func() { err2 = tryExchange(a2, b2, 100_000, 2000) })
	wg.Wait()
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 1})
	wantStatus(t, r, otherID, Status{Paired: 1, Pairings: 1})
	// The key of one session opens nothing in the other.
	wantRejected(t, dialPeer(t, r, otherID, wire.RoleSender, testKey))
}

func TestRegisterOnARelayWithoutSessions(t *testing.T) {
	r := start(t, Config{Listen: loopback})
	if r.Addr() == nil {
		t.Fatal("a relay without sessions must still listen")
	}
	snd := dialPeer(t, r, testID, wire.RoleSender, testKey)
	rcv := dialPeer(t, r, testID, wire.RoleReceiver, testKey)
	wantRejected(t, snd)
	legs := Leg{Mode: modeListen}
	if err := r.Register(Session{ID: testID, Key: testKey, Channels: 1, Sender: legs, Receiver: legs}); err != nil {
		t.Fatal(err)
	}
	a, b := openPair(t, snd, rcv, 1)
	exchange(t, a, b, 1000, 1000)
}

func TestRegisterBeforeRun(t *testing.T) {
	r, err := New(Config{Listen: loopback})
	if err != nil {
		t.Fatal(err)
	}
	legs := Leg{Mode: modeListen}
	if err := r.Register(Session{ID: testID, Key: testKey, Channels: 1, Sender: legs, Receiver: legs}); err != nil {
		t.Fatal(err)
	}
	stop := run(t, r)
	a, b := openPair(t, dialPeer(t, r, testID, wire.RoleSender, testKey), dialPeer(t, r, testID, wire.RoleReceiver, testKey), 0)
	exchange(t, a, b, 1000, 1000)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if err := r.Register(Session{ID: "move-02", Key: keyOf(0x55), Channels: 1, Sender: legs, Receiver: legs}); err == nil {
		t.Fatal("Register on a stopped relay passed")
	}
	if err := r.Run(context.Background()); err == nil {
		t.Fatal("a second Run passed")
	}
}

func TestUnregisterClosesAndRejects(t *testing.T) {
	r, snd, rcv := setup(t, modeListen, modeListen)
	a, b := openPair(t, snd, rcv, 1)
	exchange(t, a, b, 1000, 1000)
	r.Unregister("unknown")
	r.Unregister(testID)
	wantClosed(t, a)
	wantClosed(t, b)
	wantRejected(t, snd)
	if got := r.Status(testID); got != (Status{}) {
		t.Fatalf("status after Unregister = %+v", got)
	}
}

func TestRegisterAgain(t *testing.T) {
	r, snd, rcv := setup(t, modeListen, modeListen)
	a, b := openPair(t, snd, rcv, 1)
	same := Session{ID: testID, Key: bytes.Clone(testKey), Channels: 2, Sender: Leg{Mode: modeListen}, Receiver: Leg{Mode: modeListen}}
	if err := r.Register(same); err != nil {
		t.Fatal(err)
	}
	// The same session again leaves the pair alone.
	exchange(t, a, b, 1000, 1000)
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 1})

	moved := listenPeer(t, wire.RoleReceiver)
	changed := same
	changed.Receiver = Leg{Mode: modeDial, Address: moved.Addr().String()}
	if err := r.Register(changed); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, a)
	wantClosed(t, b)
	a, b = openPair(t, snd, moved, 1)
	exchange(t, a, b, 1000, 1000)
	// The old receiver leg is gone with the old session.
	if conn, err := tryOpenFor(rcv, 1, 300*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("the replaced leg still pairs")
	}
}

func tryOpenFor(l link.Link, channel uint16, d time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return l.Open(ctx, channel)
}

func TestRegisterRejects(t *testing.T) {
	r := start(t, Config{Listen: loopback})
	legs := Leg{Mode: modeListen}
	good := Session{ID: testID, Key: testKey, Channels: 4, Sender: legs, Receiver: Leg{Mode: modeDial, Address: "127.0.0.1:1"}}
	if err := r.Register(good); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Session){
		"id that is no DNS label": func(s *Session) { s.ID = "Move_01" },
		"empty id":                func(s *Session) { s.ID = "" },
		"short key":               func(s *Session) { s.Key = testKey[:31] },
		"no data channel":         func(s *Session) { s.Channels = 0 },
		"too many channels":       func(s *Session) { s.Channels = maxChannels + 1 },
		"unknown mode":            func(s *Session) { s.Sender.Mode = "both" },
		"no mode":                 func(s *Session) { s.Receiver = Leg{} },
		"dial without an address": func(s *Session) { s.Receiver.Address = "" },
		"dial without a port":     func(s *Session) { s.Receiver.Address = "localhost" },
		"key of another session":  func(s *Session) { s.ID = "move-02" },
	} {
		s := good
		change(&s)
		if err := r.Register(s); err == nil {
			t.Errorf("%s: Register passed", name)
		}
	}
	if got := r.Status(testID); got != (Status{}) {
		t.Fatalf("status = %+v, want the first session untouched", got)
	}
}

func TestNew(t *testing.T) {
	legs := Leg{Mode: modeListen}
	good := Session{ID: testID, Key: testKey, Channels: 1, Sender: legs, Receiver: legs}
	dialOnly := good
	dialOnly.Sender = Leg{Mode: modeDial, Address: "127.0.0.1:1"}
	dialOnly.Receiver = dialOnly.Sender

	r, err := New(Config{Sessions: []Session{dialOnly}})
	if err != nil {
		t.Fatal(err)
	}
	if r.Addr() != nil {
		t.Fatalf("Addr = %v, want nil when nothing listens", r.Addr())
	}
	run(t, r)

	for name, cfg := range map[string]Config{
		"a listening leg without a listen address": {Sessions: []Session{good}},
		"a repeated session":                       {Listen: loopback, Sessions: []Session{good, good}},
		"an address that cannot be bound":          {Listen: "127.0.0.1"},
		"a journal directory under a file":         {Listen: loopback, JournalDir: filepath.Join(os.Args[0], "journal")},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New passed", name)
		}
	}
}

func TestForwardingPassesRawTCPConnections(t *testing.T) {
	legs := Leg{Mode: modeListen}
	r, err := New(Config{Listen: loopback, Sessions: []Session{{ID: testID, Key: testKey, Channels: 1, Sender: legs, Receiver: legs}}})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var calls []string
	r.copyN = func(dst io.Writer, src io.Reader, n int64) (int64, error) {
		mu.Lock()
		calls = append(calls, fmt.Sprintf("%T %T %d", dst, src, n))
		mu.Unlock()
		return io.CopyN(dst, src, n)
	}
	stop := run(t, r)
	a, b := openPair(t, dialPeer(t, r, testID, wire.RoleSender, testKey), dialPeer(t, r, testID, wire.RoleReceiver, testKey), 1)
	exchange(t, a, b, 1000, 1000)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	// A wrapper around either side would hide the socket and end the splice path.
	want := fmt.Sprintf("%T %T %d", &net.TCPConn{}, &net.TCPConn{}, copyChunk)
	if len(calls) != 2 || calls[0] != want || calls[1] != want {
		t.Fatalf("copy calls = %q, want two of %q", calls, want)
	}
}
