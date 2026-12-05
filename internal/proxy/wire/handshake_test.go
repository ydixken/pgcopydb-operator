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

package wire

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

var (
	testKey   = bytes.Repeat([]byte{0x11}, 32)
	otherKey  = bytes.Repeat([]byte{0x22}, 32)
	testHello = Hello{Session: "move-01", Role: RoleSender, Channel: 3, Attempt: 7}
)

func keys(session string) ([]byte, bool) {
	return testKey, session == testHello.Session
}

// tcpPair returns both ends of a loopback connection. TCP buffers writes, which
// the tests of a peer that talks out of turn need.
func tcpPair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

type serverResult struct {
	hello Hello
	err   error
}

// serve runs ServerHandshake in the background and delivers its result.
func serve(conn net.Conn, keyFor func(string) ([]byte, bool), timeout time.Duration) <-chan serverResult {
	done := make(chan serverResult, 1)
	go func() {
		h, err := ServerHandshake(conn, keyFor, timeout)
		done <- serverResult{h, err}
	}()
	return done
}

func mustRead(t *testing.T, conn net.Conn, n int) []byte {
	t.Helper()
	buf := make([]byte, n)
	if err := conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read %d bytes: %v", n, err)
	}
	return buf
}

func mustWrite(t *testing.T, conn net.Conn, b []byte) {
	t.Helper()
	if _, err := conn.Write(b); err != nil {
		t.Fatal(err)
	}
}

// wantRejection checks record 3 of a refusal: a non-zero status and an all-zero MAC.
func wantRejection(t *testing.T, client net.Conn) {
	t.Helper()
	record3 := mustRead(t, client, record3Len)
	if record3[0] == 0 || !bytes.Equal(record3[1:], make([]byte, 32)) {
		t.Fatalf("rejection record = %x, want a non-zero status and a zero MAC", record3)
	}
}

func TestRecordSizes(t *testing.T) {
	if record1Len != 40 || record2Len != 116 || record3Len != 33 {
		t.Fatalf("record sizes = %d, %d, %d, want 40, 116, 33", record1Len, record2Len, record3Len)
	}
}

func TestHandshake(t *testing.T) {
	client, server := tcpPair(t)
	// A short timeout, so the sleep below proves that both sides cleared their deadline.
	timeout := 500 * time.Millisecond
	done := serve(server, keys, timeout)
	if err := ClientHandshake(client, testKey, testHello, timeout); err != nil {
		t.Fatalf("client: %v", err)
	}
	res := <-done
	if res.err != nil {
		t.Fatalf("server: %v", res.err)
	}
	if res.hello != testHello {
		t.Fatalf("hello = %+v, want %+v", res.hello, testHello)
	}

	time.Sleep(timeout + 100*time.Millisecond)
	paired := make(chan error, 1)
	go func() { paired <- AwaitPaired(client) }()
	if err := SendPaired(server); err != nil {
		t.Fatal(err)
	}
	if err := <-paired; err != nil {
		t.Fatalf("AwaitPaired after the handshake timeout: %v", err)
	}
	mustWrite(t, client, []byte("x"))
	if _, err := io.ReadFull(server, make([]byte, 1)); err != nil {
		t.Fatalf("server read after the handshake timeout: %v", err)
	}
}

func TestHandshakeWrongKey(t *testing.T) {
	client, server := tcpPair(t)
	done := serve(server, keys, testTimeout)
	if err := ClientHandshake(client, otherKey, testHello, testTimeout); !errors.Is(err, errRejected) {
		t.Fatalf("client error = %v, want %v", err, errRejected)
	}
	if res := <-done; !errors.Is(res.err, errMAC) || res.hello != (Hello{}) {
		t.Fatalf("server = %+v, %v, want an empty hello and %v", res.hello, res.err, errMAC)
	}
}

func TestHandshakeReplay(t *testing.T) {
	// Record what an honest client sends to a first challenge.
	client, recorder := tcpPair(t)
	clientDone := make(chan error, 1)
	go func() { clientDone <- ClientHandshake(client, testKey, testHello, testTimeout) }()
	first := append([]byte(Magic), bytes.Repeat([]byte{0xaa}, 32)...)
	mustWrite(t, recorder, first)
	recorded := mustRead(t, recorder, record2Len)
	_ = recorder.Close()
	if err := <-clientDone; err == nil {
		t.Fatal("client accepted a server that never answered")
	}

	// The record is valid for its own challenge, so the test proves the replay and nothing else.
	if _, _, err := checkHello(first, recorded, keys); err != nil {
		t.Fatalf("recorded record against its own challenge: %v", err)
	}

	attacker, server := tcpPair(t)
	done := serve(server, keys, testTimeout)
	mustRead(t, attacker, record1Len)
	mustWrite(t, attacker, recorded)
	wantRejection(t, attacker)
	if res := <-done; !errors.Is(res.err, errMAC) {
		t.Fatalf("server error = %v, want %v", res.err, errMAC)
	}
}

func TestHandshakeWrongMagic(t *testing.T) {
	t.Run("from the client", func(t *testing.T) {
		client, server := tcpPair(t)
		done := serve(server, keys, testTimeout)
		record1 := mustRead(t, client, record1Len)
		record2, err := helloRecord(testKey, record1, testHello)
		if err != nil {
			t.Fatal(err)
		}
		record2[0] ^= 0xff
		mustWrite(t, client, record2)
		wantRejection(t, client)
		if res := <-done; !errors.Is(res.err, errMagic) {
			t.Fatalf("server error = %v, want %v", res.err, errMagic)
		}
	})
	t.Run("from the server", func(t *testing.T) {
		client, server := tcpPair(t)
		mustWrite(t, server, append([]byte("NOTMAGIC"), make([]byte, 32)...))
		if err := ClientHandshake(client, testKey, testHello, testTimeout); !errors.Is(err, errMagic) {
			t.Fatalf("client error = %v, want %v", err, errMagic)
		}
	})
}

func TestHandshakeUnknownSession(t *testing.T) {
	client, server := tcpPair(t)
	done := serve(server, keys, testTimeout)
	h := testHello
	h.Session = "other"
	if err := ClientHandshake(client, testKey, h, testTimeout); !errors.Is(err, errRejected) {
		t.Fatalf("client error = %v, want %v", err, errRejected)
	}
	if res := <-done; !errors.Is(res.err, errSession) {
		t.Fatalf("server error = %v, want %v", res.err, errSession)
	}
}

func TestHandshakeClientSendsFirst(t *testing.T) {
	client, server := tcpPair(t)
	// The client holds the right key but answers a challenge it has not seen.
	guess := append([]byte(Magic), make([]byte, 32)...)
	record2, err := helloRecord(testKey, guess, testHello)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, client, record2)
	done := serve(server, keys, testTimeout)
	if res := <-done; !errors.Is(res.err, errMAC) {
		t.Fatalf("server error = %v, want %v", res.err, errMAC)
	}
	mustRead(t, client, record1Len)
	wantRejection(t, client)
}

func TestHandshakeForgedServer(t *testing.T) {
	for name, status := range map[string]byte{"accepts without the key": 0, "rejects": 1} {
		t.Run(name, func(t *testing.T) {
			client, server := tcpPair(t)
			go func() {
				// Errors show up as a failed client below.
				_, _ = server.Write(append([]byte(Magic), make([]byte, 32)...))
				_, _ = io.ReadFull(server, make([]byte, record2Len))
				_, _ = server.Write(append([]byte{status}, make([]byte, 32)...))
			}()
			want := errMAC
			if status != 0 {
				want = errRejected
			}
			if err := ClientHandshake(client, testKey, testHello, testTimeout); !errors.Is(err, want) {
				t.Fatalf("client error = %v, want %v", err, want)
			}
		})
	}
}

func TestHandshakeSilentPeer(t *testing.T) {
	const timeout = 200 * time.Millisecond
	t.Run("server waits for the client", func(t *testing.T) {
		_, server := tcpPair(t)
		start := time.Now()
		_, err := ServerHandshake(server, keys, timeout)
		if !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(start) > testTimeout {
			t.Fatalf("server error = %v after %v, want a deadline error", err, time.Since(start))
		}
	})
	t.Run("client waits for the server", func(t *testing.T) {
		client, _ := tcpPair(t)
		start := time.Now()
		err := ClientHandshake(client, testKey, testHello, timeout)
		if !errors.Is(err, os.ErrDeadlineExceeded) || time.Since(start) > testTimeout {
			t.Fatalf("client error = %v after %v, want a deadline error", err, time.Since(start))
		}
	})
}

func TestHandshakeBadInput(t *testing.T) {
	short := testKey[:31]
	t.Run("client with a short key", func(t *testing.T) {
		client, server := tcpPair(t)
		serve(server, keys, testTimeout)
		if err := ClientHandshake(client, short, testHello, testTimeout); !errors.Is(err, errShortKey) {
			t.Fatalf("client error = %v, want %v", err, errShortKey)
		}
	})
	t.Run("server with a short key", func(t *testing.T) {
		client, server := tcpPair(t)
		done := serve(server, func(string) ([]byte, bool) { return short, true }, testTimeout)
		if err := ClientHandshake(client, testKey, testHello, testTimeout); !errors.Is(err, errRejected) {
			t.Fatalf("client error = %v, want %v", err, errRejected)
		}
		if res := <-done; !errors.Is(res.err, errShortKey) {
			t.Fatalf("server error = %v, want %v", res.err, errShortKey)
		}
	})
	for name, session := range map[string]string{"empty": "", "too long": string(bytes.Repeat([]byte("a"), 33))} {
		t.Run("client with a session that is "+name, func(t *testing.T) {
			client, server := tcpPair(t)
			serve(server, keys, testTimeout)
			h := testHello
			h.Session = session
			if err := ClientHandshake(client, testKey, h, testTimeout); err == nil {
				t.Fatal("client accepted the session")
			}
		})
	}
	t.Run("server with a session length over the field", func(t *testing.T) {
		client, server := tcpPair(t)
		done := serve(server, keys, testTimeout)
		record2, err := helloRecord(testKey, mustRead(t, client, record1Len), testHello)
		if err != nil {
			t.Fatal(err)
		}
		record2[offSessionLen] = 200
		mustWrite(t, client, record2)
		if res := <-done; !errors.Is(res.err, errSession) {
			t.Fatalf("server error = %v, want %v", res.err, errSession)
		}
	})
}

func TestHandshakeTamperedHello(t *testing.T) {
	// Every field of record 2 is under the MAC: flipping one bit anywhere must fail.
	for _, off := range []int{offSession, offRole, offChannel, offAttempt, offNonce, offMAC} {
		client, server := tcpPair(t)
		done := serve(server, keys, testTimeout)
		record2, err := helloRecord(testKey, mustRead(t, client, record1Len), testHello)
		if err != nil {
			t.Fatal(err)
		}
		record2[off] ^= 0x01
		mustWrite(t, client, record2)
		if res := <-done; res.err == nil {
			t.Fatalf("server accepted a record with a flipped bit at offset %d", off)
		}
	}
}

func TestPaired(t *testing.T) {
	client, server := tcpPair(t)
	if err := SendPaired(server); err != nil {
		t.Fatal(err)
	}
	if got := mustRead(t, client, 1); got[0] != 0x01 {
		t.Fatalf("paired byte = %#x, want 0x01", got[0])
	}
	if err := client.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}

	if err := SendPaired(server); err != nil {
		t.Fatal(err)
	}
	if err := AwaitPaired(client); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, server, []byte{0x02})
	if err := AwaitPaired(client); err == nil {
		t.Fatal("AwaitPaired accepted the byte 0x02")
	}
	_ = server.Close()
	if err := AwaitPaired(client); !errors.Is(err, io.EOF) {
		t.Fatalf("AwaitPaired on a closed connection = %v, want %v", err, io.EOF)
	}
}
