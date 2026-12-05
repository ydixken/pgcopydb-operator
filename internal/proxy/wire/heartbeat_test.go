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
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestSilence(t *testing.T) {
	for interval, want := range map[time.Duration]time.Duration{
		DefaultHeartbeat:      45 * time.Second,
		time.Second:           3 * time.Second,
		20 * time.Millisecond: time.Second,
	} {
		if got := Silence(interval); got != want {
			t.Errorf("Silence(%s) = %s, want %s", interval, got, want)
		}
	}
}

func TestInterval(t *testing.T) {
	for millis, want := range map[int64]time.Duration{1500: 1500 * time.Millisecond, 1: time.Millisecond, 0: 0, -5: 0} {
		got, ok := (&Envelope{Heartbeat: millis}).Interval()
		if ok != (want > 0) || ok && got != want {
			t.Errorf("heartbeat %d: got %s, %v, want %s", millis, got, ok, want)
		}
	}
}

// A heartbeat on a data connection has the shape of what the connection carries, so its reader needs no other parser.
func TestHeartbeatFrames(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteChunk(&buf, HeartbeatID, nil, [32]byte{}); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != chunkHeadLen+32 {
		t.Errorf("a heartbeat frame has %d bytes, want %d", buf.Len(), chunkHeadLen+32)
	}
	if id, payload, _, err := ReadChunk(&buf, nil); err != nil || id != HeartbeatID || len(payload) != 0 {
		t.Errorf("got chunk %d with %d bytes, %v", id, len(payload), err)
	}
	if err := WriteAck(&buf, HeartbeatID, AckOK); err != nil {
		t.Fatal(err)
	}
	if id, _, err := ReadAck(&buf); err != nil || id != HeartbeatID {
		t.Errorf("got an answer for chunk %d, %v", id, err)
	}
}

func TestGuard(t *testing.T) {
	near, far := net.Pipe()
	defer func() { _ = near.Close() }()
	defer func() { _ = far.Close() }()
	var limit atomic.Int64
	guarded := Guard{Conn: near, Limit: &limit}
	// The peer sends a byte every 20 ms, five times, and is silent after that.
	// The limit is far above 20 ms, so a slow machine does not make the peer look silent.
	go func() {
		for range 5 {
			time.Sleep(20 * time.Millisecond)
			if _, err := far.Write([]byte{1}); err != nil {
				return
			}
		}
	}()
	one := make([]byte, 1)
	// Without a limit a read waits as long as it takes.
	if _, err := io.ReadFull(guarded, one); err != nil {
		t.Fatalf("read without a limit: %v", err)
	}
	// A byte within the limit moves the deadline, so four more reads pass.
	const silence = 500 * time.Millisecond
	limit.Store(int64(silence))
	for i := range 4 {
		if _, err := io.ReadFull(guarded, one); err != nil {
			t.Fatalf("read %d of a peer that sends: %v", i, err)
		}
	}
	start := time.Now()
	_, err := io.ReadFull(guarded, one)
	if !errors.Is(err, ErrSilent) {
		t.Fatalf("read of a silent peer: %v, want ErrSilent", err)
	}
	if took := time.Since(start); took < silence || took > 20*silence {
		t.Errorf("the read ended after %s, want it after %s", took, silence)
	}
}

// deadConn is a connection that takes no read deadline.
type deadConn struct {
	net.Conn
	err   error
	reads int
}

func (c *deadConn) SetReadDeadline(time.Time) error { return c.err }

func (c *deadConn) Read([]byte) (int, error) {
	c.reads++
	return 0, io.EOF
}

// A read without its deadline could wait for a silent peer without an end.
func TestGuardDoesNotReadWithoutItsDeadline(t *testing.T) {
	conn := &deadConn{err: errors.New("no deadline")}
	var limit atomic.Int64
	limit.Store(int64(time.Second))
	n, err := Guard{Conn: conn, Limit: &limit}.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, conn.err) {
		t.Errorf("got %d bytes, %v, want the error of the deadline", n, err)
	}
	if conn.reads != 0 {
		t.Errorf("the connection was read %d times, want 0", conn.reads)
	}
}

func TestBeat(t *testing.T) {
	t.Run("until the send fails", func(t *testing.T) {
		sent := 0
		Beat(t.Context(), time.Millisecond, func() error {
			if sent++; sent == 3 {
				return io.ErrClosedPipe
			}
			return nil
		})
		if sent != 3 {
			t.Errorf("%d heartbeats, want it to stop at the third, which failed", sent)
		}
	})
	t.Run("until the context ends", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		sent := 0
		Beat(ctx, time.Millisecond, func() error {
			if sent++; sent == 3 {
				cancel()
			}
			return nil
		})
		// The ticker may have fired once more while the context ended.
		if sent < 3 || sent > 4 {
			t.Errorf("%d heartbeats, want it to stop after the third", sent)
		}
	})
}
