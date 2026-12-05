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
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	// idleLimit is short, so a test sees several of it. A real load balancer waits about a minute.
	idleLimit = 2 * time.Second
	// verifyPace makes the verification of the test source last about four idle limits.
	verifyPace = 80 * time.Millisecond
)

// idleProxy stands where a load balancer stands, between the peers and the
// relay. It forwards bytes, and it closes a connection on which no byte moved
// in one of the two directions for the idle limit.
type idleProxy struct {
	ln     net.Listener
	target string
	limit  time.Duration
	closed atomic.Int64 // directions that reached the limit
	// age counts the calls of freeze. A connection that is older moves no byte any more.
	age atomic.Int64
	wg  sync.WaitGroup

	mu    sync.Mutex
	conns []net.Conn
}

func newIdleProxy(t *testing.T, target string, limit time.Duration) *idleProxy {
	t.Helper()
	ln, err := net.Listen("tcp", loopback)
	if err != nil {
		t.Fatal(err)
	}
	p := &idleProxy{ln: ln, target: target, limit: limit}
	p.wg.Go(p.accept)
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		for _, conn := range p.conns {
			_ = conn.Close()
		}
		p.mu.Unlock()
		p.wg.Wait()
	})
	return p
}

func (p *idleProxy) accept() {
	for {
		near, err := p.ln.Accept()
		if err != nil {
			return
		}
		far, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = near.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, near, far)
		p.mu.Unlock()
		born := p.age.Load()
		p.wg.Go(func() { p.pump(far, near, born) })
		p.wg.Go(func() { p.pump(near, far, born) })
	}
}

// freeze makes every open connection a path that stays open and delivers
// nothing, as after a failure that sends no reset. Later connections work.
func (p *idleProxy) freeze() { p.age.Add(1) }

// pump moves the bytes of one direction. The read deadline is the idle timer:
// only a byte of payload moves it, as in a load balancer, and no TCP probe does.
func (p *idleProxy) pump(dst, src net.Conn, born int64) {
	defer func() {
		_ = dst.Close()
		_ = src.Close()
	}()
	buf := make([]byte, 64<<10)
	for {
		if err := src.SetReadDeadline(time.Now().Add(p.limit)); err != nil {
			return
		}
		n, err := src.Read(buf)
		if n > 0 && p.age.Load() == born {
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				p.closed.Add(1)
			}
			return
		}
	}
}

// stamped is a progress report of the head and when it came.
type stamped struct {
	after time.Duration
	wire.Progress
}

// throughIdleProxy makes a copy of two writers whose peers reach the relay
// through an idle proxy, and whose verification lasts several idle limits. The
// returned function lists the reports of the head so far.
func throughIdleProxy(t *testing.T, id string, heartbeat time.Duration) (r *rig, lb *idleProxy, reports func() []stamped) {
	t.Helper()
	r = newRig(t, id, 2)
	r.heartbeat = heartbeat
	r.pace.Store(int64(verifyPace))
	r.connect(topology{})
	lb = newIdleProxy(t, r.relayCfg.Listen, idleLimit)
	addr := lb.ln.Addr().String()
	r.senderLink = r.newLink(modeDial, addr, wire.RoleSender, r.keys.relayKey)
	r.headLink = r.newLink(modeDial, addr, wire.RoleReceiver, r.keys.relayKey)

	var mu sync.Mutex
	var all []stamped
	start := time.Now()
	r.headHook = func(p wire.Progress) {
		mu.Lock()
		defer mu.Unlock()
		all = append(all, stamped{time.Since(start), p})
	}
	return r, lb, func() []stamped {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(all)
	}
}

// While the writers verify, nothing of the copy moves through the relay, and
// a load balancer would close the connections. Heartbeats below the idle limit
// keep every connection open, in both directions, until the copy is committed.
func TestHeartbeatsKeepIdleConnectionsOpen(t *testing.T) {
	t.Parallel()
	r, lb, reports := throughIdleProxy(t, "beats", idleLimit/8)
	senderEvents := newEvents()
	sender, head := r.startSender(r.senderLink, senderEvents.add), r.startHead()
	r.finish(sender, head)

	var first, attest, done *stamped
	moved := 0
	for _, p := range reports() {
		switch {
		case p.Step == stepVerify && first == nil:
			first = &p
		case p.Step == stepVerify && p.Attempt == first.Attempt && p.ChunksDone > 0:
			// The heartbeats of the writers carry how far the verification is.
			moved++
		case p.Step == "attest":
			attest = &p
		case p.Step == stepDone:
			done = &p
		}
	}
	if first == nil || attest == nil || done == nil {
		t.Fatalf("the head did not report the verification, the attest and the end: %+v", reports())
	}
	lasted := attest.after - first.after
	t.Logf("attempt %d: the verification starts after %s and lasts %s, the copy ends after %s. The idle proxy closed %d times",
		first.Attempt, first.after.Round(100*time.Millisecond), lasted.Round(100*time.Millisecond),
		done.after.Round(100*time.Millisecond), lb.closed.Load())
	if lasted < 3*idleLimit {
		t.Errorf("the verification lasted %s, want at least three idle limits of %s", lasted, idleLimit)
	}
	if done.Attempt != first.Attempt || done.ChunksDone != done.ChunksTotal {
		t.Errorf("the verification started in attempt %d, and the report of the end is %+v: want the same attempt and every chunk",
			first.Attempt, done.Progress)
	}
	if last := senderEvents.list(); last[len(last)-1].Attempt != first.Attempt {
		t.Errorf("the sender ended in attempt %d, want the attempt %d of the verification", last[len(last)-1].Attempt, first.Attempt)
	}
	if moved < 3 {
		t.Errorf("%d reports of the verification count verified chunks, want the progress to move", moved)
	}
}

// The same copy with a heartbeat interval above the idle limit, as before the
// heartbeats came: the idle limit ends every attempt, and the next one verifies
// again from the start, without end. So the test above passes for one reason.
func TestIdleLimitLoopsWithoutHeartbeats(t *testing.T) {
	t.Parallel()
	r, lb, reports := throughIdleProxy(t, "idle", 10*idleLimit)
	sender, head := r.startSender(r.senderLink, nil), r.startHead()
	r.headEvents.await(t, "a third attempt that reaches the verification", func(p wire.Progress) bool {
		return p.Step == stepVerify && p.Attempt >= 3
	})
	seen := 0
	for _, p := range reports() {
		switch {
		case p.Step == stepVerify && p.Attempt > seen:
			seen = p.Attempt
			t.Logf("attempt %d reaches the verification after %s", p.Attempt, p.after.Round(100*time.Millisecond))
		case p.Step == "attest", p.Step == "commit", p.Step == stepDone:
			t.Errorf("attempt %d got to the step %s, want no attempt past the verification", p.Attempt, p.Step)
		}
	}
	for name, task := range map[string]*task{"sender": sender, "head": head} {
		select {
		case <-task.done:
			t.Errorf("the %s ended (%v), want it to still try", name, task.err)
		default:
		}
	}
	if lb.closed.Load() == 0 {
		t.Error("the idle proxy closed no connection")
	}
}

// A heartbeat goes between two chunk frames and never into one. Here one is
// due on every connection every few milliseconds while many small files and
// some large files move, so a heartbeat in the wrong place would break a frame.
func TestHeartbeatsBetweenTheFramesOfManyFiles(t *testing.T) {
	t.Parallel()
	src := newSource(t, true)
	random := rand.NewChaCha8([32]byte{2})
	for i := range 300 {
		data := make([]byte, 1+i*7%4096)
		_, _ = random.Read(data) // it never fails
		name := filepath.Join(src.dataDir(), "base", "1", fmt.Sprintf("small-%03d", i))
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	r := newRigFor(t, "small", src, newTarget(t, true), newTarget(t, false))
	r.want = selected(snapshot(t, src))
	r.heartbeat = 5 * time.Millisecond
	r.connect(topology{})
	senderEvents := newEvents()
	start := time.Now()
	sender := r.startSender(r.senderLink, senderEvents.add)
	r.finish(sender, r.startHead())
	if took := time.Since(start); took < 20*r.heartbeat {
		t.Errorf("the copy took %s, too short for the heartbeats to fall between its frames", took)
	}
	// A broken frame fails its checksum or the attempt. Neither happened: one attempt, and no chunk went twice.
	var last wire.Progress
	for _, p := range senderEvents.list() {
		if p.Attempt > 1 || p.ChunksDone < last.ChunksDone {
			t.Fatalf("the sender reports %+v after %+v, want one attempt in which no chunk is sent again", p, last)
		}
		last = p
	}
	for _, p := range r.headEvents.list() {
		if p.Attempt > 1 {
			t.Fatalf("the head reports %+v, want one attempt", p)
		}
	}
}

// A path can fail without a closed connection: every byte is lost, and no
// reset comes. Each side must see that its peer is silent, end the attempt
// within the time that the heartbeat interval allows, and finish in a new one.
func TestSilentPathEndsTheAttempt(t *testing.T) {
	t.Parallel()
	const heartbeat = 250 * time.Millisecond
	r, lb, reports := throughIdleProxy(t, "silent", heartbeat)
	r.pace.Store(int64(verifyPace / 4))
	senderEvents := newEvents()
	sender, head := r.startSender(r.senderLink, senderEvents.add), r.startHead()
	r.headEvents.await(t, "the verification", func(p wire.Progress) bool { return p.Step == stepVerify })
	lb.freeze()
	r.finish(sender, head)

	var frozen, next *stamped
	for _, p := range reports() {
		switch {
		case p.Step == stepVerify && frozen == nil:
			frozen = &p
		case frozen != nil && next == nil && p.Attempt > frozen.Attempt:
			next = &p
		}
	}
	if next == nil {
		t.Fatalf("the head ended in the attempt in which its path failed: %+v", reports())
	}
	// The silence, the wait before a new attempt, and time to connect.
	took, least := next.after-frozen.after, wire.Silence(heartbeat)
	t.Logf("the path fails in attempt %d, and attempt %d starts %s later", frozen.Attempt, next.Attempt, took.Round(10*time.Millisecond))
	if took < least || took > 10*least {
		t.Errorf("the next attempt of the head came after %s, want it after the %s of silence and before %s", took, least, 10*least)
	}
	if last := senderEvents.list(); last[len(last)-1].Attempt <= frozen.Attempt {
		t.Errorf("the sender ended in attempt %d, want a later attempt than %d", last[len(last)-1].Attempt, frozen.Attempt)
	}
}
