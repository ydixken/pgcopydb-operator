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
	"net"
	"os"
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
	wg     sync.WaitGroup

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
		p.wg.Go(func() { p.pump(far, near) })
		p.wg.Go(func() { p.pump(near, far) })
	}
}

// pump moves the bytes of one direction. The read deadline is the idle timer:
// only a byte of payload moves it, as in a load balancer, and no TCP probe does.
func (p *idleProxy) pump(dst, src net.Conn) {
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
		if n > 0 {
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

// throughIdleProxy starts a copy of two writers whose peers reach the relay
// through an idle proxy, and whose verification lasts several idle limits. The
// returned function lists the reports of the head so far.
func throughIdleProxy(t *testing.T, id string) (r *rig, lb *idleProxy, reports func() []stamped) {
	t.Helper()
	r = newRig(t, id, 2)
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

// The defect of the field report. While the writers verify, no byte moves on
// the connections through the relay. The idle limit ends the attempt, and the
// next attempt starts the verification again, without end.
func TestIdleLimitLoopsDuringVerify(t *testing.T) {
	t.Parallel()
	r, lb, reports := throughIdleProxy(t, "idle")
	sender, head := r.startSender(r.senderLink, nil), r.startHead()
	r.headEvents.await(t, "a third attempt that reaches the verification", func(p wire.Progress) bool {
		return p.Step == stepVerify && p.Attempt >= 3
	})
	for _, p := range reports() {
		switch p.Step {
		case stepVerify:
			t.Logf("attempt %d reaches the verification after %s", p.Attempt, p.after.Round(100*time.Millisecond))
		case "attest", "commit", stepDone:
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
