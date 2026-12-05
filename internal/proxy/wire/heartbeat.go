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
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"sync/atomic"
	"time"
)

const (
	// TypeHeartbeat is the control message that only keeps a connection in use.
	TypeHeartbeat = "heartbeat"
	// HeartbeatID is the chunk id of a frame or an Ack that only keeps a data connection in use.
	HeartbeatID uint64 = math.MaxUint64
	// DefaultHeartbeat is below the idle limit of the usual load balancer and service mesh.
	DefaultHeartbeat = 15 * time.Second
)

// ErrSilent is the read error of a connection whose peer sent no byte for too long.
var ErrSilent = errors.New("the peer sent no byte")

// Silence is how long a peer with this heartbeat interval may send nothing.
// The floor keeps a very short interval from ending attempts on a slow network.
func Silence(interval time.Duration) time.Duration {
	return max(3*interval, time.Second)
}

// Interval reads the heartbeat interval that a peer put into its first
// message. A peer that names none is of a version without heartbeats.
func (e *Envelope) Interval() (time.Duration, bool) {
	return time.Duration(e.Heartbeat) * time.Millisecond, e.Heartbeat > 0
}

// Guard fails a Read with ErrSilent when no byte came for Limit. It sets the
// read deadline before every Read, so its user must not set one.
type Guard struct {
	net.Conn
	Limit *atomic.Int64 // nanoseconds. 0: no limit yet
}

func (g Guard) Read(p []byte) (int, error) {
	limit := time.Duration(g.Limit.Load())
	if limit > 0 {
		if err := g.SetReadDeadline(time.Now().Add(limit)); err != nil {
			return 0, err
		}
	}
	n, err := g.Conn.Read(p)
	if limit > 0 && errors.Is(err, os.ErrDeadlineExceeded) {
		err = fmt.Errorf("%w for %s", ErrSilent, limit)
	}
	return n, err
}

// Beat calls send every interval until send fails or the context ends. The
// caller does not need the error: a broken connection also fails its reader.
func Beat(ctx context.Context, interval time.Duration, send func() error) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if send() != nil {
				return
			}
		}
	}
}
