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

// Package wire holds the formats that every proxy role shares: the preamble
// handshake, the control messages and the chunk frames.
package wire

import (
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Magic opens the first two preamble records.
const Magic = "PGCPXY01"

// Role says which party a connection belongs to.
type Role byte

const (
	RoleRelay    Role = 1
	RoleSender   Role = 2
	RoleReceiver Role = 3
)

// Hello names what a connection is for. Session is a DNS label of at most 32 bytes.
type Hello struct {
	Session string
	Role    Role
	Channel uint16 // 0 is control, 1..n are data
	Attempt uint64
}

const (
	maxSession = 32
	minKey     = 32
	nonceLen   = 32

	// Offsets inside record 2.
	offSessionLen = len(Magic)
	offSession    = offSessionLen + 1
	offRole       = offSession + maxSession
	offChannel    = offRole + 1
	offAttempt    = offChannel + 2
	offNonce      = offAttempt + 8
	offMAC        = offNonce + nonceLen

	record1Len = len(Magic) + nonceLen
	record2Len = offMAC + sha256.Size
	record3Len = 1 + sha256.Size

	infoClient = "pgcopydb-proxy v1 preamble client"
	infoServer = "pgcopydb-proxy v1 preamble server"

	pairedByte = 0x01
)

var (
	errMagic    = errors.New("preamble: wrong magic")
	errSession  = errors.New("preamble: unknown session")
	errMAC      = errors.New("preamble: bad MAC")
	errRejected = errors.New("preamble: rejected by the server")
	errShortKey = errors.New("preamble: relay key shorter than 32 bytes")
)

// transcriptMAC signs the transcript with the key of one direction, so a record
// of one side never verifies as a record of the other.
func transcriptMAC(key []byte, info string, parts ...[]byte) ([]byte, error) {
	if len(key) < minKey {
		return nil, errShortKey
	}
	derived, err := hkdf.Key(sha256.New, key, nil, info, sha256.Size)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, derived)
	for _, p := range parts {
		mac.Write(p)
	}
	return mac.Sum(nil), nil
}

// withDeadline bounds the whole exchange and clears the deadline for the caller.
func withDeadline(conn net.Conn, timeout time.Duration, exchange func() error) error {
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	err := exchange()
	if clearErr := conn.SetDeadline(time.Time{}); err == nil {
		err = clearErr
	}
	return err
}

// ServerHandshake runs the TCP-server side. keyFor returns the relay key of a session.
// The caller checks the role of the returned Hello and closes the connection on an error.
func ServerHandshake(conn net.Conn, keyFor func(session string) ([]byte, bool), timeout time.Duration) (Hello, error) {
	var h Hello
	err := withDeadline(conn, timeout, func() error {
		record1 := make([]byte, record1Len)
		copy(record1, Magic)
		if _, err := rand.Read(record1[len(Magic):]); err != nil {
			return err
		}
		if _, err := conn.Write(record1); err != nil {
			return err
		}
		record2 := make([]byte, record2Len)
		if _, err := io.ReadFull(conn, record2); err != nil {
			return err
		}
		record3 := make([]byte, 1, record3Len)
		hello, key, err := checkHello(record1, record2, keyFor)
		if err == nil {
			var mac []byte
			if mac, err = transcriptMAC(key, infoServer, []byte("s"), record1, record2, record3); err == nil {
				h = hello
				_, err = conn.Write(append(record3, mac...))
				return err
			}
		}
		// One status for every reason, so a rejection tells a stranger nothing.
		reject := make([]byte, record3Len)
		reject[0] = 1
		_, _ = conn.Write(reject)
		return err
	})
	if err != nil {
		return Hello{}, err
	}
	return h, nil
}

// checkHello parses record 2 and verifies its MAC against the challenge of this connection.
func checkHello(record1, record2 []byte, keyFor func(session string) ([]byte, bool)) (Hello, []byte, error) {
	if string(record2[:len(Magic)]) != Magic {
		return Hello{}, nil, errMagic
	}
	n := int(record2[offSessionLen])
	if n == 0 || n > maxSession {
		return Hello{}, nil, errSession
	}
	h := Hello{
		Session: string(record2[offSession : offSession+n]),
		Role:    Role(record2[offRole]),
		Channel: binary.BigEndian.Uint16(record2[offChannel:]),
		Attempt: binary.BigEndian.Uint64(record2[offAttempt:]),
	}
	key, ok := keyFor(h.Session)
	if !ok {
		return Hello{}, nil, errSession
	}
	want, err := transcriptMAC(key, infoClient, []byte("c"), record1, record2[:offMAC])
	if err != nil {
		return Hello{}, nil, err
	}
	if !hmac.Equal(want, record2[offMAC:]) {
		return Hello{}, nil, errMAC
	}
	return h, key, nil
}

// helloRecord builds record 2 for the challenge in record 1.
func helloRecord(key, record1 []byte, h Hello) ([]byte, error) {
	if len(h.Session) == 0 || len(h.Session) > maxSession {
		return nil, fmt.Errorf("preamble: session must have 1 to %d bytes", maxSession)
	}
	record2 := make([]byte, record2Len)
	copy(record2, Magic)
	record2[offSessionLen] = byte(len(h.Session))
	copy(record2[offSession:], h.Session)
	record2[offRole] = byte(h.Role)
	binary.BigEndian.PutUint16(record2[offChannel:], h.Channel)
	binary.BigEndian.PutUint64(record2[offAttempt:], h.Attempt)
	if _, err := rand.Read(record2[offNonce:offMAC]); err != nil {
		return nil, err
	}
	mac, err := transcriptMAC(key, infoClient, []byte("c"), record1, record2[:offMAC])
	if err != nil {
		return nil, err
	}
	copy(record2[offMAC:], mac)
	return record2, nil
}

// ClientHandshake runs the TCP-client side. The caller closes the connection on an error.
func ClientHandshake(conn net.Conn, key []byte, h Hello, timeout time.Duration) error {
	return withDeadline(conn, timeout, func() error {
		record1 := make([]byte, record1Len)
		if _, err := io.ReadFull(conn, record1); err != nil {
			return err
		}
		if string(record1[:len(Magic)]) != Magic {
			return errMagic
		}
		record2, err := helloRecord(key, record1, h)
		if err != nil {
			return err
		}
		if _, err := conn.Write(record2); err != nil {
			return err
		}
		record3 := make([]byte, record3Len)
		if _, err := io.ReadFull(conn, record3); err != nil {
			return err
		}
		if record3[0] != 0 {
			return fmt.Errorf("%w: status %d", errRejected, record3[0])
		}
		// The nonce in record 2 makes this MAC fresh, so a recorded acceptance fails here.
		want, err := transcriptMAC(key, infoServer, []byte("s"), record1, record2, record3[:1])
		if err != nil {
			return err
		}
		if !hmac.Equal(want, record3[1:]) {
			return errMAC
		}
		return nil
	})
}

// SendPaired tells a peer that the other half of its channel is connected.
func SendPaired(conn net.Conn) error {
	_, err := conn.Write([]byte{pairedByte})
	return err
}

// AwaitPaired blocks until the relay has paired the channel. It sets no deadline,
// because a peer may wait for the other side for a long time.
func AwaitPaired(conn net.Conn) error {
	var b [1]byte
	if _, err := io.ReadFull(conn, b[:]); err != nil {
		return err
	}
	if b[0] != pairedByte {
		return fmt.Errorf("preamble: unexpected byte 0x%02x in place of the paired byte", b[0])
	}
	return nil
}
