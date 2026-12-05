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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
)

const (
	// MaxMessage is the largest JSON body of a control message.
	MaxMessage = 512 << 20
	// MaxChunk is the largest payload of a chunk frame.
	MaxChunk = 512 << 20

	chunkHeadLen = 8 + 4
	ackLen       = 8 + 1
)

// Envelope is the one shape of every control message. Type says which fields count.
type Envelope struct {
	Type      string             `json:"type"`
	Session   string             `json:"session,omitempty"`
	Channel   int                `json:"channel,omitempty"`
	Channels  int                `json:"channels,omitempty"`
	Count     uint64             `json:"count,omitempty"`
	Bytes     uint64             `json:"bytes,omitempty"`
	Heartbeat int64              `json:"heartbeat,omitempty"` // the interval of the side that sends the message, in milliseconds
	Facts     map[string]string  `json:"facts,omitempty"`
	Manifest  *manifest.Manifest `json:"manifest,omitempty"`
	Chunks    []uint64           `json:"chunks,omitempty"`
	OK        bool               `json:"ok,omitempty"`
	Committed bool               `json:"committed,omitempty"`
	Error     string             `json:"error,omitempty"`
}

// WriteMessage sends one control message in a single Write, so two writers on
// one TLS connection cannot interleave the length and the body.
func WriteMessage(w io.Writer, e *Envelope) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if len(body) > MaxMessage {
		return fmt.Errorf("control message of %d bytes is over the limit of %d", len(body), MaxMessage)
	}
	frame := binary.BigEndian.AppendUint32(make([]byte, 0, 4+len(body)), uint32(len(body)))
	_, err = w.Write(append(frame, body...))
	return err
}

// ReadMessage reads one control message.
func ReadMessage(r io.Reader) (*Envelope, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(head[:])
	if n > MaxMessage {
		return nil, fmt.Errorf("control message of %d bytes is over the limit of %d", n, MaxMessage)
	}
	// ReadAll grows with the data, so a false length cannot force a large allocation.
	body, err := io.ReadAll(io.LimitReader(r, int64(n)))
	if err != nil {
		return nil, err
	}
	if len(body) != int(n) {
		return nil, io.ErrUnexpectedEOF
	}
	e := new(Envelope)
	if err := json.Unmarshal(body, e); err != nil {
		return nil, err
	}
	return e, nil
}

// WriteChunk sends one frame: id[8] | length[4] | payload[length] | sha256[32].
// The payload is not copied. One goroutine at a time writes to a data channel.
func WriteChunk(w io.Writer, id uint64, payload []byte, sum [32]byte) error {
	if len(payload) > MaxChunk {
		return fmt.Errorf("chunk %d of %d bytes is over the limit of %d", id, len(payload), MaxChunk)
	}
	head := binary.BigEndian.AppendUint64(make([]byte, 0, chunkHeadLen), id)
	head = binary.BigEndian.AppendUint32(head, uint32(len(payload)))
	for _, part := range [][]byte{head, payload, sum[:]} {
		if _, err := w.Write(part); err != nil {
			return err
		}
	}
	return nil
}

// ReadChunk reuses buf when it is large enough. It does not check the sum.
func ReadChunk(r io.Reader, buf []byte) (id uint64, payload []byte, sum [32]byte, err error) {
	var head [chunkHeadLen]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, sum, err
	}
	id = binary.BigEndian.Uint64(head[:])
	n := int(binary.BigEndian.Uint32(head[8:]))
	if n > MaxChunk {
		return 0, nil, sum, fmt.Errorf("chunk %d of %d bytes is over the limit of %d", id, n, MaxChunk)
	}
	if cap(buf) < n {
		buf = make([]byte, n)
	}
	payload = buf[:n]
	// A frame that ends early is never a clean end of the stream.
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, sum, noEOF(err)
	}
	if _, err := io.ReadFull(r, sum[:]); err != nil {
		return 0, nil, sum, noEOF(err)
	}
	return id, payload, sum, nil
}

func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

const (
	AckOK        byte = 0
	AckBadSum    byte = 1
	AckWriteFail byte = 2
)

// WriteAck sends one acknowledgement: id[8] | status[1].
func WriteAck(w io.Writer, id uint64, status byte) error {
	_, err := w.Write(append(binary.BigEndian.AppendUint64(make([]byte, 0, ackLen), id), status))
	return err
}

// ReadAck reads one acknowledgement.
func ReadAck(r io.Reader) (id uint64, status byte, err error) {
	var ack [ackLen]byte
	if _, err := io.ReadFull(r, ack[:]); err != nil {
		return 0, 0, err
	}
	return binary.BigEndian.Uint64(ack[:]), ack[8], nil
}

// Fatal marks an error that a retry cannot fix.
type Fatal struct{ Err error }

func (f *Fatal) Error() string { return f.Err.Error() }
func (f *Fatal) Unwrap() error { return f.Err }

// Progress is one progress report of a role. The CLI prints it as a JSON line.
type Progress struct {
	Role        string `json:"role"`
	Step        string `json:"step"`
	Attempt     int    `json:"attempt"`
	ChunksTotal uint64 `json:"chunksTotal"`
	ChunksDone  uint64 `json:"chunksDone"`
	BytesTotal  uint64 `json:"bytesTotal"`
	BytesDone   uint64 `json:"bytesDone"`
	// What the sender read from global/pg_control. The identifier is a string,
	// because a 64-bit number does not survive every JSON reader.
	SystemIdentifier string `json:"systemIdentifier,omitempty"`
	ClusterState     string `json:"clusterState,omitempty"`
}
