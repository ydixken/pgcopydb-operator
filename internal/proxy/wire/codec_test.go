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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
)

func TestMessageRoundTrip(t *testing.T) {
	want := &Envelope{
		Type:     "manifest",
		Session:  testHello.Session,
		Channel:  2,
		Channels: 4,
		Count:    9,
		Facts:    map[string]string{"version": "18"},
		Manifest: &manifest.Manifest{
			Version:   1,
			ChunkSize: 64 << 20,
			Roots:     []string{"pgdata"},
			Entries:   []manifest.Entry{{Root: "pgdata", Path: "PG_VERSION", Mode: 0o600, Size: 3, Chunks: 1}},
		},
		Chunks:    []uint64{0, 5},
		OK:        true,
		Committed: true,
		Error:     "none",
	}
	var buf bytes.Buffer
	for range 2 {
		if err := WriteMessage(&buf, want); err != nil {
			t.Fatal(err)
		}
	}
	if n := binary.BigEndian.Uint32(buf.Bytes()); int(n) != buf.Len()/2-4 {
		t.Fatalf("length prefix = %d, want %d", n, buf.Len()/2-4)
	}
	for range 2 {
		got, err := ReadMessage(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("message = %+v, want %+v", got, want)
		}
	}
	if _, err := ReadMessage(&buf); !errors.Is(err, io.EOF) {
		t.Fatalf("read at the end = %v, want %v", err, io.EOF)
	}
}

func TestReadMessageRejects(t *testing.T) {
	var whole bytes.Buffer
	if err := WriteMessage(&whole, &Envelope{Type: "hello", Session: testHello.Session}); err != nil {
		t.Fatal(err)
	}
	for name, input := range map[string][]byte{
		"short header":   whole.Bytes()[:2],
		"short body":     whole.Bytes()[:whole.Len()-1],
		"over the limit": binary.BigEndian.AppendUint32(nil, MaxMessage+1),
		"not JSON":       append(binary.BigEndian.AppendUint32(nil, 3), "{]}"...),
		"empty body":     binary.BigEndian.AppendUint32(nil, 0),
	} {
		if e, err := ReadMessage(bytes.NewReader(input)); err == nil {
			t.Errorf("%s: read %+v, want an error", name, e)
		}
	}
	// A body at the limit passes the length check and then fails on the missing bytes.
	atLimit := binary.BigEndian.AppendUint32(nil, MaxMessage)
	if _, err := ReadMessage(bytes.NewReader(atLimit)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("length at the limit = %v, want %v", err, io.ErrUnexpectedEOF)
	}
}

func TestChunkRoundTrip(t *testing.T) {
	payload := []byte("sixteen byte blk")
	sum := sha256.Sum256(payload)
	var buf bytes.Buffer
	for id := range uint64(3) {
		if err := WriteChunk(&buf, id+40, payload, sum); err != nil {
			t.Fatal(err)
		}
	}
	if want := 3 * (8 + 4 + len(payload) + 32); buf.Len() != want {
		t.Fatalf("three frames take %d bytes, want %d", buf.Len(), want)
	}

	for i, scratch := range [][]byte{make([]byte, 0, 64), make([]byte, 4), nil} {
		id, got, gotSum, err := ReadChunk(&buf, scratch)
		if err != nil {
			t.Fatal(err)
		}
		if id != uint64(i)+40 || !bytes.Equal(got, payload) || gotSum != sum {
			t.Fatalf("frame %d = %d, %q, %x", i, id, got, gotSum)
		}
		if reused := cap(scratch) > 0 && &got[0] == &scratch[:1][0]; reused != (i == 0) {
			t.Fatalf("frame %d: buffer reused = %v", i, reused)
		}
	}
	if _, _, _, err := ReadChunk(&buf, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("read at the end = %v, want %v", err, io.EOF)
	}

	if err := WriteChunk(&buf, 1, nil, sha256.Sum256(nil)); err != nil {
		t.Fatal(err)
	}
	if _, got, _, err := ReadChunk(&buf, nil); err != nil || len(got) != 0 {
		t.Fatalf("empty chunk = %q, %v", got, err)
	}
}

func TestReadChunkRejects(t *testing.T) {
	var whole bytes.Buffer
	if err := WriteChunk(&whole, 1, []byte("payload"), [32]byte{1}); err != nil {
		t.Fatal(err)
	}
	// Every cut inside a frame is a short read, never a clean end.
	for cut := 1; cut < whole.Len(); cut++ {
		if _, _, _, err := ReadChunk(bytes.NewReader(whole.Bytes()[:cut]), nil); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("frame cut at %d = %v, want %v", cut, err, io.ErrUnexpectedEOF)
		}
	}

	head := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, 1), MaxChunk+1)
	if _, _, _, err := ReadChunk(bytes.NewReader(head), nil); err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("length over the limit = %v, want a limit error", err)
	}
}

func TestAckRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	for _, status := range []byte{AckOK, AckBadSum, AckWriteFail} {
		if err := WriteAck(&buf, 1<<40+uint64(status), status); err != nil {
			t.Fatal(err)
		}
	}
	if buf.Len() != 3*9 {
		t.Fatalf("three acks take %d bytes, want 27", buf.Len())
	}
	for _, want := range []byte{AckOK, AckBadSum, AckWriteFail} {
		id, status, err := ReadAck(&buf)
		if err != nil || id != 1<<40+uint64(want) || status != want {
			t.Fatalf("ack = %d, %d, %v, want status %d", id, status, err, want)
		}
	}
	if _, _, err := ReadAck(bytes.NewReader(make([]byte, 8))); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short ack = %v, want %v", err, io.ErrUnexpectedEOF)
	}
}

func TestFatal(t *testing.T) {
	cause := errors.New("manifest mismatch")
	var err error = &Fatal{Err: cause}
	var fatal *Fatal
	if !errors.As(err, &fatal) || !errors.Is(err, cause) || err.Error() != cause.Error() {
		t.Fatalf("Fatal does not wrap its cause: %v", err)
	}
}

func TestProgressJSON(t *testing.T) {
	got, err := json.Marshal(Progress{Role: "sender", Step: "send", Attempt: 1, ChunksTotal: 2, ChunksDone: 3, BytesTotal: 4, BytesDone: 5})
	if err != nil {
		t.Fatal(err)
	}
	// The reconciler parses these names from the Job log.
	want := `{"role":"sender","step":"send","attempt":1,"chunksTotal":2,"chunksDone":3,"bytesTotal":4,"bytesDone":5}`
	if string(got) != want {
		t.Fatalf("progress = %s, want %s", got, want)
	}
}
