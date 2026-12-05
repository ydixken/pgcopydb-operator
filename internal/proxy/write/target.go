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

package write

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	recordDir  = ".pgcopydb-proxy"
	heldDir    = recordDir + "/held"
	hashFile   = recordDir + "/manifest.sha256"
	logFile    = recordDir + "/acked.log"
	markerFile = recordDir + "/committed"
	recordLen  = 8 + sha256.Size
)

type digest = [sha256.Size]byte

// target is one copy on the volumes of this writer, as the last begin found it.
type target struct {
	m         *manifest.Manifest
	roots     map[string]*os.Root
	rec       *os.Root // the first root, it holds the record
	progress  func(wire.Progress)
	attempt   int
	chunks    uint64
	total     uint64
	committed bool
	// verified holds from a verify without findings until the next chunk write.
	verified atomic.Bool

	mu       sync.Mutex // guards the fields below and the mode change in open
	log      *os.File
	logLen   int64
	acked    map[uint64]digest
	bytes    uint64
	reported time.Time
}

// openTarget finds the record of the copy that m names. A target without a
// record gets the copy laid out and a new record.
func openTarget(roots map[string]*os.Root, rec *os.Root, m *manifest.Manifest) (*target, error) {
	t := &target{m: m, roots: roots, rec: rec, chunks: m.NumChunks(), total: m.TotalBytes(), acked: map[uint64]digest{}}
	hash := m.Hash()
	want := hex.EncodeToString(hash[:])
	have, err := rec.ReadFile(hashFile)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		err = t.create(want)
	case err != nil:
	case string(bytes.TrimSpace(have)) != want:
		err = errors.New("write: the target holds the record of another copy and must be pruned")
	default:
		err = t.resume()
	}
	if err == nil {
		err = t.load()
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

// place is where the file of an entry lives right now.
func (t *target) place(e *manifest.Entry) string {
	if e.Held && !t.committed {
		return heldDir + "/" + e.Path
	}
	return e.Path
}

// free fails unless nothing lives at name. A directory may stay where the copy wants one.
func free(root *os.Root, name string, dirOK bool) error {
	st, err := root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist), err == nil && dirOK && st.IsDir():
		return nil
	case err != nil:
		return err
	}
	return fmt.Errorf("write: %s exists in %s", name, root.Name())
}

func syncDir(root *os.Root, name string) error {
	d, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// writeSynced creates a file of the record and makes its content durable.
func writeSynced(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

// move renames a file inside a root and makes both directory entries durable.
// It never replaces a file, because that file would be lost without a trace.
func move(root *os.Root, from, to string) error {
	if err := free(root, to, false); err != nil {
		return err
	}
	if err := root.Rename(from, to); err != nil {
		return err
	}
	return errors.Join(syncDir(root, path.Dir(from)), syncDir(root, path.Dir(to)))
}

type dirRef struct {
	root *os.Root
	name string
}

// create lays the copy out on a target without a record. Anything in the way
// is an error before the first change, so a foreign file is never written into.
func (t *target) create(hash string) error {
	const prune = "%w: the target has no record and must be pruned"
	for _, root := range t.roots {
		if err := free(root, recordDir, false); err != nil {
			return fmt.Errorf(prune, err)
		}
	}
	for i := range t.m.Entries {
		e := &t.m.Entries[i]
		if err := free(t.roots[e.Root], e.Path, e.Dir); err != nil {
			return fmt.Errorf(prune, err)
		}
	}
	dirty := map[dirRef]bool{}
	for i := range t.m.Entries {
		e := &t.m.Entries[i]
		root, name := t.roots[e.Root], t.place(e)
		if e.Dir {
			if err := root.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			dirty[dirRef{root, name}] = true
		} else if err := newFile(root, name, e); err != nil {
			return err
		}
		for d := path.Dir(name); !dirty[dirRef{root, d}]; d = path.Dir(d) {
			dirty[dirRef{root, d}] = true
		}
	}
	// Children first: a parent may lose the bits that reaching its children takes.
	for _, e := range slices.Backward(t.m.Entries) {
		if e.Dir {
			if err := t.roots[e.Root].Chmod(e.Path, fs.FileMode(e.Mode)); err != nil {
				return err
			}
		}
	}
	for d := range dirty {
		if err := syncDir(d.root, d.name); err != nil {
			return err
		}
	}
	if err := t.rec.MkdirAll(recordDir, 0o700); err != nil {
		return err
	}
	if err := writeSynced(t.rec, logFile, nil); err != nil {
		return err
	}
	// The hash comes last: its presence says that everything else is in place.
	if err := writeSynced(t.rec, hashFile, []byte(hash)); err != nil {
		return err
	}
	return errors.Join(syncDir(t.rec, recordDir), syncDir(t.rec, "."))
}

func newFile(root *os.Root, name string, e *manifest.Entry) error {
	if e.Held {
		if err := root.MkdirAll(path.Dir(name), 0o700); err != nil {
			return err
		}
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(f.Truncate(e.Size), f.Chmod(fs.FileMode(e.Mode)), f.Close())
}

// resume takes an existing record. A commit that died half way left held files
// at their real path. They go back, so the target cannot start before a verify
// and a commit ran to their end.
func (t *target) resume() error {
	_, err := t.rec.Lstat(markerFile)
	if err == nil {
		t.committed = true
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for i := range t.m.Entries {
		e := &t.m.Entries[i]
		if !e.Held {
			continue
		}
		root := t.roots[e.Root]
		if _, err := root.Lstat(e.Path); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if err := move(root, e.Path, t.place(e)); err != nil {
			return err
		}
	}
	return nil
}

// load reads acked.log. A later record of an id replaces an earlier one, and a
// record with a zero sum takes the id out.
func (t *target) load() error {
	log, err := t.rec.OpenFile(logFile, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	raw, err := io.ReadAll(log)
	if err != nil {
		return errors.Join(err, log.Close())
	}
	// A torn last record is not counted, so the next record overwrites it.
	t.log, t.logLen = log, int64(len(raw)/recordLen*recordLen)
	for ; len(raw) >= recordLen; raw = raw[recordLen:] {
		id, sum := binary.BigEndian.Uint64(raw), digest(raw[8:recordLen])
		switch {
		case id >= t.chunks:
		case sum == digest{}:
			delete(t.acked, id)
		default:
			t.acked[id] = sum
		}
	}
	for id := range t.acked {
		t.bytes += t.size(id)
	}
	return nil
}

func (t *target) size(id uint64) uint64 {
	// The callers pass ids below the chunk count only, so Locate cannot fail.
	_, _, n, _ := t.m.Locate(id)
	return uint64(n)
}

// record puts id and sum at the end of acked.log and syncs it. A zero sum
// takes the id out of the acknowledged set, also for the next process.
func (t *target) record(id uint64, sum digest) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	rec := append(binary.BigEndian.AppendUint64(make([]byte, 0, recordLen), id), sum[:]...)
	// A fixed offset, so a failed write is overwritten and never shifts the records after it.
	if _, err := t.log.WriteAt(rec, t.logLen); err != nil {
		return err
	}
	if err := t.log.Sync(); err != nil {
		return err
	}
	t.logLen += recordLen
	if _, ok := t.acked[id]; ok {
		t.bytes -= t.size(id)
		delete(t.acked, id)
	}
	if sum != (digest{}) {
		t.acked[id] = sum
		t.bytes += t.size(id)
	}
	return nil
}

// open opens the file of an entry. The source may keep a file read-only, and
// its bytes still have to get in. A crash between the two mode changes leaves
// the file at 0600, which opens it to nobody but the owner.
func (t *target) open(e *manifest.Entry, flag int) (*os.File, error) {
	root, name := t.roots[e.Root], t.place(e)
	f, err := root.OpenFile(name, flag, 0)
	if !errors.Is(err, fs.ErrPermission) {
		return f, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := root.Chmod(name, 0o600); err != nil {
		return nil, err
	}
	f, err = root.OpenFile(name, flag, 0)
	if cerr := root.Chmod(name, fs.FileMode(e.Mode)); cerr != nil {
		if err == nil {
			err = f.Close()
		}
		return nil, errors.Join(cerr, err)
	}
	return f, err
}

// store writes one chunk. It answers AckOK only when the bytes and then the
// record are on disk, in that order, so the record never names bytes that a
// crash could take away.
func (t *target) store(id uint64, payload []byte, sum digest) byte {
	if sha256.Sum256(payload) != sum {
		return wire.AckBadSum
	}
	entry, offset, length, err := t.m.Locate(id)
	if err != nil || length != len(payload) {
		return wire.AckWriteFail
	}
	t.mu.Lock()
	have, known := t.acked[id]
	t.mu.Unlock()
	if t.committed {
		// A committed target is final. A repeat of what it holds needs no write.
		if known && have == sum {
			return wire.AckOK
		}
		return wire.AckWriteFail
	}
	t.verified.Store(false)
	// Other bytes are about to replace what the record names, so the record lets go first.
	if known && have != sum && t.record(id, digest{}) != nil {
		return wire.AckWriteFail
	}
	f, err := t.open(&t.m.Entries[entry], os.O_WRONLY)
	if err != nil {
		return wire.AckWriteFail
	}
	_, err = f.WriteAt(payload, offset)
	if errors.Join(err, f.Sync(), f.Close()) != nil || t.record(id, sum) != nil {
		return wire.AckWriteFail
	}
	t.report(stepWrite, time.Second)
	return wire.AckOK
}

// verify reads every chunk again and compares it with the record. An id that
// the record does not hold is as bad as one whose bytes changed.
// shortcut: one goroutine hashes everything, read the files in parallel when verify is the slow step.
func (t *target) verify(ctx context.Context) ([]uint64, error) {
	t.verified.Store(false)
	var bad []uint64
	var buf []byte
	for i := range t.m.Entries {
		e := &t.m.Entries[i]
		if e.Chunks == 0 {
			continue
		}
		f, openErr := t.open(e, os.O_RDONLY)
		for k := range e.Chunks {
			if err := ctx.Err(); err != nil {
				if openErr == nil {
					_ = f.Close()
				}
				return nil, err
			}
			offset := int64(k) * t.m.ChunkSize
			n := int(min(t.m.ChunkSize, e.Size-offset))
			if cap(buf) < n {
				buf = make([]byte, n)
			}
			want, ok := t.acked[e.FirstChunk+k]
			if ok && openErr == nil {
				_, err := f.ReadAt(buf[:n], offset)
				ok = err == nil && sha256.Sum256(buf[:n]) == want
			}
			if !ok || openErr != nil {
				bad = append(bad, e.FirstChunk+k)
			}
		}
		if openErr == nil {
			if err := f.Close(); err != nil {
				return nil, err
			}
		}
	}
	for _, id := range bad {
		if _, ok := t.acked[id]; ok {
			if err := t.record(id, digest{}); err != nil {
				return nil, err
			}
		}
	}
	t.verified.Store(len(bad) == 0)
	t.report(stepVerify, 0)
	return bad, nil
}

// commit moves the held files into place and writes the marker last, so the
// marker says that every file is where the manifest wants it.
func (t *target) commit() error {
	if t.committed {
		return nil
	}
	for i := range t.m.Entries {
		e := &t.m.Entries[i]
		if !e.Held {
			continue
		}
		if err := move(t.roots[e.Root], t.place(e), e.Path); err != nil {
			return err
		}
	}
	if err := errors.Join(writeSynced(t.rec, markerFile, nil), syncDir(t.rec, recordDir)); err != nil {
		return err
	}
	t.committed = true
	t.report(stepCommit, 0)
	return nil
}

// report calls the progress callback, one call at a time. A gap keeps chunk
// writes from flooding the output.
func (t *target) report(step string, gap time.Duration) {
	if t.progress == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if time.Since(t.reported) < gap {
		return
	}
	t.reported = time.Now()
	t.progress(wire.Progress{
		Role: "writer", Step: step, Attempt: t.attempt,
		ChunksTotal: t.chunks, ChunksDone: uint64(len(t.acked)),
		BytesTotal: t.total, BytesDone: t.bytes,
	})
}
