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

package manifest

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	defaultChunkSize = 64 << 20
	// A chunk length travels as 32 bits and must fit an int on every platform.
	maxChunkSize = math.MaxInt32
	// The writer keeps its record here, so it is never part of a copy.
	recordDir = ".pgcopydb-proxy"
)

// Walk records every directory and regular file under the roots. It follows
// nothing: a symlink or special file that no Exclude drops is an error,
// because skipping it in silence would lose it.
func Walk(roots []RootDir, opt Options) (*Manifest, error) {
	m := &Manifest{Version: 1, ChunkSize: opt.ChunkSize, Identity: maps.Clone(opt.Identity)}
	if m.ChunkSize == 0 {
		m.ChunkSize = defaultChunkSize
	}
	if m.ChunkSize < 0 || m.ChunkSize > maxChunkSize {
		return nil, fmt.Errorf("manifest: chunk size %d is out of range", m.ChunkSize)
	}
	if len(roots) == 0 {
		return nil, errors.New("manifest: no roots")
	}
	for _, r := range roots {
		if r.Name == "" || strings.Contains(r.Name, ":") || slices.Contains(m.Roots, r.Name) {
			return nil, fmt.Errorf("manifest: root name %q is empty, repeated or holds a colon", r.Name)
		}
		m.Roots = append(m.Roots, r.Name)
	}
	validGlob := func(p string) bool {
		_, err := path.Match(p, "")
		return err == nil
	}
	exclude, err := byRoot(m.Roots, opt.Exclude, "exclude", validGlob)
	if err != nil {
		return nil, err
	}
	only, err := byRoot(m.Roots, opt.Only, "only", validGlob)
	if err != nil {
		return nil, err
	}
	held, err := byRoot(m.Roots, opt.Held, "held", fs.ValidPath)
	if err != nil {
		return nil, err
	}
	for _, r := range roots {
		entries, err := walkRoot(r, exclude[r.Name], only[r.Name], held[r.Name])
		if err != nil {
			return nil, err
		}
		m.Entries = append(m.Entries, entries...)
	}
	var next uint64
	for i := range m.Entries {
		e := &m.Entries[i]
		e.Chunks = chunksOf(e.Size, m.ChunkSize)
		if e.Chunks > 0 {
			e.FirstChunk = next
			next += e.Chunks
		}
	}
	return m, nil
}

// byRoot splits "root:pattern" options and groups the patterns by root.
func byRoot(roots, specs []string, what string, valid func(string) bool) (map[string][]string, error) {
	out := map[string][]string{}
	for _, spec := range specs {
		root, pattern, ok := strings.Cut(spec, ":")
		if !ok || !slices.Contains(roots, root) || !valid(pattern) {
			return nil, fmt.Errorf("manifest: %s %q: want ROOT:PATTERN with a known root and a valid pattern", what, spec)
		}
		out[root] = append(out[root], pattern)
	}
	return out, nil
}

func matchAny(patterns []string, name string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool {
		// byRoot has checked the pattern, so Match cannot fail here.
		ok, _ := path.Match(p, name)
		return ok
	})
}

func walkRoot(r RootDir, exclude, only, held []string) ([]Entry, error) {
	var entries []Entry
	err := filepath.WalkDir(r.Dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == r.Dir {
			if !d.IsDir() {
				return fmt.Errorf("%s is not a directory", r.Dir)
			}
			return nil
		}
		rel, err := filepath.Rel(r.Dir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		// A skipped directory takes its content along, so a match on a parent drops the children.
		if rel == recordDir || matchAny(exclude, rel) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		// JSON replaces invalid bytes, so such a name would arrive as another name.
		if !utf8.ValidString(rel) {
			return fmt.Errorf("%q is not valid UTF-8, exclude it", rel)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		e := Entry{Root: r.Name, Path: rel, Mode: uint32(info.Mode().Perm())}
		switch {
		case info.IsDir():
			e.Dir = true
		case info.Mode().IsRegular():
			e.Size = info.Size()
		default:
			return fmt.Errorf("%s is neither a directory nor a regular file (%s), exclude it", rel, info.Mode().Type())
		}
		entries = append(entries, e)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("manifest: root %s: %w", r.Name, err)
	}
	if len(only) > 0 {
		keep := map[string]bool{}
		for _, e := range entries {
			if e.Dir || !matchAny(only, e.Path) {
				continue
			}
			for p := e.Path; p != "."; p = path.Dir(p) {
				keep[p] = true
			}
		}
		entries = slices.DeleteFunc(entries, func(e Entry) bool { return !keep[e.Path] })
	}
	// A held path that names no file would let the target start without its gate.
	for _, h := range held {
		i := slices.IndexFunc(entries, func(e Entry) bool { return e.Path == h })
		if i < 0 || entries[i].Dir {
			return nil, fmt.Errorf("manifest: held path %s:%s is not a file of the copy", r.Name, h)
		}
		entries[i].Held = true
	}
	// WalkDir orders by name inside a directory, which differs from the order of whole paths.
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Path, b.Path) })
	return entries, nil
}

func chunksOf(size, chunkSize int64) uint64 {
	if size <= 0 {
		return 0
	}
	n := uint64(size / chunkSize)
	if size%chunkSize != 0 {
		n++
	}
	return n
}

// Hash is the SHA-256 of json.Marshal(m). It names the copy on both ends.
func (m *Manifest) Hash() [32]byte {
	raw, err := json.Marshal(m)
	if err != nil {
		// Unreachable: the type holds only strings, integers and booleans.
		panic(err)
	}
	return sha256.Sum256(raw)
}

// NumChunks is the number of chunks of the copy.
func (m *Manifest) NumChunks() uint64 {
	var n uint64
	for i := range m.Entries {
		n += m.Entries[i].Chunks
	}
	return n
}

// TotalBytes is the number of file bytes of the copy.
func (m *Manifest) TotalBytes() uint64 {
	var n uint64
	for i := range m.Entries {
		n += uint64(m.Entries[i].Size)
	}
	return n
}

// Locate maps a chunk id to its entry, offset and length.
func (m *Manifest) Locate(id uint64) (entry int, offset int64, length int, err error) {
	lo, hi := 0, len(m.Entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		// An entry without chunks has no id to compare, so step to the next one that has.
		j := mid
		for j < hi && m.Entries[j].Chunks == 0 {
			j++
		}
		if j == hi {
			hi = mid
			continue
		}
		e := &m.Entries[j]
		switch {
		case id < e.FirstChunk:
			hi = mid
		case id-e.FirstChunk >= e.Chunks:
			lo = j + 1
		default:
			offset = int64(id-e.FirstChunk) * m.ChunkSize
			return j, offset, int(min(m.ChunkSize, e.Size-offset)), nil
		}
	}
	return 0, 0, 0, fmt.Errorf("manifest: chunk %d is out of range", id)
}

// Validate checks a manifest that came from the network. Every path a writer
// derives from it stays inside a known root and outside the writer's record.
func (m *Manifest) Validate() error {
	if m.Version != 1 {
		return fmt.Errorf("manifest: unsupported version %d", m.Version)
	}
	if m.ChunkSize <= 0 || m.ChunkSize > maxChunkSize {
		return fmt.Errorf("manifest: chunk size %d is out of range", m.ChunkSize)
	}
	for i, r := range m.Roots {
		if r == "" || slices.Contains(m.Roots[:i], r) {
			return fmt.Errorf("manifest: root name %q is empty or repeated", r)
		}
	}
	var next, total uint64
	prevRoot, prevPath := -1, ""
	for i := range m.Entries {
		e := &m.Entries[i]
		at := fmt.Sprintf("manifest: entry %d (%s:%q)", i, e.Root, e.Path)
		root := slices.Index(m.Roots, e.Root)
		switch {
		case root < 0:
			return fmt.Errorf("%s: unknown root", at)
		case !fs.ValidPath(e.Path) || e.Path == ".":
			return fmt.Errorf("%s: path is absolute, empty or not clean", at)
		case e.Path == recordDir || strings.HasPrefix(e.Path, recordDir+"/"):
			return fmt.Errorf("%s: path is inside the record directory", at)
		case root < prevRoot || (root == prevRoot && e.Path <= prevPath):
			return fmt.Errorf("%s: entries are not sorted or repeat", at)
		case e.Mode > 0o777:
			return fmt.Errorf("%s: mode %o holds more than permission bits", at, e.Mode)
		case e.Size < 0 || (e.Dir && (e.Size != 0 || e.Held)):
			return fmt.Errorf("%s: bad size or held directory", at)
		// The sum stays below 2^63, so neither the bytes nor the chunk ids can wrap.
		case uint64(e.Size) > math.MaxInt64-total:
			return fmt.Errorf("%s: total size overflows", at)
		case e.Chunks != chunksOf(e.Size, m.ChunkSize) || (e.Chunks > 0 && e.FirstChunk != next):
			return fmt.Errorf("%s: broken chunk numbering", at)
		}
		prevRoot, prevPath = root, e.Path
		total += uint64(e.Size)
		next += e.Chunks
	}
	return nil
}
