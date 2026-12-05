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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	testChunk = 4

	dataRoot    = "pgdata"
	walRoot     = "pgwal"
	pgVersion   = "PG_VERSION"
	dirBase1    = "base/1"
	fileOne     = "base/1/one"
	dataVersion = dataRoot + ":" + pgVersion
	dataBase    = dataRoot + ":base"
	dataOne     = dataRoot + ":" + fileOne

	// Parts of the Validate errors, to tell which check refused.
	errChunkSize = "chunk size"
	errPath      = "path is absolute"
	errRecord    = "record directory"
	errSorted    = "not sorted"
	errNumbering = "chunk numbering"
)

// tree creates files under a new directory. A name that ends in a slash is a directory.
func tree(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if strings.HasSuffix(name, "/") {
			if err := os.MkdirAll(p, 0o700); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func testRoots(t *testing.T) []RootDir {
	t.Helper()
	data := tree(t, map[string]string{
		pgVersion:         "18\n",
		"a/b":             "x",
		"a-b":             "y",
		"base/1/empty":    "",
		fileOne:           "abcd",
		"base/1/plus":     "abcde",
		"base/1/many":     "abcdefghij",
		"base/1/sub/deep": "z",
		"emptydir/":       "",
	})
	if err := os.Chmod(filepath.Join(data, "base", "1", "one"), 0o640); err != nil {
		t.Fatal(err)
	}
	wal := tree(t, map[string]string{
		"000000010000000000000001": "12345678",
		"00000002.history":         "h",
	})
	return []RootDir{{Name: dataRoot, Dir: data}, {Name: walRoot, Dir: wal}}
}

func walk(t *testing.T, roots []RootDir, opt Options) *Manifest {
	t.Helper()
	if opt.ChunkSize == 0 {
		opt.ChunkSize = testChunk
	}
	m, err := Walk(roots, opt)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("a walked manifest must validate: %v", err)
	}
	return m
}

func paths(m *Manifest) []string {
	out := make([]string, 0, len(m.Entries))
	for _, e := range m.Entries {
		out = append(out, e.Root+":"+e.Path)
	}
	return out
}

func TestWalk(t *testing.T) {
	m := walk(t, testRoots(t), Options{Identity: map[string]string{"system": "7"}})
	want := []Entry{
		{Root: dataRoot, Path: pgVersion, Mode: 0o600, Size: 3, FirstChunk: 0, Chunks: 1},
		{Root: dataRoot, Path: "a", Mode: 0o700, Dir: true},
		{Root: dataRoot, Path: "a-b", Mode: 0o600, Size: 1, FirstChunk: 1, Chunks: 1},
		{Root: dataRoot, Path: "a/b", Mode: 0o600, Size: 1, FirstChunk: 2, Chunks: 1},
		{Root: dataRoot, Path: "base", Mode: 0o700, Dir: true},
		{Root: dataRoot, Path: dirBase1, Mode: 0o700, Dir: true},
		{Root: dataRoot, Path: "base/1/empty", Mode: 0o600},
		{Root: dataRoot, Path: "base/1/many", Mode: 0o600, Size: 10, FirstChunk: 3, Chunks: 3},
		{Root: dataRoot, Path: fileOne, Mode: 0o640, Size: 4, FirstChunk: 6, Chunks: 1},
		{Root: dataRoot, Path: "base/1/plus", Mode: 0o600, Size: 5, FirstChunk: 7, Chunks: 2},
		{Root: dataRoot, Path: "base/1/sub", Mode: 0o700, Dir: true},
		{Root: dataRoot, Path: "base/1/sub/deep", Mode: 0o600, Size: 1, FirstChunk: 9, Chunks: 1},
		{Root: dataRoot, Path: "emptydir", Mode: 0o700, Dir: true},
		{Root: walRoot, Path: "000000010000000000000001", Mode: 0o600, Size: 8, FirstChunk: 10, Chunks: 2},
		{Root: walRoot, Path: "00000002.history", Mode: 0o600, Size: 1, FirstChunk: 12, Chunks: 1},
	}
	if !slices.Equal(m.Entries, want) {
		t.Errorf("entries:\n got %+v\nwant %+v", m.Entries, want)
	}
	if m.Version != 1 || m.ChunkSize != testChunk || !slices.Equal(m.Roots, []string{dataRoot, walRoot}) {
		t.Errorf("header: %+v", m)
	}
	if m.Identity["system"] != "7" {
		t.Errorf("identity: %v", m.Identity)
	}
	if got := m.NumChunks(); got != 13 {
		t.Errorf("NumChunks = %d, want 13", got)
	}
	if got := m.TotalBytes(); got != 34 {
		t.Errorf("TotalBytes = %d, want 34", got)
	}
}

func TestWalkDefaultChunkSize(t *testing.T) {
	m, err := Walk([]RootDir{{Name: "r", Dir: tree(t, map[string]string{"f": "x"})}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if m.ChunkSize != 64<<20 || m.NumChunks() != 1 {
		t.Errorf("chunk size %d, chunks %d", m.ChunkSize, m.NumChunks())
	}
}

func TestHash(t *testing.T) {
	roots := testRoots(t)
	opt := Options{Identity: map[string]string{"system": "7", "timeline": "1"}}
	first := walk(t, roots, opt)
	base := first.Hash()
	if walk(t, roots, opt).Hash() != base {
		t.Error("the hash differs between two walks of the same tree")
	}

	// The receiver hashes what it decoded, so the hash must survive the wire.
	raw, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Manifest
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Hash() != base {
		t.Error("the hash differs after a JSON round trip")
	}

	opt.Identity["timeline"] = "2"
	if walk(t, roots, opt).Hash() == base {
		t.Error("the hash ignores an identity value")
	}
	opt.Identity["timeline"] = "1"

	data := roots[0].Dir
	if err := os.WriteFile(filepath.Join(data, "a-b"), []byte("yy"), 0o600); err != nil {
		t.Fatal(err)
	}
	if walk(t, roots, opt).Hash() == base {
		t.Error("the hash ignores a size")
	}
	if err := os.WriteFile(filepath.Join(data, "a-b"), []byte("y"), 0o600); err != nil {
		t.Fatal(err)
	}
	if walk(t, roots, opt).Hash() != base {
		t.Fatal("the hash did not return after the size was restored")
	}

	if err := os.Rename(filepath.Join(data, "a-b"), filepath.Join(data, "a-c")); err != nil {
		t.Fatal(err)
	}
	if walk(t, roots, opt).Hash() == base {
		t.Error("the hash ignores a path")
	}
}

func TestWalkSelect(t *testing.T) {
	roots := testRoots(t)
	all := paths(walk(t, roots, Options{}))
	without := func(drop ...string) []string {
		return slices.DeleteFunc(slices.Clone(all), func(p string) bool { return slices.Contains(drop, p) })
	}
	underBase1 := []string{
		"pgdata:base/1/empty", "pgdata:base/1/many", dataOne, "pgdata:base/1/plus",
		"pgdata:base/1/sub", "pgdata:base/1/sub/deep",
	}
	for name, tc := range map[string]struct {
		opt  Options
		want []string
	}{
		"exclude a file":            {Options{Exclude: []string{dataVersion}}, without(dataVersion)},
		"exclude a directory":       {Options{Exclude: []string{dataBase}}, without(append(underBase1, dataBase, "pgdata:base/1")...)},
		"exclude with dir/*":        {Options{Exclude: []string{"pgdata:base/1/*"}}, without(underBase1...)},
		"exclude names one root":    {Options{Exclude: []string{"pgwal:PG_VERSION"}}, all},
		"exclude that matches none": {Options{Exclude: []string{"pgdata:lost+found"}}, all},
		"only by glob": {
			Options{Only: []string{"pgwal:*.history"}},
			without("pgwal:000000010000000000000001"),
		},
		"only keeps the directories that lead to a file": {
			Options{Only: []string{dataOne, "pgdata:a-b"}},
			[]string{
				"pgdata:a-b", dataBase, "pgdata:base/1", dataOne,
				"pgwal:000000010000000000000001", "pgwal:00000002.history",
			},
		},
		"only and exclude": {
			Options{Only: []string{"pgwal:*"}, Exclude: []string{"pgwal:*.history"}},
			without("pgwal:00000002.history"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := paths(walk(t, roots, tc.opt)); !slices.Equal(got, tc.want) {
				t.Errorf("\n got %v\nwant %v", got, tc.want)
			}
		})
	}
}

func TestWalkHeld(t *testing.T) {
	roots := testRoots(t)
	m := walk(t, roots, Options{Held: []string{dataVersion, dataOne}})
	for _, e := range m.Entries {
		want := e.Root == dataRoot && (e.Path == pgVersion || e.Path == fileOne)
		if e.Held != want {
			t.Errorf("%s:%s held = %v, want %v", e.Root, e.Path, e.Held, want)
		}
	}
	for _, held := range []string{"pgdata:global/pg_control", dataBase, "pgwal:PG_VERSION"} {
		if _, err := Walk(roots, Options{Held: []string{held}}); err == nil {
			t.Errorf("held %q names no file of the copy and must fail", held)
		}
	}
	// A held file that an exclude drops would let the target start without its gate.
	if _, err := Walk(roots, Options{Held: []string{dataVersion}, Exclude: []string{dataVersion}}); err == nil {
		t.Error("a held file that is excluded must fail")
	}
}

func TestWalkSymlink(t *testing.T) {
	dir := tree(t, map[string]string{"real/f": "x", "keep": "y"})
	if err := os.Symlink(filepath.Join(dir, "real"), filepath.Join(dir, "pg_wal")); err != nil {
		t.Fatal(err)
	}
	roots := []RootDir{{Name: "r", Dir: dir}}
	if _, err := Walk(roots, Options{}); err == nil || !strings.Contains(err.Error(), "pg_wal") {
		t.Errorf("a symlink must fail and be named, got %v", err)
	}
	// Only selects files, it does not excuse what cannot be copied.
	if _, err := Walk(roots, Options{Only: []string{"r:keep"}}); err == nil {
		t.Error("a symlink must fail under Only too")
	}
	m := walk(t, roots, Options{Exclude: []string{"r:pg_wal"}})
	if got, want := paths(m), []string{"r:keep", "r:real", "r:real/f"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}

	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Walk([]RootDir{{Name: "r", Dir: link}}, Options{Exclude: []string{"r:pg_wal"}}); err == nil {
		t.Error("a root that is a symlink must fail")
	}
}

func TestWalkSkipsRecordDir(t *testing.T) {
	dir := tree(t, map[string]string{
		".pgcopydb-proxy/acked.log":   "record",
		".pgcopydb-proxy/held/f":      "held",
		"base/.pgcopydb-proxy/nested": "data",
		"f":                           "x",
	})
	if err := os.Symlink("f", filepath.Join(dir, ".pgcopydb-proxy", "link")); err != nil {
		t.Fatal(err)
	}
	m := walk(t, []RootDir{{Name: "r", Dir: dir}}, Options{})
	want := []string{"r:base", "r:base/.pgcopydb-proxy", "r:base/.pgcopydb-proxy/nested", "r:f"}
	if got := paths(m); !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestWalkRejects(t *testing.T) {
	dir := tree(t, map[string]string{"f": "x"})
	one := []RootDir{{Name: "r", Dir: dir}}
	for name, tc := range map[string]struct {
		roots []RootDir
		opt   Options
	}{
		"no roots":            {nil, Options{}},
		"empty root name":     {[]RootDir{{Dir: dir}}, Options{}},
		"repeated root name":  {[]RootDir{{Name: "r", Dir: dir}, {Name: "r", Dir: dir}}, Options{}},
		"colon in root name":  {[]RootDir{{Name: "a:b", Dir: dir}}, Options{}},
		"missing directory":   {[]RootDir{{Name: "r", Dir: filepath.Join(dir, "none")}}, Options{}},
		"root is a file":      {[]RootDir{{Name: "r", Dir: filepath.Join(dir, "f")}}, Options{}},
		"negative chunk size": {one, Options{ChunkSize: -1}},
		"huge chunk size":     {one, Options{ChunkSize: math.MaxInt32 + 1}},
		"exclude no colon":    {one, Options{Exclude: []string{"f"}}},
		"exclude other root":  {one, Options{Exclude: []string{"x:f"}}},
		"exclude bad glob":    {one, Options{Exclude: []string{"r:["}}},
		"only bad glob":       {one, Options{Only: []string{"r:[a"}}},
		"only other root":     {one, Options{Only: []string{"x:*"}}},
		"held not clean":      {one, Options{Held: []string{"r:../f"}}},
		"held other root":     {one, Options{Held: []string{"x:f"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Walk(tc.roots, tc.opt); err == nil {
				t.Error("want an error")
			}
		})
	}
}

func TestLocate(t *testing.T) {
	m := walk(t, testRoots(t), Options{})
	for i, e := range m.Entries {
		if e.Chunks == 0 {
			continue
		}
		last := e.FirstChunk + e.Chunks - 1
		lastOffset := int64(e.Chunks-1) * testChunk
		for _, tc := range []struct {
			id     uint64
			offset int64
			length int
		}{
			{e.FirstChunk, 0, int(min(e.Size, testChunk))},
			{last, lastOffset, int(e.Size - lastOffset)},
		} {
			entry, offset, length, err := m.Locate(tc.id)
			if err != nil || entry != i || offset != tc.offset || length != tc.length {
				t.Errorf("Locate(%d) for %s = %d, %d, %d, %v; want %d, %d, %d", tc.id, e.Path, entry, offset, length, err, i, tc.offset, tc.length)
			}
		}
	}
	// Every id maps to one piece, and the pieces cover every byte once.
	var total uint64
	for id := range m.NumChunks() {
		entry, offset, length, err := m.Locate(id)
		if err != nil {
			t.Fatalf("Locate(%d): %v", id, err)
		}
		if e := m.Entries[entry]; length < 1 || length > testChunk || offset%testChunk != 0 || offset+int64(length) > e.Size {
			t.Errorf("Locate(%d) = %d, %d, %d outside %s of size %d", id, entry, offset, length, e.Path, e.Size)
		}
		total += uint64(length)
	}
	if total != m.TotalBytes() {
		t.Errorf("the chunks cover %d bytes, want %d", total, m.TotalBytes())
	}
	for _, id := range []uint64{m.NumChunks(), m.NumChunks() + 1, math.MaxUint64} {
		if _, _, _, err := m.Locate(id); err == nil {
			t.Errorf("Locate(%d) must fail", id)
		}
	}
	if _, _, _, err := (&Manifest{ChunkSize: testChunk}).Locate(0); err == nil {
		t.Error("Locate on an empty manifest must fail")
	}
	dirs := &Manifest{ChunkSize: testChunk, Entries: []Entry{{Path: "a", Dir: true}, {Path: "b"}, {Path: "c", Dir: true}}}
	if _, _, _, err := dirs.Locate(0); err == nil {
		t.Error("Locate on a manifest without chunks must fail")
	}
}

func TestValidate(t *testing.T) {
	valid := func() *Manifest {
		return &Manifest{
			Version:   1,
			ChunkSize: testChunk,
			Roots:     []string{dataRoot, walRoot},
			Entries: []Entry{
				{Root: dataRoot, Path: "base", Mode: 0o700, Dir: true},
				{Root: dataRoot, Path: dirBase1, Mode: 0o600, Size: 9, FirstChunk: 0, Chunks: 3},
				{Root: dataRoot, Path: "base/2", Mode: 0o600},
				{Root: dataRoot, Path: "global", Mode: 0o700, Dir: true},
				{Root: dataRoot, Path: "global/pg_control", Mode: 0o600, Size: 4, Held: true, FirstChunk: 3, Chunks: 1},
				{Root: walRoot, Path: "0001", Mode: 0o600, Size: 5, FirstChunk: 4, Chunks: 2},
			},
		}
	}
	if err := valid().Validate(); err != nil {
		t.Fatalf("the base manifest must validate: %v", err)
	}
	if err := (&Manifest{Version: 1, ChunkSize: testChunk}).Validate(); err != nil {
		t.Errorf("an empty manifest must validate: %v", err)
	}
	for name, tc := range map[string]struct {
		breakIt func(m *Manifest)
		want    string
	}{
		"version":             {func(m *Manifest) { m.Version = 2 }, "unsupported version"},
		"zero chunk size":     {func(m *Manifest) { m.ChunkSize = 0 }, errChunkSize},
		"negative chunk size": {func(m *Manifest) { m.ChunkSize = -4 }, errChunkSize},
		"huge chunk size":     {func(m *Manifest) { m.ChunkSize = math.MaxInt32 + 1 }, errChunkSize},
		"empty root name":     {func(m *Manifest) { m.Roots = append(m.Roots, "") }, "root name"},
		"repeated root name":  {func(m *Manifest) { m.Roots = append(m.Roots, dataRoot) }, "root name"},
		"unknown root":        {func(m *Manifest) { m.Entries[5].Root = "other" }, "unknown root"},
		"absolute path":       {func(m *Manifest) { m.Entries[5].Path = "/etc/passwd" }, errPath},
		"dot dot first":       {func(m *Manifest) { m.Entries[0].Path = "../base" }, errPath},
		"dot dot inside":      {func(m *Manifest) { m.Entries[5].Path = "a/../../x" }, errPath},
		"dot dot alone":       {func(m *Manifest) { m.Entries[5].Path = ".." }, errPath},
		"empty path":          {func(m *Manifest) { m.Entries[0].Path = "" }, errPath},
		"dot path":            {func(m *Manifest) { m.Entries[0].Path = "." }, errPath},
		"double slash":        {func(m *Manifest) { m.Entries[5].Path = "a//b" }, errPath},
		"trailing slash":      {func(m *Manifest) { m.Entries[5].Path = "0001/" }, errPath},
		errRecord:             {func(m *Manifest) { m.Entries[0].Path = ".pgcopydb-proxy" }, errRecord},
		"inside record directory": {
			func(m *Manifest) { m.Entries[0].Path = ".pgcopydb-proxy/acked.log" }, errRecord,
		},
		"unsorted paths": {
			func(m *Manifest) { m.Entries[1].Path, m.Entries[2].Path = "base/2", dirBase1 }, errSorted,
		},
		"repeated path":        {func(m *Manifest) { m.Entries[2].Path = dirBase1 }, errSorted},
		"unsorted roots":       {func(m *Manifest) { m.Entries[0].Root = walRoot }, errSorted},
		"mode beyond the bits": {func(m *Manifest) { m.Entries[1].Mode = 0o4755 }, "permission bits"},
		"negative size":        {func(m *Manifest) { m.Entries[2].Size = -1 }, "bad size"},
		"size on directory":    {func(m *Manifest) { m.Entries[3].Size = 4 }, "bad size"},
		"held directory":       {func(m *Manifest) { m.Entries[3].Held = true }, "held directory"},
		"first chunk not zero": {func(m *Manifest) { m.Entries[1].FirstChunk = 1 }, errNumbering},
		"gap in chunk ids":     {func(m *Manifest) { m.Entries[5].FirstChunk = 5 }, errNumbering},
		"overlap in chunk ids": {func(m *Manifest) { m.Entries[4].FirstChunk = 2 }, errNumbering},
		"too few chunks":       {func(m *Manifest) { m.Entries[1].Chunks = 2 }, errNumbering},
		"too many chunks":      {func(m *Manifest) { m.Entries[5].Chunks = 3 }, errNumbering},
		"chunks on empty file": {func(m *Manifest) { m.Entries[2].Chunks = 1 }, errNumbering},
		"chunks on directory":  {func(m *Manifest) { m.Entries[0].Chunks = 1 }, errNumbering},
		"total size overflows": {func(m *Manifest) {
			m.ChunkSize = math.MaxInt32
			for _, i := range []int{1, 4, 5} {
				e := &m.Entries[i]
				e.Size = math.MaxInt64
				e.Chunks = chunksOf(e.Size, m.ChunkSize)
			}
			m.Entries[4].FirstChunk = m.Entries[1].Chunks
			m.Entries[5].FirstChunk = 2 * m.Entries[1].Chunks
		}, "overflows"},
	} {
		t.Run(name, func(t *testing.T) {
			m := valid()
			tc.breakIt(m)
			if err := m.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want an error with %q", err, tc.want)
			}
		})
	}
}
