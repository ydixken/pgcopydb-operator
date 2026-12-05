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
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const (
	testChunk = 4

	dirBase1      = "base/1"
	fileOne       = "base/1/one"
	segment       = "000000010000000000000001"
	history       = "00000002.history"
	dataVersion   = RootPGData + ":" + PathVersion
	dataControl   = RootPGData + ":" + PathControl
	dataBase      = RootPGData + ":base"
	dataOne       = RootPGData + ":" + fileOne
	noTablespaces = RootPGData + ":pg_tblspc"

	testState = "shut down"

	// Parts of the Validate errors, to tell which check refused.
	errChunkSize = "chunk size"
	errPath      = "path is absolute"
	errRecord    = "record directory"
	errSorted    = "not sorted"
	errNumbering = "chunk numbering"
	errRoots     = "roots are"
	errInWAL     = "travels in root pgwal"
	errHeld      = "the held files are exactly"
	errGates     = "must both be files"
	errSystem    = "want a decimal number"
	errState     = "identity pg.clusterState"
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

// testDirs makes a data directory that keeps a pg_wal of its own, and a WAL directory.
func testDirs(t *testing.T) (data, wal string) {
	t.Helper()
	data = tree(t, map[string]string{
		PathVersion:               "18\n",
		PathControl:               "ctl",
		"a/b":                     "x",
		"a-b":                     "y",
		"base/1/empty":            "",
		fileOne:                   "abcd",
		"base/1/plus":             "abcde",
		"base/1/many":             "abcdefghij",
		"base/1/sub/deep":         "z",
		"emptydir/":               "",
		"pg_wal/" + segment + "/": "",
	})
	if err := os.Chmod(filepath.Join(data, "base", "1", "one"), 0o640); err != nil {
		t.Fatal(err)
	}
	return data, tree(t, map[string]string{segment: "12345678", history: "h"})
}

// identified adds what a sender adds to every manifest, so a walked manifest can validate.
func identified(opt Options) Options {
	if opt.ChunkSize == 0 {
		opt.ChunkSize = testChunk
	}
	if opt.Held == nil {
		opt.Held = []string{dataVersion, dataControl}
	}
	opt.Identity = maps.Clone(opt.Identity)
	if opt.Identity == nil {
		opt.Identity = map[string]string{}
	}
	opt.Identity[IdentitySystemIdentifier], opt.Identity[IdentityClusterState] = "7715852956029782674", testState
	return opt
}

func walk(t *testing.T, data, wal string, opt Options) *Manifest {
	t.Helper()
	m, err := Walk(data, wal, identified(opt))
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
	data, wal := testDirs(t)
	m := walk(t, data, wal, Options{Identity: map[string]string{"system": "7"}})
	want := []Entry{
		{Root: RootPGData, Path: PathVersion, Mode: 0o600, Size: 3, Held: true, FirstChunk: 0, Chunks: 1},
		{Root: RootPGData, Path: "a", Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: "a-b", Mode: 0o600, Size: 1, FirstChunk: 1, Chunks: 1},
		{Root: RootPGData, Path: "a/b", Mode: 0o600, Size: 1, FirstChunk: 2, Chunks: 1},
		{Root: RootPGData, Path: "base", Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: dirBase1, Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: "base/1/empty", Mode: 0o600},
		{Root: RootPGData, Path: "base/1/many", Mode: 0o600, Size: 10, FirstChunk: 3, Chunks: 3},
		{Root: RootPGData, Path: fileOne, Mode: 0o640, Size: 4, FirstChunk: 6, Chunks: 1},
		{Root: RootPGData, Path: "base/1/plus", Mode: 0o600, Size: 5, FirstChunk: 7, Chunks: 2},
		{Root: RootPGData, Path: "base/1/sub", Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: "base/1/sub/deep", Mode: 0o600, Size: 1, FirstChunk: 9, Chunks: 1},
		{Root: RootPGData, Path: "emptydir", Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: "global", Mode: 0o700, Dir: true},
		{Root: RootPGData, Path: PathControl, Mode: 0o600, Size: 3, Held: true, FirstChunk: 10, Chunks: 1},
		{Root: RootPGWAL, Path: segment, Mode: 0o600, Size: 8, FirstChunk: 11, Chunks: 2},
		{Root: RootPGWAL, Path: history, Mode: 0o600, Size: 1, FirstChunk: 13, Chunks: 1},
	}
	if !slices.Equal(m.Entries, want) {
		t.Errorf("entries:\n got %+v\nwant %+v", m.Entries, want)
	}
	if m.Version != 2 || m.ChunkSize != testChunk || !slices.Equal(m.Roots, []string{"pgdata", "pgwal"}) {
		t.Errorf("header: %+v", m)
	}
	if m.Identity["system"] != "7" {
		t.Errorf("identity: %v", m.Identity)
	}
	if got := m.NumChunks(); got != 14 {
		t.Errorf("NumChunks = %d, want 14", got)
	}
	if got := m.TotalBytes(); got != 37 {
		t.Errorf("TotalBytes = %d, want 37", got)
	}
}

func TestWalkDefaultChunkSize(t *testing.T) {
	m, err := Walk(tree(t, map[string]string{"f": "x"}), t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if m.ChunkSize != 64<<20 || m.NumChunks() != 1 {
		t.Errorf("chunk size %d, chunks %d", m.ChunkSize, m.NumChunks())
	}
}

func TestHash(t *testing.T) {
	data, wal := testDirs(t)
	opt := Options{Identity: map[string]string{"system": "7", "timeline": "1"}}
	first := walk(t, data, wal, opt)
	base := first.Hash()
	if walk(t, data, wal, opt).Hash() != base {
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
	if walk(t, data, wal, opt).Hash() == base {
		t.Error("the hash ignores an identity value")
	}
	opt.Identity["timeline"] = "1"

	if err := os.WriteFile(filepath.Join(data, "a-b"), []byte("yy"), 0o600); err != nil {
		t.Fatal(err)
	}
	if walk(t, data, wal, opt).Hash() == base {
		t.Error("the hash ignores a size")
	}
	if err := os.WriteFile(filepath.Join(data, "a-b"), []byte("y"), 0o600); err != nil {
		t.Fatal(err)
	}
	if walk(t, data, wal, opt).Hash() != base {
		t.Fatal("the hash did not return after the size was restored")
	}

	if err := os.Rename(filepath.Join(data, "a-b"), filepath.Join(data, "a-c")); err != nil {
		t.Fatal(err)
	}
	if walk(t, data, wal, opt).Hash() == base {
		t.Error("the hash ignores a path")
	}

	// The directory names of a side are not in the manifest, so a moved source keeps the hash.
	moved := filepath.Join(t.TempDir(), "pg17_wal")
	if err := os.Rename(wal, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(data, "a-c"), filepath.Join(data, "a-b")); err != nil {
		t.Fatal(err)
	}
	if walk(t, data, moved, opt).Hash() != base {
		t.Error("the hash follows the name of a directory")
	}
}

func TestWalkSelect(t *testing.T) {
	data, wal := testDirs(t)
	if err := os.Mkdir(filepath.Join(wal, "archive_status"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wal, "archive_status", segment+".done"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	const status, done = "pgwal:archive_status", "pgwal:archive_status/" + segment + ".done"
	all := paths(walk(t, data, wal, Options{}))
	if !slices.Contains(all, done) {
		t.Fatalf("a walk without a selection must take the whole WAL directory: %v", all)
	}
	without := func(drop ...string) []string {
		return slices.DeleteFunc(slices.Clone(all), func(p string) bool { return slices.Contains(drop, p) })
	}
	underBase1 := []string{
		"pgdata:base/1/empty", "pgdata:base/1/many", dataOne, "pgdata:base/1/plus",
		"pgdata:base/1/sub", "pgdata:base/1/sub/deep",
	}
	onlyHistory := func(rel string) bool { return rel == history }
	for name, tc := range map[string]struct {
		opt  Options
		want []string
	}{
		"exclude a file":            {Options{Exclude: []string{"pgdata:a-b"}}, without("pgdata:a-b")},
		"exclude a directory":       {Options{Exclude: []string{dataBase}}, without(append(underBase1, dataBase, "pgdata:base/1")...)},
		"exclude with dir/*":        {Options{Exclude: []string{"pgdata:base/1/*"}}, without(underBase1...)},
		"exclude names one root":    {Options{Exclude: []string{"pgwal:a-b"}}, all},
		"exclude that matches none": {Options{Exclude: []string{"pgdata:lost+found"}}, all},
		"exclude in the WAL":        {Options{Exclude: []string{"pgwal:archive_status"}}, without(status, done)},
		"a selection drops a file and a whole directory": {
			Options{WAL: onlyHistory}, without("pgwal:"+segment, status, done),
		},
		"exclude after the selection": {
			Options{WAL: func(string) bool { return true }, Exclude: []string{"pgwal:*.history"}}, without("pgwal:" + history),
		},
		"a selection never reaches the data directory": {
			Options{WAL: func(string) bool { return false }}, without("pgwal:"+segment, "pgwal:"+history, status, done),
		},
	} {
		t.Run(name, func(t *testing.T) {
			if got := paths(walk(t, data, wal, tc.opt)); !slices.Equal(got, tc.want) {
				t.Errorf("\n got %v\nwant %v", got, tc.want)
			}
		})
	}
}

func TestWalkHeld(t *testing.T) {
	data, wal := testDirs(t)
	m := walk(t, data, wal, Options{})
	for _, e := range m.Entries {
		want := e.Root == RootPGData && (e.Path == PathVersion || e.Path == PathControl)
		if e.Held != want {
			t.Errorf("%s:%s held = %v, want %v", e.Root, e.Path, e.Held, want)
		}
	}
	for _, held := range []string{"pgdata:global/none", dataBase, "pgwal:PG_VERSION"} {
		if _, err := Walk(data, wal, Options{Held: []string{held}}); err == nil {
			t.Errorf("held %q names no file of the copy and must fail", held)
		}
	}
	// A held file that an exclude drops would let the target start without its gate.
	for _, held := range []string{dataVersion, dataControl} {
		_, err := Walk(data, wal, identified(Options{Exclude: []string{held}}))
		if want := "manifest: held path " + held + " is not a file of the copy"; err == nil || err.Error() != want {
			t.Errorf("exclude %s: got %v, want %q", held, err, want)
		}
	}
}

// The WAL travels in root pgwal, so whatever pg_wal is in the data directory, it is no entry of root pgdata.
func TestWalkDropsWALOfDataDirectory(t *testing.T) {
	_, wal := testDirs(t)
	files := map[string]string{PathVersion: "18\n", PathControl: "ctl", "base/pg_wal/keep": "x"}
	want := []string{dataVersion, dataBase, "pgdata:base/pg_wal", "pgdata:base/pg_wal/keep", "pgdata:global", dataControl,
		"pgwal:" + segment, "pgwal:" + history}
	for name, put := range map[string]func(link string) error{
		"a symbolic link": func(link string) error { return os.Symlink(wal, link) },
		"a directory": func(link string) error {
			// A link below it would stop a walk that went in.
			return errors.Join(os.Mkdir(link, 0o700), os.Symlink(wal, filepath.Join(link, "inside")))
		},
		"a file": func(link string) error { return os.WriteFile(link, []byte("x"), 0o600) },
		"absent": func(string) error { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			data := tree(t, files)
			if err := put(filepath.Join(data, "pg_wal")); err != nil {
				t.Fatal(err)
			}
			if got := paths(walk(t, data, wal, Options{})); !slices.Equal(got, want) {
				t.Errorf("\n got %v\nwant %v", got, want)
			}
		})
	}
}

func TestWalkSymlink(t *testing.T) {
	data := tree(t, map[string]string{"real/f": "x", "keep": "y"})
	wal := t.TempDir()
	if err := os.Symlink(filepath.Join(data, "real"), filepath.Join(data, "pg_tblspc")); err != nil {
		t.Fatal(err)
	}
	if _, err := Walk(data, wal, Options{}); err == nil || !strings.Contains(err.Error(), "pg_tblspc") {
		t.Errorf("a symlink must fail and be named, got %v", err)
	}
	m, err := Walk(data, wal, Options{Exclude: []string{noTablespaces}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := paths(m), []string{"pgdata:keep", "pgdata:real", "pgdata:real/f"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if err := os.Symlink("keep", filepath.Join(wal, segment)); err != nil {
		t.Fatal(err)
	}
	if _, err := Walk(data, wal, Options{Exclude: []string{noTablespaces}}); err == nil || !strings.Contains(err.Error(), segment) {
		t.Errorf("a symlink in the WAL directory must fail and be named, got %v", err)
	}

	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(data, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Walk(link, t.TempDir(), Options{Exclude: []string{noTablespaces}}); err == nil {
		t.Error("a data directory that is a symlink must fail")
	}
	if _, err := Walk(t.TempDir(), link, Options{}); err == nil {
		t.Error("a WAL directory that is a symlink must fail")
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
	m, err := Walk(dir, t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{dataBase, "pgdata:base/.pgcopydb-proxy", "pgdata:base/.pgcopydb-proxy/nested", "pgdata:f"}
	if got := paths(m); !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestWalkRejects(t *testing.T) {
	dir := tree(t, map[string]string{"f": "x"})
	for name, tc := range map[string]struct {
		data, wal string
		opt       Options
	}{
		"missing data directory":   {filepath.Join(dir, "none"), dir, Options{}},
		"missing WAL directory":    {dir, filepath.Join(dir, "none"), Options{}},
		"data directory is a file": {filepath.Join(dir, "f"), dir, Options{}},
		"WAL directory is a file":  {dir, filepath.Join(dir, "f"), Options{}},
		"negative chunk size":      {dir, dir, Options{ChunkSize: -1}},
		"huge chunk size":          {dir, dir, Options{ChunkSize: math.MaxInt32 + 1}},
		"exclude no colon":         {dir, dir, Options{Exclude: []string{"f"}}},
		"exclude other root":       {dir, dir, Options{Exclude: []string{"data:f"}}},
		"exclude bad glob":         {dir, dir, Options{Exclude: []string{"pgdata:["}}},
		"held not clean":           {dir, dir, Options{Held: []string{"pgdata:../f"}}},
		"held other root":          {dir, dir, Options{Held: []string{"data:f"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Walk(tc.data, tc.wal, tc.opt); err == nil {
				t.Error("want an error")
			}
		})
	}
}

func TestLocate(t *testing.T) {
	data, wal := testDirs(t)
	m := walk(t, data, wal, Options{})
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
			Version:   2,
			ChunkSize: testChunk,
			Roots:     []string{"pgdata", "pgwal"},
			Identity:  map[string]string{"pg.systemIdentifier": "7715852956029782674", "pg.clusterState": "shut down in recovery"},
			Entries: []Entry{
				{Root: RootPGData, Path: PathVersion, Mode: 0o600, Size: 3, Held: true, FirstChunk: 0, Chunks: 1},
				{Root: RootPGData, Path: "base", Mode: 0o700, Dir: true},
				{Root: RootPGData, Path: dirBase1, Mode: 0o600, Size: 9, FirstChunk: 1, Chunks: 3},
				{Root: RootPGData, Path: "base/2", Mode: 0o600},
				{Root: RootPGData, Path: "global", Mode: 0o700, Dir: true},
				{Root: RootPGData, Path: PathControl, Mode: 0o600, Size: 4, Held: true, FirstChunk: 4, Chunks: 1},
				{Root: RootPGWAL, Path: "0001", Mode: 0o600, Size: 5, FirstChunk: 5, Chunks: 2},
			},
		}
	}
	if err := valid().Validate(); err != nil {
		t.Fatalf("the base manifest must validate: %v", err)
	}
	// A WAL directory may hold an entry with this name. Only the data directory must not.
	inWAL := valid()
	inWAL.Entries = append(inWAL.Entries, Entry{Root: RootPGWAL, Path: "pg_wal", Mode: 0o700, Dir: true})
	if err := inWAL.Validate(); err != nil {
		t.Errorf("pg_wal in root pgwal must validate: %v", err)
	}
	drop := func(i int) func(m *Manifest) {
		return func(m *Manifest) {
			m.Entries = slices.Delete(m.Entries, i, i+1)
			var next uint64
			for j := range m.Entries {
				if e := &m.Entries[j]; e.Chunks > 0 {
					e.FirstChunk = next
					next += e.Chunks
				}
			}
		}
	}
	identity := func(key, value string) func(m *Manifest) {
		return func(m *Manifest) { m.Identity[key] = value }
	}
	for name, tc := range map[string]struct {
		breakIt func(m *Manifest)
		want    string
	}{
		"version of the old shape": {func(m *Manifest) { m.Version = 1 }, "unsupported version"},
		"version of the future":    {func(m *Manifest) { m.Version = 3 }, "unsupported version"},
		"zero chunk size":          {func(m *Manifest) { m.ChunkSize = 0 }, errChunkSize},
		"negative chunk size":      {func(m *Manifest) { m.ChunkSize = -4 }, errChunkSize},
		"huge chunk size":          {func(m *Manifest) { m.ChunkSize = math.MaxInt32 + 1 }, errChunkSize},
		"no roots":                 {func(m *Manifest) { m.Roots = nil }, errRoots},
		"one root":                 {func(m *Manifest) { m.Roots = m.Roots[:1] }, errRoots},
		"roots in the other order": {func(m *Manifest) { slices.Reverse(m.Roots) }, errRoots},
		"a third root":             {func(m *Manifest) { m.Roots = append(m.Roots, "tablespace") }, errRoots},
		"other root names":         {func(m *Manifest) { m.Roots = []string{"data", "wal"} }, errRoots},
		"unknown root":             {func(m *Manifest) { m.Entries[6].Root = "other" }, "unknown root"},
		"absolute path":            {func(m *Manifest) { m.Entries[6].Path = "/etc/passwd" }, errPath},
		"dot dot first":            {func(m *Manifest) { m.Entries[1].Path = "../base" }, errPath},
		"dot dot inside":           {func(m *Manifest) { m.Entries[6].Path = "a/../../x" }, errPath},
		"dot dot alone":            {func(m *Manifest) { m.Entries[6].Path = ".." }, errPath},
		"empty path":               {func(m *Manifest) { m.Entries[1].Path = "" }, errPath},
		"dot path":                 {func(m *Manifest) { m.Entries[1].Path = "." }, errPath},
		"double slash":             {func(m *Manifest) { m.Entries[6].Path = "a//b" }, errPath},
		"trailing slash":           {func(m *Manifest) { m.Entries[6].Path = "0001/" }, errPath},
		errRecord:                  {func(m *Manifest) { m.Entries[1].Path = ".pgcopydb-proxy" }, errRecord},
		"inside record directory": {
			func(m *Manifest) { m.Entries[1].Path = ".pgcopydb-proxy/acked.log" }, errRecord,
		},
		"pg_wal in the data directory": {func(m *Manifest) { m.Entries[6].Root, m.Entries[6].Path = RootPGData, "pg_wal" }, errInWAL},
		"below pg_wal in the data directory": {
			func(m *Manifest) { m.Entries[6].Root, m.Entries[6].Path = RootPGData, "pg_wal/0001" }, errInWAL,
		},
		"unsorted paths": {
			func(m *Manifest) { m.Entries[2].Path, m.Entries[3].Path = "base/2", dirBase1 }, errSorted,
		},
		"repeated path":                       {func(m *Manifest) { m.Entries[3].Path = dirBase1 }, errSorted},
		"unsorted roots":                      {func(m *Manifest) { m.Entries[1].Root = RootPGWAL }, errSorted},
		"mode beyond the bits":                {func(m *Manifest) { m.Entries[2].Mode = 0o4755 }, "permission bits"},
		"negative size":                       {func(m *Manifest) { m.Entries[3].Size = -1 }, "bad size"},
		"size on directory":                   {func(m *Manifest) { m.Entries[4].Size = 4 }, "bad size"},
		"held directory":                      {func(m *Manifest) { m.Entries[4].Held = true }, "held directory"},
		"held file that is no gate":           {func(m *Manifest) { m.Entries[2].Held = true }, errHeld},
		"held file in the WAL":                {func(m *Manifest) { m.Entries[6].Held = true }, errHeld},
		"PG_VERSION is not held":              {func(m *Manifest) { m.Entries[0].Held = false }, errHeld},
		"pg_control is not held":              {func(m *Manifest) { m.Entries[5].Held = false }, errHeld},
		"pg_control is a directory":           {func(m *Manifest) { m.Entries[5] = Entry{Root: RootPGData, Path: PathControl, Dir: true} }, errHeld},
		"PG_VERSION is missing":               {drop(0), errGates},
		"pg_control is missing":               {drop(5), errGates},
		"PG_VERSION of the WAL directory":     {func(m *Manifest) { drop(0)(m); m.Entries[5].Path = PathVersion }, errGates},
		"no system identifier":                {func(m *Manifest) { delete(m.Identity, IdentitySystemIdentifier) }, errSystem},
		"system identifier 0":                 {identity(IdentitySystemIdentifier, "0"), errSystem},
		"system identifier with a sign":       {identity(IdentitySystemIdentifier, "-7"), errSystem},
		"system identifier in hex":            {identity(IdentitySystemIdentifier, "0x6b13"), errSystem},
		"system identifier over 64 bits":      {identity(IdentitySystemIdentifier, "18446744073709551616"), errSystem},
		"no cluster state":                    {func(m *Manifest) { delete(m.Identity, IdentityClusterState) }, errState},
		"cluster state of a running database": {identity(IdentityClusterState, "in production"), errState},
		"no identity":                         {func(m *Manifest) { m.Identity = nil }, errSystem},
		"first chunk not zero":                {func(m *Manifest) { m.Entries[0].FirstChunk = 1 }, errNumbering},
		"gap in chunk ids":                    {func(m *Manifest) { m.Entries[6].FirstChunk = 6 }, errNumbering},
		"overlap in chunk ids":                {func(m *Manifest) { m.Entries[5].FirstChunk = 3 }, errNumbering},
		"too few chunks":                      {func(m *Manifest) { m.Entries[2].Chunks = 2 }, errNumbering},
		"too many chunks":                     {func(m *Manifest) { m.Entries[6].Chunks = 3 }, errNumbering},
		"chunks on empty file":                {func(m *Manifest) { m.Entries[3].Chunks = 1 }, errNumbering},
		"chunks on directory":                 {func(m *Manifest) { m.Entries[1].Chunks = 1 }, errNumbering},
		"total size overflows": {func(m *Manifest) {
			m.ChunkSize = math.MaxInt32
			for _, i := range []int{2, 5, 6} {
				e := &m.Entries[i]
				e.Size = math.MaxInt64
				e.Chunks = chunksOf(e.Size, m.ChunkSize)
			}
			m.Entries[5].FirstChunk = 1 + m.Entries[2].Chunks
			m.Entries[6].FirstChunk = 1 + 2*m.Entries[2].Chunks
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
