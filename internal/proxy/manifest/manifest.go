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

// Package manifest describes what a proxy copy moves: the entries of the two
// roots and the chunk plan over their bytes. Both ends derive every offset
// from it, so its hash names the copy.
package manifest

const (
	// Version is the only manifest version that a reader accepts.
	Version = 2

	// RootPGData is the data directory without its top-level entry pg_wal.
	RootPGData = "pgdata"
	// RootPGWAL is the WAL directory, wherever a side keeps it.
	RootPGWAL = "pgwal"

	// The identity keys that the sender reads from global/pg_control.
	IdentitySystemIdentifier = "pg.systemIdentifier"
	IdentityClusterState     = "pg.clusterState"
)

// Entry is one directory or regular file of a root.
type Entry struct {
	Root       string `json:"root"`
	Path       string `json:"path"` // slash separated, relative to the directory of the root, never empty
	Mode       uint32 `json:"mode"` // permission bits
	Dir        bool   `json:"dir,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Held       bool   `json:"held,omitempty"`
	FirstChunk uint64 `json:"firstChunk,omitempty"`
	Chunks     uint64 `json:"chunks,omitempty"`
}

// Manifest is the full description of one copy.
type Manifest struct {
	Version   int               `json:"version"`
	ChunkSize int64             `json:"chunkSize"`
	Roots     []string          `json:"roots"` // RootPGData, RootPGWAL
	Identity  map[string]string `json:"identity,omitempty"`
	Entries   []Entry           `json:"entries"`
}

// Options select and annotate what Walk records.
type Options struct {
	ChunkSize int64    // default 64 MiB
	Exclude   []string // "root:glob", relative to the directory of the root
	Held      []string // "root:path". Only the sender sets it
	// WAL says which paths of the WAL directory root pgwal takes. nil takes the whole tree.
	WAL      func(rel string) bool
	Identity map[string]string
}
