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

package platform

import "slices"

const listsVolumeData = "pgdata:"

// What a target instance keeps in its data directory when its volumes are
// emptied. Patroni and the target platform write these files, and they hold
// the paths and the parameters of the target.
var listsKeep = []string{
	// One glob for both files: a postgresql.conf without its postgresql.base.conf includes itself.
	"postgresql*.conf*",
	"pg_hba*",
	"pg_ident*",
	"patroni.dynamic.json",
	"postmaster.opts",
	"standby.signal",
	"log",
	"current_logfiles",
}

// What a sender leaves out in addition to the kept entries, which a target must not get from the source.
var listsSourceOnly = []string{
	"postmaster.pid",
	"recovery.signal",
	"backup_label.old",
	// The restore command of the Percona image fails for every segment while this file exists.
	"skip-wal-recovery",
	"pg_replslot/*",
}

// CopyExclude returns the exclude patterns of a sender for a Patroni data directory.
// Every entry of KeepList is in it: a writer refuses a file that exists on the target.
func CopyExclude() []string {
	out := make([]string, 0, len(listsKeep)+len(listsSourceOnly))
	for _, list := range [][]string{listsKeep, listsSourceOnly} {
		for _, glob := range list {
			out = append(out, listsVolumeData+glob)
		}
	}
	return out
}

// KeepList returns the globs for the direct children of the data directory
// that the emptying step leaves on the target.
func KeepList() []string { return slices.Clone(listsKeep) }

// ClearList returns what the emptying step removes outside the two directories.
// The Percona archive command writes this file from the WAL of the old database.
func ClearList() []string { return []string{listsVolumeData + "latest_commit_timestamp.txt"} }
