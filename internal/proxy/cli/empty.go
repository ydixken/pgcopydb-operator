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

package cli

import (
	"context"
	"encoding/json"
	"flag"
	"io"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/empty"
)

// cli.go lists the other subcommands in its map. This one adds itself.
func init() { commands["empty"] = runEmpty }

// runEmpty is `manager proxy empty`: it empties the volumes of one target instance before the copy.
func runEmpty(_ context.Context, fs *flag.FlagSet, args []string, stdout io.Writer) error {
	id := fs.String("session", "", "session id: a second run of the same session deletes nothing")
	vf := registerVolumes(fs)
	link := fs.String("expect-wal-link", "", "what pg_wal in the data directory must point to")
	identifier := fs.String("expect-identifier", "", "the system identifier that global/pg_control must hold when it exists")
	keep := list(fs, "keep", "GLOB, a direct child of the data directory that stays")
	clearList := list(fs, "clear", "VOLUME:PATH, a file that goes. VOLUME is pgdata or pgwal, and PATH is relative to its mount")
	if err := parse(fs, args, "session", "pgdata-volume", "pgdata-directory", "pgwal-volume", "pgwal-directory",
		"expect-wal-link", "expect-identifier"); err != nil {
		return err
	}
	if err := vf.check(); err != nil {
		return err
	}
	cfg := empty.Config{
		Session:      *id,
		PGDataVolume: *vf.dataVolume, PGDataDirectory: *vf.dataDirectory,
		PGWALVolume: *vf.walVolume, PGWALDirectory: *vf.walDirectory,
		WALLink: *link, SystemIdentifier: *identifier,
		Keep: *keep, Clear: *clearList,
	}
	// Before anything is read: a list that is wrong must not empty a volume by half.
	if err := cfg.Validate(); err != nil {
		return usageError{err}
	}
	emptied, err := empty.Run(cfg)
	if err != nil {
		return err
	}
	step := "skipped"
	if emptied {
		step = "emptied"
	}
	return json.NewEncoder(stdout).Encode(struct {
		Role string `json:"role"`
		Step string `json:"step"`
	}{"empty", step})
}
