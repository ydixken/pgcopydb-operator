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

// Package empty is the emptying step of proxy mode. It removes the old
// database from the volumes of one target instance before the copy, and it
// does that once per session: a copy that resumes finds its marker and keeps
// every file that the writers already have.
package empty

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
)

// Marker is the file in the root of the data volume that names the session that emptied the volumes.
// It is next to the record of the writer and not in it: a writer refuses a record that it did not make.
const Marker = ".pgcopydb-proxy-emptied"

const (
	recordDir   = ".pgcopydb-proxy" // the record of a writer of an earlier copy
	walLink     = "pg_wal"
	pidFile     = "postmaster.pid"
	controlFile = "global/pg_control"
	volumeData  = "pgdata"
	volumeWAL   = "pgwal"
)

// Config says which volumes to empty and what must stay on them.
type Config struct {
	Session          string
	PGDataVolume     string   // mount of the data volume
	PGDataDirectory  string   // the data directory in it
	PGWALVolume      string   // mount of the WAL volume
	PGWALDirectory   string   // the WAL directory in it
	WALLink          string   // what <data directory>/pg_wal must point to
	SystemIdentifier string   // decimal: what global/pg_control must hold when it exists
	Keep             []string // globs: direct children of the data directory that stay
	Clear            []string // "pgdata:path" or "pgwal:path" from the volume root: a regular file that goes
}

// Validate refuses a configuration that Run cannot act on. It reads no file.
func (cfg Config) Validate() error {
	if cfg.Session == "" || cfg.PGDataVolume == "" || cfg.PGWALVolume == "" || cfg.WALLink == "" || cfg.SystemIdentifier == "" {
		return errors.New("empty: the session, both volumes, the target of the pg_wal link and the system identifier are required")
	}
	// The volume root holds the marker and the record, so it cannot be a directory to empty.
	for _, dir := range []string{cfg.PGDataDirectory, cfg.PGWALDirectory} {
		if !filepath.IsLocal(dir) || filepath.Clean(dir) == "." {
			return fmt.Errorf("empty: %q is not a directory inside a volume", dir)
		}
	}
	for _, glob := range cfg.Keep {
		if _, err := path.Match(glob, ""); err != nil || glob == "" || strings.Contains(glob, "/") {
			return fmt.Errorf("empty: keep %q: want a glob for one name in the data directory", glob)
		}
	}
	for _, entry := range cfg.Clear {
		if volume, name, ok := strings.Cut(entry, ":"); !ok || (volume != volumeData && volume != volumeWAL) || !filepath.IsLocal(name) {
			return fmt.Errorf("empty: clear %q: want pgdata:PATH or pgwal:PATH, with a path inside the volume", entry)
		}
	}
	return nil
}

// Run empties the volumes once per session. emptied is false when the marker of
// this session was there and nothing was deleted.
func Run(cfg Config) (emptied bool, err error) {
	if err := cfg.Validate(); err != nil {
		return false, err
	}
	// One root per volume: no path leaves a volume, whatever a link in it points to.
	data, err := os.OpenRoot(cfg.PGDataVolume)
	if err != nil {
		return false, fmt.Errorf("empty: the data volume: %w", err)
	}
	defer func() { err = errors.Join(err, data.Close()) }()
	wal, err := os.OpenRoot(cfg.PGWALVolume)
	if err != nil {
		return false, fmt.Errorf("empty: the WAL volume: %w", err)
	}
	defer func() { err = errors.Join(err, wal.Close()) }()

	marker, err := data.ReadFile(Marker)
	switch {
	case err == nil && string(marker) == cfg.Session+"\n":
		// The copy of this session resumes: the files on the volumes are its own.
		return false, nil
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return false, fmt.Errorf("empty: the marker of an earlier run: %w: nothing was deleted", err)
	}
	staleMarker := err == nil

	e := emptier{cfg: cfg, data: data, wal: wal}
	if err := e.check(); err != nil {
		return false, fmt.Errorf("empty: %w: nothing was deleted", err)
	}
	if err := e.remove(staleMarker); err != nil {
		return false, fmt.Errorf("empty: %w", err)
	}
	// The marker comes last: a run that stopped before it is done again in full.
	if err := errors.Join(writeSynced(data, Marker, cfg.Session+"\n"), syncDir(data, ".")); err != nil {
		return false, fmt.Errorf("empty: the marker: %w", err)
	}
	return true, nil
}

type emptier struct {
	cfg       Config
	data, wal *os.Root
}

func (e emptier) root(volume string) *os.Root {
	if volume == volumeWAL {
		return e.wal
	}
	return e.data
}

// check proves, before the first delete, that these are the volumes of the
// stopped database that the owner gave up. It follows no link.
func (e emptier) check() error {
	cfg := e.cfg
	for _, d := range []struct {
		root *os.Root
		dir  string
	}{{e.data, cfg.PGDataDirectory}, {e.wal, cfg.PGWALDirectory}} {
		info, err := d.root.Lstat(d.dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory (%s)", d.dir, info.Mode().Type())
		}
	}
	link := filepath.Join(cfg.PGDataDirectory, walLink)
	target, err := e.data.Readlink(link)
	if err != nil {
		return fmt.Errorf("%s must be a symbolic link to %s: %w", link, cfg.WALLink, err)
	}
	if target != cfg.WALLink {
		return fmt.Errorf("%s points to %q, want %q", link, target, cfg.WALLink)
	}
	pid := filepath.Join(cfg.PGDataDirectory, pidFile)
	if _, err := e.data.Lstat(pid); err == nil {
		return fmt.Errorf("%s exists: a PostgreSQL runs on this volume, or it did not stop cleanly", pid)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := e.checkControl(); err != nil {
		return err
	}
	for _, entry := range cfg.Clear {
		volume, name, _ := strings.Cut(entry, ":")
		info, err := e.root(volume).Lstat(name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			return err
		case !info.Mode().IsRegular():
			return fmt.Errorf("%s is not a regular file (%s)", entry, info.Mode().Type())
		}
	}
	return nil
}

// checkControl lets a volume pass that has no control file: a copy that was
// not committed has none. A control file must be the one of the old database.
func (e emptier) checkControl() error {
	name := filepath.Join(e.cfg.PGDataDirectory, filepath.FromSlash(controlFile))
	f, err := e.data.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	control, err := pgcontrol.Read(f)
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if got := strconv.FormatUint(control.SystemIdentifier, 10); got != e.cfg.SystemIdentifier {
		return fmt.Errorf("%s has the system identifier %s, want %s: the volume holds another database", name, got, e.cfg.SystemIdentifier)
	}
	return nil
}

// remove deletes the old database. Each part is safe to repeat.
func (e emptier) remove(staleMarker bool) error {
	cfg := e.cfg
	if staleMarker {
		if err := errors.Join(e.data.Remove(Marker), syncDir(e.data, ".")); err != nil {
			return err
		}
	}
	for _, root := range []*os.Root{e.data, e.wal} {
		if err := root.RemoveAll(recordDir); err != nil {
			return err
		}
	}
	keep := func(name string) bool {
		return name == walLink || slices.ContainsFunc(cfg.Keep, func(glob string) bool {
			// Validate has checked the glob, so Match cannot fail here.
			ok, _ := path.Match(glob, name)
			return ok
		})
	}
	if err := removeChildren(e.data, cfg.PGDataDirectory, keep); err != nil {
		return err
	}
	if err := removeChildren(e.wal, cfg.PGWALDirectory, nil); err != nil {
		return err
	}
	sync := []error{
		syncDir(e.data, cfg.PGDataDirectory), syncDir(e.wal, cfg.PGWALDirectory), syncDir(e.data, "."), syncDir(e.wal, "."),
	}
	for _, entry := range cfg.Clear {
		volume, name, _ := strings.Cut(entry, ":")
		if err := e.root(volume).Remove(name); err == nil {
			sync = append(sync, syncDir(e.root(volume), filepath.Dir(name)))
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return errors.Join(sync...)
}

// removeChildren removes every entry of dir, with all below it, that keep does not name.
func removeChildren(root *os.Root, dir string, keep func(name string) bool) error {
	d, err := root.Open(dir)
	if err != nil {
		return err
	}
	entries, err := d.ReadDir(-1)
	if err := errors.Join(err, d.Close()); err != nil {
		return err
	}
	for _, entry := range entries {
		if keep != nil && keep(entry.Name()) {
			continue
		}
		if err := root.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(root *os.Root, name string) error {
	d, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// writeSynced creates a file that must not exist yet, and makes its content durable.
func writeSynced(root *os.Root, name, content string) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(content)
	return errors.Join(err, f.Sync(), f.Close())
}
