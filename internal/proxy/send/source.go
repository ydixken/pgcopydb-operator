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

package send

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/manifest"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/pgcontrol"
)

// scan reads the control file, checks that the database is stopped, and walks
// the data directory and the WAL directory. It runs once, before the sender
// opens a connection, so a source that cannot be copied never reaches a target.
func scan(cfg Config) (*sender, error) {
	dataDir := filepath.Join(cfg.PGDataVolume, cfg.PGDataDirectory)
	if err := directory(dataDir); err != nil {
		return nil, fmt.Errorf("send: the data directory: %w", err)
	}
	d, err := pgcontrol.ReadFile(filepath.Join(dataDir, filepath.FromSlash(manifest.PathControl)))
	if err != nil {
		return nil, fmt.Errorf("send: %s: %w", manifest.PathControl, err)
	}
	if err := acceptState(d.State, cfg.AcceptState); err != nil {
		return nil, err
	}
	walDir, err := walDirectory(cfg, dataDir)
	if err != nil {
		return nil, err
	}
	opt := manifest.Options{
		ChunkSize: cfg.ChunkSize, Exclude: cfg.Exclude, Identity: cfg.Identity,
		Held: []string{manifest.RootPGData + ":" + manifest.PathVersion, manifest.RootPGData + ":" + manifest.PathControl},
	}
	if !cfg.AllWAL {
		// PostgreSQL then starts at the checkpoint that the label names, and the selection starts at a later one.
		if _, err := os.Lstat(filepath.Join(dataDir, "backup_label")); err == nil {
			return nil, errors.New("send: the data directory holds backup_label, so a start reads WAL from before the latest checkpoint: take the whole WAL directory")
		}
		if opt.WAL, err = selection(walDir, d); err != nil {
			return nil, err
		}
	}
	m, err := manifest.Walk(dataDir, walDir, opt)
	if err != nil {
		return nil, err
	}
	var walFiles []string
	for i := range m.Entries {
		if e := &m.Entries[i]; e.Root == manifest.RootPGWAL && !e.Dir {
			walFiles = append(walFiles, e.Path)
		}
	}
	if err := checkWAL(d, walFiles); err != nil {
		return nil, err
	}
	return newSender(cfg, m, map[string]string{manifest.RootPGData: dataDir, manifest.RootPGWAL: walDir}, d)
}

// directory fails unless name is a directory. It does not follow a symbolic link.
func directory(name string) error {
	st, err := os.Lstat(name)
	if err == nil && !st.IsDir() {
		err = fmt.Errorf("%s is not a directory", name)
	}
	return err
}

// acceptState fails unless the database was stopped cleanly. accept narrows
// the two stopped states to one of them.
func acceptState(state, accept string) error {
	want := []string{pgcontrol.StateShutDown, pgcontrol.StateShutDownInRecovery}
	if accept != "" {
		want = []string{accept}
	}
	if slices.Contains(want, state) {
		return nil
	}
	return fmt.Errorf(`send: cluster state %q is not accepted: want "%s"`, state, strings.Join(want, `" or "`))
}

// walDirectory finds the WAL directory. It looks at pg_wal in the data
// directory and never through it, so a link there is never followed.
func walDirectory(cfg Config, dataDir string) (string, error) {
	inData := filepath.Join(dataDir, "pg_wal")
	st, err := os.Lstat(inData)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("send: %w", err)
	}
	isDir := err == nil && st.IsDir()
	if cfg.PGWALVolume == "" {
		switch {
		case isDir:
			return inData, nil
		case err == nil && st.Mode()&fs.ModeSymlink != 0:
			return "", errors.New("send: pg_wal in the data directory is a symbolic link: name the WAL volume")
		}
		return "", errors.New("send: the data directory has no pg_wal directory")
	}
	if isDir {
		return "", errors.New("send: pg_wal in the data directory is a directory, but a WAL volume is named: the WAL is in one place only")
	}
	walDir := filepath.Join(cfg.PGWALVolume, cfg.PGWALDirectory)
	if err := directory(walDir); err != nil {
		return "", fmt.Errorf("send: the WAL directory: %w", err)
	}
	return walDir, nil
}
