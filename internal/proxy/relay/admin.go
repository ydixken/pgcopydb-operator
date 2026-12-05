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

package relay

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const (
	sessionsFile   = "sessions.json"
	restoreTimeout = 30 * time.Second
	maxBody        = 1 << 20
)

// spec is a session as the admin endpoint takes it and as sessions.json keeps
// it. It names the Secret of the key and never holds the key.
type spec struct {
	SecretName string `json:"secretName"`
	Channels   int    `json:"channels"`
	Sender     Leg    `json:"sender"`
	Receiver   Leg    `json:"receiver"`
}

type keyLoader func(ctx context.Context, secretName string) ([]byte, error)

// AdminHandler serves the admin endpoint. loadKey returns the relay key for a Secret name.
// It first registers the sessions of sessions.json again. One that fails stays
// unknown until the next PUT, which answers with the reason.
func (r *Relay) AdminHandler(token string, loadKey func(ctx context.Context, secretName string) ([]byte, error)) http.Handler {
	r.restore(loadKey)
	want := []byte("Bearer " + token)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("PUT /v1/sessions/{id}", func(w http.ResponseWriter, req *http.Request) { r.putSession(w, req, loadKey) })
	mux.HandleFunc("GET /v1/sessions/{id}", r.getSession)
	mux.HandleFunc("DELETE /v1/sessions/{id}", r.deleteSession)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// An empty token would make "Bearer " a valid header, so it opens nothing.
		got := []byte(req.Header.Get("Authorization"))
		if req.URL.Path != "/healthz" && (token == "" || subtle.ConstantTimeCompare(got, want) != 1) {
			reply(w, http.StatusUnauthorized, errorBody{"a valid bearer token is required"})
			return
		}
		mux.ServeHTTP(w, req)
	})
}

type errorBody struct {
	Error string `json:"error"`
}

// reply ignores a write error: the client is gone, and nobody else can use the answer.
func reply(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func (r *Relay) putSession(w http.ResponseWriter, req *http.Request, loadKey keyLoader) {
	id := req.PathValue("id")
	var sp spec
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxBody)).Decode(&sp); err != nil {
		reply(w, http.StatusBadRequest, errorBody{"request body: " + err.Error()})
		return
	}
	if sp.SecretName == "" {
		reply(w, http.StatusBadRequest, errorBody{"secretName is required"})
		return
	}
	r.adminMu.Lock()
	defer r.adminMu.Unlock()
	// The key is read on every request, so a changed Secret replaces the session.
	key, err := loadKey(req.Context(), sp.SecretName)
	if err == nil {
		err = r.Register(Session{ID: id, Key: key, Sender: sp.Sender, Receiver: sp.Receiver, Channels: sp.Channels})
	}
	if err != nil {
		reply(w, http.StatusUnprocessableEntity, errorBody{err.Error()})
		return
	}
	if r.specs[id] != sp {
		next := maps.Clone(r.specs)
		next[id] = sp
		if err = r.saveSpecs(next); err != nil {
			reply(w, http.StatusInternalServerError, errorBody{err.Error()})
			return
		}
	}
	reply(w, http.StatusOK, r.Status(id))
}

func (r *Relay) getSession(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	if r.lookup(id) == nil {
		reply(w, http.StatusNotFound, errorBody{"session " + id + " is not registered"})
		return
	}
	reply(w, http.StatusOK, r.Status(id))
}

func (r *Relay) deleteSession(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	r.adminMu.Lock()
	defer r.adminMu.Unlock()
	if _, ok := r.specs[id]; ok {
		next := maps.Clone(r.specs)
		delete(next, id)
		// The file goes first: a session that is gone here must not come back at the next start.
		if err := r.saveSpecs(next); err != nil {
			reply(w, http.StatusInternalServerError, errorBody{err.Error()})
			return
		}
	}
	r.Unregister(id)
	w.WriteHeader(http.StatusNoContent)
}

// saveSpecs replaces sessions.json and then the specs in memory, so a failed
// write leaves both as they were and the next request tries again.
func (r *Relay) saveSpecs(next map[string]spec) error {
	if r.journalDir != "" {
		data, err := json.MarshalIndent(next, "", "  ")
		if err != nil {
			return err
		}
		name := filepath.Join(r.journalDir, sessionsFile)
		if err := writeSynced(name+".tmp", data); err != nil {
			return err
		}
		if err := os.Rename(name+".tmp", name); err != nil {
			return err
		}
	}
	r.specs = next
	return nil
}

func writeSynced(name string, data []byte) error {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// restore registers the sessions of sessions.json. A session that fails has no
// way to say so from here: the manager repeats its PUT, which gives the reason.
func (r *Relay) restore(loadKey keyLoader) {
	if r.journalDir == "" {
		return
	}
	data, err := os.ReadFile(filepath.Join(r.journalDir, sessionsFile))
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	specs := map[string]spec{}
	if err == nil {
		err = json.Unmarshal(data, &specs)
	}
	if err != nil {
		// Run returns it: the file is part of the journal, and a broken one needs a human.
		r.noteJournal(fmt.Errorf("relay: %s: %w", sessionsFile, err))
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), restoreTimeout)
	defer cancel()
	r.adminMu.Lock()
	defer r.adminMu.Unlock()
	for id, sp := range specs {
		// A session stays in the file when its key cannot be read now.
		r.specs[id] = sp
		key, err := loadKey(ctx, sp.SecretName)
		if err != nil {
			continue
		}
		_ = r.Register(Session{ID: id, Key: key, Sender: sp.Sender, Receiver: sp.Receiver, Channels: sp.Channels})
	}
}
