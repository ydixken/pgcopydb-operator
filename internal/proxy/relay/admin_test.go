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
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const (
	testToken  = "admin-token"
	testSecret = "move-01-relay"
	testPath   = "/v1/sessions/" + testID
	listenBody = `{"secretName": "move-01-relay", "channels": 2, "sender": {"mode": "listen"}, "receiver": {"mode": "listen"}}`
)

// secrets is the Secret store of a test. It counts the reads.
type secrets struct {
	keys  map[string][]byte
	reads atomic.Int64
}

func (s *secrets) load(_ context.Context, name string) ([]byte, error) {
	s.reads.Add(1)
	key, ok := s.keys[name]
	if !ok {
		return nil, fmt.Errorf("secret %q not found", name)
	}
	return key, nil
}

func call(t *testing.T, h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func wantCode(t *testing.T, rec *httptest.ResponseRecorder, code int) {
	t.Helper()
	if rec.Code != code {
		t.Fatalf("status code = %d, want %d, body %q", rec.Code, code, rec.Body)
	}
}

// wantStatusBody checks that an answer is exactly the status object of the contract.
func wantStatusBody(t *testing.T, rec *httptest.ResponseRecorder, want string) {
	t.Helper()
	wantCode(t, rec, http.StatusOK)
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s, want %s", got, want)
	}
}

func wantError(t *testing.T, rec *httptest.ResponseRecorder, code int, reason string) {
	t.Helper()
	wantCode(t, rec, code)
	var body errorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || !strings.Contains(body.Error, reason) {
		t.Fatalf("body = %q (%v), want an error with %q", rec.Body, err, reason)
	}
}

func TestAdminNeedsTheToken(t *testing.T) {
	r := start(t, Config{Listen: loopback})
	store := &secrets{keys: map[string][]byte{testSecret: testKey}}
	h := r.AdminHandler(testToken, store.load)
	for _, method := range []string{http.MethodPut, http.MethodGet, http.MethodDelete} {
		for name, token := range map[string]string{"no": "", "a wrong": "admin-tokem", "a longer": testToken + "x"} {
			if rec := call(t, h, method, testPath, token, listenBody); rec.Code != http.StatusUnauthorized {
				t.Errorf("%s with %s token: status code = %d, want 401", method, name, rec.Code)
			}
		}
	}
	req := httptest.NewRequest(http.MethodGet, testPath, nil)
	req.Header.Set("Authorization", testToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	wantCode(t, rec, http.StatusUnauthorized)
	if r.lookup(testID) != nil || store.reads.Load() != 0 {
		t.Fatal("a request without the token reached the relay")
	}
	wantCode(t, call(t, h, http.MethodGet, "/healthz", "", ""), http.StatusOK)

	// A relay without a token must not take the empty one.
	noToken := r.AdminHandler("", store.load)
	wantCode(t, call(t, noToken, http.MethodGet, testPath, "", ""), http.StatusUnauthorized)
	req = httptest.NewRequest(http.MethodGet, testPath, nil)
	req.Header.Set("Authorization", "Bearer ")
	rec = httptest.NewRecorder()
	noToken.ServeHTTP(rec, req)
	wantCode(t, rec, http.StatusUnauthorized)
	wantCode(t, call(t, noToken, http.MethodGet, "/healthz", "", ""), http.StatusOK)
}

func TestAdminSessionLifecycle(t *testing.T) {
	const zero = `{"paired":0,"pairings":0,"bytesToReceiver":0,"bytesToSender":0}`
	r := start(t, Config{Listen: loopback})
	store := &secrets{keys: map[string][]byte{testSecret: testKey}}
	h := r.AdminHandler(testToken, store.load)

	wantError(t, call(t, h, http.MethodGet, testPath, testToken, ""), http.StatusNotFound, testID)
	wantStatusBody(t, call(t, h, http.MethodPut, testPath, testToken, listenBody), zero)
	wantStatusBody(t, call(t, h, http.MethodGet, testPath, testToken, ""), zero)

	snd := dialPeer(t, r, testID, wire.RoleSender, testKey)
	rcv := dialPeer(t, r, testID, wire.RoleReceiver, testKey)
	a, b := openPair(t, snd, rcv, 2)
	wantStatus(t, r, testID, Status{Paired: 1, Pairings: 1})

	// The same PUT again reads the key again and leaves the pair alone.
	const paired = `{"paired":1,"pairings":1,"bytesToReceiver":0,"bytesToSender":0}`
	wantStatusBody(t, call(t, h, http.MethodPut, testPath, testToken, listenBody), paired)
	wantStatusBody(t, call(t, h, http.MethodGet, testPath, testToken, ""), paired)
	exchange(t, a, b, 1000, 1000)
	if got := store.reads.Load(); got != 2 {
		t.Fatalf("key reads = %d, want one per PUT", got)
	}

	// A changed PUT replaces the session and closes its pairs.
	fewer := strings.Replace(listenBody, `"channels": 2`, `"channels": 1`, 1)
	wantStatusBody(t, call(t, h, http.MethodPut, testPath, testToken, fewer), zero)
	wantClosed(t, a)
	wantClosed(t, b)
	a, b = openPair(t, snd, rcv, 1)

	wantCode(t, call(t, h, http.MethodDelete, testPath, testToken, ""), http.StatusNoContent)
	wantClosed(t, a)
	wantClosed(t, b)
	wantRejected(t, snd)
	wantError(t, call(t, h, http.MethodGet, testPath, testToken, ""), http.StatusNotFound, testID)
	wantCode(t, call(t, h, http.MethodDelete, testPath, testToken, ""), http.StatusNoContent)
}

func TestAdminRejectsABadSession(t *testing.T) {
	r := start(t, Config{Listen: loopback})
	store := &secrets{keys: map[string][]byte{testSecret: testKey, "short": testKey[:16]}}
	h := r.AdminHandler(testToken, store.load)
	put := func(path, body string) *httptest.ResponseRecorder {
		return call(t, h, http.MethodPut, path, testToken, body)
	}
	wantError(t, put(testPath, strings.Replace(listenBody, testSecret, "missing", 1)), http.StatusUnprocessableEntity, `secret "missing" not found`)
	wantError(t, put(testPath, strings.Replace(listenBody, testSecret, "short", 1)), http.StatusUnprocessableEntity, "relay key")
	wantError(t, put(testPath, strings.Replace(listenBody, `"channels": 2`, `"channels": 0`, 1)), http.StatusUnprocessableEntity, "channels")
	wantError(t, put(testPath, strings.Replace(listenBody, `{"mode": "listen"}`, `{"mode": "dial"}`, 1)), http.StatusUnprocessableEntity, "sender leg")
	wantError(t, put("/v1/sessions/Move_01", listenBody), http.StatusUnprocessableEntity, "DNS label")
	wantError(t, put(testPath, strings.Replace(listenBody, testSecret, "", 1)), http.StatusBadRequest, "secretName")
	wantError(t, put(testPath, `{"secretName": `), http.StatusBadRequest, "request body")
	if r.lookup(testID) != nil {
		t.Fatal("a rejected PUT registered a session")
	}
	wantCode(t, call(t, h, http.MethodPost, testPath, testToken, listenBody), http.StatusMethodNotAllowed)
	wantCode(t, call(t, h, http.MethodGet, "/v1/sessions", testToken, ""), http.StatusNotFound)
}

func TestSessionsFileBringsASessionBack(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, sessionsFile)
	store := &secrets{keys: map[string][]byte{testSecret: testKey, "other-relay": keyOf(0x55)}}
	otherBody := strings.Replace(listenBody, testSecret, "other-relay", 1)

	first, err := New(Config{Listen: loopback, JournalDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, first)
	h := first.AdminHandler(testToken, store.load)
	wantCode(t, call(t, h, http.MethodPut, testPath, testToken, listenBody), http.StatusOK)
	wantCode(t, call(t, h, http.MethodPut, "/v1/sessions/move-02", testToken, otherBody), http.StatusOK)
	wantCode(t, call(t, h, http.MethodPut, "/v1/sessions/move-03", testToken, otherBody), http.StatusUnprocessableEntity)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var specs map[string]spec
	if err := json.Unmarshal(saved, &specs); err != nil {
		t.Fatal(err)
	}
	want := spec{SecretName: testSecret, Channels: 2, Sender: Leg{Mode: modeListen}, Receiver: Leg{Mode: modeListen}}
	if len(specs) != 2 || specs[testID] != want {
		t.Fatalf("%s = %s, want two sessions with %+v", sessionsFile, saved, want)
	}
	if bytes.Contains(saved, testKey) || bytes.Contains(bytes.ToLower(saved), []byte(hex.EncodeToString(testKey))) {
		t.Fatalf("%s holds a key: %s", sessionsFile, saved)
	}

	// The Secret of the second session is gone at the restart: it stays unknown, and stays in the file.
	delete(store.keys, "other-relay")
	second, err := New(Config{Listen: loopback, JournalDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	h = second.AdminHandler(testToken, store.load)
	stop = run(t, second)
	wantCode(t, call(t, h, http.MethodGet, testPath, testToken, ""), http.StatusOK)
	wantCode(t, call(t, h, http.MethodGet, "/v1/sessions/move-02", testToken, ""), http.StatusNotFound)
	a, b := openPair(t, dialPeer(t, second, testID, wire.RoleSender, testKey), dialPeer(t, second, testID, wire.RoleReceiver, testKey), 1)
	exchange(t, a, b, 1000, 1000)

	wantCode(t, call(t, h, http.MethodDelete, testPath, testToken, ""), http.StatusNoContent)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	store.keys["other-relay"] = keyOf(0x55)
	third, err := New(Config{Listen: loopback, JournalDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	h = third.AdminHandler(testToken, store.load)
	run(t, third)
	wantCode(t, call(t, h, http.MethodGet, testPath, testToken, ""), http.StatusNotFound)
	wantCode(t, call(t, h, http.MethodGet, "/v1/sessions/move-02", testToken, ""), http.StatusOK)
}

func TestSessionsFileFailures(t *testing.T) {
	store := &secrets{keys: map[string][]byte{testSecret: testKey}}

	// A file that cannot be read as JSON reaches the caller of Run.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, sessionsFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := New(Config{Listen: loopback, JournalDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	h := r.AdminHandler(testToken, store.load)
	wantCode(t, call(t, h, http.MethodGet, testPath, testToken, ""), http.StatusNotFound)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Run(ctx); err == nil || !strings.Contains(err.Error(), sessionsFile) {
		t.Fatalf("Run = %v, want the error of %s", err, sessionsFile)
	}

	// A file that cannot be written fails the request, and the next one tries again.
	dir = t.TempDir()
	r = start(t, Config{Listen: loopback, JournalDir: dir})
	h = r.AdminHandler(testToken, store.load)
	blocker := filepath.Join(dir, sessionsFile+".tmp")
	if err := os.Mkdir(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	wantCode(t, call(t, h, http.MethodPut, testPath, testToken, listenBody), http.StatusInternalServerError)
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	wantCode(t, call(t, h, http.MethodPut, testPath, testToken, listenBody), http.StatusOK)
	if _, err := os.Stat(filepath.Join(dir, sessionsFile)); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	wantCode(t, call(t, h, http.MethodDelete, testPath, testToken, ""), http.StatusInternalServerError)
	if r.lookup(testID) == nil {
		t.Fatal("a DELETE that could not be saved removed the session")
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	wantCode(t, call(t, h, http.MethodDelete, testPath, testToken, ""), http.StatusNoContent)
	if r.lookup(testID) != nil {
		t.Fatal("the session is still registered")
	}
}
