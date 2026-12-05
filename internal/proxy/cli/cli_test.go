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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/wire"
)

const waitFor = 30 * time.Second

// argv splits a command line at its spaces and then puts the values in place
// of each %s, so a path may hold a space.
func argv(line string, values ...string) []string {
	args := strings.Fields(line)
	for i, a := range args {
		if strings.Contains(a, "%s") {
			args[i], values = strings.Replace(a, "%s", values[0], 1), values[1:]
		}
	}
	return args
}

// keygen runs the subcommand and returns its output directory.
func keygen(t *testing.T, id string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "keys")
	var stderr bytes.Buffer
	if code := Main(argv("keygen --session %s --out %s", id, dir), io.Discard, &stderr); code != 0 {
		t.Fatalf("keygen: exit code %d: %s", code, &stderr)
	}
	return dir
}

// relayKeys returns a directory as a relay gets it: relay.key and nothing else.
func relayKeys(t *testing.T, id string) string {
	t.Helper()
	return filepath.Join(keygen(t, id), "relay")
}

func TestMainUsage(t *testing.T) {
	keys, dir := keygen(t, "usage"), t.TempDir()
	// A usage error comes before anything is read: these command lines name keys that are not there.
	const (
		send     = "send --session usage --keys /nowhere --link-mode dial --link-address 127.0.0.1:1 "
		write    = "write --session usage --keys /nowhere --listen 127.0.0.1:0 "
		data     = "--pgdata-volume /nowhere --pgdata-directory pg17 "
		noFlag   = "flag provided but not defined: -"
		together = "--pgwal-volume and --pgwal-directory go together"
		outside  = "is not a path inside the volume"
	)
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no subcommand":      {nil, usage},
		"unknown subcommand": {argv("copy"), usage},
		"unknown flag":       {argv("keygen --force"), "flag provided but not defined"},
		"missing flag":       {argv("keygen --session a"), "--out is required"},
		"stray argument":     {argv("keygen --session a --out %s again", dir), `unexpected argument "again"`},
		"fact without value": {argv("receive --fact side"), "want K=V"},
		// The flags of the list of named roots are gone.
		"send with a root":  {argv(send + data + "--root pgdata=/nowhere"), noFlag + "root"},
		"send with only":    {argv(send + data + "--only pgwal:*.history"), noFlag + "only"},
		"send with hold":    {argv(send + data + "--hold pgdata:PG_VERSION"), noFlag + "hold"},
		"write with a root": {argv(write + data + "--root pgdata=/nowhere"), noFlag + "root"},
		"write with only":   {argv(write + data + "--only pgwal:*.history"), noFlag + "only"},
		"write with hold":   {argv(write + data + "--hold pgdata:PG_VERSION"), noFlag + "hold"},

		"send without the data volume":       {argv(send + "--pgdata-directory pg17"), "--pgdata-volume is required"},
		"send without the data directory":    {argv(send + "--pgdata-volume /nowhere"), "--pgdata-directory is required"},
		"write without the data volume":      {argv(write + "--pgdata-directory pg17"), "--pgdata-volume is required"},
		"write without the data directory":   {argv(write + "--pgdata-volume /nowhere"), "--pgdata-directory is required"},
		"send with the WAL volume alone":     {argv(send + data + "--pgwal-volume /nowhere"), together},
		"send with the WAL directory alone":  {argv(send + data + "--pgwal-directory pg17_wal"), together},
		"write with the WAL volume alone":    {argv(write + data + "--pgwal-volume /nowhere"), together},
		"write with the WAL directory alone": {argv(write + data + "--pgwal-directory pg17_wal"), together},
		"send with a data directory above the volume": {
			argv(send + "--pgdata-volume /nowhere --pgdata-directory ../x"), `--pgdata-directory "../x" ` + outside,
		},
		"send with an absolute data directory": {
			argv(send + "--pgdata-volume /nowhere --pgdata-directory /pg17"), `--pgdata-directory "/pg17" ` + outside,
		},
		"send with an empty data directory": {
			argv(send+"--pgdata-volume /nowhere --pgdata-directory %s", ""), `--pgdata-directory "" ` + outside,
		},
		"send with a WAL directory above the volume": {
			argv(send + data + "--pgwal-volume /nowhere --pgwal-directory a/../../x"), `--pgwal-directory "a/../../x" ` + outside,
		},
		"write with a data directory above the volume": {
			argv(write + "--pgdata-volume /nowhere --pgdata-directory ../x"), `--pgdata-directory "../x" ` + outside,
		},
		"write with an absolute WAL directory": {
			argv(write + data + "--pgwal-volume /nowhere --pgwal-directory /wal"), `--pgwal-directory "/wal" ` + outside,
		},
		"send with unknown WAL files": {argv(send + data + "--wal-files some"), `--wal-files "some" is neither required nor all`},
		"send with an unknown state": {
			argv(send + data + "--accept-state in-production"), `--accept-state "in-production" is neither shut-down nor shut-down-in-recovery`,
		},
		"send with the text of a state": {
			argv(send+data+"--accept-state %s", "shut down"), `--accept-state "shut down" is neither`,
		},
		"send with a heartbeat interval of zero": {
			argv(send + data + "--heartbeat-interval 0"), "--heartbeat-interval 0s is below 1ms",
		},
		"receive with a negative heartbeat interval": {
			argv("receive --session usage --keys /nowhere --link-mode dial --link-address 127.0.0.1:1 --writer 127.0.0.1:1 --heartbeat-interval -1s"),
			"--heartbeat-interval -1s is below 1ms",
		},
		// A writer takes the interval of the head.
		"write with a heartbeat interval": {argv(write + data + "--heartbeat-interval 5s"), noFlag + "heartbeat-interval"},
		"write with WAL files":            {argv(write + data + "--wal-files all"), noFlag + "wal-files"},
		"write with a state":              {argv(write + data + "--accept-state shut-down"), noFlag + "accept-state"},
		"receive with a data volume":      {argv("receive --pgdata-volume /nowhere"), noFlag + "pgdata-volume"},
		"receive without writer": {
			argv("receive --session usage --keys %s --link-mode dial --link-address 127.0.0.1:1", keys), "--writer is required",
		},
		"unknown link mode": {
			argv("send --session usage --keys %s --link-mode sideways --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg17", keys, dir),
			`--link-mode "sideways" is neither dial nor listen`,
		},
		"relay without a source of sessions": {argv("relay"), "--config or --admin-listen is required"},
		"relay with half an admin endpoint":  {argv("relay --admin-listen 127.0.0.1:0"), "go together"},
		"relay with a stray token file":      {argv("relay --config relay.json --admin-token-file token"), "go together"},
		"install without a path":             {argv("install"), "--to is required"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := Main(tc.args, &stdout, &stderr); code != 2 {
				t.Errorf("exit code %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), tc.want) || stdout.Len() > 0 {
				t.Errorf("stderr %q and stdout %q, want %q on stderr only", &stderr, &stdout, tc.want)
			}
		})
	}
}

func TestMainHelp(t *testing.T) {
	var stderr bytes.Buffer
	if code := Main(argv("send --help"), io.Discard, &stderr); code != 0 {
		t.Errorf("exit code %d, want 0", code)
	}
	for _, flagName := range []string{
		"-link-mode", "-chunk-size", "-pgdata-volume", "-pgdata-directory", "-pgwal-volume", "-pgwal-directory",
		"-wal-files", "-accept-state", "-exclude",
	} {
		if !strings.Contains(stderr.String(), flagName) {
			t.Errorf("the help does not name %s: %s", flagName, &stderr)
		}
	}
	for _, gone := range []string{"-root", "-only", "-hold"} {
		if strings.Contains(stderr.String(), gone+" ") {
			t.Errorf("the help still names %s: %s", gone, &stderr)
		}
	}
}

func TestMainFailures(t *testing.T) {
	const id = "failures"
	keys := keygen(t, id)
	// Every error below has to name this path, so the operator sees what is not there.
	missing := filepath.Join(t.TempDir(), "missing")
	typo := filepath.Join(t.TempDir(), "typo.json")
	if err := os.WriteFile(typo, []byte(`{"listen": "127.0.0.1:0", "journaldirectory": "/meta"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// A relay that holds the material of a peer could read the copy.
	peerKeys := relayConfig(t, "127.0.0.1:0", id, filepath.Join(keys, "sender"))
	// Nothing listens here, so the one attempt of a receive ends at its first connection.
	closed := freeAddr(t)
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"keygen into a used directory": {argv("keygen --session %s --out %s", id, keys), "exists"},
		"send without key material": {
			argv("send --session a --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg17", missing, missing),
			missing,
		},
		"send without the data directory": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg17", id, keys, missing),
			"send: the data directory: lstat " + filepath.Join(missing, "pg17"),
		},
		// The message is the last line on stderr, and the operator copies it into the status.
		"send from a database that runs or crashed": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg14",
				id, keys, dataVolume(t, "pg14-production.control")),
			"manager proxy send: send: cluster state \"in production\" is not accepted: want \"shut down\" or \"shut down in recovery\"\n",
		},
		"send from a primary when only a standby is accepted": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg14"+
				" --accept-state shut-down-in-recovery", id, keys, dataVolume(t, "pg14-shutdown.control")),
			"manager proxy send: send: cluster state \"shut down\" is not accepted: want \"shut down in recovery\"\n",
		},
		"send from a standby when only a primary is accepted": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg14"+
				" --accept-state shut-down", id, keys, dataVolume(t, "pg14-recovery.control")),
			"manager proxy send: send: cluster state \"shut down in recovery\" is not accepted: want \"shut down\"\n",
		},
		"send without the REDO segment": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg14"+
				" --wal-files all", id, keys, dataVolume(t, "pg14-shutdown.control")),
			"manager proxy send: send: the WAL directory holds no segment 000000010000000300000002: the REDO segment of the latest checkpoint is missing\n",
		},
		"send with an exclude of another root": {
			argv("send --session %s --keys %s --link-mode dial --link-address 127.0.0.1:1 --pgdata-volume %s --pgdata-directory pg14"+
				" --exclude data:lost+found", id, keys, dataVolume(t, "pg14-shutdown.control")),
			`exclude "data:lost+found": want ROOT:PATTERN`,
		},
		"receive without key material": {
			argv("receive --session a --keys %s --link-mode dial --link-address 127.0.0.1:1 --writer 127.0.0.1:1", missing), missing,
		},
		"receive without a peer on the link": {
			argv("receive --session %s --keys %s --link-mode dial --link-address %s --writer 127.0.0.1:1 --heartbeat-interval 2s", id, keys, closed),
			"manager proxy receive: dial tcp " + closed,
		},
		"write without the data volume": {
			argv("write --session %s --keys %s --listen 127.0.0.1:0 --pgdata-volume %s --pgdata-directory pg17", id, keys, missing), missing,
		},
		"relay without its file":        {argv("relay --config %s", missing), missing},
		"relay with a misspelled field": {argv("relay --config %s", typo), "journaldirectory"},
		"relay with peer material":      {argv("relay --config %s", peerKeys), "must not hold peer material"},
		"install into nowhere":          {argv("install --to %s/manager", missing), missing},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			if code := Main(tc.args, io.Discard, &stderr); code != 1 {
				t.Errorf("exit code %d, want 1", code)
			}
			if !strings.Contains(stderr.String(), tc.want) || (strings.HasSuffix(tc.want, "\n") && stderr.String() != tc.want) {
				t.Errorf("stderr %q, want %q in it", &stderr, tc.want)
			}
		})
	}
}

// dataVolume makes a data volume with the data directory pg14, which holds a
// control file of the reader package and an empty pg_wal.
func dataVolume(t *testing.T, control string) string {
	t.Helper()
	volume := t.TempDir()
	raw, err := os.ReadFile(filepath.Join("..", "pgcontrol", "testdata", control))
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"global", "pg_wal"} {
		if err := os.MkdirAll(filepath.Join(volume, "pg14", dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range map[string][]byte{"PG_VERSION": []byte("14\n"), "global/pg_control": raw} {
		if err := os.WriteFile(filepath.Join(volume, "pg14", filepath.FromSlash(name)), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return volume
}

func TestInstall(t *testing.T) {
	to := filepath.Join(t.TempDir(), "manager")
	// A file from an earlier install must not keep its content or its mode.
	if err := os.WriteFile(to, bytes.Repeat([]byte("old"), 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if code := Main(argv("install --to %s", to), io.Discard, &stderr); code != 0 {
		t.Fatalf("exit code %d: %s", code, &stderr)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(to)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(to)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) || info.Mode().Perm() != 0o755 {
		t.Errorf("%d bytes with mode %v, want the %d bytes of this binary with mode 0755", len(got), info.Mode().Perm(), len(want))
	}
}

func TestProgressPrintsJSONLines(t *testing.T) {
	const role = "sender"
	var out bytes.Buffer
	report := progress(&out)
	report(wire.Progress{Role: role, Step: "send", Attempt: 1, ChunksTotal: 4, ChunksDone: 1, BytesTotal: 40, BytesDone: 10})
	report(wire.Progress{Role: role, Step: "done", Attempt: 1, ChunksTotal: 4, ChunksDone: 4, BytesTotal: 40, BytesDone: 40})
	// A line names the database only when its role knows it, and then the two fields come last.
	report(wire.Progress{
		Role: role, Step: "walk", ChunksTotal: 812, BytesTotal: 54198272000,
		SystemIdentifier: "7715852956029782674", ClusterState: "shut down",
	})
	want := `{"role":"sender","step":"send","attempt":1,"chunksTotal":4,"chunksDone":1,"bytesTotal":40,"bytesDone":10}
{"role":"sender","step":"done","attempt":1,"chunksTotal":4,"chunksDone":4,"bytesTotal":40,"bytesDone":40}
{"role":"sender","step":"walk","attempt":0,"chunksTotal":812,"chunksDone":0,"bytesTotal":54198272000,"bytesDone":0,"systemIdentifier":"7715852956029782674","clusterState":"shut down"}
`
	if out.String() != want {
		t.Errorf("got %q, want %q", &out, want)
	}
}

// fakeSecrets stands in for the Secrets of one namespace.
type fakeSecrets map[string]map[string][]byte

func (f fakeSecrets) Get(_ context.Context, name string, _ metav1.GetOptions) (*corev1.Secret, error) {
	data, ok := f[name]
	if !ok {
		return nil, errors.New("secret " + name + " not found")
	}
	return &corev1.Secret{Data: data}, nil
}

func TestSecretKey(t *testing.T) {
	key := bytes.Repeat([]byte{0xa7}, 32)
	load := secretKey(fakeSecrets{
		"good":    {secretKeyName: []byte(hex.EncodeToString(key) + "\n")},
		"no-key":  {"tls.key": []byte("other")},
		"not-hex": {secretKeyName: []byte("this is the secret text")},
	})
	got, err := load(t.Context(), "good")
	if err != nil || !bytes.Equal(got, key) {
		t.Errorf("good: %x, %v", got, err)
	}
	for name, want := range map[string]string{"no-key": "has no key relay.key", "not-hex": "is not hex", "absent": "not found"} {
		_, err := load(t.Context(), name)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", name, err, want)
		}
		// The content of a Secret must never reach an answer of the admin endpoint.
		if err != nil && strings.Contains(err.Error(), "secret text") {
			t.Errorf("%s: the error quotes the Secret: %v", name, err)
		}
	}
}

// freeAddr returns a loopback address that was free a moment ago. The relay
// takes its addresses as flags, so the test cannot ask which port it bound.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return ln.Addr().String()
}

// startRelay runs the subcommand until the test ends and fails on any exit code but 0.
func startRelay(t *testing.T, args []string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var stderr bytes.Buffer
	code := 0
	go func() {
		defer close(done)
		code = run(ctx, args, io.Discard, &stderr)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		if code != 0 {
			t.Errorf("relay: exit code %d: %s", code, &stderr)
		}
	})
}

// awaitPreamble connects like a peer and reads the first record of the relay.
func awaitPreamble(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(waitFor); ; time.Sleep(10 * time.Millisecond) {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			magic := make([]byte, len(wire.Magic))
			_, err = io.ReadFull(conn, magic)
			if err = errors.Join(err, conn.Close()); err == nil && string(magic) == wire.Magic {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no relay at %s: %v", addr, err)
		}
	}
}

// admin calls the admin endpoint and returns the status code. It waits until the endpoint is up.
func admin(t *testing.T, method, url, token, body string) int {
	t.Helper()
	for deadline := time.Now().Add(waitFor); ; time.Sleep(10 * time.Millisecond) {
		req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
			return resp.StatusCode
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %s: %v", method, url, err)
		}
	}
}

func relayConfig(t *testing.T, listen, id, keyDir string) string {
	t.Helper()
	raw := fmt.Sprintf(`{"listen": %q, "sessions": [{"id": %q, "keyDir": %q, "channels": 2,
		"sender": {"mode": "listen"}, "receiver": {"mode": "dial", "address": "127.0.0.1:1"}}]}`, listen, id, keyDir)
	name := filepath.Join(t.TempDir(), "relay.json")
	if err := os.WriteFile(name, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestRelay(t *testing.T) {
	const (
		token     = "admin-token"
		namespace = "operator"
		put       = `{"secretName": "added-keys", "channels": 2, "sender": {"mode": "listen"}, "receiver": {"mode": "listen"}}`
	)
	fixedKeys := relayKeys(t, "fixed")
	addedKey, err := os.ReadFile(filepath.Join(relayKeys(t, "added"), secretKeyName))
	if err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	inCluster := newSecrets
	t.Cleanup(func() { newSecrets = inCluster })
	newSecrets = func(ns string) (secretGetter, error) {
		if ns != namespace {
			return nil, errors.New("wrong namespace " + ns)
		}
		return fakeSecrets{"added-keys": {secretKeyName: addedKey}}, nil
	}

	t.Run("the file alone", func(t *testing.T) {
		listen := freeAddr(t)
		startRelay(t, argv("relay --config %s", relayConfig(t, listen, "fixed", fixedKeys)))
		awaitPreamble(t, listen)
	})

	t.Run("the admin endpoint alone", func(t *testing.T) {
		listen, adminAddr, journal := freeAddr(t), freeAddr(t), t.TempDir()
		startRelay(t, argv("relay --listen %s --journal-dir %s --admin-listen %s --admin-token-file %s --secret-namespace %s",
			listen, journal, adminAddr, tokenFile, namespace))
		url := "http://" + adminAddr
		if code := admin(t, http.MethodGet, url+"/healthz", "", ""); code != http.StatusOK {
			t.Errorf("healthz: %d, want 200", code)
		}
		if code := admin(t, http.MethodPut, url+"/v1/sessions/added", "", put); code != http.StatusUnauthorized {
			t.Errorf("PUT without the token: %d, want 401", code)
		}
		if code := admin(t, http.MethodPut, url+"/v1/sessions/added", token, put); code != http.StatusOK {
			t.Errorf("PUT: %d, want 200", code)
		}
		if code := admin(t, http.MethodGet, url+"/v1/sessions/added", token, ""); code != http.StatusOK {
			t.Errorf("GET: %d, want 200", code)
		}
		unknown := strings.Replace(put, "added-keys", "other-keys", 1)
		if code := admin(t, http.MethodPut, url+"/v1/sessions/other", token, unknown); code != http.StatusUnprocessableEntity {
			t.Errorf("PUT with a Secret that is not there: %d, want 422", code)
		}
		awaitPreamble(t, listen)
		saved, err := os.ReadFile(filepath.Join(journal, "sessions.json"))
		if err != nil || !bytes.Contains(saved, []byte("added-keys")) || bytes.Contains(saved, bytes.TrimSpace(addedKey)) {
			t.Errorf("sessions.json must name the Secret and never hold the key: %s (%v)", saved, err)
		}
	})

	t.Run("the file and the admin endpoint", func(t *testing.T) {
		listen, adminAddr := freeAddr(t), freeAddr(t)
		// The file names no listen address here: the flag is the only source of it.
		startRelay(t, argv("relay --config %s --listen %s --admin-listen %s --admin-token-file %s --secret-namespace %s",
			relayConfig(t, "", "fixed", fixedKeys), listen, adminAddr, tokenFile, namespace))
		url := "http://" + adminAddr + "/v1/sessions/"
		if code := admin(t, http.MethodGet, url+"fixed", token, ""); code != http.StatusOK {
			t.Errorf("GET of the session of the file: %d, want 200", code)
		}
		if code := admin(t, http.MethodPut, url+"added", token, put); code != http.StatusOK {
			t.Errorf("PUT: %d, want 200", code)
		}
		if code := admin(t, http.MethodDelete, url+"added", token, ""); code != http.StatusNoContent {
			t.Errorf("DELETE: %d, want 204", code)
		}
		if code := admin(t, http.MethodGet, url+"added", token, ""); code != http.StatusNotFound {
			t.Errorf("GET after DELETE: %d, want 404", code)
		}
	})

	t.Run("an empty token file", func(t *testing.T) {
		empty := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		code := run(t.Context(), argv("relay --listen 127.0.0.1:0 --admin-listen 127.0.0.1:0 --admin-token-file %s --secret-namespace %s",
			empty, namespace), io.Discard, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "holds no token") {
			t.Errorf("exit code %d, stderr %q", code, &stderr)
		}
	})

	t.Run("an admin address in use", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		var stderr bytes.Buffer
		code := run(t.Context(), argv("relay --listen 127.0.0.1:0 --admin-listen %s --admin-token-file %s --secret-namespace %s",
			ln.Addr().String(), tokenFile, namespace), io.Discard, &stderr)
		if code != 1 || !strings.Contains(stderr.String(), "address already in use") {
			t.Errorf("exit code %d, stderr %q", code, &stderr)
		}
	})
}
