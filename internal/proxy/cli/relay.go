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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/ydixken/pgcopydb-operator/internal/proxy/relay"
	"github.com/ydixken/pgcopydb-operator/internal/proxy/session"
)

// secretKeyName is the key of a session Secret that holds the relay key.
const secretKeyName = "relay.key"

// relayFile is the JSON file of --config.
type relayFile struct {
	Listen     string `json:"listen"`
	JournalDir string `json:"journalDir"`
	Sessions   []struct {
		ID       string    `json:"id"`
		KeyDir   string    `json:"keyDir"`
		Channels int       `json:"channels"`
		Sender   relay.Leg `json:"sender"`
		Receiver relay.Leg `json:"receiver"`
	} `json:"sessions"`
}

func loadRelayFile(name string) (relay.Config, error) {
	raw, err := os.ReadFile(name)
	if err != nil {
		return relay.Config{}, err
	}
	var file relayFile
	dec := json.NewDecoder(bytes.NewReader(raw))
	// A misspelled field would otherwise leave a leg or the journal at its zero value without a word.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&file); err != nil {
		return relay.Config{}, fmt.Errorf("%s: %w", name, err)
	}
	cfg := relay.Config{Listen: file.Listen, JournalDir: file.JournalDir}
	for _, s := range file.Sessions {
		key, err := session.LoadRelayKey(s.KeyDir)
		if err != nil {
			return relay.Config{}, err
		}
		cfg.Sessions = append(cfg.Sessions,
			relay.Session{ID: s.ID, Key: key, Sender: s.Sender, Receiver: s.Receiver, Channels: s.Channels})
	}
	return cfg, nil
}

// secretGetter is the one call the relay makes to the Kubernetes API.
type secretGetter interface {
	Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error)
}

// newSecrets returns the reader for the Secrets of one namespace. A test replaces it.
var newSecrets = func(namespace string) (secretGetter, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return client.CoreV1().Secrets(namespace), nil
}

// secretKey returns the loader that the admin endpoint calls for the relay key of a session.
func secretKey(secrets secretGetter) func(ctx context.Context, name string) ([]byte, error) {
	return func(ctx context.Context, name string) ([]byte, error) {
		secret, err := secrets.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		raw, ok := secret.Data[secretKeyName]
		if !ok {
			return nil, fmt.Errorf("secret %s has no key %s", name, secretKeyName)
		}
		raw = bytes.TrimSpace(raw)
		key := make([]byte, hex.DecodedLen(len(raw)))
		// The hex error quotes the bad byte, and no part of a key belongs in an answer or a log.
		if _, err := hex.Decode(key, raw); err != nil {
			return nil, fmt.Errorf("secret %s: %s is not hex", name, secretKeyName)
		}
		return key, nil
	}
}

func runRelay(ctx context.Context, fs *flag.FlagSet, args []string, _ io.Writer) error {
	config := fs.String("config", "", "JSON file with the listen address, the journal directory and the sessions")
	listen := fs.String("listen", "", "address the peers connect to, overrides the file")
	journalDir := fs.String("journal-dir", "", "directory of the journal, overrides the file")
	adminListen := fs.String("admin-listen", "", "address of the admin endpoint that registers sessions at runtime")
	tokenFile := fs.String("admin-token-file", "", "file with the bearer token of the admin endpoint")
	namespace := fs.String("secret-namespace", "", "namespace of the session Secrets")
	if err := parse(fs, args); err != nil {
		return err
	}
	admin := *adminListen != ""
	switch {
	case *config == "" && !admin:
		return usageError{errors.New("--config or --admin-listen is required")}
	case admin != (*tokenFile != "") || admin != (*namespace != ""):
		return usageError{errors.New("--admin-listen, --admin-token-file and --secret-namespace go together")}
	}

	var cfg relay.Config
	if *config != "" {
		var err error
		if cfg, err = loadRelayFile(*config); err != nil {
			return err
		}
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *journalDir != "" {
		cfg.JournalDir = *journalDir
	}
	if !admin {
		r, err := relay.New(cfg)
		if err != nil {
			return err
		}
		return r.Run(ctx)
	}

	token, err := os.ReadFile(*tokenFile)
	if err != nil {
		return err
	}
	token = bytes.TrimSpace(token)
	if len(token) == 0 {
		return fmt.Errorf("%s holds no token", *tokenFile)
	}
	secrets, err := newSecrets(*namespace)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *adminListen)
	if err != nil {
		return err
	}
	r, err := relay.New(cfg)
	if err != nil {
		return errors.Join(err, ln.Close())
	}
	srv := &http.Server{Handler: r.AdminHandler(string(token), secretKey(secrets)), ReadHeaderTimeout: 10 * time.Second}
	// A relay that cannot be managed any more must not look healthy, so it stops with its admin endpoint.
	ctx, cancel := context.WithCancel(ctx)
	served := make(chan error, 1)
	go func() {
		served <- srv.Serve(ln)
		cancel()
	}()
	err = r.Run(ctx)
	closeErr := srv.Close()
	if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	return errors.Join(err, closeErr)
}
