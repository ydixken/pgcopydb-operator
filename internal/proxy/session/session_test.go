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

package session

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testID = "move-01"

	// What the server reports when the client refused it, and when it refused the role of the client.
	alertBadCert = "bad certificate"
	wrongRole    = "client certificate is for"
)

func generate(t *testing.T, id string) string {
	t.Helper()
	dir := t.TempDir()
	if err := Generate(id, dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

func load(t *testing.T, dir, role string) *Peer {
	t.Helper()
	p, err := Load(dir, role)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestValidID(t *testing.T) {
	for _, id := range []string{"a", "0", "move-01", "a-b-c", strings.Repeat("a", 32)} {
		if err := ValidID(id); err != nil {
			t.Errorf("ValidID(%q) = %v", id, err)
		}
	}
	for _, id := range []string{
		"", strings.Repeat("a", 33), "Move", "-a", "a-", "-", "a.b", "a_b", "a b", "a/b", "../a", "a\n", "é",
	} {
		if err := ValidID(id); err == nil {
			t.Errorf("ValidID(%q) must fail", id)
		}
	}
}

func TestDNSName(t *testing.T) {
	if got, want := DNSName(roleWriter, testID), "writer.move-01.pgcopydb-proxy.internal"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestGenerateLayout(t *testing.T) {
	dir := generate(t, testID)
	want := map[string][]string{
		"relay":      {relayKeyFile},
		roleSender:   {caFile, relayKeyFile, "tls.crt", tlsKeyFile},
		roleReceiver: {caFile, relayKeyFile, "tls.crt", tlsKeyFile, "writer.crt", "writer.key"},
	}
	top, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != len(want) {
		t.Errorf("%d directories, want %d", len(top), len(want))
	}
	keys := make([][]byte, 0, len(want))
	for sub, names := range want {
		entries, err := os.ReadDir(filepath.Join(dir, sub))
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(entries))
		for _, e := range entries {
			got = append(got, e.Name())
			info, err := e.Info()
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode() != 0o600 {
				t.Errorf("%s/%s has mode %v, want 0600", sub, e.Name(), info.Mode())
			}
		}
		if !slices.Equal(got, names) {
			t.Errorf("%s holds %v, want %v", sub, got, names)
		}
		raw, err := os.ReadFile(filepath.Join(dir, sub, relayKeyFile))
		if err != nil {
			t.Fatal(err)
		}
		key, err := hex.DecodeString(string(raw))
		if err != nil || len(key) != 32 {
			t.Errorf("%s/relay.key: %d bytes, %v", sub, len(key), err)
		}
		keys = append(keys, key)
	}
	if !slices.Equal(keys[0], keys[1]) || !slices.Equal(keys[1], keys[2]) {
		t.Error("the three relay keys differ")
	}

	if err := Generate(testID, dir); err == nil {
		t.Error("Generate must not overwrite existing material")
	}
	if err := Generate("Bad_ID", t.TempDir()); err == nil {
		t.Error("Generate must refuse a bad session id")
	}
	other := generate(t, testID)
	a, err := LoadRelayKey(filepath.Join(dir, "relay"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadRelayKey(filepath.Join(other, "relay"))
	if err != nil {
		t.Fatal(err)
	}
	if slices.Equal(a, b) {
		t.Error("two runs made the same relay key")
	}
}

func readCert(t *testing.T, name string) *x509.Certificate {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		t.Fatalf("%s holds no PEM block", name)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func TestGenerateCertificates(t *testing.T) {
	dir := generate(t, testID)
	ca := readCert(t, filepath.Join(dir, roleSender, caFile))
	if !ca.IsCA || !ca.Equal(readCert(t, filepath.Join(dir, roleReceiver, caFile))) {
		t.Error("both sides must hold the same CA certificate")
	}
	for file, role := range map[string]string{
		"sender/tls.crt":      roleSender,
		"receiver/tls.crt":    roleReceiver,
		"receiver/writer.crt": roleWriter,
	} {
		cert := readCert(t, filepath.Join(dir, filepath.FromSlash(file)))
		if !slices.Equal(cert.DNSNames, []string{DNSName(role, testID)}) {
			t.Errorf("%s: SAN %v", file, cert.DNSNames)
		}
		if len(cert.IPAddresses)+len(cert.URIs)+len(cert.EmailAddresses) != 0 || cert.IsCA {
			t.Errorf("%s: more than one DNS SAN, or a CA", file)
		}
		pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
		if !ok || pub.Curve != elliptic.P256() {
			t.Errorf("%s: key is not ECDSA P-256", file)
		}
		if err := cert.CheckSignatureFrom(ca); err != nil {
			t.Errorf("%s: not signed by the session CA: %v", file, err)
		}
		if left := time.Until(cert.NotAfter); left > 7*24*time.Hour || left < 7*24*time.Hour-time.Minute {
			t.Errorf("%s: valid for %v more, want 7 days", file, left)
		}
		if cert.NotBefore.After(time.Now()) {
			t.Errorf("%s: not valid yet", file)
		}
		// The CA key is never written: no key file may match the CA certificate.
		keyFile := strings.TrimSuffix(filepath.Join(dir, filepath.FromSlash(file)), ".crt") + ".key"
		if _, err := tls.LoadX509KeyPair(filepath.Join(dir, roleSender, caFile), keyFile); err == nil {
			t.Errorf("%s is the CA key", keyFile)
		}
	}
}

func TestLoad(t *testing.T) {
	dir := generate(t, testID)
	relayKey, err := LoadRelayKey(filepath.Join(dir, "relay"))
	if err != nil {
		t.Fatal(err)
	}
	if len(relayKey) != 32 {
		t.Fatalf("relay key has %d bytes", len(relayKey))
	}
	for role, sub := range map[string]string{roleSender: roleSender, roleReceiver: roleReceiver, roleWriter: roleReceiver} {
		// Both the keygen output and the role directory are accepted.
		for _, from := range []string{dir, filepath.Join(dir, sub)} {
			p := load(t, from, role)
			if !slices.Equal(p.RelayKey(), relayKey) {
				t.Errorf("%s from %s: relay key differs", role, from)
			}
			if got := p.cert.Leaf.DNSNames; !slices.Equal(got, []string{DNSName(role, testID)}) {
				t.Errorf("%s from %s: loaded the certificate of %v", role, from, got)
			}
		}
	}
	if _, err := Load(dir, "relay"); err == nil {
		t.Error("Load must refuse an unknown role")
	}
	if _, err := Load(filepath.Join(dir, roleSender), roleWriter); err == nil {
		t.Error("the sender directory holds no writer material")
	}
	if _, err := Load(filepath.Join(dir, "relay"), roleSender); err == nil {
		t.Error("the relay directory holds no peer material")
	}
	if _, err := Load(t.TempDir(), roleSender); err == nil {
		t.Error("Load must fail on an empty directory")
	}
	if err := os.WriteFile(filepath.Join(dir, roleSender, caFile), []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir, roleSender); err == nil {
		t.Error("Load must refuse a CA file without a certificate")
	}
}

func TestLoadRelayKey(t *testing.T) {
	dir := generate(t, testID)
	for _, sub := range []string{roleSender, roleReceiver} {
		if _, err := LoadRelayKey(filepath.Join(dir, sub)); err == nil {
			t.Errorf("LoadRelayKey must refuse the %s directory", sub)
		}
	}
	valid, err := os.ReadFile(filepath.Join(dir, "relay", relayKeyFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, peerFile := range []string{caFile, tlsKeyFile, "writer.key"} {
		d := t.TempDir()
		for _, name := range []string{relayKeyFile, peerFile} {
			if err := os.WriteFile(filepath.Join(d, name), valid, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := LoadRelayKey(d); err == nil || !strings.Contains(err.Error(), peerFile) {
			t.Errorf("LoadRelayKey with %s: %v", peerFile, err)
		}
	}
	for name, content := range map[string]string{
		"short":     strings.Repeat("ab", 31),
		"empty":     "",
		"not hex":   strings.Repeat("zz", 32),
		"odd count": strings.Repeat("ab", 32) + "a",
	} {
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, relayKeyFile), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := LoadRelayKey(d)
		if err == nil {
			t.Errorf("LoadRelayKey must refuse a key that is %s", name)
		} else if content != "" && strings.Contains(err.Error(), content[:2]) {
			t.Errorf("the error for a key that is %s quotes it: %v", name, err)
		}
	}
	// A Secret value or an editor may add a line end.
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, relayKeyFile), append(valid, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if key, err := LoadRelayKey(d); err != nil || len(key) != 32 {
		t.Errorf("a key with a line end: %d bytes, %v", len(key), err)
	}
	if _, err := LoadRelayKey(t.TempDir()); err == nil {
		t.Error("LoadRelayKey must fail without relay.key")
	}
}

// handshake runs one TLS handshake over loopback. In TLS 1.3 the client learns
// of a refused certificate only on its first read, so the server sends a byte.
func handshake(t *testing.T, client, server *tls.Config) (clientErr, serverErr error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = conn.Close() }()
		if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			done <- err
			return
		}
		s := tls.Server(conn, server)
		if err := s.Handshake(); err != nil {
			done <- err
			return
		}
		_, err = s.Write([]byte{1})
		done <- err
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	c := tls.Client(conn, client)
	clientErr = c.Handshake()
	if clientErr == nil {
		_, clientErr = io.ReadFull(c, make([]byte, 1))
	}
	if clientErr == nil {
		if state := c.ConnectionState(); state.Version != tls.VersionTLS13 || state.DidResume {
			t.Errorf("version %x, resumed %v", state.Version, state.DidResume)
		}
	}
	return clientErr, <-done
}

func TestTLS(t *testing.T) {
	dir := generate(t, testID)
	sender, receiver, writer := load(t, dir, roleSender), load(t, dir, roleReceiver), load(t, dir, roleWriter)

	otherDir := generate(t, "move-02")
	otherSender, otherReceiver := load(t, otherDir, roleSender), load(t, otherDir, roleReceiver)
	// The same id made twice is still another session: the CA differs.
	againDir := generate(t, testID)
	againSender, againReceiver := load(t, againDir, roleSender), load(t, againDir, roleReceiver)

	noCert := sender.ClientTLS(roleReceiver, testID)
	noCert.Certificates = nil
	// These clients trust the server and force a foreign certificate on it,
	// so only the server can refuse them.
	force := func(p *Peer) *tls.Config {
		cfg := sender.ClientTLS(roleReceiver, testID)
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &p.cert, nil }
		return cfg
	}
	otherCert, againCert := force(otherSender), force(againSender)

	for name, tc := range map[string]struct {
		client, server *tls.Config
		serverSays     string // "" means the handshake must succeed
	}{
		"sender to receiver": {sender.ClientTLS(roleReceiver, testID), receiver.ServerTLS(roleSender, testID), ""},
		"receiver to writer": {receiver.ClientTLS(roleWriter, testID), writer.ServerTLS(roleReceiver, testID), ""},

		"client of another session": {
			otherSender.ClientTLS(roleReceiver, "move-02"), receiver.ServerTLS(roleSender, testID), alertBadCert,
		},
		"client of another session that claims this one": {
			otherSender.ClientTLS(roleReceiver, testID), receiver.ServerTLS(roleSender, testID), alertBadCert,
		},
		"server of another session": {
			sender.ClientTLS(roleReceiver, testID), otherReceiver.ServerTLS(roleSender, "move-02"), alertBadCert,
		},
		"client of a second run of the same id": {
			againSender.ClientTLS(roleReceiver, testID), receiver.ServerTLS(roleSender, testID), alertBadCert,
		},
		"server of a second run of the same id": {
			sender.ClientTLS(roleReceiver, testID), againReceiver.ServerTLS(roleSender, testID), alertBadCert,
		},
		"certificate of another session": {otherCert, receiver.ServerTLS(roleSender, testID), "unknown authority"},
		"certificate of a second run":    {againCert, receiver.ServerTLS(roleSender, testID), "unknown authority"},
		"right material, wrong session id on the client": {
			sender.ClientTLS(roleReceiver, "move-02"), receiver.ServerTLS(roleSender, testID), alertBadCert,
		},
		"right material, wrong session id on the server": {
			sender.ClientTLS(roleReceiver, testID), receiver.ServerTLS(roleSender, "move-02"), wrongRole,
		},

		"receiver certificate where the sender belongs": {
			receiver.ClientTLS(roleReceiver, testID), receiver.ServerTLS(roleSender, testID), wrongRole,
		},
		"sender certificate where the receiver belongs": {
			sender.ClientTLS(roleWriter, testID), writer.ServerTLS(roleReceiver, testID), wrongRole,
		},
		"writer certificate on the head": {
			sender.ClientTLS(roleReceiver, testID), writer.ServerTLS(roleSender, testID), alertBadCert,
		},
		"receiver certificate on the writer": {
			receiver.ClientTLS(roleWriter, testID), receiver.ServerTLS(roleReceiver, testID), alertBadCert,
		},
		"sender certificate as a server": {
			receiver.ClientTLS(roleSender, testID), sender.ServerTLS(roleReceiver, testID), alertBadCert,
		},

		"client without a certificate": {noCert, receiver.ServerTLS(roleSender, testID), "didn't provide a certificate"},
	} {
		t.Run(name, func(t *testing.T) {
			clientErr, serverErr := handshake(t, tc.client, tc.server)
			if tc.serverSays == "" {
				if clientErr != nil || serverErr != nil {
					t.Errorf("client: %v, server: %v", clientErr, serverErr)
				}
				return
			}
			if clientErr == nil || serverErr == nil {
				t.Fatalf("both sides must fail. client: %v, server: %v", clientErr, serverErr)
			}
			if !strings.Contains(serverErr.Error(), tc.serverSays) {
				t.Errorf("server: %v, want %q. client: %v", serverErr, tc.serverSays, clientErr)
			}
		})
	}
}
