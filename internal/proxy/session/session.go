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

// Package session makes and loads the key material of one proxy session: the
// relay key that pairs channels, and a throwaway CA with one leaf per role
// that carries the end-to-end TLS. The relay never holds the CA or a leaf.
package session

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

const (
	relayKeyFile = "relay.key"
	relayKeySize = 32
	caFile       = "ca.crt"
	tlsKeyFile   = "tls.key"

	roleSender   = "sender"
	roleReceiver = "receiver"
	roleWriter   = "writer"
)

// ValidID accepts a lower-case DNS label of 1 to 32 bytes.
func ValidID(id string) error {
	if len(id) < 1 || len(id) > 32 {
		return fmt.Errorf("session: id %q must have 1 to 32 bytes", id)
	}
	for i := range len(id) {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case c == '-' && i > 0 && i < len(id)-1:
		default:
			return fmt.Errorf("session: id %q is not a DNS label", id)
		}
	}
	return nil
}

// DNSName is the single SAN of the certificate of a role in a session.
func DNSName(role, sessionID string) string {
	return role + "." + sessionID + ".pgcopydb-proxy.internal"
}

// Generate writes relay/, sender/ and receiver/ under outDir. The CA key is
// never written, so nobody can issue another certificate for the session.
// It refuses to overwrite, so material of two runs never mixes.
func Generate(sessionID, outDir string) error {
	if err := ValidID(sessionID); err != nil {
		return err
	}
	raw := make([]byte, relayKeySize)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	relayKey := []byte(hex.EncodeToString(raw))

	// Backdated, because the clocks of the clusters are not in step.
	notBefore := time.Now().Add(-5 * time.Minute)
	notAfter := time.Now().Add(7 * 24 * time.Hour)
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pgcopydb-proxy session " + sessionID},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return err
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		return err
	}
	leaf := func(role string, serial int64, usage ...x509.ExtKeyUsage) (crt, key []byte, err error) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: DNSName(role, sessionID)},
			DNSNames:     []string{DNSName(role, sessionID)},
			NotBefore:    notBefore,
			NotAfter:     notAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  usage,
		}, ca, &k.PublicKey, caKey)
		if err != nil {
			return nil, nil, err
		}
		keyDER, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			return nil, nil, err
		}
		return pemBlock("CERTIFICATE", der), pemBlock("PRIVATE KEY", keyDER), nil
	}
	// Each role gets only the usage its place in the conversation needs.
	senderCrt, senderKey, err := leaf(roleSender, 2, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return err
	}
	receiverCrt, receiverKey, err := leaf(roleReceiver, 3, x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return err
	}
	writerCrt, writerKey, err := leaf(roleWriter, 4, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return err
	}
	caCrt := pemBlock("CERTIFICATE", caDER)
	dirs := map[string]map[string][]byte{
		"relay":    {relayKeyFile: relayKey},
		roleSender: {relayKeyFile: relayKey, caFile: caCrt, "tls.crt": senderCrt, tlsKeyFile: senderKey},
		roleReceiver: {
			relayKeyFile: relayKey, caFile: caCrt, "tls.crt": receiverCrt, tlsKeyFile: receiverKey,
			"writer.crt": writerCrt, "writer.key": writerKey,
		},
	}
	for dir, files := range dirs {
		if err := os.MkdirAll(filepath.Join(outDir, dir), 0o700); err != nil {
			return err
		}
		for name, data := range files {
			if err := writeNew(filepath.Join(outDir, dir, name), data); err != nil {
				return err
			}
		}
	}
	return nil
}

func pemBlock(kind string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
}

func writeNew(name string, data []byte) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	return f.Close()
}

// LoadRelayKey reads relay.key for a relay. It refuses a directory that holds
// ca.crt, tls.key or writer.key: a relay with peer material could read the copy.
func LoadRelayKey(dir string) ([]byte, error) {
	for _, name := range []string{caFile, tlsKeyFile, "writer.key"} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if err == nil {
			return nil, fmt.Errorf("session: %s holds %s, a relay must not hold peer material", dir, name)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	return readRelayKey(dir)
}

func readRelayKey(dir string) ([]byte, error) {
	raw, err := os.ReadFile(filepath.Join(dir, relayKeyFile))
	if err != nil {
		return nil, err
	}
	raw = bytes.TrimSpace(raw)
	key := make([]byte, hex.DecodedLen(len(raw)))
	// The hex error quotes the bad byte, and no part of a key belongs in a log.
	if _, err := hex.Decode(key, raw); err != nil {
		return nil, fmt.Errorf("session: %s in %s is not hex", relayKeyFile, dir)
	}
	if len(key) < relayKeySize {
		return nil, fmt.Errorf("session: %s in %s has %d bytes, want at least %d", relayKeyFile, dir, len(key), relayKeySize)
	}
	return key, nil
}

// Peer is the material of one role of a session.
type Peer struct {
	relayKey []byte
	ca       *x509.CertPool
	cert     tls.Certificate
}

// Load reads the material of one role: "sender", "receiver" or "writer".
// "writer" reads writer.crt and writer.key from the receiver directory.
func Load(dir, role string) (*Peer, error) {
	sub, name := role, "tls"
	switch role {
	case roleSender, roleReceiver:
	case roleWriter:
		sub, name = roleReceiver, roleWriter
	default:
		return nil, fmt.Errorf("session: unknown role %q", role)
	}
	// dir may be the keygen output or the role directory in it: both name the same files.
	if st, err := os.Stat(filepath.Join(dir, sub)); err == nil && st.IsDir() {
		dir = filepath.Join(dir, sub)
	}
	key, err := readRelayKey(dir)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(filepath.Join(dir, caFile))
	if err != nil {
		return nil, err
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("session: %s in %s holds no certificate", caFile, dir)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key"))
	if err != nil {
		return nil, fmt.Errorf("session: %s material in %s: %w", role, dir, err)
	}
	return &Peer{relayKey: key, ca: ca, cert: cert}, nil
}

// RelayKey is the key for the preamble towards the relay.
func (p *Peer) RelayKey() []byte { return p.relayKey }

// ClientTLS is the config of the dialing side towards peerRole.
func (p *Peer) ClientTLS(peerRole, sessionID string) *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		SessionTicketsDisabled: true,
		Certificates:           []tls.Certificate{p.cert},
		RootCAs:                p.ca,
		ServerName:             DNSName(peerRole, sessionID),
	}
}

// ServerTLS is the config of the accepting side. The CA signs every role of
// the session, so the chain alone does not tell a sender from a writer.
func (p *Peer) ServerTLS(peerRole, sessionID string) *tls.Config {
	want := DNSName(peerRole, sessionID)
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		SessionTicketsDisabled: true,
		Certificates:           []tls.Certificate{p.cert},
		ClientCAs:              p.ca,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		VerifyPeerCertificate: func(_ [][]byte, chains [][]*x509.Certificate) error {
			if len(chains) == 0 || len(chains[0]) == 0 {
				return errors.New("session: no verified client certificate")
			}
			if names := chains[0][0].DNSNames; len(names) != 1 || names[0] != want {
				return fmt.Errorf("session: client certificate is for %q, want %q", names, want)
			}
			return nil
		},
	}
}
