/*
Copyright 2026 Arcade Data Ltd.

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

package tlsmaterial

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"regexp"
	"strings"
	"testing"

	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

// material parses a pair with the CAs it comes with in the source Secret.
func material(t *testing.T, p tlstest.Pair, cas ...*tlstest.CA) *Material {
	t.Helper()
	m, err := Parse(p.CertPEM, p.KeyPEM, tlstest.Bundle(cas...))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestParseKeyFormats(t *testing.T) {
	ca := tlstest.NewCA(t, "a")
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sec1, err := x509.MarshalECPrivateKey(ecKey)
	if err != nil {
		t.Fatal(err)
	}
	rsaPair := ca.Issue(tlstest.Options{Key: rsaKey})
	ecPair := ca.Issue(tlstest.Options{Key: ecKey})
	// openssl ecparam -genkey writes the parameters before the key.
	params := pem.EncodeToMemory(&pem.Block{Type: "EC PARAMETERS", Bytes: []byte{6, 0}})

	for name, tc := range map[string]struct {
		pair tlstest.Pair
		key  []byte
	}{
		"PKCS#1":                {rsaPair, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)})},
		"SEC 1":                 {ecPair, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1})},
		"SEC 1 with parameters": {ecPair, append(params, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1})...)},
		"PKCS#8 RSA":            {rsaPair, rsaPair.KeyPEM},
		"PKCS#8 ECDSA":          {ecPair, ecPair.KeyPEM},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := Parse(tc.pair.CertPEM, tc.key, ca.PEM())
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Check(Requirements{Now: now, Replication: true}); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestParse(t *testing.T) {
	const noKey = "tls.key has no PEM private key"
	ca := tlstest.NewCA(t, "a")
	good := ca.Issue(tlstest.Options{})
	block, _ := pem.Decode(good.KeyPEM)
	broken := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: block.Bytes[:len(block.Bytes)-9]})
	notACert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: block.Bytes})

	for name, tc := range map[string]struct {
		cert, key, ca []byte
		want          []string
	}{
		"no ca.crt":           {good.CertPEM, good.KeyPEM, nil, []string{"ca.crt is required", "ACME"}},
		"blank ca.crt":        {good.CertPEM, good.KeyPEM, []byte(" \n"), []string{"ca.crt is required", "ACME"}},
		"ca.crt is no PEM":    {good.CertPEM, good.KeyPEM, []byte("x"), []string{"ca.crt has no PEM certificate"}},
		"ca.crt holds a key":  {good.CertPEM, good.KeyPEM, good.KeyPEM, []string{"ca.crt has no PEM certificate"}},
		"no tls.crt":          {nil, good.KeyPEM, ca.PEM(), []string{"tls.crt has no PEM certificate"}},
		"tls.crt is a key":    {notACert, good.KeyPEM, ca.PEM(), []string{"certificate 1 in tls.crt cannot be read"}},
		"no tls.key":          {good.CertPEM, nil, ca.PEM(), []string{noKey}},
		"tls.key is broken":   {good.CertPEM, broken, ca.PEM(), []string{"tls.key is not a valid"}},
		"tls.key has no PEM":  {good.CertPEM, block.Bytes, ca.PEM(), []string{noKey}},
		"tls.key is tls.crt":  {good.CertPEM, good.CertPEM, ca.PEM(), []string{noKey}},
		"tls.key is password": {good.CertPEM, pem.EncodeToMemory(&pem.Block{Type: "ENCRYPTED PRIVATE KEY", Bytes: block.Bytes}), ca.PEM(), []string{"protected by a password"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(tc.cert, tc.key, tc.ca)
			if err == nil {
				t.Fatal("accepted")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q does not contain %q", err, want)
				}
			}
			assertNoKey(t, err.Error(), good.KeyPEM)
		})
	}
}

// assertNoKey fails when the text has a line of the PEM key, or its raw bytes.
func assertNoKey(t *testing.T, text string, keyPEM []byte) {
	t.Helper()
	block, _ := pem.Decode(keyPEM)
	if strings.Contains(text, string(block.Bytes[:16])) {
		t.Error("the error contains key bytes")
	}
	for line := range strings.Lines(string(keyPEM)) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "-----") && strings.Contains(text, line) {
			t.Error("the error contains a line of the key")
		}
	}
}

func TestParseDropsRepeatedCAs(t *testing.T) {
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	if got := len(material(t, a.Issue(tlstest.Options{}), a, b, a).CAs); got != 2 {
		t.Errorf("%d CAs, want 2", got)
	}
}

func TestHash(t *testing.T) {
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	leaf, other := a.Issue(tlstest.Options{}), a.Issue(tlstest.Options{})
	hash := material(t, leaf, a, b).Hash()

	if !regexp.MustCompile(`^[0-9a-f]{10}$`).MatchString(hash) {
		t.Errorf("%q is not 10 hex digits", hash)
	}
	if got := material(t, leaf, b, a).Hash(); got != hash {
		t.Errorf("another order of the CAs changes the hash: %s, %s", hash, got)
	}
	if material(t, leaf, a).Hash() == hash {
		t.Error("the hash ignores a CA")
	}
	if material(t, other, a, b).Hash() == hash {
		t.Error("the hash ignores the leaf")
	}
	// The same certificates, with one moved from ca.crt to tls.crt.
	moved := leaf
	moved.CertPEM = append(bytes.Clone(leaf.CertPEM), b.PEM()...)
	if material(t, moved, a).Hash() == hash {
		t.Error("the hash does not tell the chain from the CAs")
	}
}
