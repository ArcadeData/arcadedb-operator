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
	"cmp"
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

func TestParseNamesTheBlockItCannotDecode(t *testing.T) {
	const firstCA = "PEM block 1 in ca.crt cannot be decoded"
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	pair := a.Issue(tlstest.Options{})
	aPEM, bPEM := string(a.PEM()), string(b.PEM())
	glued := strings.TrimSpace(aPEM) + bPEM
	// One character of its base64 text is gone.
	lines := strings.SplitAfter(bPEM, "\n")
	damaged := strings.Join(lines[:2], "") + lines[2][1:] + strings.Join(lines[3:], "")
	truncated := strings.Join(lines[:3], "")
	params := string(pem.EncodeToMemory(&pem.Block{Type: "EC PARAMETERS", Bytes: []byte{6, 0}}))
	key := string(pair.KeyPEM)
	keyLines := strings.SplitAfter(key, "\n")
	damagedKey := keyLines[0] + keyLines[1][1:] + strings.Join(keyLines[2:], "")

	for name, tc := range map[string]struct {
		cert, key, ca string
		want          string
	}{
		"two CAs without a newline":           {ca: glued, want: "PEM block 2 in ca.crt cannot be decoded: its BEGIN line must start on a new line"},
		"the same with a third CA":            {ca: glued + aPEM, want: "PEM block 2 in ca.crt"},
		"the same after another one":          {ca: bPEM + glued, want: "PEM block 3 in ca.crt"},
		"an intermediate without a newline":   {cert: strings.TrimSpace(string(pair.CertPEM)) + aPEM, want: "PEM block 2 in tls.crt"},
		"an indented block":                   {ca: aPEM + "  " + bPEM, want: "PEM block 2 in ca.crt"},
		"a byte order mark":                   {ca: "\ufeff" + aPEM + bPEM, want: "PEM block 1 in ca.crt"},
		"a damaged block at the end":          {ca: aPEM + damaged, want: "PEM block 2 in ca.crt cannot be decoded"},
		"a damaged block before a good one":   {ca: damaged + aPEM, want: firstCA},
		"a truncated block at the end":        {ca: aPEM + truncated, want: "PEM block 2 in ca.crt cannot be decoded"},
		"a truncated block before a good one": {ca: truncated + aPEM, want: firstCA},
		"text after the END line":             {ca: strings.TrimSpace(aPEM) + " # a\n" + bPEM, want: firstCA},
		"a damaged BEGIN line":                {ca: aPEM + bPEM[1:], want: "PEM block 2 in ca.crt cannot be decoded: it has no good BEGIN line"},
		"a damaged key":                       {key: damagedKey, want: "PEM block 1 in tls.key cannot be decoded"},
		"a truncated key":                     {key: strings.Join(keyLines[:2], ""), want: "PEM block 1 in tls.key cannot be decoded"},
		"a key without a newline before it":   {key: strings.TrimSpace(params) + key, want: "PEM block 2 in tls.key cannot be decoded"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(cmp.Or(tc.cert, string(pair.CertPEM))), []byte(cmp.Or(tc.key, key)), []byte(cmp.Or(tc.ca, aPEM)))
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%q does not contain %q", err, tc.want)
			}
			assertNoKey(t, err.Error(), pair.KeyPEM)
			if strings.Contains(err.Error(), strings.TrimSpace(keyLines[1][1:])) {
				t.Error("the error contains the damaged line of the key")
			}
		})
	}
}

func TestParseAcceptsTextAroundBlocks(t *testing.T) {
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	pair := a.Issue(tlstest.Options{})
	aPEM, bPEM := string(a.PEM()), string(b.PEM())
	const text = "subject=O = Example, CN = a\nissuer=O = Example, CN = a\n"

	for name, bundle := range map[string]string{
		"as written":            aPEM + bPEM,
		"no newline at the end": aPEM + strings.TrimSpace(bPEM),
		"blank lines":           "\n\n" + aPEM + "\n \n" + bPEM + "\n\n",
		"openssl -subj":         text + aPEM + "\n" + text + bPEM + text,
		"openssl -text":         "Certificate:\n    Data:\n        Version: 3 (0x2)\n" + aPEM + bPEM,
		"comments":              "# the old CA\n" + aPEM + "# the new CA -----\n----------\n" + bPEM + "# end",
		"a commented block":     "# " + strings.ReplaceAll(strings.TrimSpace(aPEM), "\n", "\n# ") + "\n" + aPEM + bPEM,
		"CRLF":                  strings.ReplaceAll("# the CAs\n"+aPEM+"\n"+bPEM, "\n", "\r\n"),
		"spaces after the END":  strings.TrimSpace(aPEM) + "  \n" + bPEM,
	} {
		t.Run(name, func(t *testing.T) {
			m, err := Parse(pair.CertPEM, pair.KeyPEM, []byte(bundle))
			if err != nil {
				t.Fatal(err)
			}
			if len(m.CAs) != 2 {
				t.Errorf("%d CAs, want 2", len(m.CAs))
			}
		})
	}
	t.Run("in tls.crt and tls.key", func(t *testing.T) {
		if _, err := Parse([]byte(text+string(pair.CertPEM)), []byte("Bag Attributes\n    localKeyID: 01\n"+string(pair.KeyPEM)+text), a.PEM()); err != nil {
			t.Error(err)
		}
	})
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
