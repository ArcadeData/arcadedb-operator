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

// Package tlstest makes CAs and certificates in memory, for tests only.
package tlstest

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"testing"
	"time"
)

// CA signs certificates. An intermediate one puts itself in the chain of what it issues.
type CA struct {
	t             testing.TB
	cert          *x509.Certificate
	key           crypto.Signer
	parent        *CA // nil for a root
	intermediates []byte
}

// Options of a certificate. The zero value is a certificate that members can use, without names.
type Options struct {
	DNSNames []string
	// One hour ago and in 90 days by default.
	NotBefore, NotAfter time.Time
	// Server auth and client auth by default.
	Usages []x509.ExtKeyUsage
	// Digital signature by default. Zero leaves the extension out.
	KeyUsage *x509.KeyUsage
	// Replace the ones that the other options make.
	Extensions []pkix.Extension
	// A new ECDSA P-256 key by default.
	Key crypto.Signer
}

// Pair is a certificate with its key, as in a TLS Secret.
type Pair struct {
	CertPEM []byte // leaf first, then the intermediates
	KeyPEM  []byte // PKCS#8
}

// NewCA makes a root CA that is valid for ten years.
func NewCA(t testing.TB, name string) *CA {
	t.Helper()
	now := time.Now()
	return newRoot(t, name, newKey(t), now.Add(-time.Hour), now.AddDate(10, 0, 0))
}

// Renew makes a CA with the same name, key and issuer, and another validity.
func (c *CA) Renew(notBefore, notAfter time.Time) *CA {
	c.t.Helper()
	if c.parent != nil {
		return c.parent.newIntermediate(c.cert.Subject.CommonName, c.key, notBefore, notAfter)
	}
	return newRoot(c.t, c.cert.Subject.CommonName, c.key, notBefore, notAfter)
}

// Intermediate makes a CA signed by this one.
func (c *CA) Intermediate(name string) *CA {
	c.t.Helper()
	return c.newIntermediate(name, newKey(c.t), c.cert.NotBefore, c.cert.NotAfter)
}

func (c *CA) newIntermediate(name string, key crypto.Signer, notBefore, notAfter time.Time) *CA {
	c.t.Helper()
	cert := sign(c.t, caTemplate(name, notBefore, notAfter), c.cert, key.Public(), c.key)
	return &CA{t: c.t, cert: cert, key: key, parent: c, intermediates: append(certPEM(cert), c.intermediates...)}
}

// PEM is the certificate of the CA.
func (c *CA) PEM() []byte {
	return certPEM(c.cert)
}

// Issue makes a certificate signed by this CA.
func (c *CA) Issue(o Options) Pair {
	c.t.Helper()
	if o.NotBefore.IsZero() {
		o.NotBefore = time.Now().Add(-time.Hour)
	}
	if o.NotAfter.IsZero() {
		o.NotAfter = time.Now().AddDate(0, 0, 90)
	}
	if o.Usages == nil {
		o.Usages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	}
	keyUsage := x509.KeyUsageDigitalSignature
	if o.KeyUsage != nil {
		keyUsage = *o.KeyUsage
	}
	if o.Key == nil {
		o.Key = newKey(c.t)
	}
	cert := sign(c.t, &x509.Certificate{
		Subject:         pkix.Name{CommonName: "arcadedb"},
		DNSNames:        o.DNSNames,
		NotBefore:       o.NotBefore,
		NotAfter:        o.NotAfter,
		KeyUsage:        keyUsage,
		ExtKeyUsage:     o.Usages,
		ExtraExtensions: o.Extensions,
	}, c.cert, o.Key.Public(), c.key)
	der, err := x509.MarshalPKCS8PrivateKey(o.Key)
	if err != nil {
		c.t.Fatal(err)
	}
	return Pair{
		CertPEM: append(certPEM(cert), c.intermediates...),
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}),
	}
}

// Bundle is the ca.crt with these CAs.
func Bundle(cas ...*CA) []byte {
	pems := make([][]byte, 0, len(cas))
	for _, ca := range cas {
		pems = append(pems, ca.PEM())
	}
	return bytes.Join(pems, nil)
}

func newRoot(t testing.TB, name string, key crypto.Signer, notBefore, notAfter time.Time) *CA {
	t.Helper()
	template := caTemplate(name, notBefore, notAfter)
	return &CA{t: t, cert: sign(t, template, template, key.Public(), key), key: key}
}

func caTemplate(name string, notBefore, notAfter time.Time) *x509.Certificate {
	return &x509.Certificate{
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
}

// sign leaves the serial number to x509, which picks a random one.
func sign(t testing.TB, template, parent *x509.Certificate, pub crypto.PublicKey, signer crypto.Signer) *x509.Certificate {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, template, parent, pub, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func newKey(t testing.TB) crypto.Signer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func certPEM(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}
