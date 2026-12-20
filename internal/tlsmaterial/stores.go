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
	"crypto/x509"
	"encoding/pem"
	"fmt"

	"software.sslmate.com/src/go-pkcs12"
)

// Keys of the operator's copy.
const (
	certKey       = "tls.crt"
	privateKeyKey = "tls.key"
	caKey         = "ca.crt"
	keyStoreKey   = "keystore.p12"
	trustStoreKey = "truststore.p12"
	passwordKey   = "password"
)

// Secret is the data of the operator's copy: the PEM files, for Raft and the operator, and the
// PKCS12 stores with their password, for HTTPS.
func (m *Material) Secret(password string) (map[string][]byte, error) {
	key, err := x509.MarshalPKCS8PrivateKey(m.Key)
	if err != nil {
		return nil, fmt.Errorf("cannot encode the key: %w", err)
	}
	keyStore, err := pkcs12.Modern.Encode(m.Key, m.Chain[0], m.Chain[1:], password)
	if err != nil {
		return nil, fmt.Errorf("cannot write the key store: %w", err)
	}
	// Java knows a CA by its alias. By default that is the subject, which a renewed CA shares with the old one.
	entries := make([]pkcs12.TrustStoreEntry, 0, len(m.CAs))
	for i, ca := range m.CAs {
		entries = append(entries, pkcs12.TrustStoreEntry{Cert: ca, FriendlyName: fmt.Sprintf("ca-%d", i)})
	}
	trustStore, err := pkcs12.Modern.EncodeTrustStoreEntries(entries, password)
	if err != nil {
		return nil, fmt.Errorf("cannot write the trust store: %w", err)
	}
	return map[string][]byte{
		certKey:       encodeCertificates(m.Chain),
		privateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
		caKey:         encodeCertificates(m.CAs),
		keyStoreKey:   keyStore,
		trustStoreKey: trustStore,
		passwordKey:   []byte(password),
	}, nil
}

// FromSecret reads a copy back, from its PEM files.
func FromSecret(data map[string][]byte) (*Material, error) {
	return Parse(data[certKey], data[privateKeyKey], data[caKey])
}

func encodeCertificates(certs []*x509.Certificate) []byte {
	var out bytes.Buffer
	for _, cert := range certs {
		out.Write(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
	}
	return out.Bytes()
}
