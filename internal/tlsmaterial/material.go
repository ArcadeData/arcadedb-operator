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

// Package tlsmaterial parses and checks the certificates of a cluster, writes the stores
// the server reads, and finds the next step of a renewal. It does no I/O.
package tlsmaterial

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Material is what a member needs for TLS.
type Material struct {
	Chain []*x509.Certificate // leaf first
	Key   crypto.Signer
	CAs   []*x509.Certificate
}

// Parse reads the PEM files of a TLS Secret. The key is PKCS#1, SEC 1 or PKCS#8.
func Parse(certPEM, keyPEM, caPEM []byte) (*Material, error) {
	if len(bytes.TrimSpace(caPEM)) == 0 {
		return nil, errors.New("ca.crt is required: members verify each other with it. " +
			"An ACME issuer does not provide one, use a CA issuer")
	}
	chain, err := parseCertificates("tls.crt", certPEM)
	if err != nil {
		return nil, err
	}
	cas, err := parseCertificates("ca.crt", caPEM)
	if err != nil {
		return nil, err
	}
	key, err := parseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	return &Material{Chain: chain, Key: key, CAs: union(nil, cas)}, nil
}

const beginMark = "-----BEGIN "

var (
	// beginLine also finds the BEGIN lines that pem.Decode does not see: indented, after a byte order mark, or right behind
	// the END line of a file that was joined without a newline. Elsewhere in a line, such as in a comment, it is text.
	beginLine = regexp.MustCompile(`(?m)(?:^[ \t\x{FEFF}]*|-----END [^\r\n]*-----[ \t]*)` + beginMark)
	endLine   = regexp.MustCompile(`(?m)^[ \t\x{FEFF}]*-----END `)
)

// blocks reads the PEM blocks of a file one by one. pem.Decode skips those it cannot decode as if they were text; here they
// are errors, without anything of their content: it can be a key.
type blocks struct {
	file string
	data []byte
	// at is where the rest of the data starts, and n the number of blocks before it.
	at, n int
}

// next returns the next block, nil after the last one. Text between the blocks is skipped.
func (b *blocks) next() (*pem.Block, error) {
	text, begin := b.data[b.at:], nextBegin(b.data[b.at:])
	if begin >= 0 {
		text = text[:begin]
	}
	if endLine.Match(text) {
		return nil, fmt.Errorf("PEM block %d in %s cannot be decoded: it has no good BEGIN line", b.n+1, b.file)
	}
	if begin < 0 {
		return nil, nil
	}
	b.n++
	begin += b.at
	if begin > 0 && b.data[begin-1] != '\n' {
		return nil, fmt.Errorf("PEM block %d in %s cannot be decoded: its BEGIN line must start on a new line, with nothing before it", b.n, b.file)
	}
	// Only up to the next BEGIN line, or a broken block would be skipped for the one after it.
	end := len(b.data)
	if next := nextBegin(b.data[begin+len(beginMark):]); next >= 0 {
		end = begin + len(beginMark) + next
	}
	block, rest := pem.Decode(b.data[begin:end])
	if block == nil {
		return nil, fmt.Errorf("PEM block %d in %s cannot be decoded: it is damaged or not complete, or has text after its END line", b.n, b.file)
	}
	b.at = end - len(rest)
	return block, nil
}

// nextBegin is where the next BEGIN line starts, -1 without one.
func nextBegin(data []byte) int {
	found := beginLine.FindIndex(data)
	if found == nil {
		return -1
	}
	return found[1] - len(beginMark)
}

func parseCertificates(file string, data []byte) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	in := blocks{file: file, data: data}
	for {
		block, err := in.next()
		if err != nil {
			return nil, err
		}
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("certificate %d in %s cannot be read: %w", len(certs)+1, file, err)
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("%s has no PEM certificate", file)
	}
	return certs, nil
}

// parseKey keeps the errors of the parsers to itself: no part of a key may reach a condition.
func parseKey(data []byte) (crypto.Signer, error) {
	in := blocks{file: "tls.key", data: data}
	for {
		block, err := in.next()
		if err != nil {
			return nil, err
		}
		if block == nil {
			return nil, errors.New("tls.key has no PEM private key")
		}
		if !strings.HasSuffix(block.Type, "PRIVATE KEY") {
			continue
		}
		if block.Type == "ENCRYPTED PRIVATE KEY" || block.Headers["DEK-Info"] != "" {
			return nil, errors.New("tls.key is protected by a password: store it without one")
		}
		if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
			if signer, ok := key.(crypto.Signer); ok {
				return signer, nil
			}
		}
		if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
			return key, nil
		}
		if key, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
			return key, nil
		}
		return nil, errors.New("tls.key is not a valid PKCS#1, SEC 1 or PKCS#8 private key")
	}
}

// Hash names the material: 10 hex digits that depend on the chain and the CAs, in any order
// of the CAs, and not on the key.
func (m *Material) Hash() string {
	cas := make([][]byte, 0, len(m.CAs))
	for _, ca := range m.CAs {
		cas = append(cas, ca.Raw)
	}
	slices.SortFunc(cas, bytes.Compare)

	h := sha256.New()
	for _, cert := range m.Chain {
		h.Write(cert.Raw)
	}
	// DER has its own length, so only the end of the chain needs a mark.
	h.Write([]byte{0})
	for _, ca := range cas {
		h.Write(ca)
	}
	return hex.EncodeToString(h.Sum(nil))[:10]
}

// union is every CA of both lists once.
func union(a, b []*x509.Certificate) []*x509.Certificate {
	all := make([]*x509.Certificate, 0, len(a)+len(b))
	for _, ca := range slices.Concat(a, b) {
		if !slices.ContainsFunc(all, ca.Equal) {
			all = append(all, ca)
		}
	}
	return all
}
