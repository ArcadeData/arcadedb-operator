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
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

var keyUsageOID = asn1.ObjectIdentifier{2, 5, 29, 15}

// Requirements of a cluster on its certificate.
type Requirements struct {
	Now time.Time
	// Replication: the members also connect to each other with it.
	Replication bool
	// Names the certificate must cover.
	Names []string
}

// Check returns nil when the members can use the material. The error is for the user.
func (m *Material) Check(r Requirements) error {
	if err := m.checkKey(); err != nil {
		return err
	}
	if err := m.checkKeyUse(r.Replication); err != nil {
		return err
	}
	leaf := m.Chain[0]
	if r.Now.Before(leaf.NotBefore) {
		return fmt.Errorf("the certificate in tls.crt is not valid before %s", leaf.NotBefore.UTC().Format(time.RFC3339))
	}
	if r.Now.After(leaf.NotAfter) {
		return fmt.Errorf("the certificate in tls.crt expired on %s: renew it", leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	if err := m.checkChain(r); err != nil {
		return err
	}
	var missing []string
	for _, name := range r.Names {
		if !m.Covers(name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("the certificate in tls.crt does not cover these DNS names: %s", strings.Join(missing, ", "))
	}
	return nil
}

func (m *Material) checkKey() error {
	switch m.Key.(type) {
	case *rsa.PrivateKey, *ecdsa.PrivateKey:
	default:
		return errors.New("tls.key must be an RSA or ECDSA key")
	}
	pub, ok := m.Key.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !pub.Equal(m.Chain[0].PublicKey) {
		return errors.New("tls.key does not match the first certificate in tls.crt")
	}
	return nil
}

// checkKeyUse refuses the keys that Java takes and then cannot do TLS with.
func (m *Material) checkKeyUse(replication bool) error {
	if key, ok := m.Key.(*ecdsa.PrivateKey); ok {
		switch key.Curve {
		case elliptic.P256(), elliptic.P384():
		case elliptic.P521():
			if replication {
				return errors.New("replication cannot use an ECDSA P-521 key: use P-256 or P-384, or RSA")
			}
		default:
			return fmt.Errorf("the server cannot use an ECDSA %s key: use P-256 or P-384, or RSA", key.Curve.Params().Name)
		}
	}
	// Without the extension every usage is allowed. KeyUsage alone does not tell that from an empty extension.
	leaf := m.Chain[0]
	restricted := slices.ContainsFunc(leaf.Extensions, func(e pkix.Extension) bool { return e.Id.Equal(keyUsageOID) })
	if restricted && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		return errors.New("the certificate in tls.crt must allow the key usage digital signature")
	}
	return nil
}

func (m *Material) checkChain(r Requirements) error {
	if !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageAny) {
		if m.trustedByIgnoringTime(m.CAs) {
			return errors.New("an intermediate certificate in tls.crt or a CA certificate in ca.crt has expired or is not valid yet")
		}
		return errors.New("the certificate in tls.crt does not chain to ca.crt: " +
			"add the intermediate certificates to tls.crt, or its CA to ca.crt")
	}
	if !inOrder(m.Chain) {
		return errors.New("tls.crt must hold the server certificate first, then the intermediates, " +
			"each followed by its issuer, and nothing else")
	}
	if !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageServerAuth) {
		return errors.New("the certificate in tls.crt must allow the usage server auth")
	}
	if r.Replication && !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageClientAuth) {
		return errors.New("the certificate in tls.crt must allow the usage client auth, which replication needs")
	}
	return nil
}

// inOrder tells whether each certificate is issued by the next one, with none repeated. Verify takes them
// in any order and ignores extra ones, but the Java key store of the Raft TLS refuses such a chain.
func inOrder(chain []*x509.Certificate) bool {
	for i, issuer := range chain[1:] {
		cert := chain[i]
		if slices.ContainsFunc(chain[:i+1], issuer.Equal) ||
			!bytes.Equal(cert.RawIssuer, issuer.RawSubject) || cert.CheckSignatureFrom(issuer) != nil {
			return false
		}
	}
	return true
}

// Covers tells whether the certificate is valid for a DNS name, listed or by a wildcard.
func (m *Material) Covers(name string) bool {
	return m.Chain[0].VerifyHostname(name) == nil
}

// trustedBy tells whether someone who trusts only these CAs accepts the certificate for the usage.
func (m *Material) trustedBy(cas []*x509.Certificate, now time.Time, usage x509.ExtKeyUsage) bool {
	return verifies(m.Chain, cas, now, usage)
}

// trustedByIgnoringTime is the same with no certificate expired or not valid yet, and for any usage.
func (m *Material) trustedByIgnoringTime(cas []*x509.Certificate) bool {
	at := time.Unix(0, 0) // any time does
	return verifies(validAt(at, m.Chain), validAt(at, cas), at, x509.ExtKeyUsageAny)
}

func verifies(chain, cas []*x509.Certificate, now time.Time, usage x509.ExtKeyUsage) bool {
	roots, intermediates := x509.NewCertPool(), x509.NewCertPool()
	for _, ca := range cas {
		roots.AddCert(ca)
	}
	for _, cert := range chain[1:] {
		intermediates.AddCert(cert)
	}
	_, err := chain[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		CurrentTime:   now,
		KeyUsages:     []x509.ExtKeyUsage{usage},
	})
	return err == nil
}

// validAt copies the certificates with a validity of that moment. Verify takes one time for the
// whole chain, and there may be none at which an old certificate and a renewed CA are both valid.
func validAt(at time.Time, certs []*x509.Certificate) []*x509.Certificate {
	copies := make([]*x509.Certificate, 0, len(certs))
	for _, cert := range certs {
		c := *cert
		c.NotBefore, c.NotAfter = at, at
		copies = append(copies, &c)
	}
	return copies
}
