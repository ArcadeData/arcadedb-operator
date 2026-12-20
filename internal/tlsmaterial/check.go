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
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
	"time"
)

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

func (m *Material) checkChain(r Requirements) error {
	if !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageAny) {
		if m.trustedByIgnoringTime(m.CAs) {
			return errors.New("an intermediate certificate in tls.crt or a CA certificate in ca.crt has expired or is not valid yet")
		}
		return errors.New("the certificate in tls.crt does not chain to ca.crt: " +
			"add the intermediate certificates to tls.crt, or its CA to ca.crt")
	}
	if !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageServerAuth) {
		return errors.New("the certificate in tls.crt must allow the usage server auth")
	}
	if r.Replication && !m.trustedBy(m.CAs, r.Now, x509.ExtKeyUsageClientAuth) {
		return errors.New("the certificate in tls.crt must allow the usage client auth, which replication needs")
	}
	return nil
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
