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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

var now = time.Now()

func TestCheck(t *testing.T) {
	const pod0, pod1 = "demo-0.demo-headless.ns.svc", "demo-1.demo-headless.ns.svc"
	names := []string{pod0, pod1}
	wildcard := []string{"*.demo-headless.ns.svc"}
	serverOnly := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}

	ca, unknown := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "unknown")
	intermediate := ca.Intermediate("intermediate")
	expiredCA := ca.Renew(now.AddDate(-2, 0, 0), now.AddDate(-1, 0, 0))
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	good := ca.Issue(tlstest.Options{DNSNames: wildcard})
	otherKey := good
	otherKey.KeyPEM = ca.Issue(tlstest.Options{}).KeyPEM
	viaIntermediate := intermediate.Issue(tlstest.Options{DNSNames: wildcard})
	withoutIntermediate := viaIntermediate
	withoutIntermediate.CertPEM = firstCertificate(t, viaIntermediate.CertPEM)

	for name, tc := range map[string]struct {
		pair          tlstest.Pair
		ca            *tlstest.CA
		noReplication bool
		want          string // a fragment of the message, empty when accepted
	}{
		"wildcard":                {pair: good, ca: ca},
		"names listed one by one": {pair: ca.Issue(tlstest.Options{DNSNames: names}), ca: ca},
		"with its intermediate":   {pair: viaIntermediate, ca: ca},
		"key of another one":      {pair: otherKey, ca: ca, want: "does not match"},
		"Ed25519":                 {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, Key: ed}), ca: ca, want: "RSA or ECDSA"},
		"expired": {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, NotBefore: now.Add(-2 * time.Hour), NotAfter: now.Add(-time.Hour)}),
			ca: ca, want: "expired"},
		"not valid yet":           {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, NotBefore: now.Add(time.Hour)}), ca: ca, want: "not valid before"},
		"unknown CA":              {pair: good, ca: unknown, want: "does not chain to ca.crt"},
		"missing intermediate":    {pair: withoutIntermediate, ca: ca, want: "does not chain to ca.crt"},
		"expired CA":              {pair: good, ca: expiredCA, want: "CA certificate"},
		"no client auth":          {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, Usages: serverOnly}), ca: ca, want: "client auth"},
		"no client auth needed":   {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, Usages: serverOnly}), ca: ca, noReplication: true},
		"no server auth":          {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, Usages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}), ca: ca, noReplication: true, want: "server auth"},
		"usages not restricted":   {pair: ca.Issue(tlstest.Options{DNSNames: wildcard, Usages: []x509.ExtKeyUsage{}}), ca: ca},
		"one name missing":        {pair: ca.Issue(tlstest.Options{DNSNames: []string{pod0}}), ca: ca, want: pod1},
		"wildcard of another set": {pair: ca.Issue(tlstest.Options{DNSNames: []string{"*.ns.svc"}}), ca: ca, want: pod0},
	} {
		t.Run(name, func(t *testing.T) {
			err := material(t, tc.pair, tc.ca).Check(Requirements{Now: now, Replication: !tc.noReplication, Names: names})
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("refused: %v", err)
			case tc.want != "" && err == nil:
				t.Error("accepted")
			case tc.want != "" && !strings.Contains(err.Error(), tc.want):
				t.Errorf("%q does not contain %q", err, tc.want)
			}
			if err != nil {
				assertNoKey(t, err.Error(), tc.pair.KeyPEM)
			}
		})
	}
}

// firstCertificate is the PEM file with its first certificate only.
func firstCertificate(t *testing.T, certPEM []byte) []byte {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("no PEM certificate")
	}
	return pem.EncodeToMemory(block)
}

// A certificate that is not valid yet is used later without an edit.
func TestCheckFollowsTheClock(t *testing.T) {
	ca := tlstest.NewCA(t, "a")
	m := material(t, ca.Issue(tlstest.Options{NotBefore: now.Add(time.Hour)}), ca)
	if err := m.Check(Requirements{Now: now}); err == nil {
		t.Error("accepted before it is valid")
	}
	if err := m.Check(Requirements{Now: now.Add(2 * time.Hour)}); err != nil {
		t.Errorf("refused once it is valid: %v", err)
	}
}

func TestCovers(t *testing.T) {
	ca := tlstest.NewCA(t, "a")
	m := material(t, ca.Issue(tlstest.Options{DNSNames: []string{"localhost", "*.demo-headless.ns.svc"}}), ca)
	for name, want := range map[string]bool{
		"localhost":                     true,
		"demo-7.demo-headless.ns.svc":   true,
		"demo-headless.ns.svc":          false,
		"a.demo-7.demo-headless.ns.svc": false,
		"arcadedb":                      false, // the common name does not count
	} {
		if got := m.Covers(name); got != want {
			t.Errorf("Covers(%q) = %v, want %v", name, got, want)
		}
	}
}
