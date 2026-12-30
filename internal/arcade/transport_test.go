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

package arcade

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

const localhost = "localhost"

// startTLS serves HTTPS, and HTTP/2 to who asks for it, as the server does. It returns a base URL with the name localhost.
func startTLS(t *testing.T, pair tlstest.Pair, maxVersion uint16, h http.HandlerFunc) string {
	t.Helper()
	cert, err := tls.X509KeyPair(pair.CertPEM, pair.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS10, MaxVersion: maxVersion}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return strings.Replace(srv.URL, "127.0.0.1", localhost, 1)
}

func bundleClient(t *testing.T, caPEM []byte) *http.Client {
	t.Helper()
	hc, err := HTTPClient(caPEM)
	if err != nil {
		t.Fatal(err)
	}
	return hc
}

func get(hc *http.Client, url string) (string, error) {
	resp, err := hc.Get(url)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.Proto, nil
}

func TestBundleClientVerifiesTheServer(t *testing.T) {
	ca, other := tlstest.NewCA(t, "ca"), tlstest.NewCA(t, "ca")
	local := []string{localhost}
	valid := ca.Issue(tlstest.Options{DNSNames: local})
	for _, c := range []struct {
		name       string
		pair       tlstest.Pair
		maxVersion uint16
		want       string // part of the error, empty for none
	}{
		{name: "of the CA", pair: valid},
		{name: "of an intermediate of the CA", pair: ca.Intermediate("int").Issue(tlstest.Options{DNSNames: local})},
		{name: "TLS 1.2", pair: valid, maxVersion: tls.VersionTLS12},
		{name: "TLS 1.1", pair: valid, maxVersion: tls.VersionTLS11, want: "protocol version"},
		{name: "another CA with the same name", pair: other.Issue(tlstest.Options{DNSNames: local}), want: "unknown authority"},
		{name: "another name", pair: ca.Issue(tlstest.Options{DNSNames: []string{"db-0.example"}}), want: "not localhost"},
		{name: "expired", pair: ca.Issue(tlstest.Options{DNSNames: local, NotAfter: time.Now().Add(-time.Minute)}), want: "expired"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var asked atomic.Int32
			url := startTLS(t, c.pair, c.maxVersion, func(http.ResponseWriter, *http.Request) { asked.Add(1) })
			proto, err := get(bundleClient(t, ca.PEM()), url)
			if c.want != "" {
				if err == nil || !strings.Contains(err.Error(), c.want) || asked.Load() != 0 {
					t.Fatalf("want an error with %q, got %v after %d requests", c.want, err, asked.Load())
				}
				return
			}
			if err != nil || proto != "HTTP/1.1" {
				t.Fatalf("got %s, %v; want HTTP/1.1 as without TLS", proto, err)
			}
		})
	}
}

// During the change to a new CA the bundle has both.
func TestBundleClientTrustsEveryCAOfTheBundle(t *testing.T) {
	old, renewed := tlstest.NewCA(t, "old"), tlstest.NewCA(t, "new")
	hc := bundleClient(t, tlstest.Bundle(old, renewed))
	for _, ca := range []*tlstest.CA{old, renewed} {
		url := startTLS(t, ca.Issue(tlstest.Options{DNSNames: []string{localhost}}), 0, func(http.ResponseWriter, *http.Request) {})
		if _, err := get(hc, url); err != nil {
			t.Error(err)
		}
	}
}

func TestPlainClientHasNoSettingsOfItsOwn(t *testing.T) {
	hc := bundleClient(t, nil)
	if hc.CheckRedirect != nil || hc.Jar != nil || hc.Timeout != DefaultHTTPTimeout {
		t.Fatalf("%+v", hc)
	}
}

// A connection that is there goes on working after a NetworkPolicy has closed the way to the member for new ones, and a look
// every 15 seconds would never let it get idle.
func TestConnectionsAreSharedWithinALookButNotKeptForTheNext(t *testing.T) {
	for name, bundle := range map[string][]byte{"plain": nil, "bundle": tlstest.NewCA(t, "a").PEM()} {
		t.Run(name, func(t *testing.T) {
			var conns atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					conns.Add(1)
				}
			}
			srv.Start()
			defer srv.Close()
			// Every reconcile has a client of its own.
			for range 3 {
				if _, err := get(bundleClient(t, bundle), srv.URL); err != nil {
					t.Fatal(err)
				}
			}
			if n := conns.Load(); n != 1 {
				t.Errorf("%d connections for three calls right after each other, want 1", n)
			}
			transport, ok := bundleClient(t, bundle).Transport.(*http.Transport)
			if !ok || transport.IdleConnTimeout <= 0 || transport.IdleConnTimeout >= 15*time.Second {
				t.Errorf("an idle connection must be closed before the next look, after 15 seconds: %+v", transport)
			}
		})
	}
}

func TestBundleWithoutCertificateIsRefused(t *testing.T) {
	for _, pem := range []string{"", "no PEM"} {
		if hc, err := HTTPClient([]byte(pem)); err == nil || hc != nil {
			t.Errorf("%q: got %v, %v", pem, hc, err)
		}
	}
}

func TestBundleClientRefusesARedirectToPlainHTTP(t *testing.T) {
	ca := tlstest.NewCA(t, "ca")
	pair := ca.Issue(tlstest.Options{DNSNames: []string{localhost}})
	var asked atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked.Add(1) }))
	defer plain.Close()
	secure := startTLS(t, pair, 0, func(http.ResponseWriter, *http.Request) {})
	redirect := func(to string) string {
		return startTLS(t, pair, 0, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, to, http.StatusTemporaryRedirect) })
	}
	hc := bundleClient(t, ca.PEM())
	if _, err := get(hc, redirect(plain.URL)); err == nil || !strings.Contains(err.Error(), "plain HTTP") || asked.Load() != 0 {
		t.Fatalf("got %v after %d plain requests", err, asked.Load())
	}
	if _, err := get(hc, redirect(secure)); err != nil {
		t.Fatalf("a redirect to HTTPS: %v", err)
	}
	loop := ""
	loop = startTLS(t, pair, 0, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, loop, http.StatusTemporaryRedirect) })
	if _, err := get(hc, loop); err == nil || !strings.Contains(err.Error(), "10 redirects") {
		t.Fatalf("an endless redirect: %v", err)
	}
}

func TestTransportsAreCachedByBundle(t *testing.T) {
	a, b := tlstest.NewCA(t, "a").PEM(), tlstest.NewCA(t, "b").PEM()
	first := bundleClient(t, a).Transport
	if first == nil || bundleClient(t, a).Transport != first {
		t.Fatal("the same bundle must give the same transport, or every reconcile leaks connections")
	}
	if bundleClient(t, b).Transport == first {
		t.Fatal("another bundle must not give the same transport")
	}
}

func TestUnusedTransportsAreForgotten(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	cache := transportCache{now: func() time.Time { return now }}
	transportOf := func(ca []byte) *http.Transport {
		t.Helper()
		tr, err := cache.get(ca)
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}
	used := tlstest.NewCA(t, "used").PEM()
	first := transportOf(used)
	for i := range 20 {
		now = now.Add(transportUnused / 2)
		transportOf(tlstest.NewCA(t, "renewed").PEM())
		if transportOf(used) != first {
			t.Fatalf("round %d: a transport in use was dropped", i)
		}
	}
	if n := len(cache.byBundle); n > 4 {
		t.Fatalf("%d transports are kept", n)
	}
}

// Both the generated client and the requests on the archive route.
func TestDriversClientUsesTheBundle(t *testing.T) {
	ca := tlstest.NewCA(t, "ca")
	url := startTLS(t, ca.Issue(tlstest.Options{DNSNames: []string{localhost}}), 0, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/backups/") {
			_, _ = w.Write([]byte("zip"))
			return
		}
		_, _ = w.Write([]byte(`{"localPeerId":"p0","raftState":"RUNNING"}`))
	})
	ctx := context.Background()
	calls := func(caPEM []byte) map[string]error {
		c := NewDriversClient("root", "pw", bundleClient(t, caPEM))
		_, status := c.Status(ctx, url)
		body, _, open := c.OpenArchive(ctx, url, "db", "a.zip")
		if open == nil {
			_ = body.Close()
		}
		return map[string]error{"Status": status, "OpenArchive": open, "DeleteArchive": c.DeleteArchive(ctx, url, "db", "a.zip"),
			"Restore": c.Restore(ctx, url, "db", "https://s3/a.zip", nil)}
	}
	for what, err := range calls(ca.PEM()) {
		if what != "Restore" && err != nil { // the answer is none of a restore
			t.Errorf("%s: %v", what, err)
		}
	}
	for what, err := range calls(tlstest.NewCA(t, "other").PEM()) {
		if err == nil || !strings.Contains(err.Error(), "unknown authority") {
			t.Errorf("%s with another CA: %v", what, err)
		}
		// Nothing was sent, so nothing can be running.
		if errors.Is(err, ErrConnectionLost) {
			t.Errorf("%s with another CA: %v must not read as a connection lost on the way", what, err)
		}
	}
}
