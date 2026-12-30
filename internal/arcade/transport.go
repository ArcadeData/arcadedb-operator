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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync"
	"time"
)

// transportUnused is how long a transport is kept after its last use. Every cluster is reconciled much more often, so
// only the bundles of renewed CAs and of deleted clusters get that old.
const transportUnused = time.Hour

// idleConn is how long a connection is kept without a call. Less than the 15 seconds between two looks at a cluster, so that
// every look finds out whether the members can still be reached: a connection that is there can go on working when a new one
// is not possible any more, as after a NetworkPolicy.
const idleConn = 10 * time.Second

var (
	transports     = transportCache{now: time.Now}
	plainTransport = baseTransport()
)

// baseTransport is the default transport, but for idleConn.
func baseTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.IdleConnTimeout = idleConn
	return transport
}

// HTTPClient returns the client for members whose certificates verify against the CA bundle, in PEM. It also asks
// members on plain HTTP, because a cluster can have both during a change; the URL decides. With a nil bundle it is the
// client of a cluster without TLS. Clients of the same bundle share their connections.
func HTTPClient(caPEM []byte) (*http.Client, error) {
	if caPEM == nil {
		return &http.Client{Timeout: DefaultHTTPTimeout, Transport: plainTransport}, nil
	}
	transport, err := transports.get(caPEM)
	if err != nil {
		return nil, err
	}
	return &http.Client{Timeout: DefaultHTTPTimeout, Transport: transport, CheckRedirect: stayOnHTTPS}, nil
}

// stayOnHTTPS refuses a redirect that would send the password in clear. The limit is the one of the standard library,
// which a function of our own replaces.
func stayOnHTTPS(req *http.Request, via []*http.Request) error {
	if req.URL.Scheme != "https" && via[len(via)-1].URL.Scheme == "https" {
		return errors.New("refused a redirect from HTTPS to plain HTTP")
	}
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// transportCache holds a transport for every bundle in use: a new one per reconcile would leak its connections.
type transportCache struct {
	sync.Mutex
	now      func() time.Time
	byBundle map[[sha256.Size]byte]*cachedTransport
}

type cachedTransport struct {
	*http.Transport
	lastUsed time.Time
}

func (c *transportCache) get(caPEM []byte) (*http.Transport, error) {
	c.Lock()
	defer c.Unlock()
	key, now := sha256.Sum256(caPEM), c.now()
	if cached := c.byBundle[key]; cached != nil {
		cached.lastUsed = now
		return cached.Transport, nil
	}
	transport, err := newTransport(caPEM)
	if err != nil {
		return nil, err
	}
	for k, old := range c.byBundle {
		if now.Sub(old.lastUsed) >= transportUnused {
			old.CloseIdleConnections()
			delete(c.byBundle, k)
		}
	}
	if c.byBundle == nil {
		c.byBundle = map[[sha256.Size]byte]*cachedTransport{}
	}
	c.byBundle[key] = &cachedTransport{Transport: transport, lastUsed: now}
	return transport, nil
}

// newTransport is the base transport, with the bundle in place of the CAs of the system.
func newTransport(caPEM []byte) (*http.Transport, error) {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("the CA bundle has no PEM certificate")
	}
	transport := baseTransport()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	// The server offers HTTP/2 with TLS. The long calls were built on HTTP/1.1, so they stay on it.
	transport.Protocols = new(http.Protocols)
	transport.Protocols.SetHTTP1(true)
	return transport, nil
}
