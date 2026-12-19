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
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func fixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/cluster-status-26.12.1.json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, ArcadeClient) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, NewDriversClient("root", "secret", srv.Client())
}

func TestStatusMapsFields(t *testing.T) {
	var gotAuth, gotReqID, gotPath string
	srv, c := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotReqID, gotPath = r.Header.Get("Authorization"), r.Header.Get("X-Request-Id"), r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture(t))
	})
	m, err := c.Status(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/api/v1/cluster" {
		t.Errorf("path = %q", gotPath)
	}
	if !strings.HasPrefix(gotAuth, "Basic ") {
		t.Errorf("auth = %q", gotAuth)
	}
	if gotReqID == "" {
		t.Error("missing X-Request-Id")
	}
	if m.PeerID != "arcadedb-0.arcadedb-headless.db.svc_2424" || !m.IsLeader || m.RaftState != "LEADER" {
		t.Errorf("unexpected member %+v", m)
	}
	if m.AppliedIndex != 1520 || m.CommitIndex != 1520 || m.LeaderCommitIndex != 1520 || m.Lag != 0 {
		t.Errorf("indexes %+v", m)
	}
	if m.LeaderID != m.PeerID || len(m.Capabilities) != 3 {
		t.Errorf("leader/caps %+v", m)
	}
	if len(m.Peers) != 3 {
		t.Fatalf("peers = %d", len(m.Peers))
	}
	p := m.Peers[1]
	if p.ID != "arcadedb-1.arcadedb-headless.db.svc_2424" || p.HTTPAddress == "" || len(p.Capabilities) != 3 || p.Lagging {
		t.Errorf("peer %+v", p)
	}
	if !m.Peers[2].Lagging {
		t.Error("peer 2 should be lagging")
	}
}

// The leader also lists the peers its configuration file declares and the cluster does not have.
func TestStatusTellsAPeerThatIsNoMember(t *testing.T) {
	srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"localPeerId":"a","raftState":"RUNNING","peers":[{"id":"a","inConfiguration":true},{"id":"b","inConfiguration":false},{"id":"c"}]}`))
	})
	m, err := c.Status(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if m.Peers[0].Removed || !m.Peers[1].Removed || m.Peers[2].Removed {
		t.Fatalf("peers %+v", m.Peers)
	}
}

func TestUnauthorizedIsErrUnauthorized(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"error":"nope"}`))
		})
		_, err := c.Status(context.Background(), srv.URL)
		if !errors.Is(err, ErrUnauthorized) {
			t.Errorf("code %d: err = %v", code, err)
		}
	}
}

func TestStatusNotFoundAndServerError(t *testing.T) {
	srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"gone"}`))
	})
	if _, err := c.Status(context.Background(), srv.URL); !errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v", err)
	}
	srv2, c2 := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom happened"}`))
	})
	err := c2.RemovePeer(context.Background(), srv2.URL, "x")
	if err == nil || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "boom happened") {
		t.Errorf("err = %v", err)
	}
}

func TestRemovePeerNotFoundIsSuccess(t *testing.T) {
	var method, path string
	srv, c := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"peer not found"}`))
	})
	if err := c.RemovePeer(context.Background(), srv.URL, "peer-2"); err != nil {
		t.Fatalf("404 must be success: %v", err)
	}
	if method != http.MethodDelete || path != "/api/v1/cluster/peer/peer-2" {
		t.Errorf("%s %s", method, path)
	}
}

func TestRemovePeerOK(t *testing.T) {
	srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"result":"ok"}`))
	})
	if err := c.RemovePeer(context.Background(), srv.URL, "peer-2"); err != nil {
		t.Fatal(err)
	}
}

func TestTransferSendsPeerIDAndTimeout(t *testing.T) {
	var body, path, reqID string
	srv, c := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 256)
		n, _ := r.Body.Read(b)
		body, path, reqID = strings.TrimSpace(string(b[:n])), r.URL.Path, r.Header.Get("X-Request-Id")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"result":"ok"}`))
	})
	if err := c.TransferLeadership(context.Background(), srv.URL, "x", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if body != `{"peerId":"x","timeoutMs":30000}` {
		t.Errorf("body = %s", body)
	}
	if path != "/api/v1/cluster/leader" || reqID == "" {
		t.Errorf("path=%s reqID=%q", path, reqID)
	}
}

func TestTimeoutIsError(t *testing.T) {
	srv, c := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := c.Status(ctx, srv.URL)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v", err)
	}
}

func TestFakeRecordsCallsAndErrors(t *testing.T) {
	f := NewFake()
	f.Members["a"] = &Member{PeerID: "p"}
	f.Errors["bad"] = ErrUnauthorized
	var hook []string
	f.OnCall = func(c string) { hook = append(hook, c) }
	ctx := context.Background()
	if m, err := f.Status(ctx, "a"); err != nil || m.PeerID != "p" {
		t.Fatal(m, err)
	}
	if _, err := f.Status(ctx, "bad"); !errors.Is(err, ErrUnauthorized) {
		t.Fatal(err)
	}
	if _, err := f.Status(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	_ = f.TransferLeadership(ctx, "a", "b", time.Second)
	_ = f.RemovePeer(ctx, "a", "c")
	want := []string{"transfer:a->b", "remove:a:c"}
	got := f.CallsSnapshot()
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] || len(hook) != 2 {
		t.Errorf("calls=%v hook=%v", got, hook)
	}
}

func TestErrorsNameTheEndpoint(t *testing.T) {
	srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	for _, err := range []error{
		func() error { _, e := c.Status(context.Background(), srv.URL); return e }(),
		c.TransferLeadership(context.Background(), srv.URL, "x", 0),
		c.RemovePeer(context.Background(), srv.URL, "x"),
	} {
		if err == nil || !strings.Contains(err.Error(), srv.URL) {
			t.Errorf("error should name the endpoint: %v", err)
		}
	}
}

func TestTransferOmitsTimeoutWhenZero(t *testing.T) {
	var body string
	srv, c := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 256)
		n, _ := r.Body.Read(b)
		body = strings.TrimSpace(string(b[:n]))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"result":"ok"}`))
	})
	if err := c.TransferLeadership(context.Background(), srv.URL, "x", 0); err != nil {
		t.Fatal(err)
	}
	if body != `{"peerId":"x"}` {
		t.Errorf("body = %s", body)
	}
}

func TestFakeStatusReturnsDeepCopy(t *testing.T) {
	const mutated = "mut"
	f := NewFake()
	f.Members["a"] = &Member{Capabilities: []string{"c"}, Peers: []Peer{{ID: "p", Capabilities: []string{"x"}}}}
	m, _ := f.Status(context.Background(), "a")
	m.Capabilities[0] = mutated
	m.Peers[0].ID = mutated
	m.Peers[0].Capabilities[0] = mutated
	o := f.Members["a"]
	if o.Capabilities[0] != "c" || o.Peers[0].ID != "p" || o.Peers[0].Capabilities[0] != "x" {
		t.Errorf("fake mutated: %+v", o)
	}
}

// A real 26.12.1 leader reports each follower's replicationRttMs as a float,
// which the generated drivers type declares as an int: decoding through it
// failed, so the leader was never observed and the cluster had no leader.
func TestStatusDecodesRealLeaderAnswer(t *testing.T) {
	b, err := os.ReadFile("testdata/cluster-status-26.12.1-leader.json")
	if err != nil {
		t.Fatal(err)
	}
	srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	m, err := c.Status(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	const leader = "db-1.db-headless.probe.svc.cluster.local_2434"
	if !m.IsLeader || m.PeerID != leader || m.LeaderID != leader || m.AppliedIndex != 6 {
		t.Errorf("member %+v", m)
	}
	if len(m.Peers) != 3 || m.Peers[1].ID != "db-2.db-headless.probe.svc.cluster.local_2434" || len(m.Peers[1].Capabilities) == 0 {
		t.Errorf("peers %+v", m.Peers)
	}
}

// A 200 answer without the member's identity must not read as a healthy member.
func TestStatusRejectsAnswerWithoutIdentity(t *testing.T) {
	for _, body := range []string{`null`, `{}`, `{"raftState":"RUNNING"}`, `{"localPeerId":"p"}`} {
		srv, c := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
		})
		m, err := c.Status(context.Background(), srv.URL)
		if err == nil || !strings.Contains(err.Error(), srv.URL) {
			t.Errorf("body %s: member %+v, err %v; want an error naming the endpoint", body, m, err)
		}
	}
}

// The default client must outlive the longest call the controller makes (a
// leadership transfer that waits up to 30s on the server), or the client
// cuts the call before the server answers.
func TestDefaultHTTPClientTimeoutOutlivesTransfer(t *testing.T) {
	d := NewDriversClient("root", "pw", nil).(*driversClient)
	if d.httpClient.Timeout != DefaultHTTPTimeout {
		t.Fatalf("default client timeout = %s, want %s", d.httpClient.Timeout, DefaultHTTPTimeout)
	}
	if DefaultHTTPTimeout <= 40*time.Second {
		t.Fatalf("DefaultHTTPTimeout = %s must exceed the 30s transfer and the 40s action deadline", DefaultHTTPTimeout)
	}
}
