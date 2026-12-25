//go:build e2e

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

package e2e

import (
	"bufio"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ArcadeData/arcadedb-drivers/go/arcadedb"
)

const (
	loadDatabase = "e2e"
	loadType     = "Rec"
	writeTimeout = 10 * time.Second
	// consecutiveFailuresBeforeReconnect restarts the port-forward: kubectl may
	// keep a forward open to a pod that is gone.
	consecutiveFailuresBeforeReconnect = 3
)

// portForward keeps a kubectl port-forward to target running on a fixed local
// port, restarting it whenever it exits or is asked to reconnect.
type portForward struct {
	local  int
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	current *exec.Cmd
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// startPortForward forwards a free local port to the HTTP port of target
// (for example svc/db or pod/db-0) in namespace ns.
func startPortForward(t *testing.T, ns, target string) *portForward {
	t.Helper()
	return startPortForwardTo(t, ns, target, 2480)
}

// startPortForwardTo is startPortForward for any port of target.
func startPortForwardTo(t *testing.T, ns, target string, remote int) *portForward {
	t.Helper()
	local, err := freePort()
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	pf := &portForward{local: local, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(pf.done)
		for ctx.Err() == nil {
			cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig", kubeconfig, "-n", ns,
				"port-forward", "--address", "127.0.0.1", target, fmt.Sprintf("%d:%d", local, remote))
			pf.mu.Lock()
			pf.current = cmd
			pf.mu.Unlock()
			_ = cmd.Run()
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	deadline := time.Now().Add(60 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", pf.addr(), time.Second)
		if err == nil {
			_ = conn.Close()
			return pf
		}
		if time.Now().After(deadline) {
			pf.stop()
			t.Fatalf("port-forward to %s/%s did not open: %v", ns, target, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (pf *portForward) addr() string { return fmt.Sprintf("127.0.0.1:%d", pf.local) }

func (pf *portForward) url() string { return "http://" + pf.addr() }

func (pf *portForward) httpsURL() string { return "https://" + pf.addr() }

// reconnect kills the running kubectl so the loop starts a new one, which
// picks a live pod behind a Service.
func (pf *portForward) reconnect() {
	pf.mu.Lock()
	defer pf.mu.Unlock()
	if pf.current != nil && pf.current.Process != nil {
		_ = pf.current.Process.Kill()
	}
}

func (pf *portForward) stop() {
	pf.cancel()
	<-pf.done
}

func newArcadeServer(t *testing.T, url, password string) *arcadedb.Server {
	t.Helper()
	return newArcadeServerWith(t, url, password, &http.Client{Timeout: writeTimeout})
}

func newArcadeServerWith(t *testing.T, url, password string, hc *http.Client) *arcadedb.Server {
	t.Helper()
	srv, err := arcadedb.NewServer(url, arcadedb.WithBasicAuth("root", password), arcadedb.WithHTTPClient(hc))
	if err != nil {
		t.Fatalf("arcadedb client: %v", err)
	}
	return srv
}

// WriteLoad writes numbered records through the client Service and remembers
// every number the server acknowledged.
type WriteLoad struct {
	t        *testing.T
	pf       *portForward
	srv      *arcadedb.Server
	cancel   context.CancelFunc
	done     chan struct{}
	mu       sync.Mutex
	acked    []int64
	failures int
	lastErr  error
}

// StartWriteLoad creates the database and its type through the client
// Service of cluster name in ns, then writes one record at a time until Stop.
func StartWriteLoad(t *testing.T, ns, name, password string) *WriteLoad {
	t.Helper()
	pf := startPortForward(t, ns, "svc/"+name)
	return startWriteLoad(t, pf, newArcadeServer(t, pf.url(), password))
}

// StartWriteLoadHTTPS is StartWriteLoad over the HTTPS port of the client Service, which is verified by its name with
// the CAs of pool.
func StartWriteLoadHTTPS(t *testing.T, ns, name, password string, pool *x509.CertPool) *WriteLoad {
	t.Helper()
	pf := startPortForwardTo(t, ns, "svc/"+name, httpsPort)
	hc := httpsClient(pool, name+"."+ns+".svc", writeTimeout)
	return startWriteLoad(t, pf, newArcadeServerWith(t, pf.httpsURL(), password, hc))
}

func startWriteLoad(t *testing.T, pf *portForward, srv *arcadedb.Server) *WriteLoad {
	t.Helper()
	w := &WriteLoad{t: t, pf: pf, srv: srv, done: make(chan struct{})}

	setup := []string{
		"CREATE DOCUMENT TYPE " + loadType + " IF NOT EXISTS",
		"CREATE PROPERTY " + loadType + ".n IF NOT EXISTS LONG",
		"CREATE INDEX IF NOT EXISTS ON " + loadType + " (n) UNIQUE",
	}
	err := retry(3*time.Minute, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
		defer cancel()
		exists, err := srv.Exists(ctx, loadDatabase)
		if err == nil && !exists {
			err = srv.CreateDatabase(ctx, loadDatabase)
		}
		for _, cmd := range setup {
			if err != nil {
				break
			}
			_, err = srv.DB(loadDatabase).Command(ctx, arcadedb.SQL, cmd, nil)
		}
		if err != nil {
			pf.reconnect()
		}
		return err
	})
	if err != nil {
		pf.stop()
		t.Fatalf("create database %s: %v", loadDatabase, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	go w.run(ctx)
	return w
}

func (w *WriteLoad) run(ctx context.Context) {
	defer close(w.done)
	db := w.srv.DB(loadDatabase)
	consecutive := 0
	for n := int64(1); ctx.Err() == nil; n++ {
		// Every number is tried once: a failed write may still have been applied,
		// and only acknowledged ones are promised to survive.
		wctx, cancel := context.WithTimeout(ctx, writeTimeout)
		_, err := db.Command(wctx, arcadedb.SQL, "INSERT INTO "+loadType+" SET n = :n", map[string]any{"n": n})
		cancel()
		w.mu.Lock()
		if err == nil {
			w.acked = append(w.acked, n)
			consecutive = 0
		} else if ctx.Err() == nil {
			w.failures++
			w.lastErr = err
			consecutive++
		}
		w.mu.Unlock()
		if consecutive >= consecutiveFailuresBeforeReconnect {
			w.pf.reconnect()
			consecutive = 0
		}
		pause := 20 * time.Millisecond
		if err != nil {
			pause = 500 * time.Millisecond
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}

// Acked returns how many writes were acknowledged so far.
func (w *WriteLoad) Acked() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acked)
}

// AckedNumbers returns the numbers that were acknowledged so far.
func (w *WriteLoad) AckedNumbers() []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.acked)
}

// Stop ends the load and returns the acknowledged numbers.
func (w *WriteLoad) Stop() []int64 {
	w.cancel()
	<-w.done
	w.pf.stop()
	acked := w.AckedNumbers()
	w.t.Logf("write load: %d acknowledged, %d failed (last error: %v)", len(acked), w.failures, w.lastErr)
	return acked
}

// VerifyAcked checks, on every pod, that every acknowledged number is
// readable. A member may still be catching up, so each pod gets a while.
func VerifyAcked(t *testing.T, ns string, pods []string, password string, acked []int64) {
	t.Helper()
	for _, pod := range pods {
		pf := startPortForward(t, ns, "pod/"+pod)
		srv := newArcadeServer(t, pf.url(), password)
		err := retry(2*time.Minute, func() error { return holdsAcked(srv, acked) })
		_ = srv.Close()
		pf.stop()
		if err != nil {
			t.Errorf("pod %s: %v", pod, err)
			continue
		}
		t.Logf("pod %s: all %d acknowledged records readable", pod, len(acked))
	}
}

// holdsAcked asks the server once, and returns an error when an acknowledged number is missing.
func holdsAcked(srv *arcadedb.Server, acked []int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	env, err := srv.DB(loadDatabase).Query(ctx, arcadedb.SQL, "SELECT n FROM "+loadType, nil, arcadedb.WithLimit(-1))
	if err != nil {
		return err
	}
	if env.Truncated {
		return errors.New("result truncated")
	}
	seen := make(map[int64]bool, len(env.Result))
	for _, row := range env.Result {
		if f, ok := row["n"].(float64); ok {
			seen[int64(f)] = true
		}
	}
	var missing []int64
	for _, n := range acked {
		if !seen[n] {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%d of %d acknowledged records missing, first %v", len(missing), len(acked), head(missing, 10))
	}
	return nil
}

func head(s []int64, n int) []int64 { return s[:min(n, len(s))] }

// retry calls f until it succeeds or timeout passes, returning the last error.
func retry(timeout time.Duration, f func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(2 * time.Second)
	}
}

// lines splits command output into trimmed, non-empty lines.
func lines(out string) []string {
	var res []string
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		if l := strings.TrimSpace(sc.Text()); l != "" {
			res = append(res, l)
		}
	}
	return res
}
