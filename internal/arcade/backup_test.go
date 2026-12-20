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
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

const serverPath = "/api/v1/server"

func raw(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newBackupServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, BackupClient) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, NewDriversClient("root", "secret", srv.Client())
}

// command decodes the body of POST /api/v1/server.
func command(t *testing.T, r *http.Request) string {
	t.Helper()
	if r.Method != http.MethodPost || r.URL.Path != serverPath {
		t.Errorf("request = %s %s, want POST /api/v1/server", r.Method, r.URL.Path)
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "Basic ") || r.Header.Get("X-Request-Id") == "" {
		t.Errorf("missing auth or request id: %v", r.Header)
	}
	var body struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body.Command
}

func writeJSON(w http.ResponseWriter, code int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

func TestServerVersionStripsTheBuild(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != serverPath {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		writeJSON(w, 200, raw(t, "server-info-27.1.1.json"))
	})
	v, err := c.ServerVersion(context.Background(), srv.URL)
	if err != nil || v != "27.1.1-SNAPSHOT" {
		t.Fatalf("version = %q, %v", v, err)
	}
}

func TestListDatabases(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		if got := command(t, r); got != "list databases" {
			t.Errorf("command = %q", got)
		}
		writeJSON(w, 200, raw(t, "list-databases-27.1.1.json"))
	})
	dbs, err := c.ListDatabases(context.Background(), srv.URL)
	if err != nil || len(dbs) != 2 || dbs[0] != "my db%x`y" || dbs[1] != "demo" {
		t.Fatalf("databases = %q, %v", dbs, err)
	}
}

func TestTriggerBackupMapsTheAnswer(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		// The server takes everything after the keyword as the name: no quoting, a space and a backtick stay as they are.
		if got := command(t, r); got != "trigger backup my db%x`y" {
			t.Errorf("command = %q", got)
		}
		writeJSON(w, 200, raw(t, "trigger-backup-27.1.1.json"))
	})
	a, err := c.TriggerBackup(context.Background(), srv.URL, "my db%x`y")
	want := Archive{FileName: "demo-backup-20261219-172518956.zip", Server: "ArcadeDB_0", Size: 989,
		SHA256: "ecaf5776ed31c2091c61100942ea35ac528273c076e5ebced1ffb71d2902908e"}
	if err != nil || a != want {
		t.Fatalf("archive = %+v, %v", a, err)
	}
}

func TestTriggerBackupOnAnOlderServerIsUnsupported(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, raw(t, "trigger-backup-26.12.1.json"))
	})
	a, err := c.TriggerBackup(context.Background(), srv.URL, "demo")
	if !errors.Is(err, ErrUnsupported) || a != (Archive{}) {
		t.Fatalf("archive = %+v, err = %v", a, err)
	}
}

func TestTriggerBackupWithAnUnreadableAnswer(t *testing.T) {
	for _, body := range []string{`{"result":"ok","backupFi`, `<html>ok</html>`, ``, `{"result":"ok","server":"ArcadeDB_1","size":3}`} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, []byte(body)) })
		a, err := c.TriggerBackup(context.Background(), srv.URL, "demo")
		if !errors.Is(err, ErrUnreadableAnswer) || errors.Is(err, ErrConnectionLost) || errors.Is(err, ErrUnsupported) || a != (Archive{}) {
			t.Errorf("%q: archive = %+v, err = %v", body, a, err)
		}
	}
}

func TestTriggerBackupInProgress(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 409, raw(t, "trigger-409.json"))
	})
	_, err := c.TriggerBackup(context.Background(), srv.URL, "slowdb")
	if !errors.Is(err, ErrInProgress) || !strings.Contains(err.Error(), "already in progress") {
		t.Fatalf("err = %v", err)
	}
}

func TestTriggerBackupStatusErrors(t *testing.T) {
	for code, want := range map[int]error{401: ErrUnauthorized, 403: ErrUnauthorized, 404: ErrNotFound} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, code, []byte(`{"error":"x"}`)) })
		if _, err := c.TriggerBackup(context.Background(), srv.URL, "demo"); !errors.Is(err, want) {
			t.Errorf("HTTP %d: err = %v, want %v", code, err, want)
		}
	}
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 400, []byte(`{"error":"Cannot execute command","detail":"Database name '../x' contains invalid characters"}`))
	})
	_, err := c.TriggerBackup(context.Background(), srv.URL, "../x")
	if err == nil || !strings.Contains(err.Error(), "contains invalid characters") || errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
}

func TestTriggerBackupRefusesANameTheServerCannotRoundTrip(t *testing.T) {
	_, c := newBackupServer(t, func(http.ResponseWriter, *http.Request) { t.Error("no request expected") })
	for _, name := range []string{"", " lead", "trail ", "a\nb"} {
		if _, err := c.TriggerBackup(context.Background(), "http://127.0.0.1:1", name); err == nil {
			t.Errorf("name %q accepted", name)
		}
	}
}

func TestListArchives(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		if got := command(t, r); got != "list backups demo" {
			t.Errorf("command = %q", got)
		}
		writeJSON(w, 200, raw(t, "list-backups-27.1.1.json"))
	})
	as, err := c.ListArchives(context.Background(), srv.URL, "demo")
	if err != nil || len(as) != 1 || as[0].FileName != "demo-backup-20261219-172518956.zip" || as[0].Size != 989 || as[0].SHA256 == "" || as[0].Server != "" {
		t.Fatalf("archives = %+v, %v", as, err)
	}
}

func TestListArchivesOnAnOlderServerHasNoDigest(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, raw(t, "list-backups-26.12.1.json")) })
	as, err := c.ListArchives(context.Background(), srv.URL, "demo")
	if err != nil || len(as) != 1 || as[0].SHA256 != "" || as[0].Size != 979 {
		t.Fatalf("archives = %+v, %v", as, err)
	}
}

func TestOpenArchiveEscapesTheNamesOnce(t *testing.T) {
	var gotPath, gotRaw string
	body := []byte("PK-archive-bytes")
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotRaw = r.URL.Path, r.URL.EscapedPath()
		if r.Method != http.MethodGet || !strings.HasPrefix(r.Header.Get("Authorization"), "Basic ") {
			t.Errorf("request = %s %v", r.Method, r.Header)
		}
		w.Header().Set("Content-Type", "application/zip")
		_, _ = w.Write(body)
	})
	rc, size, err := c.OpenArchive(context.Background(), srv.URL, "my db%x`y", "my db%x`y-backup-1.zip")
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(body) || size != int64(len(body)) {
		t.Fatalf("got %q size %d", got, size)
	}
	if gotPath != "/api/v1/server/backups/my db%x`y/my db%x`y-backup-1.zip" {
		t.Errorf("decoded path = %q", gotPath)
	}
	if !strings.Contains(gotRaw, "my%20db%25x") || strings.Contains(gotRaw, "%2525") {
		t.Errorf("escaped path = %q", gotRaw)
	}
}

func TestOpenArchiveNotFoundAndMissingLength(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 404, []byte(`{"error":"Backup archive not found"}`))
	})
	if _, _, err := c.OpenArchive(context.Background(), srv.URL, "demo", "x.zip"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
	srv2, c2 := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Transfer-Encoding", "chunked")
		_, _ = w.Write([]byte("x"))
		w.(http.Flusher).Flush()
	})
	if rc, _, err := c2.OpenArchive(context.Background(), srv2.URL, "demo", "x.zip"); err == nil {
		_ = rc.Close()
		t.Fatal("an answer without Content-Length must not be accepted: a cut transfer would not show")
	}
}

func TestDeleteArchive(t *testing.T) {
	codes := []int{200, 404}
	var n int
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/api/v1/server/backups/demo/a b.zip" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		code := codes[n]
		n++
		writeJSON(w, code, []byte(`{"result":"ok"}`))
	})
	for range codes { // 404 is success: it is already gone
		if err := c.DeleteArchive(context.Background(), srv.URL, "demo", "a b.zip"); err != nil {
			t.Fatal(err)
		}
	}
	srv2, c2 := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 500, []byte(`{"error":"Cannot delete the backup archive"}`))
	})
	if err := c2.DeleteArchive(context.Background(), srv2.URL, "demo", "a.zip"); err == nil || !strings.Contains(err.Error(), "Cannot delete") {
		t.Fatalf("err = %v", err)
	}
}

func sse(t *testing.T, name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("Accept = %q", r.Header.Get("Accept"))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(raw(t, name))
	}
}

func TestRestoreReadsTheStreamToItsSuccess(t *testing.T) {
	var cmd string
	h := sse(t, "restore-stream-completed.txt")
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		cmd = string(body)
		h(w, r)
	})
	var lines []string
	err := c.Restore(context.Background(), srv.URL, "restored1", "http://host.docker.internal:8765/demo.zip?X-Amz-Signature=SECRET", func(s string) { lines = append(lines, s) })
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cmd, `restore database restored1 http://host.docker.internal:8765/demo.zip?X-Amz-Signature=SECRET`) {
		t.Errorf("command body = %s", cmd)
	}
	if len(lines) != 3 {
		t.Fatalf("progress = %q", lines)
	}
	for _, l := range lines {
		if strings.Contains(l, "SECRET") {
			t.Errorf("progress leaks the URL query: %q", l)
		}
	}
}

func TestRestoreProgressDropsTheURLQuery(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"status\":\"progress\",\"message\":\"from file 'http://h/x.zip?X-Amz-Signature=SECRET&a=b' now\"}\n\n" +
			"data: {\"status\":\"completed\",\"message\":\"ok\"}\n\n"))
	})
	var lines []string
	if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip?X-Amz-Signature=SECRET&a=b", func(s string) { lines = append(lines, s) }); err != nil {
		t.Fatal(err)
	}
	if len(lines) != 1 || strings.Contains(lines[0], "SECRET") || !strings.Contains(lines[0], "http://h/x.zip") {
		t.Fatalf("progress = %q", lines)
	}
}

func TestRestoreErrorEventKeepsTheMessageWithoutTheQuery(t *testing.T) {
	srv, c := newBackupServer(t, sse(t, "restore-stream-error.txt"))
	err := c.Restore(context.Background(), srv.URL, "r3", "http://host.docker.internal:8765/nope.zip?X-Amz-Signature=SECRET", nil)
	if err == nil || errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "SECRET") || !strings.Contains(err.Error(), "Error during restore of database") {
		t.Fatalf("err = %q", err)
	}
}

// The leader restored the database and handed it to Raft, and does not know whether the cluster has taken it. An event
// names the class of the cause when the server's exception has one: with arcadedb.ha.quorum=all a member that does not
// confirm in time shows as a TimeoutException, and a failed wait for it as an ExecutionException.
func TestRestoreWithAnUnknownOutcome(t *testing.T) {
	for exception, unknown := range map[string]bool{
		"java.util.concurrent.TimeoutException":                             true,
		"java.util.concurrent.ExecutionException":                           true,
		"java.net.http.HttpTimeoutException":                                false,
		"com.arcadedb.integration.restore.RestoreException":                 false,
		"com.arcadedb.exception.NeedRetryException":                         false,
		"com.arcadedb.network.binary.QuorumNotReachedException":             false,
		"com.arcadedb.server.ha.raft.ReplicationDispatchedTimeoutException": true,
		"com.arcadedb.exception.TransactionOutcomeUnknownException":         true,
		"com.arcadedb.server.ha.raft.MajorityCommittedAllFailedException":   true,
		"com.arcadedb.exception.TransactionCommittedRemotelyException":      true,
		"com.arcadedb.exception.TransactionException":                       false,
		"com.arcadedb.network.binary.ServerIsNotTheLeaderException":         false,
	} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(`data: {"status":"error","message":"it failed","exception":"` + exception + `"}` + "\n\n"))
		})
		err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil)
		if err == nil || errors.Is(err, ErrOutcomeUnknown) != unknown || !strings.Contains(err.Error(), "it failed") {
			t.Errorf("%s: err = %v", exception, err)
		}
	}
}

func TestRestoreStreamWithoutAResultIsAConnectionLost(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"status\":\"progress\",\"message\":\"Downloading\"}\n\n"))
	})
	if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
}

func TestRestoreInProgressAndRefusals(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 409, raw(t, "restore-409.json")) })
	err := c.Restore(context.Background(), srv.URL, "slowdb", "http://h/x.zip", nil)
	if !errors.Is(err, ErrInProgress) || !strings.Contains(err.Error(), "already in progress") {
		t.Fatalf("err = %v", err)
	}
	// The server splits the command at the first space: a name with one would restore under another name.
	_, c2 := newBackupServer(t, func(http.ResponseWriter, *http.Request) { t.Error("no request expected") })
	if err := c2.Restore(context.Background(), "http://127.0.0.1:1", "r 5", "http://h/x.zip", nil); err == nil {
		t.Error("a name with a space accepted")
	}
	if err := c2.Restore(context.Background(), "http://127.0.0.1:1", "r5", "http://h/x.zip a", nil); err == nil {
		t.Error("a URL with a space accepted")
	}
}

func TestRestoreHTTPErrorNeverRepeatsTheURLQuery(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 400, []byte(`{"error":"Cannot restore from 'http://h/x.zip?X-Amz-Signature=SECRET': refused","detail":"x"}`))
	})
	err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip?X-Amz-Signature=SECRET", nil)
	if err == nil || strings.Contains(err.Error(), "SECRET") || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("err = %v", err)
	}
}

// hangUp reads the request, then closes the connection without an answer.
func hangUp(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}
}

func TestConnectionLostOnlyWhenTheRequestMayHaveArrived(t *testing.T) {
	srv, c := newBackupServer(t, hangUp(t))
	if _, err := c.TriggerBackup(context.Background(), srv.URL, "demo"); !errors.Is(err, ErrConnectionLost) {
		t.Errorf("trigger: err = %v", err)
	}
	if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil); !errors.Is(err, ErrConnectionLost) {
		t.Errorf("restore: err = %v", err)
	}

	// Nothing listens: the request never left, a plain error that a retry may repeat freely.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := "http://" + l.Addr().String()
	_ = l.Close()
	_, c2 := newBackupServer(t, nil)
	_, err = c2.TriggerBackup(context.Background(), addr, "demo")
	if err == nil || errors.Is(err, ErrConnectionLost) {
		t.Errorf("refused: err = %v", err)
	}
}

func TestACancelledContextIsTheContextsError(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"status\":\"progress\",\"message\":\"x\"}\n\n"))
		w.(http.Flusher).Flush()
		close(started)
		<-release
	})
	defer close(release)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	var err error
	go func() { defer wg.Done(); err = c.Restore(ctx, srv.URL, "d", "http://h/x.zip", nil) }()
	<-started
	cancel()
	wg.Wait()
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if _, err := c.TriggerBackup(ctx2, srv.URL, "demo"); !errors.Is(err, context.Canceled) || errors.Is(err, ErrConnectionLost) {
		t.Fatalf("trigger: err = %v", err)
	}
}

// The default client times a call out after 45s; a long call must be bounded by its context alone, a short one keeps the client's limit.
func TestOnlyShortCallsKeepTheClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		if r.Method == http.MethodGet && r.URL.Path == serverPath {
			writeJSON(w, 200, raw(t, "server-info-27.1.1.json"))
			return
		}
		writeJSON(w, 200, raw(t, "trigger-backup-27.1.1.json"))
	}))
	t.Cleanup(srv.Close)
	hc := srv.Client()
	hc.Timeout = 100 * time.Millisecond
	c := NewDriversClient("root", "secret", hc)

	if _, err := c.ServerVersion(context.Background(), srv.URL); err == nil {
		t.Error("a short call outlived the client timeout")
	}
	if _, err := c.TriggerBackup(context.Background(), srv.URL, "demo"); err != nil {
		t.Errorf("a long call was cut by the client timeout: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.TriggerBackup(ctx, srv.URL, "demo"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the context deadline must bound a long call: %v", err)
	}
	if hc.Timeout != 100*time.Millisecond {
		t.Error("the caller's client was modified")
	}
}

// Go's *url.Error prints the whole URL of the request; the errors of this package carry the cause only.
func TestTransportErrorsDoNotPrintTheRequestURL(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := "http://" + l.Addr().String()
	_ = l.Close()
	c := NewDriversClient("root", "hunter2-secret", nil)
	_, _, err := c.OpenArchive(context.Background(), addr, "demo", "x.zip")
	if err == nil || strings.Contains(err.Error(), `Get "http`) || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("err = %v", err)
	}
}

// A 26.12.1 server has no download route: its 404 must not read as "archive gone", or a delete that never happened is a success.
func TestAnOlderServerHasNoArchiveRoutes(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 404, raw(t, "no-route-26.12.1.json")) })
	if _, _, err := c.OpenArchive(context.Background(), srv.URL, "demo", "x.zip"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("open: err = %v", err)
	}
	if err := c.DeleteArchive(context.Background(), srv.URL, "demo", "x.zip"); !errors.Is(err, ErrUnsupported) {
		t.Errorf("delete: err = %v", err)
	}
}

// The server answers 403 for a restore URL on a private address: the reason must reach the caller, not only "unauthorized".
func TestRestoreRefusedURLKeepsTheServersReason(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 403, raw(t, "restore-403-private-url.json"))
	})
	err := c.Restore(context.Background(), srv.URL, "d", "http://minio:9000/b/k.zip?X-Amz-Signature=SECRET", nil)
	if !errors.Is(err, ErrUnauthorized) || !strings.Contains(err.Error(), "restoreImportAllowLocalUrls") || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("err = %v", err)
	}
	if !errors.Is(err, ErrURLRefused) {
		t.Fatalf("a refused URL cannot be told from a refused login: %v", err)
	}
}

// In production mode the server conceals the detail, and still names the exception.
func TestRestoreTellsARefusedURLFromARefusedLogin(t *testing.T) {
	for body, refused := range map[string]bool{
		`{"error":"Security error","exception":"com.arcadedb.server.ServerControlPlane$RestoreImportUrlNotAllowedException"}`: true,
		`{"error":"Security error","exception":"com.arcadedb.server.security.ServerSecurityException"}`:                       false,
	} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 403, []byte(body)) })
		if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil); errors.Is(err, ErrURLRefused) != refused {
			t.Errorf("%s: err = %v", body, err)
		}
	}
}

// The answers have the fields OperationProgress.toJSON writes in 26.12.1.
func TestRunningOperations(t *testing.T) {
	var path, body string
	code := 200
	srv, c := newBackupServer(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.Method + " " + r.URL.EscapedPath()
		writeJSON(w, code, []byte(body))
	})
	body = `{"result":[{"id":3,"database":"a+b%","operation":"restore database","stepName":"Replicating","stepIndex":3,"totalSteps":3,` +
		`"done":0,"total":-1,"percentage":-1,"startedOn":1797602535819,"elapsedMs":41}]}`
	got, err := c.RunningOperations(context.Background(), srv.URL, "a+b%")
	if err != nil || len(got) != 1 || got[0] != "restore database" {
		t.Errorf("running: %q, %v", got, err)
	}
	if path != "GET /api/v1/progress/a+b%25" && path != "GET /api/v1/progress/a%2Bb%25" {
		t.Errorf("request %s", path)
	}
	body = `{"result":[]}`
	if got, err := c.RunningOperations(context.Background(), srv.URL, "d"); err != nil || len(got) != 0 {
		t.Errorf("idle: %q, %v", got, err)
	}
	// What does not say that nothing runs must not read as idle.
	for _, body = range []string{`{}`, `null`, `<html>`} {
		if got, err := c.RunningOperations(context.Background(), srv.URL, "d"); err == nil {
			t.Errorf("%s: %q without an error", body, got)
		}
	}
	code, body = 403, `{"error":"no"}`
	if _, err := c.RunningOperations(context.Background(), srv.URL, "d"); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("403: %v", err)
	}
}

func TestRestoreOfAnExistingDatabase(t *testing.T) {
	for body, exists := range map[string]bool{
		`{"error":"Database 'd' already exists","exception":"com.arcadedb.server.BackupRefusedException"}`:                  true,
		`{"error":"Cannot execute command","detail":"Database 'd' already exists"}`:                                         true,
		`{"error":"Invalid backup archive: it cannot be read","exception":"com.arcadedb.server.BackupRefusedException"}`:    false,
		`{"error":"Usage: restore database <name> <url>","exception":"com.arcadedb.server.BackupRefusedException"}`:         false,
		`{"error":"Database 'other' already exists","exception":"com.arcadedb.server.BackupRefusedException","detail":"x"}`: false,
	} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 400, []byte(body)) })
		if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil); err == nil || errors.Is(err, ErrDatabaseExists) != exists {
			t.Errorf("%s: err = %v", body, err)
		}
	}
}

// The server can repeat the URL whole, cut, without its scheme, or one parameter alone.
func TestRestoreNeverRepeatsAPartOfThePresignedQuery(t *testing.T) {
	const query = "X-Amz-Credential=AKIDKEY%2F20261219%2Feu&X-Amz-Security-Token=T0KEN%2Bx&X-Amz-Signature=51GNATURE"
	for _, message := range []string{
		"refused http://h/x.zip?" + query,
		"refused h/x.zip?" + query,
		"refused http://h/x.zip?X-Amz-Credential=AKIDKEY%2F2026",
		"refused X-Amz-Security-Token=T0KEN%2B and X-Amz-Signature=51GNAT",
		"refused 51GNATURE, T0KEN+x, T0KEN%2Bx, AKIDKEY/20261219/eu",
	} {
		body, err := json.Marshal(map[string]string{"status": "error", "exception": "x.Y", "message": message, "error": message})
		if err != nil {
			t.Fatal(err)
		}
		for name, h := range map[string]http.HandlerFunc{
			"answer": func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 400, body) },
			"event": func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte("data: " + strings.Replace(string(body), `"error"`, `"progress"`, 1) + "\n\ndata: " + string(body) + "\n\n"))
			},
		} {
			srv, c := newBackupServer(t, h)
			var all string
			err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip?"+query, func(s string) { all += s })
			if err == nil || !strings.Contains(err.Error(), "refused") {
				t.Fatalf("%s: err = %v", name, err)
			}
			all += err.Error()
			for _, secret := range []string{"51GNAT", "T0KEN", "AKIDKEY"} {
				if strings.Contains(all, secret) {
					t.Errorf("%s of %q leaks %s: %s", name, message, secret, all)
				}
			}
		}
	}
}

const (
	forwardReadDeadline504 = `{"error":"The cluster leader at http://l:2480 did not answer the forwarded server command within 3600000 ms (arcadedb.ha.proxyLongCommandTimeout). The command was not executed on this node, but it may still be running on the leader: check there before retrying, or raise arcadedb.ha.proxyLongCommandTimeout if the operation is legitimately slower than that"}`
	forwardConnect504      = `{"error":"Could not connect to the cluster leader at http://l:2480 within 2000 ms (arcadedb.ha.proxyConnectTimeout) to forward the server command. The command did not run: retry it, or check that the address resolved for the leader is reachable from this node"}`
	forwardIOException500  = `{"error":"Internal error","requestId":"r-1","exception":"java.io.IOException"}`
	forwardConnectRefused  = `{"error":"Internal error","requestId":"r-1","exception":"java.net.ConnectException","detail":"Connection refused"}`
	forwardNoHeaderBytes   = `{"error":"Internal error","requestId":"r-1","exception":"java.net.ConnectException","detail":"HTTP/1.1 header parser received no bytes"}`
	forwardSSL500          = `{"error":"Internal error","requestId":"r-1","exception":"javax.net.ssl.SSLException"}`
	leaderError500         = `{"error":"Cannot execute command","requestId":"r-1","exception":"com.arcadedb.exception.CommandExecutionException"}`
)

// A follower forwards trigger backup and restore database to the leader (PostServerCommandHandler.isForwardedToLeader). Its answers
// when the forward breaks are in LeaderCommandForwarder, identical in 26.12.1 and 27.1.1. They split into "the command may have run"
// (the lost-connection recovery applies) and "it did not run".
func TestForwardedCommandThatMayStillBeRunningIsAConnectionLost(t *testing.T) {
	for name, tc := range map[string]struct {
		code int
		body string
		lost bool
	}{
		"read deadline": {504, forwardReadDeadline504, true},
		"connect 504":   {504, forwardConnect504, false},
		"IO failure":    {500, forwardIOException500, true},
		// Older JDKs also report "accepted the request, closed before any header byte" as a ConnectException, so none is exempt.
		"connect refuse": {500, forwardConnectRefused, true},
		"no header":      {500, forwardNoHeaderBytes, true},
		"ssl":            {500, forwardSSL500, true},
		"leader 500":     {500, leaderError500, false},
	} {
		srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, tc.code, []byte(tc.body)) })
		_, err := c.TriggerBackup(context.Background(), srv.URL, "demo")
		if errors.Is(err, ErrConnectionLost) != tc.lost || err == nil {
			t.Errorf("%s: trigger err = %v, want lost=%v", name, err, tc.lost)
		}
		err = c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil)
		if errors.Is(err, ErrConnectionLost) != tc.lost || err == nil {
			t.Errorf("%s: restore err = %v, want lost=%v", name, err, tc.lost)
		}
		if tc.lost && !strings.Contains(err.Error(), "check there before retrying") && !strings.Contains(err.Error(), "java") {
			t.Errorf("%s: the message is lost: %v", name, err)
		}
	}
}

// The leader's own error events always carry "exception"; the follower's frame for a broken relay or a passed deadline does not.
func TestStreamErrorEventWithoutExceptionIsAConnectionLost(t *testing.T) {
	frame := `data: {"status":"error","message":"The connection to the cluster leader at http://l:2480 broke while relaying the progress of the forwarded server command. It may still be running on the leader: check there before retrying"}` + "\n\n"
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(frame))
	})
	err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil)
	if !errors.Is(err, ErrConnectionLost) || !strings.Contains(err.Error(), "check there before retrying") {
		t.Fatalf("err = %v", err)
	}
	// and the leader's own error event stays a plain failure: see TestRestoreErrorEventKeepsTheMessageWithoutTheQuery
}

func TestAnOverLongStreamLineIsAConnectionLost(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: " + strings.Repeat("x", 2<<20) + "\n\n"))
	})
	if err := c.Restore(context.Background(), srv.URL, "d", "http://h/x.zip", nil); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
}

// 27.1.1 leaves out size and sha256 when it cannot read the finished archive, but names the node and the file: the archive exists.
func TestTriggerBackupWithAnArchiveItCouldNotDescribe(t *testing.T) {
	srv, c := newBackupServer(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, []byte(`{"result":"ok","backupFile":"demo-b.zip","server":"ArcadeDB_1","fileName":"demo-b.zip"}`))
	})
	a, err := c.TriggerBackup(context.Background(), srv.URL, "demo")
	if a.FileName != "demo-b.zip" || a.Server != "ArcadeDB_1" || a.SHA256 != "" || a.Size != 0 {
		t.Errorf("archive = %+v", a)
	}
	if !errors.Is(err, ErrArchiveNotDescribed) || errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "demo-b.zip") {
		t.Errorf("err = %v", err)
	}
}

func TestScrubCutsAtARuneBoundary(t *testing.T) {
	c := NewDriversClient("root", "secret", nil).(*driversClient)
	got := c.scrub("ab" + strings.Repeat("\U0001F600", 200)) // 4 bytes each: the cut at maxMessage is inside a character
	if !utf8.ValidString(got) {
		t.Errorf("invalid UTF-8: %q", got)
	}
	got = c.scrub("a" + strings.Repeat("\u00e9", 400)) // the cut at maxMessage is inside a character here
	if !utf8.ValidString(got) {
		t.Errorf("invalid UTF-8: %q", got)
	}
}
