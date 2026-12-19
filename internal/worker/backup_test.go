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

package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
)

const (
	runKey = "backups/ns/db/nightly-12345678/"
	// db0 is the pod that leads at the start of a test.
	db0 = "db-0"
	db1 = "db-1"
	db2 = "db-2"
	// db0and1 is how LeftOnNode names two pods.
	db0and1 = "db-0,db-1"
	// oldServer can restore and cannot back up to S3.
	oldServer = "26.12.1"
)

var errBoom = errors.New("boom")

// recordingStore writes its calls into the same list as the fake server's, so a test asserts on one order.
type recordingStore struct {
	*objectstore.Fake
	client *arcade.Fake
	// failJSON fails PutJSON of the key once per error.
	failJSON map[string][]error
	// onCall runs after a call was recorded.
	onCall func(call string)
	// ttl is the validity of the last presigned URL.
	ttl time.Duration
}

func (s *recordingStore) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	s.record("presign:" + strings.TrimPrefix(key, runKey))
	s.ttl = ttl
	return s.Fake.PresignGet(ctx, key, ttl)
}

func (s *recordingStore) record(call string) {
	s.client.Lock()
	s.client.Calls = append(s.client.Calls, call)
	s.client.Unlock()
	if s.onCall != nil {
		s.onCall(call)
	}
}

func (s *recordingStore) PutStream(ctx context.Context, key string, r io.Reader, size int64, verify func() error) error {
	s.record("put:" + strings.TrimPrefix(key, runKey))
	return s.Fake.PutStream(ctx, key, r, size, verify)
}

func (s *recordingStore) PutJSON(ctx context.Context, key string, v any) error {
	name := strings.TrimPrefix(key, runKey)
	s.record("put:" + name)
	if q := s.failJSON[name]; len(q) > 0 {
		s.failJSON[name] = q[1:]
		return q[0]
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.Fake.PutJSON(ctx, key, v)
}

// env is a cluster of three members, db-0 leading, whose endpoints are the pod names, and an empty bucket.
type env struct {
	t      *testing.T
	client *arcade.Fake
	store  *recordingStore
	cfg    Config
	// backup is the client handed to the worker; the fake unless a test wraps it.
	backup arcade.Client
	waits  int
	onWait func(n int)
	// clock is the injected time; a wait moves it.
	clockLock sync.Mutex
	clock     time.Time
}

func (e *env) now() time.Time {
	e.clockLock.Lock()
	defer e.clockLock.Unlock()
	return e.clock
}

func (e *env) pass(d time.Duration) {
	e.clockLock.Lock()
	defer e.clockLock.Unlock()
	e.clock = e.clock.Add(d)
}

func newEnv(t *testing.T, databases ...string) *env {
	t.Helper()
	f := arcade.NewFake()
	e := &env{t: t, client: f, backup: f, store: &recordingStore{Fake: objectstore.NewFake(), client: f, failJSON: map[string][]error{}},
		clock: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	members := map[string]string{}
	for _, pod := range []string{db0, db1, db2} {
		members[pod] = pod
		f.Members[pod] = &arcade.Member{PeerID: "peer-" + pod}
		f.Versions[pod] = "27.1.1-SNAPSHOT"
	}
	e.lead(db0)
	e.cfg = Config{
		Mode: ModeBackup, Members: members, User: "root", BackupName: "nightly",
		Location:  Location{Prefix: "backups", Namespace: "ns", Cluster: "db", Run: "nightly-12345678"},
		Databases: databases, Limit: MaxDatabases,
	}
	return e
}

// lead makes pod the leader; "" leaves the cluster without one.
func (e *env) lead(pod string) {
	e.client.Lock()
	defer e.client.Unlock()
	for name, m := range e.client.Members {
		m.IsLeader = name == pod
		m.LeaderID = ""
		if pod != "" {
			m.LeaderID = "peer-" + pod
		}
	}
}

// archive puts an archive on the nodes and returns it as the server describes it.
func (e *env) archive(db, stamp, server string) arcade.Archive {
	file := db + "-backup-" + stamp + ".zip"
	data := []byte("content of " + file)
	sum := sha256.Sum256(data)
	e.client.Lock()
	defer e.client.Unlock()
	e.client.Data[db+"/"+file] = data
	return arcade.Archive{FileName: file, Server: server, Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
}

// trigger scripts a good backup of db on server.
func (e *env) trigger(db, stamp, server string) arcade.Archive {
	a := e.archive(db, stamp, server)
	e.client.Script("TriggerBackup:"+db, arcade.FakeStep{Archive: a})
	return a
}

// list sets what the leader's directory holds for the database "orders".
func (e *env) list(archives ...arcade.Archive) {
	for i := range archives {
		archives[i].Server = "" // a listing does not say
	}
	e.client.Lock()
	defer e.client.Unlock()
	e.client.Archives["orders"] = archives
}

func (e *env) run(ctx context.Context) Report {
	e.t.Helper()
	return RunBackup(ctx, e.cfg, e.deps())
}

func (e *env) deps() Deps {
	return Deps{
		Client: e.backup, Store: e.store, Log: logr.Discard(),
		Now: e.now,
		Wait: func(ctx context.Context, d time.Duration) error {
			e.waits++
			e.pass(d)
			if e.waits > 5000 {
				e.t.Fatal("the worker waits without end")
			}
			if e.onWait != nil {
				e.onWait(e.waits)
			}
			return ctx.Err()
		},
	}
}

// calls returns the recorded calls that start with one of the prefixes, every call without one.
func (e *env) calls(prefixes ...string) []string {
	return slices.DeleteFunc(e.client.CallsSnapshot(), func(c string) bool {
		return len(prefixes) > 0 && !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(c, p) })
	})
}

func (e *env) wantCalls(got []string, want ...string) {
	e.t.Helper()
	if !slices.Equal(got, want) {
		e.t.Fatalf("calls:\n  %s\nwant:\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

func (e *env) wantResults(rep Report, want ...string) {
	e.t.Helper()
	got := make([]string, 0, len(rep.Items))
	for _, it := range rep.Items {
		got = append(got, it.Name+"="+it.Result)
		if it.Result != v1alpha1.ResultSucceeded && it.Message == "" {
			e.t.Fatalf("%s failed without a reason", it.Name)
		}
	}
	if !slices.Equal(got, want) {
		e.t.Fatalf("results %v, want %v: %+v", got, want, rep)
	}
	if rep.Total != len(e.cfg.Databases) {
		e.t.Fatalf("total %d", rep.Total)
	}
}

func (e *env) wantObjects(names ...string) {
	e.t.Helper()
	objects := e.store.Objects()
	got := make([]string, 0, len(objects))
	for k := range objects {
		got = append(got, strings.TrimPrefix(k, runKey))
	}
	slices.Sort(got)
	slices.Sort(names)
	if !slices.Equal(got, names) {
		e.t.Fatalf("objects %v, want %v", got, names)
	}
}

const (
	ok   = "=" + v1alpha1.ResultSucceeded
	fail = "=" + v1alpha1.ResultFailed
)

func TestBackupOrderAndContent(t *testing.T) {
	e := newEnv(t, "orders", "a b+%é")
	a, b := e.trigger("orders", "1", db0), e.trigger("a b+%é", "2", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok, "a b+%é"+ok)
	const enc = "a%20b%2B%25%C3%A9"
	e.wantCalls(e.calls(),
		"version:db-0", "put:run.json",
		"list-archives:db-0:orders", "trigger:db-0:orders", "open:db-0:orders:"+a.FileName,
		"put:orders.zip", "put:orders.json", "delete:db-0:orders:"+a.FileName,
		"list-archives:db-0:a b+%é", "trigger:db-0:a b+%é", "open:db-0:a b+%é:"+b.FileName,
		"put:"+enc+".zip", "put:"+enc+".json", "delete:db-0:a b+%é:"+b.FileName)
	e.wantObjects("run.json", "orders.zip", "orders.json", enc+".zip", enc+".json")
	if it := rep.Items[0]; it.Size != a.Size || it.SHA256 != a.SHA256 || it.Message != "" || it.LeftOnNode != "" {
		t.Fatalf("item %+v", it)
	}

	var run Manifest
	var info ArchiveInfo
	if err := errors.Join(json.Unmarshal(e.store.Objects()[runKey+"run.json"], &run),
		json.Unmarshal(e.store.Objects()[runKey+"orders.json"], &info)); err != nil {
		t.Fatal(err)
	}
	if run.BackupName != "nightly" || run.Cluster != "db" || run.ServerVersion != "27.1.1-SNAPSHOT" ||
		!slices.Equal(run.Databases, e.cfg.Databases) {
		t.Fatalf("run.json %+v", run)
	}
	if info.Size != a.Size || info.SHA256 != a.SHA256 || info.Time.IsZero() {
		t.Fatalf("orders.json %+v", info)
	}
}

func TestWritesRunJSONBeforeAnyTrigger(t *testing.T) {
	e := newEnv(t, "orders", "users")
	e.store.Fail(objectstore.MethodPutJSON, errBoom)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail, "users"+fail)
	e.wantCalls(e.calls(), "version:db-0", "put:run.json")
	if !strings.Contains(rep.Items[1].Message, "boom") {
		t.Fatalf("message %q", rep.Items[1].Message)
	}
}

func TestLaterJobBacksUpItsSliceAndLeavesRunJSONAlone(t *testing.T) {
	e := newEnv(t, "a", "b", "c", "d")
	e.cfg.Offset, e.cfg.Limit = 2, 1
	e.trigger("c", "1", db0)
	e.wantResults(e.run(context.Background()), "c"+ok)
	e.wantObjects("c.zip", "c.json")
}

func TestFirstJobNamesEveryDatabaseInRunJSON(t *testing.T) {
	e := newEnv(t, "a", "b", "c")
	e.cfg.Limit = 1
	e.trigger("a", "1", db0)
	e.wantResults(e.run(context.Background()), "a"+ok)
	var run Manifest
	if err := e.store.GetJSON(context.Background(), runKey+"run.json", &run); err != nil || len(run.Databases) != 3 {
		t.Fatalf("%+v, %v", run, err)
	}
}

func TestTooOldServerTriggersNothing(t *testing.T) {
	for _, offset := range []int{0, 1} {
		e := newEnv(t, "orders", "users", "carts")
		e.cfg.Offset = offset
		e.client.Versions[db0] = oldServer
		rep := e.run(context.Background())
		e.wantCalls(e.calls(), "version:db-0")
		if len(rep.Items) != 3-offset {
			t.Fatalf("report %+v", rep)
		}
		for _, it := range rep.Items {
			if it.Result != v1alpha1.ResultFailed || !strings.Contains(it.Message, oldServer) || !strings.Contains(it.Message, "27.1.1") {
				t.Fatalf("item %+v", it)
			}
		}
	}
}

// The version is a property of a node: a new leader is asked again before it gets a trigger.
func TestNewLeaderIsCheckedBeforeItsFirstTrigger(t *testing.T) {
	e := newEnv(t, "orders", "users")
	e.client.Versions[db1] = oldServer
	a := e.archive("orders", "1", db0)
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a, Effect: func() { e.lead(db1) }})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok, "users"+fail)
	e.wantCalls(e.calls("version", "trigger"), "version:db-0", "trigger:db-0:orders", "version:db-1")
}

func TestDownloadsFromTheNodeThatWroteTheArchive(t *testing.T) {
	e := newEnv(t, "orders", "users")
	a := e.archive("orders", "1", db2)
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a, Effect: func() { e.lead(db1) }})
	b := e.trigger("users", "2", db1)
	e.wantResults(e.run(context.Background()), "orders"+ok, "users"+ok)
	e.wantCalls(e.calls("trigger", "open", "delete"),
		"trigger:db-0:orders", "open:db-2:orders:"+a.FileName, "delete:db-2:orders:"+a.FileName,
		"trigger:db-1:users", "open:db-1:users:"+b.FileName, "delete:db-1:users:"+b.FileName)
}

func TestArchiveOnAnUnknownNodeIsReportedAsLeftThere(t *testing.T) {
	e := newEnv(t, "orders")
	e.trigger("orders", "1", "db-9")
	e.trigger("orders", "2", "db-9")
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail)
	if it := rep.Items[0]; it.LeftOnNode != "db-9" || !strings.Contains(it.Message, "db-9") {
		t.Fatalf("item %+v", it)
	}
	if got := e.calls("open", "delete"); len(got) != 0 {
		t.Fatalf("calls %v", got)
	}
}

func TestDigestMismatchIsNotUploadedAndIsRetriedOnce(t *testing.T) {
	e := newEnv(t, "orders")
	var want []string
	for _, stamp := range []string{"1", "2", "3"} {
		a := e.archive("orders", stamp, db0)
		a.SHA256 = strings.Repeat("0", 64)
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a})
		if stamp != "3" {
			want = append(want, "trigger:db-0:orders", "put:orders.zip", "delete:db-0:orders:"+a.FileName)
		}
	}
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail)
	e.wantCalls(e.calls("trigger", "put:orders", "delete"), want...)
	e.wantObjects("run.json")
	if len(e.store.Aborted()) != 2 || !strings.Contains(rep.Items[0].Message, "SHA-256") || rep.Items[0].SHA256 != "" {
		t.Fatalf("aborted %v, item %+v", e.store.Aborted(), rep.Items[0])
	}
}

func TestSecondAttemptSucceeds(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: errBoom})
	a := e.trigger("orders", "2", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	if it := rep.Items[0]; it.SHA256 != a.SHA256 || it.Message != "" {
		t.Fatalf("item %+v", it)
	}
}

func TestSizeMismatchIsNotUploaded(t *testing.T) {
	e := newEnv(t, "orders")
	for _, stamp := range []string{"1", "2"} {
		a := e.archive("orders", stamp, db0)
		a.Size++
		a.SHA256 = "" // the size check stands on its own
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a})
	}
	e.wantResults(e.run(context.Background()), "orders"+fail)
	e.wantObjects("run.json")
}

// shortBody is a client whose downloads end early without an error, after announcing the full size.
type shortBody struct{ arcade.Client }

func (c shortBody) OpenArchive(ctx context.Context, endpoint, db, file string) (io.ReadCloser, int64, error) {
	body, n, err := c.Client.OpenArchive(ctx, endpoint, db, file)
	if err != nil {
		return nil, 0, err
	}
	return io.NopCloser(io.LimitReader(body, n-1)), n, nil
}

func TestTruncatedDownloadWithoutADigestIsNotUploaded(t *testing.T) {
	e := newEnv(t, "orders")
	e.backup = shortBody{e.client}
	for _, stamp := range []string{"1", "2"} {
		a := e.archive("orders", stamp, db0)
		a.SHA256 = ""
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a})
	}
	e.wantResults(e.run(context.Background()), "orders"+fail)
	e.wantObjects("run.json")
	if len(e.store.Aborted()) != 2 {
		t.Fatalf("aborted %v", e.store.Aborted())
	}
}

func TestMissingServerDigestRecordsTheComputedOneAndSaysSo(t *testing.T) {
	e := newEnv(t, "orders")
	a := e.archive("orders", "1", db0)
	computed := a.SHA256
	a.SHA256 = ""
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: a})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	if it := rep.Items[0]; it.SHA256 != computed || !strings.Contains(it.Message, "no digest") {
		t.Fatalf("item %+v", it)
	}
	var info ArchiveInfo
	if err := e.store.GetJSON(context.Background(), runKey+"orders.json", &info); err != nil || info.SHA256 != computed {
		t.Fatalf("%+v, %v", info, err)
	}
}

func TestFailedManifestMakesTheDatabaseFailed(t *testing.T) {
	e := newEnv(t, "orders")
	e.trigger("orders", "1", db0)
	e.trigger("orders", "2", db0)
	e.store.failJSON["orders.json"] = []error{errBoom, errBoom}
	e.wantResults(e.run(context.Background()), "orders"+fail)
	if got := e.calls("delete"); len(got) != 2 {
		t.Fatalf("deletes %v", got)
	}
}

func TestArchiveIsDeletedAfterSuccessFailureAndSIGTERM(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		e := newEnv(t, "orders")
		a := e.trigger("orders", "1", db0)
		e.wantResults(e.run(context.Background()), "orders"+ok)
		e.wantCalls(e.calls("put:orders", "delete"), "put:orders.zip", "put:orders.json", "delete:db-0:orders:"+a.FileName)
	})
	t.Run("failed upload", func(t *testing.T) {
		e := newEnv(t, "orders")
		a, b := e.trigger("orders", "1", db0), e.trigger("orders", "2", db0)
		e.store.Fail(objectstore.MethodPutStream, errBoom)
		e.wantResults(e.run(context.Background()), "orders"+fail)
		e.wantCalls(e.calls("put:orders", "delete"),
			"put:orders.zip", "delete:db-0:orders:"+a.FileName, "put:orders.zip", "delete:db-0:orders:"+b.FileName)
	})
	t.Run("SIGTERM during the upload", func(t *testing.T) {
		e := newEnv(t, "orders", "users")
		a := e.trigger("orders", "1", db0)
		e.trigger("users", "2", db0)
		ctx, cancel := context.WithCancel(context.Background())
		e.backup = &ctxClient{Client: e.client}
		e.store.onCall = func(call string) {
			if call == "put:orders.zip" {
				cancel()
			}
		}
		rep := e.run(ctx)
		e.wantResults(rep, "orders"+fail, "users"+fail)
		e.wantCalls(e.calls("trigger", "put:orders", "delete"),
			"trigger:db-0:orders", "put:orders.zip", "delete:db-0:orders:"+a.FileName)
		for _, it := range rep.Items {
			if !strings.Contains(it.Message, "told to stop") || it.LeftOnNode != "" {
				t.Fatalf("item %+v", it)
			}
		}
	})
}

// ctxClient refuses calls on a finished context, as a real client does, and remembers the deadline of a delete.
type ctxClient struct {
	arcade.Client
	noDeadline bool
}

func (c *ctxClient) DeleteArchive(ctx context.Context, endpoint, db, file string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, has := ctx.Deadline(); !has {
		c.noDeadline = true
	}
	return c.Client.DeleteArchive(ctx, endpoint, db, file)
}

func (c *ctxClient) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.Client.Status(ctx, endpoint)
}

func (c *ctxClient) ListArchives(ctx context.Context, endpoint, db string) ([]arcade.Archive, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.Client.ListArchives(ctx, endpoint, db)
}

func TestDeleteIsBoundedByItsOwnTimeout(t *testing.T) {
	e := newEnv(t, "orders")
	e.trigger("orders", "1", db0)
	c := &ctxClient{Client: e.client}
	e.backup = c
	e.wantResults(e.run(context.Background()), "orders"+ok)
	if c.noDeadline {
		t.Fatal("the delete has no deadline")
	}
}

// SIGTERM while the server writes the archive: the answer is lost, so the worker looks once for what was left.
func TestSIGTERMDuringTheTrigger(t *testing.T) {
	for _, finished := range []bool{true, false} {
		t.Run(fmt.Sprintf("finished=%t", finished), func(t *testing.T) {
			e := newEnv(t, "orders")
			e.backup = &ctxClient{Client: e.client}
			old, a := e.archive("orders", "1", ""), e.archive("orders", "2", "")
			e.list(old)
			ctx, cancel := context.WithCancel(context.Background())
			e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: context.Canceled, Effect: func() {
				cancel()
				if finished {
					e.list(a, old)
				}
			}})
			rep := e.run(ctx)
			e.wantResults(rep, "orders"+fail)
			if finished {
				e.wantCalls(e.calls("trigger", "delete"), "trigger:db-0:orders", "delete:db-0:orders:"+a.FileName)
				if rep.Items[0].LeftOnNode != "" {
					t.Fatalf("item %+v", rep.Items[0])
				}
				return
			}
			e.wantCalls(e.calls("trigger", "delete"), "trigger:db-0:orders")
			if it := rep.Items[0]; it.LeftOnNode != db0 || !strings.Contains(it.Message, "may") {
				t.Fatalf("item %+v", it)
			}
		})
	}
}

// blockingBody is a download that stalls until the context of its own request ends.
type blockingBody struct {
	arcade.Client
	size   int64
	opened chan struct{}
}

type stalled struct{ ctx context.Context }

func (s stalled) Read([]byte) (int, error) { <-s.ctx.Done(); return 0, s.ctx.Err() }
func (s stalled) Close() error             { return nil }

func (c blockingBody) OpenArchive(ctx context.Context, _, _, _ string) (io.ReadCloser, int64, error) {
	close(c.opened)
	return stalled{ctx}, c.size, nil
}

func TestStalledDownloadEndsWithTheContext(t *testing.T) {
	e := newEnv(t, "orders")
	a := e.trigger("orders", "1", db0)
	opened := make(chan struct{})
	e.backup = blockingBody{e.client, a.Size, opened}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-opened; cancel() }()
	done := make(chan Report, 1)
	go func() { done <- e.run(ctx) }()
	select {
	case rep := <-done:
		e.wantResults(rep, "orders"+fail)
		e.wantCalls(e.calls("delete"), "delete:db-0:orders:"+a.FileName)
	case <-time.After(10 * time.Second):
		t.Fatal("the upload did not end with the context")
	}
}

func TestDeadlineIsNamedInTheReport(t *testing.T) {
	e := newEnv(t, "orders", "users")
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	rep := e.run(ctx)
	e.wantResults(rep, "orders"+fail, "users"+fail)
	if got := e.calls("trigger"); len(got) != 0 || !strings.Contains(rep.Items[1].Message, "time limit") {
		t.Fatalf("triggers %v, report %+v", got, rep)
	}
}

func TestFailedDeleteIsReportedNotFatal(t *testing.T) {
	e := newEnv(t, "orders")
	a := e.trigger("orders", "1", db0)
	e.client.Script("DeleteArchive:orders", arcade.FakeStep{Err: errBoom})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	it := rep.Items[0]
	if it.LeftOnNode != db0 || !strings.Contains(it.Message, a.FileName) || !strings.Contains(it.Message, "boom") || it.SHA256 == "" {
		t.Fatalf("item %+v", it)
	}
}

func TestLostConnectionAdoptsTheArchive(t *testing.T) {
	e := newEnv(t, "orders")
	old := e.archive("orders", "20261218-1", "")
	first, later := e.archive("orders", "20261219-1", ""), e.archive("orders", "20261219-2", "")
	byHand := arcade.Archive{FileName: "before-migration.zip", Size: 3}
	e.list(old)
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: fmt.Errorf("x: %w", arcade.ErrConnectionLost),
		Effect: func() { e.list(later, first, old, byHand) }})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	e.wantCalls(e.calls("list", "trigger", "open", "delete"),
		"list-archives:db-0:orders", "trigger:db-0:orders", "list-archives:db-0:orders",
		"open:db-0:orders:"+first.FileName, "delete:db-0:orders:"+first.FileName)
	if rep.Items[0].SHA256 != first.SHA256 {
		t.Fatalf("item %+v", rep.Items[0])
	}
}

// Taking over is no failed attempt: the adopted archive is bad, and a second attempt still follows.
func TestLostConnectionCostsNoAttempt(t *testing.T) {
	e := newEnv(t, "orders")
	bad := e.archive("orders", "1", "")
	bad.SHA256 = strings.Repeat("0", 64)
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() { e.list(bad) }})
	e.trigger("orders", "2", db0)
	e.wantResults(e.run(context.Background()), "orders"+ok)
}

func TestLostConnectionWithoutArchiveTriggersAgain(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost})
	a := e.trigger("orders", "1", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	const list, trigger = "list-archives:db-0:orders", "trigger:db-0:orders"
	e.wantCalls(e.calls("list", "trigger", "open", "delete"),
		list, trigger, list, trigger, list, "open:db-0:orders:"+a.FileName, "delete:db-0:orders:"+a.FileName)
	// The same node accepted a second trigger: the first backup is over, and it left nothing.
	if it := rep.Items[0]; it.LeftOnNode != "" || it.Message != "" {
		t.Fatalf("item %+v", it)
	}
}

// mayRemainOn checks that the item warns of an archive that may be on exactly these pods.
func mayRemainOn(t *testing.T, it Item, pods string) {
	t.Helper()
	if it.LeftOnNode != pods || !strings.Contains(it.Message, "may hold") {
		t.Fatalf("no warning of an archive on %s: %+v", pods, it)
	}
}

func TestTwoLostTriggersFailTheDatabaseAndTheNextOneHasItsTurn(t *testing.T) {
	e := newEnv(t, "orders", "users")
	for range 500 {
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost})
	}
	e.trigger("users", "1", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail, "users"+ok)
	e.wantCalls(e.calls("trigger"), "trigger:db-0:orders", "trigger:db-0:orders", "trigger:db-0:users")
	mayRemainOn(t, rep.Items[0], db0)
}

// A backup that takes the leader down loses its answer and changes the leader at once. It is not repeated on each new one.
func TestLostTriggersAreBoundedAcrossLeaderChanges(t *testing.T) {
	for name, c := range map[string]struct {
		leaders []string // the leader after each lost trigger
		second  string   // the pod that gets the second trigger
		left    string
	}{
		"a change after each":             {[]string{db1, db2, db0, db1}, db1, db0and1},
		"one change, after the second":    {[]string{db0, db2, db2, db2}, db0, db0},
		"back to the first after the two": {[]string{db1, db0, db1, db0}, db1, db0and1},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, "orders", "users")
			for _, next := range c.leaders {
				e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() { e.lead(next) }})
			}
			last := c.leaders[1]
			e.trigger("users", "1", last)
			rep := e.run(context.Background())
			e.wantCalls(e.calls("trigger"), "trigger:db-0:orders", "trigger:"+c.second+":orders", "trigger:"+last+":users")
			e.wantResults(rep, "orders"+fail, "users"+ok)
			mayRemainOn(t, rep.Items[0], c.left)
		})
	}
}

// Both triggers were lost on the same pod, and the cleanup warns of it twice: once is enough.
func TestAPodIsWarnedAboutOnce(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("ListArchives:orders", arcade.FakeStep{}, arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: errBoom},
		arcade.FakeStep{}, arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: errBoom})
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost}, arcade.FakeStep{Err: arcade.ErrConnectionLost})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail)
	e.wantCalls(e.calls("trigger"), "trigger:db-0:orders", "trigger:db-0:orders")
	mayRemainOn(t, rep.Items[0], db0)
	if n := strings.Count(rep.Items[0].Message, "may hold"); n != 1 {
		t.Fatalf("%d warnings: %s", n, rep.Items[0].Message)
	}
}

// The server says it wrote an archive, and the list does not show it.
func TestUnreadableAnswerWithoutAnArchiveWarns(t *testing.T) {
	for _, lostBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("lostBefore=%t", lostBefore), func(t *testing.T) {
			e := newEnv(t, "orders")
			if lostBefore {
				e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost})
			}
			e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrUnreadableAnswer})
			want := "orders" + fail
			if !lostBefore {
				e.trigger("orders", "2", db0)
				want = "orders" + ok
			}
			rep := e.run(context.Background())
			e.wantResults(rep, want)
			mayRemainOn(t, rep.Items[0], db0)
		})
	}
}

func TestWaitingForARunningOperationSpendsNoAttempt(t *testing.T) {
	e := newEnv(t, "orders")
	for range 20 {
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrInProgress})
	}
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: arcade.ErrInProgress})
	e.trigger("orders", "1", db0)
	e.wantResults(e.run(context.Background()), "orders"+ok)
}

func TestTwoLostTriggersAndTheirArchives(t *testing.T) {
	for _, visible := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d visible", visible), func(t *testing.T) {
			e := newEnv(t, "orders")
			first, second := e.archive("orders", "1", ""), e.archive("orders", "2", "")
			e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost},
				arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() { e.list([]arcade.Archive{first, second}[:visible]...) }})
			rep := e.run(context.Background())
			e.wantResults(rep, "orders"+ok)
			if rep.Items[0].SHA256 != first.SHA256 {
				t.Fatalf("item %+v", rep.Items[0])
			}
			if visible == 1 {
				e.wantCalls(e.calls("open", "delete"), "open:db-0:orders:"+first.FileName, "delete:db-0:orders:"+first.FileName)
				mayRemainOn(t, rep.Items[0], db0)
				return
			}
			e.wantCalls(e.calls("open", "delete"), "delete:db-0:orders:"+second.FileName,
				"open:db-0:orders:"+first.FileName, "delete:db-0:orders:"+first.FileName)
			if it := rep.Items[0]; it.LeftOnNode != "" || it.Message != "" {
				t.Fatalf("item %+v", it)
			}
		})
	}
}

// A refused connection or a server error says nothing about the backup that was lost before it.
func TestPlainErrorAfterALostTriggerStillWarns(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost}, arcade.FakeStep{Err: errBoom})
	e.trigger("orders", "3", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail)
	e.wantCalls(e.calls("trigger"), "trigger:db-0:orders", "trigger:db-0:orders")
	mayRemainOn(t, rep.Items[0], db0)
}

// SIGTERM after two lost triggers, with one archive there: it is deleted, and the other may still come.
func TestCleanupOfTwoLostTriggersWarnsWhenItFindsOne(t *testing.T) {
	e := newEnv(t, "orders")
	e.backup = &ctxClient{Client: e.client}
	first := e.archive("orders", "1", "")
	ctx, cancel := context.WithCancel(context.Background())
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost},
		arcade.FakeStep{Err: context.Canceled, Effect: func() { cancel(); e.list(first) }})
	rep := e.run(ctx)
	e.wantResults(rep, "orders"+fail)
	e.wantCalls(e.calls("delete"), "delete:db-0:orders:"+first.FileName)
	mayRemainOn(t, rep.Items[0], db0)
}

// An archive written by another node proves nothing about the node that was asked first.
func TestAnswerFromAnotherNodeDoesNotSettleTheLostTrigger(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost})
	e.trigger("orders", "1", db2)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	mayRemainOn(t, rep.Items[0], db0)
}

func TestUnreadableAnswerDeletesTheArchiveAndSpendsAnAttempt(t *testing.T) {
	e := newEnv(t, "orders")
	a := e.archive("orders", "1", "")
	e.client.Script("TriggerBackup:orders",
		arcade.FakeStep{Err: fmt.Errorf("x: %w", arcade.ErrUnreadableAnswer), Effect: func() { e.list(a) }})
	b := e.trigger("orders", "2", db0)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	e.wantCalls(e.calls("trigger", "open", "delete"), "trigger:db-0:orders", "delete:db-0:orders:"+a.FileName,
		"trigger:db-0:orders", "open:db-0:orders:"+b.FileName, "delete:db-0:orders:"+b.FileName)
	if rep.Items[0].LeftOnNode != "" {
		t.Fatalf("item %+v", rep.Items[0])
	}
}

func TestLeftOnNodeNamesEveryPodOnce(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() { e.lead(db1) }})
	e.trigger("orders", "1", db1)
	e.client.Script("DeleteArchive:orders", arcade.FakeStep{Err: errBoom})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	mayRemainOn(t, rep.Items[0], db0and1)

	e = newEnv(t, "orders")
	e.trigger("orders", "1", db0)
	e.trigger("orders", "2", db0)
	e.store.Fail(objectstore.MethodPutStream, errBoom)
	e.client.Script("DeleteArchive:orders", arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: errBoom})
	if it := e.run(context.Background()).Items[0]; it.LeftOnNode != db0 {
		t.Fatalf("item %+v", it)
	}
}

// slowStatus is a cluster in which asking the members takes time.
type slowStatus struct {
	arcade.Client
	e *env
}

func (c slowStatus) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	if endpoint == db0 {
		c.e.pass(time.Minute)
	}
	return c.Client.Status(ctx, endpoint)
}

func TestWaitForALeaderCountsTheTimeOfTheQuestions(t *testing.T) {
	e := newEnv(t, "orders")
	e.lead("")
	e.backup = slowStatus{e.client, e}
	start := e.now()
	e.wantResults(e.run(context.Background()), "orders"+fail)
	if took := e.now().Sub(start); took < leaderWait || took > leaderWait+2*time.Minute {
		t.Fatalf("gave up after %s, the bound is %s", took, leaderWait)
	}
}

func TestDeadlineStopsTheRunAndCleansUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, "orders", "users")
		a := e.trigger("orders", "1", db0)
		e.trigger("users", "1", db0)
		e.backup = blockingBody{&ctxClient{Client: e.client}, a.Size, make(chan struct{})}
		e.cfg.Deadline = time.Now().Add(time.Hour)
		ctx, cancel := e.cfg.bound(context.Background())
		defer cancel()
		rep := e.run(ctx) // the download stalls, and only the deadline ends it
		e.wantResults(rep, "orders"+fail, "users"+fail)
		e.wantCalls(e.calls("trigger", "delete"), "trigger:db-0:orders", "delete:db-0:orders:"+a.FileName)
		for _, it := range rep.Items {
			if !strings.Contains(it.Message, "time limit") || it.LeftOnNode != "" {
				t.Fatalf("item %+v", it)
			}
		}
	})
}

func TestLostConnectionWaitsForTheRunningBackup(t *testing.T) {
	e := newEnv(t, "orders")
	a := e.archive("orders", "1", "")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost},
		arcade.FakeStep{Err: arcade.ErrInProgress}, arcade.FakeStep{Err: arcade.ErrInProgress, Effect: func() { e.list(a) }})
	e.wantResults(e.run(context.Background()), "orders"+ok)
	const list, trigger = "list-archives:db-0:orders", "trigger:db-0:orders"
	e.wantCalls(e.calls("list", "trigger", "open", "delete"),
		list, trigger, list, trigger, list, trigger, list, "open:db-0:orders:"+a.FileName, "delete:db-0:orders:"+a.FileName)
	if e.waits < 3 {
		t.Fatalf("%d waits", e.waits)
	}
}

// The first backup finished between the look and the second trigger: both archives are this worker's.
func TestArchiveOfTheLostTriggerIsDeletedWhenTheSecondOneAnswers(t *testing.T) {
	e := newEnv(t, "orders")
	first, second := e.archive("orders", "1", db0), e.archive("orders", "2", db0)
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost},
		arcade.FakeStep{Archive: second, Effect: func() { e.list(second, first) }})
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	e.wantCalls(e.calls("open", "delete"), "delete:db-0:orders:"+first.FileName,
		"open:db-0:orders:"+second.FileName, "delete:db-0:orders:"+second.FileName)
	if rep.Items[0].LeftOnNode != "" {
		t.Fatalf("item %+v", rep.Items[0])
	}
}

// The list comes from the leader. After a change it is another node's directory, and its old archives are not new ones.
func TestLeaderChangeAfterALostTriggerNeverAdoptsAnOldArchive(t *testing.T) {
	e := newEnv(t, "orders")
	stale := e.archive("orders", "20260101-1", "")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() {
		e.lead(db1)
		e.list(stale)
	}})
	a := e.trigger("orders", "20261219-1", db1)
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+ok)
	e.wantCalls(e.calls("trigger", "open", "delete"),
		"trigger:db-0:orders", "trigger:db-1:orders", "open:db-1:orders:"+a.FileName, "delete:db-1:orders:"+a.FileName)
	if it := rep.Items[0]; it.LeftOnNode != db0 || !strings.Contains(it.Message, "may") {
		t.Fatalf("the archive that may be on the old leader is not reported: %+v", it)
	}
}

// The leader moves while its directory is read: the list is thrown away, whichever node it came from.
func TestListReadDuringALeaderChangeIsDiscarded(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("ListArchives:orders", arcade.FakeStep{Effect: func() { e.lead(db1) }})
	a := e.trigger("orders", "1", db1)
	e.wantResults(e.run(context.Background()), "orders"+ok)
	e.wantCalls(e.calls("list", "trigger", "open"), "list-archives:db-0:orders", "list-archives:db-1:orders",
		"trigger:db-1:orders", "open:db-1:orders:"+a.FileName)
}

func TestNoTriggerWhenTheArchivesCannotBeListed(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Script("ListArchives:orders", arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: errBoom})
	e.wantResults(e.run(context.Background()), "orders"+fail)
	if got := e.calls("trigger"); len(got) != 0 {
		t.Fatalf("triggers %v", got)
	}
}

func TestBackupOfSomeoneElseIsWaitedForAndNotTaken(t *testing.T) {
	e := newEnv(t, "orders")
	theirs := e.archive("orders", "1", "")
	e.client.Script("TriggerBackup:orders", arcade.FakeStep{Err: arcade.ErrInProgress, Effect: func() { e.list(theirs) }})
	mine := e.trigger("orders", "2", db0)
	e.wantResults(e.run(context.Background()), "orders"+ok)
	e.wantCalls(e.calls("trigger", "open", "delete"), "trigger:db-0:orders", "trigger:db-0:orders",
		"open:db-0:orders:"+mine.FileName, "delete:db-0:orders:"+mine.FileName)
}

func TestUndescribedArchiveIsDeletedAndCountsAsAnAttempt(t *testing.T) {
	e := newEnv(t, "orders")
	for _, f := range []string{"a.zip", "b.zip"} {
		e.client.Script("TriggerBackup:orders", arcade.FakeStep{Archive: arcade.Archive{FileName: f, Server: db0}, Err: arcade.ErrArchiveNotDescribed})
	}
	e.wantResults(e.run(context.Background()), "orders"+fail)
	e.wantCalls(e.calls("trigger", "open", "delete"),
		"trigger:db-0:orders", "delete:db-0:orders:a.zip", "trigger:db-0:orders", "delete:db-0:orders:b.zip")
}

func TestLeaderIsWaitedFor(t *testing.T) {
	e := newEnv(t, "orders")
	e.lead("")
	e.onWait = func(n int) {
		if n == 3 {
			e.lead(db2)
		}
	}
	a := e.trigger("orders", "1", db2)
	e.wantResults(e.run(context.Background()), "orders"+ok)
	e.wantCalls(e.calls("trigger", "open"), "trigger:db-2:orders", "open:db-2:orders:"+a.FileName)
}

func TestNoLeaderEndsWithinTheBoundedWait(t *testing.T) {
	e := newEnv(t, "orders", "users")
	e.lead("")
	rep := e.run(context.Background())
	e.wantResults(rep, "orders"+fail, "users"+fail)
	if !strings.Contains(rep.Items[0].Message, "leader") || len(e.calls()) != 0 {
		t.Fatalf("calls %v, report %+v", e.calls(), rep)
	}
}

func TestTwoClaimantsAreNoLeader(t *testing.T) {
	e := newEnv(t, "orders")
	e.client.Members[db1].IsLeader = true
	e.onWait = func(int) { e.lead(db1) }
	e.trigger("orders", "1", db1)
	e.wantResults(e.run(context.Background()), "orders"+ok)
	e.wantCalls(e.calls("trigger"), "trigger:db-1:orders")
}

func TestOneFailedDatabaseDoesNotStopTheOthers(t *testing.T) {
	e := newEnv(t, "a", "gone", "z")
	e.trigger("a", "1", db0)
	e.client.Script("TriggerBackup:gone", arcade.FakeStep{Err: arcade.ErrNotFound}, arcade.FakeStep{Err: arcade.ErrNotFound})
	e.trigger("z", "1", db0)
	e.wantResults(e.run(context.Background()), "a"+ok, "gone"+fail, "z"+ok)
	e.wantCalls(e.calls("trigger"), "trigger:db-0:a", "trigger:db-0:gone", "trigger:db-0:gone", "trigger:db-0:z")
	e.wantObjects("run.json", "a.zip", "a.json", "z.zip", "z.json")
}
