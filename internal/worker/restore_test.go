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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
)

const (
	restoreOrders = "Restore:orders"
	stillFinish   = "may still finish"
	copied        = "copy"
	// db3 and db4 are members beyond the three of every env.
	db3 = "db-3"
	db4 = "db-4"
)

var errExists = fmt.Errorf("restore database orders: %w", arcade.ErrDatabaseExists)

// stored puts the archive of db and its description into the bucket.
func (e *env) stored(dbs ...string) {
	e.t.Helper()
	for _, db := range dbs {
		e.archiveOnly(db)
		e.describe(db, int64(len(db)))
	}
}

// archiveOnly stores an archive whose content is the name of the database.
func (e *env) archiveOnly(db string) {
	e.t.Helper()
	if err := e.store.Fake.PutStream(context.Background(), e.cfg.Location.key(db, ".zip"), strings.NewReader(db), -1, nil); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) describe(db string, size int64) {
	e.t.Helper()
	if err := e.store.Fake.PutJSON(context.Background(), e.cfg.Location.key(db, ".json"), ArchiveInfo{Size: size, SHA256: sha64}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) manifest(dbs ...string) {
	e.t.Helper()
	if err := e.store.Fake.PutJSON(context.Background(), e.cfg.Location.manifestKey(), Manifest{Databases: dbs}); err != nil {
		e.t.Fatal(err)
	}
}

// newRestoreEnv is an env whose configuration restores the databases under their own names.
func newRestoreEnv(t *testing.T, databases ...string) *env {
	t.Helper()
	e := newEnv(t, databases...)
	e.cfg.Mode, e.cfg.BackupName = ModeRestore, ""
	e.cfg.Location = Location{Prefix: strings.TrimSuffix(runKey, "/")}
	e.cfg.Targets = databases
	for _, pod := range []string{db0, db1, db2} {
		e.client.Versions[pod] = oldServer
	}
	e.configuration(db0, db1, db2)
	return e
}

// configuration sets the members of the cluster as every node sees them. A pod that did not exist is added, also to the
// members the worker knows.
func (e *env) configuration(pods ...string) {
	e.client.Lock()
	defer e.client.Unlock()
	peers := make([]arcade.Peer, 0, len(pods))
	for _, pod := range pods {
		peers = append(peers, arcade.Peer{ID: "peer-" + pod})
		if e.client.Members[pod] == nil {
			e.client.Members[pod] = &arcade.Member{PeerID: "peer-" + pod, LeaderID: "peer-" + db0}
			e.cfg.Members[pod] = pod
		}
	}
	for _, m := range e.client.Members {
		m.Peers = peers
	}
}

// listedBy makes exactly these pods list the database "orders".
func (e *env) listedBy(pods ...string) {
	e.client.Lock()
	defer e.client.Unlock()
	clear(e.client.Databases)
	for _, pod := range pods {
		e.client.Databases[pod] = []string{"orders"}
	}
}

// runs makes an operation on "orders" run on the pod, ends ends it.
func (e *env) runs(pod string) {
	e.client.Lock()
	defer e.client.Unlock()
	e.client.Operations[pod+"/orders"] = []string{"restore database"}
}

func (e *env) ends(pod string) {
	e.client.Lock()
	defer e.client.Unlock()
	delete(e.client.Operations, pod+"/orders")
}

// loses makes the answer to the next restore command of "orders" get lost, after effect.
func (e *env) loses(effect func()) {
	e.client.Script(restoreOrders, arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: effect})
}

// newWholeEnv is an env that restores the whole backup of the databases.
func newWholeEnv(t *testing.T, databases ...string) *env {
	t.Helper()
	e := newRestoreEnv(t)
	e.cfg.Databases, e.cfg.Targets, e.cfg.Whole = nil, nil, true
	e.manifest(databases...)
	return e
}

func (e *env) restore(ctx context.Context) Report {
	e.t.Helper()
	return RunRestore(ctx, e.cfg, e.deps())
}

// leaderHas sets what db0 lists, which leads at the start of a test.
func (e *env) leaderHas(dbs ...string) {
	e.client.Lock()
	defer e.client.Unlock()
	e.client.Databases[db0] = dbs
}

func (e *env) wantItems(rep Report, total int, want ...string) {
	e.t.Helper()
	got := make([]string, 0, len(rep.Items))
	for _, it := range rep.Items {
		got = append(got, it.Name+"="+it.Result)
		if it.Result != v1alpha1.ResultSucceeded && it.Message == "" {
			e.t.Fatalf("%s failed without a reason", it.Name)
		}
	}
	if !slices.Equal(got, want) || rep.Total != total || rep.Refused != "" {
		e.t.Fatalf("results %v, want %v of %d: %+v", got, want, total, rep)
	}
}

func (e *env) wantMessage(rep Report, parts ...string) {
	e.t.Helper()
	for _, part := range parts {
		if !strings.Contains(rep.Items[0].Message, part) {
			e.t.Fatalf("message %q lacks %q", rep.Items[0].Message, part)
		}
	}
}

func (e *env) wantRefused(rep Report, parts ...string) {
	e.t.Helper()
	if len(rep.Items) != 0 || rep.Refused == "" {
		e.t.Fatalf("not refused: %+v", rep)
	}
	for _, part := range parts {
		if !strings.Contains(rep.Refused, part) {
			e.t.Fatalf("%q lacks %q", rep.Refused, part)
		}
	}
	if got := e.calls("restore", "presign"); len(got) != 0 {
		e.t.Fatalf("calls %v", got)
	}
}

func TestRestoreOrder(t *testing.T) {
	e := newRestoreEnv(t, "orders", "a b+%é")
	e.cfg.Targets = []string{e.cfg.Databases[0], copied}
	e.stored("orders", "a b+%é")
	rep := e.restore(context.Background())
	e.wantItems(rep, 2, "orders"+ok, copied+ok)
	e.wantCalls(e.calls("databases", "presign", "restore"),
		"databases:db-0", "presign:orders.zip", "restore:db-0:orders",
		"databases:db-0", "presign:a%20b%2B%25%C3%A9.zip", "restore:db-0:copy")
	if it := rep.Items[0]; it.Size != 6 || it.SHA256 != sha64 || it.Message != "" {
		t.Fatalf("item %+v", it)
	}
	if got := e.calls("version"); len(got) != 0 {
		t.Fatalf("the operator has checked the version: %v", got)
	}
}

func TestWholeRestoreTakesTheOrderOfRunJSON(t *testing.T) {
	e := newWholeEnv(t, "c", "a", "b")
	e.cfg.Limit = 2
	e.stored("a", "b", "c")
	rep := e.restore(context.Background())
	e.wantItems(rep, 3, "c"+ok, "a"+ok)

	e.cfg.Databases, e.cfg.Offset, e.cfg.Total, e.cfg.Digest = []string{"c", "a"}, 2, 3, rep.Digest
	e.wantItems(e.restore(context.Background()), 3, "b"+ok)
}

func TestWholeRestoreRefusesAnIncompleteBackup(t *testing.T) {
	e := newWholeEnv(t, "orders", "users", "carts")
	e.cfg.Limit = 1 // a database of a later Job counts too
	e.stored("orders")
	e.archiveOnly("users")
	e.describe("carts", 5)
	rep := e.restore(context.Background())
	e.wantRefused(rep, "incomplete", "2 of 3", "users", "carts")
	if strings.Contains(rep.Refused, "orders") {
		t.Fatalf("%q names a database that is complete", rep.Refused)
	}
}

func TestExplicitListRestoresFromAnIncompleteBackup(t *testing.T) {
	e := newRestoreEnv(t, "orders", "users", "carts")
	e.manifest("orders", "users", "carts")
	e.stored("orders")
	e.archiveOnly("users")
	rep := e.restore(context.Background())
	e.wantItems(rep, 3, "orders"+ok, "users"+ok, "carts"+fail)
	if it := rep.Items[1]; !strings.Contains(it.Message, "not compared") || it.Size != 5 {
		t.Fatalf("item %+v", it)
	}
	if !strings.Contains(rep.Items[2].Message, "no archive") {
		t.Fatalf("item %+v", rep.Items[2])
	}
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:users")
}

func TestSourceWithoutRunJSONNeedsAList(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)

	e = newRestoreEnv(t)
	e.cfg.Whole = true
	e.stored("orders")
	e.wantRefused(e.restore(context.Background()), "run.json", "spec.databases")
}

func TestRunJSONIsNotTrusted(t *testing.T) {
	many := make([]string, 20000)
	for i := range many {
		many[i] = fmt.Sprintf("db%05d", i)
	}
	for name, c := range map[string]struct {
		databases []string
		want      string
	}{
		"no database":     {nil, "names no"},
		"an empty name":   {[]string{"a", ""}, "empty"},
		"a long name":     {[]string{"a", strings.Repeat("é", 128)}, "255 bytes"},
		"a name twice":    {[]string{"a", "b", "a"}, "twice"},
		"too many":        {many, "too many"},
		"a huge document": {append(many, strings.Repeat("x", objectstore.MaxJSON)), "larger than"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newWholeEnv(t, c.databases...)
			e.stored("a", "b")
			e.wantRefused(e.restore(context.Background()), c.want)
		})
	}
	t.Run("not JSON", func(t *testing.T) {
		e := newWholeEnv(t)
		if err := e.store.Fake.PutStream(context.Background(), runKey+"run.json", strings.NewReader("<html>"), -1, nil); err != nil {
			t.Fatal(err)
		}
		e.wantRefused(e.restore(context.Background()), "run.json")
	})
}

// A backup of as many databases as a cluster can reasonably hold is not refused.
func TestThousandDatabasesFitTheStatus(t *testing.T) {
	names := make([]string, 1000)
	for i := range names {
		names[i] = fmt.Sprintf("tenant-%026d", i)
	}
	e := newWholeEnv(t, names...)
	e.stored(names...)
	rep := e.restore(context.Background())
	if rep.Refused != "" || rep.Total != 1000 || len(rep.Items) != MaxDatabases {
		t.Fatalf("report %+v", rep)
	}
}

func TestLaterJobRefusesARunJSONThatChanged(t *testing.T) {
	for name, now := range map[string][]string{
		"another number": {"a", "b", "c", "d"}, "another order": {"b", "a", "c"}, "another later name": {"a", "b", "d"},
	} {
		e := newWholeEnv(t, "a", "b", "c")
		e.stored("a", "b", "c", "d")
		e.cfg.Limit = 2
		rep := e.restore(context.Background())
		e.wantItems(rep, 3, "a"+ok, "b"+ok)
		e.manifest(now...)
		e.cfg.Databases, e.cfg.Offset, e.cfg.Total, e.cfg.Digest = []string{"a", "b"}, 2, 3, rep.Digest
		rep = e.restore(context.Background())
		if len(rep.Items) != 0 || !strings.Contains(rep.Refused, "changed") {
			t.Fatalf("%s: %+v", name, rep)
		}
	}
}

func TestExistingTargetFailsBeforeRestore(t *testing.T) {
	e := newRestoreEnv(t, "orders", "users")
	e.stored("orders", "users")
	e.leaderHas("orders")
	rep := e.restore(context.Background())
	e.wantItems(rep, 2, "orders"+fail, "users"+ok)
	e.wantMessage(rep, "exists", "targetName")
	e.wantCalls(e.calls("restore", "presign"), "presign:users.zip", "restore:db-0:users")
}

func TestTargetWithASpaceFailsWithAdvice(t *testing.T) {
	e := newRestoreEnv(t, "my db", "users")
	e.stored("my db", "users")
	rep := e.restore(context.Background())
	e.wantItems(rep, 2, "my db"+fail, "users"+ok)
	e.wantMessage(rep, "space", "targetName")
	e.wantCalls(e.calls("restore", "presign"), "presign:users.zip", "restore:db-0:users")
}

func TestSizeMismatchIsNotRestored(t *testing.T) {
	for _, whole := range []bool{false, true} {
		e := newRestoreEnv(t, "orders")
		if whole {
			e = newWholeEnv(t, "orders")
		}
		e.archiveOnly("orders")
		e.describe("orders", 7)
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, "6 bytes", "7")
		if got := e.calls("restore", "presign"); len(got) != 0 {
			t.Fatalf("calls %v", got)
		}
	}
}

// The digest comes from the bucket: one that is none must not crowd the results out of the report.
func TestDescriptionWithAStrangeDigest(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.archiveOnly("orders")
	if err := e.store.Fake.PutJSON(context.Background(), runKey+"orders.json", ArchiveInfo{Size: 6, SHA256: strings.Repeat("f", 9000)}); err != nil {
		t.Fatal(err)
	}
	rep := decode(t, e.restore(context.Background()))
	e.wantItems(rep, 1, "orders"+ok)
	if rep.Items[0].SHA256 != "" {
		t.Fatalf("item %+v", rep.Items[0])
	}
}

// The leader lists the database before it is replicated, a follower only once the cluster has committed it.
func TestLostConnectionIsSuccessWhenTheTargetAppears(t *testing.T) {
	for _, after := range []int{0, 3} {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.loses(func() {
			e.listedBy(db0)
			if after == 0 {
				e.listedBy(db0, db2)
			}
		})
		e.onWait = func(n int) {
			if n == after {
				e.listedBy(db0, db2)
			}
		}
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+ok)
		e.wantCalls(e.calls("restore"), "restore:db-0:orders")
		if rep.Items[0].Size != 6 || strings.Contains(rep.Items[0].Message, stillFinish) {
			t.Fatalf("item %+v", rep.Items[0])
		}
		if e.waits != after {
			t.Fatalf("waited %d times, a majority had it after %d", e.waits, after)
		}
	}
}

// The server drops the restored database again when it cannot replicate it.
func TestTargetThatVanishesFromTheLeaderIsRestoredAgain(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.loses(func() { e.listedBy(db0) })
	e.onWait = func(n int) {
		if got := e.calls("restore"); n <= 5 && len(got) != 1 {
			t.Errorf("%v while the leader lists the target", got)
		}
		if n == 5 {
			e.listedBy()
		}
	}
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")

	e = newRestoreEnv(t, "orders")
	e.stored("orders")
	e.loses(func() { e.listedBy(db0) })
	e.loses(nil)
	e.onWait = func(n int) {
		if n == 5 {
			e.listedBy()
		}
	}
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, stillFinish)
}

func TestTargetOnlyTheLeaderListsIsNotASuccess(t *testing.T) {
	const want = "exists on the leader, not confirmed on a majority of the members"
	// after is how long the leader takes to list it. Late means after the first wait: a second command is due then.
	for _, after := range []time.Duration{0, lostWait / 2, lostWait} {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		start := e.now()
		e.loses(func() {
			if after == 0 {
				e.listedBy(db0)
			}
		})
		e.onWait = func(int) {
			if after > 0 && e.now().Sub(start) >= after {
				e.listedBy(db0)
			}
		}
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, want, stillFinish)
		e.wantCalls(e.calls("restore"), "restore:db-0:orders")
		if waited := e.now().Sub(start); waited < runningWait || waited > runningWait+time.Minute {
			t.Fatalf("waited %s", waited)
		}
	}
}

// The followers list a big database only after they have downloaded it, which can take longer than the wait for a target
// that the leader does not have.
func TestFollowersHaveLongerThanTheLeaderToListTheTarget(t *testing.T) {
	// slow is an env whose leader lists the target at once, and whose followers do what then says after half an hour.
	slow := func(then func(e *env)) *env {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.loses(func() { e.listedBy(db0) })
		start := e.now()
		e.onWait = func(int) {
			waited := e.now().Sub(start)
			if got := e.calls("restore"); waited < 3*lostWait && len(got) != 1 {
				t.Errorf("%v while the leader lists the target", got)
			}
			if waited >= 3*lostWait {
				then(e)
			}
		}
		return e
	}

	e := slow(func(e *env) { e.listedBy(db0, db2) })
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders")

	// The leader drops it after all.
	e = slow(func(e *env) { e.listedBy() })
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")

	// The end of the run ends the wait.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e = slow(func(*env) { cancel() })
	start := e.now()
	rep := e.restore(ctx)
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, stillFinish)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders")
	if waited := e.now().Sub(start); waited > 3*lostWait+time.Minute {
		t.Fatalf("waited %s, the run ended after %s", waited, 3*lostWait)
	}
}

// With arcadedb.ha.quorum=all the entry can be on a majority and the leader drops its copy all the same, because one
// follower did not answer in time. Only the end of the operation on the leader decides.
func TestMajorityIsNoProofWhileTheRestoreRuns(t *testing.T) {
	for name, listing := range map[string][]string{"a majority": {db0, db1}, "every member": {db0, db1, db2}} {
		t.Run(name, func(t *testing.T) {
			running := func() *env {
				e := newRestoreEnv(t, "orders")
				e.stored("orders")
				e.runs(db0)
				e.loses(func() { e.listedBy(listing...) })
				return e
			}
			// ends is the end of the operation, after which these pods list the target.
			ends := func(e *env, pods ...string) {
				e.listedBy(pods...)
				e.ends(db0)
			}

			e := running()
			e.loses(nil)
			e.onWait = func(n int) {
				if n == 4 {
					ends(e, db1)
				}
			}
			rep := e.restore(context.Background())
			e.wantItems(rep, 1, "orders"+fail)
			e.wantMessage(rep, stillFinish)
			e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")

			// The drop comes between the first look at the leader and the question whether the operation runs.
			e = running()
			e.loses(nil)
			e.client.OnCall = func(call string) {
				if strings.HasPrefix(call, "operations:") {
					ends(e, db1, db2)
				}
			}
			e.wantItems(e.restore(context.Background()), 1, "orders"+fail)
			e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")

			e = running()
			e.onWait = func(n int) {
				if n == 4 {
					ends(e, listing...)
				}
			}
			e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
			e.wantCalls(e.calls("restore"), "restore:db-0:orders")
			if e.waits != 4 {
				t.Fatalf("waited %d times, the restore ended after 4", e.waits)
			}
		})
	}
}

// The worker can know ordinals that do not exist, and not know members that were added since. The leader knows.
func TestMajorityIsOfTheMembersOfTheCluster(t *testing.T) {
	for name, c := range map[string]struct {
		members, listing []string
		// removed are peers the leader knows from its start only; unknown ones are not in the configuration of the worker.
		removed, unknown []string
		want             string
	}{
		"two of three, with two more ordinals that are none": {[]string{db0, db1, db2}, []string{db0, db1}, []string{db3, db4}, nil, ok},
		"two of three and an ordinal without a server":       {[]string{db0, db1, db3}, []string{db0, db1}, nil, nil, ok},
		"two of five that exist":                             {[]string{db0, db1, db2, db3, db4}, []string{db0, db1}, nil, nil, fail},
		"three of five":                                      {[]string{db0, db1, db2, db3, db4}, []string{db0, db1, db4}, nil, nil, ok},
		"two of five, two of them unknown":                   {[]string{db0, db1, db2, db3, db4}, []string{db0, db1}, nil, []string{db3, db4}, fail},
		"half is no majority":                                {[]string{db0, db1, db2, db3}, []string{db0, db1}, nil, nil, fail},
		"a pod that is no member does not count":             {[]string{db0, db1, db2}, []string{db0, db3}, []string{db3}, nil, fail},
		"a leader that does not list its peers":              {nil, []string{db0, db1, db2}, nil, nil, fail},
	} {
		t.Run(name, func(t *testing.T) {
			e := newRestoreEnv(t, "orders")
			e.configuration(append(slices.Clone(c.members), c.removed...)...)
			e.client.Lock()
			for _, m := range e.client.Members {
				for i := range m.Peers {
					m.Peers[i].Removed = i >= len(c.members)
				}
			}
			if len(c.members) == 3 && c.members[2] == db3 {
				delete(e.client.Members, db2)
			}
			e.client.Unlock()
			for _, pod := range c.unknown {
				delete(e.cfg.Members, pod)
			}
			e.stored("orders")
			e.loses(func() { e.listedBy(c.listing...) })
			e.wantItems(e.restore(context.Background()), 1, "orders"+c.want)
			e.wantCalls(e.calls("restore"), "restore:db-0:orders")
		})
	}
}

// The leader can have the target from the snapshot of an old leader, which is still at work on it and can drop it.
func TestMemberAtWorkOnTheTargetDoesNotCount(t *testing.T) {
	const unconfirmedText, runsText = "not confirmed on a majority of the members", "an operation on it still runs on "
	atWork := func() *env {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.runs(db1)
		e.loses(func() { e.listedBy(db0, db1) })
		return e
	}
	fails := func(e *env, want, not string) {
		t.Helper()
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, want, stillFinish)
		if strings.Contains(rep.Items[0].Message, not) {
			t.Fatalf("message %q", rep.Items[0].Message)
		}
		e.wantCalls(e.calls("restore"), "restore:db-0:orders")
	}

	// It drops its copy, and then its operation ends.
	e := atWork()
	e.onWait = func(n int) {
		if n == 4 {
			e.listedBy(db0)
			e.ends(db1)
		}
	}
	fails(e, unconfirmedText, runsText)

	// The same between the question about the operation and the one about the databases.
	e = atWork()
	e.ends(db1)
	e.client.OnCall = func(call string) {
		if strings.HasPrefix(call, "operations:db-1") {
			e.listedBy(db0)
		}
	}
	fails(e, unconfirmedText, runsText)

	// It does not say whether an operation runs, but lists its databases.
	e = atWork()
	e.client.OnCall = func(call string) {
		e.client.Lock()
		defer e.client.Unlock()
		switch {
		case strings.HasPrefix(call, "operations:db-1"):
			e.client.Errors[db1] = errBoom
		case strings.HasPrefix(call, "databases:db-1"):
			delete(e.client.Errors, db1)
		}
	}
	fails(e, unconfirmedText, runsText)

	// It never ends.
	fails(atWork(), runsText+db1, unconfirmedText)

	// It ends, and the member still has the target.
	e = atWork()
	e.onWait = func(n int) {
		if n == 4 {
			e.ends(db1)
		}
	}
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders")
	if e.waits != 4 {
		t.Fatalf("waited %d times, the operation ended after 4", e.waits)
	}
}

// A single member commits on its own, and drops the database if that fails: the restore must have ended.
func TestOneMemberConfirmsWhenNothingRunsAnyMore(t *testing.T) {
	single := func() *env {
		e := newRestoreEnv(t, "orders")
		e.configuration(db0)
		e.stored("orders")
		e.runs(db0)
		e.loses(func() { e.listedBy(db0) })
		return e
	}

	e := single()
	e.onWait = func(n int) {
		if n == 4 {
			e.ends(db0)
		}
	}
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	if e.waits != 4 {
		t.Fatalf("waited %d times", e.waits)
	}
	calls := e.calls("databases", "operations", "restore")
	e.wantCalls(calls[len(calls)-3:], "databases:db-0", "operations:db-0:orders", "databases:db-0")

	e = single()
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, "exists on the leader, and an operation on it still runs on db-0", stillFinish)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders")

	// The database is dropped between the first look and the end of the operation.
	e = single()
	e.client.OnCall = func(call string) {
		if strings.HasPrefix(call, "operations:") {
			e.ends(db0)
			e.listedBy()
		}
	}
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")
}

func TestLostConnectionRetriesWhenItDoesNot(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	var lostAt, again time.Time
	e.client.Script(restoreOrders,
		arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() { lostAt = e.now() }},
		arcade.FakeStep{Effect: func() { again = e.now() }})
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")
	if waited := again.Sub(lostAt); waited < lostWait || waited > lostWait+time.Minute {
		t.Fatalf("waited %s before the second restore", waited)
	}
}

// The server can answer that it does not know whether the cluster took the database: the worker looks, as after a lost
// answer, also when that was the last attempt.
func TestUnknownOutcomeIsLookedFor(t *testing.T) {
	unknown := fmt.Errorf("restore: %w", arcade.ErrOutcomeUnknown)

	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.client.Script(restoreOrders, arcade.FakeStep{Err: errBoom},
		arcade.FakeStep{Err: unknown, Effect: func() { e.listedBy(db0, db1) }})
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")

	e = newRestoreEnv(t, "orders")
	e.stored("orders")
	e.client.Script(restoreOrders, arcade.FakeStep{Err: errBoom}, arcade.FakeStep{Err: unknown})
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, stillFinish)
}

func TestAtMostTwoRestoreCommands(t *testing.T) {
	lost, running, broken := arcade.ErrConnectionLost, arcade.ErrInProgress, errBoom
	for _, answers := range [][]error{{lost, lost}, {lost, running}, {running, lost}, {running, running}, {broken, broken}, {lost, broken}} {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		for _, err := range append(answers, errBoom) {
			e.client.Script(restoreOrders, arcade.FakeStep{Err: err})
		}
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		if got := e.calls("restore"); len(got) != 2 {
			t.Fatalf("%v: %v", answers, got)
		}
		if said := strings.Contains(rep.Items[0].Message, stillFinish); said != slices.Contains(answers, lost) {
			t.Fatalf("%v: %q", answers, rep.Items[0].Message)
		}
	}
}

// The server refuses a second restore while the first one runs: that answer proves it is worth waiting longer.
func TestSecondRestoreRefusedBecauseTheFirstStillRuns(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	var refusedAt time.Time
	e.client.Script(restoreOrders, arcade.FakeStep{Err: arcade.ErrConnectionLost},
		arcade.FakeStep{Err: arcade.ErrInProgress, Effect: func() { refusedAt = e.now() }})
	e.onWait = func(int) {
		if !refusedAt.IsZero() && e.now().Sub(refusedAt) > runningWait/2 {
			e.listedBy(db0, db1)
		}
	}
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
}

func TestExistsAfterALostRestoreIsItsSuccess(t *testing.T) {
	for name, answer := range map[string]error{"answered": errExists, "concealed": errBoom} {
		t.Run(name, func(t *testing.T) {
			for _, c := range []struct {
				listing []string
				want    string
			}{{[]string{db0, db1}, ok}, {[]string{db0}, fail}, {nil, fail}} {
				e := newRestoreEnv(t, "orders")
				e.stored("orders")
				e.loses(nil)
				e.client.Script(restoreOrders, arcade.FakeStep{Err: answer, Effect: func() { e.listedBy(c.listing...) }})
				rep := e.restore(context.Background())
				e.wantItems(rep, 1, "orders"+c.want)
				if c.want == fail {
					e.wantMessage(rep, stillFinish)
				}
				e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")
			}
		})
	}
	t.Run("without a lost one", func(t *testing.T) {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.client.Script(restoreOrders, arcade.FakeStep{Err: errExists})
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, "exists")
		e.wantCalls(e.calls("restore"), "restore:db-0:orders")
	})
	t.Run("somebody else's", func(t *testing.T) {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.client.Script(restoreOrders, arcade.FakeStep{Err: arcade.ErrInProgress, Effect: func() { e.listedBy(db0, db1, db2) }})
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, "exists", "another")
	})
	// The database that appears can be the one of the other restore, with other content.
	t.Run("somebody else's, with a lost one after it", func(t *testing.T) {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		e.client.Script(restoreOrders, arcade.FakeStep{Err: arcade.ErrInProgress})
		e.loses(func() { e.listedBy(db0, db1, db2) })
		rep := e.restore(context.Background())
		e.wantItems(rep, 1, "orders"+fail)
		e.wantMessage(rep, "another", stillFinish)
		e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-0:orders")
	})
}

// A follower answers "list databases" itself, so only the leader of the moment counts.
func TestTargetIsLookedUpOnTheCurrentLeader(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.client.Script("ListDatabases", arcade.FakeStep{Databases: e.cfg.Databases, Effect: func() { e.lead(db1) }})
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("databases", "restore"), "databases:db-0", "databases:db-1", "restore:db-1:orders")

	e = newRestoreEnv(t, "orders")
	e.stored("orders")
	e.client.Script(restoreOrders, arcade.FakeStep{Err: arcade.ErrConnectionLost, Effect: func() {
		e.lead(db1)
		e.leaderHas("orders") // a former leader that cannot replicate it
	}})
	e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
	e.wantCalls(e.calls("restore"), "restore:db-0:orders", "restore:db-1:orders")
}

func TestPrivateAddressRefusalNamesTheSetting(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	refusal := fmt.Errorf("%w: %w", arcade.ErrURLRefused, arcade.ErrUnauthorized)
	e.client.Script(restoreOrders, arcade.FakeStep{Err: refusal}, arcade.FakeStep{})
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, "arcadedb.server.restoreImportAllowLocalUrls")
	e.wantCalls(e.calls("restore"), "restore:db-0:orders")
}

func TestStopDuringARestoreSaysTheServerMayFinishIt(t *testing.T) {
	for _, c := range []struct {
		why  error
		want string
	}{{context.Canceled, "told to stop"}, {context.DeadlineExceeded, "time limit"}} {
		e := newRestoreEnv(t, "orders", "users")
		e.stored("orders", "users")
		ctx := &endingContext{Context: context.Background(), done: make(chan struct{})}
		e.client.Script(restoreOrders, arcade.FakeStep{Err: c.why, Effect: func() { ctx.end(c.why) }})
		rep := e.restore(ctx)
		e.wantItems(rep, 2, "orders"+fail, "users"+fail)
		e.wantMessage(rep, c.want, stillFinish)
		if strings.Contains(rep.Items[1].Message, stillFinish) || !strings.Contains(rep.Items[1].Message, c.want) {
			t.Fatalf("item %+v", rep.Items[1])
		}
		e.wantCalls(e.calls("restore"), "restore:db-0:orders")
	}
}

// endingContext ends when the test says so, with the error it says.
type endingContext struct {
	context.Context
	done chan struct{}
	err  error
}

func (c *endingContext) end(err error) {
	c.err = err
	close(c.done)
}
func (c *endingContext) Done() <-chan struct{} { return c.done }
func (c *endingContext) Err() error            { return c.err }

func TestURLIsValidForTheTimeLeft(t *testing.T) {
	for left, want := range map[time.Duration]time.Duration{
		3 * time.Hour: 3 * time.Hour, 30 * 24 * time.Hour: 7 * 24 * time.Hour, 0: 7 * 24 * time.Hour, time.Millisecond: time.Second,
	} {
		e := newRestoreEnv(t, "orders")
		e.stored("orders")
		if left > 0 {
			e.cfg.Deadline = e.now().Add(left)
		}
		e.wantItems(e.restore(context.Background()), 1, "orders"+ok)
		if e.store.ttl != want {
			t.Errorf("%s left: valid for %s", left, e.store.ttl)
		}
	}
}

func TestTransientStoreErrorIsTriedAgain(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.store.Fail(objectstore.MethodStat, errBoom)
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	if got := e.calls("databases"); len(got) != 2 {
		t.Fatalf("calls %v", got)
	}
}

func TestRestoreConfigIsChecked(t *testing.T) {
	explicit := newRestoreEnv(t, "orders").cfg
	whole := newWholeEnv(t).cfg
	later := whole
	later.Databases, later.Offset, later.Total = []string{"a"}, 1, 2
	if _, err := LoadConfig(writeConfig(t, later)); err == nil {
		t.Error("a later Job without the digest of the list: accepted")
	}
	later.Digest = "d"
	for name, cfg := range map[string]Config{"explicit": explicit, "whole": whole, "later Job": later} {
		if _, err := LoadConfig(writeConfig(t, cfg)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, change := range map[string]func(*Config){
		"no source":           func(c *Config) { c.Location.Prefix = "" },
		"an empty list":       func(c *Config) { c.Databases, c.Targets = nil, nil },
		"a target missing":    func(c *Config) { c.Targets = nil },
		"whole with a list":   func(c *Config) { c.Whole = true },
		"whole without total": func(c *Config) { c.Whole, c.Offset = true, 1 },
	} {
		cfg := newRestoreEnv(t, "orders").cfg
		change(&cfg)
		if _, err := LoadConfig(writeConfig(t, cfg)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestMainRefusesAWholeRestoreItCannotStart(t *testing.T) {
	cfg := newWholeEnv(t).cfg
	cfg.PasswordFile = filepath.Join(t.TempDir(), "missing")
	if rep := runMain(t, logr.Discard(), cfg); !strings.Contains(rep.Refused, "password") {
		t.Fatalf("report %+v", rep)
	}
	cfg = newRestoreEnv(t, "orders").cfg
	cfg.Targets, cfg.PasswordFile = []string{copied}, filepath.Join(t.TempDir(), "missing")
	if rep := runMain(t, logr.Discard(), cfg); len(rep.Items) != 1 || rep.Items[0].Name != copied {
		t.Fatalf("report %+v", rep)
	}
}

// The real clients: the server repeats the presigned URL in its progress, its errors and its HTTP answers.
func TestPresignedURLReachesNeitherTheLogNorTheReport(t *testing.T) {
	const password, secretKey, token = "hunter2-password", "s3cr3t-access-key", "s3ss10n-token"
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"size":3,"sha256":"` + sha64 + `"}`
		if strings.HasSuffix(r.URL.Path, ".zip") {
			body = "zip"
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, body)
		}
	}))
	defer bucket.Close()

	var urls []string
	db := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/cluster" {
			_, _ = io.WriteString(w, `{"localPeerId":"p0","isLeader":true,"leaderId":"p0","raftState":"RUNNING"}`)
			return
		}
		var body struct {
			Command string `json:"command"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Command == "list databases" {
			_, _ = io.WriteString(w, `{"result":[]}`)
			return
		}
		url := body.Command[strings.LastIndexByte(body.Command, ' ')+1:]
		urls = append(urls, url)
		_, query, _ := strings.Cut(url, "?")
		text := "cannot read '" + url + "' nor " + url[7:] + " with " + query
		if len(urls) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": text})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, status := range []string{"progress", "error"} {
			b, _ := json.Marshal(map[string]string{"status": status, "message": text, "exception": "x.Y"})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		}
	}))
	defer db.Close()

	dir := t.TempDir()
	for name, v := range map[string]string{"password": password, "accessKeyId": "AKIAEXAMPLE", "secretAccessKey": secretKey, "sessionToken": token} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := newRestoreEnv(t, "orders").cfg
	cfg.Members = map[string]string{db0: db.URL}
	cfg.PasswordFile = filepath.Join(dir, "password")
	cfg.S3.Bucket, cfg.S3.Region, cfg.S3.Endpoint = "b", "eu-west-1", bucket.URL
	cfg.S3.ForcePathStyle, cfg.S3.CredentialsDir = true, dir

	var logged strings.Builder
	rep := runMain(t, funcr.New(func(prefix, args string) { logged.WriteString(prefix + args + "\n") }, funcr.Options{Verbosity: 9}), cfg)
	if len(urls) != 2 || rep.Items[0].Result != v1alpha1.ResultFailed || !strings.Contains(rep.Items[0].Message, "cannot read") {
		t.Fatalf("%d restores, report %+v", len(urls), rep)
	}
	secrets := make([]string, 0, 4+2*len(urls))
	secrets = append(secrets, password, secretKey, token, "AKIAEXAMPLE")
	for _, u := range urls {
		_, signature, found := strings.Cut(u, "X-Amz-Signature=")
		if !found {
			t.Fatal("the URL is not presigned")
		}
		signature, _, _ = strings.Cut(signature, "&")
		secrets = append(secrets, u, signature)
	}
	all := logged.String() + rep.Items[0].Message
	for _, secret := range secrets {
		if strings.Contains(all, secret) {
			t.Errorf("%q leaked:\n%s", secret, all)
		}
	}
}

func TestNoLeaderFailsTheRestore(t *testing.T) {
	e := newRestoreEnv(t, "orders")
	e.stored("orders")
	e.lead("")
	rep := e.restore(context.Background())
	e.wantItems(rep, 1, "orders"+fail)
	e.wantMessage(rep, errNoLeader.Error())
	if errors.Is(errNoLeader, arcade.ErrConnectionLost) || len(e.calls("restore")) != 0 {
		t.Fatalf("calls %v", e.calls())
	}
}
