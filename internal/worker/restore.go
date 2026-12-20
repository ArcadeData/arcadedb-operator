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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
)

const (
	notRestored = "not restored"

	// maxValidity is the longest a presigned URL can be valid (SigV4).
	maxValidity = 7 * 24 * time.Hour

	// lostWait is how long the worker looks for the target after an answer was lost, before it sends the command again: the
	// server goes on without its client. Too early costs nothing but the last command, which a running restore refuses.
	lostWait = 10 * time.Minute
	// runningWait replaces it when the server is known to be at work on the target after a lost answer: it said that an
	// operation still runs, or the leader lists the target, which the followers do only once they have downloaded it.
	runningWait = time.Hour

	// maxNameBytes is the longest name of a database, which is a directory.
	maxNameBytes = 255
	// statusBudget is the most the results of a run may take in the status: etcd stores objects of up to 1.5 MiB.
	// resultBytes is what a result takes beside its names and its key: digest, size, field names and a message.
	statusBudget = 900 << 10
	resultBytes  = 600

	allowLocalURLs = "arcadedb.server.restoreImportAllowLocalUrls"
)

// final is an error that another attempt cannot change.
type final struct{ error }

func (f final) Unwrap() error { return f.error }

func finalf(format string, args ...any) error { return final{fmt.Errorf(format, args...)} }

// selection is an archive and the name it is restored under.
type selection struct{ name, target string }

// restoreRun is one Job of a restore.
type restoreRun struct {
	cluster
	cfg      Config
	restores arcade.BackupClient
	store    objectstore.Store
	log      logr.Logger
}

// RunRestore restores the databases of cfg, one after the other, and returns a result for every one of them, also when
// ctx ends early. It never overwrites a database and never drops one. A whole restore that must not start, or cannot find
// out what to restore, returns Report.Refused instead. cfg must be one LoadConfig accepts.
func RunRestore(ctx context.Context, cfg Config, deps Deps) Report {
	deps = deps.withDefaults()
	r := &restoreRun{
		cluster:  cluster{members: cfg.Members, client: deps.Client, now: deps.Now, wait: deps.Wait},
		cfg:      cfg,
		restores: deps.Client,
		store:    deps.Store,
		log:      deps.Log,
	}
	names, targets := cfg.Databases, cfg.Targets
	if cfg.Whole {
		var err error
		if names, err = r.wholeBackup(ctx); err != nil {
			r.log.Error(err, "Nothing was restored")
			return cfg.failAll(failure(ctx, notRestored, err))
		}
		targets = names
	}
	rep := Report{Total: len(names)}
	if cfg.Whole && cfg.Offset == 0 {
		rep.Digest = listDigest(names)
	}
	targets = cfg.part(targets)
	for i, name := range cfg.part(names) {
		rep.Items = append(rep.Items, r.restore(ctx, selection{name, targets[i]}))
	}
	return rep
}

// wholeBackup returns the databases of the backup, in the order of run.json. The first Job makes sure that the backup is
// complete, the others that it is still the same one.
func (r *restoreRun) wholeBackup(ctx context.Context) ([]string, error) {
	var m Manifest
	err := r.store.GetJSON(ctx, r.cfg.Location.manifestKey(), &m)
	if errors.Is(err, objectstore.ErrNotFound) {
		return nil, fmt.Errorf("there is no run.json under %s, so nothing says which databases the backup has: list them in spec.databases",
			r.cfg.Location.Prefix)
	}
	if err != nil {
		return nil, fmt.Errorf("read run.json: %w", err)
	}
	if err := r.checkNames(m.Databases); err != nil {
		return nil, fmt.Errorf("run.json cannot be used: %w", err)
	}
	if r.cfg.Offset == 0 {
		return m.Databases, r.checkComplete(ctx, m.Databases)
	}
	if len(m.Databases) != r.cfg.Total || listDigest(m.Databases) != r.cfg.Digest ||
		!slices.Equal(m.Databases[:r.cfg.Offset], r.cfg.Databases) {
		return nil, errors.New("run.json changed since the first Job of this restore")
	}
	return m.Databases, nil
}

// listDigest stands for the names and their order. It is short because it shares the report with the results.
func listDigest(names []string) string {
	h := sha256.New()
	for _, name := range names {
		_, _ = fmt.Fprintf(h, "%d:%s", len(name), name)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// checkNames refuses what a backup never writes. run.json comes from a bucket, and what it names ends up in the status of
// the restore, which must stay small enough to be stored.
func (r *restoreRun) checkNames(names []string) error {
	if len(names) == 0 {
		return errors.New("it names no databases")
	}
	seen := make(map[string]bool, len(names))
	size := 0
	for _, name := range names {
		switch {
		case name == "":
			return errors.New("a database name is empty")
		case len(name) > maxNameBytes:
			return fmt.Errorf("the database name %s is longer than %d bytes", shorten(name, 60), maxNameBytes)
		case seen[name]:
			return fmt.Errorf("it names the database %q twice", name)
		}
		seen[name] = true
		encoded, err := json.Marshal(name)
		if err != nil {
			return err
		}
		size += 2*len(encoded) + len(r.cfg.Location.key(name, ".zip")) + resultBytes
	}
	if size > statusBudget {
		return fmt.Errorf("it names too many databases for one restore, %d: restore them in parts, with spec.databases", len(names))
	}
	return nil
}

// checkComplete returns an error that names every database without its archive or its ArchiveInfo.
func (r *restoreRun) checkComplete(ctx context.Context, names []string) error {
	keys, err := r.store.List(ctx, strings.TrimSuffix(r.cfg.Location.manifestKey(), "run.json"))
	if err != nil {
		return fmt.Errorf("list the archives of the backup: %w", err)
	}
	there := make(map[string]bool, len(keys))
	for _, key := range keys {
		there[key] = true
	}
	var missing []string
	for _, name := range names {
		if !there[r.cfg.Location.key(name, ".zip")] || !there[r.cfg.Location.key(name, ".json")] {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("the backup is incomplete, so nothing was restored; spec.databases can list the databases it has. "+
		"%d of %d have no archive or no description: %s", len(missing), len(names), strings.Join(missing, ", "))
}

// targetRun is the restore of one database.
type targetRun struct {
	*restoreRun
	selection
	log  logr.Logger
	item Item
	// lost says that the answer to a restore command did not arrive, or that the server answered that it does not know the
	// outcome: the server may have done it, or may still do it.
	lost bool
	// foreign says that a command was refused because somebody else was working on a database of this name, before any
	// answer was lost. A target that appears after that can be theirs.
	foreign bool
	// busy is the pod that kept the last look from a confirmation, because an operation on the target ran there, or empty.
	busy string
	// compared is empty, or the warning that the size of the archive was not compared.
	compared string
}

func (r *restoreRun) restore(ctx context.Context, s selection) Item {
	d := &targetRun{restoreRun: r, selection: s, log: r.log.WithValues("database", s.name, "target", s.target), item: Item{Name: s.target}}
	err := ctx.Err()
	if err == nil {
		err = d.run(ctx)
	}
	if err == nil {
		d.log.Info("Restore succeeded", "size", d.item.Size)
		d.item.Result, d.item.Message = v1alpha1.ResultSucceeded, d.compared
		return d.item
	}
	d.log.Error(err, "Restore failed")
	d.item = Item{Name: s.target, Result: v1alpha1.ResultFailed, Message: failure(ctx, notRestored, err)}
	if d.lost {
		d.item.Message += "; the outcome of a restore command is not known: the server may still finish it, look for the database before you try again"
	}
	return d.item
}

// run tries at most twice. An attempt sends at most one restore command; waiting and looking cost none.
func (d *targetRun) run(ctx context.Context) error {
	if strings.ContainsRune(d.target, ' ') {
		return fmt.Errorf("the server ends the name of a restored database at the first space, so %q cannot be used: set targetName to a name without one", d.target)
	}
	var err error
	for range attempts {
		if err = d.attempt(ctx); err == nil {
			return nil
		}
		if _, isFinal := errors.AsType[final](err); isFinal || ctx.Err() != nil || errors.Is(err, errNoLeader) {
			break
		}
		d.log.Error(err, "Restore attempt failed")
	}
	return err
}

func (d *targetRun) attempt(ctx context.Context) error {
	leader, seen, err := d.look(ctx)
	if err == nil && seen == unconfirmed {
		// No command while the leader lists the target.
		leader, seen, err = d.await(ctx, lostWait)
	}
	if err != nil {
		return err
	}
	if seen == confirmed {
		return nil
	}
	if err := d.verify(ctx); err != nil {
		return err
	}
	url, err := d.store.PresignGet(ctx, d.cfg.Location.key(d.name, ".zip"), d.validity())
	if err != nil {
		return err
	}
	d.log.Info("Restoring the database", "leader", leader)
	err = d.restores.Restore(ctx, d.members[leader], d.target, url, func(line string) { d.log.V(1).Info("Restore progress", "line", line) })
	limit := lostWait
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		d.lost = true
		return err
	case errors.Is(err, arcade.ErrConnectionLost), errors.Is(err, arcade.ErrOutcomeUnknown):
		d.lost = true
	case errors.Is(err, arcade.ErrInProgress):
		d.foreign = d.foreign || !d.lost
		if !d.foreign {
			limit = runningWait
		}
	case errors.Is(err, arcade.ErrDatabaseExists) && !d.lost:
		return d.taken()
	case errors.Is(err, arcade.ErrURLRefused):
		return finalf("the server does not fetch archives from the address of the object store, which is private or cannot be resolved; "+
			"-D%s=true in spec.ha.extraArgs of the cluster allows private ones: %w", allowLocalURLs, err)
	case !d.lost:
		return err
	default:
		// The server refused this command, perhaps because the lost one had succeeded, which it may conceal. If the
		// leader does not have the target now, there is nothing to wait for.
		_, seen, lookErr := d.look(ctx)
		if _, isFinal := errors.AsType[final](lookErr); isFinal {
			return lookErr
		}
		if lookErr != nil || seen == absent {
			return err
		}
	}
	d.log.Info("Looking for the target before anything else", "limit", limit.String(), "reason", err.Error())
	_, seen, waitErr := d.await(ctx, limit)
	_, isFinal := errors.AsType[final](waitErr)
	switch {
	case isFinal || ctx.Err() != nil:
		return waitErr
	case waitErr == nil && seen == confirmed:
		return nil
	}
	return err
}

// sighting is what a look at the cluster says about the target.
type sighting int

const (
	// absent: the leader does not list it.
	absent sighting = iota
	// unconfirmed: the leader lists it, which says nothing yet about the cluster.
	unconfirmed
	// confirmed: the cluster has committed it.
	confirmed
)

// look returns the leader and what it has under the name of the target. A target that cannot come from a lost command
// of this run is an error: it is never overwritten, and never counted as restored.
func (d *targetRun) look(ctx context.Context) (leader string, seen sighting, err error) {
	leader, err = d.onLeader(ctx, func(pod string) error {
		seen = absent
		listed, err := d.lists(ctx, pod)
		if err != nil || !listed {
			return err
		}
		seen = unconfirmed
		if d.lost && !d.foreign {
			seen = d.confirm(ctx, pod)
		}
		return nil
	})
	if err == nil && seen != absent && (!d.lost || d.foreign) {
		err = d.taken()
	}
	return leader, seen, err
}

// lists asks one pod, which answers for itself, whether it has the target.
func (d *targetRun) lists(ctx context.Context, pod string) (bool, error) {
	dbs, err := d.restores.ListDatabases(ctx, d.members[pod])
	return slices.Contains(dbs, d.target), err
}

// taken is the error for a target that is not the work of this run.
func (d *targetRun) taken() error {
	if d.foreign {
		return finalf("a database %q exists now, and another operation on that name was running when this run asked for its restore: "+
			"it can be the result of that one, with other content", d.target)
	}
	return finalf("a database %q exists and is never overwritten: set another targetName, or drop the database first", d.target)
}

// confirm finds out whether the cluster has the target that the leader lists. It takes two facts, in this order:
//
// The leader has nothing running on the target any more, and then still lists it. It lists a restored database before it
// is replicated, and drops it again when that fails. The operation ends only after the replication, or after the drop.
//
// A majority of the members lists it, the leader included. Alone that is no proof: a follower can take a database that
// the leader has and has not committed, and with arcadedb.ha.quorum=all the leader drops one that is on a majority when
// another member does not answer in time. It is the majority of the members in the leader's own view of the cluster,
// which the worker's list is not: that one can have ordinals without a server, and can lack members added since.
//
// A member counts only when it, too, says that nothing runs on the target, and then lists it. It can be the old leader,
// whose restore is still at work and can drop its copy, while the new leader has the target from a snapshot of it.
func (d *targetRun) confirm(ctx context.Context, leader string) sighting {
	d.busy = ""
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	view, err := d.client.Status(ctx, d.members[leader])
	if err != nil {
		d.log.V(1).Info("Cannot read the members of the cluster", "leader", leader, "error", err.Error())
		return unconfirmed
	}
	others := map[string]bool{}
	size := 0
	for _, p := range view.Peers {
		if !p.Removed {
			size++
			others[p.ID] = true
		}
	}
	if !others[view.PeerID] {
		d.log.V(1).Info("The leader does not list itself as a member", "leader", leader)
		return unconfirmed
	}
	delete(others, view.PeerID)

	running, err := d.restores.RunningOperations(ctx, d.members[leader], d.target)
	if err != nil || len(running) > 0 {
		d.log.V(1).Info("The leader has not finished", "leader", leader, "running", running, "error", fmt.Sprint(err))
		if err == nil {
			d.busy = leader
		}
		return unconfirmed
	}
	listed, err := d.lists(ctx, leader)
	switch {
	case err != nil:
		return unconfirmed
	case !listed:
		return absent
	}

	var wg sync.WaitGroup
	var lock sync.Mutex
	var busy []string
	counted := map[string]bool{view.PeerID: true}
	for pod, endpoint := range d.members {
		if pod == leader || size == 1 {
			continue
		}
		wg.Go(func() {
			m, err := d.client.Status(ctx, endpoint)
			if err != nil || !others[m.PeerID] {
				return
			}
			running, err := d.restores.RunningOperations(ctx, endpoint, d.target)
			if err != nil {
				return
			}
			listed := false
			if len(running) == 0 {
				listed, err = d.lists(ctx, pod)
			}
			lock.Lock()
			defer lock.Unlock()
			switch {
			case len(running) > 0:
				busy = append(busy, pod)
			case err == nil && listed:
				counted[m.PeerID] = true
			}
		})
	}
	wg.Wait()
	having := len(counted)
	d.log.V(1).Info("The leader lists the target", "leader", leader, "members", size, "having", having, "busy", busy)
	if having <= size/2 {
		if len(busy) > 0 {
			d.busy = slices.Min(busy)
		}
		return unconfirmed
	}
	d.log.Info("The leader has finished and a majority of the members has the target: the restore whose answer was lost succeeded",
		"members", size, "having", having)
	return confirmed
}

// await looks for the target until it is confirmed or limit has passed, or runningWait while the leader lists it. It then
// returns absent, when another command may be sent, or an error: a final one when the leader still lists the target
// without a confirmation. A restore of a name that is being restored is refused without any effect, so a second command
// that comes too early does no harm. No other error ends the wait: a leader that just restarts is one reason why an
// answer was lost.
func (d *targetRun) await(ctx context.Context, limit time.Duration) (leader string, seen sighting, err error) {
	start := d.now()
	listed := false // at the last look that had an answer
	for {
		leader, seen, err = d.look(ctx)
		if ctx.Err() != nil {
			return "", absent, ctx.Err()
		}
		_, isFinal := errors.AsType[final](err)
		if isFinal || (err == nil && seen == confirmed) {
			return leader, seen, err
		}
		if err == nil {
			listed = seen == unconfirmed
		}
		waited := d.now().Sub(start)
		if waited >= runningWait || (waited >= limit && !listed) {
			switch {
			case err != nil || seen != unconfirmed:
			case d.busy != "":
				err = finalf("a database %q exists on the leader, and an operation on it still runs on %s", d.target, d.busy)
			default:
				err = finalf("a database %q exists on the leader, not confirmed on a majority of the members", d.target)
			}
			return leader, seen, err
		}
		if err := d.wait(ctx, pollInterval); err != nil {
			return "", absent, err
		}
	}
}

// validity is how long the URL of the archive works: the time left of the run.
func (d *targetRun) validity() time.Duration {
	if d.cfg.Deadline.IsZero() {
		return maxValidity
	}
	return min(max(d.cfg.Deadline.Sub(d.now()), time.Second), maxValidity)
}

// verify compares the size of the archive with the one its ArchiveInfo has. Only an explicit list gets here without one: it
// may name databases of an incomplete backup.
func (d *targetRun) verify(ctx context.Context) error {
	size, err := d.store.Stat(ctx, d.cfg.Location.key(d.name, ".zip"))
	if errors.Is(err, objectstore.ErrNotFound) {
		return finalf("the backup has no archive of %q", d.name)
	}
	if err != nil {
		return fmt.Errorf("look for the archive: %w", err)
	}
	var info ArchiveInfo
	err = d.store.GetJSON(ctx, d.cfg.Location.key(d.name, ".json"), &info)
	switch {
	case errors.Is(err, objectstore.ErrNotFound) && !d.cfg.Whole:
		d.compared = "the backup has no description of this archive: its size was not compared"
		d.item.Size = size
		return nil
	case errors.Is(err, objectstore.ErrNotFound):
		return finalf("the description of the archive of %q is gone since the first Job found it", d.name)
	case err != nil:
		return fmt.Errorf("read the description of the archive: %w", err)
	case info.Size != size:
		return finalf("the archive has %d bytes, its description says %d", size, info.Size)
	}
	d.compared = ""
	d.item.Size = size
	if b, err := hex.DecodeString(info.SHA256); err == nil && len(b) == 32 {
		d.item.SHA256 = info.SHA256
	}
	return nil
}
