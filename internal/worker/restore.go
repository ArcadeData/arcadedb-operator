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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	// runningWait replaces it once the server said that an operation on the target still runs after a lost answer.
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
	if len(m.Databases) != r.cfg.Total || !slices.Equal(m.Databases[:r.cfg.Offset], r.cfg.Databases) {
		return nil, errors.New("run.json changed since the first Job of this restore")
	}
	return m.Databases, nil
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
	// lost says that the answer to a restore command did not arrive: the server may have done it, or may still do it.
	lost bool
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
		d.item.Message += "; the answer to a restore command did not arrive: the server may still finish it, look for the database before you try again"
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
	leader, exists, err := d.look(ctx)
	if err != nil {
		return err
	}
	if exists {
		return d.found()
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
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		d.lost = true
		return err
	case errors.Is(err, arcade.ErrConnectionLost):
		d.lost = true
		return d.await(ctx, err, lostWait)
	case errors.Is(err, arcade.ErrInProgress) && d.lost:
		return d.await(ctx, err, runningWait)
	case errors.Is(err, arcade.ErrInProgress):
		// Somebody else works on a database of this name.
		return d.await(ctx, err, lostWait)
	case errors.Is(err, arcade.ErrDatabaseExists):
		return d.found()
	case errors.Is(err, arcade.ErrURLRefused):
		return finalf("the server does not fetch archives from the address of the object store, which is private or cannot be resolved; "+
			"-D%s=true in spec.ha.extraArgs of the cluster allows private ones: %w", allowLocalURLs, err)
	}
	if d.lost {
		// The server may conceal that it refused this one because the lost one had succeeded.
		if _, exists, lookErr := d.look(ctx); lookErr == nil && exists {
			return nil
		}
	}
	return err
}

// look returns the leader and whether it has a database with the name of the target.
func (d *targetRun) look(ctx context.Context) (leader string, exists bool, err error) {
	leader, err = d.onLeader(ctx, func(pod string) error {
		dbs, err := d.restores.ListDatabases(ctx, d.members[pod])
		exists = slices.Contains(dbs, d.target)
		return err
	})
	return leader, exists, err
}

// found is the outcome when the target exists. After a lost answer that is a success: the server puts a restored database
// in place only once it is whole, and the target did not exist when the command was sent.
func (d *targetRun) found() error {
	if d.lost {
		d.log.Info("The target exists: the restore whose answer was lost succeeded")
		return nil
	}
	return finalf("a database %q exists and is never overwritten: set another targetName, or drop the database first", d.target)
}

// await looks for the target until it exists or limit has passed, and then returns cause. A restore of a name that is
// being restored is refused without any effect, so a second command that comes too early does no harm. No error but the
// end of ctx ends the wait: a leader that just restarts is one reason why an answer was lost.
func (d *targetRun) await(ctx context.Context, cause error, limit time.Duration) error {
	d.log.Info("Looking for the target before another try", "limit", limit.String(), "reason", cause.Error())
	start := d.now()
	for {
		_, exists, err := d.look(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && exists {
			return d.found()
		}
		if d.now().Sub(start) >= limit {
			return cause
		}
		if err := d.wait(ctx, pollInterval); err != nil {
			return err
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
