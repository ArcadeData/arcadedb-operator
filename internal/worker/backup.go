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
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
)

// attempts is how often a database is tried before it is recorded as failed. Every trigger is an attempt, also one whose
// answer was lost, except when the server refused it because an operation was running.
const attempts = 2

// Manifest is run.json, written before anything is triggered. A backup is complete when every database in it has an
// ArchiveInfo.
type Manifest struct {
	BackupName    string `json:"backupName"`
	Cluster       string `json:"cluster"`
	ServerVersion string `json:"serverVersion"`
	// Databases is every database of the run, over all its Jobs.
	Databases []string `json:"databases"`
}

// ArchiveInfo is "<database>.json", written after the archive beside it was verified and stored.
type ArchiveInfo struct {
	Size   int64     `json:"size"`
	SHA256 string    `json:"sha256"`
	Time   time.Time `json:"time"`
}

// backupRun is one Job of a backup.
type backupRun struct {
	cluster
	cfg     Config
	backups arcade.BackupClient
	store   objectstore.Store
	log     logr.Logger
	// versions holds the version of each pod that was found new enough.
	versions map[string]string
}

// RunBackup backs up the databases of cfg, one after the other, and returns a result for every one of them, also when
// ctx ends early. cfg must be one LoadConfig accepts.
func RunBackup(ctx context.Context, cfg Config, deps Deps) Report {
	deps = deps.withDefaults()
	r := &backupRun{
		cluster:  cluster{members: cfg.Members, client: deps.Client, now: deps.Now, wait: deps.Wait},
		cfg:      cfg,
		backups:  deps.Client,
		store:    deps.Store,
		log:      deps.Log,
		versions: map[string]string{},
	}
	if err := r.prepare(ctx); err != nil {
		r.log.Error(err, "Nothing was backed up")
		return cfg.failAll(failure(ctx, err))
	}
	rep := Report{Total: len(cfg.Databases)}
	for _, name := range cfg.selected() {
		rep.Items = append(rep.Items, r.backup(ctx, name))
	}
	return rep
}

// prepare checks the server version and, in the first Job, writes run.json. Nothing is triggered unless both worked.
func (r *backupRun) prepare(ctx context.Context) error {
	leader, err := r.onLeader(ctx, func(pod string) error { return r.checkVersion(ctx, pod) })
	if err != nil {
		return err
	}
	if r.cfg.Offset > 0 {
		return nil
	}
	err = r.store.PutJSON(ctx, r.cfg.Location.manifestKey(), Manifest{
		BackupName: r.cfg.BackupName, Cluster: r.cfg.Location.Cluster, ServerVersion: r.versions[leader], Databases: r.cfg.Databases,
	})
	if err != nil {
		return fmt.Errorf("write run.json: %w", err)
	}
	r.log.Info("Wrote run.json", "databases", len(r.cfg.Databases), "serverVersion", r.versions[leader])
	return nil
}

func (r *backupRun) checkVersion(ctx context.Context, pod string) error {
	if r.versions[pod] != "" {
		return nil
	}
	version, err := r.backups.ServerVersion(ctx, r.members[pod])
	if err != nil {
		return err
	}
	if err := arcade.BackupSupported(version); err != nil {
		return err
	}
	r.versions[pod] = version
	return nil
}

// failure is the message for err. After the end of ctx every call fails with some form of "context canceled", and the
// reason for that end says more.
func failure(ctx context.Context, err error) string {
	switch {
	case ctx.Err() == nil:
		return err.Error()
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "not backed up: the run reached its time limit"
	}
	return "not backed up: the worker was told to stop (the run was deleted or reached its time limit)"
}

// databaseRun is the backup of one database.
type databaseRun struct {
	*backupRun
	name string
	log  logr.Logger
	item Item
	// spent counts the attempts, see attempts.
	spent int
	notes []string
	// left names the pods that hold, or may hold, an archive of this run.
	left []string
}

func (r *backupRun) backup(ctx context.Context, name string) Item {
	d := &databaseRun{backupRun: r, name: name, log: r.log.WithValues("database", name), item: Item{Name: name}}
	var err error
	for d.spent < attempts {
		before := d.spent
		if err = ctx.Err(); err == nil {
			err = d.attempt(ctx)
		}
		if err == nil {
			d.item.Result = v1alpha1.ResultSucceeded
			d.log.Info("Backup succeeded", "size", d.item.Size)
			break
		}
		d.spent = max(d.spent, before+1) // it can fail before any trigger
		d.log.Error(err, "Backup attempt failed", "attempt", d.spent)
		if ctx.Err() != nil || errors.Is(err, arcade.ErrUnsupported) || errors.Is(err, errNoLeader) {
			break
		}
	}
	if err != nil {
		d.item.Result = v1alpha1.ResultFailed
		d.notes = append([]string{failure(ctx, err)}, d.notes...)
	}
	d.item.LeftOnNode = strings.Join(d.left, ",")
	d.item.Message = strings.Join(d.notes, "; ")
	return d.item
}

func (d *databaseRun) attempt(ctx context.Context) error {
	a, err := d.obtain(ctx)
	if a.FileName != "" {
		defer d.remove(ctx, a)
	}
	if err != nil {
		return err
	}
	return d.upload(ctx, a)
}

// lostTriggers are triggers of which the answer was lost, so that the archive may or may not exist.
type lostTriggers struct {
	// leader is the pod that was asked, and before holds the archives it had then.
	leader string
	before map[string]bool
	count  int
}

// archives returns the archives in listed that the lost triggers wrote, oldest first: the ones that were not there
// before, except keep. A name ends in the time the backup started, so the order of the names is the order of age. An
// archive with another kind of name was written by a person.
func (l *lostTriggers) archives(db string, listed []arcade.Archive, keep string) []arcade.Archive {
	var found []arcade.Archive
	for _, a := range listed {
		if !l.before[a.FileName] && a.FileName != keep &&
			strings.HasPrefix(a.FileName, db+"-backup-") && strings.HasSuffix(a.FileName, ".zip") {
			a.Server = l.leader
			found = append(found, a)
		}
	}
	slices.SortFunc(found, func(a, b arcade.Archive) int { return strings.Compare(a.FileName, b.FileName) })
	return found[:min(len(found), l.count)]
}

// obtain returns an archive of the database written by this run: the answer to a trigger, or, when the answer was lost,
// the archive that trigger left. An Archive with a file name must be deleted by the caller, also beside an error.
//
// "list backups" answers for the current leader only, so a lost trigger can be followed up only while the pod that was
// asked still leads. After a change of leader the new leader's old archives would all look new, and taking one over
// would pass off an old backup as today's. The worker then triggers again and reports that the former leader may hold
// an archive: nothing can list the files of a node that does not lead.
//
// A lost trigger has spent its attempt. Looking for its archive, taking it over and waiting for a running operation
// spend none. When the last attempt is lost too, the worker looks once more and gives up: only another trigger could
// tell whether that backup still runs, and the server would take it as a third one.
func (d *databaseRun) obtain(ctx context.Context) (arcade.Archive, error) {
	var lost *lostTriggers
	waiting := false
	for {
		leader, listed, err := d.list(ctx)
		if err != nil {
			d.settle(ctx, lost, "", false)
			return arcade.Archive{}, err
		}
		if lost != nil && lost.leader != leader {
			d.mayRemain(lost.leader)
			lost = nil
		}
		if lost != nil {
			if found := lost.archives(d.name, listed, ""); len(found) > 0 {
				d.log.Info("Taking over the archive of a trigger whose answer was lost", "file", found[0].FileName, "server", leader)
				for _, extra := range found[1:] {
					d.remove(ctx, extra)
				}
				if len(found) < lost.count {
					d.mayRemain(leader)
				}
				return found[0], nil
			}
		}
		// The only bound on triggers, for every way round this loop: lost is nil here after a change of leader.
		if d.spent >= attempts {
			d.settle(ctx, lost, "", false)
			return arcade.Archive{}, fmt.Errorf("the last trigger left no archive that can be found: %w", arcade.ErrConnectionLost)
		}
		asked := lost
		if asked == nil {
			asked = &lostTriggers{leader: leader, before: make(map[string]bool, len(listed))}
			for _, a := range listed {
				asked.before[a.FileName] = true
			}
		}

		if !waiting {
			d.log.Info("Triggering the backup", "leader", leader)
		}
		a, err := d.backups.TriggerBackup(ctx, d.members[leader], d.name)
		if !errors.Is(err, arcade.ErrInProgress) {
			d.spent++
		}
		switch {
		case err == nil, errors.Is(err, arcade.ErrArchiveNotDescribed):
			// A node runs one backup of a database at a time: an archive from the same node proves that the lost one is
			// over. One from another node, after a change of leader, proves nothing.
			d.settle(ctx, lost, a.FileName, a.Server == leader)
			return a, err
		case errors.Is(err, arcade.ErrInProgress):
			// The lost trigger still runs, or somebody else's backup or restore does. Theirs is not taken over: it
			// started before this run asked, and it is not this run's to delete.
			if !waiting {
				d.log.Info("Waiting for the running operation to end", "leader", leader)
			}
			waiting = true
		case ctx.Err() != nil, errors.Is(err, arcade.ErrConnectionLost):
			lost, waiting = asked, false
			lost.count++
			d.log.Info("The answer of the trigger was lost", "leader", leader, "reason", err.Error())
		case errors.Is(err, arcade.ErrUnsupported), errors.Is(err, arcade.ErrUnreadableAnswer):
			// The server wrote an archive and did not say where, or not legibly. The lost ones before it are over, but
			// this one exists: not finding any is worth a warning.
			asked.count++
			if d.settle(ctx, asked, "", true) == 0 {
				d.mayRemain(asked.leader)
			}
			return arcade.Archive{}, err
		default:
			// This trigger failed, which says nothing about a lost one before it.
			d.settle(ctx, lost, "", false)
			return arcade.Archive{}, err
		}
		err = ctx.Err()
		if err == nil {
			err = d.wait(ctx, pollInterval)
		}
		if err != nil {
			d.settle(ctx, lost, "", false)
			return arcade.Archive{}, err
		}
	}
}

// list returns the leader and its archives of the database, after checking that its version can be backed up.
func (d *databaseRun) list(ctx context.Context) (string, []arcade.Archive, error) {
	var listed []arcade.Archive
	leader, err := d.onLeader(ctx, func(pod string) error {
		err := d.checkVersion(ctx, pod)
		if err == nil {
			listed, err = d.backups.ListArchives(ctx, d.members[pod], d.name)
		}
		return err
	})
	return leader, listed, err
}

// settle deletes what lost triggers left, except the file keep, when nobody will look for it any more. It looks once.
// ended says that an answer proved the lost backups over. Otherwise, with fewer archives than lost triggers, the item says
// that one may remain: the server finishes a backup whose client is gone, so an archive can still appear. It returns how
// many archives it found.
func (d *databaseRun) settle(ctx context.Context, lost *lostTriggers, keep string, ended bool) int {
	if lost == nil {
		return 0
	}
	looking, cancel := detached(ctx)
	defer cancel()
	var listed []arcade.Archive
	leader, err := d.leader(looking)
	if err == nil && leader == lost.leader {
		listed, err = d.backups.ListArchives(looking, d.members[leader], d.name)
		if err == nil {
			// A follower forwards the list: it counts only if the pod still leads, as in onLeader.
			leader, err = d.leader(looking)
		}
	}
	if err != nil || leader != lost.leader {
		d.mayRemain(lost.leader)
		return 0
	}
	found := lost.archives(d.name, listed, keep)
	for _, a := range found {
		d.remove(ctx, a)
	}
	if len(found) < lost.count && !ended {
		d.mayRemain(lost.leader)
	}
	return len(found)
}

// mayRemain records, once per pod, that pod may hold an archive that was not found or cannot be looked for.
func (d *databaseRun) mayRemain(pod string) {
	d.leftOn(pod)
	note := fmt.Sprintf("%s, or the leader it forwarded to, may hold an archive of a backup whose answer was lost", pod)
	if slices.Contains(d.notes, note) {
		return
	}
	d.notes = append(d.notes, note)
	d.log.Info("An archive may be left on a database node", "server", pod)
}

func (d *databaseRun) leftOn(pod string) {
	if !slices.Contains(d.left, pod) {
		d.left = append(d.left, pod)
	}
}

// detached returns a context for a cleanup: it outlives ctx, which SIGTERM cancels, and has its own short limit.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}

// remove deletes the archive from the node that holds it. A failure is a warning in the item, never a failed backup.
func (d *databaseRun) remove(ctx context.Context, a arcade.Archive) {
	endpoint, err := d.endpoint(a)
	if err == nil {
		deleting, cancel := detached(ctx)
		defer cancel()
		err = d.backups.DeleteArchive(deleting, endpoint, d.name, a.FileName)
	}
	if err != nil {
		d.leftOn(a.Server)
		d.notes = append(d.notes, fmt.Sprintf("the archive %s was not deleted from %s: %v", a.FileName, a.Server, err))
		d.log.Error(err, "Cannot delete the archive", "file", a.FileName, "server", a.Server)
		return
	}
	d.log.Info("Deleted the archive from the node", "file", a.FileName, "server", a.Server)
}

// endpoint is the node that holds the archive, which need not be the leader any more.
func (d *databaseRun) endpoint(a arcade.Archive) (string, error) {
	endpoint, ok := d.members[a.Server]
	if !ok {
		return "", fmt.Errorf("the archive is on %q, which is not a member this run knows", a.Server)
	}
	return endpoint, nil
}

// upload streams the archive from its node into the store and then writes its ArchiveInfo, without which the backup
// counts as incomplete.
func (d *databaseRun) upload(ctx context.Context, a arcade.Archive) error {
	endpoint, err := d.endpoint(a)
	if err != nil {
		return err
	}
	// The request has the context of the upload, so a stalled download ends with it.
	body, size, err := d.backups.OpenArchive(ctx, endpoint, d.name, a.FileName)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	if size != a.Size {
		return fmt.Errorf("%s offers %d bytes of %s, the backup had %d", a.Server, size, a.FileName, a.Size)
	}

	d.log.Info("Uploading the archive", "file", a.FileName, "server", a.Server, "size", a.Size)
	digest, count := sha256.New(), &counter{}
	var sum string
	verify := func() error {
		sum = hex.EncodeToString(digest.Sum(nil))
		if count.n != a.Size {
			return fmt.Errorf("the download of %s has %d bytes instead of %d", a.FileName, count.n, a.Size)
		}
		if a.SHA256 != "" && !strings.EqualFold(sum, a.SHA256) {
			return fmt.Errorf("the download of %s has SHA-256 %s, the server says %s", a.FileName, sum, a.SHA256)
		}
		return nil
	}
	source := io.TeeReader(body, io.MultiWriter(digest, count))
	if err := d.store.PutStream(ctx, d.cfg.Location.key(d.name, ".zip"), source, a.Size, verify); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	info := ArchiveInfo{Size: a.Size, SHA256: sum, Time: d.now().UTC()}
	if err := d.store.PutJSON(ctx, d.cfg.Location.key(d.name, ".json"), info); err != nil {
		return fmt.Errorf("the archive is stored, but not its description, without which the backup is incomplete: %w", err)
	}
	d.item.Size, d.item.SHA256 = a.Size, sum
	if a.SHA256 == "" {
		d.notes = append(d.notes, "the server had no digest of the archive: only its size was compared")
	}
	return nil
}

// counter counts the bytes written to it.
type counter struct{ n int64 }

func (c *counter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}
