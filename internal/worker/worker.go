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

// Package worker is the code a backup or restore Job runs: the operator image with the first argument "worker". It
// moves the data between the database pods and the object store, has no access to the Kubernetes API, and reports
// through the termination message of its container.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
)

const (
	// ConfigEnv names the environment variable with the path of the Config file.
	ConfigEnv = "WORKER_CONFIG"
	// TerminationLog is where Kubernetes reads the termination message from.
	TerminationLog = "/dev/termination-log"
	// MaxDatabases is the most databases one Job handles, so that their results fit into MaxReport.
	MaxDatabases = 10

	// ModeBackup and ModeRestore are the values of Config.Mode.
	ModeBackup  = "backup"
	ModeRestore = "restore"

	// pollInterval is the pause before the worker looks again at a cluster without a leader or at a running operation.
	pollInterval = 5 * time.Second
	// leaderWait bounds the wait for a leader that answers: an election or a pod restart, not an outage.
	leaderWait = 5 * time.Minute
	// statusTimeout bounds the question to the members, so that a dead one does not use up the wait.
	statusTimeout = 5 * time.Second
	// cleanupTimeout bounds a cleanup, which must also run after SIGTERM, when the context of the run is cancelled.
	cleanupTimeout = 15 * time.Second
)

// Location is where a backup lives in the bucket. Run is "<backup name>-<first 8 of the uid>". A restore knows only the
// whole key prefix: it is the Prefix, and the rest is empty.
type Location struct {
	Prefix    string `json:"prefix,omitempty"`
	Namespace string `json:"namespace"`
	Cluster   string `json:"cluster"`
	Run       string `json:"run"`
}

func (l Location) key(db, ext string) string {
	return objectstore.Key(l.Prefix, l.Namespace, l.Cluster, l.Run, db, ext)
}

func (l Location) manifestKey() string {
	return objectstore.RunPrefix(l.Prefix, l.Namespace, l.Cluster, l.Run) + "run.json"
}

// Config is what the operator tells a Job. It holds no secret: the password and the S3 credentials are in mounted
// files, and the Config has their paths.
type Config struct {
	Mode string `json:"mode"`
	// Members is the base URL of every member by pod name, which is also the server's name.
	Members map[string]string `json:"members"`
	// CA is the CA bundle that the members with an https URL are verified with, in PEM. A cluster without TLS has none.
	CA   string `json:"ca,omitempty"`
	User string `json:"user"`
	// PasswordFile is the path of the file with the password, used byte for byte.
	PasswordFile string             `json:"passwordFile"`
	S3           objectstore.Config `json:"s3"`
	// BackupName is the name of the ArcadeDBBackup; a restore has none.
	BackupName string   `json:"backupName,omitempty"`
	Location   Location `json:"location"`
	// Databases is every database of the run, as it is called in the backup. This Job handles Limit of them, starting at
	// Offset; the one with offset 0 writes run.json.
	Databases []string `json:"databases"`
	Offset    int      `json:"offset"`
	Limit     int      `json:"limit"`
	// Targets is, for each of Databases, the name it is restored under.
	Targets []string `json:"targets,omitempty"`
	// Whole restores every database in run.json, in its order. Databases is then what the Jobs before this one worked on,
	// and Total and Digest are the number of databases the first one found and the digest of their list: a run.json that
	// does not agree is refused.
	Whole  bool   `json:"whole,omitempty"`
	Total  int    `json:"total,omitempty"`
	Digest string `json:"digest,omitempty"`
	// Deadline is when the run stops itself, cleans up and reports; zero means never. The activeDeadlineSeconds of the
	// Job must end later: Kubernetes then removes the pod, and the report can be lost with it.
	Deadline time.Time `json:"deadline,omitzero"`
}

// bound returns the context of the run: ctx, ended by the deadline if there is one.
func (c Config) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.Deadline.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, c.Deadline)
}

// LoadConfig reads and checks the Config file.
func LoadConfig(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read the worker configuration: %w", err)
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return Config{}, fmt.Errorf("decode the worker configuration: %w", err)
	}
	if err := c.validate(); err != nil {
		return Config{}, fmt.Errorf("worker configuration: %w", err)
	}
	return c, nil
}

func (c Config) validate() error {
	restore := c.Mode == ModeRestore
	switch {
	case !restore && c.Mode != ModeBackup:
		return fmt.Errorf("unknown mode %q", c.Mode)
	case len(c.Members) == 0:
		return errors.New("no members")
	case !restore && (c.BackupName == "" || c.Location.Namespace == "" || c.Location.Cluster == "" || c.Location.Run == ""):
		return errors.New("the backup name or the location is incomplete")
	case restore && c.Location.Prefix == "":
		return errors.New("the location of the backup is empty")
	case c.Limit < 1 || c.Limit > MaxDatabases:
		return fmt.Errorf("limit %d is not between 1 and %d", c.Limit, MaxDatabases)
	case c.Whole && (!restore || len(c.Databases) != c.Offset || (c.Offset > 0 && (c.Total <= c.Offset || c.Digest == ""))):
		return fmt.Errorf("offset %d does not continue the %d databases before it, of %d with digest %q", c.Offset, len(c.Databases), c.Total, c.Digest)
	case c.Whole:
		return nil
	case c.Offset < 0 || c.Offset >= len(c.Databases):
		return fmt.Errorf("offset %d is outside the %d databases", c.Offset, len(c.Databases))
	case restore && len(c.Targets) != len(c.Databases):
		return fmt.Errorf("%d targets for %d databases", len(c.Targets), len(c.Databases))
	}
	return nil
}

// part returns the part of a list over all databases of the run that this Job handles.
func (c Config) part(all []string) []string {
	return all[c.Offset:min(c.Offset+c.Limit, len(all))]
}

// selected returns the databases of this Job.
func (c Config) selected() []string { return c.part(c.Databases) }

// failAll is the report of a Job that could not start on any database.
func (c Config) failAll(message string) Report {
	if c.Whole {
		return Report{Total: c.Total, Refused: message}
	}
	names := c.selected()
	if c.Mode == ModeRestore {
		names = c.part(c.Targets)
	}
	rep := Report{Total: len(c.Databases)}
	for _, db := range names {
		rep.Items = append(rep.Items, Item{Name: db, Result: v1alpha1.ResultFailed, Message: message})
	}
	return rep
}

// Deps is what a run works with.
type Deps struct {
	Client arcade.Client
	Store  objectstore.Store
	Log    logr.Logger
	// Now and Wait default to the real clock. Wait returns the error of ctx when ctx ends first.
	Now  func() time.Time
	Wait func(ctx context.Context, d time.Duration) error
}

func (d Deps) withDefaults() Deps {
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Wait == nil {
		d.Wait = func(ctx context.Context, pause time.Duration) error {
			t := time.NewTimer(pause)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		}
	}
	return d
}

// Main runs the worker and returns the exit code: 0 whenever a report was written, whatever it says. ctx must end at
// SIGTERM. It returns 1 without a usable configuration, when there is no database to report on, and when the results do
// not fit into a report: the termination message is then an error text, which DecodeReport returns as an error.
//
// The grace period of the pod, and the time between Config.Deadline and the activeDeadlineSeconds of the Job, must leave
// time to finish: aborting an upload takes up to 30 seconds and deleting the archive up to 15.
//
// The logger is the one in ctx.
func Main(ctx context.Context, configPath, terminationLog string) int {
	log := logr.FromContextOrDiscard(ctx)
	cfg, err := LoadConfig(configPath)
	if err != nil {
		log.Error(err, "Cannot start")
		return 1
	}
	ctx, cancel := cfg.bound(ctx)
	defer cancel()
	encoded := execute(ctx, cfg).Encode()
	if err := os.WriteFile(terminationLog, encoded, 0o644); err != nil {
		log.Error(err, "Cannot write the report")
		return 1
	}
	if _, err := DecodeReport(encoded); err != nil {
		log.Error(err, "The report does not carry the results")
		return 1
	}
	return 0
}

func execute(ctx context.Context, cfg Config) Report {
	log := logr.FromContextOrDiscard(ctx)
	password, err := os.ReadFile(cfg.PasswordFile)
	if err == nil && len(password) == 0 {
		err = errors.New("the file is empty")
	}
	if err != nil {
		log.Error(err, "Cannot read the ArcadeDB password")
		return cfg.failAll("cannot read the ArcadeDB password: " + err.Error())
	}
	store, err := objectstore.NewS3(ctx, cfg.S3)
	if err != nil {
		log.Error(err, "Cannot use the object store")
		return cfg.failAll("cannot use the object store: " + err.Error())
	}
	var ca []byte
	if cfg.CA != "" {
		ca = []byte(cfg.CA)
	}
	httpClient, err := arcade.HTTPClient(ca)
	if err != nil {
		log.Error(err, "Cannot verify the members")
		return cfg.failAll("cannot verify the members: " + err.Error())
	}
	deps := Deps{Client: arcade.NewDriversClient(cfg.User, string(password), httpClient), Store: store, Log: log}
	if cfg.Mode == ModeRestore {
		return RunRestore(ctx, cfg, deps)
	}
	return RunBackup(ctx, cfg, deps)
}

// failure is the message for err, which kept something from being done. After the end of ctx every call fails with some
// form of "context canceled", and the reason for that end says more.
func failure(ctx context.Context, notDone string, err error) string {
	switch {
	case ctx.Err() == nil:
		return err.Error()
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return notDone + ": the run reached its time limit"
	}
	return notDone + ": the worker was told to stop (the run was deleted or reached its time limit)"
}

// cluster finds the leader among the members of a run.
type cluster struct {
	members map[string]string
	client  arcade.ArcadeClient
	now     func() time.Time
	wait    func(ctx context.Context, d time.Duration) error
}

// leader asks every member and returns the pod that leads: the only one that says so, if no other member names someone
// else. During a change of leader there is none for a moment.
func (c cluster) leader(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()
	pods := make([]string, 0, len(c.members))
	for pod := range c.members {
		pods = append(pods, pod)
	}
	slices.Sort(pods)
	answers, errs := make([]*arcade.Member, len(pods)), make([]error, len(pods))
	var wg sync.WaitGroup
	for i, pod := range pods {
		wg.Go(func() { answers[i], errs[i] = c.client.Status(ctx, c.members[pod]) })
	}
	wg.Wait()

	claimant := -1
	for i, m := range answers {
		if m == nil || !m.IsLeader {
			continue
		}
		if claimant >= 0 {
			return "", fmt.Errorf("both %s and %s say they lead", pods[claimant], pods[i])
		}
		claimant = i
	}
	if claimant < 0 {
		return "", errors.Join(append([]error{errors.New("no member says it leads")}, errs...)...)
	}
	for i, m := range answers {
		if m != nil && m.LeaderID != "" && m.LeaderID != answers[claimant].PeerID {
			return "", fmt.Errorf("%s says it leads, but %s names another leader", pods[claimant], pods[i])
		}
	}
	return pods[claimant], nil
}

// errNoLeader means the bounded wait for a leader is over. It is not tried a second time.
var errNoLeader = errors.New("no leader that answers")

// onLeader runs ask with the pod that leads, and returns that pod and the error of ask. The answer counts only when the
// same pod still leads afterwards, because a follower forwards some questions; otherwise ask runs again, after a pause,
// on the leader of that moment. It gives up at the first failure after leaderWait, the time of the questions included,
// and when ctx ends.
func (c cluster) onLeader(ctx context.Context, ask func(pod string) error) (string, error) {
	start := c.now()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		pod, err := c.leader(ctx)
		if err == nil {
			err = ask(pod)
			after, lerr := c.leader(ctx)
			switch {
			case lerr != nil:
				err = lerr
			case after != pod:
				err = fmt.Errorf("the leader changed from %s to %s", pod, after)
			case !errors.Is(err, arcade.ErrConnectionLost):
				return pod, err
			}
		}
		if c.now().Sub(start) >= leaderWait {
			return "", fmt.Errorf("%w within %s: %w", errNoLeader, leaderWait, err)
		}
		if err := c.wait(ctx, pollInterval); err != nil {
			return "", err
		}
	}
}
