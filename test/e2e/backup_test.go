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
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	everyMinute    = "* * * * *"
	reasonPaused   = "Paused"
	operatorDeploy = "deployment/arcadedb-operator"
	orders         = "orders" // a database
	answerLost     = "connection lost before the answer"
)

// leaderLost is what a restore may fail with when its leader dies: arcade.ErrConnectionLost, arcade.ErrOutcomeUnknown,
// and the refusal of a server whose leadership has moved.
var leaderLost = []string{
	answerLost, "the server does not know the outcome", "Please retry the restore on the current leader",
}

var (
	// Two images that both can be backed up: a server has the download endpoint since 27.1.1.
	// TODO: pin both to releases once there are two with the endpoint. Until then they are one image under two tags.
	backupImage        = envOr("E2E_BACKUP_IMAGE", "arcadedata/arcadedb:27.1.1-SNAPSHOT")
	backupUpgradeImage = envOr("E2E_BACKUP_UPGRADE_IMAGE", "arcadedata/arcadedb:27.1.1-SNAPSHOT-e2e")
)

// TestScheduledBackupAndRestoreUnderANewName: a schedule backs up three databases, one with a difficult name, and a
// restore brings them back under new names with every record. Turning the backups on restarts no pod, no archive stays
// on a pod, a database is never overwritten, the metrics are there, and the backups go with their schedule.
func TestScheduledBackupAndRestoreUnderANewName(t *testing.T) {
	const difficult = "sales 50%+ü"
	s3 := openStore(t)
	ns := newClusterOf(t, "e2e-schedule", backupImage, 3, fetchesLocalURLs)
	waitAvailable(t, ns, 3)
	records := map[string]int{orders: 1500, "customers": 20, difficult: 7}
	for db, n := range records {
		createDatabase(t, ns, db, n, 100)
	}

	template, pods := statefulSet(t, ns), podIdentities(t, ns)
	setS3Secret(t, ns, s3OperatorSecret)
	setDefaultDestination(t, ns)
	waitAvailable(t, ns, 3)

	schedule := createSchedule(t, ns, "minutely")
	var b *v1alpha1.ArcadeDBBackup
	waitFor(t, runTimeout, "a finished scheduled backup", func() (bool, string) {
		for _, found := range scheduledBackups(t, ns, schedule) {
			if finished(found.Status.Phase) {
				b = &found
				return true, ""
			}
		}
		return false, "none has finished"
	})
	suspend(t, schedule)
	st := wantPhase(t, b, v1alpha1.PhaseSucceeded, "3 databases")
	if names := resultNames(st); !slices.Equal(names, slices.Sorted(maps.Keys(records))) {
		t.Errorf("the backup has the databases %q", names)
	}
	s3.holds(st)
	s3.enforcesPolicy(st.Databases[0].Key)
	var manifest worker.Manifest
	if err := json.Unmarshal(s3.get(locationPath(st)+"/run.json"), &manifest); err != nil || len(manifest.Databases) != 3 {
		t.Errorf("run.json is %+v (error %v)", manifest, err)
	}
	noArchiveLeft(t, ns, 3, st.Databases...)

	after := statefulSet(t, ns)
	if template.Generation != after.Generation || !apiequality.Semantic.DeepEqual(template.Spec, after.Spec) {
		t.Errorf("spec.backup changed the StatefulSet:\n%+v\n%+v", template.Spec, after.Spec)
	}
	if after := podIdentities(t, ns); !maps.Equal(pods, after) {
		t.Errorf("pods restarted: %v -> %v", pods, after)
	}
	waitFor(t, time.Minute, "BackupFailing=False", func() (bool, string) {
		c := getCluster(t, ns)
		return meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionBackupFailing), describe(c)
	})
	checkBackupMetrics(t, ns, "minutely")

	source := v1alpha1.RestoreSource{BackupRef: b.Name}
	restored := map[string]int{}
	targets := make([]v1alpha1.RestoreDatabase, 0, len(records))
	for i, db := range slices.Sorted(maps.Keys(records)) {
		target := fmt.Sprintf("restored%d", i)
		targets = append(targets, v1alpha1.RestoreDatabase{Name: db, TargetName: target})
		restored[target] = records[db]
	}
	wantPhase(t, createRestore(t, ns, "new-names", source, targets...), v1alpha1.PhaseSucceeded, "3 databases")
	checkRecords(t, ns, podNames(3), restored)
	checkRecords(t, ns, podNames(3), records)

	t.Run("an existing database is not overwritten", func(t *testing.T) {
		createDatabase(t, ns, "fresh", 3, 10)
		again := createRestore(t, ns, "existing", source,
			v1alpha1.RestoreDatabase{Name: orders, TargetName: "fresh"},
			v1alpha1.RestoreDatabase{Name: orders, TargetName: "orders2"})
		st := wantPhase(t, again, v1alpha1.PhasePartiallyFailed, "1 of 2 databases failed: fresh")
		if msg := st.Databases[0].Message; !strings.Contains(msg, "is never overwritten") {
			t.Errorf("the message of the failed database is %q", msg)
		}
		checkRecords(t, ns, podNames(3), map[string]int{"fresh": 3, "orders2": records[orders]})
	})
	noSecretShown(t, ns)

	t.Run("the backups go with their schedule, the archives stay", func(t *testing.T) {
		if err := k8s.Delete(context.Background(), schedule); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 2*time.Minute, "no backup of the deleted schedule", func() (bool, string) {
			left := scheduledBackups(t, ns, schedule)
			return len(left) == 0, fmt.Sprintf("%d left", len(left))
		})
		s3.holds(&b.Status.RunStatus)
	})
}

// TestRebuildFromTheBucketAlone: the namespace with the cluster, its volumes and its backup objects is gone. A new
// cluster gets everything back from the bucket. There are more databases than one Job takes. An incomplete backup is
// refused as a whole.
func TestRebuildFromTheBucketAlone(t *testing.T) {
	const databases = worker.MaxDatabases + 2
	s3 := openStore(t)
	old := newClusterOf(t, "e2e-lost", backupImage, 1)
	waitAvailable(t, old, 1)
	records := map[string]int{}
	for i := range databases {
		db := fmt.Sprintf("tenant%02d", i)
		records[db] = 10 + i
		createDatabase(t, old, db, records[db], 100)
	}
	setS3Secret(t, old, s3OperatorSecret)
	dest, all := destination(), fmt.Sprintf("%d databases", databases)
	st := wantPhase(t, createBackup(t, old, "last", &dest), v1alpha1.PhaseSucceeded, all)
	if st.Jobs != 2 {
		t.Errorf("the backup took %d Jobs, want 2", st.Jobs)
	}
	noArchiveLeft(t, old, 1, st.Databases...)
	noSecretShown(t, old)
	deleteNamespace(t, old)

	// From here on the test knows the bucket only.
	var path string
	for _, key := range s3.keys(s3Prefix + "/" + old + "/" + clusterName + "/") {
		if p, ok := strings.CutSuffix(key, "/run.json"); ok {
			path = p
		}
	}
	if path == "" {
		t.Fatalf("the bucket has no run.json of %s", old)
	}
	ns := newClusterOf(t, "e2e-rebuilt", backupImage, 3, fetchesLocalURLs)
	waitAvailable(t, ns, 3)
	setS3Secret(t, ns, s3OperatorSecret)
	source := v1alpha1.RestoreSource{S3: &v1alpha1.S3Source{S3Destination: dest, Path: path}}

	// An archive without its description is one that was not verified.
	description := path + "/tenant03.json"
	saved := s3.get(description)
	s3.remove(description)
	wantPhase(t, createRestore(t, ns, "incomplete", source), v1alpha1.PhaseFailed, "tenant03")
	if found := listDatabases(t, ns, podNames(1)[0]); len(found) != 0 {
		t.Errorf("the refused restore created %v", found)
	}
	s3.put(description, saved)

	st = wantPhase(t, createRestore(t, ns, "everything", source), v1alpha1.PhaseSucceeded, all)
	if st.Jobs != 2 {
		t.Errorf("the restore took %d Jobs, want 2", st.Jobs)
	}
	checkRecords(t, ns, podNames(3), records)
	noSecretShown(t, ns)
}

// TestWrongCredentialsSetBackupFailing: a scheduled backup with a wrong S3 key fails before it makes an archive, and
// the cluster says so. With the right key the condition goes away. With a key that may not write archives the backup
// fails after the server has made one, and that one is deleted.
func TestWrongCredentialsSetBackupFailing(t *testing.T) {
	s3 := openStore(t)
	ns := newClusterOf(t, "e2e-credentials", backupImage, 1)
	waitAvailable(t, ns, 1)
	createDatabase(t, ns, orders, 10, 100)
	setS3Secret(t, ns, s3WrongSecret)
	setDefaultDestination(t, ns)
	waitAvailable(t, ns, 1)

	schedule := createSchedule(t, ns, "minutely")
	waitFor(t, runTimeout, "BackupFailing=True", func() (bool, string) {
		c := getCluster(t, ns)
		cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionBackupFailing)
		return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == "BackupFailed" &&
			strings.Contains(cond.Message, "minutely") && strings.Contains(cond.Message, orders), describe(c)
	})
	noArchiveLeft(t, ns, 1)
	if keys := s3.keys(s3Prefix + "/" + ns + "/"); len(keys) > 0 {
		t.Errorf("the bucket has %v", keys)
	}
	for _, b := range scheduledBackups(t, ns, schedule) {
		if finished(b.Status.Phase) {
			wantPhase(t, &b, v1alpha1.PhaseFailed, "1 of 1 databases failed")
		}
	}
	noSecretShown(t, ns, s3WrongSecret)

	setS3Secret(t, ns, s3OperatorSecret)
	waitFor(t, runTimeout, "BackupFailing=False", func() (bool, string) {
		c := getCluster(t, ns)
		return meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionBackupFailing), describe(c)
	})
	suspend(t, schedule)

	setS3Keys(t, ns, s3NoArchiveID, s3NoArchiveSecret)
	b := createBackup(t, ns, "no-upload", nil)
	st := wantPhase(t, b, v1alpha1.PhaseFailed, "1 of 1 databases failed")
	if msg := st.Databases[0].Message; !strings.Contains(msg, "AccessDenied") {
		t.Errorf("the upload failed with %q", msg)
	}
	log := workerLog(t, b)
	for _, want := range []string{"Wrote run.json", "Uploading the archive", "Deleted the archive from the node"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log of the worker does not say %q:\n%s", want, log)
		}
	}
	if keys := s3.keys(locationPath(st) + "/"); !slices.Equal(keys, []string{locationPath(st) + "/run.json"}) {
		t.Errorf("the bucket has %v", keys)
	}
	s3.noUnfinishedUploads(locationPath(st))
	noArchiveLeft(t, ns, 1)
	noSecretShown(t, ns, s3WrongSecret, s3NoArchiveSecret)
}

// TestLeaderChangeDuringABackup changes the leader while a backup, and then a restore, is at work on the server, and
// also deletes a running backup. Every run ends, what its status says is true, and no archive is left that the status
// does not tell of.
func TestLeaderChangeDuringABackup(t *testing.T) {
	const db, records, payload = "large", 20000, 10 << 10
	s3 := openStore(t)
	// The limit makes the server write an archive for more than ten seconds, however fast the machine is.
	ns := newClusterOf(t, "e2e-leader", backupImage, 3, fetchesLocalURLs, func(spec *v1alpha1.ArcadeDBClusterSpec) {
		spec.HA.ExtraArgs = append(spec.HA.ExtraArgs, "-Darcadedb.backup.maxMBPerSecond=15")
	})
	waitAvailable(t, ns, 3)
	start := time.Now()
	createDatabase(t, ns, db, records, payload)
	t.Logf("wrote %d MiB in %s", records*payload>>20, time.Since(start).Round(time.Second))
	setS3Secret(t, ns, s3OperatorSecret)
	setDefaultDestination(t, ns)
	waitAvailable(t, ns, 3)

	t.Run("the leadership moves", func(t *testing.T) {
		b, old := startBackup(t, ns, "moved")
		c := getCluster(t, ns)
		i := slices.IndexFunc(c.Status.Members, func(m v1alpha1.MemberStatus) bool { return m.Pod != old })
		to := c.Status.Members[i]
		pf := startPortForward(t, ns, "pod/"+old)
		defer pf.stop()
		cl := arcade.NewDriversClient("root", rootPassword, nil)
		if err := cl.TransferLeadership(context.Background(), pf.url(), to.PeerID, 30*time.Second); err != nil {
			t.Fatalf("move the leadership from %s to %s: %v", old, to.Pod, err)
		}
		if files := archivesOn(t, ns, old); !slices.ContainsFunc(files, unfinishedArchive) {
			t.Fatalf("the backup was over before the leadership moved: %v", files)
		}
		t.Logf("the leadership moved from %s to %s", old, to.Pod)
		st := wantPhase(t, b, v1alpha1.PhaseSucceeded, "1 databases")
		s3.holds(st)
		noArchiveLeft(t, ns, 3, st.Databases...)
		waitAvailable(t, ns, 3)
	})

	t.Run("the leader dies", func(t *testing.T) {
		b, old := startBackup(t, ns, "killed")
		killPod(t, ns, old)
		st := wantPhase(t, b, v1alpha1.PhaseSucceeded, "1 databases")
		s3.holds(st)
		waitAvailable(t, ns, 3)
		noArchiveLeft(t, ns, 3, st.Databases...)
	})

	t.Run("the backup is deleted", func(t *testing.T) {
		b, pod := startBackup(t, ns, "deleted")
		report := deleteRunning(t, ns, b)
		// The server goes on with the archive, and nobody is left to delete it: the Event has to say so.
		waitFor(t, time.Minute, "the archive finished on "+pod, func() (bool, string) {
			files := archivesOn(t, ns, pod)
			return slices.ContainsFunc(files, func(f string) bool { return strings.HasSuffix(f, ".zip") }), fmt.Sprint(files)
		})
		events, err := kubectl("-n", ns, "get", "events", "--field-selector=reason=Cancelled",
			"-o", "jsonpath={.items[*].message}")
		if err != nil || !strings.Contains(events, "may be left on the database pods") {
			t.Errorf("the Events do not tell of the archive on %s: %q (error %v)", pod, events, err)
		}
		if len(report.Items) != 1 || !strings.Contains(report.Items[0].Message, "told to stop") {
			t.Errorf("the worker reported %+v", report)
		}
		claimReleased(t, ns)
		if jobs := jobsOf(t, b); len(jobs) > 0 {
			t.Errorf("%d Jobs are left", len(jobs))
		}
		s3.noUnfinishedUploads(s3Prefix + "/" + ns + "/")
	})

	t.Run("the leader dies during a restore", func(t *testing.T) {
		// What the status says must be true, whatever the server did at that moment. The server can have answered before
		// it died, and a restore may fail when the second command meets a cluster that has not settled. So this goes on
		// until a restore has lost its answer, which the log of the worker says, and has succeeded.
		// About every second server had answered, which costs half a minute.
		for try := range 8 {
			target := fmt.Sprintf("copy%d", try)
			r := restoreAndKill(t, ns, db, target)
			// The worker looks ten minutes for what the lost command did before it sends another one.
			waitFor(t, 10*time.Minute+runTimeout, "the end of the restore", func() (bool, string) {
				if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(r), r); err != nil {
					t.Fatal(err)
				}
				return finished(r.Status.Phase), describeStatus(&r.Status.RunStatus)
			})
			waitAvailable(t, ns, 3)
			checkRecords(t, ns, podNames(3), map[string]int{db: records})
			if msg := r.Status.Databases[0].Message; r.Status.Phase == v1alpha1.PhaseFailed {
				t.Logf("%s failed: %s", r.Name, msg)
				if !slices.ContainsFunc(leaderLost, func(known string) bool { return strings.Contains(msg, known) }) {
					t.Errorf("%s failed for a reason that has nothing to do with the leader: %s", r.Name, msg)
				}
				for _, pod := range podNames(3) {
					if slices.Contains(listDatabases(t, ns, pod), target) && !strings.Contains(msg, "may still finish") {
						t.Errorf("%s has %s, which the status calls not restored: %s", pod, target, msg)
					}
				}
				continue
			}
			wantPhase(t, r, v1alpha1.PhaseSucceeded, "1 databases")
			checkRecords(t, ns, podNames(3), map[string]int{target: records})
			if strings.Contains(workerLog(t, r), answerLost) {
				return
			}
			t.Logf("%s: the server had answered before it died", r.Name)
			dropDatabase(t, ns, target) // it has 200 MiB on every member
		}
		t.Error("no restore lost its answer")
	})
	noSecretShown(t, ns)
}

// TestPreUpgradeBackupAndUpgrade: a new image waits for its backup. A backup that fails pauses the upgrade, and the
// resume annotation takes another one. A broken image is taken back without one. The operator stops and a pod is
// deleted after a backup has done its work and before the upgrade starts: the pod comes back on the old image, the
// backup is not repeated, and the upgrade completes.
func TestPreUpgradeBackupAndUpgrade(t *testing.T) {
	const broken = "arcadedata/arcadedb:e2e-there-is-no-such-tag"
	s3 := openStore(t)
	ns := newClusterOf(t, "e2e-preupgrade", backupImage, 3, func(spec *v1alpha1.ArcadeDBClusterSpec) {
		spec.Backup = &v1alpha1.BackupDefaults{Destination: destination()}
		spec.UpgradePolicy.PreUpgradeBackup = true
	})
	setS3Secret(t, ns, s3WrongSecret)
	waitAvailable(t, ns, 3)
	createDatabase(t, ns, orders, 100, 100)
	pods := podIdentities(t, ns)

	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"image":%q}}`, broken))
	waitFor(t, runTimeout, "an upgrade paused for its backup", func() (bool, string) {
		c := getCluster(t, ns)
		up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
		return up != nil && up.Reason == reasonPaused && strings.Contains(up.Message, "arcadedb.com/resume-upgrade") &&
			meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionDegraded), describe(c)
	})
	if after := podIdentities(t, ns); !maps.Equal(pods, after) {
		t.Errorf("pods restarted although the backup failed: %v -> %v", pods, after)
	}

	setS3Secret(t, ns, s3OperatorSecret)
	mustKubectl(t, "-n", ns, "annotate", "arcadedbcluster", clusterName, "arcadedb.com/resume-upgrade=true")
	waitFor(t, runTimeout, "a pod on the broken image", func() (bool, string) {
		stuck := func(p corev1.Pod) bool { return p.Spec.Containers[0].Image == broken }
		return slices.ContainsFunc(memberPods(t, ns), stuck), describe(getCluster(t, ns))
	})
	backups := ownedBackups(t, ns)
	if len(backups) != 2 || backups[1].Status.Phase != v1alpha1.PhaseSucceeded {
		t.Fatalf("want a failed backup and one that succeeded, got %d: %+v", len(backups), backups)
	}
	s3.holds(&backups[1].Status.RunStatus)

	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"image":%q}}`, backupImage))
	waitUpgraded(t, ns, backupImage)
	if n := len(ownedBackups(t, ns)); n != 2 {
		t.Errorf("taking the broken image back made a backup: there are %d", n)
	}

	operatorLog := followOperatorLog(t)
	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"image":%q}}`, backupUpgradeImage))
	var b *v1alpha1.ArcadeDBBackup
	waitFor(t, runTimeout, "a running backup", func() (bool, string) {
		if backups = ownedBackups(t, ns); len(backups) == 3 && backups[2].Status.Phase != v1alpha1.PhasePending {
			b = &backups[2]
			return b.Status.Jobs > 0, describeStatus(&b.Status.RunStatus)
		}
		return false, fmt.Sprintf("%d backups", len(backups))
	})
	startOperator := stopOperator(t)
	log := operatorLog()
	if !strings.Contains(log, b.Name) || !strings.Contains(log, "Stopping and waiting for") {
		t.Errorf("the log of the stopped operator is not complete, it has %d bytes", len(log))
	}
	noSecretIn(t, "the log of the stopped operator", log, s3WrongSecret)
	waitFor(t, runTimeout, "the end of the Job of the backup", func() (bool, string) {
		jobs := jobsOf(t, b)
		return len(jobs) == 1 && jobs[0].Status.Succeeded == 1, fmt.Sprintf("%d Jobs", len(jobs))
	})
	if st := getBackup(t, ns, b.Name).Status; finished(st.Phase) {
		t.Fatalf("the operator saw the end of the backup before it stopped: %s", describeStatus(&st.RunStatus))
	}
	victim := podNames(3)[1]
	killPod(t, ns, victim)
	waitFor(t, stepTimeout, "the deleted pod back on the old image", func() (bool, string) {
		p := &corev1.Pod{}
		if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: victim}, p); err != nil {
			return false, err.Error()
		}
		if image := p.Spec.Containers[0].Image; image != backupImage {
			t.Fatalf("%s came back on %s before the upgrade", victim, image)
		}
		return podReady(p), string(p.Status.Phase)
	})
	upgradeStart := time.Now()
	startOperator()
	waitUpgraded(t, ns, backupUpgradeImage)
	t.Logf("the upgrade took %s", time.Since(upgradeStart).Round(time.Second))

	st := wantPhase(t, b, v1alpha1.PhaseSucceeded, "1 databases")
	s3.holds(st)
	if n := len(ownedBackups(t, ns)); n != 3 || st.Jobs != 1 {
		t.Errorf("there are %d backups and the last one took %d Jobs, want 3 and 1", n, st.Jobs)
	}
	if n := eventCount(t, ns, upgradeStart, "UpgradePod"); n != 3 {
		t.Errorf("%d UpgradePod events, want 3", n)
	}
	checkRecords(t, ns, podNames(3), map[string]int{orders: 100})
	noArchiveLeft(t, ns, 3)
	noSecretShown(t, ns, s3WrongSecret)
}

// workerLog returns what the workers of a run have logged.
func workerLog(t *testing.T, run client.Object) string {
	t.Helper()
	log, err := kubectl("-n", run.GetNamespace(), "logs", "-l", "arcadedb.com/run-uid="+string(run.GetUID()), "--tail=-1")
	if err != nil {
		t.Fatalf("read the log of the worker: %v: %s", err, log)
	}
	return log
}

// setDefaultDestination sets spec.backup of the cluster to the test bucket.
func setDefaultDestination(t *testing.T, ns string) {
	t.Helper()
	spec := map[string]any{"backup": v1alpha1.BackupDefaults{Destination: destination()}}
	patch, err := json.Marshal(map[string]any{"spec": spec})
	if err != nil {
		t.Fatal(err)
	}
	patchCluster(t, ns, string(patch))
}

func statefulSet(t *testing.T, ns string) *appsv1.StatefulSet {
	t.Helper()
	sts := &appsv1.StatefulSet{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: clusterName}, sts); err != nil {
		t.Fatal(err)
	}
	return sts
}

// createSchedule creates a schedule with a run every minute, to the destination of the cluster.
func createSchedule(t *testing.T, ns, name string) *v1alpha1.ArcadeDBBackupSchedule {
	t.Helper()
	s := &v1alpha1.ArcadeDBBackupSchedule{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: v1alpha1.ArcadeDBBackupScheduleSpec{
			Schedule: everyMinute, Template: v1alpha1.ArcadeDBBackupSpec{ClusterRef: clusterName},
		},
	}
	if err := k8s.Create(context.Background(), s); err != nil {
		t.Fatalf("create schedule %s: %v", name, err)
	}
	return s
}

func suspend(t *testing.T, s *v1alpha1.ArcadeDBBackupSchedule) {
	t.Helper()
	mustKubectl(t, "-n", s.Namespace, "patch", "arcadedbbackupschedule", s.Name, "--type=merge",
		"-p", `{"spec":{"suspend":true}}`)
}

// backupsWhere returns the backups in ns that belong to the object with the given uid, oldest first.
func backupsWhere(t *testing.T, ns string, owner client.Object) []v1alpha1.ArcadeDBBackup {
	t.Helper()
	list := &v1alpha1.ArcadeDBBackupList{}
	if err := k8s.List(context.Background(), list, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	own := slices.DeleteFunc(list.Items, func(b v1alpha1.ArcadeDBBackup) bool { return !metav1.IsControlledBy(&b, owner) })
	slices.SortFunc(own, func(a, b v1alpha1.ArcadeDBBackup) int {
		return a.CreationTimestamp.Compare(b.CreationTimestamp.Time)
	})
	return own
}

func scheduledBackups(t *testing.T, ns string, s *v1alpha1.ArcadeDBBackupSchedule) []v1alpha1.ArcadeDBBackup {
	t.Helper()
	return backupsWhere(t, ns, s)
}

// ownedBackups returns the backups the operator took before upgrades.
func ownedBackups(t *testing.T, ns string) []v1alpha1.ArcadeDBBackup {
	t.Helper()
	return backupsWhere(t, ns, getCluster(t, ns))
}

func getBackup(t *testing.T, ns, name string) *v1alpha1.ArcadeDBBackup {
	t.Helper()
	b := &v1alpha1.ArcadeDBBackup{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, b); err != nil {
		t.Fatal(err)
	}
	return b
}

func resultNames(st *v1alpha1.RunStatus) []string {
	names := make([]string, len(st.Databases))
	for i, d := range st.Databases {
		names[i] = d.Name
	}
	slices.Sort(names)
	return names
}

func unfinishedArchive(file string) bool { return strings.HasSuffix(file, ".partial") }

// startBackup creates a backup, waits until a server writes its archive, and returns the pod of the server. The
// progress endpoint does not list a backup that was triggered, so a new file says it.
func startBackup(t *testing.T, ns, name string) (b *v1alpha1.ArcadeDBBackup, pod string) {
	t.Helper()
	before := map[string][]string{} // a server that was killed leaves an unfinished file
	for _, pod = range podNames(3) {
		before[pod] = archivesOn(t, ns, pod)
	}
	b = createBackup(t, ns, name, nil)
	waitFor(t, runTimeout, "an archive being written for "+name, func() (bool, string) {
		for _, pod = range podNames(3) {
			if slices.ContainsFunc(archivesOn(t, ns, pod), func(file string) bool {
				return unfinishedArchive(file) && !slices.Contains(before[pod], file)
			}) {
				t.Logf("%s: %s writes the archive", name, pod)
				return true, ""
			}
		}
		st := &getBackup(t, ns, b.Name).Status
		if finished(st.Phase) {
			t.Fatalf("%s ended before it was seen at work: %s", b.Name, describeStatus(&st.RunStatus))
		}
		return false, describeStatus(&st.RunStatus)
	})
	return b, pod
}

// restoreAndKill restores db of the backup "moved" under the name target, and kills the server once it is at work.
func restoreAndKill(t *testing.T, ns, db, target string) *v1alpha1.ArcadeDBRestore {
	t.Helper()
	cl := arcade.NewDriversClient("root", rootPassword, nil)
	urls := map[string]string{}
	for _, pod := range podNames(3) {
		pf := startPortForward(t, ns, "pod/"+pod)
		defer pf.stop()
		urls[pod] = pf.url()
	}
	r := createRestore(t, ns, target, v1alpha1.RestoreSource{BackupRef: "moved"},
		v1alpha1.RestoreDatabase{Name: db, TargetName: target})
	deadline := time.Now().Add(runTimeout)
	for time.Now().Before(deadline) {
		for pod, url := range urls {
			running, err := cl.RunningOperations(context.Background(), url, target)
			if err == nil && len(running) > 0 {
				killPod(t, ns, pod)
				t.Logf("%s: %v was running", target, running)
				return r
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s was not at work within %s", target, runTimeout)
	return nil
}

// killPod deletes a pod without giving it time to stop.
func killPod(t *testing.T, ns, pod string) {
	t.Helper()
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: pod}}
	if err := k8s.Delete(context.Background(), p, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("kill %s: %v", pod, err)
	}
	t.Logf("killed %s", pod)
}

// deleteRunning deletes a run whose worker is at work, waits until it is gone, and returns what the worker reported.
// The pod goes soon after its worker, so it is watched.
func deleteRunning(t *testing.T, ns string, run client.Object) worker.Report {
	t.Helper()
	start := time.Now()
	if err := k8s.Delete(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	var last string
	var report worker.Report
	deadline := start.Add(runTimeout)
	for {
		pods := &corev1.PodList{}
		if err := k8s.List(context.Background(), pods, client.InNamespace(ns), ofRun(run)); err != nil {
			t.Fatal(err)
		}
		for _, p := range pods.Items {
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Terminated != nil {
					last = cs.State.Terminated.Message
				}
			}
		}
		err := k8s.Get(context.Background(), client.ObjectKeyFromObject(run), run)
		if apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s is still there after %s: %s", run.GetName(), runTimeout, describeStatus(statusOf(run)))
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("%s was gone after %s; its worker said %q", run.GetName(), time.Since(start).Round(time.Second), last)
	report, err := worker.DecodeReport([]byte(last))
	if err != nil {
		t.Errorf("the worker left no readable report: %v", err)
	}
	return report
}

// waitUpgraded waits until every member runs image and no upgrade is open.
func waitUpgraded(t *testing.T, ns, image string) {
	t.Helper()
	waitFor(t, upgradeTimeout, "every member on "+image, func() (bool, string) {
		c := getCluster(t, ns)
		return upgradeFinished(t, ns, c, image) && c.Status.PreUpgrade == nil, describe(c)
	})
}

// stopOperator stops the operator and returns what starts it again, which happens at the end of the test at the latest.
func stopOperator(t *testing.T) (start func()) {
	t.Helper()
	scale := func(replicas string) {
		mustKubectl(t, "-n", operatorNS, "scale", operatorDeploy, "--replicas="+replicas)
	}
	start = func() {
		scale("1")
		mustKubectl(t, "-n", operatorNS, "rollout", "status", operatorDeploy, "--timeout=2m")
	}
	t.Cleanup(start)
	scale("0")
	waitFor(t, time.Minute, "no operator pod", func() (bool, string) {
		pods := &corev1.PodList{}
		if err := k8s.List(context.Background(), pods, client.InNamespace(operatorNS)); err != nil {
			t.Fatal(err)
		}
		return len(pods.Items) == 0, fmt.Sprintf("%d pods", len(pods.Items))
	})
	return start
}

// checkBackupMetrics reads the metrics of the operator as Prometheus does, and checks the four of a schedule whose last
// backup succeeded.
func checkBackupMetrics(t *testing.T, ns, schedule string) {
	t.Helper()
	const reader = "e2e-metrics-reader"
	t.Cleanup(func() {
		_, _ = kubectl("delete", "clusterrole,clusterrolebinding", reader, "--ignore-not-found")
	})
	mustKubectl(t, "create", "clusterrole", reader, "--verb=get", "--non-resource-url=/metrics")
	mustKubectl(t, "create", "clusterrolebinding", reader, "--clusterrole="+reader, "--serviceaccount="+ns+":default")
	token, err := kubectl("-n", ns, "create", "token", "default")
	if err != nil {
		t.Fatalf("create a token: %v: %s", err, token)
	}
	pf := startPortForwardTo(t, operatorNS, "svc/arcadedb-operator-metrics", 8443)
	defer pf.stop()
	// The operator signs its own certificate.
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}}
	var body []byte
	err = retry(time.Minute, func() error {
		req, err := http.NewRequest(http.MethodGet, "https://"+pf.addr()+"/metrics", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if body, err = io.ReadAll(resp.Body); err == nil && resp.StatusCode != http.StatusOK {
			err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
		return err
	})
	if err != nil {
		t.Fatalf("read the metrics: %v", err)
	}
	for name, zero := range map[string]bool{
		"last_success_timestamp_seconds": false, "duration_seconds": false, "bytes": false, "failed_databases": true,
	} {
		series := fmt.Sprintf(`arcadedb_operator_backup_%s{cluster=%q,namespace=%q,schedule=%q} `,
			name, clusterName, ns, schedule)
		_, value, ok := strings.Cut(string(body), series)
		value, _, _ = strings.Cut(value, "\n")
		if !ok || (value == "0") != zero {
			t.Errorf("metric %s is %q (found %v)", series, value, ok)
		}
	}
}
