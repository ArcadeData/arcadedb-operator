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

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

// quotedBackupMessage is how much of the message of the backup the cluster repeats: the rest must fit in an Event.
const quotedBackupMessage = 512

// upgradeGate says whether the StatefulSet keeps its pod template in this reconcile, and why.
type upgradeGate struct {
	// image is the one the pods keep; empty when the template follows the spec.
	image       string
	reason, msg string
	// err is why the backup could not be looked at or created. It must not keep the rest of the cluster from being looked after.
	err error
}

func (g upgradeGate) closed() bool { return g.image != "" }

// gateUpgrade decides whether the pod template may follow the spec: with upgradePolicy.preUpgradeBackup, an image other than
// the one in the StatefulSet needs a backup first. Progress lives in status.preUpgrade. Every step is one status write from
// the resourceVersion this reconcile read, made before anything that rests on it, so that a restarted operator goes on
// where the last one stopped, and neither a run nor a change of the spec slips in between. An error ends the reconcile.
//
// From the first image that needs the backup until every member runs the image of the spec is one upgrade with one backup.
// A further change of the image on the way follows without another one, also when pods were replaced already: the new
// version may have touched the data by then, so the backup that was taken is the only one of a state that the last completed
// image can read for sure, and a cluster whose new version is broken may be unable to take another.
func (r *ArcadeDBClusterReconciler) gateUpgrade(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	wanted := c.Spec.UpgradePolicy.PreUpgradeBackup && c.Spec.Backup != nil
	if p == nil && !wanted {
		return upgradeGate{}, nil
	}
	annotated := c.Annotations[AnnotationResumeUpgrade] == annotationOn
	if p != nil && p.Resumed {
		// The new attempt is stored. Until this is cleared the annotation is the one that asked for it.
		if annotated {
			return upgradeGate{}, r.dropResume(ctx, c)
		}
		p.Resumed = false
		if err := r.storeGate(ctx, c); err != nil {
			return upgradeGate{}, err
		}
		p = c.Status.PreUpgrade
	}

	want := c.EffectiveImage()
	have, replicas, err := r.imageInUse(ctx, c)
	if err != nil {
		return upgradeGate{}, err
	}
	switch {
	case p == nil:
		return r.closeGate(ctx, c, have, want, replicas)
	case p.Phase == v1alpha1.PreUpgradeReady && have == want && have == p.KeptImage:
		// Set back before the template changed, or after that and before a pod was replaced.
		c.Status.PreUpgrade = nil
		return upgradeGate{}, r.storeGate(ctx, c)
	case p.Phase == v1alpha1.PreUpgradeReady, p.Phase == v1alpha1.PreUpgradeStarted:
		return upgradeGate{}, r.followImage(ctx, c, want)
	case wanted && have != "" && have != want:
		if err := r.followImage(ctx, c, want); err != nil {
			return upgradeGate{}, err
		}
		return r.holdGate(ctx, c, have, annotated)
	case annotated && p.Phase == v1alpha1.PreUpgradePaused:
		// Nothing is wanted any more. The annotation was meant for this pause and goes first: it must not skip a later one.
		return upgradeGate{}, r.dropResume(ctx, c)
	}
	// Nothing is wanted any more; a backup that runs may finish.
	removeErr := r.removeUnstarted(ctx, c)
	if apierrors.IsConflict(removeErr) {
		// It changed since it was read, and may have started.
		return upgradeGate{}, removeErr
	}
	c.Status.PreUpgrade = nil
	// Whatever else refuses the deletion must not keep the upgrade from going on: this is the way out of a pause.
	return upgradeGate{err: removeErr}, r.storeGate(ctx, c)
}

// removeUnstarted deletes the backup of the stored attempt if it never started. Left alone it would run some day as an
// ordinary one, maybe after the upgrade, and an object named after the state before the upgrade would hold the data of the
// new version. The preconditions keep one that records its start at this moment. One that has only claimed the cluster by
// then goes before its first Job, and gives the claim back on the way.
func (r *ArcadeDBClusterReconciler) removeUnstarted(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	p := c.Status.PreUpgrade
	b := &v1alpha1.ArcadeDBBackup{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: p.BackupName}, b)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("get backup %s, which is not wanted any more: %w", p.BackupName, err)
	case (p.BackupUID != "" && b.UID != p.BackupUID) || !metav1.IsControlledBy(b, c) || !b.DeletionTimestamp.IsZero():
		return nil
	case (b.Status.Phase != "" && b.Status.Phase != v1alpha1.PhasePending) || b.Status.StartTime != nil:
		return nil
	case c.Status.ActiveRun != nil && ownBackup(c, *c.Status.ActiveRun):
		// Its start is about to be recorded.
		return nil
	}
	err = r.Delete(ctx, b, client.Preconditions{UID: &b.UID, ResourceVersion: &b.ResourceVersion})
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete backup %s, which is not wanted any more: %w", b.Name, err)
	}
	r.event(c, corev1.EventTypeNormal, "PreUpgradeBackupDeleted", "Deleted backup "+b.Name+", which had not started: no upgrade waits for it any more")
	return nil
}

// closeGate starts with the backup when the spec has another image than the pods, unless that upgrade is under way already.
func (r *ArcadeDBClusterReconciler) closeGate(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have, want string, replicas int32) (upgradeGate, error) {
	if have == "" || have == want {
		return upgradeGate{}, nil
	}
	if open, err := r.imageUpgradeOpen(ctx, c, have); err != nil || open {
		return upgradeGate{}, err
	}
	if replicas == 2 && c.Annotations[AnnotationAllowDisruptiveUpgrade] != annotationOn {
		// The upgrade would not start. A backup taken now would be old by then, and keep other runs out until then.
		return upgradeGate{image: have, reason: reasonNeedsThreeMembers, msg: needsThreeMembersMsg}, nil
	}
	c.Status.PreUpgrade = r.newAttempt(c, have, want)
	if err := r.storeGate(ctx, c); err != nil {
		return upgradeGate{}, err
	}
	return r.awaitBackup(ctx, c, have)
}

// holdGate goes on with the attempt that is stored, or with a pause.
func (r *ArcadeDBClusterReconciler) holdGate(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string, annotated bool) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	if p.Phase == v1alpha1.PreUpgradeBackup && annotated && c.Status.Upgrade == nil {
		// Nothing is paused that it could resume: it must not skip a later pause. With an upgrade open it may be meant for that one.
		return upgradeGate{}, r.dropResume(ctx, c)
	}
	if p.Phase == v1alpha1.PreUpgradeBackup || p.NotStarted {
		g, err := r.awaitBackup(ctx, c, have)
		if err != nil || c.Status.PreUpgrade.Phase != v1alpha1.PreUpgradePaused {
			return g, err
		}
	}
	return r.stayPaused(ctx, c, have, annotated)
}

// followImage keeps status.preUpgrade.image in line with the spec. The backup stays the same.
func (r *ArcadeDBClusterReconciler) followImage(ctx context.Context, c *v1alpha1.ArcadeDBCluster, want string) error {
	if c.Status.PreUpgrade.Image == want {
		return nil
	}
	c.Status.PreUpgrade.Image = want
	return r.storeGate(ctx, c)
}

// stayPaused keeps the gate closed until the resume annotation asks for another try. A backup that did not start in time is
// waited for once more, under the same name: a second one beside it would also run, whenever the cluster lets it.
func (r *ArcadeDBClusterReconciler) stayPaused(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string, annotated bool) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	if !annotated {
		return pausedGate(c, have), nil
	}
	msg := "Resumed the upgrade with a new backup instead of " + p.BackupName
	if p.NotStarted {
		msg = "Resumed the wait for backup " + p.BackupName
		waitAgain(p, r.metaNow())
	} else {
		p = r.newAttempt(c, have, p.Image)
		c.Status.PreUpgrade = p
	}
	p.Resumed = true
	if err := r.storeGate(ctx, c); err != nil {
		return upgradeGate{}, err
	}
	r.event(c, corev1.EventTypeNormal, "UpgradeResumed", msg)
	return upgradeGate{}, r.dropResume(ctx, c)
}

// waitAgain ends the pause for a backup that did not start in time.
func waitAgain(p *v1alpha1.PreUpgradeState, now metav1.Time) {
	p.Phase, p.NotStarted, p.Message, p.StartedAt = v1alpha1.PreUpgradeBackup, false, "", now
}

// findBackup returns the backup named in the status, nil when it was deleted, and creates it when that was not done yet.
// refused says that err is the answer to the creation.
func (r *ArcadeDBClusterReconciler) findBackup(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (b *v1alpha1.ArcadeDBBackup, refused bool, err error) {
	p := c.Status.PreUpgrade
	b = &v1alpha1.ArcadeDBBackup{}
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: p.BackupName}, b)
	switch {
	case apierrors.IsNotFound(err) && p.BackupUID != "":
		return nil, false, nil
	case apierrors.IsNotFound(err):
		b = preUpgradeBackup(c)
		if err := r.Create(ctx, b); err != nil {
			return nil, true, err
		}
		actionsTotal.WithLabelValues("pre_upgrade_backup").Inc()
		r.event(c, corev1.EventTypeNormal, "PreUpgradeBackup", fmt.Sprintf("Created backup %s before the upgrade to %s", b.Name, p.Image))
	case err != nil:
		return nil, false, err
	case p.BackupUID != "" && b.UID != p.BackupUID:
		return nil, false, nil
	}
	return b, false, nil
}

// awaitBackup creates the backup named in the status, or finds it, and opens the gate once it has succeeded. During a pause
// for a backup that did not start in time it only looks what became of it.
func (r *ArcadeDBClusterReconciler) awaitBackup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	if p.Phase == v1alpha1.PreUpgradePaused && p.BackupUID == "" {
		// It could not be created. The next try is up to the resume annotation.
		return pausedGate(c, have), nil
	}
	b, refused, err := r.findBackup(ctx, c)
	switch {
	case err != nil:
		why := "it cannot be read or created: " + bounded(err.Error(), quotedBackupMessage)
		g := waitingGate(c, have, why)
		if refused {
			var stored error
			if g, stored = r.awaitStart(ctx, c, have, why); stored != nil || g.reason == reasonPaused {
				return g, stored
			}
		}
		if !apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) {
			g.err = fmt.Errorf("backup %s before the upgrade: %w", c.Status.PreUpgrade.BackupName, err)
		}
		return g, nil
	case b == nil:
		return r.pauseForBackup(ctx, c, have, "was deleted", "")
	case !metav1.IsControlledBy(b, c):
		return r.pauseForBackup(ctx, c, have, "exists and does not belong to this cluster", "")
	}
	if p.BackupUID == "" {
		// The time it took to create it does not count.
		p.BackupUID, p.StartedAt = b.UID, r.metaNow()
		if err := r.storeGate(ctx, c); err != nil {
			return upgradeGate{}, err
		}
		p = c.Status.PreUpgrade
	}

	reason, msg := "", "it has not started"
	if cond := meta.FindStatusCondition(b.Status.Conditions, v1alpha1.ConditionSucceeded); cond != nil {
		reason, msg = cond.Reason, bounded(cond.Message, quotedBackupMessage)
	}
	switch {
	case b.Status.Phase == v1alpha1.PhaseSucceeded, b.Status.Phase == v1alpha1.PhaseFailed && reason == reasonNoDatabases:
		// The leader said that it has no database: there is nothing to lose, and no backup of it could ever succeed.
		p.Phase, p.NotStarted, p.Message = v1alpha1.PreUpgradeReady, false, ""
		return upgradeGate{}, r.storeGate(ctx, c)
	case runFinished(b.Status.Phase):
		return r.pauseForBackup(ctx, c, have, fmt.Sprintf("ended %s (%s: %s)", b.Status.Phase, reason, msg), reason)
	case !b.DeletionTimestamp.IsZero():
		return r.pauseForBackup(ctx, c, have, "was deleted", "")
	case p.Phase == v1alpha1.PreUpgradePaused:
		// When it starts after all, its claim ends the pause: see claimRun.
		return pausedGate(c, have), nil
	case b.Status.Phase == v1alpha1.PhaseRunning:
		// From here on its own timeout ends the wait.
		return waitingGate(c, have, msg), nil
	}
	return r.awaitStart(ctx, c, have, msg)
}

// awaitStart waits for a backup that has not started, and pauses the upgrade after upgradePolicy.stepTimeout: what keeps it
// from starting may never end by itself, such as a cluster that the new image is meant to repair. The time that something
// else is at work does not count. It is taken off in steps of at least half the timeout, not with a status write on every
// look, so that at least the other half is left when that work ends. Nor does the time count in which no operator ran, as
// nothing could start the backup then: the wait is measured from the first look of this process at the earliest.
func (r *ArcadeDBClusterReconciler) awaitStart(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have, why string) (upgradeGate, error) {
	r.firstWait.Do(func() { r.waitingSince = r.now() })
	p, limit := c.Status.PreUpgrade, stepTimeout(c)
	waited, busy := min(r.now().Sub(p.StartedAt.Time), r.now().Sub(r.waitingSince)), r.clusterAtWork(c)
	switch {
	case p.StartedAt.IsZero(), busy && waited > limit/2:
		p.StartedAt = r.metaNow()
		if err := r.storeGate(ctx, c); err != nil {
			return upgradeGate{}, err
		}
	case !busy && waited > limit:
		p.NotStarted = true
		return r.pauseWith(ctx, c, have, fmt.Sprintf("did not start within %s: %s; set annotation %s=\"true\" to wait for it once more, "+
			"or upgradePolicy.preUpgradeBackup to false to upgrade without it", limit, why, AnnotationResumeUpgrade))
	}
	return waitingGate(c, have, why), nil
}

// clusterAtWork reports whether the time the backup has waited does not count, because the cluster is busy:
//   - A run holds the claim. Another one ends by its timeout. When it is the backup itself, it has started, and only the
//     record of that is missing.
//   - A full restart is under way, which holds every run back.
//   - A scale-down is in progress. It has no timeout: a stuck one shows in its own condition, and the backup waits with it.
//   - A pod restarts for another change. This counts as long as no step of that restart timed out, also with pauseOnFailure
//     false, where a stuck one goes on looking for something to do and never pauses.
//   - A member is lost with its node, or being replaced, and that holds the backup back: see blocked.
func (r *ArcadeDBClusterReconciler) clusterAtWork(c *v1alpha1.ArcadeDBCluster) bool {
	u := c.Status.Upgrade
	return c.Status.ActiveRun != nil || c.Status.ScaleDown != nil || restartRuns(c) ||
		replacement.Engaged(&c.Status, r.now(), stepTimeout(c)) ||
		(u != nil && u.CurrentPod != "" && len(u.TimedOut) == 0 && !paused(c) && !r.stepTimedOut(c, u))
}

// pauseForBackup stops the upgrade until the resume annotation asks for another backup. It does so whatever
// upgradePolicy.pauseOnFailure says: that setting is about a pod that does not come back, which the upgrade can go past with
// the others. To go past the backup would change the data with nothing to go back to, which is what the option is there to
// prevent. Who does not want that turns the option off.
func (r *ArcadeDBClusterReconciler) pauseForBackup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have, problem, reason string) (upgradeGate, error) {
	wayOut := fmt.Sprintf("set annotation %s=\"true\" to take another one", AnnotationResumeUpgrade)
	if reason == reasonServerTooOld {
		wayOut = "set upgradePolicy.preUpgradeBackup to false for this upgrade"
	}
	c.Status.PreUpgrade.NotStarted = false
	return r.pauseWith(ctx, c, have, problem+"; "+wayOut)
}

func (r *ArcadeDBClusterReconciler) pauseWith(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have, problem string) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	p.Phase = v1alpha1.PreUpgradePaused
	p.Message = fmt.Sprintf("backup %s %s", p.BackupName, problem)
	if err := r.storeGate(ctx, c); err != nil {
		return upgradeGate{}, err
	}
	return pausedGate(c, have), nil
}

func pausedGate(c *v1alpha1.ArcadeDBCluster, have string) upgradeGate {
	p := c.Status.PreUpgrade
	return upgradeGate{image: have, reason: reasonPaused, msg: fmt.Sprintf("the upgrade to %s is paused: %s", p.Image, p.Message)}
}

func waitingGate(c *v1alpha1.ArcadeDBCluster, have, msg string) upgradeGate {
	p := c.Status.PreUpgrade
	return upgradeGate{image: have, reason: reasonWaitingForBackup,
		msg: fmt.Sprintf("the upgrade to %s, with every other change of the pod template, waits for backup %s: %s", p.Image, p.BackupName, msg)}
}

// upgradeBehindGate runs the upgrade as far as the gate lets it. A restart of pods that began before the image changed goes
// on, or stays paused, on the template the pods keep; nothing new starts.
func (r *ArcadeDBClusterReconciler) upgradeBehindGate(
	ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, g upgradeGate,
) (done, resumed bool, err error) {
	if !g.closed() {
		return r.reconcileUpgrade(ctx, c, sts, cl)
	}
	if c.Status.Upgrade != nil {
		if _, resumed, err = r.reconcileUpgrade(ctx, c, sts, cl); err != nil {
			return false, resumed, err
		}
	}
	if up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading); c.Status.Upgrade != nil && up != nil {
		// The reason stays: it says whether that restart is paused.
		setUpgrading(c, up.Status, up.Reason, up.Message+"; "+g.msg)
	} else {
		status := metav1.ConditionTrue
		if g.reason == reasonNeedsThreeMembers {
			// Not even the backup was started.
			status = metav1.ConditionFalse
		}
		setUpgrading(c, status, g.reason, g.msg)
	}
	if g.reason == reasonPaused {
		setScaleDegraded(c, reasonUpgradePaused, g.msg)
	}
	return false, resumed, nil
}

// imageInUse returns the image in the pod template, and the replicas of the StatefulSet. The image is empty for a new
// cluster. When somebody deleted the StatefulSet before the upgrade started, its pods and data are still of the image that
// is kept for the backup, or of the last completed one.
func (r *ArcadeDBClusterReconciler) imageInUse(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (image string, replicas int32, err error) {
	sts := &appsv1.StatefulSet{}
	err = r.reader().Get(ctx, client.ObjectKeyFromObject(c), sts)
	switch {
	case err == nil:
		return templateImage(sts), replicasOf(sts), nil
	case !apierrors.IsNotFound(err):
		return "", 0, fmt.Errorf("get StatefulSet: %w", err)
	}
	p := c.Status.PreUpgrade
	switch {
	case p != nil && (p.Phase == v1alpha1.PreUpgradeBackup || p.Phase == v1alpha1.PreUpgradePaused):
		return p.KeptImage, c.Spec.Replicas, nil
	case p != nil, c.Status.Upgrade != nil:
		return "", 0, nil
	}
	return c.Status.LastCompletedImage, c.Spec.Replicas, nil
}

// imageUpgradeOpen reports whether an upgrade to the image in the template is under way that started without a backup. The
// option does not touch it any more, and going back from a broken version must always be possible.
func (r *ArcadeDBClusterReconciler) imageUpgradeOpen(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string) (bool, error) {
	if last := c.Status.LastCompletedImage; last != "" || c.Status.Upgrade == nil {
		return last != "" && last != have, nil
	}
	// It started before the operator recorded images. Other changes of the template restart pods too, but on the same image.
	// When the operator was updated after the last pod was replaced, and before it saw the upgrade complete, no pod has another
	// image: that reads as not open, and the next image gets its backup. Every pod is on the image in the template then, so
	// the backup is one of that version, as it would be had the upgrade been seen to complete.
	pods := &corev1.PodList{}
	if err := r.reader().List(ctx, pods, client.InNamespace(c.Namespace), client.MatchingLabels(resources.SelectorLabels(c))); err != nil {
		return false, fmt.Errorf("list pods: %w", err)
	}
	for _, pod := range pods.Items {
		for _, ct := range pod.Spec.Containers {
			if ct.Name == resources.ContainerName && ct.Image != have {
				return true, nil
			}
		}
	}
	return false, nil
}

// newAttempt names a backup that does not exist yet. The name comes from the uid of the cluster and the resourceVersion the
// attempt is stored from: that write succeeds once, so no two attempts share a name, in this upgrade or a later one.
func (r *ArcadeDBClusterReconciler) newAttempt(c *v1alpha1.ArcadeDBCluster, have, want string) *v1alpha1.PreUpgradeState {
	sum := sha256.Sum256([]byte(string(c.UID) + "/" + c.ResourceVersion))
	suffix := "-preupgrade-" + hex.EncodeToString(sum[:])[:nameHashLength]
	return &v1alpha1.PreUpgradeState{
		Image: want, KeptImage: have, Phase: v1alpha1.PreUpgradeBackup, StartedAt: r.metaNow(),
		BackupName: shortened(c.Name, validation.DNS1123SubdomainMaxLength-len(suffix)) + suffix,
	}
}

// preUpgradeBackup is an ordinary backup of every database.
func preUpgradeBackup(c *v1alpha1.ArcadeDBCluster) *v1alpha1.ArcadeDBBackup {
	return &v1alpha1.ArcadeDBBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name: c.Status.PreUpgrade.BackupName, Namespace: c.Namespace,
			Labels:          map[string]string{clusterLabel: scheduledLabel(c.Name)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(c, v1alpha1.SchemeGroupVersion.WithKind("ArcadeDBCluster"))},
		},
		Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: c.Name, Destination: c.Spec.Backup.Destination.DeepCopy()},
	}
}

// ownBackup reports whether ref is the backup of the stored attempt.
func ownBackup(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) bool {
	p := c.Status.PreUpgrade
	return p != nil && ref.Kind == kindBackup && ref.Name == p.BackupName && (p.BackupUID == "" || p.BackupUID == ref.UID)
}

// isPreUpgradeBackup reports whether ref is the backup the upgrade of the cluster waits for.
func isPreUpgradeBackup(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) bool {
	return ownBackup(c, ref) && c.Status.PreUpgrade.Phase == v1alpha1.PreUpgradeBackup
}

// claimedLate ends, in the write of the claim, a pause because the backup ref did not start in time: nothing failed, and the
// upgrade goes on with it. From that write on no other run gets between this backup and the upgrade. Until then it waits its
// turn like any other run.
func claimedLate(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef, now metav1.Time) {
	if p := c.Status.PreUpgrade; ownBackup(c, ref) && p.Phase == v1alpha1.PreUpgradePaused && p.NotStarted {
		waitAgain(p, now)
	}
}

// preUpgradeGoesFirst reports whether the cluster is kept for the backup before an upgrade, or for the start of that
// upgrade: the backup has to be the newest state before it. While the upgrade is paused for lack of one, other runs may go,
// and also while it waits for somebody to allow the restart of two members, which may take for ever. The start of the
// upgrade and a claim still exclude each other then, as both are one write from the resourceVersion that was read.
func preUpgradeGoesFirst(c *v1alpha1.ArcadeDBCluster) bool {
	p := c.Status.PreUpgrade
	if p == nil {
		return false
	}
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
	return p.Phase == v1alpha1.PreUpgradeBackup ||
		(p.Phase == v1alpha1.PreUpgradeReady && (up == nil || up.Reason != reasonNeedsThreeMembers))
}

// startPreUpgrade records, in the write that starts the upgrade, that its backup has served.
func startPreUpgrade(c *v1alpha1.ArcadeDBCluster) {
	if p := c.Status.PreUpgrade; p != nil && p.Phase == v1alpha1.PreUpgradeReady {
		p.Phase = v1alpha1.PreUpgradeStarted
	}
}

// storeGate writes the status. A conflict reaches the caller as one.
func (r *ArcadeDBClusterReconciler) storeGate(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	if err := r.writeStatus(ctx, c); err != nil {
		return fmt.Errorf("record the backup before the upgrade: %w", err)
	}
	return nil
}

// dropResume removes the resume annotation. The object has another resourceVersion then, so it always returns an error: a
// conflict, after which the next reconcile goes on from a fresh read.
func (r *ArcadeDBClusterReconciler) dropResume(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	if err := r.removeAnnotations(ctx, c, AnnotationResumeUpgrade); err != nil {
		return err
	}
	return apierrors.NewConflict(v1alpha1.SchemeGroupVersion.WithResource("arcadedbclusters").GroupResource(), c.Name,
		errors.New("the resume annotation was removed"))
}

// completeImage records that every member runs image and no upgrade is open. The backup taken before that upgrade is used
// up: it never counts for a later one. One that is wanted at this moment is for the next upgrade, and stays.
func completeImage(c *v1alpha1.ArcadeDBCluster, image string) {
	c.Status.LastCompletedImage = image
	if p := c.Status.PreUpgrade; p != nil && (p.Phase == v1alpha1.PreUpgradeReady || p.Phase == v1alpha1.PreUpgradeStarted) {
		c.Status.PreUpgrade = nil
	}
}

func setTemplateImage(sts *appsv1.StatefulSet, image string) {
	containers := sts.Spec.Template.Spec.Containers
	for i := range containers {
		if containers[i].Name == resources.ContainerName {
			containers[i].Image = image
		}
	}
}

// templateImage is the ArcadeDB image in the pod template.
func templateImage(sts *appsv1.StatefulSet) string {
	for _, ct := range sts.Spec.Template.Spec.Containers {
		if ct.Name == resources.ContainerName {
			return ct.Image
		}
	}
	return ""
}
