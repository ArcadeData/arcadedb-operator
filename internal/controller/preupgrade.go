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
	case p.Phase == v1alpha1.PreUpgradeReady && have == want && have == c.Status.LastCompletedImage:
		// Set back before the template changed, or after that and before a pod was replaced.
		c.Status.PreUpgrade = nil
		return upgradeGate{}, r.storeGate(ctx, c)
	case p.Phase == v1alpha1.PreUpgradeReady, p.Phase == v1alpha1.PreUpgradeStarted:
		return upgradeGate{}, r.followImage(ctx, c, want)
	case wanted && have != "" && have != want:
		if err := r.followImage(ctx, c, want); err != nil {
			return upgradeGate{}, err
		}
		if c.Status.PreUpgrade.Phase == v1alpha1.PreUpgradePaused {
			return r.stayPaused(ctx, c, have, annotated)
		}
		return r.awaitBackup(ctx, c, have)
	case annotated && p.Phase == v1alpha1.PreUpgradePaused:
		// Nothing is wanted any more. The annotation was meant for this pause and goes first: it must not skip a later one.
		return upgradeGate{}, r.dropResume(ctx, c)
	}
	// Nothing is wanted any more; a backup that runs may finish.
	c.Status.PreUpgrade = nil
	return upgradeGate{}, r.storeGate(ctx, c)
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
	c.Status.PreUpgrade = newAttempt(c, want)
	if err := r.storeGate(ctx, c); err != nil {
		return upgradeGate{}, err
	}
	return r.awaitBackup(ctx, c, have)
}

// followImage keeps status.preUpgrade.image in line with the spec. The backup stays the same.
func (r *ArcadeDBClusterReconciler) followImage(ctx context.Context, c *v1alpha1.ArcadeDBCluster, want string) error {
	if c.Status.PreUpgrade.Image == want {
		return nil
	}
	c.Status.PreUpgrade.Image = want
	return r.storeGate(ctx, c)
}

// stayPaused keeps the gate closed until the resume annotation asks for a new attempt.
func (r *ArcadeDBClusterReconciler) stayPaused(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string, annotated bool) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	if !annotated {
		return pausedGate(c, have), nil
	}
	previous := p.BackupName
	c.Status.PreUpgrade = newAttempt(c, p.Image)
	c.Status.PreUpgrade.Resumed = true
	if err := r.storeGate(ctx, c); err != nil {
		return upgradeGate{}, err
	}
	r.event(c, corev1.EventTypeNormal, "UpgradeResumed", "Resumed the upgrade with a new backup instead of "+previous)
	return upgradeGate{}, r.dropResume(ctx, c)
}

// awaitBackup creates the backup named in the status, or finds it, and opens the gate once it has succeeded.
func (r *ArcadeDBClusterReconciler) awaitBackup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have string) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	b := &v1alpha1.ArcadeDBBackup{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: p.BackupName}, b)
	gone, created := apierrors.IsNotFound(err), false
	if gone && p.BackupUID == "" {
		b = preUpgradeBackup(c)
		err = r.Create(ctx, b)
		gone, created = false, err == nil
	}
	switch {
	case gone, err == nil && p.BackupUID != "" && b.UID != p.BackupUID:
		return r.pauseForBackup(ctx, c, have, "was deleted", "")
	case err != nil:
		g := waitingGate(c, have, "it cannot be read or created: "+err.Error())
		if !apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) {
			g.err = fmt.Errorf("backup %s before the upgrade: %w", p.BackupName, err)
		}
		return g, nil
	case !metav1.IsControlledBy(b, c):
		return r.pauseForBackup(ctx, c, have, "exists and does not belong to this cluster", "")
	}
	if p.BackupUID == "" {
		p.BackupUID = b.UID
		if err := r.storeGate(ctx, c); err != nil {
			return upgradeGate{}, err
		}
		p = c.Status.PreUpgrade
	}
	if created {
		actionsTotal.WithLabelValues("pre_upgrade_backup").Inc()
		r.event(c, corev1.EventTypeNormal, "PreUpgradeBackup", fmt.Sprintf("Created backup %s before the upgrade to %s", b.Name, p.Image))
	}

	reason, msg := "", "it has not started"
	if cond := meta.FindStatusCondition(b.Status.Conditions, v1alpha1.ConditionSucceeded); cond != nil {
		reason, msg = cond.Reason, bounded(cond.Message, quotedBackupMessage)
	}
	switch {
	case b.Status.Phase == v1alpha1.PhaseSucceeded, b.Status.Phase == v1alpha1.PhaseFailed && reason == reasonNoDatabases:
		// The leader said that it has no database: there is nothing to lose, and no backup of it could ever succeed.
		p.Phase = v1alpha1.PreUpgradeReady
		return upgradeGate{}, r.storeGate(ctx, c)
	case runFinished(b.Status.Phase):
		return r.pauseForBackup(ctx, c, have, fmt.Sprintf("ended %s (%s: %s)", b.Status.Phase, reason, msg), reason)
	case !b.DeletionTimestamp.IsZero():
		return r.pauseForBackup(ctx, c, have, "was deleted", "")
	}
	return waitingGate(c, have, msg), nil
}

// pauseForBackup stops the upgrade until the resume annotation asks for another backup. It does so whatever
// upgradePolicy.pauseOnFailure says: that setting is about a pod that does not come back, which the upgrade can go past with
// the others. To go past the backup would change the data with nothing to go back to, which is what the option is there to
// prevent. Who does not want that turns the option off.
func (r *ArcadeDBClusterReconciler) pauseForBackup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, have, problem, reason string) (upgradeGate, error) {
	p := c.Status.PreUpgrade
	wayOut := fmt.Sprintf("set annotation %s=\"true\" to take another one", AnnotationResumeUpgrade)
	if reason == reasonServerTooOld {
		wayOut = "set upgradePolicy.preUpgradeBackup to false for this upgrade"
	}
	p.Phase = v1alpha1.PreUpgradePaused
	p.Message = fmt.Sprintf("backup %s %s; %s", p.BackupName, problem, wayOut)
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
// cluster. When somebody deleted the StatefulSet before the upgrade started, its pods and data are still of the last
// completed image.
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
	if c.Status.Upgrade != nil || (p != nil && p.Phase != v1alpha1.PreUpgradeBackup && p.Phase != v1alpha1.PreUpgradePaused) {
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
func newAttempt(c *v1alpha1.ArcadeDBCluster, image string) *v1alpha1.PreUpgradeState {
	sum := sha256.Sum256([]byte(string(c.UID) + "/" + c.ResourceVersion))
	suffix := "-preupgrade-" + hex.EncodeToString(sum[:])[:nameHashLength]
	return &v1alpha1.PreUpgradeState{
		Image: image, Phase: v1alpha1.PreUpgradeBackup,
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

// isPreUpgradeBackup reports whether ref is the backup the upgrade of the cluster waits for.
func isPreUpgradeBackup(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) bool {
	p := c.Status.PreUpgrade
	return p != nil && p.Phase == v1alpha1.PreUpgradeBackup && ref.Kind == kindBackup && ref.Name == p.BackupName &&
		(p.BackupUID == "" || p.BackupUID == ref.UID)
}

// preUpgradeGoesFirst reports whether the cluster is kept for the backup before an upgrade, or for the start of that
// upgrade: the backup has to be the newest state before it. While the upgrade is paused for lack of one, other runs may go.
func preUpgradeGoesFirst(c *v1alpha1.ArcadeDBCluster) bool {
	p := c.Status.PreUpgrade
	return p != nil && (p.Phase == v1alpha1.PreUpgradeBackup || p.Phase == v1alpha1.PreUpgradeReady)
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
