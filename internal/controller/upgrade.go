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
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
)

// Upgrade steps recorded in status.upgrade.step. TransferLeader is shared with the scale-down.
const (
	stepSelectPod = "SelectPod"
	stepWaitReady = "WaitReady"
)

const (
	// AnnotationResumeUpgrade resumes an upgrade paused by a step timeout. The operator removes it once read.
	AnnotationResumeUpgrade = "arcadedb.com/resume-upgrade"
	// AnnotationAllowDisruptiveUpgrade lets a two-member cluster upgrade one member at a
	// time with a write outage, skipping the majority check. The operator removes it once
	// the upgrade completes.
	AnnotationAllowDisruptiveUpgrade = "arcadedb.com/allow-disruptive-upgrade"
	// annotationOn is the value that turns an annotation on.
	annotationOn = "true"

	defaultStepTimeout = 10 * time.Minute

	reasonUpgradeStarted      = "UpgradeStarted"
	reasonUpgradingPod        = "UpgradingPod"
	reasonTransferringLeader  = "TransferringLeader"
	reasonPaused              = "Paused"
	reasonWaitingForScaleDown = "WaitingForScaleDown"
	reasonUpgradePaused       = "UpgradePaused"
	reasonUpgradeStepTimedOut = "UpgradeStepTimedOut"
	reasonNeedsThreeMembers   = "NeedsThreeMembers"
)

// needsThreeMembersMsg explains why a two-member cluster does not upgrade on its own.
var needsThreeMembersMsg = fmt.Sprintf("an upgrade without downtime needs at least 3 members; set annotation %s: \"true\" "+
	"to restart one member at a time with a write outage", AnnotationAllowDisruptiveUpgrade)

// exemptRoll reports whether the roll to revision is a renewal, which restarts two members without asking: a short outage
// is better than an expired certificate. A template that changed again has another revision and asks as usual.
func exemptRoll(roll *v1alpha1.SecurityRoll, revision string) bool {
	return roll != nil && (roll.Kind == security.KindRenewal || roll.Kind == security.KindNewCA) && roll.Revision == revision
}

// recordRoll notes target as the revision of a change of TLS or token that has none yet. It does so on the first look, also
// while the upgrade has to wait or is not needed: a later template is not part of the change.
func recordRoll(c *v1alpha1.ArcadeDBCluster, target string) {
	if roll := c.Status.SecurityRoll; roll != nil && roll.Revision == "" {
		roll.Revision = target
	}
}

// disruptiveTwoMembers reports whether the cluster has two members and a renewal or the
// disruptive upgrade annotation allows restarting them without a majority besides each.
func disruptiveTwoMembers(c *v1alpha1.ArcadeDBCluster, v *upgradeView) bool {
	return v.replicas == 2 && (c.Annotations[AnnotationAllowDisruptiveUpgrade] == annotationOn ||
		exemptRoll(c.Status.SecurityRoll, v.target))
}

// waitsForThreeMembers reports whether a two-member cluster must wait for the disruptive upgrade annotation.
func waitsForThreeMembers(c *v1alpha1.ArcadeDBCluster, v *upgradeView) bool {
	return v.replicas == 2 && !disruptiveTwoMembers(c, v)
}

// upgradeView is the uncached state of the StatefulSet's pods in one reconcile.
type upgradeView struct {
	target string
	// image is the one of the pod template, which the target revision stands for.
	image    string
	replicas int32
	// pods holds the existing pods by name, ordinals 0..replicas-1 only.
	pods   map[string]*corev1.Pod
	maxLag int64
	// behind is the member that does not count for a majority, see memberBehind.
	behind string
}

func (v *upgradeView) revision(p *corev1.Pod) string {
	return p.Labels[appsv1.ControllerRevisionHashLabelKey]
}

// live returns the pod when it exists and is not being deleted.
func (v *upgradeView) live(name string) *corev1.Pod {
	p := v.pods[name]
	if p == nil || !p.DeletionTimestamp.IsZero() {
		return nil
	}
	return p
}

// reconcileUpgrade restarts the pods whose revision differs from the
// StatefulSet's update revision, one per reconcile: the followers highest
// ordinal first, then the leader after its leadership moved to an upgraded
// member. Before every deletion it re-checks, on this reconcile's observation,
// that the cluster is Available, that the pod does not lead and that the other
// Ready members are a majority. Progress lives in status.upgrade, so a
// restarted operator resumes from the recorded step. While a member is lost or
// being replaced the upgrade stands still, see frozen. resumed is true when a
// pause ended while the annotation asked for it, which the caller removes once
// the status carrying the resume is stored.
func (r *ArcadeDBClusterReconciler) reconcileUpgrade(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient) (done, resumed bool, err error) {
	target := sts.Status.UpdateRevision
	u := c.Status.Upgrade
	if target == "" || sts.Status.ObservedGeneration < sts.Generation {
		// The update revision is unknown, or stale until the StatefulSet controller observed the current spec.
		if u == nil {
			setUpgrading(c, metav1.ConditionFalse, reasonAsExpected, "no upgrade in progress")
		} else {
			r.reportUnobserved(c, u, sts.Generation)
		}
		return u == nil, false, nil
	}
	v, err := r.upgradeView(ctx, c, sts, target)
	if err != nil {
		return false, false, err
	}

	v.behind = r.memberBehind(ctx, c, cl, v)

	if u == nil {
		return r.startUpgrade(c, v), false, nil
	}
	wasPaused := paused(c) || u.Resumes
	r.forgetSettled(ctx, c, cl, v, u)
	if reason, what := upgradeWaitsFor(c); reason != "" && !r.staysPaused(c, u, target) {
		// Both start during a paused upgrade only. What ends the pause waits for them, unconsumed.
		if u.TargetRevision != target {
			// With the revision of the paused upgrade, the template does not have the change of TLS or token yet.
			recordRoll(c, target)
		}
		setUpgrading(c, metav1.ConditionTrue, reason, fmt.Sprintf("the upgrade, at step %s, waits for %s to finish", describeStep(u), what))
		return false, false, nil
	}
	if u.TargetRevision != target {
		r.event(c, corev1.EventTypeNormal, "UpgradeRetargeted", fmt.Sprintf("Revision changed from %s to %s during the upgrade", u.TargetRevision, target))
		*u = v1alpha1.UpgradeState{TargetRevision: target, Step: stepSelectPod, StartedAt: r.metaNow()}
		startPreUpgrade(c)
		recordRoll(c, target)
		setUpgrading(c, metav1.ConditionTrue, reasonUpgradeStarted, "upgrading to revision "+target)
		return false, false, nil
	}
	if u.StartedAt.IsZero() {
		u.StartedAt = r.metaNow()
	}

	v.pruneTimedOut(c, u)
	// A step that is over in this reconcile completes, even when it crossed its
	// timeout; once paused, it stays paused until resumed.
	if !paused(c) {
		r.finishStep(c, v, u)
	}
	still := r.frozen(c, u)
	if u.Resumes || !still && r.stepTimedOut(c, u) {
		if annotated := c.Annotations[AnnotationResumeUpgrade] == annotationOn; u.Resumes || annotated && pausesOnTimeout(c, u) {
			resumed = annotated
			r.event(c, corev1.EventTypeNormal, "UpgradeResumed", "Resumed the upgrade at step "+describeStep(u))
			u.StartedAt = r.metaNow()
			r.finishStep(c, v, u)
		} else if pausesOnTimeout(c, u) {
			if !wasPaused {
				u.PausedFor = r.unsettled(ctx, c, cl, v, u)
			}
			r.pause(c, u)
			return false, false, nil
		} else if turnsHTTPSOn(c) && u.Step == stepTransferLeader && c.Status.Leader == u.CurrentPod && v.transferTarget(c, u.CurrentPod) != nil {
			// The step stays, with its start: there is nothing to move on to before the leadership has moved.
			setScaleDegraded(c, reasonUpgradeStepTimedOut,
				fmt.Sprintf("the leadership transfer from %s exceeded the step timeout of %s; asking for it again", u.CurrentPod, stepTimeout(c)))
		} else {
			r.skipTimedOut(c, u)
		}
	}
	u.PausedFor, u.Resumes = nil, false
	switch {
	case wasPaused:
		// Only recorded, like the start: the status write fails if a backup or restore claimed the cluster since this
		// reconcile read it, and what ended the pause is used up before a step can fail or time out again.
		setUpgrading(c, metav1.ConditionTrue, reasonUpgradingPod, "the upgrade goes on at step "+describeStep(u))
	case still, standsStill(c, u):
		// Also after a step that ended or timed out just now.
		reportFrozen(c, u)
	default:
		done, err = r.advanceUpgrade(ctx, c, cl, v, u)
	}
	if c.Status.Upgrade != nil && len(c.Status.Upgrade.TimedOut) > 0 {
		setScaleDegraded(c, reasonUpgradeStepTimedOut, "upgrade steps timed out on "+strings.Join(c.Status.Upgrade.TimedOut, ", "))
	}
	return done, resumed, err
}

// reportUnobserved says that the upgrade waits for the StatefulSet controller. The reason is the only record of a pause, and of a
// wait that came out of one, so it stays.
func (r *ArcadeDBClusterReconciler) reportUnobserved(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState, generation int64) {
	reason := reasonUpgradingPod
	switch {
	case paused(c):
		r.pause(c, u)
		return
	case halted(c, u):
		reason = meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading).Reason
	}
	setUpgrading(c, metav1.ConditionTrue, reason, fmt.Sprintf("waiting for the StatefulSet controller to observe generation %d", generation))
}

// startUpgrade records the start of an upgrade once a pod is outdated and nothing goes first. done is true when none is needed.
func (r *ArcadeDBClusterReconciler) startUpgrade(c *v1alpha1.ArcadeDBCluster, v *upgradeView) (done bool) {
	recordRoll(c, v.target)
	if !v.anyOutdated() {
		if v.allAtTarget(c) && v.allReady() && available(c) {
			completeImage(c, v.image)
			c.Status.SecurityRoll = nil
		}
		setUpgrading(c, metav1.ConditionFalse, reasonAsExpected, "no upgrade in progress")
		return true
	}
	if c.Status.ScaleDown != nil {
		setUpgrading(c, metav1.ConditionFalse, reasonWaitingForScaleDown,
			fmt.Sprintf("the upgrade to revision %s waits for the scale-down to finish", v.target))
		return false
	}
	if waitsForThreeMembers(c, v) {
		// Not started, so no step runs and none can time out while it waits.
		setUpgrading(c, metav1.ConditionFalse, reasonNeedsThreeMembers, needsThreeMembersMsg)
		return false
	}
	if run := c.Status.ActiveRun; run != nil {
		setUpgrading(c, metav1.ConditionFalse, reasonWaitingForRun,
			fmt.Sprintf("the upgrade to revision %s waits for %s to finish", v.target, describeRun(run)))
		return false
	}
	if replacement.Engaged(&c.Status) {
		setUpgrading(c, metav1.ConditionFalse, reasonWaitingForNodeReplacement,
			fmt.Sprintf("the upgrade to revision %s waits for %s", v.target, waitsForNodeReplacement))
		return false
	}
	// Only recorded: nothing is deleted before the status write that carries the start succeeds.
	// That write fails if a backup or restore claimed the cluster since this reconcile read it.
	c.Status.Upgrade = &v1alpha1.UpgradeState{TargetRevision: v.target, Step: stepSelectPod, StartedAt: r.metaNow()}
	startPreUpgrade(c)
	setUpgrading(c, metav1.ConditionTrue, reasonUpgradeStarted, "upgrading to revision "+v.target)
	r.event(c, corev1.EventTypeNormal, reasonUpgradeStarted, "Started the upgrade to revision "+v.target)
	return false
}

// staysPaused reports whether a paused upgrade has nothing that makes it go on: no resume annotation, no end of what it
// was paused for, no new revision, no longer step timeout, and still a reason to pause.
func (r *ArcadeDBClusterReconciler) staysPaused(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState, target string) bool {
	return paused(c) && !u.Resumes && u.TargetRevision == target && r.stepTimedOut(c, u) &&
		pausesOnTimeout(c, u) && c.Annotations[AnnotationResumeUpgrade] != annotationOn
}

// pausesOnTimeout reports whether the upgrade pauses at a step that timed out. It does so whatever pauseOnFailure says while it
// waits for a new member that is being replaced: it cannot leave out a member that it has not upgraded.
func pausesOnTimeout(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	return c.Spec.UpgradePolicy.ShouldPauseOnFailure() || waitsForNewMember(c, u)
}

// waitsForNewMember reports whether the step may wait for a new member whose replacement timed out: for itself, or for the majority
// that it does not count for. The restart of another member and a transfer that fails are not about it. At SelectPod it is true
// also when another member adds to the wait, or is all of it: to pause once too often is the safe side.
func waitsForNewMember(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	pod := replacedPod(c)
	switch {
	case pod == "":
		return false
	case u.Step == stepWaitReady:
		return u.CurrentPod == pod
	case u.Step == stepTransferLeader:
		return c.Status.Leader != u.CurrentPod
	}
	return true
}

// replacedPod is the member that has a replacement recorded, "" without one.
func replacedPod(c *v1alpha1.ArcadeDBCluster) string {
	if n := c.Status.NodeReplacement; n != nil {
		return n.Pod
	}
	return ""
}

// upgradeWaitsFor returns what a recorded upgrade waits for before it goes on: a run, or the removal of a member that passed the
// paused upgrade. Both are "" when it waits for neither.
func upgradeWaitsFor(c *v1alpha1.ArcadeDBCluster) (reason, what string) {
	if run := c.Status.ActiveRun; run != nil {
		return reasonWaitingForRun, describeRun(run)
	}
	if sd := c.Status.ScaleDown; sd != nil && sd.Removing != "" {
		return reasonWaitingForScaleDown, "the removal of " + sd.Removing
	}
	return "", ""
}

// halted reports whether the upgrade is paused, or was and waits for something before it goes on.
func halted(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
	return u.Resumes || paused(c) ||
		up != nil && up.Status == metav1.ConditionTrue && (up.Reason == reasonWaitingForRun || up.Reason == reasonWaitingForScaleDown)
}

// standsStill reports whether the step must not go on now: during a replacement that has not timed out, and also before one, while
// nothing is restarting. A pod that restarts already comes back first, as the replacement waits for that.
func standsStill(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	return replacement.Engaged(&c.Status) && (c.Status.NodeReplacement != nil || u.Step != stepWaitReady)
}

// frozen reports whether the upgrade stands still, and its step clock with it: otherwise the grace period, or a replacement that is
// longer than the step timeout, would pause it. The clock starts again when that is over, for whatever reason. A paused upgrade
// is not marked, as a new start would end its pause.
func (r *ArcadeDBClusterReconciler) frozen(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	still := standsStill(c, u) && (u.Frozen || !halted(c, u))
	if u.Frozen && !still {
		u.StartedAt = r.metaNow()
	}
	u.Frozen = still
	return still
}

func reportFrozen(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) {
	pod := replacedPod(c)
	if next := replacement.Next(&c.Status); pod == "" && next != nil {
		pod = next.Pod
	}
	setUpgrading(c, metav1.ConditionTrue, reasonWaitingForNodeReplacement,
		fmt.Sprintf("the upgrade stands still at step %s until the replacement of %s, whose node is gone, is over", describeStep(u), pod))
}

// reportAwaitsReplacement says that the upgrade, which does not stand still, has nothing left but the member that is being replaced.
func reportAwaitsReplacement(c *v1alpha1.ArcadeDBCluster, pod string) {
	setUpgrading(c, metav1.ConditionTrue, reasonWaitingForNodeReplacement, fmt.Sprintf("waiting for %s: %s is not over", waitsForNodeReplacement, pod))
}

// memberReplaced ends the wait of an upgrade for pod, in the write that ends the replacement or the scale-down of it. A pause ends
// only when pod was all that the upgrade was paused for. The step may name pod although the upgrade has yet to restart it, or
// although it is gone, so it is chosen again.
func memberReplaced(c *v1alpha1.ArcadeDBCluster, pod string, now metav1.Time) {
	u := c.Status.Upgrade
	if u == nil {
		return
	}
	if slices.Equal(u.PausedFor, []string{pod}) {
		u.PausedFor, u.Resumes = nil, true
	}
	if u.Step == stepWaitReady && u.CurrentPod == pod {
		u.Step, u.CurrentPod = stepSelectPod, ""
		if !halted(c, u) {
			u.StartedAt = now
		}
	}
	if u.TimedOut = slices.DeleteFunc(u.TimedOut, func(name string) bool { return name == pod }); len(u.TimedOut) == 0 {
		u.TimedOut = nil
	}
}

// pausedOnLost reports whether the upgrade is paused for pod alone, and its node is gone or it is being replaced for that. The
// user can still give the member up then: its removal does not wait for the upgrade.
func pausedOnLost(c *v1alpha1.ArcadeDBCluster, pod string) bool {
	u := c.Status.Upgrade
	return u != nil && paused(c) && slices.Equal(u.PausedFor, []string{pod}) && lostOrReplaced(c, pod)
}

// forgetSettled clears what a paused upgrade was paused for once one of those members has recovered by itself, or was not the only one
// and is replaced: from then on only the annotation ends the pause.
func (r *ArcadeDBClusterReconciler) forgetSettled(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) {
	if len(u.PausedFor) == 0 || !paused(c) {
		return
	}
	unsettled := r.unsettled(ctx, c, cl, v, u)
	if slices.ContainsFunc(u.PausedFor, func(name string) bool { return !slices.Contains(unsettled, name) }) {
		u.PausedFor = nil
	}
}

// unsettled returns the members that are not as good as any other one, by the rule that ends a replacement: the revision does not
// count, or every member that the upgrade has yet to restart would be among them. It counts for the one that it waits for. When
// the list of the leader cannot be read, what the members say decides. A member that is being replaced is unsettled until its
// record is gone, whatever it says now: only the end of the replacement ends a pause for it.
func (r *ArcadeDBClusterReconciler) unsettled(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) []string {
	var pods []string
	peers, err := r.leaderPeers(ctx, c, cl)
	for i := range v.replicas {
		name := podName(c, i)
		ok := name != replacedPod(c) && v.caughtUp(c, name) && (err != nil || peerListed(peers, name, reportedPeerID(c, name)))
		if u.Step == stepWaitReady && u.CurrentPod == name {
			ok = ok && v.settled(c, name)
		}
		if !ok {
			pods = append(pods, name)
		}
	}
	return pods
}

// finishStep ends a WaitReady whose pod settled, and records the end of a
// leadership transfer once another member leads, observing how long each took.
// The wait for a member that is being replaced ends with its replacement, see
// memberReplaced: selectNext would only start it again, with a new time.
func (r *ArcadeDBClusterReconciler) finishStep(c *v1alpha1.ArcadeDBCluster, v *upgradeView, u *v1alpha1.UpgradeState) {
	switch {
	case u.Step == stepWaitReady && u.CurrentPod != replacedPod(c) && v.settled(c, u.CurrentPod) && available(c):
		upgradeStepSeconds.WithLabelValues(stepWaitReady).Observe(r.now().Sub(u.StartedAt.Time).Seconds())
		u.Step, u.CurrentPod, u.StartedAt = stepSelectPod, "", r.metaNow()
	case u.Step == stepTransferLeader && u.TransferTarget != "" && c.Status.Leader != "" && c.Status.Leader != u.CurrentPod:
		// The step goes on with the restart of the former leader, timed from now.
		upgradeStepSeconds.WithLabelValues(stepTransferLeader).Observe(r.now().Sub(u.StartedAt.Time).Seconds())
		u.TransferTarget, u.StartedAt = "", r.metaNow()
	}
}

// advanceUpgrade runs the recorded step, and the selection of the next action once it is over.
func (r *ArcadeDBClusterReconciler) advanceUpgrade(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) (bool, error) {
	switch u.Step {
	case stepWaitReady:
		if u.CurrentPod == replacedPod(c) && len(v.outdatedBut(u.CurrentPod)) > 0 {
			// Its replacement timed out: the others need not wait for it any more.
			break
		}
		if u.CurrentPod == replacedPod(c) {
			reportAwaitsReplacement(c, u.CurrentPod)
			return false, nil
		}
		// finishStep moved a settled pod on to SelectPod already.
		setUpgrading(c, metav1.ConditionTrue, reasonUpgradingPod,
			fmt.Sprintf("waiting for %s to be Ready, caught up, following leader %s and reporting capabilities on revision %s", u.CurrentPod, c.Status.Leader, v.target))
		return false, nil
	case stepTransferLeader:
		return r.upgradeLeader(ctx, c, cl, v, u)
	}
	return r.selectNext(ctx, c, cl, v, u)
}

// selectNext picks the next action: wait for a restarted pod, restart the
// outdated follower with the highest ordinal, move the leadership off an
// outdated leader, or finish. While HTTPS is turned on, the leadership moves
// as soon as one member is settled. A new member whose replacement timed out
// comes last: it is waited for and never restarted, which would start its
// resync again.
func (r *ArcadeDBClusterReconciler) selectNext(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) (bool, error) {
	u.Step, u.CurrentPod, u.TransferTarget = stepSelectPod, "", ""
	replaced := replacedPod(c)
	// A pod that is gone, terminating, or on the target revision but not settled is
	// waited for before anything else restarts, also when the status that said so was lost.
	for i := range v.replicas {
		name := podName(c, i)
		if name == replaced || slices.Contains(u.TimedOut, name) {
			continue
		}
		p := v.live(name)
		if p == nil || (v.revision(p) == v.target && !v.settled(c, name)) {
			u.Step, u.CurrentPod, u.StartedAt = stepWaitReady, name, r.metaNow()
			setUpgrading(c, metav1.ConditionTrue, reasonUpgradingPod, fmt.Sprintf("waiting for %s to be Ready on revision %s", name, v.target))
			return false, nil
		}
	}

	outdated := v.outdatedBut(replaced)
	if len(outdated) == 0 && replaced != "" {
		u.Step, u.CurrentPod, u.StartedAt = stepWaitReady, replaced, r.metaNow()
		reportAwaitsReplacement(c, replaced)
		return false, nil
	}
	if len(outdated) == 0 {
		if !v.allAtTarget(c) || !available(c) {
			setUpgrading(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for every member to run revision %s and the cluster to be Available", v.target))
			return false, nil
		}
		c.Status.Upgrade = nil
		// Also one whose revision the upgrade left behind for a newer one, which includes it.
		c.Status.SecurityRoll = nil
		completeImage(c, v.image)
		setUpgrading(c, metav1.ConditionFalse, reasonAsExpected, "upgrade to revision "+v.target+" complete")
		r.event(c, corev1.EventTypeNormal, "UpgradeComplete", "Every member runs revision "+v.target)
		return true, nil
	}
	leader := c.Status.Leader
	if !available(c) || leader == "" {
		setUpgrading(c, metav1.ConditionTrue, reasonWaitingForQuorum, "waiting for the cluster to be Available with a leader before the next restart")
		return false, nil
	}
	if waitsForThreeMembers(c, v) {
		// The annotation was removed mid-upgrade: wait again, with a step that cannot time out.
		u.StartedAt = r.metaNow()
		setUpgrading(c, metav1.ConditionTrue, reasonNeedsThreeMembers, needsThreeMembersMsg)
		return false, nil
	}
	if v.replicas == 1 {
		// Nobody to hand the leadership to: the single member restarts as it is.
		return r.restartSingle(ctx, c, v, u, outdated[0])
	}
	if turnsHTTPSOn(c) && v.transferTarget(c, leader) != nil &&
		slices.ContainsFunc(outdated, func(p *corev1.Pod) bool { return p.Name == leader }) {
		return r.moveLeadership(ctx, c, cl, v, u)
	}
	// Followers first, highest ordinal first; outdated is in ascending ordinal order.
	for _, p := range slices.Backward(outdated) {
		if p.Name != leader {
			return r.restartPod(ctx, c, v, u, p)
		}
	}
	return r.moveLeadership(ctx, c, cl, v, u)
}

// turnsHTTPSOn reports whether the upgrade turns HTTPS on. A member that has it forwards requests to the leader over HTTPS
// only, so every restarted member fails to while an outdated one leads.
func turnsHTTPSOn(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.SecurityRoll != nil && c.Status.SecurityRoll.Kind == security.KindHTTPSOn
}

// moveLeadership starts the step that moves the leadership off the current leader.
func (r *ArcadeDBClusterReconciler) moveLeadership(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) (bool, error) {
	u.Step, u.CurrentPod, u.StartedAt = stepTransferLeader, c.Status.Leader, r.metaNow()
	return r.upgradeLeader(ctx, c, cl, v, u)
}

// upgradeLeader moves the leadership off status.upgrade.currentPod, asking
// again on every reconcile while it still leads, then restarts it. After the
// early transfer of turning HTTPS on it is an ordinary follower.
func (r *ArcadeDBClusterReconciler) upgradeLeader(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, v *upgradeView, u *v1alpha1.UpgradeState) (bool, error) {
	old := u.CurrentPod
	leader := c.Status.Leader
	switch {
	case !available(c) || leader == "":
		setUpgrading(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for the cluster to be Available with a leader before moving the leadership off %s", old))
		return false, nil
	case leader != old:
		u.TransferTarget = ""
		p := v.live(old)
		if p == nil || v.revision(p) == v.target || turnsHTTPSOn(c) {
			// Restarted meanwhile by someone else, or not next in line: choose again.
			return r.selectNext(ctx, c, cl, v, u)
		}
		return r.restartPod(ctx, c, v, u, p)
	case cl == nil:
		setUpgrading(c, metav1.ConditionTrue, reasonTransferringLeader, "no credentials to move the leadership off "+old)
		return false, nil
	}

	// The target stays while it is settled, so the request does not chase lag noise.
	to := memberOf(c, u.TransferTarget)
	if to == nil || to.Pod == old || to.PeerID == "" || !v.settled(c, to.Pod) {
		to = v.transferTarget(c, old)
	}
	if to == nil {
		setUpgrading(c, metav1.ConditionTrue, reasonTransferringLeader, fmt.Sprintf("no upgraded, Ready and caught-up member to take the leadership from %s", old))
		return false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	if err := cl.TransferLeadership(cctx, memberEndpoint(r.Endpoint, c, ordinalOf(old)), to.PeerID, transferTimeout); err != nil {
		// Reported, not returned: the step and its start time must reach the status for the step timeout to work.
		logf.FromContext(ctx).Info("leadership transfer failed", "from", old, "to", to.Pod, "error", err.Error())
		setUpgrading(c, metav1.ConditionTrue, reasonTransferringLeader, fmt.Sprintf("moving the leadership from %s to %s failed: %v", old, to.Pod, err))
		return false, nil
	}
	if u.TransferTarget != to.Pod {
		// Counted once per target, not on every re-ask.
		actionsTotal.WithLabelValues("transfer_leader").Inc()
		r.event(c, corev1.EventTypeNormal, stepTransferLeader, fmt.Sprintf("Requested leadership transfer from %s to %s before upgrading it", old, to.Pod))
	}
	u.TransferTarget = to.Pod
	setUpgrading(c, metav1.ConditionTrue, reasonTransferringLeader, fmt.Sprintf("waiting for %s to hand the leadership to %s", old, to.Pod))
	return false, nil
}

// restartPod deletes p so the StatefulSet recreates it on the update
// revision, after re-checking that this is safe on this reconcile's observation.
func (r *ArcadeDBClusterReconciler) restartPod(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *upgradeView, u *v1alpha1.UpgradeState, p *corev1.Pod) (bool, error) {
	if p.Name == replacedPod(c) {
		// Never chosen. Another pod would start the resync again. One that cannot start is deleted by the replacement.
		reportAwaitsReplacement(c, p.Name)
		return false, nil
	}
	if why := restartBlocked(c, p.Name, v.behind, disruptiveTwoMembers(c, v)); why != "" {
		setUpgrading(c, metav1.ConditionTrue, reasonWaitingForQuorum, why)
		return false, nil
	}
	msg := fmt.Sprintf("Deleted pod %s to restart it on revision %s", p.Name, v.target)
	switch {
	case v.replicas == 2 && exemptRoll(c.Status.SecurityRoll, v.target):
		msg += "; writes stop until it is back (renewal of the certificate)"
	case disruptiveTwoMembers(c, v):
		msg += "; writes stop until it is back (" + AnnotationAllowDisruptiveUpgrade + ")"
	}
	return r.deleteForUpgrade(ctx, c, v, u, p, msg)
}

// restartSingle deletes the only member of a one-member cluster, which is its
// leader: no transfer is possible, and the cluster is unavailable until it is back.
func (r *ArcadeDBClusterReconciler) restartSingle(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *upgradeView, u *v1alpha1.UpgradeState, p *corev1.Pod) (bool, error) {
	if !available(c) || c.Status.Leader != p.Name {
		setUpgrading(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for %s to be Available before restarting it", p.Name))
		return false, nil
	}
	return r.deleteForUpgrade(ctx, c, v, u, p,
		fmt.Sprintf("Deleted pod %s to restart it on revision %s; the cluster is unavailable during the restart", p.Name, v.target))
}

// deleteForUpgrade deletes p, reports it and waits for it on the target revision.
func (r *ArcadeDBClusterReconciler) deleteForUpgrade(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *upgradeView, u *v1alpha1.UpgradeState, p *corev1.Pod, msg string) (bool, error) {
	deleted, err := r.deletePod(ctx, p)
	if err != nil {
		return false, err
	}
	if !deleted {
		setUpgrading(c, metav1.ConditionTrue, reasonUpgradingPod, fmt.Sprintf("%s changed since it was read; choosing again", p.Name))
		return false, nil
	}
	actionsTotal.WithLabelValues("upgrade_pod").Inc()
	r.event(c, corev1.EventTypeNormal, "UpgradePod", msg)
	u.Step, u.CurrentPod, u.TransferTarget, u.StartedAt = stepWaitReady, p.Name, "", r.metaNow()
	setUpgrading(c, metav1.ConditionTrue, reasonUpgradingPod, fmt.Sprintf("restarting %s on revision %s", p.Name, v.target))
	return false, nil
}

// restartBlocked returns why pod may not be restarted now, or "" when it may:
// the cluster must be Available with a leader, pod must not lead, and the Ready
// members other than pod must be a majority of all the members, without behind, which does not count. skipMajority
// drops only the last check (a two-member cluster with the disruptive annotation or a renewal).
func restartBlocked(c *v1alpha1.ArcadeDBCluster, pod, behind string, skipMajority bool) string {
	leader := c.Status.Leader
	switch {
	case !available(c) || leader == "":
		return fmt.Sprintf("waiting for the cluster to be Available with a leader before restarting %s", pod)
	case pod == leader:
		return fmt.Sprintf("%s leads; not restarting it", pod)
	case skipMajority:
		return ""
	}
	ready, others := readyOthers(c, pod, behind)
	voters := others
	if slices.ContainsFunc(c.Status.Members, func(m v1alpha1.MemberStatus) bool { return m.Pod == pod }) {
		voters++
	}
	// pod stays a voter while it restarts, so the others must be a majority of every voter.
	if need := voters/2 + 1; ready < need {
		return fmt.Sprintf("waiting for %d Ready members besides %s before restarting it, %d are", need, pod, ready) + describeBehind(c, behind)
	}
	return ""
}

// deletePod deletes p only if it is still the pod that was read: a pod
// recreated under the same name since is left alone. deleted is false when
// the pod is gone or another one stands in its place.
func (r *ArcadeDBClusterReconciler) deletePod(ctx context.Context, p *corev1.Pod) (deleted bool, err error) {
	uid := p.UID
	err = r.Delete(ctx, p, client.Preconditions{UID: &uid})
	switch {
	case err == nil:
		return true, nil
	case apierrors.IsNotFound(err), apierrors.IsConflict(err):
		return false, nil
	default:
		return false, fmt.Errorf("delete pod %s: %w", p.Name, err)
	}
}

// stepTimedOut reports whether the current step ran past upgradePolicy.stepTimeout.
func (r *ArcadeDBClusterReconciler) stepTimedOut(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool {
	return r.now().After(u.StartedAt.Add(stepTimeout(c)))
}

// pause stops the upgrade at its timed-out step until the resume annotation, a new revision or status.upgrade.resumes, which the
// end of a replacement sets.
func (r *ArcadeDBClusterReconciler) pause(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) {
	msg := fmt.Sprintf("upgrade paused: step %s exceeded the step timeout of %s; set annotation %s=\"true\" to resume",
		describeStep(u), stepTimeout(c), AnnotationResumeUpgrade)
	if len(u.PausedFor) == 1 && lostOrReplaced(c, u.PausedFor[0]) {
		msg += fmt.Sprintf(". It resumes by itself once %s is replaced or scaled away", u.PausedFor[0])
	}
	if prev := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading); prev == nil || prev.Reason != reasonPaused {
		r.event(c, corev1.EventTypeWarning, "UpgradeStepTimeout", msg)
	}
	setScaleDegraded(c, reasonUpgradePaused, msg)
	setUpgrading(c, metav1.ConditionTrue, reasonPaused, msg)
}

// skipTimedOut gives up waiting on the timed-out step and moves on. The pod is
// remembered in status.upgrade.timedOut, which keeps the cluster Degraded and
// means that nothing waits for it any more. So the old leader of a transfer
// that turns HTTPS on is not: it has yet to restart, with other pods after it.
func (r *ArcadeDBClusterReconciler) skipTimedOut(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) {
	early, next := u.Step == stepTransferLeader && turnsHTTPSOn(c), "moving on"
	if early {
		// Which may be the same transfer.
		next = "choosing again"
	}
	r.event(c, corev1.EventTypeWarning, "UpgradeStepTimeout",
		fmt.Sprintf("Step %s exceeded the step timeout of %s; %s", describeStep(u), stepTimeout(c), next))
	if u.CurrentPod != "" && !early && !slices.Contains(u.TimedOut, u.CurrentPod) {
		u.TimedOut = append(u.TimedOut, u.CurrentPod)
	}
	u.Step, u.CurrentPod, u.TransferTarget, u.StartedAt = stepSelectPod, "", "", r.metaNow()
}

// removeAnnotations drops one-shot annotations once the status that used them
// is stored. The merge patch touches only those keys, so it needs no
// resourceVersion; c is left as it is.
func (r *ArcadeDBClusterReconciler) removeAnnotations(ctx context.Context, c *v1alpha1.ArcadeDBCluster, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	cp := c.DeepCopy()
	patch := client.MergeFrom(c.DeepCopy())
	for _, k := range keys {
		delete(cp.Annotations, k)
	}
	if err := r.Patch(ctx, cp, patch); err != nil {
		return fmt.Errorf("remove annotations %s: %w", strings.Join(keys, ", "), err)
	}
	return nil
}

// upgradeView lists, uncached, the StatefulSet's pods below its replica count.
func (r *ArcadeDBClusterReconciler) upgradeView(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, target string) (*upgradeView, error) {
	selector := resources.SelectorLabels(c)
	if sts.Spec.Selector != nil && len(sts.Spec.Selector.MatchLabels) > 0 {
		selector = sts.Spec.Selector.MatchLabels
	}
	list := &corev1.PodList{}
	if err := r.reader().List(ctx, list, client.InNamespace(c.Namespace), client.MatchingLabels(selector)); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	v := &upgradeView{target: target, image: templateImage(sts), replicas: replicasOf(sts), pods: map[string]*corev1.Pod{}, maxLag: c.Spec.UpgradePolicy.MaxLag}
	for i := range list.Items {
		p := &list.Items[i]
		if o := ordinalOf(p.Name); o >= 0 && o < v.replicas && p.Name == podName(c, o) {
			v.pods[p.Name] = p
		}
	}
	return v, nil
}

func (v *upgradeView) anyOutdated() bool {
	for _, p := range v.pods {
		if v.revision(p) != v.target {
			return true
		}
	}
	return false
}

// outdated returns the live pods not on the target revision, by ascending ordinal.
func (v *upgradeView) outdated() []*corev1.Pod { return v.outdatedBut("") }

// outdatedBut returns those other than the pod named but.
func (v *upgradeView) outdatedBut(but string) []*corev1.Pod {
	var out []*corev1.Pod
	for _, p := range v.pods {
		if p.Name != but && p.DeletionTimestamp.IsZero() && v.revision(p) != v.target {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b *corev1.Pod) int { return int(ordinalOf(a.Name) - ordinalOf(b.Name)) })
	return out
}

// allAtTarget reports whether every ordinal has a live pod on the target revision.
func (v *upgradeView) allAtTarget(c *v1alpha1.ArcadeDBCluster) bool {
	for i := range v.replicas {
		p := v.live(podName(c, i))
		if p == nil || v.revision(p) != v.target {
			return false
		}
	}
	return true
}

func (v *upgradeView) allReady() bool {
	for _, p := range v.pods {
		if !podIsReady(p) {
			return false
		}
	}
	return true
}

// settled reports whether the pod runs the target revision, is Ready, and its
// member is Ready, within maxLag of the leader and reports its capabilities.
func (v *upgradeView) settled(c *v1alpha1.ArcadeDBCluster, name string) bool {
	p := v.live(name)
	return p != nil && v.revision(p) == v.target && v.caughtUp(c, name)
}

// caughtUp is settled without the revision.
func (v *upgradeView) caughtUp(c *v1alpha1.ArcadeDBCluster, name string) bool {
	if p := v.live(name); p == nil || !podIsReady(p) {
		return false
	}
	m := memberOf(c, name)
	if m == nil || !m.Ready || m.Lag > v.maxLag || len(m.Capabilities) == 0 {
		return false
	}
	// A member that has not heard from the current leader reads lag 0 without being caught up.
	leader := memberOf(c, c.Status.Leader)
	return leader != nil && leader.PeerID != "" && m.LeaderID == leader.PeerID
}

// transferTarget returns the settled member other than leader with the lowest lag, then the lowest ordinal.
func (v *upgradeView) transferTarget(c *v1alpha1.ArcadeDBCluster, leader string) *v1alpha1.MemberStatus {
	var best *v1alpha1.MemberStatus
	for i := range c.Status.Members {
		m := &c.Status.Members[i]
		if m.Pod == leader || m.PeerID == "" || !v.settled(c, m.Pod) {
			continue
		}
		if best == nil || m.Lag < best.Lag || (m.Lag == best.Lag && ordinalOf(m.Pod) < ordinalOf(best.Pod)) {
			best = m
		}
	}
	return best
}

// pruneTimedOut forgets the timed-out pods that have since settled on the target revision.
func (v *upgradeView) pruneTimedOut(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) {
	u.TimedOut = slices.DeleteFunc(u.TimedOut, func(name string) bool { return v.settled(c, name) })
	if len(u.TimedOut) == 0 {
		u.TimedOut = nil
	}
}

func memberOf(c *v1alpha1.ArcadeDBCluster, pod string) *v1alpha1.MemberStatus {
	for i := range c.Status.Members {
		if c.Status.Members[i].Pod == pod {
			return &c.Status.Members[i]
		}
	}
	return nil
}

func podIsReady(p *corev1.Pod) bool {
	for _, cd := range p.Status.Conditions {
		if cd.Type == corev1.PodReady {
			return cd.Status == corev1.ConditionTrue
		}
	}
	return false
}

// paused reports whether the stored status has the upgrade paused.
func paused(c *v1alpha1.ArcadeDBCluster) bool {
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
	return up != nil && up.Status == metav1.ConditionTrue && up.Reason == reasonPaused
}

func available(c *v1alpha1.ArcadeDBCluster) bool {
	return meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable)
}

func stepTimeout(c *v1alpha1.ArcadeDBCluster) time.Duration {
	if d := c.Spec.UpgradePolicy.StepTimeout.Duration; d > 0 {
		return d
	}
	return defaultStepTimeout
}

func describeStep(u *v1alpha1.UpgradeState) string {
	if u.CurrentPod == "" {
		return u.Step
	}
	return u.Step + " on " + u.CurrentPod
}

func (r *ArcadeDBClusterReconciler) metaNow() metav1.Time { return metav1.NewTime(r.now()) }

func setUpgrading(c *v1alpha1.ArcadeDBCluster, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionUpgrading, Status: s, Reason: reason, Message: msg, ObservedGeneration: c.Generation,
	})
}
