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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

// stepWait is what keeps a step of a replacement from being over, empty when nothing does.
type stepWait struct {
	msg string
	// gone says why the member is not to be replaced any more. Before the point of no return the replacement is dropped for it.
	gone string
	// graceRuns goes with gone when the grace period of the member is not over: the drop does not start it again.
	graceRuns bool
	// clockStops is for a wait that says nothing about the step: something cannot be read, or a run or a full restart goes first.
	clockStops bool
	// unread goes with clockStops when something cannot be read or judged, which may last for ever.
	unread bool
}

// replaceMember runs the recorded step, and stops before the next one until that is stored: what is deleted cannot be brought
// back, so the status always says first that it is being deleted. A replacement that is overtaken, or a step that takes too long,
// is dropped before the point of no return, and goes on after it. busy: scale and upgrade stand still, also in the reconcile that
// ends the replacement, but not after a timeout. Problems with a step are reported and not returned, so that the status is stored.
func (r *ArcadeDBClusterReconciler) replaceMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, v *replaceView) (
	busy bool, err error,
) {
	n := c.Status.NodeReplacement
	if n == nil {
		return false, nil
	}
	step, wasLate := n.Step, n.TimedOut
	wait, err := r.runStep(ctx, c, sts, cl, v)
	if err != nil {
		return true, err
	}
	if err := ctx.Err(); err != nil {
		// The operator stops: what failed for that is nothing to report.
		return true, err
	}
	r.noteUnread(c, n, wait.unread && !v.passed)
	if c.Status.NodeReplacement == nil {
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, n.Pod+" was replaced")
	} else if n.Step == step {
		r.judgeStep(ctx, c, cl, n, v.passed, wait)
	}
	if c.Status.NodeReplacement == nil {
		// What the next lost member waits for was found out with the record.
		r.noteWait(c, v, true)
		r.announceReplacement(c, v)
		return true, nil
	}
	v.waits = cmp.Or(wait.msg, wait.gone)
	msg := fmt.Sprintf("replacing %s, whose node %s is gone, at step %s", n.Pod, n.Node, describeWait(n.Step, v.waits))
	if prog := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing); !wasLate || prog == nil ||
		prog.Status != metav1.ConditionTrue || !scaleReasons[prog.Reason] {
		// After the timeout a scale may be under way, which goes by this condition.
		setProgressing(c, metav1.ConditionTrue, reasonReplacingMember, bounded(msg, maxConditionMessage))
	}
	return !wasLate, nil
}

// runStep takes the recorded step, unless something goes first.
func (r *ArcadeDBClusterReconciler) runStep(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, v *replaceView) (
	wait stepWait, err error,
) {
	n := c.Status.NodeReplacement
	switch {
	case v.sts == nil:
		return stepWait{msg: "waiting for the StatefulSet, which was missing", clockStops: true}, nil
	case restartRuns(c) && n.Step == v1alpha1.ReplaceRemovePeer:
		return stepWait{gone: aheadOfReplacement}, nil
	case !v.known:
		return stepWait{msg: v.unknown, clockStops: true, unread: true}, nil
	case restartRuns(c) && !v.passed:
		return stepWait{gone: aheadOfReplacement}, nil
	case restartRuns(c) && n.Step == v1alpha1.ReplaceWaitForMember:
		// The restart itself waits for the new member. Its time counts from the end of that, see restartScaleOrUpgrade.
		return stepWait{msg: "waiting for the full restart to finish", clockStops: true}, nil
	case c.Status.ActiveRun != nil && !n.TimedOut:
		// It started while the StatefulSet waited for its token. One that started after the timeout knows about the replacement.
		return stepWait{msg: "waiting for " + describeRun(c.Status.ActiveRun) + " to finish", clockStops: true}, nil
	}
	switch n.Step {
	case v1alpha1.ReplaceRemovePeer:
		return r.removeLostPeer(ctx, c, cl, n)
	case v1alpha1.ReplaceDeleteVolumes:
		return r.deleteVolumes(ctx, c, cl, n, v), nil
	case v1alpha1.ReplaceDeletePod:
		return stepWait{msg: r.deleteLostPod(ctx, c, n)}, nil
	case v1alpha1.ReplaceWaitForMember:
		return stepWait{msg: r.awaitMember(ctx, c, sts, cl, n, v.pods)}, nil
	}
	return stepWait{msg: "this operator does not know the step, and takes none"}, nil
}

// aheadOfReplacement is for a restart that cannot wait, such as one for an expired certificate.
const aheadOfReplacement = "a full restart is under way, which goes ahead of it"

// judgeStep decides on a step that is not over: it is dropped, or has timed out, or has time left. It was tried in this reconcile, so
// a time in which no operator ran is not held against it alone.
func (r *ArcadeDBClusterReconciler) judgeStep(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState,
	passed bool, wait stepWait) {
	limit := stepTimeout(c)
	taken := r.now().Sub(n.StartedAt.Time)
	switch {
	case wait.gone != "":
		r.dropUnlessPassed(ctx, c, cl, n, reasonNodeLost, wait.gone, wait.graceRuns)
	case wait.msg == "" || n.TimedOut:
	case passed:
		// Also while something cannot be read: nothing is dropped or deleted for it, and the others need not wait.
		restarts := restartRuns(c) && wait.clockStops
		n.TimedOut = taken > limit && !restarts
	case wait.clockStops:
		if wait.unread && r.now().After(n.UnreadSince.Add(limit)) {
			// Others must not wait for ever for reads that may never work again.
			r.dropUnlessPassed(ctx, c, cl, n, reasonNodeLost, fmt.Sprintf("for longer than %s, %s", limit, wait.msg), false)
		}
		// Not with a write on every look, so between a quarter and a half of the time is left when this ends. Never more than that, so
		// that one read that fails now and then does not start the time again.
		if taken > limit*3/4 {
			n.StartedAt = metav1.NewTime(r.now().Add(-limit / 2))
		}
	case taken > limit && n.Step == v1alpha1.ReplaceRemovePeer:
		r.dropUnlessPassed(ctx, c, cl, n, reasonPeerStillPresent, fmt.Sprintf("it did not leave the Raft group within %s: %s", limit, wait.msg), false)
	case taken > limit:
		r.dropUnlessPassed(ctx, c, cl, n, reasonNodeLost, fmt.Sprintf("its volumes were not deleted within %s: %s", limit, wait.msg), false)
	}
}

// noteUnread keeps since when it cannot be known whether the volume is lost. The time starts anew when nobody has
// looked for long, for example without an operator, by the same rule as that of a block: see blockedGap.
func (r *ArcadeDBClusterReconciler) noteUnread(c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState, unread bool) {
	if !unread {
		n.UnreadSince, n.UnreadSeen = metav1.Time{}, metav1.Time{}
		return
	}
	_, looked := r.looked.Load(client.ObjectKeyFromObject(c))
	if n.UnreadSince.IsZero() || !looked && r.now().After(n.UnreadSeen.Add(blockedGap)) {
		n.UnreadSince = r.metaNow()
	}
	if !r.now().Before(n.UnreadSeen.Add(blockedSeenEvery)) {
		n.UnreadSeen = r.metaNow()
	}
}

// dropUnlessPassed drops the replacement, unless the claim of the data is deleted or that cannot be read. It reads again, as a
// deletion may be accepted although its answer was lost.
func (r *ArcadeDBClusterReconciler) dropUnlessPassed(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState,
	reason, msg string, graceRuns bool) {
	if passed, err := r.pastDeletion(ctx, c, n); err == nil && !passed {
		r.dropReplacement(c, reason, msg+r.describeGroup(ctx, c, cl, n), graceRuns)
	}
}

// dropReplacement gives the replacement up before the point of no return. The grace period starts again, unless graceRuns: then the
// next attempt waits for the end of the one that runs. What waits goes first until that attempt. reason is that of Degraded while the
// member stays lost.
func (r *ArcadeDBClusterReconciler) dropReplacement(c *v1alpha1.ArcadeDBCluster, reason, msg string, graceRuns bool) {
	r.eventDropped(c, r.forgetReplacement(c, reason, msg, graceRuns), msg)
}

// forgetReplacement is dropReplacement without the Event, for a caller that stores the status itself. It returns the pod.
func (r *ArcadeDBClusterReconciler) forgetReplacement(c *v1alpha1.ArcadeDBCluster, reason, msg string, graceRuns bool) (pod string) {
	pod = c.Status.NodeReplacement.Pod
	c.Status.NodeReplacement = nil
	for i := range c.Status.LostMembers {
		if m := &c.Status.LostMembers[i]; m.Pod == pod {
			m.DroppedAt, m.DroppedReason, m.DroppedMessage = r.metaNow(), reason, bounded(msg, maxEventMessage)
			if !graceRuns {
				m.Since = r.metaNow()
			}
		}
	}
	setProgressing(c, metav1.ConditionFalse, reasonAsExpected, bounded("the replacement of "+pod+" was dropped: "+msg, maxConditionMessage))
	return pod
}

func (r *ArcadeDBClusterReconciler) eventDropped(c *v1alpha1.ArcadeDBCluster, pod, msg string) {
	r.event(c, corev1.EventTypeNormal, "NodeReplacementCancelled", bounded("Dropped the replacement of "+pod+": "+msg, maxEventMessage))
}

// describeGroup says that the member of a replacement that is dropped is out of the Raft group, "" when it is not. Without a client,
// or a leader that answers, the step tells.
func (r *ArcadeDBClusterReconciler) describeGroup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState) string {
	out := ". The member is out of the Raft group, and joins it again when it starts"
	peers, err := r.leaderPeers(ctx, c, cl)
	switch {
	case err != nil && n.Step == v1alpha1.ReplaceRemovePeer:
		return ". Its removal from the Raft group may have been asked for"
	case err != nil:
		// The step before says so.
		return out
	}
	if _, listed := resolvePeerID(c, peers, n.Pod); listed {
		return ""
	}
	return out
}

func (r *ArcadeDBClusterReconciler) nextStep(n *v1alpha1.NodeReplacementState, step string) {
	n.Step, n.StartedAt = step, r.metaNow()
}

// removeLostPeer is the step RemovePeer: the leader must not list the member any more.
func (r *ArcadeDBClusterReconciler) removeLostPeer(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState) (
	stepWait, error,
) {
	claims, wait := r.stillLost(ctx, c, n)
	if wait == (stepWait{}) {
		wait.msg = r.majorityWithout(ctx, c, cl, n.Pod)
	}
	if wait != (stepWait{}) {
		return wait, nil
	}
	n.Claims = claims
	removal, err := r.removeFromGroup(ctx, c, cl, n.Pod, &n.StartedAt)
	switch {
	case err != nil:
		return stepWait{}, err
	case removal.gone && removal.asked:
		actionsTotal.WithLabelValues("remove_peer").Inc()
		r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed peer %s (%s) from the Raft group", removal.peerID, n.Pod))
	case removal.gone:
		// It never joined, or an earlier request got through after all.
		r.event(c, corev1.EventTypeNormal, stepRemovePeer, n.Pod+" is not in the Raft group")
	case removal.problem != "":
		return stepWait{msg: removal.problem}, nil
	default:
		return stepWait{msg: "its removal from the Raft group is not confirmed: " + removal.waits}, nil
	}
	r.nextStep(n, v1alpha1.ReplaceDeleteVolumes)
	return stepWait{}, nil
}

// stillLost judges the member again, from the API server: before the point of no return nothing goes on when its pod has a node,
// its claim is another one, or its node is back. A node that was back and is gone again has a grace period of its own. While
// that runs, or one that was made longer, the replacement does not keep its place: it would hold back everything else. claims are those
// that may be deleted now.
func (r *ArcadeDBClusterReconciler) stillLost(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState) (
	claims []v1alpha1.LostClaim, wait stepWait,
) {
	if !replacementEnabled(c) {
		return nil, stepWait{gone: "nodeReplacement was turned off"}
	}
	at := slices.IndexFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == n.Pod })
	if at < 0 {
		return nil, stepWait{gone: "the member is not lost any more"}
	}
	p := &corev1.Pod{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: n.Pod}, p)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return nil, stepWait{msg: "its pod cannot be read: " + err.Error(), clockStops: true, unread: true}
	case err == nil && (p.Spec.NodeName != "" || podIsReady(p)):
		return nil, stepWait{gone: "its pod has a node"}
	}
	var nodes []metav1.PartialObjectMetadata
	loss, err := r.judgeMember(ctx, c, n.Pod, &nodes)
	switch {
	case err != nil:
		return nil, stepWait{msg: "it is not known whether its volume is lost: " + err.Error(), clockStops: true, unread: true}
	case loss.Unknown != "":
		return nil, stepWait{msg: "it is not known whether its volume is lost: " + loss.Unknown, clockStops: true, unread: true}
	case !loss.Lost, len(n.Claims) == 0, loss.claims[0] != n.Claims[0]:
		return nil, stepWait{gone: "the volume that was lost is not lost any more"}
	}
	if ends := replacement.GraceEnds(c, &c.Status.LostMembers[at]); r.now().Before(ends) {
		return nil, stepWait{gone: "the grace period started anew, or is longer now, and ends at " + describeTime(ends), graceRuns: true}
	}
	return loss.claims, stepWait{}
}

// majorityWithout returns what is missing for a majority of all members without pod, of those that are Ready and that the leader
// lists. That is also when the server accepts a removal without force.
func (r *ArcadeDBClusterReconciler) majorityWithout(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod string) (waits string) {
	if !available(c) {
		return "waiting for the cluster to be Available"
	}
	ready, need, err := r.listedReady(ctx, c, cl, pod, "")
	switch {
	case err != nil:
		return peersUnreadable(c.Status.Leader, err)
	case ready < need:
		return fmt.Sprintf("waiting for %d Ready members in the Raft group besides %s, %d are", need, pod, ready)
	}
	return ""
}

// deleteVolumes is the step DeleteVolumes. Before the first deletion everything is checked again, as the node may have returned
// and gone again while no operator ran, and the server adds a member that starts. After it only the recorded uids count, also when
// the node is back: the claims that proved the loss are gone. v.passed is set once a deletion was accepted.
func (r *ArcadeDBClusterReconciler) deleteVolumes(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState,
	v *replaceView) stepWait {
	if !v.passed {
		claims, wait := r.stillLost(ctx, c, n)
		if wait == (stepWait{}) {
			wait.msg = r.majorityWithout(ctx, c, cl, n.Pod)
		}
		if wait != (stepWait{}) {
			return wait
		}
		if !slices.Equal(claims, n.Claims) {
			// Stored first: after the first deletion the record alone says what else goes.
			n.Claims = claims
			return stepWait{}
		}
		peers, err := r.leaderPeers(ctx, c, cl)
		if err != nil {
			return stepWait{msg: peersUnreadable(c.Status.Leader, err)}
		}
		if _, listed := resolvePeerID(c, peers, n.Pod); listed {
			r.nextStep(n, v1alpha1.ReplaceRemovePeer)
			return stepWait{}
		}
	}
	var left []string
	for _, lost := range n.Claims {
		deleted, exists, err := r.deleteClaim(ctx, c, n, lost)
		if deleted && !v.passed {
			// The time before it was for the checks.
			v.passed, n.StartedAt = true, r.metaNow()
		}
		if err != nil {
			// The next claim waits too: that of the data is the first, and tells whether anything was deleted.
			return stepWait{msg: err.Error()}
		}
		if exists {
			left = append(left, lost.Name)
		}
	}
	if len(left) > 0 {
		return stepWait{msg: "waiting for the end of " + strings.Join(left, ", ")}
	}
	r.nextStep(n, v1alpha1.ReplaceDeletePod)
	return stepWait{}
}

// deleteClaim deletes the claim unless that was asked for already. deleted reports whether it is gone or on its way, and exists
// whether it is still there: a finalizer keeps it.
func (r *ArcadeDBClusterReconciler) deleteClaim(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState, lost v1alpha1.LostClaim) (
	deleted, exists bool, err error,
) {
	claim, err := r.recordedClaim(ctx, c, lost)
	switch {
	case err != nil:
		return false, false, err
	case claim == nil:
		return true, false, nil
	case !claim.DeletionTimestamp.IsZero():
		return true, true, nil
	}
	err = r.Delete(ctx, claim, client.Preconditions{UID: &lost.UID})
	if apierrors.IsNotFound(err) {
		return true, false, nil
	}
	if err != nil {
		return false, true, fmt.Errorf("PersistentVolumeClaim %s cannot be deleted: %w", lost.Name, err)
	}
	actionsTotal.WithLabelValues("delete_pvc").Inc()
	r.event(c, corev1.EventTypeNormal, "DeletePVC", fmt.Sprintf("Deleted PersistentVolumeClaim %s to replace %s. Its volume %s is left behind",
		lost.Name, n.Pod, lost.Volume))
	claim, err = r.recordedClaim(ctx, c, lost)
	return true, claim != nil || err != nil, err
}

// deleteLostPod is the step DeletePod. A pod with another uid, or one that has a node, is the new one already: the StatefulSet
// controller also makes the claims that a Pending pod misses.
func (r *ArcadeDBClusterReconciler) deleteLostPod(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState) (waits string) {
	p := &corev1.Pod{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: n.Pod}, p)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return "its pod cannot be read: " + err.Error()
	case err != nil, p.UID != n.PodUID, p.Spec.NodeName != "":
	case !p.DeletionTimestamp.IsZero():
		return "waiting for its pod to go"
	default:
		if err := r.deletePodAsRead(ctx, c, p, "to replace it with a new volume"); err != nil {
			return "its pod cannot be deleted: " + err.Error()
		}
	}
	r.nextStep(n, v1alpha1.ReplaceWaitForMember)
	return ""
}

// deletePodAsRead deletes the pod only as it was read: one that got a node since has the same uid and another resourceVersion.
func (r *ArcadeDBClusterReconciler) deletePodAsRead(ctx context.Context, c *v1alpha1.ArcadeDBCluster, p *corev1.Pod, why string) error {
	uid, version := p.UID, p.ResourceVersion
	err := r.Delete(ctx, p, client.Preconditions{UID: &uid, ResourceVersion: &version})
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	actionsTotal.WithLabelValues("delete_pod").Inc()
	r.event(c, corev1.EventTypeNormal, "DeletePod", fmt.Sprintf("Deleted pod %s %s", p.Name, why))
	return nil
}

// awaitMember is the step WaitForMember, which ends the replacement once the new member has caught up with the leader that lists
// it.
func (r *ArcadeDBClusterReconciler) awaitMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient,
	n *v1alpha1.NodeReplacementState, pods *upgradeView) (waits string) {
	if waits := r.newMemberWaits(ctx, c, cl, n, pods); waits != "" {
		return cmp.Or(r.restartStuck(ctx, c, sts, n), waits)
	}
	c.Status.NodeReplacement = nil
	memberReplaced(c, n.Pod, r.metaNow())
	actionsTotal.WithLabelValues("replace_member").Inc()
	r.event(c, corev1.EventTypeNormal, "MemberReplaced", fmt.Sprintf("%s has a new volume and has caught up with the leader", n.Pod))
	return ""
}

// newMemberWaits returns what the new member lacks to be as good as any other one, "" when it has caught up with the leader that
// lists it.
func (r *ArcadeDBClusterReconciler) newMemberWaits(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState,
	pods *upgradeView) string {
	if !pods.caughtUp(c, n.Pod) {
		return "waiting for it to be Ready, caught up and following the leader"
	}
	peers, err := r.leaderPeers(ctx, c, cl)
	switch {
	case err != nil:
		return peersUnreadable(c.Status.Leader, err)
	case !peerListed(peers, n.Pod, reportedPeerID(c, n.Pod)):
		return fmt.Sprintf("waiting for leader %s to list it", c.Status.Leader)
	}
	return ""
}

// memberBehind returns the member that is being replaced while it has not caught up, "" without one. It may be Ready, but does not
// have the data yet, so it does not count where another member is restarted or removed, and must not lead.
func (r *ArcadeDBClusterReconciler) memberBehind(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pods *upgradeView) string {
	if n := c.Status.NodeReplacement; n != nil && r.newMemberWaits(ctx, c, cl, n, pods) != "" {
		return n.Pod
	}
	return ""
}

// describeBehind says why a Ready member does not count, for the message of what waits for more of them.
func describeBehind(c *v1alpha1.ArcadeDBCluster, behind string) string {
	if m := memberOf(c, behind); m == nil || !m.Ready {
		return ""
	}
	return fmt.Sprintf("; %s is Ready but does not count, as it has a new volume and has not caught up", behind)
}

// restartStuck deletes a new pod that cannot start and does not have the update revision, so that a fixed template reaches it:
// with OnDelete nothing else does. One that runs is left alone, as it would resync from the start.
func (r *ArcadeDBClusterReconciler) restartStuck(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, n *v1alpha1.NodeReplacementState) (waits string) {
	p := &corev1.Pod{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: n.Pod}, p)
	switch {
	case apierrors.IsNotFound(err):
		return "waiting for its new pod"
	case err != nil:
		return "its pod cannot be read: " + err.Error()
	}
	why := cannotStart(p)
	if why == "" {
		return ""
	}
	target := sts.Status.UpdateRevision
	if target == "" || sts.Status.ObservedGeneration < sts.Generation || p.Labels[appsv1.ControllerRevisionHashLabelKey] == target ||
		!p.DeletionTimestamp.IsZero() {
		return "its new pod cannot start: " + why
	}
	if err := r.deletePodAsRead(ctx, c, p, fmt.Sprintf("to start it on revision %s, as it could not start: %s", target, why)); err != nil {
		return "its new pod, which cannot start, cannot be deleted: " + err.Error()
	}
	return "waiting for its new pod"
}

// cannotStart returns why the pod does not start, "" when it runs or may still start.
func cannotStart(p *corev1.Pod) string {
	if podIsReady(p) {
		return ""
	}
	for _, cond := range p.Status.Conditions {
		if p.Spec.NodeName == "" && cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
			return cond.Reason
		}
	}
	for _, s := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
		if w := s.State.Waiting; w != nil && slices.Contains([]string{"ImagePullBackOff", "ErrImagePull", "InvalidImageName", "CrashLoopBackOff"}, w.Reason) {
			return w.Reason
		}
	}
	return ""
}
