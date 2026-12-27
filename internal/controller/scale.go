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
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

// Scale-down steps recorded in status.scaleDown.step.
const (
	stepTransferLeader    = "TransferLeader"
	stepRemovePeer        = "RemovePeer"
	stepShrinkStatefulSet = "ShrinkStatefulSet"
	stepHandlePVC         = "HandlePVC"
)

const (
	// AnnotationForceScaleDown lets a scale-down go below a majority of the current voters.
	AnnotationForceScaleDown = "arcadedb.com/force-scale-down"

	transferTimeout = 30 * time.Second
	actionTimeout   = 40 * time.Second

	reasonScalingUp        = "ScalingUp"
	reasonScalingDown      = "ScalingDown"
	reasonWaitingForQuorum = "WaitingForQuorum"
	reasonWaitingForLeader = "WaitingForLeader"
	reasonBelowMajority    = "BelowMajority"
	reasonPeerUnresolved   = "PeerUnresolved"
	reasonPeerStillPresent = "PeerStillPresent"
	reasonScaleDeferred    = "ScaleDeferred"
)

// scaleReasons are the Progressing reasons this state machine owns; it leaves any other reason alone.
var scaleReasons = map[string]bool{
	reasonScalingUp: true, reasonScalingDown: true, reasonWaitingForQuorum: true, reasonWaitingForLeader: true, reasonScaleDeferred: true,
	reasonWaitingForRun: true, reasonCertificateNameMissing: true, reasonWaitingForNodeReplacement: true,
}

// reconcileScale moves the StatefulSet replica count towards spec.replicas.
// It is the only writer of the StatefulSet's replicas after creation. Scale-up
// is one step; scale-down removes one member at a time, highest ordinal first,
// through the steps recorded in status.scaleDown. Each step's side effect is
// idempotent and happens before the status records that it is done, so a step
// repeated after a status conflict or an operator restart is harmless. That the
// removal of a peer is asked for is recorded before too, in startedAt.
//
// The replacement of a lost member goes ahead of what has not started, and of a removal that can be taken back. loss is what this
// reconcile knows about it.
func (r *ArcadeDBClusterReconciler) reconcileScale(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient,
	loss *replaceView) (done bool, err error) {
	if loss.wait.Reason == replacement.WaitScaleDown {
		if loss.scaleTakenBack, err = r.takeBackScaleDown(ctx, c, loss.sts, cl); err != nil {
			return false, err
		}
		if loss.scaleTakenBack {
			// The replacement waits for nothing now.
			loss.scaleKept = true
			r.noteWait(c, loss, true)
			return false, nil
		}
	}
	if sd := c.Status.ScaleDown; sd != nil {
		sd.TargetReplicas = c.Spec.Replicas
		if run := c.Status.ActiveRun; run != nil && sd.Removing != "" {
			// It started while the StatefulSet waited for its token.
			setProgressing(c, metav1.ConditionTrue, reasonWaitingForRun, fmt.Sprintf("the removal of %s waits for %s to finish", sd.Removing, describeRun(run)))
			return false, nil
		}
		if removed := sd.Removing; removed != "" {
			finished, err := r.removeMember(ctx, c, sts, cl)
			if err != nil || !finished {
				return false, err
			}
			r.noteRemoved(c, loss, sts, removed)
		}
	}

	cur := replicasOf(sts)
	want := c.Spec.Replicas
	if c.Status.Upgrade != nil && (want > cur || want < cur && !pausedOnLost(c, podName(c, cur-1))) {
		// No scale-up and no new removal while an upgrade runs, but that of the lost member it is
		// paused on. A removal already in progress finished above, and an upgrade never starts during one.
		if c.Status.ScaleDown != nil {
			// The next member goes after the upgrade. Kept until then, this would hold back every run.
			c.Status.ScaleDown, loss.scaleKept = nil, true
		}
		if !replacementGoesFirst(c) {
			setProgressing(c, metav1.ConditionTrue, reasonScaleDeferred, "scale deferred until upgrade completes")
		}
		return false, nil
	}
	switch {
	case want < cur:
		r.startRemoval(c, loss, cur, want)
		return false, nil
	case c.Status.ScaleDown != nil:
		// The target was raised to or above the members left: the scale-down is over.
		c.Status.ScaleDown = nil
		if !replacementGoesFirst(c) {
			setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "scale-down finished")
		}
	}
	if want > cur {
		if lost := r.scaleWaitsFor(c, loss); lost != "" {
			scaleWaits(c, want, lost)
			return false, nil
		}
		why, err := r.uncoveredMembers(ctx, c, cur, want)
		if err != nil {
			return false, err
		}
		if why != "" {
			setProgressing(c, metav1.ConditionFalse, reasonCertificateNameMissing, fmt.Sprintf("the scale-up to %d members waits: %s", want, why))
			return false, nil
		}
		pod, err := r.leftBehind(ctx, c, sts, cur, want)
		if err != nil {
			return false, err
		}
		if pod != "" {
			setProgressing(c, metav1.ConditionTrue, reasonScalingUp, fmt.Sprintf("the scale-up to %d members waits until pod %s is gone: "+
				"an earlier scale-down removed it, and it has a cluster token of before", want, pod))
			return false, nil
		}
		if err := r.setReplicas(ctx, c, sts, want); err != nil {
			return false, err
		}
		actionsTotal.WithLabelValues("scale_up").Inc()
		r.event(c, corev1.EventTypeNormal, "ScaleUp", fmt.Sprintf("Scaling up from %d to %d members", cur, want))
		setProgressing(c, metav1.ConditionTrue, reasonScalingUp, fmt.Sprintf("scaling up from %d to %d members", cur, want))
		return false, nil
	}
	return r.settle(c, want), nil
}

// noteRemoved finds out again what the replacement of the next lost member waits for, once a member is scaled away: what was found
// before is that it waits for that. Otherwise the next member could be chosen although the replacement is due.
func (r *ArcadeDBClusterReconciler) noteRemoved(c *v1alpha1.ArcadeDBCluster, loss *replaceView, sts *appsv1.StatefulSet, removed string) {
	if loss.sts == nil || len(c.Status.LostMembers) == 0 {
		return
	}
	loss.sts, loss.pods.replicas = sts, replicasOf(sts)
	// It was observed before it left, and does not count for a majority any more.
	c.Status.Members = slices.DeleteFunc(c.Status.Members, func(m v1alpha1.MemberStatus) bool { return m.Pod == removed })
	r.noteWait(c, loss, true)
	if c.Status.NodeReplacement == nil {
		r.announceReplacement(c, loss)
	}
}

// settle reports whether every member up to want is Ready, and ends a scale-up once it is.
func (r *ArcadeDBClusterReconciler) settle(c *v1alpha1.ArcadeDBCluster, want int32) bool {
	prog := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing)
	if prog != nil && !scaleReasons[prog.Reason] {
		return true
	}
	ready := int32(0)
	for _, m := range c.Status.Members {
		if m.Ready && ordinalOf(m.Pod) < want {
			ready++
		}
	}
	if prog != nil && prog.Reason == reasonScalingUp && prog.Status == metav1.ConditionTrue && ready < want {
		return false
	}
	setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "no scaling in progress")
	return true
}

// scaleDownAccepted reports whether the spec asks for fewer members than the current number, and not for less than a
// majority of them without the annotation that forces it.
func scaleDownAccepted(c *v1alpha1.ArcadeDBCluster, cur int32) bool {
	want := c.Spec.Replicas
	return want < cur && (want >= cur/2+1 || c.Annotations[AnnotationForceScaleDown] == annotationOn)
}

// nextRemoval returns the member that a scale-down removes next, when that is not recorded yet and nothing but a run or a
// replacement can keep it from starting, and "" otherwise. cur is the number of replicas of the StatefulSet. An upgrade keeps it
// from starting, unless it is paused on just that member.
func nextRemoval(c *v1alpha1.ArcadeDBCluster, cur int32) string {
	next := podName(c, cur-1)
	if sd := c.Status.ScaleDown; sd != nil && sd.Removing != "" || c.Status.Upgrade != nil && !pausedOnLost(c, next) ||
		c.Status.FullRestart != nil || !scaleDownAccepted(c, cur) {
		return ""
	}
	return next
}

// leavingMembers returns the members that a scale-down is to remove, the next one first, as long as nextRemoval has one. A lost
// one among them needs no replacement. One that is not the next counts only when enough of the members below it are Ready and listed
// by the leader for every removal before it, see removePeer, or the scale-down could wait for the replacement that it keeps from
// starting. unlisted is that of unlistedIn. During an upgrade only the next one counts: the upgrade goes ahead of the others, and needs them all.
func leavingMembers(c *v1alpha1.ArcadeDBCluster, cur int32, unlisted map[string]bool) []string {
	next := nextRemoval(c, cur)
	if next == "" {
		return nil
	}
	leaving := []string{next}
	if c.Status.Upgrade != nil {
		return leaving
	}
	for ord := cur - 1; ord > c.Spec.Replicas; ord-- {
		ready := 0
		for _, m := range c.Status.Members {
			if m.Ready && !unlisted[m.Pod] && ordinalOf(m.Pod) < ord {
				ready++
			}
		}
		if ready < majorityOf(int(ord)) {
			break
		}
		leaving = append(leaving, podName(c, ord-1))
	}
	return leaving
}

// scaleWaits reports that the scale to want members waits for the replacement of the member lost. When Progressing is about that
// replacement already, it stays.
func scaleWaits(c *v1alpha1.ArcadeDBCluster, want int32, lost string) {
	if !replacementGoesFirst(c) {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForNodeReplacement,
			fmt.Sprintf("the scale to %d members waits for the replacement of %s, whose node is gone", want, lost))
	}
}

// takeBackScaleDown clears a scale-down whose member is still in the Raft group, when it alone keeps the replacement of another
// member from starting: each would wait for the other. Not for a member that the scale-down removes later, see leavingMembers. The spec still asks for it, so it starts again afterwards. The leader's list
// decides, as startedAt goes when the leadership moves back to the member: while that list cannot be read, nothing is taken back.
// A removal that was asked for may still be under way. Only when that is long ago, and too few members are Ready to ask again, was
// it lost with its leader. One that gets through after all does no harm, as the replacement counts only members that are listed.
func (r *ArcadeDBClusterReconciler) takeBackScaleDown(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient) (taken bool, err error) {
	sd := c.Status.ScaleDown
	if sd == nil || sd.Removing == "" || !slices.Contains([]string{"", stepTransferLeader, stepRemovePeer}, sd.Step) {
		return false, nil
	}
	without := c.DeepCopy()
	without.Status.ScaleDown = nil
	lost, wait := replacement.MayStart(without, replacement.Others{Leaving: leavingMembers(without, replicasOf(sts), r.unlistedIn(c))}, r.now())
	if lost == "" || lost == sd.Removing || wait.Reason != "" {
		return false, nil
	}
	peers, err := r.leaderPeers(ctx, c, cl)
	if err != nil {
		// Only the end of the operator is an error. The scale-down says what cannot be read.
		return false, ctx.Err()
	}
	if _, listed := resolvePeerID(c, peers, sd.Removing); !listed {
		return false, nil
	}
	if !sd.StartedAt.IsZero() {
		if !r.now().After(sd.StartedAt.Add(stepTimeout(c))) {
			return false, nil
		}
		ready, _, err := r.listedReady(ctx, c, cl, sd.Removing, "")
		if err != nil {
			return false, ctx.Err()
		}
		if _, others := readyOthers(c, sd.Removing, ""); ready >= majorityOf(others) {
			return false, nil
		}
	}
	setProgressing(c, metav1.ConditionTrue, reasonReplacingMember,
		fmt.Sprintf("the replacement of %s is due. The scale-down, which has not removed %s yet, starts again after it", lost, sd.Removing))
	c.Status.ScaleDown = nil
	return true, nil
}

func majorityOf(members int) int { return members/2 + 1 }

// startRemoval picks the highest ordinal as the next member to remove. It
// only records the choice: nothing is called until a later reconcile, so the
// decision to remove a member is never acted on before the status write that
// carries it, made from the resourceVersion this reconcile read, has succeeded.
// The same write excludes a backup or restore that claims the cluster meanwhile;
// one that holds the claim already is waited for, and so is the replacement of another member.
func (r *ArcadeDBClusterReconciler) startRemoval(c *v1alpha1.ArcadeDBCluster, loss *replaceView, cur, want int32) {
	if !scaleDownAccepted(c, cur) {
		c.Status.ScaleDown = nil
		setScaleDegraded(c, reasonBelowMajority, fmt.Sprintf("refusing to scale from %d to %d: below a majority of %d voters", cur, want, cur))
		if !replacementGoesFirst(c) {
			setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "scale-down refused")
		}
		return
	}
	if lost := r.scaleWaitsFor(c, loss, append(leavingMembers(c, cur, r.unlistedIn(c)), podName(c, cur-1))...); lost != "" {
		scaleWaits(c, want, lost)
		return
	}
	if run := c.Status.ActiveRun; run != nil {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForRun, fmt.Sprintf("the scale-down to %d members waits for %s to finish", want, describeRun(run)))
		return
	}
	c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: want, Removing: podName(c, cur-1)}
	setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("removing %s (target %d members)", podName(c, cur-1), want))
}

// removeMember runs the steps for status.scaleDown.removing from the recorded
// one on, as far as they can go in this reconcile. finished is true once the
// member is gone and its volumes are handled.
func (r *ArcadeDBClusterReconciler) removeMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient) (finished bool, err error) {
	sd := c.Status.ScaleDown
	ord := ordinalOf(sd.Removing)
	if ord < 0 {
		return false, fmt.Errorf("status.scaleDown.removing %q is not a pod of %s", sd.Removing, c.Name)
	}
	behind := ""
	if n := c.Status.NodeReplacement; n != nil && n.Pod != sd.Removing {
		pods, err := r.upgradeView(ctx, c, sts, sts.Status.UpdateRevision)
		if err != nil {
			return false, err
		}
		behind = r.memberBehind(ctx, c, cl, pods)
	}
	switch sd.Step {
	case "", stepTransferLeader:
		ok, err := r.transferLeader(ctx, c, cl, ord, behind)
		if err != nil || !ok {
			return false, err
		}
		fallthrough
	case stepRemovePeer:
		ok, err := r.removePeer(ctx, c, cl, ord, behind)
		if err != nil || !ok {
			return false, err
		}
		fallthrough
	case stepShrinkStatefulSet:
		if replicasOf(sts) > ord {
			if err := r.setReplicas(ctx, c, sts, ord); err != nil {
				return false, err
			}
			actionsTotal.WithLabelValues("shrink_statefulset").Inc()
			r.event(c, corev1.EventTypeNormal, stepShrinkStatefulSet, fmt.Sprintf("Shrank StatefulSet %s to %d replicas", sts.Name, ord))
		}
		sd.Step = stepHandlePVC
		fallthrough
	case stepHandlePVC:
		// In the write that stores this step: the member is gone from the group and the StatefulSet, and nobody else ends its
		// replacement. Before that write the step is repeated, and gets here again.
		r.forgetLost(c, sd.Removing)
		ok, err := r.handlePVC(ctx, c, sts, ord)
		if err != nil || !ok {
			return false, err
		}
	default:
		return false, fmt.Errorf("unknown scale-down step %q", sd.Step)
	}
	sd.Removing, sd.Step, sd.TransferTarget, sd.StartedAt = "", "", "", metav1.Time{}
	return true, nil
}

// forgetLost removes what the status says about the loss of a member that was scaled away, and its replacement: no other member is
// replaced while that is recorded. An upgrade that waits for the member goes on.
func (r *ArcadeDBClusterReconciler) forgetLost(c *v1alpha1.ArcadeDBCluster, pod string) {
	if n := c.Status.NodeReplacement; n != nil && n.Pod == pod {
		c.Status.NodeReplacement = nil
		r.eventDropped(c, pod, "it was scaled away")
	}
	c.Status.LostMembers = slices.DeleteFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == pod })
	memberReplaced(c, pod, r.metaNow())
}

// transferLeader moves the leadership off the member being removed, asking
// again on each reconcile while it still leads. ok is true once a remaining
// member leads. behind, see memberBehind, is never asked to.
func (r *ArcadeDBClusterReconciler) transferLeader(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, ord int32, behind string) (ok bool, err error) {
	sd := c.Status.ScaleDown
	leader := c.Status.Leader
	if leader != "" && ordinalOf(leader) < ord {
		sd.Step = stepRemovePeer
		return true, nil
	}
	if leader != sd.Removing || cl == nil {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("waiting for a leader among the remaining members before removing %s", sd.Removing))
		return false, nil
	}
	unlisted := r.unlistedIn(c)
	// Prefer a member that stays after the whole scale-down, else one that stays after this pod.
	target := lowestReadyBelow(c, min(sd.TargetReplicas, ord), behind, unlisted)
	if target == nil {
		target = lowestReadyBelow(c, ord, behind, unlisted)
	}
	if target == nil || target.PeerID == "" {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("no Ready member to take the leadership from %s", sd.Removing)+describeBehind(c, behind))
		return false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	if err := cl.TransferLeadership(cctx, memberEndpoint(r.Endpoint, c, ord), target.PeerID, transferTimeout); err != nil {
		return false, fmt.Errorf("transfer leadership from %s to %s: %w", sd.Removing, target.Pod, err)
	}
	if sd.Step != stepTransferLeader || sd.TransferTarget != target.Pod {
		// Counted once per target, not on every re-ask.
		actionsTotal.WithLabelValues("transfer_leader").Inc()
		r.event(c, corev1.EventTypeNormal, stepTransferLeader, "Requested leadership transfer to "+target.Pod)
	}
	sd.Step, sd.TransferTarget = stepTransferLeader, target.Pod
	// Asked again on every reconcile until the observed leader is a remaining member.
	setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("waiting for %s to hand the leadership to %s", sd.Removing, target.Pod))
	return false, nil
}

// removePeer removes the member from the Raft group through the leader, only
// while the cluster is Available. behind, see memberBehind, does not count for the majority. ok is true once the peer is out of
// the group.
func (r *ArcadeDBClusterReconciler) removePeer(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, ord int32, behind string) (ok bool, err error) {
	sd := c.Status.ScaleDown
	sd.Step = stepRemovePeer
	leader := c.Status.Leader
	if !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) || leader == "" || cl == nil {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for the cluster to be Available before removing %s", sd.Removing))
		return false, nil
	}
	remaining, others := readyOthers(c, sd.Removing, behind)
	listed, _, unreadErr := r.listedReady(ctx, c, cl, sd.Removing, behind)
	if unreadErr == nil {
		remaining = listed
	}
	if need := majorityOf(others); remaining < need {
		// Removing the pod must leave a majority of the new configuration alive, or it cannot commit. That is less than the
		// majority of all members, which would never let a cluster go from two members to one.
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForQuorum,
			fmt.Sprintf("waiting for %d Ready members besides %s before removing it, %d are", need, sd.Removing, remaining)+describeBehind(c, behind))
		return false, nil
	}
	if ordinalOf(leader) >= ord {
		// The leadership moved back onto a member being removed: transfer it again.
		sd.Step, sd.StartedAt = "", metav1.Time{}
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("%s leads again; moving the leadership before removing it", leader))
		return false, nil
	}

	requested := !sd.StartedAt.IsZero()
	var removal peerRemoval
	if unreadErr != nil {
		// Without the leader's list the majority is not known: nothing is asked for.
		removal = peersUnread(c, sd.Removing, unreadErr)
	} else if removal, err = r.removeFromGroup(ctx, c, cl, sd.Removing, &sd.StartedAt); err != nil {
		return false, err
	}
	switch {
	case removal.gone:
		if requested {
			who := sd.Removing
			if removal.asked {
				who = fmt.Sprintf("peer %s (%s)", removal.peerID, sd.Removing)
			}
			actionsTotal.WithLabelValues("remove_peer").Inc()
			r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed %s from the Raft group", who))
		}
		sd.Step, sd.StartedAt = stepShrinkStatefulSet, metav1.Time{}
		return true, nil
	case removal.problem != "":
		setScaleDegraded(c, reasonPeerUnresolved, removal.problem)
		return false, nil
	case removal.waits == "":
		// Only startedAt was set: the next reconcile asks, once it is stored.
		setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("removing %s (target %d members)", sd.Removing, sd.TargetReplicas))
		return false, nil
	}

	// Unconfirmed: stay in RemovePeer and ask again on the next reconcile.
	logf.FromContext(ctx).Info("peer removal not confirmed", "pod", sd.Removing, "peer", removal.peerID, "reason", removal.waits)
	if requested && r.now().After(sd.StartedAt.Add(stepTimeout(c))) {
		setScaleDegraded(c, reasonPeerStillPresent, fmt.Sprintf("%s (peer %s) is still in the Raft group %s after its removal was requested: %s",
			sd.Removing, removal.peerID, stepTimeout(c), removal.waits))
	}
	setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("waiting for leader %s to confirm that %s left the Raft group: %s", leader, sd.Removing, removal.waits))
	return false, nil
}

// readyOthers counts the members other than pod, and how many of them are Ready, without behind, see memberBehind.
func readyOthers(c *v1alpha1.ArcadeDBCluster, pod, behind string) (ready, others int) {
	for _, m := range c.Status.Members {
		if m.Pod == pod {
			continue
		}
		others++
		if m.Ready && m.Pod != behind {
			ready++
		}
	}
	return ready, others
}

// handlePVC deletes the removed member's volumes when pvcRetention is Delete,
// once its pod is gone. ok is true when nothing is left to do.
func (r *ArcadeDBClusterReconciler) handlePVC(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, ord int32) (ok bool, err error) {
	sd := c.Status.ScaleDown
	if c.Spec.PVCRetention != v1alpha1.PVCDelete {
		return true, nil
	}
	if replicasOf(sts) > ord {
		// The pod belongs to the StatefulSet again: its volumes are in use.
		return true, nil
	}
	claims := []string{"data-" + sd.Removing}
	if c.Spec.Storage.BackupsSize != nil {
		claims = append(claims, "backups-"+sd.Removing)
	}
	for _, name := range claims {
		// Checked uncached right before each delete: a pod that exists again is using the volume.
		gone, err := r.podGone(ctx, c.Namespace, sd.Removing)
		if err != nil {
			return false, err
		}
		if !gone {
			setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("waiting for pod %s to terminate before deleting its volumes", sd.Removing))
			return false, nil
		}
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: name}}
		err = r.Delete(ctx, pvc)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("delete PersistentVolumeClaim %s: %w", name, err)
		}
		actionsTotal.WithLabelValues("delete_pvc").Inc()
		r.event(c, corev1.EventTypeNormal, "DeletePVC", "Deleted PersistentVolumeClaim "+name)
	}
	return true, nil
}

// podGone reports, from the API server, whether the pod does not exist.
func (r *ArcadeDBClusterReconciler) podGone(ctx context.Context, namespace, name string) (bool, error) {
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &corev1.Pod{})
	if err == nil {
		return false, nil
	}
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return false, fmt.Errorf("get pod %s: %w", name, err)
}

// setReplicas patches only the StatefulSet's replica count.
func (r *ArcadeDBClusterReconciler) setReplicas(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, n int32) error {
	patch := client.MergeFrom(sts.DeepCopy())
	sts.Spec.Replicas = &n
	if err := r.Patch(ctx, sts, patch); err != nil {
		return fmt.Errorf("set StatefulSet %s replicas to %d: %w", sts.Name, n, statefulSetError(c, err, sts))
	}
	return nil
}

// lowestReadyBelow returns the Ready member with the lowest ordinal below ord, but not behind, nor one that is unlisted: the
// leader hands the leadership only to a peer.
func lowestReadyBelow(c *v1alpha1.ArcadeDBCluster, ord int32, behind string, unlisted map[string]bool) *v1alpha1.MemberStatus {
	var best *v1alpha1.MemberStatus
	for i := range c.Status.Members {
		m := &c.Status.Members[i]
		o := ordinalOf(m.Pod)
		if m.Ready && m.Pod != behind && !unlisted[m.Pod] && o >= 0 && o < ord && (best == nil || o < ordinalOf(best.Pod)) {
			best = m
		}
	}
	return best
}

func setProgressing(c *v1alpha1.ArcadeDBCluster, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionProgressing, Status: s, Reason: reason, Message: msg, ObservedGeneration: c.Generation,
	})
}

func replicasOf(sts *appsv1.StatefulSet) int32 {
	if sts.Spec.Replicas == nil {
		return 1
	}
	return *sts.Spec.Replicas
}

func podName(c *v1alpha1.ArcadeDBCluster, ord int32) string {
	return fmt.Sprintf("%s-%d", c.Name, ord)
}

// ordinalOf returns the ordinal suffix of a pod name, or -1.
func ordinalOf(pod string) int32 {
	i := strings.LastIndexByte(pod, '-')
	if i < 0 {
		return -1
	}
	n, err := strconv.ParseInt(pod[i+1:], 10, 32)
	if err != nil {
		return -1
	}
	return int32(n)
}
