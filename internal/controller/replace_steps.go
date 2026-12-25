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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

// replaceMember runs the recorded step, and stops before the next one until that is stored: what is deleted cannot be brought
// back, so the status always says first that it is being deleted. busy: scale and upgrade stand still, also in the reconcile that
// ends the replacement. Problems with a step are reported and not returned, so that the status is stored.
func (r *ArcadeDBClusterReconciler) replaceMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, v replaceView) (
	busy bool, err error,
) {
	n := c.Status.NodeReplacement
	if n == nil {
		return false, nil
	}
	var waits string
	switch {
	case v.sts == nil:
		waits = "waiting for the StatefulSet, which was missing"
	case !v.known:
		waits = v.unknown
	case c.Status.ActiveRun != nil:
		// It started while the StatefulSet waited for its token.
		waits = "waiting for " + describeRun(c.Status.ActiveRun) + " to finish"
	case n.Step == v1alpha1.ReplaceRemovePeer:
		waits, err = r.removeLostPeer(ctx, c, cl, n)
	case n.Step == v1alpha1.ReplaceDeleteVolumes:
		waits = r.deleteVolumes(ctx, c, cl, n, v.passed)
	case n.Step == v1alpha1.ReplaceDeletePod:
		waits = r.deleteLostPod(ctx, c, n)
	case n.Step == v1alpha1.ReplaceWaitForMember:
		waits = r.awaitMember(ctx, c, sts, cl, n, v.pods)
	default:
		err = fmt.Errorf("unknown step %q of the replacement of %s", n.Step, n.Pod)
	}
	if err != nil {
		return true, err
	}
	if err := ctx.Err(); err != nil {
		// The operator stops: what failed for that is nothing to report.
		return true, err
	}
	if c.Status.NodeReplacement == nil {
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, n.Pod+" was replaced")
		return true, nil
	}
	msg := fmt.Sprintf("replacing %s, whose node %s is gone, at step %s", n.Pod, n.Node, n.Step)
	if waits != "" {
		msg += "; " + waits
	}
	setProgressing(c, metav1.ConditionTrue, reasonReplacingMember, bounded(msg, maxConditionMessage))
	return true, nil
}

func (r *ArcadeDBClusterReconciler) nextStep(n *v1alpha1.NodeReplacementState, step string) {
	n.Step, n.StartedAt = step, r.metaNow()
}

// removeLostPeer is the step RemovePeer: the leader must not list the member any more. waits is what keeps it from that.
func (r *ArcadeDBClusterReconciler) removeLostPeer(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState) (
	waits string, err error,
) {
	claims, waits := r.stillLost(ctx, c, n)
	if waits == "" {
		waits = r.majorityWithout(ctx, c, cl, n.Pod)
	}
	if waits != "" {
		return waits, nil
	}
	n.Claims = claims
	removal, err := r.removeFromGroup(ctx, c, cl, n.Pod, &n.StartedAt)
	switch {
	case err != nil:
		return "", err
	case removal.gone && removal.asked:
		actionsTotal.WithLabelValues("remove_peer").Inc()
		r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed peer %s (%s) from the Raft group", removal.peerID, n.Pod))
	case removal.gone:
		// It never joined, or an earlier request got through after all.
		r.event(c, corev1.EventTypeNormal, stepRemovePeer, n.Pod+" is not in the Raft group")
	case removal.problem != "":
		return removal.problem, nil
	default:
		return "its removal from the Raft group is not confirmed: " + removal.waits, nil
	}
	r.nextStep(n, v1alpha1.ReplaceDeleteVolumes)
	return "", nil
}

// stillLost judges the member again, from the API server: before the point of no return nothing goes on when its pod has a node,
// its claim is another one, or its node is back. A node that was back and is gone again has a grace period of its own. claims are
// those that may be deleted now.
func (r *ArcadeDBClusterReconciler) stillLost(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState) (
	claims []v1alpha1.LostClaim, waits string,
) {
	if !replacementEnabled(c) {
		return nil, "it stands still, as nodeReplacement was turned off"
	}
	at := slices.IndexFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == n.Pod })
	if at < 0 {
		return nil, "it stands still, as the member is not lost any more"
	}
	if ends := replacement.GraceEnds(c, &c.Status.LostMembers[at]); r.now().Before(ends) {
		return nil, "waiting for the end of the grace period, which started anew, at " + describeTime(ends)
	}
	p := &corev1.Pod{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: n.Pod}, p)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return nil, "its pod cannot be read: " + err.Error()
	case err == nil && (p.Spec.NodeName != "" || podIsReady(p)):
		return nil, "it stands still, as its pod has a node"
	}
	var nodes []metav1.PartialObjectMetadata
	loss, err := r.judgeMember(ctx, c, n.Pod, &nodes)
	switch {
	case err != nil:
		return nil, "it is not known whether its volume is lost: " + err.Error()
	case loss.Unknown != "":
		return nil, "it is not known whether its volume is lost: " + loss.Unknown
	case !loss.Lost, len(n.Claims) == 0, loss.claims[0] != n.Claims[0]:
		return nil, "it stands still, as the volume that was lost is not lost any more"
	}
	return loss.claims, ""
}

// majorityWithout returns what is missing for a majority of all members without pod, of those that are Ready and that the leader
// lists. That is also when the server accepts a removal without force.
func (r *ArcadeDBClusterReconciler) majorityWithout(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod string) (waits string) {
	if !available(c) {
		return "waiting for the cluster to be Available"
	}
	ready, need, err := r.listedReady(ctx, c, cl, pod)
	switch {
	case err != nil:
		return peersUnreadable(c.Status.Leader, err)
	case ready < need:
		return fmt.Sprintf("waiting for %d Ready members in the Raft group besides %s, %d are", need, pod, ready)
	}
	return ""
}

// deleteVolumes is the step DeleteVolumes. Before the first deletion everything is checked again, as the node may have returned
// and gone again while no operator ran, and the server adds a member that starts. After it only the recorded uids count.
func (r *ArcadeDBClusterReconciler) deleteVolumes(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, n *v1alpha1.NodeReplacementState,
	passed bool) (waits string) {
	if !passed {
		claims, waits := r.stillLost(ctx, c, n)
		if waits == "" {
			waits = r.majorityWithout(ctx, c, cl, n.Pod)
		}
		if waits != "" {
			return waits
		}
		if !slices.Equal(claims, n.Claims) {
			// Stored first: after the first deletion the record alone says what else goes.
			n.Claims = claims
			return ""
		}
		peers, err := r.leaderPeers(ctx, c, cl)
		if err != nil {
			return peersUnreadable(c.Status.Leader, err)
		}
		if _, listed := resolvePeerID(c, peers, n.Pod); listed {
			r.nextStep(n, v1alpha1.ReplaceRemovePeer)
			return ""
		}
	}
	var left []string
	for _, lost := range n.Claims {
		exists, err := r.deleteClaim(ctx, c, n, lost)
		if err != nil {
			// The next claim waits too: that of the data is the first, and tells whether anything was deleted.
			return "its volumes cannot be deleted: " + err.Error()
		}
		if exists {
			left = append(left, lost.Name)
		}
	}
	if len(left) > 0 {
		return "waiting for the end of " + strings.Join(left, ", ")
	}
	r.nextStep(n, v1alpha1.ReplaceDeletePod)
	return ""
}

// deleteClaim deletes the claim unless that was asked for already, and reports whether it still exists: a finalizer keeps it.
func (r *ArcadeDBClusterReconciler) deleteClaim(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState, lost v1alpha1.LostClaim) (
	exists bool, err error,
) {
	claim, err := r.recordedClaim(ctx, c, lost)
	if err != nil || claim == nil {
		return false, err
	}
	if !claim.DeletionTimestamp.IsZero() {
		return true, nil
	}
	err = r.Delete(ctx, claim, client.Preconditions{UID: &lost.UID})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return true, fmt.Errorf("delete PersistentVolumeClaim %s: %w", lost.Name, err)
	}
	actionsTotal.WithLabelValues("delete_pvc").Inc()
	r.event(c, corev1.EventTypeNormal, "DeletePVC", fmt.Sprintf("Deleted PersistentVolumeClaim %s to replace %s. Its volume %s is left behind",
		lost.Name, n.Pod, lost.Volume))
	claim, err = r.recordedClaim(ctx, c, lost)
	return claim != nil || err != nil, err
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
	if !pods.caughtUp(c, n.Pod) {
		return cmp.Or(r.restartStuck(ctx, c, sts, n), "waiting for it to be Ready, caught up and following the leader")
	}
	peers, err := r.leaderPeers(ctx, c, cl)
	switch {
	case err != nil:
		return peersUnreadable(c.Status.Leader, err)
	case !peerListed(peers, n.Pod, reportedPeerID(c, n.Pod)):
		return fmt.Sprintf("waiting for leader %s to list it", c.Status.Leader)
	}
	c.Status.NodeReplacement = nil
	actionsTotal.WithLabelValues("replace_member").Inc()
	r.event(c, corev1.EventTypeNormal, "MemberReplaced", fmt.Sprintf("%s has a new volume and has caught up with the leader", n.Pod))
	return ""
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
