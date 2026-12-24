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
	"errors"
	"fmt"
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
	reasonWaitingForRun: true, reasonCertificateNameMissing: true,
}

// reconcileScale moves the StatefulSet replica count towards spec.replicas.
// It is the only writer of the StatefulSet's replicas after creation. Scale-up
// is one step; scale-down removes one member at a time, highest ordinal first,
// through the steps recorded in status.scaleDown. Each step's side effect is
// idempotent and happens before the status records it, so a step repeated
// after a status conflict or an operator restart is harmless.
func (r *ArcadeDBClusterReconciler) reconcileScale(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient) (done bool, err error) {
	if sd := c.Status.ScaleDown; sd != nil {
		sd.TargetReplicas = c.Spec.Replicas
		if run := c.Status.ActiveRun; run != nil && sd.Removing != "" {
			// It started while the StatefulSet waited for its token.
			setProgressing(c, metav1.ConditionTrue, reasonWaitingForRun, fmt.Sprintf("the removal of %s waits for %s to finish", sd.Removing, describeRun(run)))
			return false, nil
		}
		if sd.Removing != "" {
			finished, err := r.removeMember(ctx, c, sts, cl)
			if err != nil || !finished {
				return false, err
			}
		}
	}

	cur := replicasOf(sts)
	want := c.Spec.Replicas
	if c.Status.Upgrade != nil && want != cur {
		// No scale-up and no new removal while an upgrade runs; a removal already
		// in progress finished above, and an upgrade never starts during one.
		setProgressing(c, metav1.ConditionTrue, reasonScaleDeferred, "scale deferred until upgrade completes")
		return false, nil
	}
	switch {
	case want < cur:
		r.startRemoval(c, cur, want)
		return false, nil
	case c.Status.ScaleDown != nil:
		// The target was raised to or above the members left: the scale-down is over.
		c.Status.ScaleDown = nil
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "scale-down finished")
	}
	if want > cur {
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

// startRemoval picks the highest ordinal as the next member to remove. It
// only records the choice: nothing is called until a later reconcile, so the
// decision to remove a member is never acted on before the status write that
// carries it, made from the resourceVersion this reconcile read, has succeeded.
// The same write excludes a backup or restore that claims the cluster meanwhile;
// one that holds the claim already is waited for.
func (r *ArcadeDBClusterReconciler) startRemoval(c *v1alpha1.ArcadeDBCluster, cur, want int32) {
	if !scaleDownAccepted(c, cur) {
		c.Status.ScaleDown = nil
		setScaleDegraded(c, reasonBelowMajority, fmt.Sprintf("refusing to scale from %d to %d: below a majority of %d voters", cur, want, cur))
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "scale-down refused")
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
	switch sd.Step {
	case "", stepTransferLeader:
		ok, err := r.transferLeader(ctx, c, cl, ord)
		if err != nil || !ok {
			return false, err
		}
		fallthrough
	case stepRemovePeer:
		ok, err := r.removePeer(ctx, c, cl, ord)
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

// transferLeader moves the leadership off the member being removed, asking
// again on each reconcile while it still leads. ok is true once a remaining
// member leads.
func (r *ArcadeDBClusterReconciler) transferLeader(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, ord int32) (ok bool, err error) {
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
	// Prefer a member that stays after the whole scale-down, else one that stays after this pod.
	target := lowestReadyBelow(c, min(sd.TargetReplicas, ord))
	if target == nil {
		target = lowestReadyBelow(c, ord)
	}
	if target == nil || target.PeerID == "" {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("no Ready member to take the leadership from %s", sd.Removing))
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
// while the cluster is Available. ok is true once the peer is out of the group.
func (r *ArcadeDBClusterReconciler) removePeer(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, ord int32) (ok bool, err error) {
	sd := c.Status.ScaleDown
	sd.Step = stepRemovePeer
	leader := c.Status.Leader
	if !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) || leader == "" || cl == nil {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for the cluster to be Available before removing %s", sd.Removing))
		return false, nil
	}
	if remaining, need := readyRemaining(c, sd.Removing); remaining < need {
		// Removing the pod must leave a majority of the new configuration alive, or it cannot commit.
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForQuorum,
			fmt.Sprintf("waiting for %d Ready members besides %s before removing it, %d are", need, sd.Removing, remaining))
		return false, nil
	}
	if ordinalOf(leader) >= ord {
		// The leadership moved back onto a member being removed: transfer it again.
		sd.Step, sd.StartedAt = "", metav1.Time{}
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("%s leads again; moving the leadership before removing it", leader))
		return false, nil
	}
	leaderEndpoint := memberEndpoint(r.Endpoint, c, ordinalOf(leader))

	peerID, gone, lookupErr := r.resolvePeerID(ctx, c, cl, leaderEndpoint)
	if gone {
		// The leader answered and lists no peer for this pod: it is out of the group.
		if !sd.StartedAt.IsZero() {
			// A removal requested by an earlier reconcile is confirmed now.
			actionsTotal.WithLabelValues("remove_peer").Inc()
			r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed %s from the Raft group", sd.Removing))
		}
		sd.Step, sd.StartedAt = stepShrinkStatefulSet, metav1.Time{}
		return true, nil
	}
	if peerID == "" {
		setScaleDegraded(c, reasonPeerUnresolved, fmt.Sprintf("cannot resolve the peer id of %s: not in status.members and the peers of leader %s cannot be read or do not list the leader itself: %v", sd.Removing, leader, lookupErr))
		return false, nil
	}

	if sd.StartedAt.IsZero() {
		sd.StartedAt = r.metaNow()
	}
	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	// A 404 or a success is not taken on trust: the leader must stop listing the peer.
	removeErr := cl.RemovePeer(cctx, leaderEndpoint, peerID)
	if errors.Is(removeErr, arcade.ErrNotFound) {
		removeErr = nil
	}
	peers, lookupErr := r.leaderPeers(ctx, c, cl, leaderEndpoint)
	if removeErr == nil && lookupErr == nil && !peerListed(peers, sd.Removing, peerID) {
		actionsTotal.WithLabelValues("remove_peer").Inc()
		r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed peer %s (%s) from the Raft group", peerID, sd.Removing))
		sd.Step, sd.StartedAt = stepShrinkStatefulSet, metav1.Time{}
		return true, nil
	}

	// Unconfirmed: stay in RemovePeer and ask again on the next reconcile.
	why := fmt.Sprintf("leader %s still lists it", leader)
	switch {
	case removeErr != nil:
		why = fmt.Sprintf("the removal through %s failed: %v", leader, removeErr)
	case lookupErr != nil:
		why = fmt.Sprintf("the peers of leader %s cannot be read: %v", leader, lookupErr)
	}
	logf.FromContext(ctx).Info("peer removal not confirmed", "pod", sd.Removing, "peer", peerID, "reason", why)
	if r.now().After(sd.StartedAt.Add(stepTimeout(c))) {
		setScaleDegraded(c, reasonPeerStillPresent, fmt.Sprintf("%s (peer %s) is still in the Raft group %s after its removal was requested: %s",
			sd.Removing, peerID, stepTimeout(c), why))
	}
	setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("waiting for leader %s to confirm that %s left the Raft group: %s", leader, sd.Removing, why))
	return false, nil
}

// resolvePeerID returns the Raft peer id of status.scaleDown.removing: the one
// it reported, else the leader's peer whose id or address starts with its
// hostname. gone is true only when the leader answered and lists no such peer.
// Otherwise an empty id comes with the error that kept the leader from answering.
func (r *ArcadeDBClusterReconciler) resolvePeerID(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, leaderEndpoint string) (id string, gone bool, err error) {
	host := c.Status.ScaleDown.Removing
	for _, m := range c.Status.Members {
		if m.Pod == host && m.PeerID != "" {
			return m.PeerID, false, nil
		}
	}
	peers, err := r.leaderPeers(ctx, c, cl, leaderEndpoint)
	if err != nil {
		return "", false, err
	}
	for _, p := range peers {
		for _, s := range []string{p.ID, p.Address, p.HTTPAddress} {
			if hostMatches(s, host) {
				return p.ID, false, nil
			}
		}
	}
	return "", true, nil
}

// leaderPeers returns the peers the leader lists, only when the list names the
// leader itself: a list that does not cannot prove that a pod is gone.
func (r *ArcadeDBClusterReconciler) leaderPeers(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, leaderEndpoint string) ([]arcade.Peer, error) {
	cctx, cancel := context.WithTimeout(ctx, observeTimeout)
	defer cancel()
	m, err := cl.Status(cctx, leaderEndpoint)
	if err != nil {
		logf.FromContext(ctx).Info("cannot read the leader's peers", "leader", c.Status.Leader, "error", err.Error())
		return nil, err
	}
	if !listsHost(m.Peers, c.Status.Leader) {
		return nil, fmt.Errorf("the peers of %s do not list %s itself", c.Status.Leader, c.Status.Leader)
	}
	return m.Peers, nil
}

// peerListed reports whether peers still hold the peer id or a peer whose id or address names host.
func peerListed(peers []arcade.Peer, host, peerID string) bool {
	for _, p := range peers {
		if p.ID == peerID || hostMatches(p.ID, host) || hostMatches(p.Address, host) || hostMatches(p.HTTPAddress, host) {
			return true
		}
	}
	return false
}

// listsHost reports whether a peer's id or address names host.
func listsHost(peers []arcade.Peer, host string) bool {
	for _, p := range peers {
		if hostMatches(p.ID, host) || hostMatches(p.Address, host) || hostMatches(p.HTTPAddress, host) {
			return true
		}
	}
	return false
}

// readyRemaining counts the Ready members other than removing, and the
// majority of the configuration left once removing is out.
func readyRemaining(c *v1alpha1.ArcadeDBCluster, removing string) (ready, need int) {
	ready, others := readyOthers(c, removing)
	return ready, others/2 + 1
}

// readyOthers counts the members other than pod, and how many of them are Ready.
func readyOthers(c *v1alpha1.ArcadeDBCluster, pod string) (ready, others int) {
	for _, m := range c.Status.Members {
		if m.Pod == pod {
			continue
		}
		others++
		if m.Ready {
			ready++
		}
	}
	return ready, others
}

// hostMatches reports whether s is host, or starts with host followed by a
// separator, so pod-1 does not match pod-10.
func hostMatches(s, host string) bool {
	if !strings.HasPrefix(s, host) {
		return false
	}
	if len(s) == len(host) {
		return true
	}
	return strings.ContainsRune(".:_", rune(s[len(host)]))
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

// lowestReadyBelow returns the Ready member with the lowest ordinal below ord.
func lowestReadyBelow(c *v1alpha1.ArcadeDBCluster, ord int32) *v1alpha1.MemberStatus {
	var best *v1alpha1.MemberStatus
	for i := range c.Status.Members {
		m := &c.Status.Members[i]
		o := ordinalOf(m.Pod)
		if m.Ready && o >= 0 && o < ord && (best == nil || o < ordinalOf(best.Pod)) {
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
