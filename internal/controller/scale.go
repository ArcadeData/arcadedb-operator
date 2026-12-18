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
)

// scaleReasons are the Progressing reasons this state machine owns; it leaves any other reason alone.
var scaleReasons = map[string]bool{
	reasonScalingUp: true, reasonScalingDown: true, reasonWaitingForQuorum: true, reasonWaitingForLeader: true,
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
		if sd.Removing != "" {
			finished, err := r.removeMember(ctx, c, sts, cl)
			if err != nil || !finished {
				return false, err
			}
		}
	}

	cur := replicasOf(sts)
	want := c.Spec.Replicas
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
		if err := r.setReplicas(ctx, sts, want); err != nil {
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

// startRemoval picks the highest ordinal as the next member to remove. It
// only records the choice: nothing is called until a later reconcile, so the
// decision to remove a member is never acted on before the status write that
// carries it, made from the resourceVersion this reconcile read, has succeeded.
func (r *ArcadeDBClusterReconciler) startRemoval(c *v1alpha1.ArcadeDBCluster, cur, want int32) {
	if majority := cur/2 + 1; want < majority && c.Annotations[AnnotationForceScaleDown] != "true" {
		c.Status.ScaleDown = nil
		setDegraded(c, reasonBelowMajority, fmt.Sprintf("refusing to scale from %d to %d: below a majority of %d voters", cur, want, cur))
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "scale-down refused")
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
		ok, err := r.removePeer(ctx, c, sts, cl, ord)
		if err != nil || !ok {
			return false, err
		}
		fallthrough
	case stepShrinkStatefulSet:
		if replicasOf(sts) > ord {
			if err := r.setReplicas(ctx, sts, ord); err != nil {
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
	sd.Removing, sd.Step = "", ""
	return true, nil
}

// transferLeader moves the leadership off the member being removed. ok is true
// once a remaining member leads.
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
	if sd.Step == stepTransferLeader {
		// Already asked: wait for the election to show in the observed status.
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("waiting for %s to hand over the leadership", sd.Removing))
		return false, nil
	}
	target := lowestReadyBelow(c, ord)
	if target == nil || target.PeerID == "" {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("no Ready member to take the leadership from %s", sd.Removing))
		return false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	if err := cl.TransferLeadership(cctx, r.Endpoint(c, ord), target.PeerID, transferTimeout); err != nil {
		return false, fmt.Errorf("transfer leadership from %s to %s: %w", sd.Removing, target.Pod, err)
	}
	actionsTotal.WithLabelValues("transfer_leader").Inc()
	r.event(c, corev1.EventTypeNormal, stepTransferLeader, fmt.Sprintf("Transferred leadership from %s to %s", sd.Removing, target.Pod))
	sd.Step = stepTransferLeader
	setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("leadership moving from %s to %s", sd.Removing, target.Pod))
	return false, nil
}

// removePeer removes the member from the Raft group through the leader, only
// while the cluster is Available. ok is true once the peer is out of the group.
func (r *ArcadeDBClusterReconciler) removePeer(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, ord int32) (ok bool, err error) {
	sd := c.Status.ScaleDown
	sd.Step = stepRemovePeer
	leader := c.Status.Leader
	if !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) || leader == "" || cl == nil {
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForQuorum, fmt.Sprintf("waiting for the cluster to be Available before removing %s", sd.Removing))
		return false, nil
	}
	if ordinalOf(leader) >= ord {
		// The leadership moved back onto a member being removed: transfer it again.
		sd.Step = ""
		setProgressing(c, metav1.ConditionTrue, reasonWaitingForLeader, fmt.Sprintf("%s leads again; moving the leadership before removing it", leader))
		return false, nil
	}
	leaderEndpoint := r.Endpoint(c, ordinalOf(leader))

	peerID, err := r.resolvePeerID(ctx, c, cl, leaderEndpoint)
	if err != nil {
		return false, err
	}
	if peerID == "" {
		if replicasOf(sts) <= ord {
			// The StatefulSet is shrunk only after the remove succeeded, so a member
			// already shrunk away and absent from the leader's peers is out of the group.
			sd.Step = stepShrinkStatefulSet
			return true, nil
		}
		setDegraded(c, reasonPeerUnresolved, fmt.Sprintf("cannot resolve the peer id of %s: not in status.members nor in the peers of leader %s", sd.Removing, leader))
		return false, nil
	}

	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	if err := cl.RemovePeer(cctx, leaderEndpoint, peerID); err != nil && !errors.Is(err, arcade.ErrNotFound) {
		return false, fmt.Errorf("remove peer %s (%s) through %s: %w", peerID, sd.Removing, leader, err)
	}
	actionsTotal.WithLabelValues("remove_peer").Inc()
	r.event(c, corev1.EventTypeNormal, stepRemovePeer, fmt.Sprintf("Removed peer %s (%s) from the Raft group", peerID, sd.Removing))
	sd.Step = stepShrinkStatefulSet
	return true, nil
}

// resolvePeerID returns the Raft peer id of status.scaleDown.removing: the one
// it reported, else the leader's peer whose id or address starts with its
// hostname. It returns "" when neither knows it.
func (r *ArcadeDBClusterReconciler) resolvePeerID(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, leaderEndpoint string) (string, error) {
	host := c.Status.ScaleDown.Removing
	for _, m := range c.Status.Members {
		if m.Pod == host && m.PeerID != "" {
			return m.PeerID, nil
		}
	}
	cctx, cancel := context.WithTimeout(ctx, observeTimeout)
	defer cancel()
	m, err := cl.Status(cctx, leaderEndpoint)
	if err != nil {
		logf.FromContext(ctx).Info("cannot read the leader's peers", "leader", c.Status.Leader, "error", err.Error())
		return "", nil
	}
	for _, p := range m.Peers {
		for _, s := range []string{p.ID, p.Address, p.HTTPAddress} {
			if hostMatches(s, host) {
				return p.ID, nil
			}
		}
	}
	return "", nil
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
	err = r.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: sd.Removing}, &corev1.Pod{})
	if err == nil {
		setProgressing(c, metav1.ConditionTrue, reasonScalingDown, fmt.Sprintf("waiting for pod %s to terminate before deleting its volumes", sd.Removing))
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("get pod %s: %w", sd.Removing, err)
	}
	claims := []string{"data-" + sd.Removing}
	if c.Spec.Storage.BackupsSize != nil {
		claims = append(claims, "backups-"+sd.Removing)
	}
	for _, name := range claims {
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: c.Namespace, Name: name}}
		err := r.Delete(ctx, pvc)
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

// setReplicas patches only the StatefulSet's replica count.
func (r *ArcadeDBClusterReconciler) setReplicas(ctx context.Context, sts *appsv1.StatefulSet, n int32) error {
	patch := client.MergeFrom(sts.DeepCopy())
	sts.Spec.Replicas = &n
	if err := r.Patch(ctx, sts, patch); err != nil {
		return fmt.Errorf("set StatefulSet %s replicas to %d: %w", sts.Name, n, err)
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
