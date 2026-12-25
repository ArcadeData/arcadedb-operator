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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

const (
	reasonNodeLost                  = "NodeLost"
	reasonNodeLossUnknown           = "NodeLossUnknown"
	reasonWaitingForNodeReplacement = "WaitingForNodeReplacement"
	// reasonReplacingMember on Progressing also stands for a replacement that is due and waits for a run: it holds back the
	// runs queued behind that one.
	reasonReplacingMember = "ReplacingMember"

	waitsForNodeReplacement = "the replacement of a member whose node is gone"
)

// replaceView is what one reconcile found out about lost members, for the steps and the conditions.
type replaceView struct {
	passed, known bool   // the point of no return; known is false when something could not be read
	unknown       string // for NodeLossUnknown
	// wait is what the replacement of the next lost member waits for, zero when it is due.
	wait replacement.Wait
	// sts, pods and unsure are what the wait was decided on: unsure are the members that could not be judged. sts is nil when
	// nothing was looked at.
	sts    *appsv1.StatefulSet
	pods   *upgradeView
	unsure map[string]bool
	// found is what was read of the members that are lost.
	found map[string]memberLoss
}

// memberLoss is what the claims of a member say.
type memberLoss struct {
	replacement.Loss
	// claims are those that were lost, for a replacement to delete: that of the data first.
	claims []v1alpha1.LostClaim
}

// detectLoss brings lostMembers up to date and records a start, in one write of the status before anything else.
// wrote ends the reconcile when a replacement was started. While the StatefulSet is missing nothing changes.
func (r *ArcadeDBClusterReconciler) detectLoss(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (v replaceView, wrote bool, err error) {
	v = replaceView{known: true, found: map[string]memberLoss{}}
	before, recorded := c.Status.LostMembers, c.Status.NodeReplacement.DeepCopy()
	enabled := replacementEnabled(c)
	if !enabled {
		c.Status.LostMembers = nil
	}
	if enabled || recorded != nil {
		sts, err := r.liveStatefulSet(ctx, c)
		if err != nil {
			return v, false, err
		}
		if sts == nil {
			v.wait = replacement.Wait{Reason: replacement.WaitStatefulSet, Message: "the StatefulSet is missing", Holds: true}
			return v, false, nil
		}
		if v.pods, err = r.upgradeView(ctx, c, sts, sts.Status.UpdateRevision); err != nil {
			return v, false, err
		}
		v.sts = sts
		if enabled {
			v.unsure = r.findLost(ctx, c, v.pods, &v)
		}
		r.findPassed(ctx, c, &v)
		r.noteWait(c, &v)
	}
	started := r.startReplacement(c, &v)
	if apiequality.Semantic.DeepEqual(before, c.Status.LostMembers) && apiequality.Semantic.DeepEqual(recorded, c.Status.NodeReplacement) {
		return v, false, nil
	}
	if err := r.writeStatus(ctx, c); err != nil {
		return v, false, fmt.Errorf("record the lost members: %w", err)
	}
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		if !slices.ContainsFunc(before, func(b v1alpha1.LostMember) bool { return b.Pod == m.Pod && b.Node == m.Node }) {
			msg := "The grace period before its replacement ends at " + describeTime(replacement.GraceEnds(c, m))
			if v.wait.Reason == replacement.WaitTooFewMembers {
				msg = "It is not replaced: " + v.wait.Message
			}
			r.event(c, corev1.EventTypeWarning, reasonNodeLost, describeLoss(m)+". "+msg)
		}
	}
	if started {
		n := c.Status.NodeReplacement
		r.event(c, corev1.EventTypeNormal, "NodeReplacementStarted", fmt.Sprintf("Started to replace %s, whose volume was on node %s, which is gone", n.Pod, n.Node))
	}
	return v, started, nil
}

func replacementEnabled(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Spec.NodeReplacement != nil && c.Spec.NodeReplacement.Enabled
}

// startReplacement records the replacement of the next lost member when it waits for nothing. Nothing is called before a later
// reconcile has read the record back, so a run that claims the cluster at the same time excludes it.
func (r *ArcadeDBClusterReconciler) startReplacement(c *v1alpha1.ArcadeDBCluster, v *replaceView) bool {
	next := replacement.Next(&c.Status)
	if next == nil || v.wait.Reason != "" {
		return false
	}
	loss, ok := v.found[next.Pod]
	if !ok {
		return false
	}
	n := &v1alpha1.NodeReplacementState{
		Pod: next.Pod, Node: loss.Node, NodeKey: loss.NodeKey, Step: v1alpha1.ReplaceRemovePeer, StartedAt: r.metaNow(),
		Claims: loss.claims, OthersUpdated: next.OthersUpdated,
	}
	if p := v.pods.pods[next.Pod]; p != nil {
		n.PodUID = p.UID
	}
	c.Status.NodeReplacement, next.DroppedAt = n, metav1.Time{}
	return true
}

// findPassed finds out whether the replacement is past the point of no return: the claim of the data, which is deleted first, is
// gone or on its way. That it was somebody else who deleted it makes no difference. The other claim does not tell, as the
// member may still run on its data.
func (r *ArcadeDBClusterReconciler) findPassed(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	n := c.Status.NodeReplacement
	switch {
	case n == nil || n.Step == v1alpha1.ReplaceRemovePeer:
	case n.Step != v1alpha1.ReplaceDeleteVolumes:
		v.passed = true
	case len(n.Claims) > 0:
		claim, err := r.recordedClaim(ctx, c, n.Claims[0])
		if err != nil {
			v.known, v.unknown = false, fmt.Sprintf("it is not known whether the volume of %s is deleted: %v", n.Pod, err)
			return
		}
		v.passed = claim == nil || !claim.DeletionTimestamp.IsZero()
	}
}

// recordedClaim reads the claim, nil when it is gone or another one has its name.
func (r *ArcadeDBClusterReconciler) recordedClaim(ctx context.Context, c *v1alpha1.ArcadeDBCluster, lost v1alpha1.LostClaim) (*corev1.PersistentVolumeClaim, error) {
	claim := &corev1.PersistentVolumeClaim{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: lost.Name}, claim)
	switch {
	case apierrors.IsNotFound(err), err == nil && claim.UID != lost.UID:
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("read PersistentVolumeClaim %s: %w", lost.Name, err)
	}
	return claim, nil
}

// findLost sets lostMembers. Of a member that cannot be judged the entry stays as it is, and none is added: unsure names it, and
// v.unknown says why. After a read that fails v.known is false, and no other member is judged.
func (r *ArcadeDBClusterReconciler) findLost(ctx context.Context, c *v1alpha1.ArcadeDBCluster, pods *upgradeView, v *replaceView) (unsure map[string]bool) {
	var lost []v1alpha1.LostMember
	var nodes []metav1.PartialObjectMetadata
	unsure = map[string]bool{}
	for i := range pods.replicas {
		name := podName(c, i)
		if p := pods.pods[name]; p != nil && (p.Spec.NodeName != "" || podIsReady(p)) {
			// A pod of a node that is gone is removed by Kubernetes, and the next one stays Pending.
			continue
		}
		var entry *v1alpha1.LostMember
		if at := slices.IndexFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == name }); at >= 0 {
			entry = &c.Status.LostMembers[at]
		}
		var loss memberLoss
		if v.known {
			var err error
			if loss, err = r.judgeMember(ctx, c, name, &nodes); err != nil {
				v.known, v.unknown = false, fmt.Sprintf("it is not known whether %s lost its volume with its node: %v", name, err)
			}
		}
		switch {
		case !v.known:
		case loss.Unknown != "":
			unsure[name] = true
			v.unknown = fmt.Sprintf("it is not known whether %s lost its volume with its node: %s", name, loss.Unknown)
		case !loss.Lost:
			continue
		case entry == nil || entry.Node != loss.Node:
			entry = &v1alpha1.LostMember{Pod: name, Node: loss.Node, Since: r.metaNow()}
		}
		if v.known && loss.Lost {
			v.found[name] = loss
		}
		if entry != nil {
			lost = append(lost, *entry)
		}
	}
	c.Status.LostMembers = lost
	return unsure
}

// judgeMember says whether the member lost the volume of its data, and that of its backups with it. The error of a read means that
// nothing is known, and so does a volume for the backups that cannot be judged: the new pod could not start with it.
func (r *ArcadeDBClusterReconciler) judgeMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, pod string, nodes *[]metav1.PartialObjectMetadata) (
	memberLoss, error,
) {
	claim, loss, err := r.judgeClaim(ctx, c, "data-"+pod, nodes)
	if err != nil || !loss.Lost {
		return memberLoss{Loss: loss}, err
	}
	found := memberLoss{Loss: loss, claims: []v1alpha1.LostClaim{claim}}
	if c.Spec.Storage.BackupsSize == nil {
		return found, nil
	}
	claim, loss, err = r.judgeClaim(ctx, c, "backups-"+pod, nodes)
	switch {
	case err != nil:
		return memberLoss{}, err
	case loss.Unknown != "":
		return memberLoss{Loss: replacement.Loss{Unknown: "the volume of its backups: " + loss.Unknown}}, nil
	case loss.Lost:
		found.claims = append(found.claims, claim)
	}
	return found, nil
}

// judgeClaim reads the claim and its volume, and the nodes unless they were needed already.
func (r *ArcadeDBClusterReconciler) judgeClaim(ctx context.Context, c *v1alpha1.ArcadeDBCluster, name string, nodes *[]metav1.PartialObjectMetadata) (
	lost v1alpha1.LostClaim, loss replacement.Loss, err error,
) {
	claim := &corev1.PersistentVolumeClaim{}
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, claim)
	switch {
	case apierrors.IsNotFound(err):
		return lost, loss, nil
	case err != nil:
		return lost, loss, fmt.Errorf("read its claim: %w", err)
	case claim.Spec.VolumeName == "":
		return lost, loss, nil
	}
	volume := &corev1.PersistentVolume{}
	err = r.reader().Get(ctx, types.NamespacedName{Name: claim.Spec.VolumeName}, volume)
	switch {
	case apierrors.IsNotFound(err):
		return lost, loss, nil
	case err != nil:
		return lost, loss, fmt.Errorf("read its volume: %w", err)
	}
	if *nodes == nil {
		list := &metav1.PartialObjectMetadataList{}
		list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("NodeList"))
		if err := r.reader().List(ctx, list); err != nil {
			return lost, loss, fmt.Errorf("list the nodes: %w", err)
		}
		if len(list.Items) == 0 {
			// The operator runs on one.
			return lost, loss, errors.New("the list of nodes is empty")
		}
		*nodes = list.Items
	}
	return v1alpha1.LostClaim{Name: claim.Name, UID: claim.UID, Volume: volume.Name}, replacement.Judge(claim, volume, *nodes, r.NodeKeys), nil
}

// othersOf says what the pods of the members that are not lost tell, nor being replaced. A lost one tells nothing: it neither runs a
// revision nor settles before it is replaced, so that two lost members would wait for each other.
func othersOf(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, pods *upgradeView) replacement.Others {
	var others replacement.Others
	if pods.target == "" || sts.Status.ObservedGeneration < sts.Generation {
		return others
	}
	for i := range pods.replicas {
		name := podName(c, i)
		if n := c.Status.NodeReplacement; n != nil && n.Pod == name ||
			slices.ContainsFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == name }) {
			continue
		}
		p := pods.pods[name]
		if p != nil {
			updated := pods.revision(p) == pods.target
			others.Updated = new(updated && (others.Updated == nil || *others.Updated))
		}
		// The rule of selectNext.
		if u := c.Status.Upgrade; u != nil && others.Busy == "" && !slices.Contains(u.TimedOut, name) &&
			(pods.live(name) == nil || pods.revision(p) == pods.target && !pods.settled(c, name)) {
			others.Busy = name
		}
	}
	return others
}

// noteWait finds out what the replacement of the next lost member waits for, and keeps what the hold rests on in the entries: the
// last answer about the other members, and since when the wait is for something that ends the hold. When another member is next
// than before, a block that lasts did not start anew.
func (r *ArcadeDBClusterReconciler) noteWait(c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	others := othersOf(c, v.sts, v.pods)
	var next string
	next, v.wait = replacement.MayStart(c, others, r.now())
	if next != "" && (!v.known || v.unsure[next]) {
		v.wait = replacement.Wait{Reason: reasonNodeLossUnknown, Message: v.unknown}
	}
	blocked := v.wait.Reason != "" && !v.wait.Holds
	since, ended := r.metaNow(), false
	for _, m := range c.Status.LostMembers {
		// Only one entry has it.
		if !m.BlockedSince.IsZero() {
			since, ended = m.BlockedSince, m.HoldEnded
		}
	}
	if n := c.Status.NodeReplacement; n != nil && others.Updated != nil {
		n.OthersUpdated = others.Updated
	}
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		if others.Updated != nil {
			m.OthersUpdated = others.Updated
		}
		m.BlockedSince, m.HoldEnded = metav1.Time{}, false
		if blocked && m.Pod == next {
			m.BlockedSince, m.HoldEnded = since, ended
		}
	}
}

// judgeWait looks at the wait again once the members were observed, and ends the hold when it is one that has lasted too long. The
// next reconcile acts on that. detectLoss cannot say so: it decides on the stored conditions, which are those of before an
// operator that was down, and a template that is written cannot be taken back.
func (r *ArcadeDBClusterReconciler) judgeWait(c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	if v.sts == nil {
		return
	}
	r.noteWait(c, v)
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		m.HoldEnded = m.HoldEnded || !m.BlockedSince.IsZero() && r.now().After(m.BlockedSince.Add(stepTimeout(c)))
	}
}

// reportLoss marks the cluster Degraded for the lost members, or because it is not known whether there are any. Another reason to be
// Degraded stays, with this one in its message: it may be for somebody to act on.
func (r *ArcadeDBClusterReconciler) reportLoss(c *v1alpha1.ArcadeDBCluster, v replaceView) {
	next := replacement.Next(&c.Status)
	reason, msg := reasonNodeLossUnknown, v.unknown
	if next != nil {
		var parts []string
		for i := range c.Status.LostMembers {
			parts = append(parts, describeLoss(&c.Status.LostMembers[i]))
		}
		grace := replacement.GraceEnds(c, next)
		n := c.Status.NodeReplacement
		switch {
		case n != nil && n.Pod == next.Pod && !n.TimedOut:
			parts = append(parts, next.Pod+" is being replaced, see "+v1alpha1.ConditionProgressing)
		case v.wait.Reason == "":
			parts = append(parts, "The replacement of "+next.Pod+" is due")
		case v.wait.Reason == replacement.WaitGracePeriod:
			parts = append(parts, next.Pod+" is replaced after the grace period, at "+describeTime(grace))
		case v.wait.Reason == replacement.WaitTooFewMembers:
			parts = append(parts, next.Pod+" is not replaced: "+v.wait.Message)
		case r.now().Before(grace):
			parts = append(parts, fmt.Sprintf("%s is not replaced before %s, the end of the grace period, and not while this lasts: %s",
				next.Pod, describeTime(grace), v.wait.Message))
		default:
			parts = append(parts, next.Pod+" is not replaced yet: "+v.wait.Message)
		}
		if v.wait.Reason != reasonNodeLossUnknown {
			reason = reasonNodeLost
			if v.unknown != "" {
				parts = append(parts, v.unknown)
			}
		}
		switch {
		case next.HoldEnded:
			parts = append(parts, "Changes that wait for the replacement go on, as it could not start for longer than "+stepTimeout(c).String())
		case replacement.HoldsTemplate(&c.Status) && !next.BlockedSince.IsZero():
			parts = append(parts, "The pod template stays as it is, and changes of it wait. They go on once this has lasted for "+stepTimeout(c).String())
		case replacement.HoldsTemplate(&c.Status):
			parts = append(parts, "Until then the pod template stays as it is, and changes of it wait")
		}
		msg = strings.Join(parts, ". ")
	}
	if msg == "" {
		return
	}
	if cur := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded); cur != nil && cur.Status == metav1.ConditionTrue {
		reason, msg = cur.Reason, cur.Message+"; "+msg
	}
	setDegraded(c, reason, bounded(msg, maxConditionMessage))
}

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

// announceReplacement keeps Progressing at ReplacingMember while the replacement of a lost member is due and has not started: it
// waits for a run, and goes ahead of those that are queued behind it.
func (r *ArcadeDBClusterReconciler) announceReplacement(c *v1alpha1.ArcadeDBCluster, v replaceView) {
	next := replacement.Next(&c.Status)
	if next != nil && !r.now().Before(replacement.GraceEnds(c, next)) && (v.wait.Reason == "" || v.wait.Reason == replacement.WaitRun) {
		msg := "the replacement of " + next.Pod + " is due"
		if run := c.Status.ActiveRun; run != nil {
			msg = fmt.Sprintf("the replacement of %s waits for %s to finish", next.Pod, describeRun(run))
		}
		setProgressing(c, metav1.ConditionTrue, reasonReplacingMember, msg)
		return
	}
	if cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing); cond != nil && cond.Reason == reasonReplacingMember {
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "no member is being replaced")
	}
}

// replacementGoesFirst reports whether runs wait for the replacement of a member: one that is recorded, or due.
func replacementGoesFirst(c *v1alpha1.ArcadeDBCluster) bool {
	if n := c.Status.NodeReplacement; n != nil {
		return !n.TimedOut
	}
	cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing)
	return cond != nil && cond.Reason == reasonReplacingMember
}

func describeLoss(m *v1alpha1.LostMember) string {
	return fmt.Sprintf("%s lost its volume with node %s, which is gone", m.Pod, m.Node)
}

func describeTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// restartHeld reports whether a roll or a full restart waits for a lost member, or for one that is being replaced.
func restartHeld(c *v1alpha1.ArcadeDBCluster) bool {
	n := c.Status.NodeReplacement
	return replacement.HoldsTemplate(&c.Status) || n != nil && !n.TimedOut
}

// rollUnwritten reports whether a change of TLS is recorded that the pod template does not have yet: the operator stopped, or lost a
// conflict, between the two writes. The status names its settings as those in use.
func rollUnwritten(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.SecurityRoll != nil && c.Status.SecurityRoll.Revision == ""
}
