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
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

const (
	reasonNodeLost                  = "NodeLost"
	reasonNodeLossUnknown           = "NodeLossUnknown"
	reasonWaitingForNodeReplacement = "WaitingForNodeReplacement"
	// reasonReplacingMember on Progressing also stands for a replacement that is due and waits for a run. It only reports: what
	// holds runs back is in lostMembers, see noteDue.
	reasonReplacingMember = "ReplacingMember"
	// reasonNodeReplacementTimedOut: a replacement that is past the point of no return holds nothing back any more.
	reasonNodeReplacementTimedOut = "NodeReplacementTimedOut"

	// blockedGap is how old blockedSeen may be for a block to go on counting: it may have been over in between. Only for a process
	// whose last try did not get to a look, as many clusters can keep a running operator from looking at each of them as often. A
	// restart of the operator takes less.
	blockedGap = 2 * time.Minute
	// blockedSeenEvery is how old blockedSeen gets while the block lasts, to not write the status at every look.
	blockedSeenEvery = 30 * time.Second

	waitsForNodeReplacement = "the replacement of a member whose node is gone"
)

// replaceView is what one reconcile found out about lost members, for the steps and the conditions.
type replaceView struct {
	passed, known bool   // passed the point of no return, for certain; known is false when something could not be read
	unknown       string // for NodeLossUnknown
	waits         string // what the step of the replacement waits for
	// wait is what the replacement of the next lost member waits for, zero when it is due.
	wait replacement.Wait
	// sts, pods and unsure are what the wait was decided on: unsure are the members that could not be judged. sts is nil when
	// nothing was looked at.
	sts    *appsv1.StatefulSet
	pods   *upgradeView
	unsure map[string]bool
	// found is what was read of the members that are lost.
	found map[string]memberLoss
	// scaleTakenBack is that this reconcile took back a scale-down, which starts again after the replacement.
	scaleTakenBack bool
	// scaleKept is that a scale-down was cleared before it was over, for a replacement or an upgrade that goes first: it starts again
	// later, and the annotation that forces it stays.
	scaleKept bool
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
	before, recorded := slices.Clone(c.Status.LostMembers), c.Status.NodeReplacement.DeepCopy()
	r.forgetOldBlock(c)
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
		r.noteWait(c, &v, false)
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
		Pod: next.Pod, Node: loss.Node, Step: v1alpha1.ReplaceRemovePeer, StartedAt: r.metaNow(),
		Claims: loss.claims, OthersUpdated: next.OthersUpdated,
	}
	if p := v.pods.pods[next.Pod]; p != nil {
		n.PodUID = p.UID
	}
	c.Status.NodeReplacement = n
	next.DroppedAt, next.DroppedReason, next.DroppedMessage = metav1.Time{}, "", ""
	r.noteDue(c, v)
	return true
}

// findPassed notes whether the replacement is past the point of no return.
func (r *ArcadeDBClusterReconciler) findPassed(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	n := c.Status.NodeReplacement
	if n == nil {
		return
	}
	var err error
	if v.passed, err = r.pastDeletion(ctx, c, n); err != nil {
		v.known, v.unknown = false, fmt.Sprintf("it is not known whether the volume of %s is deleted: %v", n.Pod, err)
	}
}

// pastDeletion reports whether the replacement is past the point of no return: the claim of the data, which is deleted first, is
// gone or on its way. That it was somebody else who deleted it makes no difference. The other claim does not tell, as the
// member may still run on its data.
func (r *ArcadeDBClusterReconciler) pastDeletion(ctx context.Context, c *v1alpha1.ArcadeDBCluster, n *v1alpha1.NodeReplacementState) (bool, error) {
	switch {
	case n.Step == v1alpha1.ReplaceRemovePeer:
		return false, nil
	case n.Step != v1alpha1.ReplaceDeleteVolumes:
		return true, nil
	case len(n.Claims) == 0:
		return false, nil
	}
	claim, err := r.recordedClaim(ctx, c, n.Claims[0])
	if err != nil {
		return false, err
	}
	return claim == nil || !claim.DeletionTimestamp.IsZero(), nil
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
// revision nor settles before it is replaced, so that two lost members would wait for each other. It also names the members that a
// scale-down is about to remove.
func (r *ArcadeDBClusterReconciler) othersOf(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, pods *upgradeView) replacement.Others {
	others := replacement.Others{Leaving: leavingMembers(c, replicasOf(sts), r.unlistedIn(c))}
	if pods.target == "" || sts.Status.ObservedGeneration < sts.Generation {
		return others
	}
	for i := range pods.replicas {
		name := podName(c, i)
		if lostOrReplaced(c, name) {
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

func lostOrReplaced(c *v1alpha1.ArcadeDBCluster, pod string) bool {
	return replacedPod(c) == pod || slices.ContainsFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == pod })
}

// forgetOldBlock drops a block of a replacement that nobody has looked at for long, for example without an operator: nothing of it
// counts, and a hold that it had ended is back. Before anything can write the template, also that of a StatefulSet that is missing.
func (r *ArcadeDBClusterReconciler) forgetOldBlock(c *v1alpha1.ArcadeDBCluster) {
	if _, looked := r.looked.Load(client.ObjectKeyFromObject(c)); looked {
		return
	}
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		// Without blockedSeen it is from an operator, or in a CRD, that does not know the field.
		if !m.BlockedSeen.IsZero() && r.now().After(m.BlockedSeen.Add(blockedGap)) {
			m.BlockedSince, m.BlockedSeen, m.HoldEnded = metav1.Time{}, metav1.Time{}, false
		}
	}
}

// noteWait finds out what the replacement of the next lost member waits for, and keeps what the hold rests on in the entries: the
// last answer about the other members, and since when the wait is for something that ends the hold. When another member is next
// than before, a block that lasts did not start anew. Only a look at the members, observed, starts or refreshes the time.
func (r *ArcadeDBClusterReconciler) noteWait(c *v1alpha1.ArcadeDBCluster, v *replaceView, observed bool) {
	others := r.othersOf(c, v.sts, v.pods)
	var next string
	next, v.wait = replacement.MayStart(c, others, r.now())
	if next != "" && (!v.known || v.unsure[next]) {
		v.wait = replacement.Wait{Reason: reasonNodeLossUnknown, Message: v.unknown}
	}
	blocked := v.wait.Reason != "" && !v.wait.Holds
	var since, seen metav1.Time
	var ended bool
	for _, m := range c.Status.LostMembers {
		// Only one entry has it.
		if !m.BlockedSince.IsZero() {
			since, seen, ended = m.BlockedSince, m.BlockedSeen, m.HoldEnded
		}
	}
	if observed {
		if since.IsZero() {
			since = r.metaNow()
		}
		if !r.now().Before(seen.Add(blockedSeenEvery)) {
			seen = r.metaNow()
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
		m.BlockedSince, m.BlockedSeen, m.HoldEnded = metav1.Time{}, metav1.Time{}, false
		if blocked && m.Pod == next {
			m.BlockedSince, m.BlockedSeen, m.HoldEnded = since, seen, ended
		}
	}
	r.noteDue(c, v)
}

// noteDue records in lostMembers whether the replacement of the next one is due: it can start, or waits only for a run that is under
// way. The queued runs go by it. This is the only place that sets or clears it, for every entry, and it runs whenever the wait is
// found out, also early in the reconcile, so that no old value stays when the rest of it fails. Only while the StatefulSet is missing and
// cannot be created, an old value stays.
func (r *ArcadeDBClusterReconciler) noteDue(c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	next := replacement.Next(&c.Status)
	due := c.Status.NodeReplacement == nil && next != nil && !r.now().Before(replacement.GraceEnds(c, next)) &&
		(v.wait.Reason == "" || v.wait.Reason == replacement.WaitRun)
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		m.Due = due && m.Pod == next.Pod
	}
}

// dueMember is the lost member whose replacement is due, nil without one.
func dueMember(st *v1alpha1.ArcadeDBClusterStatus) *v1alpha1.LostMember {
	if at := slices.IndexFunc(st.LostMembers, func(m v1alpha1.LostMember) bool { return m.Due }); at >= 0 {
		return &st.LostMembers[at]
	}
	return nil
}

// judgeWait looks at the wait again once the members were observed, and ends the hold when it is one that has lasted too long. The
// next reconcile acts on that. detectLoss cannot say so: it decides on the stored conditions, which are those of before an
// operator that was down, and a template that is written cannot be taken back.
func (r *ArcadeDBClusterReconciler) judgeWait(c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	if v.sts == nil {
		return
	}
	r.noteWait(c, v, true)
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		m.HoldEnded = m.HoldEnded || !m.BlockedSince.IsZero() && r.now().After(m.BlockedSince.Add(stepTimeout(c)))
	}
}

// noteLook remembers that this reconcile observed the members and stored what it saw.
func (r *ArcadeDBClusterReconciler) noteLook(c *v1alpha1.ArcadeDBCluster, v replaceView) {
	if v.sts != nil {
		r.looked.Store(client.ObjectKeyFromObject(c), new(int))
	}
}

// reportLoss marks the cluster Degraded for a replacement that takes too long, for the lost members, or because it is not known
// whether there are any. Another reason to be Degraded stays, with this one in its message: it may be for somebody to act on.
func (r *ArcadeDBClusterReconciler) reportLoss(c *v1alpha1.ArcadeDBCluster, v replaceView) {
	var reason string
	var parts []string
	if n := c.Status.NodeReplacement; n != nil && n.TimedOut {
		reason = reasonNodeReplacementTimedOut
		parts = append(parts, fmt.Sprintf("the replacement of %s, whose node %s is gone, takes longer than %s. It goes on, no other member is replaced "+
			"before it is over, and other changes do not wait for it any more. It is at step %s", n.Pod, n.Node, stepTimeout(c), describeWait(n.Step, v.waits)))
	}
	if replacement.Next(&c.Status) != nil {
		lossReason, lossParts := r.describeLost(c, v)
		reason, parts = cmp.Or(reason, lossReason), append(parts, lossParts...)
	} else if v.unknown != "" {
		reason = cmp.Or(reason, reasonNodeLossUnknown)
		if v.unknown != v.waits || len(parts) == 0 {
			parts = append(parts, v.unknown)
		}
	}
	if len(parts) == 0 {
		return
	}
	msg := strings.Join(parts, ". ")
	if cur := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded); cur != nil && cur.Status == metav1.ConditionTrue {
		reason, msg = cur.Reason, cur.Message+"; "+msg
	}
	setDegraded(c, reason, bounded(msg, maxConditionMessage))
}

// describeLost says which members are lost, when the next one is replaced or why it is not, and what that holds back.
func (r *ArcadeDBClusterReconciler) describeLost(c *v1alpha1.ArcadeDBCluster, v replaceView) (reason string, parts []string) {
	next := replacement.Next(&c.Status)
	dropped := false
	for i := range c.Status.LostMembers {
		m := &c.Status.LostMembers[i]
		parts = append(parts, describeLoss(m))
		if !m.DroppedAt.IsZero() {
			dropped = true
			reason = cmp.Or(reason, m.DroppedReason)
			parts = append(parts, fmt.Sprintf("Its replacement was dropped at %s: %s", describeTime(m.DroppedAt.Time), m.DroppedMessage))
		}
	}
	grace := replacement.GraceEnds(c, next)
	n := c.Status.NodeReplacement
	switch {
	case n != nil && n.Pod == next.Pod && !n.TimedOut:
		// Not only on Progressing, which may be about something else.
		parts = append(parts, fmt.Sprintf("%s is being replaced, at step %s", next.Pod, describeWait(n.Step, v.waits)))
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
	if v.wait.Reason == reasonNodeLossUnknown {
		reason = reasonNodeLossUnknown
	} else {
		reason = cmp.Or(reason, reasonNodeLost)
		if v.unknown != "" {
			parts = append(parts, v.unknown)
		}
	}
	switch {
	case n == nil && dropped:
		parts = append(parts, "Changes that waited for the replacement go first")
	case next.HoldEnded:
		parts = append(parts, "Changes that wait for the replacement go on, as it could not start for longer than "+stepTimeout(c).String())
	case replacement.HoldsTemplate(&c.Status) && !next.BlockedSince.IsZero():
		parts = append(parts, "The pod template stays as it is, and changes of it wait. They go on once this has lasted for "+stepTimeout(c).String())
	case replacement.HoldsTemplate(&c.Status):
		parts = append(parts, "Until then the pod template stays as it is, and changes of it wait")
	}
	return reason, parts
}

func describeWait(step, waits string) string {
	if waits == "" {
		return step
	}
	return step + "; " + waits
}

// announceReplacement keeps Progressing at ReplacingMember while the replacement of a lost member is due and has not started: it
// waits for a run, and goes ahead of those that are queued behind it.
func (r *ArcadeDBClusterReconciler) announceReplacement(c *v1alpha1.ArcadeDBCluster, v *replaceView) {
	// Also without a StatefulSet, when nothing else has noted it.
	r.noteDue(c, v)
	if next := dueMember(&c.Status); next != nil {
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
	return dueMember(&c.Status) != nil
}

// scaleWaitsFor returns the lost member whose replacement goes ahead of a scale that has not started, "" without one: from the end
// of its grace period, until it is over or nothing holds other changes back any more. removing are the members that the scale-down
// is to remove, none for a scale-up: when the lost one is among them, the scale-down goes first. Nothing waits for a replacement
// that never comes.
func (r *ArcadeDBClusterReconciler) scaleWaitsFor(c *v1alpha1.ArcadeDBCluster, v *replaceView, removing ...string) string {
	next := replacement.Next(&c.Status)
	if next == nil || slices.Contains(removing, next.Pod) || r.now().Before(replacement.GraceEnds(c, next)) || v.wait.Reason == replacement.WaitTooFewMembers {
		return ""
	}
	if due := v.wait.Reason == "" || v.wait.Reason == replacement.WaitRun; due || replacement.Engaged(&c.Status) {
		return next.Pod
	}
	return ""
}

func describeLoss(m *v1alpha1.LostMember) string {
	return fmt.Sprintf("%s lost its volume with node %s, which is gone", m.Pod, m.Node)
}

func describeTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// restartHeld reports whether a roll or a full restart waits for a lost member, or for one that is being replaced. After a failed
// full restart that the other members do not run, the new member cannot join them, and only another restart gets on.
func restartHeld(c *v1alpha1.ArcadeDBCluster) bool {
	if replacement.HoldsTemplate(&c.Status) {
		return true
	}
	n, f := c.Status.NodeReplacement, c.Status.FullRestart
	if n == nil || n.TimedOut {
		return false
	}
	return f == nil || !f.Failed || n.OthersUpdated == nil || *n.OthersUpdated
}

// rollUnwritten reports whether a change of TLS is recorded that the pod template does not have yet: the operator stopped, or lost a
// conflict, between the two writes. The status names its settings as those in use.
func rollUnwritten(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.SecurityRoll != nil && c.Status.SecurityRoll.Revision == ""
}
