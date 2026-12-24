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

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

const (
	reasonNodeLost                  = "NodeLost"
	reasonNodeLossUnknown           = "NodeLossUnknown"
	reasonWaitingForNodeReplacement = "WaitingForNodeReplacement"

	waitsForNodeReplacement = "the replacement of a member whose node is gone"
)

// replaceView is what one reconcile found out about lost members, for the steps and the conditions.
type replaceView struct {
	passed, known bool   // the point of no return; known is false when the claims could not be read
	unknown       string // for NodeLossUnknown
	// wait is what the replacement of the next lost member waits for, zero when it is due.
	wait replacement.Wait
	// sts, pods and unsure are what the wait was decided on: unsure are the members that could not be judged. sts is nil when
	// nothing was looked at.
	sts    *appsv1.StatefulSet
	pods   *upgradeView
	unsure map[string]bool
}

// detectLoss brings lostMembers up to date and records a start, in one write of the status before anything else.
// wrote ends the reconcile when a replacement was started or dropped. While the StatefulSet is missing nothing changes.
//
//nolint:unparam // wrote is always false until a start is recorded here
func (r *ArcadeDBClusterReconciler) detectLoss(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (v replaceView, wrote bool, err error) {
	v = replaceView{passed: false, known: true}
	before := c.Status.LostMembers
	if s := c.Spec.NodeReplacement; s == nil || !s.Enabled {
		c.Status.LostMembers = nil
	} else {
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
		v.unsure = r.findLost(ctx, c, v.pods, &v)
		r.noteWait(c, &v)
		// A start belongs here: next with a zero v.wait is due.
	}
	if apiequality.Semantic.DeepEqual(before, c.Status.LostMembers) {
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
	return v, false, nil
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
		var loss replacement.Loss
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
		if entry != nil {
			lost = append(lost, *entry)
		}
	}
	c.Status.LostMembers = lost
	return unsure
}

// judgeMember reads the claim and the volume of the member, and the nodes unless an earlier member needed them already. The error
// of a read means that nothing is known.
func (r *ArcadeDBClusterReconciler) judgeMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, pod string, nodes *[]metav1.PartialObjectMetadata) (
	replacement.Loss, error,
) {
	claim := &corev1.PersistentVolumeClaim{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: "data-" + pod}, claim)
	switch {
	case apierrors.IsNotFound(err):
		return replacement.Loss{}, nil
	case err != nil:
		return replacement.Loss{}, fmt.Errorf("read its claim: %w", err)
	case claim.Spec.VolumeName == "":
		return replacement.Loss{}, nil
	}
	volume := &corev1.PersistentVolume{}
	err = r.reader().Get(ctx, types.NamespacedName{Name: claim.Spec.VolumeName}, volume)
	switch {
	case apierrors.IsNotFound(err):
		return replacement.Loss{}, nil
	case err != nil:
		return replacement.Loss{}, fmt.Errorf("read its volume: %w", err)
	}
	if *nodes == nil {
		list := &metav1.PartialObjectMetadataList{}
		list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("NodeList"))
		if err := r.reader().List(ctx, list); err != nil {
			return replacement.Loss{}, fmt.Errorf("list the nodes: %w", err)
		}
		if len(list.Items) == 0 {
			// The operator runs on one.
			return replacement.Loss{}, errors.New("the list of nodes is empty")
		}
		*nodes = list.Items
	}
	return replacement.Judge(claim, volume, *nodes, r.NodeKeys), nil
}

// othersOf says what the pods of the members that are not lost tell. A lost one tells nothing: it neither runs a revision nor
// settles before it is replaced, so that two lost members would wait for each other.
func othersOf(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, pods *upgradeView) replacement.Others {
	var others replacement.Others
	if pods.target == "" || sts.Status.ObservedGeneration < sts.Generation {
		return others
	}
	for i := range pods.replicas {
		name := podName(c, i)
		if slices.ContainsFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == name }) {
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
		switch {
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
