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

package replacement

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

// The reasons of a Wait.
const (
	WaitGracePeriod = "GracePeriod"
	WaitRun         = "Run"
	WaitReplacement = "Replacement"
	WaitMajority    = "Majority"
	WaitScaleDown   = "ScaleDown"
	WaitUpgrade     = "Upgrade"
	WaitFullRestart = "FullRestart"
	// WaitTooFewMembers never ends by itself: one or two members have no majority without the lost one.
	WaitTooFewMembers = "TooFewMembers"
	// WaitStatefulSet is for the caller: nothing goes on while the StatefulSet is missing.
	WaitStatefulSet = "StatefulSet"
)

// Steps of status.scaleDown after which the peer is out of the Raft group. The scale-down of the controller has them too.
const (
	scaleDownShrinks = "ShrinkStatefulSet"
	scaleDownVolumes = "HandlePVC"
)

// defaultGracePeriod is that of the CRD, for a cluster that was stored without it.
const defaultGracePeriod = 10 * time.Minute

// Engaged reports whether a member is lost or being replaced and nothing ends the hold: other changes stand still. That a
// replacement could not start for too long is recorded in holdEnded and not computed here: after a time in which no operator ran, a
// blockedSince may be about something that is over, and then it counts anew.
func Engaged(st *v1alpha1.ArcadeDBClusterStatus) bool {
	if st.NodeReplacement != nil {
		return !st.NodeReplacement.TimedOut
	}
	next := Next(st)
	if next == nil || slices.ContainsFunc(st.LostMembers, func(m v1alpha1.LostMember) bool { return !m.DroppedAt.IsZero() }) {
		return false
	}
	return !next.HoldEnded
}

// HoldsTemplate reports whether the pod template stays as it is, so that the new member is not the first one on another. During
// an upgrade, or while another member does not run the update revision, the template is new already.
func HoldsTemplate(st *v1alpha1.ArcadeDBClusterStatus) bool {
	if st.Upgrade != nil || !Engaged(st) {
		return false
	}
	var updated *bool
	if st.NodeReplacement != nil {
		updated = st.NodeReplacement.OthersUpdated
	} else {
		updated = Next(st).OthersUpdated
	}
	return updated == nil || *updated
}

// Next returns the lost member that is replaced next, nil when none is lost: the one whose replacement is recorded, as no
// other one starts before that is over, or else the one with the lowest ordinal.
func Next(st *v1alpha1.ArcadeDBClusterStatus) *v1alpha1.LostMember {
	var next *v1alpha1.LostMember
	for i := range st.LostMembers {
		m := &st.LostMembers[i]
		if st.NodeReplacement != nil && st.NodeReplacement.Pod == m.Pod {
			return m
		}
		if next == nil || cmp.Or(cmp.Compare(ordinal(m.Pod), ordinal(next.Pod)), cmp.Compare(m.Pod, next.Pod)) < 0 {
			next = m
		}
	}
	return next
}

// GraceEnds is when the grace period of a lost member is over.
func GraceEnds(c *v1alpha1.ArcadeDBCluster, m *v1alpha1.LostMember) time.Time {
	grace := defaultGracePeriod
	if s := c.Spec.NodeReplacement; s != nil && s.GracePeriod.Duration > 0 {
		grace = s.GracePeriod.Duration
	}
	return m.Since.Add(grace)
}

// Wait is what the start of a replacement waits for, zero when it may start.
type Wait struct {
	Reason, Message string
	Holds           bool // the hold does not end by it: the grace period, a run, another replacement
}

// Others is what the StatefulSet and the pods other than the lost ones say.
type Others struct {
	Updated *bool    // all run the update revision; nil: not known
	Busy    string   // during an upgrade: the pod that is gone, terminating, or updated and not settled
	Leaving []string // the members that a scale-down is to remove, which may go on and has not recorded the next one yet
}

// MayStart returns the member to replace next, "" when none is lost, and what it waits for, zero when it may start. It decides
// on the stored conditions and members. What ends the hold is looked at before the grace period and a run, so that neither hides
// it: a cluster without a majority may need the change that is held back.
func MayStart(c *v1alpha1.ArcadeDBCluster, others Others, now time.Time) (pod string, wait Wait) {
	next := Next(&c.Status)
	if next == nil {
		return "", Wait{}
	}
	pod = next.Pod
	if r := c.Status.NodeReplacement; r != nil && (r.Pod != pod || !r.TimedOut) {
		return pod, Wait{Reason: WaitReplacement, Message: "the replacement of " + r.Pod + " is not over", Holds: true}
	}
	for _, w := range []Wait{majorityWait(c, pod), scaleDownWait(c, others, pod), fullRestartWait(c, others), upgradeWait(c, others)} {
		if w.Reason != "" {
			return pod, w
		}
	}
	if run := c.Status.ActiveRun; run != nil {
		return pod, Wait{Reason: WaitRun, Message: run.Kind + " " + run.Name + " runs", Holds: true}
	}
	if ends := GraceEnds(c, next); now.Before(ends) {
		return pod, Wait{Reason: WaitGracePeriod, Message: "the grace period ends at " + ends.UTC().Format(time.RFC3339), Holds: true}
	}
	return pod, Wait{}
}

// majorityWait: the Ready members besides pod have to be a majority of all members. One or two members never have it.
func majorityWait(c *v1alpha1.ArcadeDBCluster, pod string) Wait {
	ready, all := 0, 1
	for _, m := range c.Status.Members {
		if m.Pod == pod {
			continue
		}
		all++
		if m.Ready {
			ready++
		}
	}
	need := all/2 + 1
	switch {
	case all-1 < need:
		return Wait{Reason: WaitTooFewMembers, Message: fmt.Sprintf("the operator never replaces a member of a cluster of %d: the others are no majority", all)}
	case ready < need:
		return Wait{Reason: WaitMajority, Message: fmt.Sprintf("%d of %d members are Ready besides %s, and a majority of %d is needed", ready, all, pod, need)}
	case !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable):
		return Wait{Reason: WaitMajority, Message: "the cluster is not Available"}
	}
	return Wait{}
}

// scaleDownWait: a scale-down that has chosen its member goes on or is taken back first. That is up to the scale-down, as it
// knows whether the removal of the peer was asked for. One that has not started goes first only when it removes pod too.
func scaleDownWait(c *v1alpha1.ArcadeDBCluster, others Others, pod string) Wait {
	sd := c.Status.ScaleDown
	switch {
	case slices.Contains(others.Leaving, pod):
		// While it waits for a run, that is what the replacement would wait for too.
		return Wait{Reason: WaitScaleDown, Message: "a scale-down is to remove the same member", Holds: c.Status.ActiveRun != nil}
	case sd == nil || sd.Removing == "":
		return Wait{}
	case sd.Removing == pod:
		return Wait{Reason: WaitScaleDown, Message: "the scale-down removes the same member"}
	case sd.Step == scaleDownShrinks || sd.Step == scaleDownVolumes:
		return Wait{Reason: WaitScaleDown, Message: "the scale-down has removed " + sd.Removing + " from the Raft group and is not over"}
	}
	return Wait{Reason: WaitScaleDown, Message: "the scale-down is removing " + sd.Removing}
}

// fullRestartWait: after a failed one, a new member can join only members that run the same settings.
func fullRestartWait(c *v1alpha1.ArcadeDBCluster, others Others) Wait {
	f := c.Status.FullRestart
	switch {
	case f == nil:
		return Wait{}
	case !f.Failed:
		return Wait{Reason: WaitFullRestart, Message: "a full restart is under way"}
	case others.Updated == nil:
		return Wait{Reason: WaitFullRestart, Message: "a full restart has failed, and it is not known whether the other members run its pod template"}
	case !*others.Updated:
		return Wait{Reason: WaitFullRestart, Message: "a full restart has failed, and not every other member runs its pod template"}
	}
	return Wait{}
}

// upgradeWait: during an upgrade, paused or not, a replacement starts only between two members, at any step.
func upgradeWait(c *v1alpha1.ArcadeDBCluster, others Others) Wait {
	switch {
	case c.Status.Upgrade == nil:
		return Wait{}
	case others.Busy != "":
		return Wait{Reason: WaitUpgrade, Message: "the upgrade is restarting " + others.Busy}
	case others.Updated == nil:
		return Wait{Reason: WaitUpgrade, Message: "it is not known which members the upgrade has restarted"}
	}
	return Wait{}
}

// ordinal is that of the pod name. A name without one comes last.
func ordinal(pod string) int {
	n, err := strconv.Atoi(pod[strings.LastIndexByte(pod, '-')+1:])
	if err != nil {
		return int(^uint(0) >> 1)
	}
	return n
}
