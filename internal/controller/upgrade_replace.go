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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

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
