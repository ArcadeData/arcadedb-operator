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
	"testing"
	"time"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	limit = 10 * time.Minute

	db0 = "db-0"
	db1 = "db-1"
	db2 = "db-2"
)

var now = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func ago(d time.Duration) metav1.Time { return metav1.NewTime(now.Add(-d)) }

func lost(pod string, change ...func(*v1alpha1.LostMember)) v1alpha1.LostMember {
	m := v1alpha1.LostMember{Pod: pod, Node: goneNode, Since: ago(time.Hour)}
	for _, f := range change {
		f(&m)
	}
	return m
}

func blocked(m *v1alpha1.LostMember) { m.BlockedSince = ago(24 * time.Hour) }

// ended has been blocked for too long, as somebody has recorded.
func ended(m *v1alpha1.LostMember) {
	blocked(m)
	m.HoldEnded = true
}

func dropped(m *v1alpha1.LostMember) { m.DroppedAt = ago(time.Minute) }

func TestEngaged(t *testing.T) {
	running, late := &v1alpha1.NodeReplacementState{Pod: db1}, &v1alpha1.NodeReplacementState{Pod: db1, TimedOut: true}
	for _, tc := range []struct {
		name   string
		record *v1alpha1.NodeReplacementState
		lost   []v1alpha1.LostMember
		want   bool
	}{
		{name: "nothing lost"},
		{name: "lost", lost: []v1alpha1.LostMember{lost(db1)}, want: true},
		{name: "being replaced", record: running, want: true},
		{name: "being replaced, with everything else against it", record: running,
			lost: []v1alpha1.LostMember{lost(db1, ended), lost(db2, dropped)}, want: true},
		{name: "timed out", record: late},
		{name: "timed out, and another one lost", record: late, lost: []v1alpha1.LostMember{lost(db2)}},
		{name: "dropped", lost: []v1alpha1.LostMember{lost(db1, dropped)}},
		{name: "another one dropped", lost: []v1alpha1.LostMember{lost(db1), lost(db2, dropped)}},
		{name: "blocked, for however long", lost: []v1alpha1.LostMember{lost(db1, blocked)}, want: true},
		{name: "ended", lost: []v1alpha1.LostMember{lost(db1, ended)}},
		{name: "ended for one that is not the next",
			lost: []v1alpha1.LostMember{lost("db-10", ended), lost("db-9")}, want: true},
		{name: "ended for the lowest ordinal",
			lost: []v1alpha1.LostMember{lost("db-10"), lost("db-9", ended)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &v1alpha1.ArcadeDBClusterStatus{NodeReplacement: tc.record, LostMembers: tc.lost}
			NewWithT(t).Expect(Engaged(st)).To(Equal(tc.want))
		})
	}
}

func TestHoldsTemplate(t *testing.T) {
	updated := func(answer *bool) func(*v1alpha1.LostMember) {
		return func(m *v1alpha1.LostMember) { m.OthersUpdated = answer }
	}
	upgrade := &v1alpha1.UpgradeState{Step: "SelectPod"}
	for _, tc := range []struct {
		name string
		st   v1alpha1.ArcadeDBClusterStatus
		want bool
	}{
		{name: "nothing lost"},
		{name: "others updated", st: v1alpha1.ArcadeDBClusterStatus{LostMembers: []v1alpha1.LostMember{lost(db1, updated(new(true)))}}, want: true},
		{name: "not known", st: v1alpha1.ArcadeDBClusterStatus{LostMembers: []v1alpha1.LostMember{lost(db1)}}, want: true},
		{name: "others not updated", st: v1alpha1.ArcadeDBClusterStatus{LostMembers: []v1alpha1.LostMember{lost(db1, updated(new(false)))}}},
		{name: "not engaged", st: v1alpha1.ArcadeDBClusterStatus{LostMembers: []v1alpha1.LostMember{lost(db1, updated(new(true)), dropped)}}},
		{name: "upgrade", st: v1alpha1.ArcadeDBClusterStatus{Upgrade: upgrade, LostMembers: []v1alpha1.LostMember{lost(db1, updated(new(true)))}}},
		{name: "being replaced", st: v1alpha1.ArcadeDBClusterStatus{
			NodeReplacement: &v1alpha1.NodeReplacementState{Pod: db1, OthersUpdated: new(true)}}, want: true},
		{name: "being replaced, not known", st: v1alpha1.ArcadeDBClusterStatus{NodeReplacement: &v1alpha1.NodeReplacementState{Pod: db1}}, want: true},
		{name: "being replaced, others not updated", st: v1alpha1.ArcadeDBClusterStatus{
			NodeReplacement: &v1alpha1.NodeReplacementState{Pod: db1, OthersUpdated: new(false)}}},
		{name: "being replaced during an upgrade", st: v1alpha1.ArcadeDBClusterStatus{
			Upgrade: upgrade, NodeReplacement: &v1alpha1.NodeReplacementState{Pod: db1, OthersUpdated: new(true)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			NewWithT(t).Expect(HoldsTemplate(&tc.st)).To(Equal(tc.want))
		})
	}
}

func TestMayStart(t *testing.T) {
	names := []string{db0, db1, db2, "db-3", "db-4"}
	// cluster has the given members, those that are named not Ready and lost.
	cluster := func(members int, gone ...string) *v1alpha1.ArcadeDBCluster {
		c := &v1alpha1.ArcadeDBCluster{}
		c.Spec.NodeReplacement = &v1alpha1.NodeReplacementSpec{Enabled: true, GracePeriod: metav1.Duration{Duration: limit}}
		c.Status.Conditions = []metav1.Condition{{Type: "Available", Status: metav1.ConditionTrue}}
		for _, name := range names[:members] {
			c.Status.Members = append(c.Status.Members, v1alpha1.MemberStatus{Pod: name, Ready: true})
		}
		for _, name := range gone {
			for i := range c.Status.Members {
				c.Status.Members[i].Ready = c.Status.Members[i].Ready && c.Status.Members[i].Pod != name
			}
			c.Status.LostMembers = append(c.Status.LostMembers, lost(name))
		}
		return c
	}
	yes, no := Others{Updated: new(true)}, Others{Updated: new(false)}
	scaleDown := func(removing, step string) func(*v1alpha1.ArcadeDBCluster) {
		return func(c *v1alpha1.ArcadeDBCluster) {
			c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 2, Removing: removing, Step: step}
		}
	}
	upgrade := func(c *v1alpha1.ArcadeDBCluster) { c.Status.Upgrade = &v1alpha1.UpgradeState{Step: "TransferLeader"} }
	restart := func(failed bool) func(*v1alpha1.ArcadeDBCluster) {
		return func(c *v1alpha1.ArcadeDBCluster) { c.Status.FullRestart = &v1alpha1.FullRestartState{Failed: failed} }
	}
	run := func(c *v1alpha1.ArcadeDBCluster) {
		c.Status.ActiveRun = &v1alpha1.RunRef{Kind: "ArcadeDBBackup", Name: "nightly"}
	}
	fresh := func(c *v1alpha1.ArcadeDBCluster) { c.Status.LostMembers[0].Since = ago(limit - time.Second) }
	record := func(pod string, late bool) func(*v1alpha1.ArcadeDBCluster) {
		return func(c *v1alpha1.ArcadeDBCluster) {
			c.Status.NodeReplacement = &v1alpha1.NodeReplacementState{Pod: pod, TimedOut: late}
		}
	}
	for _, tc := range []struct {
		name   string
		c      *v1alpha1.ArcadeDBCluster
		change []func(*v1alpha1.ArcadeDBCluster)
		others Others
		pod    string
		reason string
		holds  bool
		msg    string
	}{
		{name: "none lost", c: cluster(3)},
		{name: "three members, two Ready", c: cluster(3, db0), others: yes, pod: db0},
		{name: "five members, two lost, in any order", c: cluster(5, "db-3", db1), others: yes, pod: db1},
		{name: "one member", c: cluster(1, db0), pod: db0, reason: WaitTooFewMembers, msg: "never"},
		{name: "two members", c: cluster(2, db0), others: yes, pod: db0, reason: WaitTooFewMembers, msg: "never"},
		{name: "five members, three lost", c: cluster(5, db1, db2, "db-3"), others: yes, pod: db1, reason: WaitMajority, msg: "2 of 5"},
		{name: "not Available", c: cluster(3, db0), others: yes, pod: db0, reason: WaitMajority, msg: "not Available",
			change: []func(*v1alpha1.ArcadeDBCluster){func(c *v1alpha1.ArcadeDBCluster) { c.Status.Conditions = nil }}},

		{name: "grace period", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){fresh}, others: yes,
			pod: db0, reason: WaitGracePeriod, holds: true, msg: "2026-12-24T10:00:01Z"},
		{name: "a shorter grace period counts from the same time", c: cluster(3, db0), others: yes, pod: db0,
			change: []func(*v1alpha1.ArcadeDBCluster){fresh, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = time.Minute }}},
		{name: "no grace period stored", c: cluster(3, db0), others: yes, pod: db0, reason: WaitGracePeriod, holds: true,
			change: []func(*v1alpha1.ArcadeDBCluster){fresh, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = 0 }}},
		{name: "what ends the hold is not hidden by the grace period and a run", c: cluster(3, db0, db1),
			change: []func(*v1alpha1.ArcadeDBCluster){fresh, run}, others: yes, pod: db0, reason: WaitMajority},

		{name: "run", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){run}, others: yes, pod: db0, reason: WaitRun, holds: true, msg: "nightly"},

		{name: "upgrade between two members", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){upgrade}, others: no, pod: db0},
		{name: "upgrade that restarts another one", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){upgrade},
			others: Others{Updated: new(false), Busy: db2}, pod: db0, reason: WaitUpgrade, msg: db2},
		{name: "upgrade of a template that was not observed", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){upgrade}, pod: db0, reason: WaitUpgrade},
		{name: "upgrade that waits for its backup", c: cluster(3, db0), others: yes, pod: db0,
			change: []func(*v1alpha1.ArcadeDBCluster){func(c *v1alpha1.ArcadeDBCluster) {
				c.Status.PreUpgrade = &v1alpha1.PreUpgradeState{Phase: v1alpha1.PreUpgradeBackup}
			}}},

		{name: "scale that has not started", c: cluster(3, db0), others: yes, pod: db0,
			change: []func(*v1alpha1.ArcadeDBCluster){func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 }, scaleDown("", "")}},
		{name: "scale-down before the removal", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){scaleDown(db2, "TransferLeader")},
			others: yes, pod: db0, reason: WaitScaleDown, msg: "is removing db-2"},
		{name: "scale-down past the removal", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){scaleDown(db2, "ShrinkStatefulSet")},
			others: yes, pod: db0, reason: WaitScaleDown, msg: "has removed db-2"},
		{name: "scale-down of the lost member", c: cluster(3, db2), change: []func(*v1alpha1.ArcadeDBCluster){scaleDown(db2, "")},
			others: yes, pod: db2, reason: WaitScaleDown, msg: "same member"},
		{name: "scale-down of the lost member that has not started", c: cluster(3, db2), others: Others{Updated: new(true), Leaving: []string{db2}},
			pod: db2, reason: WaitScaleDown, msg: "same member"},
		{name: "scale-down of the lost member that has not started, during the grace period", c: cluster(3, db2),
			change: []func(*v1alpha1.ArcadeDBCluster){fresh}, others: Others{Updated: new(true), Leaving: []string{db2}}, pod: db2, reason: WaitScaleDown},
		{name: "scale-down of the lost member that waits for a run", c: cluster(3, db2), change: []func(*v1alpha1.ArcadeDBCluster){run},
			others: Others{Updated: new(true), Leaving: []string{db2}}, pod: db2, reason: WaitScaleDown, holds: true},
		{name: "scale-down of the lost member, after that of another one", c: cluster(3, db2), change: []func(*v1alpha1.ArcadeDBCluster){scaleDown("", "")},
			others: Others{Updated: new(true), Leaving: []string{db2}}, pod: db2, reason: WaitScaleDown},
		{name: "scale-down of another member that has not started, and of the lost one after it", c: cluster(5, db2),
			others: Others{Updated: new(true), Leaving: []string{"db-4", "db-3", db2}}, pod: db2, reason: WaitScaleDown},
		{name: "scale-down of another member that has not started", c: cluster(3, db0), others: Others{Updated: new(true), Leaving: []string{db2}}, pod: db0},

		{name: "full restart", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){restart(false)}, others: yes, pod: db0, reason: WaitFullRestart},
		{name: "failed full restart, others updated", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){restart(true)}, others: yes, pod: db0},
		{name: "failed full restart, others not updated", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){restart(true)}, others: no,
			pod: db0, reason: WaitFullRestart},
		{name: "failed full restart, not known", c: cluster(3, db0), change: []func(*v1alpha1.ArcadeDBCluster){restart(true)}, pod: db0, reason: WaitFullRestart},

		{name: "replacement of another member", c: cluster(5, db1), change: []func(*v1alpha1.ArcadeDBCluster){record(db0, false)}, others: yes,
			pod: db1, reason: WaitReplacement, holds: true, msg: db0},
		{name: "timed-out replacement of another member", c: cluster(5, db1), change: []func(*v1alpha1.ArcadeDBCluster){record(db0, true)}, others: yes,
			pod: db1, reason: WaitReplacement, holds: true},
		{name: "replacement of the same member", c: cluster(3, db1), change: []func(*v1alpha1.ArcadeDBCluster){record(db1, false)}, others: yes,
			pod: db1, reason: WaitReplacement, holds: true},
		{name: "timed-out replacement of the same member", c: cluster(3, db1), change: []func(*v1alpha1.ArcadeDBCluster){record(db1, true)}, others: yes, pod: db1},
		{name: "timed-out replacement of the same member, which is scaled away", c: cluster(3, db2), change: []func(*v1alpha1.ArcadeDBCluster){record(db2, true)},
			others: Others{Updated: new(true), Leaving: []string{db2}}, pod: db2, reason: WaitScaleDown},
		{name: "timed-out replacement of the same member, and a lower one lost", c: cluster(5, db0, db1),
			change: []func(*v1alpha1.ArcadeDBCluster){record(db1, true)}, others: yes, pod: db1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			for _, f := range tc.change {
				f(tc.c)
			}
			pod, wait := MayStart(tc.c, tc.others, now)
			g.Expect(pod).To(Equal(tc.pod))
			g.Expect(wait.Reason).To(Equal(tc.reason), wait.Message)
			g.Expect(wait.Holds).To(Equal(tc.holds))
			if tc.reason == "" {
				g.Expect(wait).To(Equal(Wait{}))
			} else {
				g.Expect(wait.Message).NotTo(BeEmpty())
			}
			g.Expect(wait.Message).To(ContainSubstring(tc.msg))
		})
	}
}
