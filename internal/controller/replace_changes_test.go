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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

var _ = Describe("Node replacement and scaling", func() {
	const (
		transfers = "TransferLeader"
		removes   = "RemovePeer"
		shrinks   = "ShrinkStatefulSet"
		pvcs      = "HandlePVC"
		// force spells the annotation out, so a renamed constant fails here.
		force = "arcadedb.com/force-scale-down"
	)
	var e *replaceEnv
	BeforeEach(func() { e = newReplaceEnv() })

	scaleTo := func(n int32) {
		GinkgoHelper()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = n })
	}
	replicas := func() int { return int(*e.sts().Spec.Replicas) }
	// setStatus changes the stored status, like an operator that stopped there.
	setStatus := func(change func(st *v1alpha1.ArcadeDBClusterStatus)) {
		GinkgoHelper()
		c := e.get()
		change(&c.Status)
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
	}
	// scaleDownAt records the removal of a member at the step, asked for that long ago, or not when it is 0.
	scaleDownAt := func(member int, step string, asked time.Duration) {
		GinkgoHelper()
		setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
			st.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: e.get().Spec.Replicas, Removing: e.pod(member), Step: step}
			if asked > 0 {
				st.ScaleDown.StartedAt = metav1.NewTime(e.now.Add(-asked))
			}
		})
	}
	// graceOver lets the grace period pass, without a look of the operator.
	graceOver := func() { e.now = e.now.Add(10 * time.Minute) }
	// blockedAfterGrace takes the majority away before the end of the grace period, and stops after that.
	blockedAfterGrace := func() {
		GinkgoHelper()
		e.pass(8)
		e.silent[2] = true
		e.kube()
		e.pass(3)
	}
	run := func() func() {
		GinkgoHelper()
		b := e.backup("run", v1alpha1.PhaseRunning)
		setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
			st.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
		})
		return func() { setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) { st.ActiveRun = nil }) }
	}
	// removedPeers are the ordinals of the members that the leader was asked to remove, in order.
	removedPeers := func() (members []int32) {
		for _, d := range e.done {
			if strings.HasPrefix(d, "remove:") {
				members = append(members, ordinalOf(d))
			}
		}
		return members
	}
	mayRun := func() string {
		GinkgoHelper()
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: "unknown-run", UID: "1"})
		return reason
	}
	// unlist takes a member out of the list of the leader, which is member 1 once member 0 is lost.
	unlist := func(member int) {
		e.fake.Lock()
		defer e.fake.Unlock()
		for _, m := range e.fake.Members {
			m.Peers = slices.DeleteFunc(m.Peers, func(p arcade.Peer) bool { return p.ID == e.pod(member) })
		}
	}

	DescribeTable("goes ahead of a scale that has not started", func(from, to int32) {
		e.running(from, replacing)
		e.lose(0)
		end := run()
		graceOver()
		e.reconcile()

		By("due, and waiting for a run")
		scaleTo(to)
		e.pass(3)
		Expect(replicas()).To(Equal(int(from)))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
		Expect(e.done).To(BeEmpty())

		By("recorded")
		end()
		for e.reconcile(); e.step() != ""; e.tick() {
			Expect(replicas()).To(Equal(int(from)))
			Expect(e.get().Status.ScaleDown).To(BeNil())
		}
		Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		if to > from {
			for i := from; i < to; i++ {
				e.returnNode(int(i))
			}
		}
		e.settle()
		Expect(replicas()).To(Equal(int(to)))
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	},
		Entry("up", int32(3), int32(5)),
		Entry("down", int32(3), int32(2)),
	)

	DescribeTable("lets a scale start during the grace period", func(to int32) {
		e.running(5, replacing)
		e.lose(0)
		scaleTo(to)
		if to > 5 {
			e.returnNode(5)
		}
		e.settle()
		Expect(replicas()).To(Equal(int(to)))
		Expect(e.lost()).To(HaveLen(1))
	},
		Entry("up", int32(6)),
		Entry("down", int32(4)),
	)

	It("lets a scale wait for a replacement that is blocked for a while, but not for ever", func() {
		e.running(3, replacing)
		e.lose(0)
		blockedAfterGrace()
		scaleTo(4)
		e.pass(6)
		Expect(replicas()).To(Equal(3))
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForNodeReplacement"))
		Expect(e.condition("Progressing").Message).To(And(ContainSubstring("the scale to 4 members"), ContainSubstring(e.pod(0))))
		e.pass(5)
		Expect(replicas()).To(Equal(4))
	})

	It("forgets that a scale waited when it is not asked for any more", func() {
		e.running(3, replacing)
		e.lose(0)
		blockedAfterGrace()
		scaleTo(4)
		e.pass(2)
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForNodeReplacement"))
		scaleTo(3)
		e.pass(1)
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	})

	It("does not let a scale wait for a replacement that never comes", func() {
		e.running(2, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = time.Minute })
		e.lose(0)
		e.pass(2)
		scaleTo(3)
		e.pass(1)
		Expect(replicas()).To(Equal(3))
	})

	It("still refuses a scale-down below the majority, and stays ahead of the runs that are queued", func() {
		e.running(5, replacing)
		e.lose(0)
		run()
		graceOver()
		scaleTo(2)
		e.pass(1)
		Expect(e.condition("Degraded").Reason).To(Equal("BelowMajority"))
		Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
	})

	DescribeTable("takes back a scale-down that did not remove its member yet", func(step string, asked time.Duration, prepare func()) {
		e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) {
			c.Annotations = map[string]string{force: "true"}
		})
		e.lose(0)
		scaleTo(1)
		graceOver()
		scaleDownAt(2, step, asked)
		if prepare != nil {
			prepare()
		}
		e.done = nil
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.get().Status.Upgrade).To(BeNil())
		Expect(e.get().Annotations).To(HaveKeyWithValue(force, "true"))
		Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
		Expect(e.condition("Progressing").Message).To(And(ContainSubstring(e.pod(0)), ContainSubstring(e.pod(2))))
		e.expectDegraded("NodeLost", "The replacement of "+e.pod(0)+" is due")
		Expect(mayRun()).To(Equal("WaitingForNodeReplacement"))
		Expect(e.done).To(BeEmpty())

		By("the replacement")
		e.reconcile()
		Expect(e.step()).To(Equal(removes))
		e.until("", func() {
			e.tick()
			Expect(e.get().Status.ScaleDown).To(BeNil())
			Expect(replicas()).To(Equal(3))
		})
		Expect(removedPeers()).To(Equal([]int32{0}))
		Expect(e.get().Annotations).To(HaveKeyWithValue(force, "true"))

		By("the scale-down again, below the majority of three")
		e.settle()
		Expect(replicas()).To(Equal(1))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(removedPeers()).To(Equal([]int32{0, 2, 1}))
		Expect(e.get().Annotations).NotTo(HaveKey(force))
	},
		Entry("only chosen", "", time.Duration(0), nil),
		Entry("TransferLeader", transfers, time.Duration(0), nil),
		Entry("TransferLeader, while its member leads", transfers, time.Duration(0), func() { e.lead(e.pod(2)) }),
		Entry("RemovePeer, not asked for", removes, time.Duration(0), nil),
		Entry("RemovePeer, asked for too long ago, and too few to ask again", removes, 11*time.Minute, nil),
	)

	It("starts no upgrade in the reconcile that takes a scale-down back", func() {
		e.running(3, replacing)
		e.lose(0)
		scaleTo(2)
		graceOver()
		scaleDownAt(2, removes, 0)
		p := e.pods()[e.pod(1)]
		p.Labels["controller-revision-hash"] = "rev-old"
		Expect(k8sClient.Update(ctx, p)).To(Succeed())
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.get().Status.Upgrade).To(BeNil())
	})

	It("takes back a scale-down that started during the grace period, once that is over", func() {
		e.running(3, replacing)
		e.lose(0)
		scaleTo(2)
		e.pass(8)
		Expect(e.get().Status.ScaleDown).To(HaveValue(And(HaveField("Removing", e.pod(2)), HaveField("Step", removes))))
		Expect(removedPeers()).To(BeEmpty())
		e.until(removes, func() { e.pass(1) })
		Expect(e.get().Status.ScaleDown).To(BeNil())
		e.settle()
		Expect(replicas()).To(Equal(2))
		Expect(removedPeers()).To(Equal([]int32{0, 2}))
	})

	DescribeTable("does not take back a scale-down", func(members int32, step string, asked time.Duration, prepare func()) {
		e.running(members, replacing)
		e.lose(0)
		last := int(members) - 1
		scaleTo(members - 1)
		graceOver()
		scaleDownAt(last, step, asked)
		if prepare != nil {
			prepare()
		}
		e.reconcile()
		sd := e.get().Status.ScaleDown
		Expect(sd == nil && replicas() == last || sd != nil && sd.Removing == e.pod(last)).To(BeTrue(), "%+v", sd)
		Expect(e.step()).To(BeEmpty())
	},
		Entry("whose removal was asked for a while ago", int32(3), removes, 9*time.Minute, nil),
		Entry("whose removal can be asked for again", int32(5), removes, 11*time.Minute, func() { e.keepsPeers = true }),
		Entry("whose member the leader does not list any more", int32(3), removes, time.Duration(0), func() { unlist(2) }),
		Entry("whose member the leader does not list any more, long after it was asked", int32(3), removes, 11*time.Minute, func() { unlist(2) }),
		Entry("while the leader does not list itself", int32(3), removes, time.Duration(0), func() { unlist(1) }),
		Entry("while the nodes cannot be read", int32(3), removes, time.Duration(0), func() { e.unreadable = nodeKind }),
		Entry("while a run is under way", int32(3), removes, time.Duration(0), func() { run() }),
		Entry("while the others are no majority", int32(3), removes, time.Duration(0), func() {
			e.silent[2] = true
			e.kube()
		}),
	)

	DescribeTable("waits for a scale-down past the removal of its member", func(step string) {
		e.running(5, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		e.lose(0)
		scaleTo(4)
		graceOver()
		if step == pvcs {
			sts := e.sts()
			sts.Spec.Replicas = new(int32(4))
			Expect(k8sClient.Update(ctx, sts)).To(Succeed())
		}
		unlist(4)
		scaleDownAt(4, step, 0)
		e.done = nil
		// The pod still runs, so the volumes wait.
		e.reconcile()
		Expect(e.step()).To(BeEmpty())
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Step", pvcs)))
		Expect(replicas()).To(Equal(4))
		e.reconcile()
		Expect(e.step()).To(BeEmpty())
		e.until(removes, e.tick)
		Expect(e.done).To(ContainElement("delete PersistentVolumeClaim data-X-4"))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		e.until("", e.tick)
		Expect(e.events()).To(ContainSubstring("MemberReplaced"))
	},
		Entry("ShrinkStatefulSet", shrinks),
		Entry("HandlePVC", pvcs),
	)

	It("goes ahead between two members of a scale-down", func() {
		e.running(5, replacing)
		e.lose(0)
		scaleTo(3)
		graceOver()
		unlist(4)
		scaleDownAt(4, shrinks, 0)
		e.reconcile()
		Expect(replicas()).To(Equal(4))
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", "")))
		e.kube()
		e.until("", e.tick)
		e.until(removes, e.tick)
		e.until("", e.tick)
		Expect(removedPeers()).To(Equal([]int32{0}))
		e.settle()
		Expect(replicas()).To(Equal(3))
	})

	It("chooses no other member in the reconcile that ends a removal which took too long, when a replacement is due", func() {
		e.running(5, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		e.lose(0)
		scaleTo(3)
		graceOver()
		unlist(4)
		scaleDownAt(4, shrinks, 0)
		// The pod still runs, so the volumes wait.
		for range 13 {
			e.reconcile()
			e.now = e.now.Add(time.Minute)
		}
		Expect(e.lost()[0].HoldEnded).To(BeTrue())
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", e.pod(4))))
		e.kube()
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", "")))
		Expect(e.lost()[0].BlockedSince.IsZero()).To(BeTrue())
		e.expectDegraded("NodeLost", "The replacement of "+e.pod(0)+" is due")
		Expect(e.condition("Degraded").Message).NotTo(ContainSubstring("scale-down"))
		e.until(removes, e.reconcile)
		e.until("", e.tick)
		e.settle()
		Expect(replicas()).To(Equal(3))
	})

	DescribeTable("ends at the target size with two of five members lost", func(to int32, first, second int) {
		e.running(5, replacing)
		e.lose(first, second)
		scaleTo(to)
		graceOver()
		e.while(func() bool { return replicas() != int(to) || e.get().Status.ScaleDown != nil || len(e.lost()) > 0 || e.step() != "" }, func() { e.pass(1) })
		e.settle()
		Expect(replicas()).To(Equal(int(to)))
		Expect(e.pods()).To(HaveLen(int(to)))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.lost()).To(BeEmpty())
		Expect(e.step()).To(BeEmpty())
		e.expectAvailable()
		e.expectDegraded("AsExpected")
	},
		Entry("one that stays and the last", int32(4), 0, 4),
		Entry("the last two, which both go", int32(3), 3, 4),
	)

	DescribeTable("leaves the lost member to the scale-down that removes it", func(recorded bool, grace func()) {
		e.running(3, replacing)
		e.lose(2)
		scaleTo(2)
		grace()
		if recorded {
			scaleDownAt(2, "", 0)
		}
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", e.pod(2))))
		e.settle()
		Expect(replicas()).To(Equal(2))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.lost()).To(BeEmpty())
		Expect(removedPeers()).To(Equal([]int32{2}))
		Expect(e.events()).NotTo(ContainSubstring("NodeReplacementStarted"))
		e.expectDegraded("AsExpected")
	},
		Entry("not recorded, during the grace period", false, func() {}),
		Entry("not recorded, after the grace period", false, graceOver),
		Entry("recorded, after the grace period", true, graceOver),
	)

	It("lets the scale-down of the lost member wait for a run, with the template held and ahead of queued runs", func() {
		e.running(3, replacing)
		e.lose(2)
		end := run()
		graceOver()
		scaleTo(2)
		e.pass(13)
		Expect(e.lost()).To(HaveLen(1))
		Expect(e.lost()[0].HoldEnded).To(BeFalse())
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForRun"))
		end()
		e.settle()
		Expect(replicas()).To(Equal(2))
		Expect(removedPeers()).To(Equal([]int32{2}))
	})

	DescribeTable("replaces the lost member when the scale-down that removes it cannot start", func(change func(c *v1alpha1.ArcadeDBCluster), prepare func()) {
		e.running(3, replacing)
		e.lose(2)
		e.edit(change)
		graceOver()
		if prepare != nil {
			prepare()
		}
		e.reconcile()
		Expect(e.step()).To(Equal(removes))
	},
		Entry("as it is refused", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 1 }, nil),
		Entry("during an upgrade", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 }, func() {
			setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
				st.Upgrade = &v1alpha1.UpgradeState{TargetRevision: e.sts().Status.UpdateRevision, Step: "SelectPod", StartedAt: metav1.NewTime(e.now)}
			})
		}),
		Entry("after a full restart that failed", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 }, func() {
			setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
				st.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting, Failed: true,
					Revision: e.sts().Status.UpdateRevision, StartedAt: metav1.NewTime(e.now)}
			})
		}),
	)

	DescribeTable("forgets the lost member in the write that says it left", func(lose bool) {
		e.running(3, replacing)
		e.lose(2)
		scaleTo(2)
		e.while(func() bool { return e.get().Status.ScaleDown == nil || e.get().Status.ScaleDown.StartedAt.IsZero() }, e.reconcile)
		e.loseWrites, e.acted = lose, false
		e.reconcile()
		Expect(removedPeers()).To(Equal([]int32{2}))
		Expect(replicas()).To(Equal(2))
		if lose {
			Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Step", removes)))
			Expect(e.lost()).To(HaveLen(1))
			e.reconcile()
		}
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.lost()).To(BeEmpty())
		e.settle()
		Expect(removedPeers()).To(Equal([]int32{2}))
	},
		Entry("at once", false),
		Entry("after a write that was lost", true),
	)

	DescribeTable("ends when the new member is scaled away after the timeout", func(lose bool, retention string) {
		e.running(5, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = retention })
		e.beginWith(4)
		e.until("WaitForMember", e.reconcile)
		e.silent[4] = true
		e.kube()
		e.pass(12)
		Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
		e.done = nil
		scaleTo(4)
		e.while(func() bool { return e.get().Status.ScaleDown == nil || e.get().Status.ScaleDown.StartedAt.IsZero() }, e.reconcile)
		e.loseWrites, e.acted = lose, false
		e.reconcile()
		Expect(replicas()).To(Equal(4))
		if lose {
			Expect(e.get().Status.NodeReplacement).NotTo(BeNil())
			e.reconcile()
		}
		// Its pod still runs: the record goes with the step that says it is out, not with the volumes.
		Expect(e.get().Status.NodeReplacement).To(BeNil())
		if retention == v1alpha1.PVCDelete {
			Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Step", pvcs)))
		}
		Expect(e.events()).To(MatchRegexp("NodeReplacementCancelled [^|]*" + e.pod(4) + "[^|]*scaled away"))
		e.loseWrites = false
		e.settle()
		e.expectDegraded("AsExpected")
		Expect(e.get().Status.ScaleDown).To(BeNil())

		By("another member can be replaced now")
		other := 0
		if e.volumeNode(0) == "" {
			other = 1
		}
		e.beginWith(other)
		Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(other)))
	},
		Entry("with its volumes left", false, v1alpha1.PVCRetain),
		Entry("with its volumes deleted", false, v1alpha1.PVCDelete),
		Entry("with a lost write", true, v1alpha1.PVCDelete),
	)

	It("keeps the record of the new member while another one is scaled away", func() {
		e.running(5, replacing)
		e.begin()
		e.until("WaitForMember", e.reconcile)
		e.silent[0] = true
		e.kube()
		e.pass(12)
		scaleTo(4)
		e.settle()
		Expect(replicas()).To(Equal(4))
		Expect(e.get().Status.NodeReplacement).To(HaveValue(And(HaveField("Pod", e.pod(0)), HaveField("TimedOut", true))))
	})
})
