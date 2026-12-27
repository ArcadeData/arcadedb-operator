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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

// force spells the annotation out, so a renamed constant fails here.
const force = "arcadedb.com/force-scale-down"

func (e *replaceEnv) scaleTo(n int32) {
	GinkgoHelper()
	e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = n })
}

func (e *replaceEnv) replicas() int { return int(*e.sts().Spec.Replicas) }

// setStatus changes the stored status, like an operator that stopped there.
func (e *replaceEnv) setStatus(change func(st *v1alpha1.ArcadeDBClusterStatus)) {
	GinkgoHelper()
	c := e.get()
	change(&c.Status)
	Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
}

// run lets a backup hold the cluster, until the function that it returns is called.
func (e *replaceEnv) run() (end func()) {
	GinkgoHelper()
	b := e.backup("run", v1alpha1.PhaseRunning)
	e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
		st.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
	})
	return func() { e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) { st.ActiveRun = nil }) }
}

// mayRun says why a run that no status knows may not start, "" when it may.
func (e *replaceEnv) mayRun() string {
	GinkgoHelper()
	reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: "unknown-run", UID: "1"})
	return reason
}

// failsOnce is a client whose call to the leader fails once: the one with the number failAt.
type failsOnce struct {
	*arcade.Fake
	failAt, calls int
}

func (f *failsOnce) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	m, err := f.Fake.Status(ctx, endpoint)
	if err == nil && m.IsLeader {
		if f.calls++; f.calls == f.failAt {
			return nil, errors.New("connection reset")
		}
	}
	return m, err
}

var _ = Describe("Node replacement and scaling", func() {
	const (
		transfers = "TransferLeader"
		removes   = "RemovePeer"
		shrinks   = "ShrinkStatefulSet"
		pvcs      = "HandlePVC"
	)
	var e *replaceEnv
	BeforeEach(func() { e = newReplaceEnv() })

	// scaleDownAt records the removal of a member at the step, asked for that long ago, or not when it is 0.
	scaleDownAt := func(member int, step string, asked time.Duration) {
		GinkgoHelper()
		e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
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
	// removedPeers are the ordinals of the members that the leader was asked to remove, in order.
	removedPeers := func() (members []int32) {
		for _, d := range e.done {
			if strings.HasPrefix(d, "remove:") {
				members = append(members, ordinalOf(d))
			}
		}
		return members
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
		end := e.run()
		graceOver()
		e.reconcile()

		By("due, and waiting for a run")
		e.scaleTo(to)
		e.pass(3)
		Expect(e.replicas()).To(Equal(int(from)))
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
		Expect(e.done).To(BeEmpty())

		By("recorded")
		end()
		for e.reconcile(); e.step() != ""; e.tick() {
			Expect(e.replicas()).To(Equal(int(from)))
			Expect(e.get().Status.ScaleDown).To(BeNil())
		}
		Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		if to > from {
			for i := from; i < to; i++ {
				e.returnNode(int(i))
			}
		}
		e.settle()
		Expect(e.replicas()).To(Equal(int(to)))
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	},
		Entry("up", int32(3), int32(5)),
		Entry("down", int32(3), int32(2)),
	)

	DescribeTable("lets a scale start during the grace period", func(to int32) {
		e.running(5, replacing)
		e.lose(0)
		e.scaleTo(to)
		if to > 5 {
			e.returnNode(5)
		}
		e.settle()
		Expect(e.replicas()).To(Equal(int(to)))
		Expect(e.lost()).To(HaveLen(1))
	},
		Entry("up", int32(6)),
		Entry("down", int32(4)),
	)

	It("lets a scale wait for a replacement that is blocked for a while, but not for ever", func() {
		e.running(3, replacing)
		e.lose(0)
		blockedAfterGrace()
		e.scaleTo(4)
		e.pass(6)
		Expect(e.replicas()).To(Equal(3))
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForNodeReplacement"))
		Expect(e.condition("Progressing").Message).To(And(ContainSubstring("the scale to 4 members"), ContainSubstring(e.pod(0))))
		e.pass(5)
		Expect(e.replicas()).To(Equal(4))
	})

	It("forgets that a scale waited when it is not asked for any more", func() {
		e.running(3, replacing)
		e.lose(0)
		blockedAfterGrace()
		e.scaleTo(4)
		e.pass(2)
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForNodeReplacement"))
		e.scaleTo(3)
		e.pass(1)
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	})

	It("does not let a scale wait for a replacement that never comes", func() {
		e.running(2, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = time.Minute })
		e.lose(0)
		e.pass(2)
		e.scaleTo(3)
		e.pass(1)
		Expect(e.replicas()).To(Equal(3))
	})

	It("still refuses a scale-down below the majority, and stays ahead of the runs that are queued", func() {
		e.running(5, replacing)
		e.lose(0)
		e.run()
		graceOver()
		e.scaleTo(2)
		e.pass(1)
		Expect(e.condition("Degraded").Reason).To(Equal("BelowMajority"))
		Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
	})

	DescribeTable("takes back a scale-down that did not remove its member yet", func(step string, asked time.Duration, prepare func()) {
		e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) {
			c.Annotations = map[string]string{force: "true"}
		})
		e.lose(0)
		e.scaleTo(1)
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
		Expect(e.mayRun()).To(Equal("WaitingForNodeReplacement"))
		Expect(e.done).To(BeEmpty())

		By("the replacement")
		e.reconcile()
		Expect(e.step()).To(Equal(removes))
		e.until("", func() {
			e.tick()
			Expect(e.get().Status.ScaleDown).To(BeNil())
			Expect(e.replicas()).To(Equal(3))
		})
		Expect(removedPeers()).To(Equal([]int32{0}))
		Expect(e.get().Annotations).To(HaveKeyWithValue(force, "true"))

		By("the scale-down again, below the majority of three")
		e.settle()
		Expect(e.replicas()).To(Equal(1))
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
		e.scaleTo(2)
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
		e.scaleTo(2)
		e.pass(8)
		Expect(e.get().Status.ScaleDown).To(HaveValue(And(HaveField("Removing", e.pod(2)), HaveField("Step", removes))))
		Expect(removedPeers()).To(BeEmpty())
		e.until(removes, func() { e.pass(1) })
		Expect(e.get().Status.ScaleDown).To(BeNil())
		e.settle()
		Expect(e.replicas()).To(Equal(2))
		Expect(removedPeers()).To(Equal([]int32{0, 2}))
	})

	DescribeTable("does not take back a scale-down", func(members int32, step string, asked time.Duration, prepare func()) {
		e.running(members, replacing)
		e.lose(0)
		last := int(members) - 1
		e.scaleTo(members - 1)
		graceOver()
		scaleDownAt(last, step, asked)
		if prepare != nil {
			prepare()
		}
		e.reconcile()
		sd := e.get().Status.ScaleDown
		Expect(sd == nil && e.replicas() == last || sd != nil && sd.Removing == e.pod(last)).To(BeTrue(), "%+v", sd)
		Expect(e.step()).To(BeEmpty())
	},
		Entry("whose removal was asked for a while ago", int32(3), removes, 9*time.Minute, nil),
		Entry("whose removal can be asked for again", int32(5), removes, 11*time.Minute, func() { e.keepsPeers = true }),
		Entry("whose member the leader does not list any more", int32(3), removes, time.Duration(0), func() { unlist(2) }),
		Entry("whose member the leader does not list any more, long after it was asked", int32(3), removes, 11*time.Minute, func() { unlist(2) }),
		Entry("while the leader does not list itself", int32(3), removes, time.Duration(0), func() { unlist(1) }),
		Entry("while the nodes cannot be read", int32(3), removes, time.Duration(0), func() { e.unreadable = nodeKind }),
		Entry("while a run is under way", int32(3), removes, time.Duration(0), func() { e.run() }),
		Entry("while the others are no majority", int32(3), removes, time.Duration(0), func() {
			e.silent[2] = true
			e.kube()
		}),
	)

	DescribeTable("waits for a scale-down past the removal of its member", func(step string) {
		e.running(5, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		e.lose(0)
		e.scaleTo(4)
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
		Expect(e.replicas()).To(Equal(4))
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
		e.scaleTo(3)
		graceOver()
		unlist(4)
		scaleDownAt(4, shrinks, 0)
		e.reconcile()
		Expect(e.replicas()).To(Equal(4))
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", "")))
		e.kube()
		e.until("", e.tick)
		e.until(removes, e.tick)
		e.until("", e.tick)
		Expect(removedPeers()).To(Equal([]int32{0}))
		e.settle()
		Expect(e.replicas()).To(Equal(3))
	})

	It("chooses no other member in the reconcile that ends a removal which took too long, when a replacement is due", func() {
		e.running(5, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		e.lose(0)
		e.scaleTo(3)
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
		Expect(e.replicas()).To(Equal(3))
	})

	It("does not count a member for the majority in the reconcile that scales it away", func() {
		e.running(5, replacing)
		e.lose(0)
		e.scaleTo(4)
		graceOver()
		unlist(4)
		scaleDownAt(4, shrinks, 0)
		e.silent[1] = true
		e.kube()
		unlist(4)
		e.reconcile()
		Expect(e.replicas()).To(Equal(4))
		e.expectDegraded("NodeLost", "2 of 4 members are Ready besides "+e.pod(0))
	})

	DescribeTable("ends at the target size with two of five members lost", func(to int32, first, second int) {
		e.running(5, replacing)
		e.lose(first, second)
		e.scaleTo(to)
		graceOver()
		e.while(func() bool {
			return e.replicas() != int(to) || e.get().Status.ScaleDown != nil || len(e.lost()) > 0 || e.step() != ""
		}, func() { e.pass(1) })
		e.settle()
		Expect(e.replicas()).To(Equal(int(to)))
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
		e.scaleTo(2)
		grace()
		if recorded {
			scaleDownAt(2, "", 0)
		}
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", e.pod(2))))
		e.settle()
		Expect(e.replicas()).To(Equal(2))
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

	DescribeTable("leaves the lost member to the scale-down that removes it after another one", func(prepare func()) {
		e.running(5, replacing)
		e.lose(3)
		e.scaleTo(3)
		prepare()
		e.while(func() bool { return e.replicas() != 3 || e.get().Status.ScaleDown != nil }, func() { e.pass(1) })
		e.settle()
		Expect(removedPeers()).To(Equal([]int32{4, 3}))
		Expect(e.lost()).To(BeEmpty())
		Expect(e.events()).NotTo(ContainSubstring("NodeReplacementStarted"))
		e.expectDegraded("AsExpected")
	},
		Entry("during the grace period", func() {}),
		Entry("after the grace period", graceOver),
		Entry("with the other removal under way after the grace period", func() {
			graceOver()
			scaleDownAt(4, removes, 0)
		}),
		Entry("after a run", func() {
			end := e.run()
			graceOver()
			e.pass(13)
			Expect(e.step()).To(BeEmpty())
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			Expect(e.condition("Progressing").Reason).To(Equal("WaitingForRun"))
			end()
		}),
	)

	silent := func() {
		e.silent[0] = true
		e.kube()
	}
	DescribeTable("replaces a lost member that a scale-down removes later, when too few others count for that", func(recorded bool, prepare func()) {
		e.running(5, replacing)
		e.lose(3)
		e.scaleTo(3)
		graceOver()
		prepare()
		if recorded {
			scaleDownAt(4, removes, 0)
		}
		e.until(removes, e.reconcile)
		Expect(e.get().Status.ScaleDown).To(BeNil())
		e.until("", e.tick)
		Expect(removedPeers()).To(Equal([]int32{3}))
		e.settle()
		Expect(e.replicas()).To(Equal(3))
		Expect(removedPeers()).To(Equal([]int32{3, 4, 3}))
	},
		Entry("as one is not Ready, before the scale-down starts", false, silent),
		Entry("as the leader does not list one, before the scale-down starts", false, func() { unlist(1) }),
		Entry("as one is not Ready, and takes the scale-down back", true, silent),
		Entry("as the leader does not list one, and takes the scale-down back", true, func() { unlist(1) }),
		Entry("as the leader does not list one, after a restart of the operator", false, func() {
			unlist(1)
			e.restartOperator()
		}),
	)

	It("forgets which members the leader does not list once the cluster is deleted", func() {
		e.running(3, replacing)
		unlist(1)
		e.reconcile()
		c := e.get()
		Expect(e.r.unlistedIn(c)).To(HaveKey(e.pod(1)))
		Expect(k8sClient.Delete(ctx, c)).To(Succeed())
		e.reconcile()
		Expect(e.r.unlistedIn(c)).To(BeEmpty())
	})

	It("hands the leadership of a member that goes only to one that the leader lists", func() {
		e.running(7, replacing)
		e.lose(5)
		e.lead(e.pod(6))
		e.scaleTo(5)
		graceOver()
		scaleDownAt(6, transfers, 0)
		unlist(0)
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(HaveValue(And(HaveField("Removing", e.pod(6)), HaveField("TransferTarget", e.pod(1)))))
		Expect(e.step()).To(BeEmpty())
	})

	It("replaces a lost member that a scale-down removes later, when that waits for an upgrade", func() {
		e.running(5, replacing)
		e.lose(3)
		e.scaleTo(3)
		graceOver()
		e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
			st.Upgrade = &v1alpha1.UpgradeState{TargetRevision: e.sts().Status.UpdateRevision, Step: "SelectPod", StartedAt: metav1.NewTime(e.now)}
		})
		e.reconcile()
		Expect(e.step()).To(Equal(removes))
	})

	It("lets the scale-down of the lost member wait for a run, with the template held and ahead of queued runs", func() {
		e.running(3, replacing)
		e.lose(2)
		end := e.run()
		graceOver()
		e.scaleTo(2)
		e.pass(13)
		Expect(e.lost()).To(HaveLen(1))
		Expect(e.lost()[0].HoldEnded).To(BeFalse())
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForRun"))
		end()
		e.settle()
		Expect(e.replicas()).To(Equal(2))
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
			e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
				st.Upgrade = &v1alpha1.UpgradeState{TargetRevision: e.sts().Status.UpdateRevision, Step: "SelectPod", StartedAt: metav1.NewTime(e.now)}
			})
		}),
		Entry("after a full restart that failed", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 }, func() {
			e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
				st.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting, Failed: true,
					Revision: e.sts().Status.UpdateRevision, StartedAt: metav1.NewTime(e.now)}
			})
		}),
	)

	DescribeTable("forgets the lost member in the write that says it left", func(lose bool) {
		e.running(3, replacing)
		e.lose(2)
		e.scaleTo(2)
		e.while(func() bool { return e.get().Status.ScaleDown == nil || e.get().Status.ScaleDown.StartedAt.IsZero() }, e.reconcile)
		e.loseWrites, e.acted = lose, false
		e.reconcile()
		Expect(removedPeers()).To(Equal([]int32{2}))
		Expect(e.replicas()).To(Equal(2))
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
		e.scaleTo(4)
		e.while(func() bool { return e.get().Status.ScaleDown == nil || e.get().Status.ScaleDown.StartedAt.IsZero() }, e.reconcile)
		e.loseWrites, e.acted = lose, false
		e.reconcile()
		Expect(e.replicas()).To(Equal(4))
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
		e.scaleTo(4)
		e.settle()
		Expect(e.replicas()).To(Equal(4))
		Expect(e.get().Status.NodeReplacement).To(HaveValue(And(HaveField("Pod", e.pod(0)), HaveField("TimedOut", true))))
	})
})

var _ = Describe("Node replacement and upgrades", func() {
	const (
		selects   = "SelectPod"
		transfers = "TransferLeader"
		removes   = "RemovePeer"
		awaits    = "WaitForMember"
		waits     = "WaitReady"
		resume    = "arcadedb.com/resume-upgrade"
	)
	var e *replaceEnv
	// stuck lets every transfer of the leadership do nothing.
	var stuck bool
	BeforeEach(func() {
		e, stuck = newReplaceEnv(), false
		call := e.fake.OnCall
		e.fake.OnCall = func(what string) {
			if !stuck || !strings.HasPrefix(what, "transfer:") {
				call(what)
			}
		}
	})

	image := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage }
	// patience is a grace period that is longer than the step timeout, so that an upgrade pauses first.
	patience := func(c *v1alpha1.ArcadeDBCluster) {
		replacing(c)
		c.Spec.NodeReplacement.GracePeriod.Duration = 20 * time.Minute
	}
	pausing := func(pause bool) func(c *v1alpha1.ArcadeDBCluster) {
		return func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = &pause }
	}
	upgrade := func() *v1alpha1.UpgradeState {
		GinkgoHelper()
		u := e.get().Status.Upgrade
		if u == nil {
			return &v1alpha1.UpgradeState{}
		}
		return u
	}
	reason := func() string { return e.condition("Upgrading").Reason }
	untilUpgrade := func(is func(u *v1alpha1.UpgradeState) bool, do func()) {
		GinkgoHelper()
		e.while(func() bool { return !is(upgrade()) }, do)
	}
	begins := func() {
		GinkgoHelper()
		e.edit(image)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return u.Step == selects }, e.tick)
	}
	// restarts lets the upgrade begin and restart the member, the last one.
	restarts := func(member int) {
		GinkgoHelper()
		begins()
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return u.CurrentPod == e.pod(member) }, e.reconcile)
		Expect(e.deletes()).To(Equal([]string{fmt.Sprintf("X-%d", member)}))
	}
	silence := func(member int, silent bool) {
		e.silent[member] = silent
		e.kube()
	}
	// pauses lets the time pass until the upgrade has paused.
	pauses := func() {
		GinkgoHelper()
		e.while(func() bool { return reason() != "Paused" }, func() { e.pass(1) })
	}
	expectUpgraded := func(members int) {
		GinkgoHelper()
		c := e.get()
		Expect(c.Status.Upgrade).To(BeNil(), "%+v", c.Status.Upgrade)
		Expect(c.Status.LastCompletedImage).To(Equal(otherImage))
		pods := e.pods()
		Expect(pods).To(HaveLen(members))
		for name, p := range pods {
			Expect(p.Spec.Containers[0].Image).To(Equal(otherImage), name)
		}
		Expect(c.Status.NodeReplacement).To(BeNil())
		e.expectDegraded("AsExpected")
	}
	// loses takes the node of a member away without a look of the operator.
	loses := func(member int) {
		GinkgoHelper()
		e.loseNode(member)
		e.kube()
	}
	atTransfer := func() {
		GinkgoHelper()
		stuck = true
		begins()
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return u.Step == transfers && u.TransferTarget != "" }, e.tick)
	}

	DescribeTable("lets an upgrade stand still", func(pause bool, lost int, prepare func()) {
		e.running(3, replacing, pausing(pause))
		prepare()
		step := upgrade().Step
		loses(lost)
		e.writes = nil
		still := func(minutes int) {
			GinkgoHelper()
			for range minutes {
				e.pass(1)
				Expect(e.deletes()).To(BeEmpty())
				Expect(upgrade().Frozen).To(BeTrue())
				Expect(upgrade().Step).To(Equal(step))
				Expect(reason()).To(Equal("WaitingForNodeReplacement"))
			}
		}
		still(9)
		Expect(e.condition("Upgrading").Message).To(ContainSubstring(e.pod(lost)))

		By("the replacement, which takes longer than a step of the upgrade may")
		e.keepsPeers = true
		still(8)
		Expect(e.step()).To(Equal(removes))
		e.keepsPeers = false
		e.silent[lost] = true
		e.until(awaits, e.reconcile)
		e.kube()
		e.writes = nil
		still(8)
		silence(lost, false)
		e.until("", e.reconcile)
		Expect(upgrade().Frozen).To(BeFalse())
		Expect(upgrade().StartedAt.Time).To(BeTemporally("==", e.now))
		Expect(e.events()).NotTo(ContainSubstring("UpgradeStepTimeout"))
		Expect(e.deletes()).To(BeEmpty())

		By("the upgrade")
		stuck = false
		e.settle()
		expectUpgraded(3)
		Expect(e.deletes()).NotTo(ContainElement(fmt.Sprintf("X-%d", lost)), "it has the new image already")
	},
		Entry("at SelectPod", true, 0, begins),
		Entry("at SelectPod, with pauseOnFailure false", false, 0, begins),
		Entry("at TransferLeader, before the leadership moved", true, 2, atTransfer),
		Entry("at TransferLeader, before the leadership moved, with pauseOnFailure false", false, 2, atTransfer),
		Entry("at TransferLeader, after the leadership moved", true, 2, func() {
			atTransfer()
			e.lead(e.pod(1))
		}),
		Entry("at TransferLeader, after the leadership moved, with pauseOnFailure false", false, 2, func() {
			atTransfer()
			e.lead(e.pod(1))
		}),
	)

	DescribeTable("starts the time of the step again when the upgrade goes on", func(end func()) {
		e.running(3, replacing)
		begins()
		loses(0)
		e.pass(3)
		Expect(upgrade().Frozen).To(BeTrue())
		end()
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return !u.Frozen }, func() {
			e.now = e.now.Add(time.Minute)
			e.reconcile()
		})
		Expect(upgrade().StartedAt.Time).To(BeTemporally("==", e.now))
	},
		Entry("as the replacement is over", func() {
			e.until(awaits, func() { e.pass(1) })
			e.until("", e.reconcile)
		}),
		Entry("as it was dropped", func() { e.keepsPeers = true }),
		Entry("as it could not start for too long", func() { silence(1, true) }),
		Entry("as the node is back", func() {
			e.returnNode(0)
			e.kube()
		}),
		Entry("as the new member takes too long", func() {
			e.silent[0] = true
			e.until(awaits, func() { e.pass(1) })
			e.kube()
		}),
	)

	It("lets an upgrade stand still again after a time without an operator", func() {
		e.running(3, replacing)
		atTransfer()
		loses(2)
		e.pass(1)
		Expect(upgrade().Frozen).To(BeTrue())
		silence(1, true)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return !u.Frozen }, func() { e.pass(1) })
		Expect(e.lost()[0].HoldEnded).To(BeTrue())
		step := upgrade().Step
		e.now = e.now.Add(30 * time.Minute)
		e.restartOperator()
		e.writes = nil
		for range 10 {
			e.pass(1)
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			Expect(upgrade().Frozen).To(BeTrue())
			Expect(upgrade().Step).To(Equal(step))
			Expect(e.deletes()).To(BeEmpty())
		}
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return !u.Frozen }, func() { e.pass(1) })
		Expect(upgrade().StartedAt.Time).To(BeTemporally("==", e.now))
	})

	It("lets an upgrade that has not started wait, and a run go on", func() {
		e.running(3, replacing)
		end := e.run()
		e.edit(image)
		e.pass(2)
		Expect(e.get().Status.Upgrade).To(BeNil())
		loses(0)
		e.pass(1)
		end()
		e.pass(5)
		Expect(e.get().Status.Upgrade).To(BeNil())
		Expect(reason()).To(Equal("WaitingForNodeReplacement"))
		e.settle()
		e.while(func() bool { return len(e.lost()) > 0 }, func() { e.pass(1) })
		Expect(e.pods()[e.pod(0)].Spec.Containers[0].Image).To(Equal(otherImage))
		e.settle()
		expectUpgraded(3)
	})

	It("ends the restart of another member first", func() {
		e.running(5, replacing)
		restarts(4)
		silence(4, true)
		loses(0)
		e.pass(10)
		Expect(upgrade().Step).To(Equal("WaitReady"))
		Expect(upgrade().Frozen).To(BeFalse())
		Expect(e.step()).To(BeEmpty())
		silence(4, false)
		// The first look was a minute after the loss.
		e.until(removes, func() { e.pass(1) })
		Expect(upgrade().Step).To(Equal(selects))
		Expect(e.deletes()).To(HaveLen(1))
		e.settle()
		expectUpgraded(5)
	})

	It("starts no other restart after one that timed out, with pauseOnFailure false", func() {
		e.running(5, replacing, pausing(false))
		restarts(4)
		silence(4, true)
		e.pass(3)
		loses(0)
		e.until(removes, func() {
			e.pass(1)
			Expect(e.deletes()).To(HaveLen(1))
		})
		Expect(upgrade().TimedOut).To(Equal([]string{e.pod(4)}))
		Expect(upgrade().Frozen).To(BeTrue())
		silence(4, false)
		e.settle()
		expectUpgraded(5)
	})

	// pausedOnLost is an upgrade that restarted the last member just before its node went, and paused.
	pausedOnLost := func(members int32) (lost int) {
		GinkgoHelper()
		lost = int(members) - 1
		e.running(members, patience)
		restarts(lost)
		loses(lost)
		pauses()
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(lost)}))
		Expect(e.lost()).To(HaveLen(1))
		e.expectDegraded("UpgradePaused", "by itself")
		return lost
	}

	DescribeTable("lets an upgrade that paused on the lost member go on by itself after the replacement", func(restarted, run bool) {
		lost := pausedOnLost(3)
		e.until(awaits, func() { e.pass(1) })
		Expect(reason()).To(Equal("Paused"))
		e.until("", e.tick)
		Expect(upgrade().Resumes).To(BeTrue())
		Expect(upgrade().PausedFor).To(BeEmpty())
		if restarted {
			e.restartOperator()
		}
		taken := len(e.deletes())
		if run {
			Expect(e.mayRun()).To(BeEmpty())
			end := e.run()
			e.pass(12)
			Expect(upgrade().Resumes).To(BeTrue())
			end()
		}
		e.reconcile()
		Expect(upgrade().Resumes).To(BeFalse())
		Expect(e.deletes()).To(HaveLen(taken), "stored before a pod is touched")
		Expect(reason()).NotTo(Equal("Paused"))
		Expect(upgrade().StartedAt.Time).To(BeTemporally("==", e.now))
		e.settle()
		expectUpgraded(3)
		Expect(e.deletes()[taken:]).NotTo(ContainElement(fmt.Sprintf("X-%d", lost)))
		Expect(strings.Count(e.events(), "UpgradeResumed")).To(Equal(1))
	},
		Entry("at once", false, false),
		Entry("with an operator that restarts in between", true, false),
		Entry("and after a backup that runs", false, true),
		Entry("and after both", true, true),
	)

	DescribeTable("lets the lost member be scaled away although an upgrade paused on it", func(retention string, to int32) {
		lost := pausedOnLost(5)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = retention })
		e.annotate(force)
		e.scaleTo(to)
		e.while(func() bool { return e.replicas() == 5 }, func() {
			e.reconcile()
			Expect(e.deletes()).To(HaveLen(1))
		})
		Expect(upgrade().Resumes).To(BeTrue())
		Expect(e.lost()).To(BeEmpty())
		Expect(e.events()).NotTo(ContainSubstring("NodeReplacementStarted"))

		By("the upgrade, before any other member goes")
		e.while(func() bool { return e.get().Status.Upgrade != nil }, func() {
			Expect(e.replicas()).To(Equal(lost))
			// What is left of the scale-down must not hold back the runs while the upgrade is at work, or paused.
			Expect(e.get().Status.ScaleDown).To(Or(BeNil(), HaveValue(HaveField("Removing", e.pod(lost)))))
			e.tick()
		})
		e.settle()
		expectUpgraded(int(to))
		Expect(e.get().Status.ScaleDown).To(BeNil())
	},
		Entry("with its volumes left", v1alpha1.PVCRetain, int32(4)),
		Entry("with its volumes deleted", v1alpha1.PVCDelete, int32(4)),
		Entry("and others after the upgrade, which is forced", v1alpha1.PVCRetain, int32(2)),
	)

	It("lets the scale-down go first also once the grace period is over", func() {
		lost := pausedOnLost(5)
		e.now = e.now.Add(20 * time.Minute)
		e.scaleTo(4)
		e.reconcile()
		Expect(e.step()).To(BeEmpty())
		Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", e.pod(lost))))
		e.settle()
		expectUpgraded(4)
	})

	It("replaces another lost member that a scale-down removes after the one that an upgrade paused on, and does that first", func() {
		lost := pausedOnLost(5)
		loses(3)
		e.reconcile()
		e.scaleTo(3)
		e.now = e.now.Add(20 * time.Minute)
		e.while(func() bool { return e.step() == "" }, func() { e.pass(1) })
		Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(3)))
		Expect(e.replicas()).To(Equal(5))
		e.while(func() bool { return e.replicas() == 5 }, func() { e.pass(1) })
		Expect(e.pods()).NotTo(HaveKey(e.pod(lost)))
		e.while(func() bool { return e.replicas() != 3 }, func() { e.pass(1) })
		e.settle()
		Expect(e.lost()).To(BeEmpty())
		expectUpgraded(3)
	})

	It("lets no other scale pass a paused upgrade", func() {
		pausedOnLost(5)
		e.scaleTo(6)
		e.pass(2)
		Expect(e.replicas()).To(Equal(5))
		Expect(e.condition("Progressing").Reason).To(Equal("ScaleDeferred"))
	})

	It("lets nobody pass who is not lost", func() {
		e.running(5, patience)
		restarts(4)
		silence(4, true)
		pauses()
		e.scaleTo(4)
		e.pass(2)
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.condition("Progressing").Reason).To(Equal("ScaleDeferred"))
	})

	It("forgets with a member that is scaled away that its restart timed out, with pauseOnFailure false", func() {
		e.running(5, patience, pausing(false))
		restarts(4)
		loses(4)
		e.until(awaits, func() { e.pass(1) })
		Expect(upgrade().TimedOut).To(Equal([]string{e.pod(4)}))
		Expect(e.deletes()).To(HaveLen(1), "the upgrade stands still after the step that timed out")
		silence(4, true)
		pauses()
		e.scaleTo(4)
		e.while(func() bool { return e.replicas() == 5 }, e.reconcile)
		Expect(upgrade().TimedOut).To(BeEmpty())
		e.settle()
		expectUpgraded(4)
	})

	DescribeTable("leaves an upgrade paused that did not pause only on the lost member", func(prepare func() (lost int)) {
		lost := prepare()
		taken := e.deletes()
		e.while(func() bool { return e.step() == "" }, func() { e.pass(1) })
		e.until("", e.tick)
		Expect(e.pods()[e.pod(lost)].Status.Conditions).NotTo(BeEmpty())
		e.pass(12)
		Expect(reason()).To(Equal("Paused"))
		Expect(upgrade().PausedFor).To(BeEmpty())
		Expect(upgrade().Resumes).To(BeFalse())
		ours := slices.DeleteFunc(e.deletes(), func(p string) bool { return p == fmt.Sprintf("X-%d", lost) })
		Expect(ours).To(Equal(slices.DeleteFunc(taken, func(p string) bool { return p == fmt.Sprintf("X-%d", lost) })))

		By("the annotation")
		stuck = false
		clear(e.silent)
		e.kube()
		e.annotate(resume)
		e.settle()
		expectUpgraded(len(e.pods()))
		Expect(e.get().Annotations).NotTo(HaveKey(resume))
	},
		Entry("on another one, which is back", func() int {
			e.running(5, patience)
			restarts(4)
			silence(4, true)
			pauses()
			Expect(upgrade().PausedFor).To(Equal([]string{e.pod(4)}))
			loses(0)
			e.pass(1)
			silence(4, false)
			return 0
		}),
		Entry("on it and another one", func() int {
			// The other one has yet to be restarted, so the replacement does not wait for it.
			e.running(5, patience)
			restarts(4)
			loses(4)
			silence(3, true)
			pauses()
			Expect(upgrade().PausedFor).To(Equal([]string{e.pod(3), e.pod(4)}))
			return 4
		}),
		Entry("on it and one that the leader does not list", func() int {
			e.running(5, patience)
			restarts(4)
			loses(4)
			e.fake.Lock()
			for _, m := range e.fake.Members {
				m.Peers = slices.DeleteFunc(slices.Clone(m.Peers), func(p arcade.Peer) bool { return p.ID == e.pod(3) })
			}
			e.fake.Unlock()
			e.while(func() bool { return reason() != "Paused" }, func() {
				e.now = e.now.Add(time.Minute)
				e.reconcile()
			})
			Expect(upgrade().PausedFor).To(Equal([]string{e.pod(3), e.pod(4)}))
			e.kube()
			return 4
		}),
		Entry("for a transfer that failed", func() int {
			e.running(3, patience)
			atTransfer()
			pauses()
			Expect(upgrade().Step).To(Equal(transfers))
			Expect(upgrade().PausedFor).To(BeEmpty())
			loses(2)
			return 2
		}),
		Entry("on it, but it recovered before its node was lost", func() int {
			e.running(5, patience)
			restarts(4)
			silence(4, true)
			pauses()
			silence(4, false)
			e.pass(1)
			Expect(upgrade().PausedFor).To(BeEmpty())
			loses(4)
			return 4
		}),
	)

	It("uses an annotation that is set during the replacement after it, and only once", func() {
		pausedOnLost(3)
		e.until(awaits, func() { e.pass(1) })
		e.annotate(resume)
		e.reconcile()
		Expect(e.get().Annotations).To(HaveKey(resume))
		e.until("", e.tick)
		Expect(e.get().Annotations).To(HaveKey(resume))
		e.settle()
		Expect(e.get().Annotations).NotTo(HaveKey(resume))
		expectUpgraded(3)
	})

	// failsAt is a reconcile in which the call to the leader with that number fails.
	failsAt := func(call int) {
		GinkgoHelper()
		connect := e.r.Arcade
		once := &failsOnce{Fake: e.fake, failAt: call}
		e.r.Arcade = func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return once, nil }
		e.reconcile()
		e.r.Arcade = connect
	}
	// pausedAtTransfer and pausedAtWaitReady are upgrades that only the annotation lets go on.
	pausedAtTransfer := func() {
		GinkgoHelper()
		atTransfer()
		pauses()
	}
	pausedAtWaitReady := func() {
		GinkgoHelper()
		restarts(4)
		silence(4, true)
		pauses()
		silence(4, false)
		e.pass(1)
	}

	// awaitsNew is an upgrade of five that waits for the last member alone, which is new, has the new image, and does not answer.
	awaitsNew := func() {
		GinkgoHelper()
		restarts(4)
		loses(4)
		e.until(awaits, func() { e.pass(1) })
		silence(4, true)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool {
			return u.Step == waits && u.CurrentPod == e.pod(4) && !u.Frozen && len(e.deletes()) >= 5
		}, func() { e.pass(1) })
	}
	pausedOnNew := func() {
		GinkgoHelper()
		awaitsNew()
		pauses()
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(4)}))
	}

	// timedOut is a replacement of the member that has run out of time, as the new one does not answer.
	timedOut := func(members int32, lost int, pause bool) {
		GinkgoHelper()
		e.running(members, replacing, pausing(pause))
		e.beginWith(lost)
		e.until(awaits, e.reconcile)
		silence(lost, true)
		e.pass(12)
		Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
		e.writes = nil
	}
	// waitsPaused checks that the pause for the new member stays, with a run and after it.
	waitsPaused := func(lost int) {
		GinkgoHelper()
		uid := e.pods()[e.pod(lost)].UID
		e.pass(3)
		Expect(reason()).To(Equal("Paused"))
		Expect(e.mayRun()).To(BeEmpty())
		end := e.run()
		e.pass(12)
		Expect(reason()).To(Equal("Paused"))
		end()
		e.pass(3)
		Expect(reason()).To(Equal("Paused"))
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(lost)}))
		Expect(e.pods()[e.pod(lost)].UID).To(Equal(uid))
	}

	DescribeTable("restarts the others of five after the timeout, and pauses for the new member", func(pause bool) {
		timedOut(5, 0, pause)
		uid := e.pods()[e.pod(0)].UID
		e.edit(image)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return u.CurrentPod == e.pod(0) }, e.tick)
		Expect(e.deletes()).To(ConsistOf("X-1", "X-2", "X-3", "X-4"))
		Expect(upgrade().Step).To(Equal("WaitReady"))
		start := e.now
		pauses()
		Expect(e.now.Sub(start)).To(Equal(11 * time.Minute))
		waitsPaused(0)

		By("a resume")
		e.annotate(resume)
		e.pass(2)
		Expect(e.get().Annotations).NotTo(HaveKey(resume))
		Expect(reason()).NotTo(Equal("Paused"))
		pauses()
		Expect(e.pods()[e.pod(0)].UID).To(Equal(uid))

		By("the new member has caught up")
		silence(0, false)
		e.settle()
		expectUpgraded(5)
		Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2", "X-3", "X-4"))
	},
		Entry("with pauseOnFailure", true),
		Entry("without pauseOnFailure", false),
	)

	DescribeTable("restarts nobody of three after the timeout, and pauses", func(pause bool) {
		timedOut(3, 0, pause)
		e.edit(image)
		pauses()
		Expect(e.deletes()).To(BeEmpty())
		Expect(upgrade().Step).To(Equal(selects))
		waitsPaused(0)
		e.annotate(resume)
		e.pass(2)
		Expect(reason()).NotTo(Equal("Paused"))
		pauses()
		Expect(e.deletes()).To(BeEmpty())
		silence(0, false)
		e.settle()
		expectUpgraded(3)
	},
		Entry("with pauseOnFailure", true),
		Entry("without pauseOnFailure", false),
	)

	It("goes on by itself when the new member catches up during a run, which it waits for", func() {
		timedOut(3, 0, true)
		e.edit(image)
		pauses()
		end := e.run()
		silence(0, false)
		e.until("", e.tick)
		e.restartOperator()
		e.pass(12)
		Expect(upgrade().Resumes).To(BeTrue())
		Expect(e.deletes()).To(BeEmpty())
		end()
		e.settle()
		expectUpgraded(3)
	})

	It("goes on waiting for a new member that nobody knows to be in the group", func() {
		timedOut(3, 0, true)
		e.edit(image)
		pauses()
		lists := func(leader bool) {
			e.fake.Lock()
			defer e.fake.Unlock()
			e.listPeers()
			if !leader {
				for _, m := range e.fake.Members {
					m.Peers = slices.DeleteFunc(slices.Clone(m.Peers), func(p arcade.Peer) bool { return p.ID == e.pod(1) })
				}
			}
		}
		silence(0, false)
		lists(false)
		for range 3 {
			e.reconcile()
		}
		Expect(e.step()).To(Equal(awaits))
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(0)}))
		lists(true)
		e.settle()
		expectUpgraded(3)
	})

	It("moves past another member that does not come back, with pauseOnFailure false, also next to a new member", func() {
		timedOut(5, 0, false)
		e.edit(image)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return u.CurrentPod == e.pod(4) }, e.tick)
		silence(4, true)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return len(u.TimedOut) > 0 }, func() {
			e.pass(1)
			Expect(reason()).NotTo(Equal("Paused"))
		})
		clear(e.silent)
		e.kube()
		e.settle()
		expectUpgraded(5)
	})

	It("counts the revision of the member that it waits for, but not that of the others", func() {
		e.running(5, patience)
		begins()
		// The pod came back with the template of before.
		e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
			st.Upgrade.Step, st.Upgrade.CurrentPod = "WaitReady", e.pod(4)
		})
		pauses()
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(4)}))
		loses(4)
		e.until(awaits, func() { e.pass(1) })
		e.until("", e.tick)
		Expect(upgrade().Resumes).To(BeTrue())
		e.settle()
		expectUpgraded(5)
	})

	It("goes on with the others when the one it waited for is replaced and takes too long", func() {
		e.running(5, replacing)
		restarts(4)
		loses(4)
		e.until(awaits, func() { e.pass(1) })
		silence(4, true)
		untilUpgrade(func(u *v1alpha1.UpgradeState) bool { return !u.Frozen }, func() { e.pass(1) })
		e.pass(8)
		Expect(e.deletes()).To(ContainElements("X-3", "X-2"))
		silence(4, false)
		e.settle()
		expectUpgraded(5)
	})

	DescribeTable("does not leave the old leader out while it waits for the new member", func(pause bool) {
		e.running(3, replacing, pausing(pause))
		atTransfer()
		e.lead(e.pod(1))
		loses(2)
		e.until(awaits, func() { e.pass(1) })
		silence(2, true)
		e.writes = nil
		pauses()
		Expect(upgrade().TimedOut).To(BeEmpty())
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(2)}))
		Expect(e.deletes()).To(BeEmpty())
		silence(2, false)
		stuck = false
		e.settle()
		expectUpgraded(3)
	},
		Entry("with pauseOnFailure", true),
		Entry("without pauseOnFailure", false),
	)

	DescribeTable("lets the new member be scaled away after the timeout although an upgrade paused on it", func(pause, answers bool) {
		timedOut(5, 4, pause)
		e.edit(image)
		pauses()
		taken := e.deletes()
		e.scaleTo(4)
		e.while(func() bool { return e.get().Status.ScaleDown == nil }, e.reconcile)
		if answers {
			// It catches up while it is scaled away: the upgrade waits for that to end.
			e.keepsPeers = true
			silence(4, false)
			e.pass(3)
			Expect(e.step()).To(BeEmpty())
			Expect(e.get().Status.ScaleDown).NotTo(BeNil())
			Expect(e.deletes()).To(Equal(taken))
			e.keepsPeers = false
		}
		e.settle()
		expectUpgraded(4)
	},
		Entry("with pauseOnFailure", true, false),
		Entry("without pauseOnFailure", false, false),
		Entry("and the member catches up meanwhile", true, true),
	)

	DescribeTable("starts the new member on an image that changed during a backup", func(broken bool) {
		e.running(3, replacing)
		end := e.run()
		first := otherImage
		if broken {
			first = "arcadedata/arcadedb:broken"
		}
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = first })
		e.pass(1)
		loses(0)
		e.pass(2)
		end()
		e.down[0] = true
		e.now = e.now.Add(10 * time.Minute)
		e.until(awaits, e.reconcile)
		if !broken {
			delete(e.down, 0)
			e.settle()
			expectUpgraded(3)
			return
		}
		before := e.pods()
		p := e.createPod(e.sts(), 0)
		Expect(p.Spec.Containers[0].Image).To(Equal(first))
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}}}
		Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
		e.edit(image)
		e.while(func() bool { return e.pods()[e.pod(0)] != nil }, func() {
			e.reconcile()
			e.observeTemplate()
		})
		Expect(e.step()).To(Equal(awaits))
		for i := 1; i < 3; i++ {
			Expect(e.pods()[e.pod(i)].UID).To(Equal(before[e.pod(i)].UID))
		}
		delete(e.down, 0)
		e.settle()
		expectUpgraded(3)
	},
		Entry("which works", false),
		Entry("which is broken, and then fixed", true),
	)

	DescribeTable("keeps what it paused for while one look at the new member fails", func(look func()) {
		timedOut(3, 0, true)
		e.edit(image)
		pauses()
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(0)}))
		silence(0, false)
		look()
		if e.step() != "" {
			Expect(upgrade().PausedFor).To(Equal([]string{e.pod(0)}))
		}
		e.settle()
		expectUpgraded(3)
	},
		Entry("as the first call to the leader fails", func() { failsAt(1) }),
		Entry("as the second one fails", func() { failsAt(2) }),
		Entry("as the third one fails", func() { failsAt(3) }),
	)

	It("keeps what it paused for while the nodes cannot be read and another member may be lost", func() {
		e.running(5, replacing)
		pausedOnNew()
		// Not the one that the new volume is on.
		another := 0
		for e.get().Status.Leader == e.pod(another) || e.volumeNode(4) == e.node(another) {
			another++
		}
		e.lose(another)
		e.unreadable = nodeKind
		silence(4, false)
		for range 2 {
			e.reconcile()
			Expect(e.step()).To(Equal(awaits), "it is not looked at")
			Expect(upgrade().PausedFor).To(Equal([]string{e.pod(4)}))
		}
		e.unreadable = ""
		e.until("", e.tick)
		Expect(upgrade().Resumes).To(BeTrue())
		e.while(func() bool { return len(e.lost()) > 0 || e.step() != "" }, func() { e.pass(1) })
		e.settle()
		expectUpgraded(5)
	})

	DescribeTable("keeps an upgrade paused while the StatefulSet changes", func(atStep string, lost int, prepare func()) {
		e.running(5, patience)
		prepare()
		Expect(upgrade().Step).To(Equal(atStep))
		Expect(upgrade().PausedFor).To(BeEmpty())
		if lost >= 0 {
			loses(lost)
			e.pass(1)
		}
		taken := len(e.deletes())
		message := e.condition("Upgrading").Message
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		for range 2 {
			e.reconcile()
			sts := e.sts()
			Expect(sts.Status.ObservedGeneration).To(BeNumerically("<", sts.Generation))
			Expect(reason()).To(Equal("Paused"))
			Expect(e.condition("Upgrading").Message).To(Equal(message))
			e.expectDegraded("UpgradePaused")
			Expect(e.mayRun()).To(BeEmpty())
		}

		By("what it paused for is over")
		stuck = false
		if lost >= 0 {
			e.while(func() bool { return e.step() == "" }, func() { e.pass(1) })
			e.until("", e.tick)
		}
		e.pass(12)
		Expect(reason()).To(Equal("Paused"))
		Expect(upgrade().PausedFor).To(BeEmpty())
		Expect(e.deletes()).To(HaveLen(taken))
		Expect(strings.Count(e.events(), "UpgradeStepTimeout")).To(Equal(1))

		By("the annotation")
		e.annotate(resume)
		e.settle()
		expectUpgraded(5)
	},
		Entry("at TransferLeader", transfers, -1, pausedAtTransfer),
		Entry("at TransferLeader, with a lost member", transfers, 2, pausedAtTransfer),
		Entry("at WaitReady", waits, -1, pausedAtWaitReady),
		Entry("at WaitReady, with a lost member", waits, 0, pausedAtWaitReady),
	)

	It("keeps the wait of a paused upgrade for a run while the StatefulSet changes", func() {
		e.running(5, patience)
		pausedAtTransfer()
		end := e.run()
		e.annotate(resume)
		e.reconcile()
		Expect(reason()).To(Equal("WaitingForRun"))
		loses(2)
		e.pass(1)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		e.reconcile()
		Expect(reason()).To(Equal("WaitingForRun"))
		stuck = false
		e.pass(1)
		Expect(upgrade().Frozen).To(BeFalse())
		end()
		e.reconcile()
		Expect(e.get().Annotations).NotTo(HaveKey(resume), "used, and not left for a later pause")
		e.while(func() bool { return len(e.lost()) > 0 || e.step() != "" }, func() { e.pass(1) })
		e.settle()
		expectUpgraded(5)
	})

	DescribeTable("pauses for a new member that answers but is not known to be in the group", func(pause bool) {
		e.running(5, replacing, pausing(pause))
		awaitsNew()
		silence(4, false)
		e.fake.Lock()
		for _, m := range e.fake.Members {
			m.Peers = slices.DeleteFunc(slices.Clone(m.Peers), func(p arcade.Peer) bool { return p.ID == e.pod(4) })
		}
		e.fake.Unlock()
		look := func() {
			e.now = e.now.Add(time.Minute)
			e.reconcile()
		}
		look()
		start := upgrade().StartedAt
		e.writes = nil
		for !e.now.After(start.Add(9 * time.Minute)) {
			look()
			Expect(upgrade().StartedAt).To(Equal(start))
			Expect(reason()).NotTo(Equal("Paused"))
		}
		Expect(e.writes).To(BeEmpty())
		look()
		look()
		Expect(reason()).To(Equal("Paused"))
		Expect(upgrade().PausedFor).To(Equal([]string{e.pod(4)}))
		Expect(e.mayRun()).To(BeEmpty())
		e.writes = nil
		look()
		look()
		Expect(e.writes).To(BeEmpty())

		By("the leader lists it")
		e.kube()
		e.settle()
		expectUpgraded(5)
	},
		Entry("with pauseOnFailure", true),
		Entry("without pauseOnFailure", false),
	)
})
