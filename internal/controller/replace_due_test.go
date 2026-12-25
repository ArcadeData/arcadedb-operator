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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

var _ = Describe("Node replacement that is due", func() {
	const (
		removes = "RemovePeer"
		awaits  = "WaitForMember"
	)
	var e *replaceEnv
	BeforeEach(func() { e = newReplaceEnv() })

	refOf := func(b *v1alpha1.ArcadeDBBackup) v1alpha1.RunRef {
		return v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
	}
	claims := func(ref v1alpha1.RunRef) bool {
		GinkgoHelper()
		ok, err := e.runs().claimRun(ctx, e.get(), ref)
		Expect(err).NotTo(HaveOccurred())
		return ok
	}
	// due are the members whose replacement is recorded as due.
	due := func() (pods []string) {
		GinkgoHelper()
		for _, m := range e.lost() {
			if m.Due {
				pods = append(pods, m.Pod)
			}
		}
		return pods
	}
	// changeToken asks for another token, which needs a full restart that nobody allows.
	changeToken := func() {
		GinkgoHelper()
		e.setSecret(e.name+"-token", map[string][]byte{tokenKey: []byte(strings.Repeat("n", 40))})
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{SecretName: e.name + "-token"}
		})
	}
	const annotation = "arcadedb.com/allow-full-restart"
	// expectReplacing checks Progressing, and that it still says what the token waits for.
	expectReplacing := func(token bool) {
		GinkgoHelper()
		prog := e.condition("Progressing")
		Expect(prog.Reason).To(Equal("ReplacingMember"), prog.Message)
		Expect(prog.Status).To(Equal(metav1.ConditionTrue))
		if token {
			Expect(prog.Message).To(And(ContainSubstring("RestartRequired: "), ContainSubstring(annotation)))
			Expect(strings.Count(prog.Message, "RestartRequired: ")).To(Equal(1))
		}
	}
	warnings := func() int { return strings.Count(e.events(), "Warning RestartRequired ") }

	// holdsBack lets a second run try to claim the cluster from the time the replacement is due until it is over.
	holdsBack := func(lost, grace int, token bool, change func()) {
		GinkgoHelper()
		first, second := refOf(e.backup("first", v1alpha1.PhaseRunning)), refOf(e.backup("second", v1alpha1.PhasePending))
		Expect(claims(first)).To(BeTrue())
		e.pass(grace)
		change()
		e.pass(3)
		Expect(e.step()).To(BeEmpty())

		By("the end of the first run")
		Expect(e.runs().releaseRun(ctx, e.get(), first)).To(Succeed())
		Expect(claims(second)).To(BeFalse())
		expectReplacing(token)
		Expect(due()).To(Equal([]string{e.pod(lost)}))

		By("the replacement")
		e.until(removes, e.reconcile)
		Expect(due()).To(BeEmpty())
		for e.reconcile(); e.step() != ""; e.tick() {
			expectReplacing(token)
			Expect(claims(second)).To(BeFalse())
		}
		Expect(e.events()).To(ContainSubstring("MemberReplaced"))

		By("the second run")
		e.settle()
		Expect(claims(second)).To(BeTrue())
	}

	DescribeTable("goes ahead of a queued run while a change of the token waits", func(before bool) {
		e.running(3, replacing)
		if before {
			changeToken()
			e.pass(1)
			Expect(e.condition("Progressing").Reason).To(Equal("RestartRequired"))
		}
		e.lose(0)
		holdsBack(0, 12, true, func() {
			if !before {
				changeToken()
			}
		})
		Expect(e.condition("Progressing").Reason).To(Equal("RestartRequired"))
		Expect(warnings()).To(Equal(1), e.events())
	},
		Entry("that was there before", true),
		Entry("that comes while the replacement is due", false),
	)

	It("goes ahead of a queued run while an upgrade is paused and a scale waits for it", func() {
		e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = 20 * time.Minute })
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.while(func() bool { return e.get().Status.Upgrade == nil }, e.tick)
		e.while(func() bool { return len(e.deletes()) == 0 }, e.reconcile)
		Expect(e.deletes()).To(Equal([]string{"X-2"}))
		e.loseNode(2)
		e.kube()
		e.while(func() bool { return e.condition("Upgrading").Reason != reasonPaused }, func() { e.pass(1) })
		e.returnNode(3)
		holdsBack(2, 20, false, func() { e.scaleTo(4) })
		Expect(e.replicas()).To(Equal(4))
	})

	It("keeps the reason while a finished scale-down leaves nothing more to remove", func() {
		e.running(3, replacing)
		e.lose(0)
		e.run()
		e.pass(12)
		e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) { st.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 3} })
		e.reconcile()
		Expect(e.get().Status.ScaleDown).To(BeNil())
		expectReplacing(false)
	})

	It("says what a change of the token waits for only once, also next to a replacement that takes too long", func() {
		e.running(3, replacing)
		changeToken()
		e.lose(0)
		e.silent[0] = true
		e.until(awaits, func() { e.pass(1) })
		e.kube()
		e.while(func() bool { return !e.get().Status.NodeReplacement.TimedOut }, func() { e.pass(1) })
		e.pass(3)
		Expect(e.condition("Progressing").Reason).To(Equal("RestartRequired"))
		Expect(e.mayRun()).To(BeEmpty())
		delete(e.silent, 0)
		e.until("", e.tick)
		e.settle()
		Expect(e.condition("Progressing").Reason).To(Equal("RestartRequired"))
		Expect(warnings()).To(Equal(1), e.events())
	})

	It("takes the token out of Progressing when nothing of it waits any more", func() {
		e.running(3, replacing)
		e.lose(0)
		e.run()
		e.pass(12)
		changeToken()
		e.pass(1)
		expectReplacing(true)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ClusterToken = nil })
		e.pass(1)
		expectReplacing(false)
		Expect(e.condition("Progressing").Message).NotTo(ContainSubstring("RestartRequired"))
	})

	DescribeTable("holds no run back any more", func(change func(), waits string) {
		e.running(5, replacing)
		e.lose(2)
		end := e.run()
		e.pass(12)
		Expect(due()).To(Equal([]string{e.pod(2)}))
		change()
		e.reconcile()
		Expect(due()).To(BeEmpty())
		end()
		Expect(e.mayRun()).To(Equal(waits))
	},
		Entry("once the node is back", func() {
			e.returnNode(2)
			e.kube()
		}, ""),
		Entry("once it is turned off", func() { e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.Enabled = false }) }, ""),
		Entry("once the grace period is longer", func() {
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = time.Hour })
		}, ""),
		Entry("without a majority", func() {
			e.silent[3], e.silent[4] = true, true
			e.kube()
		}, ""),
		Entry("while the nodes cannot be read", func() { e.unreadable = nodeKind }, ""),
		Entry("during a full restart, which holds them back itself", func() {
			e.setStatus(func(st *v1alpha1.ArcadeDBClusterStatus) {
				st.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting,
					Revision: e.sts().Status.UpdateRevision, StartedAt: metav1.NewTime(e.now)}
			})
		}, "WaitingForFullRestart"),
	)

	It("moves to a member with a lower ordinal that is lost later", func() {
		e.running(5, replacing)
		e.lose(2)
		e.run()
		e.pass(12)
		e.loseNode(0)
		e.kube()
		e.reconcile()
		Expect(due()).To(BeEmpty(), "the grace period of the next one runs")
		e.pass(11)
		Expect(due()).To(Equal([]string{e.pod(0)}))
	})

	It("holds no run back for ever when the reconcile fails before the end", func() {
		e.running(3, replacing)
		e.lose(0)
		end := e.run()
		e.pass(12)
		Expect(due()).To(HaveLen(1))
		end()
		e.returnNode(0)
		e.kube()
		e.r.Client = interceptor.NewClient(e.r.Client.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Service); ok {
					return errors.New("no Service")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(err).To(MatchError(ContainSubstring("no Service")))
		Expect(e.mayRun()).To(BeEmpty())
	})
})
