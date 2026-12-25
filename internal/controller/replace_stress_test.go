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
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

// Everything that acts on members at once, with an operator that stops after each write, or loses writes. The specs do not say in
// which order things happen, only what must never happen and how it ends.
var _ = Describe("Node replacement under stress", func() {
	var (
		e *replaceEnv
		// broken are the deletions that must never happen.
		broken []string
	)

	// guardClaim: the peer is out of the Raft group, the node is gone, and the grace period is over.
	guardClaim := func(what, name string) {
		GinkgoHelper()
		pod := strings.TrimPrefix(name, "data-")
		e.fake.Lock()
		for leader, m := range e.fake.Members {
			if m.IsLeader && slices.ContainsFunc(m.Peers, func(p arcade.Peer) bool { return p.ID == pod && !p.Removed }) {
				broken = append(broken, fmt.Sprintf("%s while the leader %s lists it", what, leader))
			}
		}
		e.fake.Unlock()
		if on := e.volumeNode(int(ordinalOf(pod))); on != "" {
			broken = append(broken, fmt.Sprintf("%s while its node %s exists", what, on))
		}
		c := e.get()
		at := slices.IndexFunc(c.Status.LostMembers, func(m v1alpha1.LostMember) bool { return m.Pod == pod })
		if at < 0 || e.now.Before(c.Status.LostMembers[at].Since.Add(c.Spec.NodeReplacement.GracePeriod.Duration)) {
			broken = append(broken, what+" before the end of the grace period")
		}
	}
	// guardPod: without a Ready pod, the others are still a majority. Only a full restart stops them all.
	guardPod := func(what, name string) {
		GinkgoHelper()
		runs := func(p *corev1.Pod) bool { return p != nil && podIsReady(p) && p.DeletionTimestamp.IsZero() }
		pods := e.pods()
		if !runs(pods[name]) || e.get().Status.FullRestart != nil {
			return
		}
		others := 0
		for other, p := range pods {
			if other != name && ordinalOf(other) < int32(e.replicas()) && runs(p) {
				others++
			}
		}
		if others < e.replicas()/2+1 {
			broken = append(broken, fmt.Sprintf("%s with %d other Ready pods of %d", what, others, e.replicas()))
		}
	}

	BeforeEach(func() {
		e, broken = newReplaceEnv(), nil
		e.before = func(what string) {
			if name, ok := strings.CutPrefix(what, "delete "+claimKind+" "); ok {
				guardClaim(what, strings.ReplaceAll(name, "X", e.name))
			} else if name, ok := strings.CutPrefix(what, "delete Pod "); ok {
				guardPod(what, strings.ReplaceAll(name, "X", e.name))
			}
		}
	})

	image := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage }

	// quiet reports whether nothing is recorded any more, and all the members run.
	quiet := func(members int, image string) bool {
		GinkgoHelper()
		st, pods := e.get().Status, e.pods()
		if st.Upgrade != nil || st.NodeReplacement != nil || len(st.LostMembers) > 0 || st.ScaleDown != nil || st.FullRestart != nil ||
			st.SecurityRoll != nil || st.LastCompletedImage != image || e.replicas() != members || len(pods) != members {
			return false
		}
		for _, p := range pods {
			if p.Spec.Containers[0].Image != image || !podIsReady(p) {
				return false
			}
		}
		return true
	}
	// endsWell goes on until all is over, and replaced are the members whose claim was deleted, each once.
	endsWell := func(members int, image string, replaced ...int) {
		GinkgoHelper()
		for i := 0; i < 600 && !quiet(members, image); i++ {
			e.now = e.now.Add(20 * time.Second)
			e.tick()
		}
		Expect(broken).To(BeEmpty())
		Expect(quiet(members, image)).To(BeTrue(), "%+v, %d replicas, done %v", e.get().Status, e.replicas(), e.done)
		e.stopAfterWrite, e.loseWrites = false, false
		e.settle()
		Expect(broken).To(BeEmpty())
		var claims []string
		for _, d := range e.done {
			if name, ok := strings.CutPrefix(d, "delete "+claimKind+" "); ok {
				claims = append(claims, name)
			}
		}
		expected := make([]string, 0, len(replaced))
		for _, i := range replaced {
			expected = append(expected, fmt.Sprintf("data-X-%d", i))
		}
		Expect(claims).To(ConsistOf(expected), "%v", e.done)
		e.expectDegraded("AsExpected")
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
		Expect(e.mayRun()).To(BeEmpty())
	}

	DescribeTable("ends well with an upgrade, a scale-down and two of five members lost", func(stop, lose bool, to int) {
		e.running(5, replacing)
		e.edit(image)
		e.tick()
		e.tick()
		e.loseNode(0)
		e.loseNode(1)
		e.kube()
		e.scaleTo(int32(to))
		e.stopAfterWrite, e.loseWrites = stop, lose
		endsWell(to, otherImage, 0, 1)
	},
		Entry("down to four, with a stop at every write", true, false, 4),
		Entry("down to four, with lost writes", false, true, 4),
		Entry("down to three, with a stop at every write", true, false, 3),
	)

	DescribeTable("ends well with a scale-down and two of five members lost, with a stop at every write", func(to, first, second int, replaced ...int) {
		e.running(5, replacing)
		e.loseNode(first)
		e.loseNode(second)
		e.kube()
		e.scaleTo(int32(to))
		e.stopAfterWrite = true
		endsWell(to, testImage, replaced...)
	},
		Entry("two that stay", 3, 0, 1, 0, 1),
		// Member 3 is not the next one that the scale-down removes, so it is replaced before.
		Entry("one that stays and one that goes later", 3, 0, 3, 0, 3),
		Entry("the two that go", 3, 3, 4),
		Entry("one that stays and the last", 4, 1, 4, 1),
	)

	DescribeTable("ends well with a new image, resources and token and one of three members lost, with TLS", func(stop bool) {
		e.running(3, replacing, e.withTLS)
		e.loseNode(0)
		e.kube()
		e.tick()
		e.setSecret(e.name+"-token", map[string][]byte{tokenKey: []byte(strings.Repeat("n", 40))})
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			image(c)
			c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("123m")}
			c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{SecretName: e.name + "-token"}
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.stopAfterWrite = stop
		endsWell(3, otherImage, 0)
	},
		Entry("at once", false),
		Entry("with a stop at every write", true),
	)
})
