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
	"errors"
	"slices"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/status"
)

// sevenMembers is a cluster of seven that is scaled to want, with those members not Ready.
func sevenMembers(want int32, down ...int32) *v1alpha1.ArcadeDBCluster {
	c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: "db", Annotations: map[string]string{AnnotationForceScaleDown: annotationOn}}}
	c.Spec.Replicas = want
	for i := range int32(7) {
		c.Status.Members = append(c.Status.Members, v1alpha1.MemberStatus{Pod: podName(c, i), Ready: !slices.Contains(down, i)})
	}
	return c
}

func TestLeavingMembers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		want     int32
		down     []int32
		unlisted []int32
		leaving  []int32
	}{
		{name: "all that go, down to the target", want: 3, down: []int32{3}, leaving: []int32{6, 5, 4, 3}},
		{name: "none below the target", want: 5, down: []int32{3}, leaving: []int32{6, 5}},
		{name: "one", want: 6, leaving: []int32{6}},
		{name: "no scale-down", want: 7},
		{name: "enough Ready for the first two removals only", want: 3, down: []int32{0, 3}, leaving: []int32{6, 5, 4}},
		{name: "enough listed for the first two removals only", want: 3, down: []int32{3}, unlisted: []int32{0}, leaving: []int32{6, 5, 4}},
		{name: "not enough for the first removal", want: 3, down: []int32{0, 3}, unlisted: []int32{1}, leaving: []int32{6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			c := sevenMembers(tc.want, tc.down...)
			unlisted, expected := map[string]bool{}, make([]string, 0, len(tc.leaving))
			for _, i := range tc.unlisted {
				unlisted[podName(c, i)] = true
			}
			for _, i := range tc.leaving {
				expected = append(expected, podName(c, i))
			}
			g.Expect(leavingMembers(c, 7, unlisted)).To(HaveExactElements(expected))
		})
	}
}

func TestLowestReadyBelow(t *testing.T) {
	g := NewWithT(t)
	c := sevenMembers(5, 1)
	unlisted := map[string]bool{podName(c, 0): true}
	g.Expect(lowestReadyBelow(c, 6, "", nil).Pod).To(Equal(podName(c, 0)))
	g.Expect(lowestReadyBelow(c, 6, "", unlisted).Pod).To(Equal(podName(c, 2)))
	g.Expect(lowestReadyBelow(c, 6, podName(c, 2), unlisted).Pod).To(Equal(podName(c, 3)))
	g.Expect(lowestReadyBelow(c, 1, "", unlisted)).To(BeNil())
}

// An old answer must not go on counting, as it could start a replacement, which deletes claims.
func TestNoteUnlistedForgetsWithoutAnAnswer(t *testing.T) {
	c := sevenMembers(5)
	c.Status.Leader = podName(c, 0)
	// answer is what the leader says, with the peers that it lists.
	answer := func(change func(o *status.Observation), listed ...int32) []status.Observation {
		o := status.Observation{Member: &arcade.Member{IsLeader: true}}
		o.Pod.Name = c.Status.Leader
		for _, i := range listed {
			o.Member.Peers = append(o.Member.Peers, arcade.Peer{ID: podName(c, i)})
		}
		if change != nil {
			change(&o)
		}
		return []status.Observation{o}
	}
	for _, tc := range []struct {
		name string
		obs  []status.Observation
	}{
		{name: "the leader was not observed"},
		{name: "the leader does not answer", obs: answer(func(o *status.Observation) { o.Member, o.Err = nil, errors.New("no answer") })},
		{name: "it does not lead any more", obs: answer(func(o *status.Observation) { o.Member.IsLeader = false }, 0, 2, 3, 4, 5, 6)},
		{name: "it does not list itself", obs: answer(nil, 2, 3, 4, 5, 6)},
		{name: "it lists all", obs: answer(nil, 0, 1, 2, 3, 4, 5, 6)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			r := &ArcadeDBClusterReconciler{}
			r.noteUnlisted(c, answer(nil, 0, 2, 3, 4, 5, 6))
			g.Expect(r.unlistedIn(c)).To(Equal(map[string]bool{podName(c, 1): true}))
			r.noteUnlisted(c, tc.obs)
			g.Expect(r.unlistedIn(c)).To(BeEmpty())
		})
	}
}
