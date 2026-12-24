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

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	hostname = "kubernetes.io/hostname"
	topolvm  = "topology.topolvm.io/node"
	zone     = "topology.kubernetes.io/zone"
	goneNode = "worker-2"
)

// node has its name as hostname, and the given labels as pairs of key and value.
func node(name string, labels ...string) metav1.PartialObjectMetadata {
	n := metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{hostname: name}}}
	for i := 0; i < len(labels); i += 2 {
		n.Labels[labels[i]] = labels[i+1]
	}
	return n
}

func in(key string, values ...string) corev1.NodeSelectorRequirement {
	return corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpIn, Values: values}
}

func notIn(key string, values ...string) corev1.NodeSelectorRequirement {
	return corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpNotIn, Values: values}
}

func term(requirements ...corev1.NodeSelectorRequirement) corev1.NodeSelectorTerm {
	return corev1.NodeSelectorTerm{MatchExpressions: requirements}
}

func field(requirement corev1.NodeSelectorRequirement) corev1.NodeSelectorTerm {
	return corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{requirement}}
}

func TestJudge(t *testing.T) {
	nodes := []metav1.PartialObjectMetadata{
		node("worker-1", zone, "a", topolvm, "worker-1"),
		node("worker-3", zone, "a", topolvm, "worker-3"),
	}
	with := func(more ...metav1.PartialObjectMetadata) []metav1.PartialObjectMetadata {
		return append(append([]metav1.PartialObjectMetadata{}, nodes...), more...)
	}
	gone := Loss{Lost: true, Node: goneNode, NodeKey: hostname}
	shared := func(key string) Loss {
		return Loss{Unknown: "two nodes have the same value of the node key " + key}
	}
	onGone := []corev1.NodeSelectorTerm{term(in(hostname, goneNode))}
	absent := func(key string) Loss {
		return Loss{Unknown: "no node has the node key " + key}
	}
	// twoWithX share a value of the key that is not the name of a node.
	twoWithX := with(node("worker-4", topolvm, "x"), node("worker-5", topolvm, "x"))
	bare := []metav1.PartialObjectMetadata{node("worker-1"), node("worker-3")}
	nameless := []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}}

	cases := []struct {
		name   string
		terms  []corev1.NodeSelectorTerm
		keys   []string
		nodes  []metav1.PartialObjectMetadata // nil: worker-1 and worker-3
		change func(*corev1.PersistentVolumeClaim, *corev1.PersistentVolume)
		want   Loss
	}{
		{name: "hostname without a node", terms: onGone, want: gone},
		{name: "name field without a node", terms: []corev1.NodeSelectorTerm{field(in("metadata.name", goneNode))},
			want: Loss{Lost: true, Node: goneNode, NodeKey: "metadata.name"}},
		{name: "configured key without a node", terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode))},
			keys: []string{topolvm}, want: Loss{Lost: true, Node: goneNode, NodeKey: topolvm}},
		{name: "two terms, both nodes gone",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), term(in(hostname, "worker-4"))}, want: gone},
		{name: "zone and hostname, hostname gone",
			terms: []corev1.NodeSelectorTerm{term(in(zone, "a"), in(hostname, goneNode))}, want: gone},
		{name: "several values, none has a node",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode, "worker-4"))}, want: gone},

		{name: "node exists", terms: []corev1.NodeSelectorTerm{term(in(hostname, "worker-1"))}},
		{name: "value of the key is not a node name and exists", terms: []corev1.NodeSelectorTerm{term(in(topolvm, "x"))},
			keys: []string{topolvm}, nodes: with(node("worker-4", topolvm, "x"))},
		{name: "node of the name field exists", terms: []corev1.NodeSelectorTerm{field(in("metadata.name", "worker-1"))}},
		{name: "one of several values has a node",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode, "worker-3"))}},
		{name: "one of two terms has its node",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), term(in(hostname, "worker-3"))}},
		{name: "node of one of two keys in a term exists",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, "worker-1"), in(topolvm, goneNode))}, keys: []string{topolvm}},
		{name: "zone only, zone without a node", terms: []corev1.NodeSelectorTerm{term(in(zone, "b"))}},
		{name: "unknown key only", terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode))}},
		{name: "one term with a node key and one without",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), term(in(zone, "a"))}},
		{name: "no affinity"},
		{name: "empty list of terms", terms: []corev1.NodeSelectorTerm{}},
		{name: "empty term", terms: []corev1.NodeSelectorTerm{{}}},
		{name: "empty term next to a gone node", terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), {}}},
		{name: "In without values", terms: []corev1.NodeSelectorTerm{term(in(hostname))}},
		{name: "NotIn on the hostname", terms: []corev1.NodeSelectorTerm{term(notIn(hostname, goneNode))}},
		{name: "NotIn on the name field", terms: []corev1.NodeSelectorTerm{field(notIn("metadata.name", goneNode))}},
		{name: "no nodes at all", terms: onGone, nodes: []metav1.PartialObjectMetadata{}},

		{name: "configured key with a shared value", terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode))},
			keys: []string{topolvm}, nodes: with(node("worker-4", topolvm, "worker-1")), want: shared(topolvm)},
		{name: "two nodes share the hostname", terms: onGone,
			nodes: with(node("worker-4", hostname, "worker-1")), want: shared(hostname)},
		{name: "shared key next to the hostname",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode), in(hostname, goneNode))},
			keys:  []string{topolvm}, nodes: with(node("worker-4", topolvm, "worker-1")), want: gone},
		{name: "shared key, but the node of another term exists",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode)), term(in(hostname, "worker-1"))},
			keys:  []string{topolvm}, nodes: with(node("worker-4", topolvm, "worker-1"))},
		{name: "shared key, but another term names no node",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode)), term(in(zone, "a"))},
			keys:  []string{topolvm}, nodes: with(node("worker-4", topolvm, "worker-1"))},

		{name: "shared key with a node, hostname gone",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, "x"), in(hostname, goneNode))},
			keys:  []string{topolvm}, nodes: twoWithX, want: shared(topolvm)},
		{name: "shared key with a node, name field gone",
			terms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{in(topolvm, "x")},
				MatchFields:      []corev1.NodeSelectorRequirement{in("metadata.name", goneNode)},
			}},
			keys: []string{topolvm}, nodes: twoWithX, want: shared(topolvm)},
		{name: "shared key with a node in the second term, first gone",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), term(in(topolvm, "x"), in(hostname, goneNode))},
			keys:  []string{topolvm}, nodes: twoWithX, want: shared(topolvm)},
		{name: "one term gone, then one with only a shared key",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode)), term(in(topolvm, goneNode))},
			keys:  []string{topolvm}, nodes: twoWithX, want: shared(topolvm)},
		{name: "one term with only a shared key, then one gone",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode)), term(in(hostname, goneNode))},
			keys:  []string{topolvm}, nodes: twoWithX, want: shared(topolvm)},
		{name: "shared key whose value is the name of a node",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, "worker-3"))},
			keys:  []string{topolvm}, nodes: with(node("worker-4", topolvm, "worker-3"))},

		{name: "node without the label, hostname and key",
			terms: []corev1.NodeSelectorTerm{term(in(hostname, goneNode), in(topolvm, goneNode))},
			keys:  []string{topolvm}, nodes: with(node(goneNode))},
		{name: "node without the label of the key",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode))}, keys: []string{topolvm}, nodes: with(node(goneNode))},
		{name: "node without the hostname label", terms: []corev1.NodeSelectorTerm{term(in(hostname, "worker-1"))},
			nodes: nameless},
		{name: "no node has the key", terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode))},
			keys: []string{topolvm}, nodes: bare, want: absent(topolvm)},
		{name: "no node has the hostname label", terms: onGone, nodes: nameless, want: absent(hostname)},
		{name: "key that no node has, next to the hostname",
			terms: []corev1.NodeSelectorTerm{term(in(topolvm, goneNode), in(hostname, goneNode))},
			keys:  []string{topolvm}, nodes: bare, want: gone},

		{name: "claim is pending", terms: onGone, change: func(c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			c.Status.Phase = corev1.ClaimPending
		}},
		{name: "claim has lost its volume", terms: onGone, change: func(c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			c.Status.Phase = corev1.ClaimLost
		}},
		{name: "claim is being deleted", terms: onGone, change: func(c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			c.DeletionTimestamp = &metav1.Time{}
		}},
		{name: "claim names no volume", terms: onGone, change: func(c *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			c.Spec.VolumeName, v.Name = "", ""
		}},
		{name: "another volume than the claim names", terms: onGone, change: func(_ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Name = "pvc-2"
		}},
		{name: "volume is bound to nothing", terms: onGone, change: func(_ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Spec.ClaimRef = nil
		}},
		{name: "volume is bound to another claim", terms: onGone, change: func(_ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Spec.ClaimRef.UID = "other"
		}},
		{name: "no uids to compare", terms: onGone, change: func(c *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			c.UID, v.Spec.ClaimRef.UID = "", ""
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "data-db-1", UID: "claim"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pvc-1"},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			volume := &corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-1"},
				Spec:       corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{UID: "claim"}},
			}
			if tc.terms != nil {
				volume.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: tc.terms}}
			}
			if tc.change != nil {
				tc.change(claim, volume)
			}
			if tc.nodes == nil {
				tc.nodes = nodes
			}
			NewWithT(t).Expect(Judge(claim, volume, tc.nodes, tc.keys)).To(Equal(tc.want))
		})
	}
}

func TestJudgeWithoutClaimOrVolume(t *testing.T) {
	g := NewWithT(t)
	g.Expect(Judge(nil, &corev1.PersistentVolume{}, nil, nil)).To(Equal(Loss{}))
	g.Expect(Judge(&corev1.PersistentVolumeClaim{}, nil, nil, nil)).To(Equal(Loss{}))
}

func TestParseNodeKeys(t *testing.T) {
	g := NewWithT(t)
	g.Expect(ParseNodeKeys("")).To(BeEmpty())
	g.Expect(ParseNodeKeys(" a/b , c ")).To(Equal([]string{"a/b", "c"}))
	g.Expect(ParseNodeKeys("a/b,,")).To(Equal([]string{"a/b"}))

	for _, key := range []string{
		"topology.kubernetes.io/zone",
		"failure-domain.beta.kubernetes.io/region",
		"topology.ebs.csi.aws.com/zone",
		"topology.gke.io/zone",
	} {
		_, err := ParseNodeKeys("a/b, " + key)
		g.Expect(err).To(MatchError(ContainSubstring(key)))
	}
}
