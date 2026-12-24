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

// Package replacement decides whether a member lost its volume with its node, and may be replaced.
package replacement

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// nameField is the only field of a node that a volume can ask for.
const nameField = "metadata.name"

// ParseNodeKeys reads the flag --node-keys, a comma-separated list. A key that ends in /zone or /region is an error.
func ParseNodeKeys(flag string) ([]string, error) {
	var keys []string
	for key := range strings.SplitSeq(flag, ",") {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		// A zone that has no node for a while would make its volumes look lost.
		if strings.HasSuffix(key, "/zone") || strings.HasSuffix(key, "/region") {
			return nil, fmt.Errorf("node key %s names a zone or a region, not a node", key)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// Loss is what is known about the volume of a member.
type Loss struct {
	Lost          bool
	Node, NodeKey string // the first value the volume asks for, and its key; NodeKey "metadata.name" for a field
	// Unknown says why it cannot be known, for a node key that two nodes share or that no node has. It is empty when
	// the answer is certain, also when such a key was left out on the way to it.
	Unknown string
}

// Judge says whether the volume of the claim was on a node that is gone. keys are the configured ones.
// The answer leads to the deletion of the claim, so whatever is not certain is not lost.
func Judge(claim *corev1.PersistentVolumeClaim, volume *corev1.PersistentVolume,
	nodes []metav1.PartialObjectMetadata, keys []string) Loss {
	// A cluster without any node cannot run the operator: such a list is wrong.
	if !boundTo(claim, volume) || len(nodes) == 0 {
		return Loss{}
	}
	affinity := volume.Spec.NodeAffinity
	if affinity == nil || affinity.Required == nil {
		return Loss{}
	}
	keys = append([]string{corev1.LabelHostname}, keys...)

	var loss Loss
	var unknown string
	// The terms are alternatives: each one has to name a node, and none of these nodes may exist.
	for _, term := range affinity.Required.NodeSelectorTerms {
		gone, doubt := judgeTerm(term, nodes, keys)
		switch {
		case doubt != "":
			unknown = doubt
		case gone == nil:
			// The volume can be used: on a node that exists, or without one particular node.
			return Loss{}
		case !loss.Lost:
			loss = Loss{Lost: true, Node: gone.Values[0], NodeKey: gone.Key}
		}
	}
	if unknown != "" {
		return Loss{Unknown: unknown}
	}
	return loss
}

// boundTo says whether the claim and the volume are bound to each other. Otherwise the volume proves nothing about
// the member.
func boundTo(claim *corev1.PersistentVolumeClaim, volume *corev1.PersistentVolume) bool {
	return claim != nil && volume != nil && claim.DeletionTimestamp == nil && claim.Status.Phase == corev1.ClaimBound &&
		claim.Spec.VolumeName != "" && claim.Spec.VolumeName == volume.Name &&
		claim.UID != "" && volume.Spec.ClaimRef != nil && volume.Spec.ClaimRef.UID == claim.UID
}

// judgeTerm gives the requirement that proves the node of the term gone, or why that cannot be known. With neither,
// the volume can be used.
func judgeTerm(term corev1.NodeSelectorTerm, nodes []metav1.PartialObjectMetadata,
	keys []string) (gone *corev1.NodeSelectorRequirement, doubt string) {
	// against is evidence that the node exists, from a key that cannot prove anything.
	var against string
	// One node that any requirement of the term asks for is enough to keep the volume, also when the others do not
	// fit it: it may still be the node with the data.
	for _, r := range naming(term, keys) {
		// A node with the name asked for may not have the label yet: a driver adds it only once it has registered.
		if slices.ContainsFunc(nodes, func(n metav1.PartialObjectMetadata) bool { return slices.Contains(r.Values, n.Name) }) {
			return nil, ""
		}
		if r.Key == nameField {
			gone = cmp.Or(gone, &r)
			continue
		}
		labelled, matches, shared := label(nodes, r)
		switch {
		case shared:
			doubt = "two nodes have the same value of the node key " + r.Key
			if matches {
				against = doubt
			}
		case !labelled:
			doubt = "no node has the node key " + r.Key
		case matches:
			return nil, ""
		default:
			gone = cmp.Or(gone, &r)
		}
	}
	switch {
	case against != "":
		return nil, against
	case gone != nil:
		return gone, ""
	}
	return nil, doubt
}

// naming gives the requirements of the term that ask for a node by a node key or by its name.
func naming(term corev1.NodeSelectorTerm, keys []string) []corev1.NodeSelectorRequirement {
	in := func(r corev1.NodeSelectorRequirement) bool {
		return r.Operator == corev1.NodeSelectorOpIn && len(r.Values) > 0
	}
	var named []corev1.NodeSelectorRequirement
	for _, r := range term.MatchExpressions {
		if in(r) && slices.Contains(keys, r.Key) {
			named = append(named, r)
		}
	}
	for _, r := range term.MatchFields {
		if in(r) && r.Key == nameField {
			named = append(named, r)
		}
	}
	return named
}

// label says what the nodes have under the key of the requirement: whether any node has the label, whether one has a
// value asked for, and whether two have the same value, which then does not name a node.
func label(nodes []metav1.PartialObjectMetadata, r corev1.NodeSelectorRequirement) (labelled, matches, shared bool) {
	seen := map[string]bool{}
	for _, node := range nodes {
		value, ok := node.Labels[r.Key]
		if !ok {
			continue
		}
		labelled = true
		matches = matches || slices.Contains(r.Values, value)
		shared = shared || seen[value]
		seen[value] = true
	}
	return labelled, matches, shared
}
