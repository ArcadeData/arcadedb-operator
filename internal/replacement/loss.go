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
	Unknown       string // why it cannot be known, for a configured key that two nodes share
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
		named, shared := naming(term, nodes, keys)
		if len(named) == 0 {
			if shared == "" {
				// The volume can be used without one particular node.
				return Loss{}
			}
			unknown = "two nodes have the same value of the node key " + shared
			continue
		}
		// One node that any requirement of the term asks for is enough to keep the volume, also when the others
		// do not fit it: it may still be the node with the data.
		if slices.ContainsFunc(named, func(r corev1.NodeSelectorRequirement) bool { return anyNode(nodes, r) }) {
			return Loss{}
		}
		if !loss.Lost {
			loss = Loss{Lost: true, Node: named[0].Values[0], NodeKey: named[0].Key}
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

// naming gives the requirements of the term that name a node. shared is a key of the term that was left out, as two
// nodes have the same value of it.
func naming(term corev1.NodeSelectorTerm, nodes []metav1.PartialObjectMetadata,
	keys []string) (named []corev1.NodeSelectorRequirement, shared string) {
	in := func(r corev1.NodeSelectorRequirement) bool {
		return r.Operator == corev1.NodeSelectorOpIn && len(r.Values) > 0
	}
	for _, r := range term.MatchExpressions {
		switch {
		case !in(r) || !slices.Contains(keys, r.Key):
		case twoShare(nodes, r.Key):
			shared = r.Key
		default:
			named = append(named, r)
		}
	}
	for _, r := range term.MatchFields {
		if in(r) && r.Key == nameField {
			named = append(named, r)
		}
	}
	return named, shared
}

// anyNode says whether a node has one of the values that the requirement asks for.
func anyNode(nodes []metav1.PartialObjectMetadata, r corev1.NodeSelectorRequirement) bool {
	return slices.ContainsFunc(nodes, func(node metav1.PartialObjectMetadata) bool {
		value, ok := node.Labels[r.Key]
		if r.Key == nameField {
			value, ok = node.Name, true
		}
		return ok && slices.Contains(r.Values, value)
	})
}

// twoShare says whether two nodes have the same value of the label, which then does not name a node.
func twoShare(nodes []metav1.PartialObjectMetadata, key string) bool {
	seen := map[string]bool{}
	for _, node := range nodes {
		value, ok := node.Labels[key]
		if ok && seen[value] {
			return true
		}
		seen[value] = seen[value] || ok
	}
	return false
}
