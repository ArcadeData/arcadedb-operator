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

// Package status folds pod state and ArcadeDB answers into the cluster status.
package status

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

// Observation is what the reconciler learned about one pod of the StatefulSet.
type Observation struct {
	Pod    corev1.Pod
	Member *arcade.Member
	Err    error
}

func (o Observation) answered() bool { return o.Member != nil && o.Err == nil }

// Compute builds the status from the observations. It owns the Available and
// QuorumLost conditions; everything else is copied from c.Status.
func Compute(c *v1alpha1.ArcadeDBCluster, obs []Observation, now time.Time) v1alpha1.ArcadeDBClusterStatus {
	sorted := make([]Observation, len(obs))
	copy(sorted, obs)
	slices.SortStableFunc(sorted, func(a, b Observation) int { return cmp.Compare(ordinal(a.Pod.Name), ordinal(b.Pod.Name)) })

	st := v1alpha1.ArcadeDBClusterStatus{
		ObservedGeneration: c.Status.ObservedGeneration,
		InitialPeers:       c.Status.InitialPeers,
		ScaleDown:          c.Status.ScaleDown,
		Upgrade:            c.Status.Upgrade,
		Conditions:         append([]metav1.Condition(nil), c.Status.Conditions...),
	}

	ready := 0
	for _, o := range sorted {
		m := v1alpha1.MemberStatus{Pod: o.Pod.Name, Version: podVersion(o.Pod)}
		if o.Member != nil {
			m.PeerID = o.Member.PeerID
			m.Capabilities = o.Member.Capabilities
			m.AppliedIndex = o.Member.AppliedIndex
			m.Lag = max(0, o.Member.LeaderCommitIndex-o.Member.AppliedIndex)
		}
		m.Ready = podReady(o.Pod) && o.answered()
		if m.Ready {
			ready++
		}
		st.Members = append(st.Members, m)
	}
	st.Leader = leader(sorted)

	total := len(sorted)
	majority := total/2 + 1
	var available, quorumLost metav1.Condition
	switch {
	case total == 0:
		available = metav1.Condition{Status: metav1.ConditionFalse, Reason: "NoMembers", Message: "no members exist yet"}
		quorumLost = metav1.Condition{Status: metav1.ConditionFalse, Reason: "NoMembers", Message: "no members exist yet"}
		st.Phase = "Pending"
	case st.Leader == "":
		msg := fmt.Sprintf("no leader known; %d of %d members ready", ready, total)
		available = metav1.Condition{Status: metav1.ConditionFalse, Reason: "NoLeader", Message: msg}
		quorumLost = metav1.Condition{Status: metav1.ConditionTrue, Reason: "NoLeader", Message: msg}
		st.Phase = "QuorumLost"
	case ready < majority:
		msg := fmt.Sprintf("%d of %d members ready, majority is %d", ready, total, majority)
		available = metav1.Condition{Status: metav1.ConditionFalse, Reason: "MajorityUnreachable", Message: msg}
		quorumLost = metav1.Condition{Status: metav1.ConditionTrue, Reason: "MajorityUnreachable", Message: msg}
		st.Phase = "QuorumLost"
	default:
		msg := fmt.Sprintf("leader %s; %d of %d members ready", st.Leader, ready, total)
		available = metav1.Condition{Status: metav1.ConditionTrue, Reason: "LeaderElected", Message: msg}
		quorumLost = metav1.Condition{Status: metav1.ConditionFalse, Reason: "LeaderElected", Message: msg}
		st.Phase = "Running"
	}
	available.Type, quorumLost.Type = v1alpha1.ConditionAvailable, v1alpha1.ConditionQuorumLost
	available.LastTransitionTime = metav1.NewTime(now)
	quorumLost.LastTransitionTime = metav1.NewTime(now)
	meta.SetStatusCondition(&st.Conditions, available)
	meta.SetStatusCondition(&st.Conditions, quorumLost)
	return st
}

// leader returns the pod that leads: the one claiming leadership, else the one
// the answering members agree on by peer ID.
func leader(obs []Observation) string {
	for _, o := range obs {
		if o.answered() && o.Member.IsLeader {
			return o.Pod.Name
		}
	}
	agreed := ""
	for _, o := range obs {
		if !o.answered() || o.Member.LeaderID == "" {
			continue
		}
		if agreed != "" && agreed != o.Member.LeaderID {
			return ""
		}
		agreed = o.Member.LeaderID
	}
	if agreed == "" {
		return ""
	}
	for _, o := range obs {
		if o.Member != nil && o.Member.PeerID == agreed {
			return o.Pod.Name
		}
	}
	return ""
}

func podReady(p corev1.Pod) bool {
	for _, cd := range p.Status.Conditions {
		if cd.Type == corev1.PodReady {
			return cd.Status == corev1.ConditionTrue
		}
	}
	return false
}

func podVersion(p corev1.Pod) string {
	for _, ct := range p.Spec.Containers {
		if ct.Name == resources.ContainerName {
			return imageVersion(ct.Image)
		}
	}
	return ""
}

// imageVersion returns the digest of a digest-pinned image, else the tag, else "latest".
func imageVersion(image string) string {
	if _, digest, ok := strings.Cut(image, "@"); ok {
		return digest
	}
	last := image[strings.LastIndex(image, "/")+1:]
	if _, tag, ok := strings.Cut(last, ":"); ok {
		return tag
	}
	return "latest"
}

// ordinal is the numeric suffix after the last dash; names without one sort last.
func ordinal(name string) int {
	n, err := strconv.Atoi(name[strings.LastIndex(name, "-")+1:])
	if err != nil {
		return int(^uint(0) >> 1)
	}
	return n
}
