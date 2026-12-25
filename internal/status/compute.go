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
	"errors"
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

// ErrPodMissing is the Observation.Err of an ordinal whose pod does not exist.
var ErrPodMissing = errors.New("pod does not exist")

// ErrCredentialsUnavailable is the Observation.Err of a pod that was not asked
// because the operator has no credentials to ask it with.
var ErrCredentialsUnavailable = errors.New("credentials unavailable")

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
	slices.SortStableFunc(sorted, func(a, b Observation) int {
		return cmp.Or(cmp.Compare(ordinal(a.Pod.Name), ordinal(b.Pod.Name)), cmp.Compare(a.Pod.Name, b.Pod.Name))
	})

	st := v1alpha1.ArcadeDBClusterStatus{
		ObservedGeneration: c.Status.ObservedGeneration,
		InitialPeers:       c.Status.InitialPeers,
		ScaleDown:          c.Status.ScaleDown,
		Upgrade:            c.Status.Upgrade,
		PreUpgrade:         c.Status.PreUpgrade,
		LastCompletedImage: c.Status.LastCompletedImage,
		LostMembers:        c.Status.LostMembers,
		NodeReplacement:    c.Status.NodeReplacement,
		ActiveRun:          c.Status.ActiveRun,
		TLS:                c.Status.TLS,
		ClusterToken:       c.Status.ClusterToken,
		SecurityRoll:       c.Status.SecurityRoll,
		FullRestart:        c.Status.FullRestart,
		RetiredSecrets:     c.Status.RetiredSecrets,
		Conditions:         append([]metav1.Condition(nil), c.Status.Conditions...),
	}

	ready, answered, denied := 0, 0, false
	for _, o := range sorted {
		if o.answered() {
			answered++
		}
		denied = denied || accessDenied(o.Err)
		m := v1alpha1.MemberStatus{Pod: o.Pod.Name, Version: podVersion(o.Pod)}
		if o.answered() {
			m.PeerID = o.Member.PeerID
			m.LeaderID = o.Member.LeaderID
			m.Capabilities = o.Member.Capabilities
			m.AppliedIndex = o.Member.AppliedIndex
			m.Lag = max(0, o.Member.LeaderCommitIndex-o.Member.AppliedIndex)
		}
		m.HTTPS = resources.ServesHTTPS(&o.Pod)
		if errors.Is(o.Err, ErrPodMissing) {
			// It comes back with the settings in use, and the URLs of a Job are fixed before that.
			m.HTTPS = c.Status.TLS != nil && c.Status.TLS.HTTPS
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
	case answered == 0 && denied:
		// The operator's own access (no credentials, a rejected password) kept it
		// from asking: nothing is known about the quorum, so no QuorumLost alarm.
		msg := "no member could be observed: the operator cannot log in (see the Degraded condition)"
		available = metav1.Condition{Status: metav1.ConditionUnknown, Reason: "CannotObserve", Message: msg}
		quorumLost = metav1.Condition{Status: metav1.ConditionUnknown, Reason: "CannotObserve", Message: msg}
		st.Phase = "Unknown"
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

// accessDenied reports whether err comes from the operator's own access rather than from the member.
func accessDenied(err error) bool {
	return errors.Is(err, ErrCredentialsUnavailable) || errors.Is(err, arcade.ErrUnauthorized)
}

// healthy reports whether the pod is Ready and its ArcadeDB answered.
func healthy(o Observation) bool { return podReady(o.Pod) && o.answered() }

// agreedLeaderID returns the non-empty LeaderID that all healthy observations
// (skipping index skip) report, or "" when none report one or they disagree.
func agreedLeaderID(obs []Observation, skip int) string {
	agreed := ""
	for i, o := range obs {
		if i == skip || !healthy(o) || o.Member.LeaderID == "" {
			continue
		}
		if agreed != "" && agreed != o.Member.LeaderID {
			return ""
		}
		agreed = o.Member.LeaderID
	}
	return agreed
}

// leader returns the healthy pod that leads: the single one claiming
// leadership that the others do not contradict, else the healthy pod the
// healthy members agree on by peer ID.
func leader(obs []Observation) string {
	claimant := -1
	for i, o := range obs {
		if healthy(o) && o.Member.IsLeader {
			if claimant >= 0 {
				return ""
			}
			claimant = i
		}
	}
	if claimant >= 0 {
		if other := agreedLeaderID(obs, claimant); other != "" && other != obs[claimant].Member.PeerID {
			return ""
		}
		return obs[claimant].Pod.Name
	}
	agreed := agreedLeaderID(obs, -1)
	if agreed == "" {
		return ""
	}
	for _, o := range obs {
		if healthy(o) && o.Member.PeerID == agreed {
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
			return ImageVersion(ct.Image)
		}
	}
	return ""
}

// ImageVersion returns the digest of a digest-pinned image, else the tag, else "latest".
func ImageVersion(image string) string {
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
