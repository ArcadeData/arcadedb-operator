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

package status

import (
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

const (
	reasonLeader   = "LeaderElected"
	phaseQuorum    = "QuorumLost"
	phaseRun       = "Running"
	reasonNoLeader = "NoLeader"
	pod0           = "c-0"
	pod1           = "c-1"
	ver            = "26.12.1"
)

var now = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

func pod(ordinal int, image string, ready bool) corev1.Pod {
	st := corev1.ConditionFalse
	if ready {
		st = corev1.ConditionTrue
	}
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("c-%d", ordinal)},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "sidecar", Image: "x:1"}, {Name: resources.ContainerName, Image: image}}},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: st}}},
	}
}

func member(ordinal int, leader bool, leaderID string, applied int64) *arcade.Member {
	return &arcade.Member{
		PeerID: fmt.Sprintf("peer-%d", ordinal), IsLeader: leader, LeaderID: leaderID,
		AppliedIndex: applied, LeaderCommitIndex: 100, Capabilities: []string{"cap"}, Lag: 999,
	}
}

func obs(ordinal int, leader bool, leaderID string, applied int64) Observation {
	return Observation{Pod: pod(ordinal, "arcadedata/arcadedb:26.12.1", true), Member: member(ordinal, leader, leaderID, applied)}
}

func failing(ordinal int) Observation {
	return Observation{Pod: pod(ordinal, "arcadedata/arcadedb:26.12.1", true), Err: errors.New("timeout")}
}

func cond(st v1alpha1.ArcadeDBClusterStatus, t string) *metav1.Condition {
	return meta.FindStatusCondition(st.Conditions, t)
}

func TestComputeKeepsTheClaimOfARun(t *testing.T) {
	c := &v1alpha1.ArcadeDBCluster{}
	c.Status.ActiveRun = &v1alpha1.RunRef{Kind: "ArcadeDBBackup", Name: "b", UID: "u"}
	NewWithT(t).Expect(Compute(c, nil, now).ActiveRun).To(Equal(c.Status.ActiveRun))
}

func TestComputeKeepsTheStateOfTheBackupBeforeAnUpgrade(t *testing.T) {
	g := NewWithT(t)
	c := &v1alpha1.ArcadeDBCluster{}
	c.Status.PreUpgrade = &v1alpha1.PreUpgradeState{Image: "i", BackupName: "b", Phase: v1alpha1.PreUpgradeBackup}
	c.Status.LastCompletedImage = "old"
	st := Compute(c, nil, now)
	g.Expect(st.PreUpgrade).To(Equal(c.Status.PreUpgrade))
	g.Expect(st.LastCompletedImage).To(Equal("old"))
}

func TestComputeKeepsNodeReplacement(t *testing.T) {
	g := NewWithT(t)
	c := &v1alpha1.ArcadeDBCluster{}
	c.Status.LostMembers = []v1alpha1.LostMember{{Pod: pod1, Node: "n", Since: metav1.NewTime(now)}}
	c.Status.NodeReplacement = &v1alpha1.NodeReplacementState{Pod: pod1, Step: v1alpha1.ReplaceRemovePeer}
	st := Compute(c, nil, now)
	g.Expect(st.LostMembers).To(Equal(c.Status.LostMembers))
	g.Expect(st.NodeReplacement).To(Equal(c.Status.NodeReplacement))
}

func TestCompute(t *testing.T) {
	tests := []struct {
		name       string
		obs        []Observation
		phase      string
		leader     string
		available  metav1.ConditionStatus
		quorumLost metav1.ConditionStatus
		reason     string
		ready      []bool
	}{
		{"all healthy", []Observation{obs(0, true, "peer-0", 100), obs(1, false, "peer-0", 100), obs(2, false, "peer-0", 98)},
			phaseRun, pod0, metav1.ConditionTrue, metav1.ConditionFalse, reasonLeader, []bool{true, true, true}},
		{"one error keeps availability", []Observation{obs(0, true, "peer-0", 100), failing(1), obs(2, false, "peer-0", 100)},
			phaseRun, pod0, metav1.ConditionTrue, metav1.ConditionFalse, reasonLeader, []bool{true, false, true}},
		{"no leader", []Observation{obs(0, false, "", 100), obs(1, false, "", 100), obs(2, false, "", 100)},
			phaseQuorum, "", metav1.ConditionFalse, metav1.ConditionTrue, reasonNoLeader, []bool{true, true, true}},
		{"two of three errors", []Observation{obs(0, true, "peer-0", 100), failing(1), failing(2)},
			phaseQuorum, pod0, metav1.ConditionFalse, metav1.ConditionTrue, "MajorityUnreachable", []bool{true, false, false}},
		{"leader known only by LeaderID", []Observation{obs(0, false, "peer-1", 100), obs(1, false, "peer-1", 100), failing(2)},
			phaseRun, pod1, metav1.ConditionTrue, metav1.ConditionFalse, reasonLeader, []bool{true, true, false}},
		{"unready pod with answer is not ready", []Observation{obs(0, true, "peer-0", 100), {Pod: pod(1, "a:1", false), Member: member(1, false, "peer-0", 100)}, failing(2)},
			phaseQuorum, pod0, metav1.ConditionFalse, metav1.ConditionTrue, "MajorityUnreachable", []bool{true, false, false}},
		{"two claimed leaders", []Observation{obs(0, true, "peer-0", 100), obs(1, true, "peer-1", 100), obs(2, false, "peer-0", 100)},
			phaseQuorum, "", metav1.ConditionFalse, metav1.ConditionTrue, reasonNoLeader, []bool{true, true, true}},
		{"claimant contradicted by the others", []Observation{obs(0, true, "peer-0", 100), obs(1, false, "peer-2", 100), obs(2, false, "peer-2", 100)},
			phaseQuorum, "", metav1.ConditionFalse, metav1.ConditionTrue, reasonNoLeader, []bool{true, true, true}},
		{"leader pod not ready", []Observation{{Pod: pod(0, "a:1", false), Member: member(0, true, "peer-0", 100)}, obs(1, false, "peer-0", 100), obs(2, false, "peer-0", 100)},
			phaseQuorum, "", metav1.ConditionFalse, metav1.ConditionTrue, reasonNoLeader, []bool{false, true, true}},
		{"LeaderID disagreement", []Observation{obs(0, false, "peer-1", 100), obs(1, false, "peer-2", 100), obs(2, false, "peer-1", 100)},
			phaseQuorum, "", metav1.ConditionFalse, metav1.ConditionTrue, reasonNoLeader, []bool{true, true, true}},
		{"zero observations", nil, "Pending", "", metav1.ConditionFalse, metav1.ConditionFalse, "NoMembers", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			st := Compute(&v1alpha1.ArcadeDBCluster{}, tc.obs, now)
			g.Expect(st.Phase).To(Equal(tc.phase))
			g.Expect(st.Leader).To(Equal(tc.leader))
			g.Expect(cond(st, v1alpha1.ConditionAvailable).Status).To(Equal(tc.available))
			g.Expect(cond(st, v1alpha1.ConditionAvailable).Reason).To(Equal(tc.reason))
			g.Expect(cond(st, v1alpha1.ConditionQuorumLost).Status).To(Equal(tc.quorumLost))
			var ready []bool
			for _, m := range st.Members {
				ready = append(ready, m.Ready)
			}
			g.Expect(ready).To(Equal(tc.ready))
		})
	}
}

func TestMemberFields(t *testing.T) {
	g := NewWithT(t)
	st := Compute(&v1alpha1.ArcadeDBCluster{}, []Observation{obs(0, true, "peer-0", 100), obs(1, false, "peer-0", 90), obs(2, false, "peer-0", 120)}, now)
	g.Expect(st.Members[1]).To(Equal(v1alpha1.MemberStatus{
		Pod: pod1, PeerID: "peer-1", LeaderID: "peer-0", Version: ver, Capabilities: []string{"cap"}, AppliedIndex: 90, Lag: 10, Ready: true,
	}))
	g.Expect(st.Members[2].Lag).To(BeZero(), "lag never negative")
}

func TestMembersSortedByOrdinal(t *testing.T) {
	g := NewWithT(t)
	in := []Observation{obs(10, false, "peer-0", 1), obs(2, false, "peer-0", 1), obs(0, true, "peer-0", 1), obs(1, false, "peer-0", 1)}
	st := Compute(&v1alpha1.ArcadeDBCluster{}, in, now)
	names := make([]string, 0, len(st.Members))
	for _, m := range st.Members {
		names = append(names, m.Pod)
	}
	g.Expect(names).To(Equal([]string{"c-0", "c-1", "c-2", "c-10"}))
}

func TestVersionFromImage(t *testing.T) {
	tests := map[string]string{
		"arcadedata/arcadedb:26.12.1":           "26.12.1",
		"arcadedata/arcadedb":                   "latest",
		"reg:5000/arcadedata/arcadedb:26.12.1":  "26.12.1",
		"reg:5000/arcadedata/arcadedb":          "latest",
		"arcadedata/arcadedb@sha256:abc123":     "sha256:abc123",
		"arcadedata/arcadedb:26.12.1@sha256:ab": "sha256:ab",
	}
	for image, want := range tests {
		t.Run(image, func(t *testing.T) {
			NewWithT(t).Expect(ImageVersion(image)).To(Equal(want))
		})
	}
}

func TestCopiesOwnedElsewhere(t *testing.T) {
	g := NewWithT(t)
	old := metav1.NewTime(now.Add(-time.Hour))
	c := &v1alpha1.ArcadeDBCluster{Status: v1alpha1.ArcadeDBClusterStatus{
		ObservedGeneration: 7, InitialPeers: 3,
		ScaleDown:      &v1alpha1.ScaleDownState{TargetReplicas: 2},
		Upgrade:        &v1alpha1.UpgradeState{TargetRevision: "r"},
		TLS:            &v1alpha1.TLSStatus{SecretName: "c-tls-abc", HTTPS: true, Replication: true},
		ClusterToken:   &v1alpha1.ClusterTokenStatus{Source: v1alpha1.TokenGenerated, SecretName: "c-cluster-token"},
		SecurityRoll:   &v1alpha1.SecurityRoll{Kind: "Renewal", Revision: "rev"},
		FullRestart:    &v1alpha1.FullRestartState{Kind: "TLS", Step: v1alpha1.FullRestartStopping},
		RetiredSecrets: []string{"c-tls-old"},
		Conditions: []metav1.Condition{
			{Type: v1alpha1.ConditionProgressing, Status: metav1.ConditionTrue, Reason: "X", LastTransitionTime: old},
			{Type: v1alpha1.ConditionAvailable, Status: metav1.ConditionTrue, Reason: "LeaderElected", LastTransitionTime: old},
		},
	}}
	st := Compute(c, []Observation{obs(0, true, "peer-0", 1)}, now)
	g.Expect(st.ObservedGeneration).To(Equal(int64(7)))
	g.Expect(st.InitialPeers).To(Equal(int32(3)))
	g.Expect(st.ScaleDown).To(Equal(c.Status.ScaleDown))
	g.Expect(st.Upgrade).To(Equal(c.Status.Upgrade))
	g.Expect(st.TLS).To(Equal(c.Status.TLS))
	g.Expect(st.ClusterToken).To(Equal(c.Status.ClusterToken))
	g.Expect(st.SecurityRoll).To(Equal(c.Status.SecurityRoll))
	g.Expect(st.FullRestart).To(Equal(c.Status.FullRestart))
	g.Expect(st.RetiredSecrets).To(Equal(c.Status.RetiredSecrets))
	g.Expect(cond(st, v1alpha1.ConditionProgressing).LastTransitionTime).To(Equal(old))
	g.Expect(cond(st, v1alpha1.ConditionAvailable).LastTransitionTime).To(Equal(old), "unchanged status keeps its time")
	g.Expect(cond(st, v1alpha1.ConditionQuorumLost).LastTransitionTime).To(Equal(metav1.NewTime(now)))
}

func TestHTTPSComesFromThePod(t *testing.T) {
	g := NewWithT(t)
	withPort := func(o Observation) Observation {
		o.Pod.Spec.Containers[1].Ports = []corev1.ContainerPort{{Name: "https", ContainerPort: resources.HTTPSPort}}
		return o
	}
	missing := Observation{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "c-3"}}, Err: ErrPodMissing}
	observed := []Observation{withPort(obs(0, true, "peer-0", 1)), withPort(failing(1)), obs(2, false, "peer-0", 1), missing}
	https := func(tls *v1alpha1.TLSStatus) []bool {
		out := make([]bool, 0, len(observed))
		for _, m := range Compute(&v1alpha1.ArcadeDBCluster{Status: v1alpha1.ArcadeDBClusterStatus{TLS: tls}}, observed, now).Members {
			out = append(out, m.HTTPS)
		}
		return out
	}
	g.Expect(https(nil)).To(Equal([]bool{true, true, false, false}))
	g.Expect(https(&v1alpha1.TLSStatus{Replication: true})).To(Equal([]bool{true, true, false, false}))
	g.Expect(https(&v1alpha1.TLSStatus{HTTPS: true})).To(Equal([]bool{true, true, false, true}), "a missing pod comes back with the settings in use")
}

func TestErroredMemberKeepsNoStaleData(t *testing.T) {
	g := NewWithT(t)
	o := Observation{Pod: pod(0, "a:1", true), Member: member(0, true, "peer-0", 50), Err: errors.New("boom")}
	st := Compute(&v1alpha1.ArcadeDBCluster{}, []Observation{o}, now)
	g.Expect(st.Members[0]).To(Equal(v1alpha1.MemberStatus{Pod: pod0, Version: "1"}))
	g.Expect(st.Leader).To(BeEmpty())
}

func TestOddPodNamesSortByName(t *testing.T) {
	g := NewWithT(t)
	mk := func(n string) Observation {
		o := obs(0, false, "peer-0", 1)
		o.Pod.Name = n
		return o
	}
	st := Compute(&v1alpha1.ArcadeDBCluster{}, []Observation{mk("zeta"), mk("alpha"), mk("c-3"), mk("")}, now)
	names := make([]string, 0, len(st.Members))
	for _, m := range st.Members {
		names = append(names, m.Pod)
	}
	g.Expect(names).To(Equal([]string{"c-3", "", "alpha", "zeta"}))
}

func denied(ordinal int, err error) Observation {
	return Observation{Pod: pod(ordinal, "arcadedata/arcadedb:26.12.1", true), Err: err}
}

// When the operator's own access keeps it from asking any member, nothing is
// known about the quorum: Unknown, not a QuorumLost alarm.
func TestCannotObserveIsUnknownNotQuorumLost(t *testing.T) {
	unauthorized := fmt.Errorf("login: %w", arcade.ErrUnauthorized)
	noCreds := fmt.Errorf("secret: %w", ErrCredentialsUnavailable)
	cases := map[string][]Observation{
		"credentials missing":           {denied(0, noCreds), denied(1, noCreds), denied(2, noCreds)},
		"unauthorized":                  {denied(0, unauthorized), denied(1, unauthorized), denied(2, unauthorized)},
		"unauthorized and missing pods": {denied(0, unauthorized), {Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "c-1"}}, Err: ErrPodMissing}},
		"unauthorized and unreachable":  {denied(0, unauthorized), failing(1)},
	}
	for name, o := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			st := Compute(&v1alpha1.ArcadeDBCluster{}, o, now)
			g.Expect(st.Phase).To(Equal("Unknown"))
			for _, ty := range []string{v1alpha1.ConditionAvailable, v1alpha1.ConditionQuorumLost} {
				c := cond(st, ty)
				g.Expect(c).NotTo(BeNil())
				g.Expect(c.Status).To(Equal(metav1.ConditionUnknown), ty)
				g.Expect(c.Reason).To(Equal("CannotObserve"), ty)
			}
		})
	}

	t.Run("a member that answers is observed", func(t *testing.T) {
		g := NewWithT(t)
		st := Compute(&v1alpha1.ArcadeDBCluster{}, []Observation{obs(0, true, "peer-0", 100), denied(1, unauthorized), denied(2, unauthorized)}, now)
		g.Expect(st.Phase).To(Equal(phaseQuorum))
		g.Expect(cond(st, v1alpha1.ConditionQuorumLost).Status).To(Equal(metav1.ConditionTrue))
	})
	t.Run("plain failures are still QuorumLost", func(t *testing.T) {
		g := NewWithT(t)
		st := Compute(&v1alpha1.ArcadeDBCluster{}, []Observation{failing(0), failing(1), failing(2)}, now)
		g.Expect(st.Phase).To(Equal(phaseQuorum))
		g.Expect(cond(st, v1alpha1.ConditionQuorumLost).Status).To(Equal(metav1.ConditionTrue))
	})
}
