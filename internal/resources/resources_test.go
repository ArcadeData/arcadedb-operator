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

package resources

import (
	"slices"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

func cluster(replicas int32) *v1alpha1.ArcadeDBCluster {
	return &v1alpha1.ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "ns"},
		Spec: v1alpha1.ArcadeDBClusterSpec{
			Version:           "26.12.1",
			Replicas:          replicas,
			CredentialsSecret: "creds",
			Storage:           v1alpha1.StorageSpec{Size: resource.MustParse("10Gi")},
		},
	}
}

func args(t *testing.T, c *v1alpha1.ArcadeDBCluster) []string {
	t.Helper()
	return StatefulSet(c).Spec.Template.Spec.Containers[0].Command
}

func argWithPrefix(a []string, prefix string) string {
	for _, s := range a {
		if strings.HasPrefix(s, prefix) {
			return s
		}
	}
	return ""
}

func TestPodTemplateUnchangedByReplicas(t *testing.T) {
	a, b := cluster(3), cluster(5)
	a.Status.InitialPeers, b.Status.InitialPeers = 3, 3
	require.Equal(t, StatefulSet(a).Spec.Template, StatefulSet(b).Spec.Template)
	require.EqualValues(t, 5, *StatefulSet(b).Spec.Replicas)

	for _, tc := range []struct{ peers, from, to int32 }{{3, 3, 2}, {1, 1, 3}} {
		x, y := cluster(tc.from), cluster(tc.to)
		x.Status.InitialPeers, y.Status.InitialPeers = tc.peers, tc.peers
		require.Equal(t, StatefulSet(x).Spec.Template, StatefulSet(y).Spec.Template)
	}
}

func TestServerListFromInitialPeers(t *testing.T) {
	c := cluster(5)
	c.Status.InitialPeers = 3
	a := args(t, c)
	list := strings.TrimPrefix(argWithPrefix(a, "-Darcadedb.ha.serverList="), "-Darcadedb.ha.serverList=")
	require.Len(t, strings.Split(list, ","), 3)
	require.Contains2(t, list, "db-0.db-headless.ns.svc.cluster.local:2434:2480")
	for _, want := range []string{"-Darcadedb.ha.k8s=true", "-Darcadedb.ha.enabled=true", "-Darcadedb.server.readinessRequiresHA=true"} {
		require.Contains(t, a, want)
	}
	c.Status.InitialPeers = 0
	list = strings.TrimPrefix(argWithPrefix(args(t, c), "-Darcadedb.ha.serverList="), "-Darcadedb.ha.serverList=")
	require.Len(t, strings.Split(list, ","), 5)
}

func TestUpdateStrategyIsOnDelete(t *testing.T) {
	require.Equal(t, "OnDelete", string(StatefulSet(cluster(3)).Spec.UpdateStrategy.Type))
}

func TestZoneSpreadOnlyFromThree(t *testing.T) {
	zone := func(c *v1alpha1.ArcadeDBCluster) bool {
		for _, tc := range StatefulSet(c).Spec.Template.Spec.TopologySpreadConstraints {
			if tc.TopologyKey == "topology.kubernetes.io/zone" {
				return true
			}
		}
		return false
	}
	require.True(t, zone(cluster(3)))
	require.False(t, zone(cluster(1)))
	off := cluster(3)
	off.Spec.Topology.ZoneSpread = new(false)
	require.False(t, zone(off))
}

func TestPDBMaxUnavailableOne(t *testing.T) {
	c := cluster(3)
	c.Spec.PodDisruptionBudget.Enabled = new(true)
	c.Spec.PodDisruptionBudget.MaxUnavailable = 1
	p := PDB(c)
	require.NotNil(t, p)
	require.Equal(t, 1, p.Spec.MaxUnavailable.IntValue())
	c.Spec.PodDisruptionBudget.Enabled = new(false)
	require.Nil(t, PDB(c))
}

func TestRootPasswordFromSecretFile(t *testing.T) {
	c := cluster(3)
	ss := StatefulSet(c)
	pod := ss.Spec.Template.Spec
	a := pod.Containers[0].Command
	require.Contains(t, a, "-Darcadedb.server.rootPasswordPath=/etc/arcadedb/secrets/rootPassword")
	require.True(t, slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool {
		return v.Secret != nil && v.Secret.SecretName == "creds"
	}))
	for _, s := range a {
		require.NotContains(t, strings.ToLower(s), "rootpassword=")
	}
	for _, e := range pod.Containers[0].Env {
		require.NotContains(t, strings.ToLower(e.Name), "password")
	}
}

func TestServicesAndEndpoint(t *testing.T) {
	c := cluster(3)
	require.Equal(t, "http://db-1.db-headless.ns.svc:2480", PodEndpoint(c, 1))
	h := HeadlessService(c)
	require.Equal(t, "db-headless", h.Name)
	require.Equal(t, "None", h.Spec.ClusterIP)
	require.True(t, h.Spec.PublishNotReadyAddresses)
	require.Equal(t, "db", ClientService(c).Name)
	require.Equal(t, Labels(c)["app.kubernetes.io/instance"], "db")
}

func TestBackupsClaimAndExtraArgs(t *testing.T) {
	c := cluster(3)
	bs := resource.MustParse("5Gi")
	c.Spec.Storage.BackupsSize = &bs
	c.Spec.HA.ExtraArgs = []string{"-Dfoo=bar"}
	ss := StatefulSet(c)
	require.Len(t, ss.Spec.VolumeClaimTemplates, 2)
	a := ss.Spec.Template.Spec.Containers[0].Command
	require.Equal(t, "-Dfoo=bar", a[len(a)-1])
	require.Contains(t, a, "-Darcadedb.ha.clusterName=db")
}

// req adapts gomega to the require.X(t, ...) shape used above.
type req struct{}

var require req

func (req) Equal(t *testing.T, want, got any) { t.Helper(); NewWithT(t).Expect(got).To(Equal(want)) }
func (req) EqualValues(t *testing.T, want, got any) {
	t.Helper()
	NewWithT(t).Expect(got).To(BeEquivalentTo(want))
}
func (req) Contains(t *testing.T, c, e any) { t.Helper(); NewWithT(t).Expect(c).To(ContainElement(e)) }
func (req) NotContains(t *testing.T, c, e any) {
	t.Helper()
	NewWithT(t).Expect(c).NotTo(ContainSubstring(e.(string)))
}
func (req) Len(t *testing.T, c any, n int) { t.Helper(); NewWithT(t).Expect(c).To(HaveLen(n)) }
func (req) True(t *testing.T, v bool)      { t.Helper(); NewWithT(t).Expect(v).To(BeTrue()) }
func (req) False(t *testing.T, v bool)     { t.Helper(); NewWithT(t).Expect(v).To(BeFalse()) }
func (req) NotNil(t *testing.T, v any)     { t.Helper(); NewWithT(t).Expect(v).NotTo(BeNil()) }
func (req) Nil(t *testing.T, v any)        { t.Helper(); NewWithT(t).Expect(v).To(BeNil()) }

func (req) Contains2(t *testing.T, s, sub string) {
	t.Helper()
	NewWithT(t).Expect(s).To(ContainSubstring(sub))
}
