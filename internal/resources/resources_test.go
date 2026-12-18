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

func args(c *v1alpha1.ArcadeDBCluster) []string {
	return StatefulSet(c).Spec.Template.Spec.Containers[0].Command
}

func serverListOf(c *v1alpha1.ArcadeDBCluster) []string {
	for _, s := range args(c) {
		if v, ok := strings.CutPrefix(s, "-Darcadedb.ha.serverList="); ok {
			return strings.Split(v, ",")
		}
	}
	return nil
}

func hasSpread(c *v1alpha1.ArcadeDBCluster, key string) bool {
	for _, tc := range StatefulSet(c).Spec.Template.Spec.TopologySpreadConstraints {
		if tc.TopologyKey == key {
			return true
		}
	}
	return false
}

func TestPodTemplateUnchangedByReplicas(t *testing.T) {
	g := NewWithT(t)
	a, b := cluster(3), cluster(5)
	a.Status.InitialPeers, b.Status.InitialPeers = 3, 3
	g.Expect(StatefulSet(a).Spec.Template).To(Equal(StatefulSet(b).Spec.Template))
	g.Expect(*StatefulSet(b).Spec.Replicas).To(BeEquivalentTo(5))

	for _, tc := range []struct{ peers, from, to int32 }{{3, 3, 2}, {1, 1, 3}} {
		x, y := cluster(tc.from), cluster(tc.to)
		x.Status.InitialPeers, y.Status.InitialPeers = tc.peers, tc.peers
		g.Expect(StatefulSet(x).Spec.Template).To(Equal(StatefulSet(y).Spec.Template))
	}
}

func TestStatefulSetIsDeterministic(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	g.Expect(StatefulSet(c)).To(Equal(StatefulSet(c)))
}

func TestServerListFromInitialPeers(t *testing.T) {
	g := NewWithT(t)
	c := cluster(5)
	c.Status.InitialPeers = 3
	list := serverListOf(c)
	g.Expect(list).To(HaveLen(3))
	g.Expect(list[0]).To(Equal("db-0.db-headless.ns.svc.cluster.local:2434:2480"))
	g.Expect(args(c)).To(ContainElements("-Darcadedb.ha.k8s=true", "-Darcadedb.ha.enabled=true", "-Darcadedb.server.readinessRequiresHA=true"))
	c.Status.InitialPeers = 0
	g.Expect(serverListOf(c)).To(HaveLen(5))
}

func TestHAEnabledForSingleReplica(t *testing.T) {
	NewWithT(t).Expect(args(cluster(1))).To(ContainElement("-Darcadedb.ha.enabled=true"))
}

func TestUpdateStrategyIsOnDelete(t *testing.T) {
	NewWithT(t).Expect(string(StatefulSet(cluster(3)).Spec.UpdateStrategy.Type)).To(Equal("OnDelete"))
}

func TestProbesAndGracePeriod(t *testing.T) {
	g := NewWithT(t)
	pod := StatefulSet(cluster(3)).Spec.Template.Spec
	sp := pod.Containers[0].StartupProbe
	g.Expect(sp).NotTo(BeNil())
	g.Expect(sp.HTTPGet.Path).To(Equal("/api/v1/health"))
	g.Expect(sp.HTTPGet.Port.StrVal).To(Equal("http"))
	g.Expect(sp.PeriodSeconds).To(BeEquivalentTo(10))
	g.Expect(sp.FailureThreshold).To(BeEquivalentTo(60))
	g.Expect(*pod.TerminationGracePeriodSeconds).To(BeEquivalentTo(60))
}

func TestZoneSpreadOnlyFromThree(t *testing.T) {
	g := NewWithT(t)
	g.Expect(hasSpread(cluster(3), "topology.kubernetes.io/zone")).To(BeTrue())
	g.Expect(hasSpread(cluster(3), "kubernetes.io/hostname")).To(BeTrue())
	g.Expect(hasSpread(cluster(1), "topology.kubernetes.io/zone")).To(BeFalse())
	off := cluster(3)
	off.Spec.Topology.ZoneSpread = new(false)
	g.Expect(hasSpread(off, "topology.kubernetes.io/zone")).To(BeFalse())
}

func TestPDBMaxUnavailableOne(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	c.Spec.PodDisruptionBudget.Enabled = new(true)
	c.Spec.PodDisruptionBudget.MaxUnavailable = 1
	p := PDB(c)
	g.Expect(p).NotTo(BeNil())
	g.Expect(p.Spec.MaxUnavailable.IntValue()).To(Equal(1))
	c.Spec.PodDisruptionBudget.Enabled = new(false)
	g.Expect(PDB(c)).To(BeNil())
}

func TestPDBRenderedWhenEnabledUnset(t *testing.T) {
	NewWithT(t).Expect(PDB(cluster(3))).NotTo(BeNil())
}

func TestRootPasswordFromSecretFile(t *testing.T) {
	g := NewWithT(t)
	pod := StatefulSet(cluster(3)).Spec.Template.Spec
	a := pod.Containers[0].Command
	g.Expect(a).To(ContainElement("-Darcadedb.server.rootPasswordPath=/etc/arcadedb/secrets/rootPassword"))
	g.Expect(pod.Volumes).To(ContainElement(WithTransform(func(v corev1.Volume) string {
		if v.Secret == nil {
			return ""
		}
		return v.Secret.SecretName
	}, Equal("creds"))))
	var mount *corev1.VolumeMount
	for i, m := range pod.Containers[0].VolumeMounts {
		if m.MountPath == "/etc/arcadedb/secrets" {
			mount = &pod.Containers[0].VolumeMounts[i]
		}
	}
	g.Expect(mount).NotTo(BeNil())
	g.Expect(mount.ReadOnly).To(BeTrue())
	for _, s := range a {
		g.Expect(strings.ToLower(s)).NotTo(ContainSubstring("rootpassword="))
	}
	for _, e := range pod.Containers[0].Env {
		g.Expect(strings.ToLower(e.Name)).NotTo(ContainSubstring("password"))
	}
}

func TestServicesAndEndpoint(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	g.Expect(PodEndpoint(c, 1)).To(Equal("http://db-1.db-headless.ns.svc:2480"))
	h := HeadlessService(c)
	g.Expect(h.Name).To(Equal("db-headless"))
	g.Expect(h.Spec.ClusterIP).To(Equal("None"))
	g.Expect(h.Spec.PublishNotReadyAddresses).To(BeTrue())
	g.Expect(ClientService(c).Name).To(Equal("db"))
	g.Expect(Labels(c)).To(HaveKeyWithValue("app.kubernetes.io/instance", "db"))
}

func TestBackupsClaimAndExtraArgs(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	bs := resource.MustParse("5Gi")
	c.Spec.Storage.BackupsSize = &bs
	c.Spec.HA.ExtraArgs = []string{"-Dfoo=bar"}
	ss := StatefulSet(c)
	g.Expect(ss.Spec.VolumeClaimTemplates).To(HaveLen(2))
	a := ss.Spec.Template.Spec.Containers[0].Command
	g.Expect(a[len(a)-1]).To(Equal("-Dfoo=bar"))
	g.Expect(a).To(ContainElement("-Darcadedb.ha.clusterName=db"))
}
