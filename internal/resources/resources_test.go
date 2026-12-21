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
	appsv1 "k8s.io/api/apps/v1"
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
	return StatefulSet(c, Settings{}).Spec.Template.Spec.Containers[0].Command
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
	for _, tc := range StatefulSet(c, Settings{}).Spec.Template.Spec.TopologySpreadConstraints {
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
	g.Expect(StatefulSet(a, Settings{}).Spec.Template).To(Equal(StatefulSet(b, Settings{}).Spec.Template))
	g.Expect(*StatefulSet(b, Settings{}).Spec.Replicas).To(BeEquivalentTo(5))

	for _, tc := range []struct{ peers, from, to int32 }{{3, 3, 2}, {1, 1, 3}} {
		x, y := cluster(tc.from), cluster(tc.to)
		x.Status.InitialPeers, y.Status.InitialPeers = tc.peers, tc.peers
		g.Expect(StatefulSet(x, Settings{}).Spec.Template).To(Equal(StatefulSet(y, Settings{}).Spec.Template))
	}
}

func TestStatefulSetIsDeterministic(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	g.Expect(StatefulSet(c, Settings{})).To(Equal(StatefulSet(c, Settings{})))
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
	NewWithT(t).Expect(string(StatefulSet(cluster(3), Settings{}).Spec.UpdateStrategy.Type)).To(Equal("OnDelete"))
}

func TestProbesAndGracePeriod(t *testing.T) {
	g := NewWithT(t)
	pod := StatefulSet(cluster(3), Settings{}).Spec.Template.Spec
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
	pod := StatefulSet(cluster(3), Settings{}).Spec.Template.Spec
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
	g.Expect(PodEndpoint(c, 1, false)).To(Equal("http://db-1.db-headless.ns.svc:2480"))
	h := HeadlessService(c, Settings{})
	g.Expect(h.Name).To(Equal("db-headless"))
	g.Expect(h.Spec.ClusterIP).To(Equal("None"))
	g.Expect(h.Spec.PublishNotReadyAddresses).To(BeTrue())
	g.Expect(ClientService(c, Settings{}).Name).To(Equal("db"))
	g.Expect(Labels(c)).To(HaveKeyWithValue("app.kubernetes.io/instance", "db"))
}

func TestBackupsClaimAndExtraArgs(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	bs := resource.MustParse("5Gi")
	c.Spec.Storage.BackupsSize = &bs
	c.Spec.HA.ExtraArgs = []string{extraArg}
	ss := StatefulSet(c, Settings{})
	g.Expect(ss.Spec.VolumeClaimTemplates).To(HaveLen(2))
	a := ss.Spec.Template.Spec.Containers[0].Command
	g.Expect(a[len(a)-1]).To(Equal(extraArg))
	g.Expect(a).To(ContainElement("-Darcadedb.ha.clusterName=db"))
}

// The image runs as arcadedb (uid/gid 1000); a fresh block volume is root:root 0755,
// so without fsGroup the server cannot write its databases.
func TestPodRunsAsArcadeDBUserWithVolumeOwnership(t *testing.T) {
	g := NewWithT(t)
	pod := StatefulSet(cluster(3), Settings{}).Spec.Template.Spec
	sc := pod.SecurityContext
	g.Expect(sc).NotTo(BeNil())
	g.Expect(sc.RunAsUser).To(HaveValue(BeEquivalentTo(1000)))
	g.Expect(sc.RunAsGroup).To(HaveValue(BeEquivalentTo(1000)))
	g.Expect(sc.FSGroup).To(HaveValue(BeEquivalentTo(1000)))
	g.Expect(sc.RunAsNonRoot).To(HaveValue(BeTrue()))
	g.Expect(sc.FSGroupChangePolicy).To(HaveValue(Equal(corev1.FSGroupChangeOnRootMismatch)))
	g.Expect(sc.SeccompProfile).NotTo(BeNil())
	g.Expect(sc.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))

	csc := pod.Containers[0].SecurityContext
	g.Expect(csc).NotTo(BeNil())
	g.Expect(csc.AllowPrivilegeEscalation).To(HaveValue(BeFalse()))
	g.Expect(csc.ReadOnlyRootFilesystem).To(HaveValue(BeTrue()))
	g.Expect(csc.Capabilities).NotTo(BeNil())
	g.Expect(csc.Capabilities.Drop).To(ConsistOf(corev1.Capability("ALL")))
}

// With a read-only root filesystem every directory the server writes outside the data volume is an emptyDir.
func TestWritableDirectoriesOnReadOnlyRoot(t *testing.T) {
	g := NewWithT(t)
	pod := StatefulSet(cluster(3), Settings{}).Spec.Template.Spec
	mounts := map[string]string{}
	for _, m := range pod.Containers[0].VolumeMounts {
		mounts[m.MountPath] = m.Name
	}
	empty := map[string]bool{}
	for _, v := range pod.Volumes {
		if v.EmptyDir != nil {
			empty[v.Name] = true
		}
	}
	for _, dir := range []string{"/home/arcadedb/log", "/tmp"} {
		g.Expect(mounts).To(HaveKey(dir))
		g.Expect(empty[mounts[dir]]).To(BeTrue(), "%s must be an emptyDir", dir)
	}
	g.Expect(mounts).To(HaveKeyWithValue("/home/arcadedb/data", "data"))
}

// Users, groups and API tokens are in the config directory and in no backup: they must be on the data volume.
// Nothing is mounted over the image's own config directory, which holds the logging configuration.
func TestConfigDirectoryIsOnTheDataVolume(t *testing.T) {
	g := NewWithT(t)
	container := StatefulSet(cluster(3), Settings{}).Spec.Template.Spec.Containers[0]
	g.Expect(container.Command).To(ContainElement("-Darcadedb.server.configDirectory=/home/arcadedb/data/config"))
	for _, m := range container.VolumeMounts {
		g.Expect(m.MountPath).NotTo(Equal("/home/arcadedb/config"))
	}
}

// The operator deletes the volumes of a scaled-down member itself (after the
// Raft removal), so the StatefulSet keeps them on scale; on delete it follows pvcRetention.
func TestPVCRetentionPolicy(t *testing.T) {
	g := NewWithT(t)
	for _, tc := range []struct {
		retention   string
		whenDeleted appsv1.PersistentVolumeClaimRetentionPolicyType
	}{
		{v1alpha1.PVCRetain, appsv1.RetainPersistentVolumeClaimRetentionPolicyType},
		{v1alpha1.PVCDelete, appsv1.DeletePersistentVolumeClaimRetentionPolicyType},
		{"", appsv1.RetainPersistentVolumeClaimRetentionPolicyType},
	} {
		c := cluster(3)
		c.Spec.PVCRetention = tc.retention
		p := StatefulSet(c, Settings{}).Spec.PersistentVolumeClaimRetentionPolicy
		g.Expect(p).NotTo(BeNil())
		g.Expect(p.WhenDeleted).To(Equal(tc.whenDeleted), tc.retention)
		g.Expect(p.WhenScaled).To(Equal(appsv1.RetainPersistentVolumeClaimRetentionPolicyType), tc.retention)
	}
}
