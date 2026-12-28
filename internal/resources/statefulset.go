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
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	// ContainerName is the name of the ArcadeDB container in the pod template.
	ContainerName = "arcadedb"

	credentialsDir = "/etc/arcadedb/secrets"
	dataDir        = "/home/arcadedb/data"
	backupsDir     = "/home/arcadedb/backups"
	logDir         = "/home/arcadedb/log"
	tmpDir         = "/tmp"
	// arcadedbID is the uid and gid of the arcadedb user of the ArcadeDB image.
	arcadedbID = int64(1000)
	zoneKey    = "topology.kubernetes.io/zone"
	hostKey    = "kubernetes.io/hostname"
)

// serverCount is the size of the initial HA server list. It is fixed at create
// time (status.InitialPeers) so scaling never changes the pod template.
func serverCount(c *v1alpha1.ArcadeDBCluster) int32 {
	if c.Status.InitialPeers > 0 {
		return c.Status.InitialPeers
	}
	return c.Spec.Replicas
}

func serverList(c *v1alpha1.ArcadeDBCluster) string {
	hosts := make([]string, 0, serverCount(c))
	for i := range serverCount(c) {
		hosts = append(hosts, fmt.Sprintf("%s:%d:%d", PodNames(c, i)[1], RaftPort, HTTPPort))
	}
	return strings.Join(hosts, ",")
}

func serverArgs(c *v1alpha1.ArcadeDBCluster, s Settings) []string {
	backups := dataDir + "/backups"
	if c.Spec.Storage.BackupsSize != nil {
		backups = backupsDir
	}
	clusterName := c.Spec.HA.ClusterName
	if clusterName == "" {
		clusterName = c.Name
	}
	base := []string{
		"bin/server.sh",
		"-Darcadedb.dumpConfigAtStartup=true",
		"-Darcadedb.server.name=$(HOSTNAME)",
		fmt.Sprintf("-Darcadedb.server.httpIncomingPort=%d", HTTPPort),
		"-Darcadedb.server.rootPasswordPath=" + credentialsDir + "/" + RootPasswordKey,
		// Users, groups and API tokens are here and in no backup, so they go on the data volume.
		"-Darcadedb.server.configDirectory=" + dataDir + "/config",
		"-Darcadedb.server.databaseDirectory=" + dataDir + "/databases",
		"-Darcadedb.server.backupDirectory=" + backups,
		"-Darcadedb.server.readinessRequiresHA=true",
		// HA stays on for one replica so a later 1 -> 3 scale needs no template change.
		"-Darcadedb.ha.enabled=true",
		"-Darcadedb.ha.k8s=true",
		fmt.Sprintf("-Darcadedb.ha.k8sSuffix=.%s.%s.svc.cluster.local", HeadlessName(c), c.Namespace),
		"-Darcadedb.ha.serverList=" + serverList(c),
		fmt.Sprintf("-Darcadedb.ha.raftPort=%d", RaftPort),
		"-Darcadedb.ha.raftStorageDirectory=" + dataDir + "/raft",
	}
	extra := s.extraArgs(c.Spec.HA.ExtraArgs)
	if Monitored(c) {
		extra = withPrometheusPlugin(extra)
	}
	// The cluster name is right before the arguments of the settings: WithSettings finds them behind it.
	return slices.Concat(base, monitoringArgs(c), []string{clusterNameArg + clusterName}, s.args(), extra)
}

func spread(key string, c *v1alpha1.ArcadeDBCluster) corev1.TopologySpreadConstraint {
	return corev1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       key,
		WhenUnsatisfiable: corev1.ScheduleAnyway,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: Labels(c)},
	}
}

func zoneSpreadOn(c *v1alpha1.ArcadeDBCluster) bool {
	if z := c.Spec.Topology.ZoneSpread; z != nil {
		return *z
	}
	return serverCount(c) >= 3
}

func claim(name string, size resource.Quantity, class *string) corev1.PersistentVolumeClaim {
	return corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: class,
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
		},
	}
}

// StatefulSet renders the cluster's StatefulSet. UpdateStrategy is OnDelete so
// the operator alone decides the order pods restart in.
func StatefulSet(c *v1alpha1.ArcadeDBCluster, s Settings) *appsv1.StatefulSet {
	// The root filesystem is read-only: everything the server writes outside the
	// data volume goes to an emptyDir, as it went to the container layer before.
	mounts := []corev1.VolumeMount{
		{Name: "data", MountPath: dataDir},
		{Name: "credentials", MountPath: credentialsDir, ReadOnly: true},
		{Name: "log", MountPath: logDir},
		{Name: "tmp", MountPath: tmpDir},
	}
	claims := []corev1.PersistentVolumeClaim{claim("data", c.Spec.Storage.Size, c.Spec.Storage.StorageClassName)}
	if b := c.Spec.Storage.BackupsSize; b != nil {
		mounts = append(mounts, corev1.VolumeMount{Name: "backups", MountPath: backupsDir})
		claims = append(claims, claim("backups", *b, c.Spec.Storage.StorageClassName))
	}

	var spreads []corev1.TopologySpreadConstraint
	if zoneSpreadOn(c) {
		spreads = []corev1.TopologySpreadConstraint{spread(zoneKey, c), spread(hostKey, c)}
	}

	replicas := c.Spec.Replicas
	// The server hands off leadership on shutdown, which needs time.
	grace := int64(60)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: c.Name, Namespace: c.Namespace, Labels: Labels(c)},
		Spec: appsv1.StatefulSetSpec{
			Replicas:            &replicas,
			ServiceName:         HeadlessName(c),
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
			Selector:            &metav1.LabelSelector{MatchLabels: SelectorLabels(c)},
			// The operator deletes the volumes of a member it scaled down itself, once the
			// member is out of the Raft group and its pod is gone; on scale the StatefulSet keeps them.
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: whenDeleted(c),
				WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: Labels(c)},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &grace,
					SecurityContext:               podSecurityContext(),
					TopologySpreadConstraints:     spreads,
					Containers: []corev1.Container{{
						Name:    ContainerName,
						Image:   c.EffectiveImage(),
						Command: serverArgs(c, s),
						Ports: []corev1.ContainerPort{
							{Name: httpPortName, ContainerPort: HTTPPort, Protocol: corev1.ProtocolTCP},
							{Name: "rpc", ContainerPort: RaftPort, Protocol: corev1.ProtocolTCP},
						},
						Env: []corev1.EnvVar{{
							Name:      "HOSTNAME",
							ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}},
						}},
						Resources:       c.Spec.Resources,
						VolumeMounts:    mounts,
						SecurityContext: containerSecurityContext(),
						StartupProbe: &corev1.Probe{
							ProbeHandler:     httpProbe("/api/v1/health").ProbeHandler,
							PeriodSeconds:    10,
							FailureThreshold: 60,
						},
						LivenessProbe:  httpProbe("/api/v1/health"),
						ReadinessProbe: httpProbe("/api/v1/ready"),
					}},
					Volumes: []corev1.Volume{
						{
							Name: "credentials",
							VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
								SecretName: c.Spec.CredentialsSecret,
								Items:      []corev1.KeyToPath{{Key: RootPasswordKey, Path: RootPasswordKey}},
							}},
						},
						emptyDir("log"),
						emptyDir("tmp"),
					},
				},
			},
			VolumeClaimTemplates: claims,
		},
	}
	s.addTo(&sts.Spec.Template.Spec)
	return sts
}

// whenDeleted maps pvcRetention to what the StatefulSet does with the volumes when the cluster is deleted.
func whenDeleted(c *v1alpha1.ArcadeDBCluster) appsv1.PersistentVolumeClaimRetentionPolicyType {
	if c.Spec.PVCRetention == v1alpha1.PVCDelete {
		return appsv1.DeletePersistentVolumeClaimRetentionPolicyType
	}
	return appsv1.RetainPersistentVolumeClaimRetentionPolicyType
}

// podSecurityContext runs the pod as the image's arcadedb user (uid/gid 1000,
// as the arcadedb Helm chart does) and makes the volumes writable by its group:
// a fresh block volume is root:root 0755.
func podSecurityContext() *corev1.PodSecurityContext {
	id := arcadedbID
	nonRoot := true
	onMismatch := corev1.FSGroupChangeOnRootMismatch
	return &corev1.PodSecurityContext{
		RunAsUser:           &id,
		RunAsGroup:          &id,
		FSGroup:             &id,
		RunAsNonRoot:        &nonRoot,
		FSGroupChangePolicy: &onMismatch,
		SeccompProfile:      &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

func containerSecurityContext() *corev1.SecurityContext {
	no, yes := false, true
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &no,
		ReadOnlyRootFilesystem:   &yes,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

func emptyDir(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
}

func httpProbe(path string) *corev1.Probe {
	return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromString(httpPortName)}}}
}
