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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// Condition types reported in ArcadeDBCluster.status.conditions.
const (
	ConditionAvailable   = "Available"
	ConditionProgressing = "Progressing"
	ConditionUpgrading   = "Upgrading"
	ConditionDegraded    = "Degraded"
	ConditionQuorumLost  = "QuorumLost"
	// ConditionBackupFailing is True when the last finished run of a backup schedule of the cluster
	// was not Succeeded, or no run has succeeded for two schedule intervals.
	ConditionBackupFailing = "BackupFailing"
)

// PVCRetention values.
const (
	PVCRetain = "Retain"
	PVCDelete = "Delete"
)

// DefaultImageRepository is the image repository used when spec.image is not set.
const DefaultImageRepository = "arcadedata/arcadedb"

// ArcadeDBClusterSpec defines the desired state of ArcadeDBCluster.
// +kubebuilder:validation:XValidation:rule="has(self.image) || has(self.version)",message="one of image or version must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.tls)",message="TLS arrives in a later phase; operator-to-pod traffic is plain HTTP in phase 1"
// +kubebuilder:validation:XValidation:rule="!(has(self.upgradePolicy) && has(self.upgradePolicy.preUpgradeBackup) && self.upgradePolicy.preUpgradeBackup) || has(self.backup)",message="upgradePolicy.preUpgradeBackup needs spec.backup"
type ArcadeDBClusterSpec struct {
	// image is the full container image. It takes precedence over version.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Image string `json:"image,omitempty"`

	// version is the ArcadeDB release (for example 26.12.1); the image is arcadedata/arcadedb:<version>.
	// Used when image is not set.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Version string `json:"version,omitempty"`

	// replicas is the number of cluster members.
	// +kubebuilder:validation:Minimum=1
	// +required
	Replicas int32 `json:"replicas"`

	// resources are the compute resources of each ArcadeDB container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitzero"`

	// storage configures the persistent volumes of each member. Immutable after creation:
	// the volume claim templates of a StatefulSet cannot change.
	// +kubebuilder:default={}
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storage is immutable: the volumes of the StatefulSet cannot change after creation"
	// +optional
	Storage StorageSpec `json:"storage,omitzero"`

	// ha configures the Raft cluster. ha.clusterName is immutable after creation.
	// +kubebuilder:default={}
	// +kubebuilder:validation:XValidation:rule="(has(self.clusterName) ? self.clusterName : '') == (has(oldSelf.clusterName) ? oldSelf.clusterName : '')",message="ha.clusterName is immutable: the members of a running Raft group cannot change its name"
	// +optional
	HA HASpec `json:"ha,omitzero"`

	// credentialsSecret names the Secret holding the root password of the cluster.
	// +kubebuilder:validation:MinLength=1
	// +required
	CredentialsSecret string `json:"credentialsSecret"`

	// tls enables TLS on the HTTP port with a certificate from a Secret. Not available in
	// phase 1: a cluster that sets it is rejected.
	// +optional
	TLS *TLSSpec `json:"tls,omitempty"`

	// topology controls how members are spread over failure domains.
	// +kubebuilder:default={}
	// +optional
	Topology TopologySpec `json:"topology,omitzero"`

	// podDisruptionBudget configures the PodDisruptionBudget of the cluster.
	// +kubebuilder:default={}
	// +optional
	PodDisruptionBudget PDBSpec `json:"podDisruptionBudget,omitzero"`

	// upgradePolicy configures rolling upgrades.
	// +kubebuilder:default={}
	// +optional
	UpgradePolicy UpgradePolicy `json:"upgradePolicy,omitzero"`

	// backup holds the defaults of the backups of this cluster. It does not touch the pod template.
	// +optional
	Backup *BackupDefaults `json:"backup,omitempty"`

	// pvcRetention decides what happens to the volumes of the members.
	// Retain (default): the volumes are kept when the cluster is deleted and when a
	// member is removed by a scale-down; a later scale-up reuses them.
	// Delete: the volumes are deleted with the cluster (by the StatefulSet's
	// persistentVolumeClaimRetentionPolicy.whenDeleted), and the volumes of a member
	// removed by a scale-down are deleted by the operator once the member is out of
	// the Raft group and its pod is gone. Changing it takes effect on the next scale-down
	// and on the StatefulSet's deletion policy right away.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	// +optional
	PVCRetention string `json:"pvcRetention,omitempty"`
}

// BackupDefaults are the defaults of the backups of a cluster.
type BackupDefaults struct {
	// destination is used by backups that set none, and by the backup taken before an upgrade.
	// +required
	Destination S3Destination `json:"destination"`
}

// TopologySpec controls the placement of members.
type TopologySpec struct {
	// zoneSpread spreads members over zones. When unset it is on if replicas is 3 or more.
	// +optional
	ZoneSpread *bool `json:"zoneSpread,omitempty"`
}

// PDBSpec configures the PodDisruptionBudget.
type PDBSpec struct {
	// enabled creates the PodDisruptionBudget.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// maxUnavailable is the number of members that may be voluntarily disrupted at once.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	// +optional
	MaxUnavailable int32 `json:"maxUnavailable,omitempty"`
}

// StorageSpec configures persistent volumes.
type StorageSpec struct {
	// storageClassName of the volumes; the cluster default is used when unset.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// size of the database volume.
	// +kubebuilder:default="10Gi"
	// +optional
	Size resource.Quantity `json:"size,omitzero"`

	// backupsSize is the size of the backups volume; no backups volume is created when unset.
	// +optional
	BackupsSize *resource.Quantity `json:"backupsSize,omitempty"`
}

// HASpec configures the Raft cluster.
type HASpec struct {
	// clusterName is the Raft cluster name; defaults to the resource name when unset. Immutable.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`

	// extraArgs are appended to the ArcadeDB server arguments.
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
}

// TLSSpec configures TLS.
type TLSSpec struct {
	// secretName is a Secret holding the TLS certificate and key.
	// +kubebuilder:validation:MinLength=1
	// +required
	SecretName string `json:"secretName"`
}

// UpgradePolicy configures rolling upgrades.
type UpgradePolicy struct {
	// preUpgradeBackup takes a backup of every database before an upgrade that changes the image. Until it
	// has succeeded the pods keep their template, also the changes of it that have nothing to do with the
	// image. When it fails, or does not start within stepTimeout, the upgrade is paused, whatever
	// pauseOnFailure says, until the annotation arcadedb.com/resume-upgrade asks for another try. Needs
	// spec.backup (enforced on the cluster spec, where both fields are visible).
	// +optional
	PreUpgradeBackup bool `json:"preUpgradeBackup,omitempty"`

	// pauseOnFailure pauses the upgrade when a step fails instead of continuing. Unset means true.
	// +kubebuilder:default=true
	// +optional
	PauseOnFailure *bool `json:"pauseOnFailure,omitempty"`

	// maxLag is the largest replication lag, in log entries, a member may have before the next step.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=0
	// +optional
	MaxLag int64 `json:"maxLag,omitempty"`

	// stepTimeout bounds one upgrade step.
	// +kubebuilder:default="10m"
	// +optional
	StepTimeout metav1.Duration `json:"stepTimeout,omitzero"`
}

// ShouldPauseOnFailure reports whether a failed upgrade step pauses the upgrade (the default).
func (p UpgradePolicy) ShouldPauseOnFailure() bool {
	return p.PauseOnFailure == nil || *p.PauseOnFailure
}

// MemberStatus is the observed state of one cluster member.
type MemberStatus struct {
	Pod    string `json:"pod"`
	PeerID string `json:"peerId,omitempty"`
	// leaderId is the peer id of the leader this member reports; empty until it heard from one.
	LeaderID     string   `json:"leaderId,omitempty"`
	Version      string   `json:"version,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	AppliedIndex int64    `json:"appliedIndex,omitempty"`
	Lag          int64    `json:"lag,omitempty"`
	Ready        bool     `json:"ready"`
}

// ScaleDownState records the progress of a scale-down so it can resume after a restart.
type ScaleDownState struct {
	TargetReplicas int32 `json:"targetReplicas"`
	// removing is the pod being removed.
	Removing string `json:"removing,omitempty"`
	Step     string `json:"step,omitempty"`
	// transferTarget is the pod the leadership was last requested to move to.
	// +optional
	TransferTarget string `json:"transferTarget,omitempty"`
	// startedAt is when the removal of the peer was first requested. The leader must
	// confirm it before the StatefulSet shrinks; the cluster is Degraded once it has not
	// for longer than upgradePolicy.stepTimeout.
	// +optional
	StartedAt metav1.Time `json:"startedAt,omitzero"`
}

// UpgradeState records the progress of an upgrade so it can resume after a restart.
type UpgradeState struct {
	TargetRevision string `json:"targetRevision"`
	Step           string `json:"step,omitempty"`
	CurrentPod     string `json:"currentPod,omitempty"`
	// startedAt is when the current step started; the step times out stepTimeout after it.
	StartedAt metav1.Time `json:"startedAt,omitzero"`
	// transferTarget is the pod the leadership was last requested to move to.
	// +optional
	TransferTarget string `json:"transferTarget,omitempty"`
	// timedOut lists the pods whose step timed out and that the upgrade moved past
	// (upgradePolicy.pauseOnFailure false). The cluster is Degraded while it is not empty.
	// +listType=set
	// +optional
	TimedOut []string `json:"timedOut,omitempty"`
}

// Phases of status.preUpgrade.
const (
	// PreUpgradeBackup: the backup is wanted and has not succeeded. The pods keep their template.
	PreUpgradeBackup = "Backup"
	// PreUpgradePaused: the backup did not succeed or is gone. The pods keep their template until a new attempt.
	PreUpgradePaused = "Paused"
	// PreUpgradeReady: the backup succeeded, and the upgrade has not started yet.
	PreUpgradeReady = "Ready"
	// PreUpgradeStarted: the upgrade the backup was taken for is under way.
	PreUpgradeStarted = "Started"
)

// PreUpgradeState is the backup taken before an upgrade that changes the image.
type PreUpgradeState struct {
	// image is the image the cluster is to be upgraded to. It follows the spec until the upgrade is complete.
	Image string `json:"image"`
	// backupName is the ArcadeDBBackup of the current attempt. It is stored before that object is created.
	BackupName string `json:"backupName"`
	// backupUID is set once the backup exists, so that one that was deleted is not created again.
	// +optional
	BackupUID types.UID `json:"backupUID,omitempty"`
	// phase is Backup, Paused, Ready or Started.
	// +kubebuilder:validation:Enum=Backup;Paused;Ready;Started
	Phase string `json:"phase"`
	// keptImage is the image the pods keep until the backup has succeeded.
	// +optional
	KeptImage string `json:"keptImage,omitempty"`
	// startedAt is when the wait for the start of the backup began. The upgrade is paused when it takes longer than
	// upgradePolicy.stepTimeout. The time moves on while another run, a scale-down or a restart of pods is at work.
	// +optional
	StartedAt metav1.Time `json:"startedAt,omitzero"`
	// notStarted is true when the upgrade is paused because the backup did not start in time. The upgrade goes on
	// by itself if that backup starts after all.
	// +optional
	NotStarted bool `json:"notStarted,omitempty"`
	// message says why the upgrade is paused.
	// +optional
	Message string `json:"message,omitempty"`
	// resumed is true from a new attempt until the annotation that asked for it is removed, so that it asks for one only.
	// +optional
	Resumed bool `json:"resumed,omitempty"`
}

// ArcadeDBClusterStatus defines the observed state of ArcadeDBCluster.
type ArcadeDBClusterStatus struct {
	// phase is a short summary of the cluster state.
	// +optional
	Phase string `json:"phase,omitempty"`

	// leader is the pod currently leading the Raft group.
	// +optional
	Leader string `json:"leader,omitempty"`

	// members is the observed state of each member.
	// +listType=map
	// +listMapKey=pod
	// +optional
	Members []MemberStatus `json:"members,omitempty"`

	// conditions represent the current state of the ArcadeDBCluster resource
	// (Available, Progressing, Upgrading, Degraded, QuorumLost, BackupFailing).
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the generation the status was computed from.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// initialPeers is the number of peers the cluster was bootstrapped with.
	// +optional
	InitialPeers int32 `json:"initialPeers,omitempty"`

	// scaleDown is set while a scale-down is in progress.
	// +optional
	ScaleDown *ScaleDownState `json:"scaleDown,omitempty"`

	// upgrade is set while an upgrade is in progress.
	// +optional
	Upgrade *UpgradeState `json:"upgrade,omitempty"`

	// preUpgrade is set from the moment an upgrade needs a backup first (upgradePolicy.preUpgradeBackup)
	// until that upgrade is complete or no longer wanted.
	// +optional
	PreUpgrade *PreUpgradeState `json:"preUpgrade,omitempty"`

	// lastCompletedImage is the last image that every member ran with no upgrade open. Going back to it
	// during an upgrade needs no backup.
	// +optional
	LastCompletedImage string `json:"lastCompletedImage,omitempty"`

	// activeRun is the backup or restore that holds the claim on the cluster. Runs and topology
	// changes exclude each other through it.
	// +optional
	ActiveRun *RunRef `json:"activeRun,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Leader",type=string,JSONPath=`.status.leader`
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ArcadeDBCluster is the Schema for the arcadedbclusters API
type ArcadeDBCluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ArcadeDBCluster
	// +required
	Spec ArcadeDBClusterSpec `json:"spec"`

	// status defines the observed state of ArcadeDBCluster
	// +optional
	Status ArcadeDBClusterStatus `json:"status,omitzero"`
}

// EffectiveImage returns spec.image when set, otherwise the default repository tagged with spec.version.
func (c *ArcadeDBCluster) EffectiveImage() string {
	if c.Spec.Image != "" {
		return c.Spec.Image
	}
	return DefaultImageRepository + ":" + c.Spec.Version
}

// +kubebuilder:object:root=true

// ArcadeDBClusterList contains a list of ArcadeDBCluster
type ArcadeDBClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ArcadeDBCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ArcadeDBCluster{}, &ArcadeDBClusterList{})
		return nil
	})
}
