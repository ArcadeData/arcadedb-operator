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
	// ConditionTLSReady is present with spec.tls and for as long as any member uses TLS. It is False, with a
	// reason, while the certificate cannot be used or a change waits for the allow-full-restart annotation.
	ConditionTLSReady = "TLSReady"
	// ConditionMonitoringReady is present while spec.monitoring is on, and until the ServiceMonitor is deleted after that. It is
	// about the ServiceMonitor only: True does not say that Prometheus scrapes the members.
	ConditionMonitoringReady = "MonitoringReady"
)

// Sources of the token in status.clusterToken.source.
const (
	// TokenDerived: no token is set; the server derives one from the root password (the default).
	TokenDerived = "Derived"
	// TokenGenerated: the operator generated the token and keeps it in a Secret of its own.
	TokenGenerated = "Generated"
	// TokenSecret: the token comes from the Secret named by spec.ha.clusterToken.secretName.
	TokenSecret = "Secret"
	// TokenExtraArgs: the token is set by an extra argument (clusters that predate spec.ha.clusterToken).
	TokenExtraArgs = "ExtraArgs"
)

// Steps of status.fullRestart.
const (
	// FullRestartStopping: the members that do not run the new template are about to be stopped, all at once. The
	// StatefulSet keeps its replicas: members that still stop while others start cannot form a second majority.
	FullRestartStopping = "Stopping"
	// FullRestartStarting: every member was stopped, and they start on the new template.
	FullRestartStarting = "Starting"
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
// +kubebuilder:validation:XValidation:rule="!has(self.tls) || !has(self.ha.extraArgs) || !self.ha.extraArgs.exists(a, a.startsWith('-Darcadedb.ssl.') || a.startsWith('-Darcadedb.ha.tls.'))",message="ha.extraArgs may not set arcadedb.ssl.* or arcadedb.ha.tls.* when spec.tls is set: the operator sets them from spec.tls (use spec.tls.replication to leave replication in clear)"
// +kubebuilder:validation:XValidation:rule="!has(self.ha.clusterToken) || !has(self.ha.extraArgs) || !self.ha.extraArgs.exists(a, a.startsWith('-Darcadedb.ha.clusterToken'))",message="ha.extraArgs may not set arcadedb.ha.clusterToken* when spec.ha.clusterToken is set: use spec.ha.clusterToken.secretName for your own token"
// +kubebuilder:validation:XValidation:rule="!(has(self.upgradePolicy) && has(self.upgradePolicy.preUpgradeBackup) && self.upgradePolicy.preUpgradeBackup) || has(self.backup)",message="upgradePolicy.preUpgradeBackup needs spec.backup"
// +kubebuilder:validation:XValidation:rule="!(has(self.monitoring) && has(self.monitoring.enabled) && self.monitoring.enabled) || !has(self.ha.extraArgs) || !self.ha.extraArgs.exists(a, a.startsWith('-Darcadedb.serverMetrics=') || a.startsWith('-Darcadedb.serverMetrics.prometheus.'))",message="ha.extraArgs may not set arcadedb.serverMetrics or arcadedb.serverMetrics.prometheus.* when spec.monitoring is enabled: the operator sets them (use spec.monitoring.credentialsSecret to ask for a login)"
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

	// tls encrypts HTTPS and, unless tls.replication is false, the Raft replication between members.
	// The certificate comes from a Secret (tls.secretName) or is requested from cert-manager
	// (tls.issuerRef); the Secret needs tls.crt, tls.key and ca.crt.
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
	// The exception to Retain is nodeReplacement: turning it on is also the consent to delete the volume claims of
	// a member whose node is gone, as the new pod needs a claim of the same name.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	// +optional
	PVCRetention string `json:"pvcRetention,omitempty"`

	// nodeReplacement replaces a member whose volume was on a node that is gone. Off when unset.
	// +optional
	NodeReplacement *NodeReplacementSpec `json:"nodeReplacement,omitempty"`

	// monitoring lets Prometheus collect the metrics of the members. Off when unset.
	// +optional
	Monitoring *MonitoringSpec `json:"monitoring,omitempty"`
}

// MonitoringSpec configures the metrics of the members.
type MonitoringSpec struct {
	// enabled turns on the /prometheus endpoint of every member and creates a ServiceMonitor for them, which needs the
	// Prometheus Operator. Changing it restarts the members one at a time.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// credentialsSecret names a Secret with the keys username and password, which Prometheus logs in with. The operator
	// does not read it. When unset, the endpoint needs no login: whoever reaches the HTTP port can read the
	// metrics, which show the names of the databases.
	// Setting or unsetting it restarts the members one at a time.
	// +kubebuilder:validation:MinLength=1
	// +optional
	CredentialsSecret string `json:"credentialsSecret,omitempty"`

	// labels are added to the ServiceMonitor, for a Prometheus that selects by label. They do not replace the
	// labels the operator sets.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`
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
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=4096
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`

	// clusterToken gives the cluster a token of its own, which authenticates the members to each other.
	// Unset on a new cluster, the operator generates a token. Unset on a cluster from before tokens existed, the
	// server derives the token from the root password. Set it, even as an empty object, to ask for one that does
	// not change with the password: the operator then generates the token, or reads it from clusterToken.secretName.
	// +optional
	ClusterToken *ClusterTokenSpec `json:"clusterToken,omitempty"`
}

// ClusterTokenSpec configures the cluster token.
type ClusterTokenSpec struct {
	// secretName is a Secret that holds the token under the key clusterToken. When unset the operator
	// generates a token and keeps it in the Secret <name>-cluster-token.
	// +kubebuilder:validation:MinLength=1
	// +optional
	SecretName string `json:"secretName,omitempty"`
}

// TLSSpec configures TLS. Exactly one of secretName and issuerRef must be set.
// +kubebuilder:validation:XValidation:rule="has(self.secretName) != has(self.issuerRef)",message="set exactly one of secretName (a Secret you manage) and issuerRef (a cert-manager issuer)"
// +kubebuilder:validation:XValidation:rule="!has(self.extraDnsNames) || has(self.issuerRef)",message="extraDnsNames only applies with issuerRef: with secretName the names are those of your certificate"
type TLSSpec struct {
	// secretName is a Secret you manage, with tls.crt (the certificate first, then its intermediates), tls.key
	// and ca.crt (the CAs the members trust). Use it instead of issuerRef.
	// +kubebuilder:validation:MinLength=1
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// issuerRef names a cert-manager issuer. The operator then owns a Certificate for the members and
	// the Services, written to the Secret <name>-tls-source. The issuer must provide ca.crt, which an
	// ACME issuer does not. Use it instead of secretName.
	// +optional
	IssuerRef *IssuerRef `json:"issuerRef,omitempty"`

	// extraDnsNames are DNS names added to the Certificate, for example the name of an Ingress.
	// Only with issuerRef.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=253
	// +optional
	ExtraDNSNames []string `json:"extraDnsNames,omitempty"`

	// replication encrypts the Raft replication between members, with certificates that both sides verify.
	// Unset means true; false leaves the replication in clear and encrypts HTTPS only.
	// +kubebuilder:default=true
	// +optional
	Replication *bool `json:"replication,omitempty"`
}

// IssuerRef names a cert-manager issuer.
type IssuerRef struct {
	// name of the issuer.
	// +kubebuilder:validation:MinLength=1
	// +required
	Name string `json:"name"`

	// kind of the issuer: Issuer (in the namespace of the cluster) or ClusterIssuer.
	// +kubebuilder:default=Issuer
	// +optional
	Kind string `json:"kind,omitempty"`

	// group of the issuer.
	// +kubebuilder:default="cert-manager.io"
	// +optional
	Group string `json:"group,omitempty"`
}

// TLSStatus is the TLS configuration the members run on, recorded before the pod template follows it.
type TLSStatus struct {
	// source is the spec.tls the copy was made from, so a change of it is noticed. It is only ever a verbatim
	// copy of a spec.tls the API server accepted, so it carries the same rules.
	// +optional
	Source TLSSpec `json:"source,omitzero"`

	// secretName is the copy of the certificate that the pod template refers to.
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// notAfter is the expiry of the certificate in that copy.
	// +optional
	NotAfter metav1.Time `json:"notAfter,omitzero"`

	// https is true when the members serve HTTPS.
	// +optional
	HTTPS bool `json:"https,omitempty"`

	// replication is true when the Raft replication between the members is encrypted.
	// +optional
	Replication bool `json:"replication,omitempty"`
}

// ClusterTokenStatus is the token the members run on.
type ClusterTokenStatus struct {
	// source is Derived, Generated, Secret or ExtraArgs.
	// +kubebuilder:validation:Enum=Derived;Generated;Secret;ExtraArgs
	// +optional
	Source string `json:"source,omitempty"`

	// secretName is the copy of the token that the pod template refers to; empty for Derived and ExtraArgs.
	// +optional
	SecretName string `json:"secretName,omitempty"`
}

// SecurityRoll is the rolling restart in progress that applies a change of TLS or token.
type SecurityRoll struct {
	// kind says which change the roll applies.
	Kind string `json:"kind"`

	// revision is the pod template revision the roll is moving the members to.
	Revision string `json:"revision"`
}

// FullRestartState records a change that needs every member stopped at once, so that it can resume
// after a restart of the operator and be undone.
type FullRestartState struct {
	// kind says which change the restart applies.
	Kind string `json:"kind"`

	// previousTLS is the TLS configuration to go back to when the restart is undone.
	// +optional
	PreviousTLS *TLSStatus `json:"previousTLS,omitempty"`

	// previousToken is the token to go back to when the restart is undone.
	// +optional
	PreviousToken *ClusterTokenStatus `json:"previousToken,omitempty"`

	// step is Stopping or Starting.
	// +kubebuilder:validation:Enum=Stopping;Starting
	Step string `json:"step"`

	// revision is the pod template revision the members start on. It is recorded before a member is stopped, and the
	// pod template stays as it is from then on, until the restart has succeeded or another one replaces it.
	// +optional
	Revision string `json:"revision,omitempty"`

	// settingsOnly is true when only the settings of TLS and token go into the pod template, as a node replacement holds the
	// other changes. It is decided when the restart starts.
	// +optional
	SettingsOnly bool `json:"settingsOnly,omitempty"`

	// image is the ArcadeDB image that the pod template keeps with settingsOnly. A StatefulSet that somebody deletes during the
	// restart is created again with it.
	// +optional
	Image string `json:"image,omitempty"`

	// startedAt is when the current step started.
	// +optional
	StartedAt metav1.Time `json:"startedAt,omitzero"`

	// failed is true when the members were not back within upgradePolicy.stepTimeout. Members that come back later still
	// complete the restart; until then any change of the spec, with the annotation, starts another one.
	// +optional
	Failed bool `json:"failed,omitempty"`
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

	// stepTimeout bounds one step of an upgrade, a scale-down, a full restart or a node replacement, and the wait for
	// the start of the backup before an upgrade. At least 1m.
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="stepTimeout must be at least 1m"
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
	// https is true when the member serves HTTPS. For a member without a pod it is what its pod will serve.
	HTTPS bool `json:"https,omitempty"`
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
	// startedAt is set, and stored, right before the removal of the peer is first requested.
	// The leader must confirm the removal before the StatefulSet shrinks; the cluster is Degraded once it has not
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
	// frozen is true while the step clock stands still for a node replacement. startedAt is set anew when it ends.
	// +optional
	Frozen bool `json:"frozen,omitempty"`
	// pausedFor are the members that were not settled when the upgrade was paused. The pause ends by itself only when
	// exactly one is listed, and that one is then replaced or scaled away. The list is cleared once a member of it
	// has settled without that.
	// +listType=set
	// +optional
	PausedFor []string `json:"pausedFor,omitempty"`
	// resumes is true from the end of that replacement or scale-down until the upgrade goes on.
	// +optional
	Resumes bool `json:"resumes,omitempty"`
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

	// lostMembers are the members whose volume is on a node that is gone. Only with spec.nodeReplacement.enabled.
	// +listType=map
	// +listMapKey=pod
	// +optional
	LostMembers []LostMember `json:"lostMembers,omitempty"`

	// nodeReplacement is set while a lost member is being replaced.
	// +optional
	NodeReplacement *NodeReplacementState `json:"nodeReplacement,omitempty"`

	// activeRun is the backup or restore that holds the claim on the cluster. Runs and topology
	// changes exclude each other through it.
	// +optional
	ActiveRun *RunRef `json:"activeRun,omitempty"`

	// tls is the TLS configuration the members run on, with the expiry of the certificate.
	// +optional
	TLS *TLSStatus `json:"tls,omitempty"`

	// clusterToken is the token the members run on.
	// +optional
	ClusterToken *ClusterTokenStatus `json:"clusterToken,omitempty"`

	// securityRoll is set while a rolling restart applies a change of TLS or token.
	// +optional
	SecurityRoll *SecurityRoll `json:"securityRoll,omitempty"`

	// fullRestart is set from the start of a restart of all members at once until it has succeeded or was undone.
	// +optional
	FullRestart *FullRestartState `json:"fullRestart,omitempty"`

	// retiredSecrets are copies of certificates and tokens that no pod refers to any more and that the
	// operator deletes once it has made sure of that.
	// +listType=set
	// +optional
	RetiredSecrets []string `json:"retiredSecrets,omitempty"`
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
