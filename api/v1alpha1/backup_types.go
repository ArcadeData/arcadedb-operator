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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// Phases of ArcadeDBBackup and ArcadeDBRestore runs.
const (
	PhasePending         = "Pending"
	PhaseRunning         = "Running"
	PhaseSucceeded       = "Succeeded"
	PhasePartiallyFailed = "PartiallyFailed"
	PhaseFailed          = "Failed"
)

// ConditionSucceeded is the condition of ArcadeDBBackup and ArcadeDBRestore: Unknown while the run waits or works, with
// what it waits for, then True when every database succeeded and False otherwise, with the reason.
const ConditionSucceeded = "Succeeded"

// Values of DatabaseResult.Result.
const (
	ResultSucceeded = "Succeeded"
	ResultFailed    = "Failed"
)

// S3Destination is an S3 (or S3-compatible) location and how to reach it. All references are in the
// namespace of the resource that holds the destination.
// +kubebuilder:validation:XValidation:rule="has(self.credentialsSecretRef) != has(self.serviceAccountName)",message="set exactly one of credentialsSecretRef and serviceAccountName"
type S3Destination struct {
	// bucket is the bucket name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	// +required
	Bucket string `json:"bucket"`

	// prefix is prepended to every object key.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// region of the bucket. When it is unset, the region in the environment of the Job is used, and without one
	// us-east-1 if endpoint is set. AWS itself needs a region.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Region string `json:"region,omitempty"`

	// endpoint of an S3-compatible service; the AWS endpoint of the region is used when unset.
	// +kubebuilder:validation:MaxLength=2048
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// forcePathStyle addresses the bucket in the path instead of the host name.
	// +optional
	ForcePathStyle bool `json:"forcePathStyle,omitempty"`

	// credentialsSecretRef names a Secret with the keys accessKeyId and secretAccessKey, and
	// optionally sessionToken. Exactly one of this and serviceAccountName must be set.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`

	// serviceAccountName names the ServiceAccount the Job runs as (IRSA, workload identity).
	// Exactly one of this and credentialsSecretRef must be set.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}

// DatabaseResult is the outcome of one database in a run.
type DatabaseResult struct {
	// name is the database as it is called in the cluster (backup) or in the archive (restore).
	Name string `json:"name"`

	// targetName is the name a restored database got.
	// +optional
	TargetName string `json:"targetName,omitempty"`

	// result is the outcome for this database (for example Succeeded or Failed).
	// +optional
	Result string `json:"result,omitempty"`

	// size of the archive in bytes.
	// +optional
	Size int64 `json:"size,omitempty"`

	// sha256 of the archive, hex encoded.
	// +optional
	SHA256 string `json:"sha256,omitempty"`

	// key is the object key of the archive.
	// +optional
	Key string `json:"key,omitempty"`

	// message explains a failure or a warning.
	// +optional
	Message string `json:"message,omitempty"`

	// leftOnNode names the pods, separated by commas, whose data volume holds or may hold an archive
	// this run did not delete.
	// +optional
	LeftOnNode string `json:"leftOnNode,omitempty"`
}

// RunStatus is the observed state shared by ArcadeDBBackup and ArcadeDBRestore.
type RunStatus struct {
	// phase of the run.
	// +kubebuilder:validation:Enum=Pending;Running;Succeeded;PartiallyFailed;Failed
	// +optional
	Phase string `json:"phase,omitempty"`

	// startTime is when the run left Pending.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// endTime is when the run finished.
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`

	// location is the S3 location of the run, as s3://bucket/key-prefix.
	// +optional
	Location string `json:"location,omitempty"`

	// destination is what the run uses, fixed when it starts: a later change of the default of the
	// cluster does not split a run over two places.
	// +optional
	Destination *S3Destination `json:"destination,omitempty"`

	// jobs is the number of Jobs the run has created, one after the other.
	// +optional
	Jobs int32 `json:"jobs,omitempty"`

	// expectedDatabases is the number of databases the run has to process. The restore of a whole backup
	// learns it from its first Job and has none before; the others know it when they start.
	// +optional
	ExpectedDatabases int32 `json:"expectedDatabases,omitempty"`

	// databasesDigest stands for the list of databases that the first Job of the restore of a whole backup
	// found. A later Job that finds another list restores nothing.
	// +optional
	DatabasesDigest string `json:"databasesDigest,omitempty"`

	// databases is the outcome per database; one without a result has not been processed yet. The list is
	// complete when the run starts, except for the restore of a whole backup: there each Job adds the
	// databases it worked on, and the list is complete when it has expectedDatabases entries.
	// +optional
	Databases []DatabaseResult `json:"databases,omitempty"`

	// conditions represent the current state of the run.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ArcadeDBBackupSpec defines the desired state of ArcadeDBBackup. It is immutable.
type ArcadeDBBackupSpec struct {
	// clusterRef names the ArcadeDBCluster in the same namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	ClusterRef string `json:"clusterRef"`

	// databases to back up; empty means every database, listed when the run starts. A cluster without
	// databases fails the run with the reason NoDatabases: a success would say that something was stored.
	// +kubebuilder:validation:MaxItems=1000
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=256
	// +listType=set
	// +optional
	Databases []string `json:"databases,omitempty"`

	// destination of the archives; defaults to the spec.backup.destination of the cluster.
	// +optional
	Destination *S3Destination `json:"destination,omitempty"`

	// timeout bounds the whole run, from its start on. It must be positive.
	// +kubebuilder:default="12h"
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
}

// ArcadeDBBackupStatus defines the observed state of ArcadeDBBackup.
type ArcadeDBBackupStatus struct {
	RunStatus `json:",inline"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ArcadeDBBackup is the Schema for the arcadedbbackups API
type ArcadeDBBackup struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ArcadeDBBackup
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the spec of a backup is immutable: create a new ArcadeDBBackup"
	// +required
	Spec ArcadeDBBackupSpec `json:"spec"`

	// status defines the observed state of ArcadeDBBackup
	// +optional
	Status ArcadeDBBackupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ArcadeDBBackupList contains a list of ArcadeDBBackup
type ArcadeDBBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ArcadeDBBackup `json:"items"`
}

// RunRef identifies the backup or restore that holds the claim on a cluster.
type RunRef struct {
	// kind is ArcadeDBBackup or ArcadeDBRestore.
	// +kubebuilder:validation:Enum=ArcadeDBBackup;ArcadeDBRestore
	Kind string `json:"kind"`

	// name of the run in the namespace of the cluster.
	Name string `json:"name"`

	// uid of the run, so a re-created object of the same name is not mistaken for it.
	UID types.UID `json:"uid"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ArcadeDBBackup{}, &ArcadeDBBackupList{})
		return nil
	})
}
