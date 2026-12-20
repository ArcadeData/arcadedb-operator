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
)

// S3Source is a backup in S3 that needs no ArcadeDBBackup object, because those are lost with the namespace.
type S3Source struct {
	S3Destination `json:",inline"`

	// path is the full prefix of the backup: <prefix>/<namespace>/<cluster>/<backup name>-<short uid>. It is
	// used as it is: the prefix beside it is not put in front.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	// +required
	Path string `json:"path"`
}

// RestoreSource says where the archives come from. Exactly one of backupRef and s3 must be set.
// +kubebuilder:validation:XValidation:rule="has(self.backupRef) != has(self.s3)",message="set exactly one of backupRef and s3"
type RestoreSource struct {
	// backupRef names an ArcadeDBBackup in the same namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	BackupRef string `json:"backupRef,omitempty"`

	// s3 is a backup identified by its location.
	// +optional
	S3 *S3Source `json:"s3,omitempty"`
}

// RestoreDatabase selects one archive and the name it is restored under.
type RestoreDatabase struct {
	// name of the database in the backup.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	Name string `json:"name"`

	// targetName is the name of the restored database; defaults to name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +optional
	TargetName string `json:"targetName,omitempty"`
}

// ArcadeDBRestoreSpec defines the desired state of ArcadeDBRestore. It is immutable.
type ArcadeDBRestoreSpec struct {
	// clusterRef names the ArcadeDBCluster in the same namespace that receives the databases.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	ClusterRef string `json:"clusterRef"`

	// source of the archives.
	// +required
	Source RestoreSource `json:"source"`

	// databases to restore; empty means every archive of the source.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:XValidation:rule="self.all(a, self.exists_one(b, (has(b.targetName) ? b.targetName : b.name) == (has(a.targetName) ? a.targetName : a.name)))",message="two databases restore to the same target name"
	// +optional
	Databases []RestoreDatabase `json:"databases,omitempty"`

	// timeout bounds the whole run.
	// +kubebuilder:default="12h"
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
}

// ArcadeDBRestoreStatus defines the observed state of ArcadeDBRestore.
type ArcadeDBRestoreStatus struct {
	RunStatus `json:",inline"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ArcadeDBRestore is the Schema for the arcadedbrestores API
type ArcadeDBRestore struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ArcadeDBRestore
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the spec of a restore is immutable: create a new ArcadeDBRestore"
	// +required
	Spec ArcadeDBRestoreSpec `json:"spec"`

	// status defines the observed state of ArcadeDBRestore
	// +optional
	Status ArcadeDBRestoreStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ArcadeDBRestoreList contains a list of ArcadeDBRestore
type ArcadeDBRestoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ArcadeDBRestore `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ArcadeDBRestore{}, &ArcadeDBRestoreList{})
		return nil
	})
}
