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

// ArcadeDBBackupScheduleSpec defines the desired state of ArcadeDBBackupSchedule.
type ArcadeDBBackupScheduleSpec struct {
	// schedule is a cron expression (five fields).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	Schedule string `json:"schedule"`

	// timeZone is an IANA time zone name; UTC when unset.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	TimeZone string `json:"timeZone,omitempty"`

	// suspend stops new runs; runs already started continue.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// template is the spec of every ArcadeDBBackup the schedule creates.
	// +required
	Template ArcadeDBBackupSpec `json:"template"`

	// successfulHistoryLimit is the number of finished successful backups kept as objects. The archives are never deleted.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=3
	// +optional
	SuccessfulHistoryLimit *int32 `json:"successfulHistoryLimit,omitempty"`

	// failedHistoryLimit is the number of finished failed backups kept as objects. The archives are never deleted.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:default=3
	// +optional
	FailedHistoryLimit *int32 `json:"failedHistoryLimit,omitempty"`
}

// ArcadeDBBackupScheduleStatus defines the observed state of ArcadeDBBackupSchedule.
type ArcadeDBBackupScheduleStatus struct {
	// lastScheduleTime is the last time a backup was created.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`

	// lastSuccessfulTime is the end time of the last backup that Succeeded.
	// +optional
	LastSuccessfulTime *metav1.Time `json:"lastSuccessfulTime,omitempty"`

	// active is the backup of this schedule that has not finished, if any.
	// +optional
	Active *RunRef `json:"active,omitempty"`

	// conditions represent the current state of the schedule.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Schedule",type=string,JSONPath=`.spec.schedule`
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=`.spec.suspend`
// +kubebuilder:printcolumn:name="Last Run",type=date,JSONPath=`.status.lastScheduleTime`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ArcadeDBBackupSchedule is the Schema for the arcadedbbackupschedules API
type ArcadeDBBackupSchedule struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ArcadeDBBackupSchedule
	// +required
	Spec ArcadeDBBackupScheduleSpec `json:"spec"`

	// status defines the observed state of ArcadeDBBackupSchedule
	// +optional
	Status ArcadeDBBackupScheduleStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ArcadeDBBackupScheduleList contains a list of ArcadeDBBackupSchedule
type ArcadeDBBackupScheduleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ArcadeDBBackupSchedule `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ArcadeDBBackupSchedule{}, &ArcadeDBBackupScheduleList{})
		return nil
	})
}
