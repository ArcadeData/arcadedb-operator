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

// ConditionScheduled is the condition of ArcadeDBBackupSchedule: True while it creates backups, with the next due time,
// and False with the reason when it does not.
const ConditionScheduled = "Scheduled"

// ArcadeDBBackupScheduleSpec defines the desired state of ArcadeDBBackupSchedule.
type ArcadeDBBackupScheduleSpec struct {
	// schedule is a cron expression with the five fields minute, hour, day of month, month and day of week. A time zone
	// in it (TZ= or CRON_TZ=) is refused: timeZone is the place for it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	Schedule string `json:"schedule"`

	// timeZone is an IANA time zone name; UTC when unset. A time that the change to daylight saving time leaves out
	// gives no run, and one that occurs twice gives a run the first time only.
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
	// lastScheduleTime is the due time of the last backup that was created.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`

	// lastSkippedTime is the last due time without a backup because the one before was still active.
	// +optional
	LastSkippedTime *metav1.Time `json:"lastSkippedTime,omitempty"`

	// lastSuccessfulTime is the end time of the last backup of the cluster that Succeeded.
	// +optional
	LastSuccessfulTime *metav1.Time `json:"lastSuccessfulTime,omitempty"`

	// active is the backup of this schedule that has not finished, if any.
	// +optional
	Active *RunRef `json:"active,omitempty"`

	// lastRun is the result of the last finished backup of the cluster. It stays when the history limits delete the backup.
	// +optional
	LastRun *ScheduledRunResult `json:"lastRun,omitempty"`

	// counting says which cluster the results above are about, and from when on due times count.
	// +optional
	Counting *ScheduleCounting `json:"counting,omitempty"`

	// conditions represent the current state of the schedule.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ScheduledRunResult is what a schedule remembers of a finished backup.
type ScheduledRunResult struct {
	// name of the ArcadeDBBackup, which may be deleted by now.
	Name string `json:"name"`

	// scheduleTime is the due time of the backup.
	ScheduleTime metav1.Time `json:"scheduleTime"`

	// phase the backup ended with.
	Phase string `json:"phase"`

	// reason the backup ended with.
	// +optional
	Reason string `json:"reason,omitempty"`

	// message explains the reason when the backup ended for another one than the results of its databases.
	// +optional
	Message string `json:"message,omitempty"`

	// durationSeconds is the time from the start of the backup to its end; 0 when it never started.
	// +optional
	DurationSeconds int64 `json:"durationSeconds,omitempty"`

	// bytes is the size of all archives of the backup.
	// +optional
	Bytes int64 `json:"bytes,omitempty"`

	// failedDatabases is the number of databases that were not backed up. It is 0 only when the backup Succeeded: one that
	// failed before it had a list of databases counts the databases of its spec, or 1 when the spec names none.
	// +optional
	FailedDatabases int32 `json:"failedDatabases,omitempty"`

	// failedDatabaseNames names the first of them.
	// +kubebuilder:validation:MaxItems=5
	// +listType=atomic
	// +optional
	FailedDatabaseNames []string `json:"failedDatabaseNames,omitempty"`
}

// ScheduleCounting is what the due times of a schedule are counted with.
type ScheduleCounting struct {
	// clusterRef, schedule and timeZone are the ones of the spec the schedule was last handled with.
	ClusterRef string `json:"clusterRef"`
	Schedule   string `json:"schedule"`
	// +optional
	TimeZone string `json:"timeZone,omitempty"`

	// from is when the schedule was created, resumed, or got another clusterRef, schedule or timeZone, or when the clock
	// turned out to have been ahead. A time that was due before never gives a run. It is unset while the schedule is
	// suspended or invalid.
	// +optional
	From *metav1.Time `json:"from,omitempty"`

	// overdueSince is set when from changed while two due times had passed without a success, to the time they were counted
	// from. A success, a suspension or another clusterRef removes it.
	// +optional
	OverdueSince *metav1.Time `json:"overdueSince,omitempty"`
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
