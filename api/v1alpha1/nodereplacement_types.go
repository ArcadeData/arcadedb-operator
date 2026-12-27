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
	"k8s.io/apimachinery/pkg/types"
)

// Steps of status.nodeReplacement, in their order.
const (
	// ReplaceRemovePeer: the peer is being removed from the Raft group. Nothing is deleted yet.
	ReplaceRemovePeer = "RemovePeer"
	// ReplaceDeleteVolumes: the recorded claims are being deleted.
	ReplaceDeleteVolumes = "DeleteVolumes"
	// ReplaceDeletePod: the claims are gone, and the pod that used them is deleted.
	ReplaceDeletePod = "DeletePod"
	// ReplaceWaitForMember: the new member joins and catches up.
	ReplaceWaitForMember = "WaitForMember"
)

// NodeReplacementSpec configures the replacement of a member whose volume was on a node that is gone.
type NodeReplacementSpec struct {
	// enabled lets the operator give such a member an empty volume on another node, from which it resyncs from
	// the others. It deletes the PVCs of the member, also with pvcRetention Retain. A node counts as gone only
	// once its Node object is deleted. Unset means false.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// gracePeriod is how long a member has to be lost before it is replaced. At least 1m.
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="gracePeriod must be at least 1m"
	// +optional
	GracePeriod metav1.Duration `json:"gracePeriod,omitzero"`
}

// LostMember is a member whose volume is on a node that is gone.
type LostMember struct {
	// pod is the name of the member.
	Pod string `json:"pod"`

	// node is the value that the volume of the member asks for.
	Node string `json:"node"`

	// since is when the member was first seen as lost; the grace period counts from it.
	Since metav1.Time `json:"since"`

	// blockedSince is since when a replacement cannot start. It starts anew when the operator could not look for
	// some minutes.
	// +optional
	BlockedSince metav1.Time `json:"blockedSince,omitzero"`

	// blockedSeen is when the operator last looked at the members and found that the replacement cannot start, within 30s.
	// +optional
	BlockedSeen metav1.Time `json:"blockedSeen,omitzero"`

	// holdEnded is true once the replacement could not start for longer than upgradePolicy.stepTimeout, so changes that
	// wait for it go on.
	// +optional
	HoldEnded bool `json:"holdEnded,omitempty"`

	// due is true while the replacement can start, or waits only for a backup or restore that runs. It then goes ahead of the
	// runs that are queued behind that one.
	// +optional
	Due bool `json:"due,omitempty"`

	// droppedAt is when the last attempt to replace the member was dropped, until the next one starts.
	// +optional
	DroppedAt metav1.Time `json:"droppedAt,omitzero"`

	// droppedReason is the reason of the Degraded condition until the next attempt starts: PeerStillPresent, or NodeLost.
	// +optional
	DroppedReason string `json:"droppedReason,omitempty"`

	// droppedMessage says why the last attempt was dropped.
	// +optional
	DroppedMessage string `json:"droppedMessage,omitempty"`

	// othersUpdated says whether every other member runs the update revision. Unset while that was never known.
	// +optional
	OthersUpdated *bool `json:"othersUpdated,omitempty"`
}

// LostClaim is a PersistentVolumeClaim that a replacement may delete.
type LostClaim struct {
	// name of the claim.
	Name string `json:"name"`

	// uid of the claim: a claim of the same name with another uid is never deleted.
	UID types.UID `json:"uid"`

	// volume is the PersistentVolume of the claim, which the operator leaves behind.
	Volume string `json:"volume"`
}

// NodeReplacementState records the replacement of a lost member so it can resume after a restart.
type NodeReplacementState struct {
	// pod is the member being replaced.
	Pod string `json:"pod"`

	// node is the node that is gone, as the volume of the member asks for it.
	Node string `json:"node"`

	// step is RemovePeer, DeleteVolumes, DeletePod or WaitForMember.
	// +kubebuilder:validation:Enum=RemovePeer;DeleteVolumes;DeletePod;WaitForMember
	Step string `json:"step"`

	// startedAt is when the current step started.
	// +optional
	StartedAt metav1.Time `json:"startedAt,omitzero"`

	// unreadSince is since when it cannot be known whether the volume is lost, before the first deletion. After
	// upgradePolicy.stepTimeout the replacement is dropped.
	// +optional
	UnreadSince metav1.Time `json:"unreadSince,omitzero"`

	// unreadSeen is when the operator last found that it cannot be known, within 30s.
	// +optional
	UnreadSeen metav1.Time `json:"unreadSeen,omitzero"`

	// claims are the claims that may be deleted.
	// +optional
	Claims []LostClaim `json:"claims,omitempty"`

	// podUID is the uid of the pod to delete; empty when there was no pod.
	// +optional
	PodUID types.UID `json:"podUID,omitempty"`

	// timedOut is true once a step after the first deletion took longer than upgradePolicy.stepTimeout. The replacement
	// goes on, and other changes do not wait for it any more.
	// +optional
	TimedOut bool `json:"timedOut,omitempty"`

	// othersUpdated is that of the lostMembers entry, which goes once the first claim is deleted.
	// +optional
	OthersUpdated *bool `json:"othersUpdated,omitempty"`
}
