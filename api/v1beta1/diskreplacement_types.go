// Copyright 2026 Adobe. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v1beta1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	ReplaceDiskLabel     = "kafka.banzaicloud.io/replace-disk"
	CancelDiskLabel      = "kafka.banzaicloud.io/cancel-disk-replacement"
	DiskReplacementOwner = "kafka.banzaicloud.io/disk-replacement-owner"
	DiskAccepted         = "Accepted"
	DiskPreflight        = "Preflight"
	DiskDemoting         = "Demoting"
	DiskStopping         = "Stopping"
	DiskReplacing        = "Replacing"
	DiskRecovering       = "Recovering"
	DiskCancelling       = "Cancelling"
	DiskCompleted        = "Completed"
	DiskCancelled        = "Cancelled"
)

// DiskReplacementStatus is a durable, single-operation journal. Requests are PVC labels.
type DiskReplacementStatus struct {
	Phase                 string            `json:"phase"`
	BrokerID              int32             `json:"brokerId"`
	OriginalPodName       string            `json:"originalPodName"`
	OriginalPodUID        types.UID         `json:"originalPodUID"`
	OriginalNodeName      string            `json:"originalNodeName"`
	OriginalNodeUID       types.UID         `json:"originalNodeUID"`
	SpecDigest            string            `json:"specDigest"`
	AssignmentDigest      string            `json:"assignmentDigest,omitempty"`
	Target                ReplacementVolume `json:"target"`
	PreservedVolumes      []PreservedVolume `json:"preservedVolumes,omitempty"`
	SelfHealingSaved      bool              `json:"selfHealingSaved,omitempty"`
	SelfHealing           map[string]bool   `json:"selfHealing,omitempty"`
	DemotionRequested     bool              `json:"demotionRequested,omitempty"`
	CruiseControlTaskID   string            `json:"cruiseControlTaskId,omitempty"`
	PodDeletionRequested  bool              `json:"podDeletionRequested,omitempty"`
	PVCDeletionRequested  bool              `json:"pvcDeletionRequested,omitempty"`
	CancellationRequested bool              `json:"cancellationRequested,omitempty"`
	RecoveryVerified      bool              `json:"recoveryVerified,omitempty"`
	RetryCount            int32             `json:"retryCount,omitempty"`
	StartedAt             metav1.Time       `json:"startedAt"`
	LastProgressTime      metav1.Time       `json:"lastProgressTime"`
	FinishedAt            *metav1.Time      `json:"finishedAt,omitempty"`
	NextRetryTime         *metav1.Time      `json:"nextRetryTime,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type PreservedVolume struct {
	Name      string    `json:"name"`
	UID       types.UID `json:"uid"`
	MountPath string    `json:"mountPath"`
}

type ReplacementVolume struct {
	PVCName            string                               `json:"pvcName"`
	OriginalPVCUID     types.UID                            `json:"originalPVCUID"`
	MountPath          string                               `json:"mountPath"`
	PVName             string                               `json:"pvName"`
	PVUID              types.UID                            `json:"pvUID"`
	CSIDriver          string                               `json:"csiDriver"`
	VolumeHandle       string                               `json:"volumeHandle"`
	ReclaimPolicy      corev1.PersistentVolumeReclaimPolicy `json:"reclaimPolicy"`
	ClaimSpec          corev1.PersistentVolumeClaimSpec     `json:"claimSpec"`
	ReplacementPVCName string                               `json:"replacementPVCName"`
	ReplacementPVCUID  types.UID                            `json:"replacementPVCUID,omitempty"`
	ReplacementPVUID   types.UID                            `json:"replacementPVUID,omitempty"`
}

func (s *DiskReplacementStatus) Active() bool {
	return s != nil && s.Phase != DiskCompleted && s.Phase != DiskCancelled
}
