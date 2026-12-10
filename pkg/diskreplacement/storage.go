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

package diskreplacement

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiutil "github.com/banzaicloud/koperator/api/util"
	"github.com/banzaicloud/koperator/api/v1beta1"
	"github.com/banzaicloud/koperator/pkg/scale"
)

func (r *Reconciler) stop(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler) error {
	s := cluster.Status.DiskReplacement
	if err := r.paused(ctx, cc, s); err != nil {
		return err
	}
	if err := r.verifyOriginalVolumes(ctx, cluster); err != nil {
		return err
	}
	if err := r.nodeReady(ctx, s.OriginalNodeName, s.OriginalNodeUID); err != nil {
		return err
	}
	pod := &corev1.Pod{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: s.OriginalPodName}, pod)
	if apierrors.IsNotFound(err) {
		if !s.PodDeletionRequested {
			return manual("IdentityMismatch", "original broker disappeared without recorded deletion intent")
		}
		return r.advance(ctx, cluster, v1beta1.DiskReplacing)
	}
	if err != nil {
		return err
	}
	if pod.UID != s.OriginalPodUID || !ownedBy(pod, cluster) {
		return manual("IdentityMismatch", "broker pod identity changed")
	}
	if pod.DeletionTimestamp != nil {
		return blocked("BrokerTerminationPending", "waiting for graceful broker pod deletion")
	}
	health, err := r.safety(ctx, cluster, true)
	if err != nil {
		return err
	}
	if health.LeaderCount != 0 {
		return blocked("LeadersReturned", "leaders returned to the broker; refusing pod deletion")
	}
	if !s.PodDeletionRequested {
		s.PodDeletionRequested = true
		if err := r.save(ctx, cluster); err != nil {
			return err
		}
	}
	// A retry must not delete a same-named replacement or a pod changed since inspection.
	uid, version := pod.UID, pod.ResourceVersion
	return r.Delete(ctx, pod, client.Preconditions{UID: &uid, ResourceVersion: &version})
}

func (r *Reconciler) replace(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler) error {
	s := cluster.Status.DiskReplacement
	if err := r.paused(ctx, cc, s); err != nil {
		return err
	}
	if err := r.nodeReady(ctx, s.OriginalNodeName, s.OriginalNodeUID); err != nil {
		return err
	}
	pod := &corev1.Pod{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: s.OriginalPodName}, pod)
	if err == nil {
		return manual("UnexpectedBrokerPod", "a broker pod exists while storage replacement is fenced")
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	if err := r.verifyPreservedVolumes(ctx, cluster); err != nil {
		return err
	}
	health, err := r.safety(ctx, cluster, false)
	if err != nil {
		return err
	}
	if health.LeaderCount != 0 {
		return blocked("LeadersRemaining", "Kafka still reports leaders on the stopped broker")
	}
	old := &corev1.PersistentVolumeClaim{}
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: s.Target.PVCName}, old)
	if err == nil {
		if err := r.verifyOriginalVolumes(ctx, cluster); err != nil {
			return err
		}
		if err := r.volumeDetached(ctx, s.Target.PVName); err != nil {
			return err
		}
		// This persisted intent is the cancellation cutoff: deletion may succeed
		// even if the API response is lost, so restoring the old disk is no longer safe.
		if !s.PVCDeletionRequested {
			s.PVCDeletionRequested = true
			if err := r.save(ctx, cluster); err != nil {
				return err
			}
		}
		if old.DeletionTimestamp != nil {
			return blocked("PVCDeletionPending", "waiting for the original PVC to be deleted")
		}
		uid, version := old.UID, old.ResourceVersion
		return r.Delete(ctx, old, client.Preconditions{UID: &uid, ResourceVersion: &version})
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	if !s.PVCDeletionRequested {
		return manual("IdentityMismatch", "original PVC disappeared without recorded deletion intent")
	}
	if err := r.oldVolumeReleased(ctx, s); err != nil {
		return err
	}
	claim := &corev1.PersistentVolumeClaim{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: s.Target.ReplacementPVCName}
	err = r.Reader.Get(ctx, key, claim)
	if apierrors.IsNotFound(err) {
		if s.Target.ReplacementPVCUID != "" {
			return manual("IdentityMismatch", "recorded replacement PVC disappeared; refusing another provisioning attempt")
		}
		// Fresh metadata deliberately excludes request labels and old binding/provisioning annotations.
		claim = &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Namespace: key.Namespace,
				Labels: apiutil.MergeLabels(apiutil.LabelsForKafka(cluster.Name), map[string]string{
					v1beta1.BrokerIdLabelKey: strconv.Itoa(int(s.BrokerID)), v1beta1.PvcRolesKey: "broker",
					v1beta1.DiskReplacementOwner: string(s.Target.OriginalPVCUID),
				}),
				Annotations: map[string]string{mountPathKey: s.Target.MountPath},
			},
			Spec: *s.Target.ClaimSpec.DeepCopy(),
		}
		if err := controllerutil.SetControllerReference(cluster, claim, r.Scheme()); err != nil {
			return err
		}
		if err := r.Create(ctx, claim); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if !ownedBy(claim, cluster) || claim.Labels[v1beta1.DiskReplacementOwner] != string(s.Target.OriginalPVCUID) ||
		claim.Annotations[mountPathKey] != s.Target.MountPath || claim.DeletionTimestamp != nil ||
		(s.Target.ReplacementPVCUID != "" && claim.UID != s.Target.ReplacementPVCUID) {
		return manual("IdentityMismatch", "replacement PVC does not match the recorded operation")
	}
	s.Target.ReplacementPVCUID = claim.UID
	r.event(cluster, corev1.EventTypeNormal, "ReplacementPVCProvisioning", "Replacement claim created; provisioning may wait for the broker pod")
	// WaitForFirstConsumer needs a scheduled recovery pod before the claim can bind.
	return r.advance(ctx, cluster, v1beta1.DiskRecovering)
}

func (r *Reconciler) nodeReady(ctx context.Context, name string, uid types.UID) error {
	node := &corev1.Node{}
	if name == "" {
		return blocked("NodeUnavailable", "original broker node is unknown")
	}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return err
	}
	if node.UID != uid || uid == "" || node.DeletionTimestamp != nil {
		return manual("IdentityMismatch", "original node identity changed or node deletion has started")
	}
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			return nil
		}
	}
	return blocked("NodeUnavailable", "original broker node is not Ready; do not assume the process stopped or force detach")
}

func (r *Reconciler) verifyOriginalVolumes(ctx context.Context, cluster *v1beta1.KafkaCluster) error {
	s := cluster.Status.DiskReplacement
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: s.Target.PVCName}, pvc); err != nil {
		return err
	}
	if pvc.UID != s.Target.OriginalPVCUID || !ownedBy(pvc, cluster) || pvc.Annotations[mountPathKey] != s.Target.MountPath ||
		pvc.Spec.VolumeName != s.Target.PVName {
		return manual("IdentityMismatch", "original PVC identity or mount mapping changed")
	}
	pv := &corev1.PersistentVolume{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: s.Target.PVName}, pv); err != nil {
		return err
	}
	if !originalPV(pv, s) {
		return manual("IdentityMismatch", "original PV identity, claim reference, driver, or reclaim policy changed")
	}
	if s.Target.ReclaimPolicy == corev1.PersistentVolumeReclaimDelete &&
		!slices.Contains(pv.Finalizers, provisionerFinalizer) {
		return manual("DeletionGuaranteeUnavailable", "original PV no longer has the CSI provisioner deletion finalizer")
	}
	return r.verifyPreservedVolumes(ctx, cluster)
}

func originalPV(pv *corev1.PersistentVolume, s *v1beta1.DiskReplacementStatus) bool {
	return pv.UID == s.Target.PVUID && pv.Spec.CSI != nil && pv.Spec.CSI.Driver == s.Target.CSIDriver &&
		pv.Spec.CSI.VolumeHandle == s.Target.VolumeHandle && pv.Spec.ClaimRef != nil &&
		pv.Spec.ClaimRef.UID == s.Target.OriginalPVCUID && pv.Spec.PersistentVolumeReclaimPolicy == s.Target.ReclaimPolicy
}

func (r *Reconciler) verifyPreservedVolumes(ctx context.Context, cluster *v1beta1.KafkaCluster) error {
	for _, expected := range cluster.Status.DiskReplacement.PreservedVolumes {
		claim := &corev1.PersistentVolumeClaim{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: expected.Name}, claim); err != nil {
			return err
		}
		if claim.UID != expected.UID || claim.DeletionTimestamp != nil || !ownedBy(claim, cluster) ||
			claim.Annotations[mountPathKey] != expected.MountPath || claim.Status.Phase != corev1.ClaimBound {
			return manual("IdentityMismatch", "an unselected PVC changed during replacement")
		}
	}
	return nil
}

func (r *Reconciler) volumeDetached(ctx context.Context, pvName string) error {
	attachments := &storagev1.VolumeAttachmentList{}
	if err := r.Reader.List(ctx, attachments); err != nil {
		return err
	}
	for _, attachment := range attachments.Items {
		if attachment.Spec.Source.PersistentVolumeName != nil && *attachment.Spec.Source.PersistentVolumeName == pvName {
			return blocked("WaitingForVolumeDetach", "waiting for original CSI VolumeAttachment removal; do not force detach")
		}
	}
	return nil
}

func (r *Reconciler) oldVolumeReleased(ctx context.Context, s *v1beta1.DiskReplacementStatus) error {
	if err := r.volumeDetached(ctx, s.Target.PVName); err != nil {
		return err
	}
	pv := &corev1.PersistentVolume{}
	err := r.Reader.Get(ctx, client.ObjectKey{Name: s.Target.PVName}, pv)
	if apierrors.IsNotFound(err) {
		if s.Target.ReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
			return manual("RetainedVolumeMissing", "expected retained PV disappeared; investigate its backend volume")
		}
		return nil
	}
	if err != nil {
		return err
	}
	if !originalPV(pv, s) {
		return manual("IdentityMismatch", "old PV changed while waiting for reclaim")
	}
	if s.Target.ReclaimPolicy == corev1.PersistentVolumeReclaimRetain && pv.Status.Phase == corev1.VolumeReleased &&
		pv.DeletionTimestamp == nil {
		// Leave claimRef intact: the retained disk must never become a replacement candidate.
		return nil
	}
	return blocked("OldVolumeReclaimPending", "waiting for old PV deletion or Retain/Released state")
}

func (r *Reconciler) recoverBroker(ctx context.Context, cluster *v1beta1.KafkaCluster, cancelling bool) error {
	s := cluster.Status.DiskReplacement
	if err := r.verifyPreservedVolumes(ctx, cluster); err != nil {
		return err
	}
	if _, err := r.recoveryClaim(ctx, cluster, cancelling); err != nil {
		return err
	}
	if r.ReconcileBroker == nil {
		return fmt.Errorf("broker reconciliation callback is not configured")
	}
	reconcileErr := r.ReconcileBroker(ctx, cluster.DeepCopy())
	originalUID, phase := s.Target.OriginalPVCUID, s.Phase
	// Broker reconciliation also writes status. Refresh even on error before
	// saving the journal again, and verify that this is still the same operation.
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
		return err
	}
	s = cluster.Status.DiskReplacement
	if !s.Active() || s.Target.OriginalPVCUID != originalUID || s.Phase != phase {
		return manual("OperationChanged", "maintenance ownership changed during broker recovery")
	}
	if reconcileErr != nil {
		return blocked("BrokerRecoveryPending", reconcileErr.Error())
	}
	return r.recoveryHealth(ctx, cluster, cancelling)
}

func (r *Reconciler) recoveryClaim(ctx context.Context, cluster *v1beta1.KafkaCluster, cancelling bool) (*corev1.PersistentVolumeClaim, error) {
	s := cluster.Status.DiskReplacement
	expectedClaim := s.Target.ReplacementPVCName
	expectedUID := s.Target.ReplacementPVCUID
	if cancelling {
		expectedClaim, expectedUID = s.Target.PVCName, s.Target.OriginalPVCUID
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: expectedClaim}, claim); err != nil {
		return nil, err
	}
	if claim.UID != expectedUID || claim.DeletionTimestamp != nil || !ownedBy(claim, cluster) {
		return nil, manual("IdentityMismatch", "broker recovery claim identity changed")
	}
	return claim, nil
}

func (r *Reconciler) recoveryHealth(ctx context.Context, cluster *v1beta1.KafkaCluster, cancelling bool) error {
	s := cluster.Status.DiskReplacement
	if err := r.verifyPreservedVolumes(ctx, cluster); err != nil {
		return err
	}
	claim, err := r.recoveryClaim(ctx, cluster, cancelling)
	if err != nil {
		return err
	}
	expectedClaim := s.Target.ReplacementPVCName
	if cancelling {
		expectedClaim = s.Target.PVCName
	}
	pods := &corev1.PodList{}
	if err := r.Reader.List(ctx, pods, client.InNamespace(cluster.Namespace), client.MatchingLabels{
		v1beta1.KafkaCRLabelKey: cluster.Name, v1beta1.BrokerIdLabelKey: strconv.Itoa(int(s.BrokerID)),
	}); err != nil {
		return err
	}
	if len(pods.Items) != 1 || !ownedBy(&pods.Items[0], cluster) || !podReady(&pods.Items[0]) {
		return blocked("BrokerRecoveryPending", "waiting for a Ready cluster-owned broker pod")
	}
	if !cancelling && pods.Items[0].UID == s.OriginalPodUID {
		return manual("IdentityMismatch", "replacement must run in a new broker pod")
	}
	expected := map[string]bool{expectedClaim: true}
	if !claimMountedAt(&pods.Items[0], expectedClaim, s.Target.MountPath) {
		return manual("UnexpectedVolume", "replacement claim is not mounted at its recorded path")
	}
	for _, volume := range s.PreservedVolumes {
		if !claimMountedAt(&pods.Items[0], volume.Name, volume.MountPath) {
			return manual("UnexpectedVolume", "an unselected claim is not mounted at its recorded path")
		}
		expected[volume.Name] = true
	}
	for _, volume := range pods.Items[0].Spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			if !expected[volume.PersistentVolumeClaim.ClaimName] {
				return manual("UnexpectedVolume", "recovered broker mounts an unexpected PVC")
			}
			delete(expected, volume.PersistentVolumeClaim.ClaimName)
		}
	}
	if len(expected) != 0 {
		return manual("MissingVolume", "recovered broker does not mount every intended PVC")
	}
	if claim.Status.Phase != corev1.ClaimBound {
		return blocked("ProvisioningPending", "waiting for replacement PVC binding")
	}
	if !cancelling {
		pv := &corev1.PersistentVolume{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Name: claim.Spec.VolumeName}, pv); err != nil {
			return err
		}
		// A new PVC name is insufficient; both the PV and backend volume must be distinct.
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != s.Target.CSIDriver || pv.Spec.CSI.VolumeHandle == s.Target.VolumeHandle ||
			pv.UID == s.Target.PVUID || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != claim.UID ||
			(s.Target.ReplacementPVUID != "" && s.Target.ReplacementPVUID != pv.UID) {
			return manual("IdentityMismatch", "replacement PV does not identify a distinct CSI volume")
		}
		if s.Target.ReplacementPVUID == "" {
			s.Target.ReplacementPVUID = pv.UID
			if err := r.save(ctx, cluster); err != nil {
				return err
			}
		}
	}
	if _, err := r.safety(ctx, cluster, true); err != nil {
		return err
	}
	return nil
}

func (r *Reconciler) observeCancellation(ctx context.Context, cluster *v1beta1.KafkaCluster) error {
	s := cluster.Status.DiskReplacement
	if s.CancellationRequested {
		return nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: s.Target.PVCName}, claim)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if claim.UID != s.Target.OriginalPVCUID || claim.Labels[v1beta1.CancelDiskLabel] != labelTrue {
		return nil
	}
	if s.PVCDeletionRequested {
		if meta.FindStatusCondition(s.Conditions, "CancellationRejected") == nil {
			meta.SetStatusCondition(&s.Conditions, metav1.Condition{
				Type: "CancellationRejected", Status: metav1.ConditionTrue, Reason: "DeletionAlreadyRequested",
				Message: "PVC deletion intent is recorded; safe recovery must continue",
			})
			r.event(cluster, corev1.EventTypeWarning, "CancellationTooLate", "PVC deletion cannot reliably be undone")
			return r.save(ctx, cluster)
		}
		return nil
	}
	s.CancellationRequested = true
	return r.advance(ctx, cluster, v1beta1.DiskCancelling)
}

// Cancellation recovers the original storage; it does not undo an in-flight demotion.
func (r *Reconciler) cancel(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler) error {
	s := cluster.Status.DiskReplacement
	if err := r.verifyOriginalVolumes(ctx, cluster); err != nil {
		return err
	}
	if !s.RecoveryVerified {
		if s.DemotionRequested {
			if s.CruiseControlTaskID == "" {
				return manual("DemotionOutcomeUnknown", "verify the submitted demotion before completing cancellation")
			}
			state, err := cc.DemotionState(ctx, s.CruiseControlTaskID)
			if err != nil {
				return err
			}
			if state != v1beta1.CruiseControlTaskCompleted && state != v1beta1.CruiseControlTaskCompletedWithError {
				return blocked("DemotionPending", "waiting for submitted demotion before completing cancellation")
			}
		}
		if s.PodDeletionRequested {
			if err := r.paused(ctx, cc, s); err != nil {
				return err
			}
			if err := r.recoverBroker(ctx, cluster, true); err != nil {
				return err
			}
		}
		cluster.Status.DiskReplacement.RecoveryVerified = true
		return r.save(ctx, cluster)
	}
	if s.PodDeletionRequested {
		if err := r.recoveryHealth(ctx, cluster, true); err != nil {
			return err
		}
	}
	return r.finish(ctx, cluster, cc, v1beta1.DiskCancelled)
}

func (r *Reconciler) finish(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler, phase string) error {
	s := cluster.Status.DiskReplacement
	if s.SelfHealingSaved {
		state, err := cc.MaintenanceState(ctx)
		if err != nil {
			return err
		}
		if !state.Idle {
			return blocked("ConflictingCCOperation", "waiting for Cruise Control execution before restoring settings")
		}
		if len(state.SelfHealing) != len(s.SelfHealing) {
			return manual("SelfHealingSettingsChanged", "Cruise Control self-healing types changed before settings restoration")
		}
		for name := range state.SelfHealing {
			if _, exists := s.SelfHealing[name]; !exists {
				return manual("SelfHealingSettingsChanged", "Cruise Control returned an unknown self-healing type")
			}
		}
		// Keep maintenance active until saved settings are observed, not just acknowledged.
		if !maps.Equal(state.SelfHealing, s.SelfHealing) {
			if err := cc.SetSelfHealing(ctx, s.SelfHealing); err != nil {
				return blocked("SelfHealingRestoreFailed", err.Error())
			}
			return blocked("SelfHealingRestorationPending", "waiting for original self-healing settings readback")
		}
	}
	if phase == v1beta1.DiskCancelled {
		claim := &corev1.PersistentVolumeClaim{}
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: s.Target.PVCName}
		if err := r.Reader.Get(ctx, key, claim); err != nil {
			return err
		}
		if claim.UID != s.Target.OriginalPVCUID {
			return manual("IdentityMismatch", "cannot consume cancellation on a different PVC")
		}
		before := claim.DeepCopy()
		delete(claim.Labels, v1beta1.ReplaceDiskLabel)
		delete(claim.Labels, v1beta1.CancelDiskLabel)
		if err := r.Patch(ctx, claim, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	now := metav1.Now()
	s.FinishedAt = &now
	meta.RemoveStatusCondition(&s.Conditions, "ManualInterventionRequired")
	return r.advance(ctx, cluster, phase)
}
