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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/banzaicloud/koperator/api/v1beta1"
)

const mountPathKey = "mountPath"
const labelTrue = "true"

const provisionerFinalizer = "external-provisioner.volume.kubernetes.io/finalizer"

func digest(value interface{}) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("cannot fingerprint disk replacement input: %w", err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func ownedBy(obj client.Object, cluster *v1beta1.KafkaCluster) bool {
	ref := metav1.GetControllerOf(obj)
	return ref != nil && ref.Kind == "KafkaCluster" && ref.UID == cluster.UID
}

func (r *Reconciler) accept(ctx context.Context, cluster *v1beta1.KafkaCluster) (bool, error) {
	list := &corev1.PersistentVolumeClaimList{}
	if err := r.Reader.List(ctx, list, client.InNamespace(cluster.Namespace),
		client.MatchingLabels{v1beta1.ReplaceDiskLabel: labelTrue, v1beta1.KafkaCRLabelKey: cluster.Name}); err != nil {
		return false, err
	}
	if len(list.Items) == 0 {
		return false, nil
	}
	if !r.Enabled {
		r.event(cluster, corev1.EventTypeWarning, "WebhooksDisabled", "disk replacement requires enabled KafkaCluster admission validation")
		return false, fmt.Errorf("disk replacement request cannot be accepted while webhooks are disabled")
	}
	slices.SortFunc(list.Items, func(a, b corev1.PersistentVolumeClaim) int {
		return a.CreationTimestamp.Compare(b.CreationTimestamp.Time)
	})
	for i := range list.Items {
		pvc := &list.Items[i]
		if !ownedBy(pvc, cluster) {
			return false, fmt.Errorf("PVC %s is not controlled by KafkaCluster UID %s", pvc.Name, cluster.UID)
		}
		if pvc.Labels[v1beta1.CancelDiskLabel] == labelTrue {
			continue
		}
		state, err := r.newOperation(ctx, cluster, pvc)
		if err != nil {
			r.event(cluster, corev1.EventTypeWarning, "InvalidDiskReplacementRequest", err.Error())
			return false, err
		}
		cluster.Status.DiskReplacement = state
		// This optimistic status write claims maintenance ownership before any external action.
		if err := r.save(ctx, cluster); err != nil {
			return true, err
		}
		r.event(cluster, corev1.EventTypeNormal, "RequestAccepted", "Accepted disk replacement for PVC "+pvc.Name)
		return true, nil
	}
	return false, nil
}

func (r *Reconciler) newOperation(ctx context.Context, cluster *v1beta1.KafkaCluster, pvc *corev1.PersistentVolumeClaim) (*v1beta1.DiskReplacementStatus, error) {
	if cluster.Status.State != v1beta1.KafkaClusterRunning {
		return nil, fmt.Errorf("cluster must be Running before accepting disk maintenance")
	}
	brokerID, err := strconv.ParseInt(pvc.Labels[v1beta1.BrokerIdLabelKey], 10, 32)
	if err != nil {
		return nil, fmt.Errorf("PVC %s has no valid broker ID", pvc.Name)
	}
	if pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound {
		return nil, fmt.Errorf("PVC %s must be Bound and not deleting", pvc.Name)
	}
	path := pvc.Annotations[mountPathKey]
	if path == "" {
		return nil, fmt.Errorf("PVC %s has no mount path", pvc.Name)
	}
	if err := configuredStorage(cluster, int32(brokerID), path); err != nil {
		return nil, err
	}
	if pvc.Spec.DataSource != nil || pvc.Spec.DataSourceRef != nil || pvc.Spec.Selector != nil ||
		pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
		return nil, fmt.Errorf("prebound, cloned, and selector-based claims are not supported")
	}
	if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return nil, fmt.Errorf("only filesystem volumes are supported")
	}
	pv, err := r.sourcePV(ctx, pvc)
	if err != nil {
		return nil, err
	}
	pods := &corev1.PodList{}
	if err := r.Reader.List(ctx, pods, client.InNamespace(cluster.Namespace), client.MatchingLabels{
		v1beta1.KafkaCRLabelKey: cluster.Name, v1beta1.BrokerIdLabelKey: strconv.FormatInt(brokerID, 10),
	}); err != nil {
		return nil, err
	}
	if len(pods.Items) != 1 || !ownedBy(&pods.Items[0], cluster) || !podReady(&pods.Items[0]) {
		return nil, fmt.Errorf("expected exactly one healthy, cluster-owned broker pod")
	}
	pod := &pods.Items[0]
	node := &corev1.Node{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node); err != nil {
		return nil, err
	}
	if node.UID == "" || pod.UID == "" {
		return nil, fmt.Errorf("broker pod and node must have observable identities")
	}
	if !claimMountedAt(pod, pvc.Name, path) {
		return nil, fmt.Errorf("PVC %s is not mounted at its configured path by the broker", pvc.Name)
	}
	spec := pvc.Spec.DeepCopy()
	// Remove the old binding so provisioning cannot simply reuse the original PV.
	spec.VolumeName = ""
	now := metav1.Now()
	specDigest, err := digest(cluster.Spec)
	if err != nil {
		return nil, err
	}
	// A UID-derived name makes retries converge on the same replacement claim.
	suffix := fmt.Sprintf("%x", sha256.Sum256([]byte(pvc.UID)))[:12]
	s := &v1beta1.DiskReplacementStatus{
		Phase: v1beta1.DiskAccepted, BrokerID: int32(brokerID), OriginalPodName: pod.Name, OriginalPodUID: pod.UID,
		OriginalNodeName: pod.Spec.NodeName, OriginalNodeUID: node.UID, SpecDigest: specDigest, StartedAt: now, LastProgressTime: now,
		Target: v1beta1.ReplacementVolume{
			PVCName: pvc.Name, OriginalPVCUID: pvc.UID, MountPath: path, PVName: pv.Name, PVUID: pv.UID,
			CSIDriver: pv.Spec.CSI.Driver, VolumeHandle: pv.Spec.CSI.VolumeHandle, ReclaimPolicy: pv.Spec.PersistentVolumeReclaimPolicy,
			ClaimSpec: *spec, ReplacementPVCName: strings.TrimRight(pvc.Name[:min(len(pvc.Name), 200)], ".-") + "-replace-" + suffix,
		},
	}
	// Snapshot sibling claims so recovery cannot silently replace another JBOD disk.
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil || volume.PersistentVolumeClaim.ClaimName == pvc.Name {
			continue
		}
		other := &corev1.PersistentVolumeClaim{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: volume.PersistentVolumeClaim.ClaimName}, other); err != nil {
			return nil, err
		}
		if !ownedBy(other, cluster) || other.DeletionTimestamp != nil || other.UID == "" || other.Status.Phase != corev1.ClaimBound ||
			!claimMountedAt(pod, other.Name, other.Annotations[mountPathKey]) {
			return nil, fmt.Errorf("another broker PVC is unavailable")
		}
		s.PreservedVolumes = append(s.PreservedVolumes, v1beta1.PreservedVolume{Name: other.Name, UID: other.UID, MountPath: other.Annotations[mountPathKey]})
	}
	return s, nil
}

func configuredStorage(cluster *v1beta1.KafkaCluster, brokerID int32, path string) error {
	for _, broker := range cluster.Spec.Brokers {
		if broker.Id != brokerID {
			continue
		}
		config, err := broker.GetBrokerConfig(cluster.Spec)
		if err != nil {
			return err
		}
		if cluster.Spec.KRaftMode && !config.IsBrokerOnlyNode() {
			return fmt.Errorf("controller and combined-role storage replacement is not supported")
		}
		for _, storage := range config.StorageConfigs {
			if storage.MountPath == path && storage.PvcSpec != nil {
				return nil
			}
		}
	}
	return fmt.Errorf("PVC does not map to configured broker data storage")
}

func (r *Reconciler) sourcePV(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolume, error) {
	pv := &corev1.PersistentVolume{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		return nil, err
	}
	if pv.Spec.CSI == nil || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID ||
		pv.Spec.CSI.VolumeHandle == "" || pv.DeletionTimestamp != nil {
		return nil, fmt.Errorf("PVC %s must reference a live CSI volume with a matching claim UID", pvc.Name)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete &&
		pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		return nil, fmt.Errorf("unsupported PV reclaim policy")
	}
	if pv.Annotations["pv.kubernetes.io/provisioned-by"] == "" {
		return nil, fmt.Errorf("only dynamically provisioned CSI volumes are supported")
	}
	// For Delete, PV disappearance is evidence of backend deletion only when
	// the CSI provisioner's deletion finalizer protected that lifecycle.
	if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete &&
		!slices.Contains(pv.Finalizers, provisionerFinalizer) {
		return nil, fmt.Errorf("delete-policy CSI volumes require the external-provisioner deletion finalizer")
	}
	driver := &storagev1.CSIDriver{}
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: pv.Spec.CSI.Driver}, driver); err != nil {
		return nil, err
	}
	if driver.Spec.AttachRequired != nil && !*driver.Spec.AttachRequired {
		return nil, fmt.Errorf("CSI drivers without observable VolumeAttachment detach are not supported")
	}
	return pv, nil
}

func claimMountedAt(pod *corev1.Pod, claimName, path string) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil || volume.PersistentVolumeClaim.ClaimName != claimName {
			continue
		}
		for _, container := range pod.Spec.Containers {
			for _, mount := range container.VolumeMounts {
				if mount.Name == volume.Name && mount.MountPath == path {
					return true
				}
			}
		}
	}
	return false
}

func podReady(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
