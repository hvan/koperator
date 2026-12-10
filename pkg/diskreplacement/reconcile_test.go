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
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiutil "github.com/banzaicloud/koperator/api/util"
	"github.com/banzaicloud/koperator/api/v1beta1"
	"github.com/banzaicloud/koperator/pkg/kafkaclient"
	"github.com/banzaicloud/koperator/pkg/scale"
)

type fakeMaintenance struct {
	settings   map[string]bool
	idle       bool
	ready      bool
	task       v1beta1.CruiseControlUserTaskState
	demotes    int
	fail       error
	restoreErr error
}

func (f *fakeMaintenance) MaintenanceState(context.Context) (scale.MaintenanceState, error) {
	return scale.MaintenanceState{SelfHealing: maps.Clone(f.settings), Idle: f.idle, Ready: f.ready}, nil
}

func (f *fakeMaintenance) SetSelfHealing(_ context.Context, settings map[string]bool) error {
	if settings["BROKER_FAILURE"] && f.restoreErr != nil {
		return f.restoreErr
	}
	f.settings = maps.Clone(settings)
	return nil
}

func (f *fakeMaintenance) Demote(context.Context, int32) (string, error) {
	f.demotes++
	return "task", f.fail
}

func (f *fakeMaintenance) DemotionState(context.Context, string) (v1beta1.CruiseControlUserTaskState, error) {
	return f.task, nil
}

type fakeKafka struct {
	kafkaclient.KafkaClient
	safety func(bool) (kafkaclient.DiskReplacementHealth, error)
}

func (f *fakeKafka) DiskReplacementSafety(_ context.Context, _ int32, online bool) (kafkaclient.DiskReplacementHealth, error) {
	return f.safety(online)
}

type fakeProvider struct{ kafka *fakeKafka }

func (f fakeProvider) NewFromCluster(client.Client, *v1beta1.KafkaCluster) (kafkaclient.KafkaClient, func(), error) {
	return f.kafka, func() {}, nil
}

type harness struct {
	t       *testing.T
	store   client.WithWatch
	cluster *v1beta1.KafkaCluster
	pod     *corev1.Pod
	cc      *fakeMaintenance
	kafka   *fakeKafka
	rec     *events.FakeRecorder
	recover func(context.Context, *v1beta1.KafkaCluster) error
}

func TestMaintenanceRefreshPreservesClusterTypeMeta(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimDelete)
	store := interceptor.NewClient(h.store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if cluster, ok := obj.(*v1beta1.KafkaCluster); ok {
				cluster.TypeMeta = metav1.TypeMeta{}
			}
			return err
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if cluster, ok := obj.(*v1beta1.KafkaCluster); ok {
				cluster.TypeMeta = metav1.TypeMeta{}
			}
			return err
		},
	})
	r := h.reconciler()
	r.Client, r.Reader = store, store
	handled, _, err := r.Reconcile(t.Context(), h.cluster)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, v1beta1.DiskAccepted, h.cluster.Status.DiskReplacement.Phase)
	require.Equal(t, v1beta1.GroupVersion.WithKind("KafkaCluster"), h.cluster.GroupVersionKind())
}

func newHarness(t *testing.T, policy corev1.PersistentVolumeReclaimPolicy) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, storagev1.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	claimSpec := corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To("csi"), AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}}
	cluster := &v1beta1.KafkaCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: "ns", UID: "cluster-uid"},
		Spec: v1beta1.KafkaClusterSpec{Brokers: []v1beta1.Broker{{
			Id: 0, BrokerConfig: &v1beta1.BrokerConfig{StorageConfigs: []v1beta1.StorageConfig{
				{MountPath: "/data", PvcSpec: claimSpec.DeepCopy()}, {MountPath: "/other", PvcSpec: claimSpec.DeepCopy()},
			}},
		}}},
		Status: v1beta1.KafkaClusterStatus{State: v1beta1.KafkaClusterRunning},
	}
	owner := []metav1.OwnerReference{{APIVersion: v1beta1.GroupVersion.String(), Kind: "KafkaCluster",
		Name: cluster.Name, UID: cluster.UID, Controller: ptr.To(true)}}
	labels := apiutil.MergeLabels(apiutil.LabelsForKafka(cluster.Name), map[string]string{v1beta1.BrokerIdLabelKey: "0"})
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "original", Namespace: "ns", UID: "original-uid", OwnerReferences: owner,
			Labels: maps.Clone(labels), Annotations: map[string]string{mountPathKey: "/data"}},
		Spec: claimSpec, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	claim.Labels[v1beta1.ReplaceDiskLabel] = "true"
	claim.Spec.VolumeName = "old-pv"
	other := claim.DeepCopy()
	other.Name, other.UID, other.Spec.VolumeName = "other", "other-uid", "other-pv"
	other.Annotations[mountPathKey] = "/other"
	delete(other.Labels, v1beta1.ReplaceDiskLabel)
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "old-pv", UID: "pv-uid", Finalizers: []string{provisionerFinalizer},
			Annotations: map[string]string{"pv.kubernetes.io/provisioned-by": "example.csi"}},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "example.csi", VolumeHandle: "old-disk"}},
			ClaimRef:               &corev1.ObjectReference{Name: claim.Name, Namespace: claim.Namespace, UID: claim.UID}, PersistentVolumeReclaimPolicy: policy,
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "broker", Namespace: "ns", UID: "pod-uid", Labels: labels, OwnerReferences: owner},
		Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{
			Name: "kafka", VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}, {Name: "other", MountPath: "/other"}},
		}}, Volumes: []corev1.Volume{
			{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name}}},
			{Name: "other", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: other.Name}}},
		}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", UID: "node-uid"},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
	driver := &storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: "example.csi"}}
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, claim, other, pv, pod, node, driver).
		WithStatusSubresource(cluster, claim, pv, pod, node).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID(types.UID("created-" + obj.GetName()))
			}
			return c.Create(ctx, obj, opts...)
		}}).Build()
	h := &harness{t: t, store: store, cluster: cluster, pod: pod, rec: events.NewFakeRecorder(100),
		cc: &fakeMaintenance{settings: map[string]bool{"BROKER_FAILURE": true, "DISK_FAILURE": false}, idle: true, ready: true, task: v1beta1.CruiseControlTaskCompleted},
	}
	h.kafka = &fakeKafka{safety: func(bool) (kafkaclient.DiskReplacementHealth, error) {
		return kafkaclient.DiskReplacementHealth{AssignmentDigest: "assignments", LogDirs: []string{"/data/kafka", "/other/kafka"}}, nil
	}}
	h.recover = h.recoverPod
	return h
}

func (h *harness) reconciler() *Reconciler {
	return &Reconciler{Client: h.store, Reader: h.store, Enabled: true, Recorder: h.rec, KafkaProvider: fakeProvider{h.kafka},
		ScaleFactory: func(context.Context, *v1beta1.KafkaCluster) (scale.MaintenanceScaler, error) { return h.cc, nil }, ReconcileBroker: h.recover}
}

func (h *harness) tick() *v1beta1.DiskReplacementStatus {
	h.t.Helper()
	ctx := context.Background()
	require.NoError(h.t, h.store.Get(ctx, client.ObjectKeyFromObject(h.cluster), h.cluster))
	if s := h.cluster.Status.DiskReplacement; s.Active() && s.NextRetryTime != nil {
		past := metav1.NewTime(time.Now().Add(-time.Hour))
		s.NextRetryTime = &past
		require.NoError(h.t, h.store.Status().Update(ctx, h.cluster))
	}
	_, _, err := h.reconciler().Reconcile(ctx, h.cluster)
	require.NoError(h.t, err)
	require.NoError(h.t, h.store.Get(ctx, client.ObjectKeyFromObject(h.cluster), h.cluster))
	return h.cluster.Status.DiskReplacement
}

func (h *harness) until(phase string) *v1beta1.DiskReplacementStatus {
	h.t.Helper()
	for range 25 {
		s := h.tick()
		if s != nil && s.Phase == phase {
			return s
		}
	}
	h.t.Fatalf("did not reach %s: %+v", phase, h.cluster.Status.DiskReplacement)
	return nil
}

func (h *harness) recoverPod(ctx context.Context, cluster *v1beta1.KafkaCluster) error {
	s := cluster.Status.DiskReplacement
	claim := &corev1.PersistentVolumeClaim{}
	name := s.Target.ReplacementPVCName
	if s.CancellationRequested {
		name = s.Target.PVCName
	}
	require.NoError(h.t, h.store.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, claim))
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "new-pv", UID: "new-pv-uid"},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "example.csi", VolumeHandle: "new-disk"}},
			ClaimRef:               &corev1.ObjectReference{UID: claim.UID},
		}}
	if !s.CancellationRequested {
		if err := h.store.Create(ctx, pv); !apierrors.IsAlreadyExists(err) {
			require.NoError(h.t, err)
		}
		claim.Spec.VolumeName = pv.Name
		require.NoError(h.t, h.store.Update(ctx, claim))
		claim.Status.Phase = corev1.ClaimBound
		require.NoError(h.t, h.store.Status().Update(ctx, claim))
	}
	pod := h.pod.DeepCopy()
	pod.ResourceVersion, pod.UID = "", "new-pod-uid"
	pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = claim.Name
	if err := h.store.Create(ctx, pod); !apierrors.IsAlreadyExists(err) {
		require.NoError(h.t, err)
	}
	cluster.Status.ClusterID = "preserve-concurrent-status"
	return h.store.Status().Update(ctx, cluster)
}

func (h *harness) releaseOldVolume() {
	h.t.Helper()
	pv := &corev1.PersistentVolume{}
	ctx := context.Background()
	require.NoError(h.t, h.store.Get(ctx, client.ObjectKey{Name: "old-pv"}, pv))
	if pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		pv.Status.Phase = corev1.VolumeReleased
		require.NoError(h.t, h.store.Status().Update(ctx, pv))
	} else {
		pv.Finalizers = nil
		require.NoError(h.t, h.store.Update(ctx, pv))
		require.NoError(h.t, h.store.Delete(ctx, pv))
	}
}

func TestReplacementLifecycle(t *testing.T) {
	for _, policy := range []corev1.PersistentVolumeReclaimPolicy{corev1.PersistentVolumeReclaimDelete, corev1.PersistentVolumeReclaimRetain} {
		t.Run(string(policy), func(t *testing.T) {
			h := newHarness(t, policy)
			s := h.until(v1beta1.DiskReplacing)
			require.True(t, s.PodDeletionRequested)
			require.Equal(t, "original-uid", string(s.Target.OriginalPVCUID))
			require.Equal(t, "other-uid", string(s.PreservedVolumes[0].UID))
			s = h.tick()
			require.True(t, s.PVCDeletionRequested)
			h.releaseOldVolume()
			h.until(v1beta1.DiskRecovering)
			failRecovery := true
			healthy := h.kafka.safety
			h.kafka.safety = func(online bool) (kafkaclient.DiskReplacementHealth, error) {
				if online && failRecovery {
					return kafkaclient.DiskReplacementHealth{}, errors.New("broker has not caught up")
				}
				return healthy(online)
			}
			h.tick() // Create and bind the broker; the next read observes the bound claim.
			s = h.tick()
			require.Equal(t, v1beta1.DiskRecovering, s.Phase)
			require.False(t, s.RecoveryVerified, "recording a new PV UID must not bypass Kafka safety")
			require.Equal(t, types.UID("new-pv-uid"), s.Target.ReplacementPVUID)
			require.False(t, h.cc.settings["BROKER_FAILURE"])
			failRecovery = false
			s = h.until(v1beta1.DiskCompleted)
			require.True(t, s.RecoveryVerified)
			require.NotNil(t, s.FinishedAt)
			require.Equal(t, 1, h.cc.demotes)
			require.Equal(t, map[string]bool{"BROKER_FAILURE": true, "DISK_FAILURE": false}, h.cc.settings)
			require.Equal(t, "preserve-concurrent-status", h.cluster.Status.ClusterID)
			replacement := &corev1.PersistentVolumeClaim{}
			require.NoError(t, h.store.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: s.Target.ReplacementPVCName}, replacement))
			require.Empty(t, replacement.Labels[v1beta1.ReplaceDiskLabel])
			require.Empty(t, replacement.Labels[v1beta1.CancelDiskLabel])
			h.tick()
			require.Equal(t, v1beta1.DiskCompleted, h.cluster.Status.DiskReplacement.Phase, "retain terminal status")
		})
	}
}

func TestCancellationBeforeAndAfterDeletionIntent(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "safe cancellation", true: "late cancellation"}[late], func(t *testing.T) {
			h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
			h.until(v1beta1.DiskPreflight)
			if late {
				h.cluster.Status.DiskReplacement.Phase = v1beta1.DiskReplacing
				h.cluster.Status.DiskReplacement.PVCDeletionRequested = true
				require.NoError(t, h.store.Status().Update(context.Background(), h.cluster))
			}
			claim := &corev1.PersistentVolumeClaim{}
			key := client.ObjectKey{Namespace: "ns", Name: "original"}
			require.NoError(t, h.store.Get(context.Background(), key, claim))
			claim.Labels[v1beta1.CancelDiskLabel] = "true"
			require.NoError(t, h.store.Update(context.Background(), claim))
			s := h.tick()
			if late {
				require.False(t, s.CancellationRequested)
				require.NotNil(t, meta.FindStatusCondition(s.Conditions, "CancellationRejected"))
			} else {
				s = h.until(v1beta1.DiskCancelled)
				require.True(t, s.CancellationRequested)
				require.NoError(t, h.store.Get(context.Background(), key, claim))
				require.Empty(t, claim.Labels[v1beta1.ReplaceDiskLabel])
				require.Empty(t, claim.Labels[v1beta1.CancelDiskLabel])
				require.Zero(t, h.cc.demotes)
			}
		})
	}
}

func TestUnknownDemotionIsNotRepeated(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.cc.fail = errors.New("connection lost after submission")
	h.until(v1beta1.DiskDemoting)
	s := h.tick()
	require.True(t, s.DemotionRequested)
	require.NotNil(t, meta.FindStatusCondition(s.Conditions, "ManualInterventionRequired"))
	h.tick()
	require.Equal(t, 1, h.cc.demotes)
	require.NoError(t, h.store.Get(context.Background(), client.ObjectKeyFromObject(h.pod), &corev1.Pod{}))
}

func TestReplacementFailsClosed(t *testing.T) {
	tests := []struct {
		name   string
		change func(*harness)
		reason string
	}{
		{name: "lost broker identity", reason: "IdentityMismatch", change: func(h *harness) {
			pod := &corev1.Pod{}
			require.NoError(t, h.store.Get(context.Background(), client.ObjectKeyFromObject(h.pod), pod))
			pod.UID = "another-pod"
			require.NoError(t, h.store.Update(context.Background(), pod))
		}},
		{name: "unreachable node", reason: "NodeUnavailable", change: func(h *harness) {
			node := &corev1.Node{}
			require.NoError(t, h.store.Get(context.Background(), client.ObjectKey{Name: "node"}, node))
			node.Status.Conditions[0].Status = corev1.ConditionUnknown
			require.NoError(t, h.store.Status().Update(context.Background(), node))
		}},
		{name: "unsafe surviving ISR", reason: "ReplicaSafetyCheckFailed", change: func(h *harness) {
			h.kafka.safety = func(bool) (kafkaclient.DiskReplacementHealth, error) {
				return kafkaclient.DiskReplacementHealth{}, errors.New("not enough surviving ISR")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
			h.until(v1beta1.DiskStopping)
			tt.change(h)
			s := h.tick()
			require.Equal(t, tt.reason, meta.FindStatusCondition(s.Conditions, "Blocked").Reason)
			require.False(t, s.PVCDeletionRequested)
			require.NoError(t, h.store.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "original"}, &corev1.PersistentVolumeClaim{}))
		})
	}
}

func TestCancellationRecoversOriginalBroker(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.until(v1beta1.DiskReplacing)
	claim := &corev1.PersistentVolumeClaim{}
	key := client.ObjectKey{Namespace: "ns", Name: "original"}
	require.NoError(t, h.store.Get(t.Context(), key, claim))
	claim.Labels[v1beta1.CancelDiskLabel] = labelTrue
	require.NoError(t, h.store.Update(t.Context(), claim))
	s := h.until(v1beta1.DiskCancelled)
	require.False(t, s.PVCDeletionRequested)
	require.Equal(t, "original-uid", string(s.Target.OriginalPVCUID))
	pod := &corev1.Pod{}
	require.NoError(t, h.store.Get(t.Context(), client.ObjectKeyFromObject(h.pod), pod))
	require.Equal(t, "original", pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName)
	require.True(t, h.cc.settings["BROKER_FAILURE"])
}

func TestDetachBeforeDeletionIntent(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.until(v1beta1.DiskReplacing)
	attachment := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "attachment"},
		Spec:       storagev1.VolumeAttachmentSpec{Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To("old-pv")}},
	}
	require.NoError(t, h.store.Create(t.Context(), attachment))
	s := h.tick()
	require.False(t, s.PVCDeletionRequested)
	require.Equal(t, "WaitingForVolumeDetach", meta.FindStatusCondition(s.Conditions, "Blocked").Reason)
	require.NoError(t, h.store.Delete(t.Context(), attachment))
	s = h.tick()
	require.True(t, s.PVCDeletionRequested)
}

func TestRetryTimerAlsoAppliesToCancellation(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.until(v1beta1.DiskPreflight)
	s := h.cluster.Status.DiskReplacement
	s.Phase, s.CancellationRequested = v1beta1.DiskCancelling, true
	future := metav1.NewTime(time.Now().Add(time.Hour))
	s.NextRetryTime = &future
	require.NoError(t, h.store.Status().Update(t.Context(), h.cluster))
	_, result, err := h.reconciler().Reconcile(t.Context(), h.cluster)
	require.NoError(t, err)
	require.Greater(t, result.RequeueAfter, 50*time.Minute)
	require.NoError(t, h.store.Get(t.Context(), client.ObjectKeyFromObject(h.cluster), h.cluster))
	require.False(t, h.cluster.Status.DiskReplacement.RecoveryVerified)
}

func TestOwnershipConflictPreventsActions(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.store = interceptor.NewClient(h.store, interceptor.Funcs{
		SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
			return apierrors.NewConflict(v1beta1.GroupVersion.WithResource("kafkaclusters").GroupResource(), h.cluster.Name, errors.New("another owner won"))
		},
	})
	_, _, err := h.reconciler().Reconcile(t.Context(), h.cluster)
	require.True(t, apierrors.IsConflict(err))
	require.NoError(t, h.store.Get(t.Context(), client.ObjectKeyFromObject(h.cluster), h.cluster))
	require.Nil(t, h.cluster.Status.DiskReplacement)
	require.Zero(t, h.cc.demotes)
	require.NoError(t, h.store.Get(t.Context(), client.ObjectKeyFromObject(h.pod), &corev1.Pod{}))
}

func TestPreflightWaitsForCruiseControlReadiness(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.cc.ready = false
	h.until(v1beta1.DiskPreflight)
	h.tick()
	h.tick()
	s := h.tick()
	require.Equal(t, "CruiseControlNotReady", meta.FindStatusCondition(s.Conditions, "Blocked").Reason)
	require.Zero(t, h.cc.demotes)
	require.True(t, s.SelfHealing["BROKER_FAILURE"], "retries must retain the original enabled state")
	h.cc.ready = true
	h.until(v1beta1.DiskDemoting)
}

func TestRestorationFailureKeepsMaintenanceActive(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.until(v1beta1.DiskReplacing)
	h.tick()
	h.releaseOldVolume()
	h.until(v1beta1.DiskRecovering)
	h.cc.restoreErr = errors.New("CC admin endpoint unavailable")
	require.True(t, h.tick().RecoveryVerified)
	s := h.tick()
	require.True(t, s.Active())
	require.Nil(t, s.FinishedAt)
	require.Equal(t, "SelfHealingRestoreFailed", meta.FindStatusCondition(s.Conditions, "Blocked").Reason)
	h.cc.restoreErr = nil
	h.until(v1beta1.DiskCompleted)
}

func TestLostDemotionTaskIDPersistenceNeverResubmits(t *testing.T) {
	h := newHarness(t, corev1.PersistentVolumeReclaimRetain)
	h.until(v1beta1.DiskDemoting)
	h.store = interceptor.NewClient(h.store, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			cluster := obj.(*v1beta1.KafkaCluster)
			if cluster.Status.DiskReplacement.CruiseControlTaskID != "" {
				return apierrors.NewConflict(v1beta1.GroupVersion.WithResource("kafkaclusters").GroupResource(), cluster.Name, errors.New("lost acknowledgement"))
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	_, _, err := h.reconciler().Reconcile(t.Context(), h.cluster)
	require.True(t, apierrors.IsConflict(err))
	s := h.tick()
	require.NotNil(t, meta.FindStatusCondition(s.Conditions, "ManualInterventionRequired"))
	require.Equal(t, 1, h.cc.demotes)
	require.False(t, s.PodDeletionRequested)
}
