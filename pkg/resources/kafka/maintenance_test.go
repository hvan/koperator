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

package kafka

import (
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiutil "github.com/banzaicloud/koperator/api/util"
	"github.com/banzaicloud/koperator/api/v1beta1"
	"github.com/banzaicloud/koperator/pkg/resources"
)

func TestPVCResizePreservesMaintenanceLabels(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	cluster := &v1beta1.KafkaCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: "ns"},
		Spec: v1beta1.KafkaClusterSpec{Brokers: []v1beta1.Broker{{Id: 0, BrokerConfig: &v1beta1.BrokerConfig{Roles: []string{"broker"}}}}},
		Status: v1beta1.KafkaClusterStatus{BrokersState: map[string]v1beta1.BrokerState{
			"0": {GracefulActionState: v1beta1.GracefulActionState{VolumeStates: map[string]v1beta1.VolumeState{
				"/data": {CruiseControlVolumeState: v1beta1.GracefulDiskRebalanceSucceeded},
			}}},
		}},
	}
	current := createPvc("data", "0", "/data")
	current.Namespace = cluster.Namespace
	current.Labels = apiutil.MergeLabels(current.Labels, apiutil.LabelsForKafka(cluster.Name))
	current.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	desired := current.DeepCopy()
	desired.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("2Gi")
	current.Labels[v1beta1.ReplaceDiskLabel] = "true"
	current.Labels[v1beta1.CancelDiskLabel] = "true"
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, current).WithStatusSubresource(cluster).Build()
	r := &Reconciler{Reconciler: resources.Reconciler{Client: store, KafkaCluster: cluster}}
	require.NoError(t, r.reconcileKafkaPvc(t.Context(), logr.Discard(), map[string][]*corev1.PersistentVolumeClaim{
		"0": {desired},
	}, map[string]struct{}{"0": {}}))
	observed := &corev1.PersistentVolumeClaim{}
	require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(current), observed))
	require.Equal(t, "2Gi", observed.Spec.Resources.Requests.Storage().String())
	require.Equal(t, "true", observed.Labels[v1beta1.ReplaceDiskLabel])
	require.Equal(t, "true", observed.Labels[v1beta1.CancelDiskLabel])
}
