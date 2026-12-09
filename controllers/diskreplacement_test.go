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

package controllers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/banzaicloud/koperator/api/v1alpha1"
	"github.com/banzaicloud/koperator/api/v1beta1"
	mocks "github.com/banzaicloud/koperator/internal/testutil/scalemocks"
	"github.com/banzaicloud/koperator/pkg/scale"
)

func TestMaintenanceDefersNewCCExecutionButObservesRunningTasks(t *testing.T) {
	for _, taskID := range []string{"", "already-running"} {
		t.Run("task-"+taskID, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, v1alpha1.AddToScheme(scheme))
			require.NoError(t, v1beta1.AddToScheme(scheme))
			cluster := &v1beta1.KafkaCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: "ns"},
				Status: v1beta1.KafkaClusterStatus{DiskReplacement: &v1beta1.DiskReplacementStatus{Phase: v1beta1.DiskPreflight}}}
			op := &v1alpha1.CruiseControlOperation{ObjectMeta: metav1.ObjectMeta{
				Name: "operation", Namespace: "ns", Labels: map[string]string{v1beta1.KafkaCRLabelKey: cluster.Name}},
				Status: v1alpha1.CruiseControlOperationStatus{CurrentTask: &v1alpha1.CruiseControlTask{
					ID: taskID, Operation: v1alpha1.OperationAddBroker, Parameters: map[string]string{"brokerid": "1"},
				}}}
			scaler := mocks.NewMockCruiseControlScaler(gomock.NewController(t))
			scaler.EXPECT().Status(gomock.Any()).Return(scale.StatusTaskResult{Status: &scale.CruiseControlStatus{
				AnalyzerReady: true, MonitorReady: true, ExecutorReady: true,
			}}, nil)
			if taskID != "" {
				op.Status.CurrentTask.State = v1beta1.CruiseControlTaskInExecution
				scaler.EXPECT().UserTasks(gomock.Any(), taskID).Return([]*scale.Result{{
					TaskID: taskID, State: v1beta1.CruiseControlTaskCompleted, StartedAt: "Mon, 02 Jan 2006 15:04:05 GMT",
				}}, nil)
			} else {
				scaler.EXPECT().UserTasks(gomock.Any()).Return(nil, nil)
			}
			store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, op).WithStatusSubresource(op).Build()
			r := &CruiseControlOperationReconciler{Client: store, DirectClient: store, Scheme: scheme,
				ScaleFactory: func(context.Context, *v1beta1.KafkaCluster) (scale.CruiseControlScaler, error) { return scaler, nil }}
			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(op)})
			require.NoError(t, err)
			require.Positive(t, result.RequeueAfter)
			observed := &v1alpha1.CruiseControlOperation{}
			require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(op), observed))
			if taskID != "" {
				require.Equal(t, v1beta1.CruiseControlTaskCompleted, observed.CurrentTaskState())
			} else {
				require.Empty(t, observed.CurrentTaskID())
			}
		})
	}
}

func TestMaintenanceDefersTaskCreationAndTopicMutations(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	cluster := &v1beta1.KafkaCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster", Namespace: "ns"},
		Status: v1beta1.KafkaClusterStatus{DiskReplacement: &v1beta1.DiskReplacementStatus{Phase: v1beta1.DiskReplacing}}}
	topic := &v1alpha1.KafkaTopic{ObjectMeta: metav1.ObjectMeta{Name: "topic", Namespace: "ns"}}
	topic.Spec.ClusterRef = v1alpha1.ClusterReference{Name: cluster.Name, Namespace: cluster.Namespace}
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, topic).Build()
	taskController := &CruiseControlTaskReconciler{Client: store, DirectClient: store, Scheme: scheme}
	taskResult, err := taskController.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.Positive(t, taskResult.RequeueAfter)
	topicController := &KafkaTopicReconciler{Client: store, DirectClient: store, Scheme: scheme}
	topicResult, err := topicController.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(topic)})
	require.NoError(t, err)
	require.Positive(t, topicResult.RequeueAfter, "must defer without opening a Kafka connection")
}
