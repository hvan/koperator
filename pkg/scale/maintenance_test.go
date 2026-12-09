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

package scale

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/banzaicloud/koperator/api/v1beta1"
)

func TestMaintenanceEndpoints(t *testing.T) {
	missingState, missingTask, missingID := false, false, false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/kafkacruisecontrol/state":
			if missingState {
				fmt.Fprint(w, `{}`)
				return
			}
			fmt.Fprint(w, `{"ExecutorState":{"state":"NO_TASK_IN_PROGRESS"},"MonitorState":{"state":"RUNNING"},"AnalyzerState":{"isProposalReady":true},"AnomalyDetectorState":{"selfHealingEnabled":["BROKER_FAILURE"],"selfHealingDisabled":["DISK_FAILURE"]}}`)
		case "/kafkacruisecontrol/admin":
			require.Equal(t, http.MethodPost, req.Method)
			query := req.URL.Query()
			require.Equal(t, "BROKER_FAILURE", query.Get("disable_self_healing_for"))
			require.Equal(t, "DISK_FAILURE", query.Get("enable_self_healing_for"))
			for key := range query {
				require.NotContains(t, key, "concurrent", "must not reset execution concurrency")
			}
			fmt.Fprint(w, `{}`)
		case "/kafkacruisecontrol/demote_broker":
			require.Equal(t, http.MethodPost, req.Method)
			require.Equal(t, "3", req.URL.Query().Get("brokerid"))
			require.Equal(t, "false", req.URL.Query().Get("dryrun"))
			require.NotEqual(t, "true", req.URL.Query().Get("stop_ongoing_execution"))
			if !missingID {
				w.Header().Set("User-Task-ID", "demote-3")
			}
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{}`)
		case "/kafkacruisecontrol/user_tasks":
			require.Equal(t, "demote-3", req.URL.Query().Get("user_task_ids"))
			if missingTask {
				fmt.Fprint(w, `{"userTasks":[]}`)
			} else {
				fmt.Fprint(w, `{"userTasks":[{"UserTaskId":"demote-3","Status":"Completed"}]}`)
			}
		default:
			t.Errorf("unexpected maintenance endpoint: %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	cluster := &v1beta1.KafkaCluster{}
	cluster.Spec.CruiseControlConfig.CruiseControlEndpoint = strings.TrimPrefix(server.URL, "http://")
	cc, err := NewMaintenanceScaler(context.Background(), cluster)
	require.NoError(t, err)
	state, err := cc.MaintenanceState(context.Background())
	require.NoError(t, err)
	require.True(t, state.Idle)
	require.True(t, state.Ready)
	require.Equal(t, map[string]bool{"BROKER_FAILURE": true, "DISK_FAILURE": false}, state.SelfHealing)
	require.NoError(t, cc.SetSelfHealing(context.Background(), map[string]bool{"BROKER_FAILURE": false, "DISK_FAILURE": true}))
	id, err := cc.Demote(context.Background(), 3)
	require.NoError(t, err)
	require.Equal(t, "demote-3", id)
	status, err := cc.DemotionState(context.Background(), id)
	require.NoError(t, err)
	require.Equal(t, v1beta1.CruiseControlTaskCompleted, status)
	missingTask = true
	_, err = cc.DemotionState(context.Background(), id)
	require.ErrorContains(t, err, "missing")
	missingID = true
	_, err = cc.Demote(context.Background(), 3)
	require.ErrorContains(t, err, "task ID")
	missingState = true
	_, err = cc.MaintenanceState(context.Background())
	require.Error(t, err)
}
