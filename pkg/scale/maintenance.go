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
	"time"

	"github.com/banzaicloud/go-cruise-control/pkg/api"
	ccclient "github.com/banzaicloud/go-cruise-control/pkg/client"
	"github.com/banzaicloud/go-cruise-control/pkg/types"

	"github.com/banzaicloud/koperator/api/v1beta1"
)

type MaintenanceState struct {
	SelfHealing map[string]bool
	Idle        bool
	// Model readiness gates demotion, not recovery while the broker is offline.
	Ready bool
}

type MaintenanceScaler interface {
	MaintenanceState(context.Context) (MaintenanceState, error)
	SetSelfHealing(context.Context, map[string]bool) error
	Demote(context.Context, int32) (string, error)
	DemotionState(context.Context, string) (v1beta1.CruiseControlUserTaskState, error)
}

func NewMaintenanceScaler(ctx context.Context, cluster *v1beta1.KafkaCluster) (MaintenanceScaler, error) {
	c, err := ccclient.NewClient(&ccclient.Config{
		ServerURL:  CruiseControlURLFromKafkaCluster(cluster),
		UserAgent:  "koperator-disk-replacement",
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
	})
	if err != nil {
		return nil, err
	}
	return &cruiseControlScaler{client: c}, nil
}

func (cc *cruiseControlScaler) MaintenanceState(ctx context.Context) (MaintenanceState, error) {
	resp, err := cc.client.State(ctx, api.StateRequestWithDefaults())
	if err != nil {
		return MaintenanceState{}, err
	}
	if resp.Result == nil {
		return MaintenanceState{}, fmt.Errorf("cruise control state is not available yet")
	}
	state := resp.Result
	if state.ExecutorState.State == types.ExecutorStateTypeUndefined {
		return MaintenanceState{}, fmt.Errorf("cruise control executor state is unknown")
	}
	settings := map[string]bool{}
	for _, a := range state.AnomalyDetectorState.SelfHealingEnabled {
		if a == types.AnomalyTypeUndefined {
			return MaintenanceState{}, fmt.Errorf("unknown self-healing anomaly type")
		}
		settings[a.String()] = true
	}
	for _, a := range state.AnomalyDetectorState.SelfHealingDisabled {
		if a == types.AnomalyTypeUndefined {
			return MaintenanceState{}, fmt.Errorf("unknown self-healing anomaly type")
		}
		if _, exists := settings[a.String()]; exists {
			return MaintenanceState{}, fmt.Errorf("inconsistent self-healing state for %s", a.String())
		}
		settings[a.String()] = false
	}
	if len(settings) == 0 {
		return MaintenanceState{}, fmt.Errorf("cruise control omitted self-healing settings")
	}
	return MaintenanceState{
		SelfHealing: settings, Ready: convert(state).IsReady(),
		Idle: state.ExecutorState.State == types.ExecutorStateTypeNoTaskInProgress &&
			state.AnomalyDetectorState.OngoingSelfHealingAnomaly == types.AnomalyTypeUndefined,
	}, nil
}

func (cc *cruiseControlScaler) SetSelfHealing(ctx context.Context, settings map[string]bool) error {
	// Defaults also set concurrency; an empty request changes only self-healing.
	req := &api.AdminRequest{}
	for name, enabled := range settings {
		var anomaly types.AnomalyType
		if err := anomaly.UnmarshalText([]byte(name)); err != nil {
			return err
		}
		if anomaly == types.AnomalyTypeUndefined {
			return fmt.Errorf("unsupported self-healing anomaly type %q", name)
		}
		if enabled {
			req.EnableSelfHealingFor = append(req.EnableSelfHealingFor, anomaly)
		} else {
			req.DisableSelfHealingFor = append(req.DisableSelfHealingFor, anomaly)
		}
	}
	_, err := cc.client.Admin(ctx, req)
	return err
}

func (cc *cruiseControlScaler) Demote(ctx context.Context, brokerID int32) (string, error) {
	req := api.DemoteBrokerRequestWithDefaults()
	req.BrokerIDs = []int32{brokerID}
	req.DryRun = false
	req.StopOngoingExecution = false
	resp, err := cc.client.DemoteBroker(ctx, req)
	if err != nil {
		return "", err
	}
	if resp.TaskID == "" {
		return "", fmt.Errorf("cruise control demotion response omitted its task ID")
	}
	return resp.TaskID, nil
}

func (cc *cruiseControlScaler) DemotionState(ctx context.Context, id string) (v1beta1.CruiseControlUserTaskState, error) {
	resp, err := cc.client.UserTasks(ctx, &api.UserTasksRequest{UserTaskIDs: []string{id}})
	if err != nil {
		return "", err
	}
	if resp.Result != nil {
		for _, task := range resp.Result.UserTasks {
			if task.UserTaskID == id {
				status := v1beta1.CruiseControlUserTaskState(task.Status.String())
				switch status {
				case v1beta1.CruiseControlTaskActive, v1beta1.CruiseControlTaskInExecution,
					v1beta1.CruiseControlTaskCompleted, v1beta1.CruiseControlTaskCompletedWithError:
					return status, nil
				default:
					return "", fmt.Errorf("cruise control task %s has an unknown state", id)
				}
			}
		}
	}
	return "", fmt.Errorf("cruise control task %s is missing; do not resubmit demotion", id)
}
