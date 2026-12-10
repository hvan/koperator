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
	"fmt"
	"maps"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/banzaicloud/koperator/api/v1beta1"
	"github.com/banzaicloud/koperator/pkg/kafkaclient"
	"github.com/banzaicloud/koperator/pkg/scale"
)

// Reconciler owns one PVC replacement at a time. Once accepted, the status journal,
// not the continued presence of the request label, controls the operation.
type Reconciler struct {
	client.Client
	Reader          client.Reader
	Enabled         bool
	Recorder        events.EventRecorder
	KafkaProvider   kafkaclient.Provider
	ScaleFactory    func(context.Context, *v1beta1.KafkaCluster) (scale.MaintenanceScaler, error)
	ReconcileBroker func(context.Context, *v1beta1.KafkaCluster) error
}

type blockedError struct {
	reason string
	detail string
	manual bool
}

func (e *blockedError) Error() string { return e.detail }

func blocked(reason, detail string) error {
	return &blockedError{reason: reason, detail: detail}
}

func manual(reason, detail string) error {
	return &blockedError{reason: reason, detail: detail, manual: true}
}

// Reconcile handles maintenance before normal cluster reconciliation can recreate resources.
// A true handled result tells the caller to skip normal reconciliation.
func (r *Reconciler) Reconcile(ctx context.Context, cluster *v1beta1.KafkaCluster) (bool, ctrl.Result, error) {
	if r.Reader == nil {
		r.Reader = r.Client
	}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
		return true, ctrl.Result{}, err
	}
	cluster.SetGroupVersionKind(v1beta1.GroupVersion.WithKind("KafkaCluster"))
	s := cluster.Status.DiskReplacement
	if !s.Active() {
		// Let normal reconciliation finish startup; accepting early would block it.
		if cluster.Status.State != v1beta1.KafkaClusterRunning {
			return false, ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		accepted, err := r.accept(ctx, cluster)
		if err != nil || !accepted {
			return accepted, ctrl.Result{}, err
		}
		return true, ctrl.Result{RequeueAfter: time.Second}, nil
	}
	if !r.Enabled {
		return r.report(ctx, cluster, blocked("WebhooksDisabled", "disk replacement requires enabled KafkaCluster admission validation"))
	}
	// Observe cancellation before backoff so a new cancellation can start promptly.
	if err := r.observeCancellation(ctx, cluster); err != nil {
		return r.report(ctx, cluster, err)
	}
	s = cluster.Status.DiskReplacement
	if s.NextRetryTime != nil && time.Now().Before(s.NextRetryTime.Time) {
		return true, ctrl.Result{RequeueAfter: time.Until(s.NextRetryTime.Time)}, nil
	}
	if condition := meta.FindStatusCondition(s.Conditions, "ManualInterventionRequired"); condition != nil &&
		condition.Status == metav1.ConditionTrue && !s.CancellationRequested {
		return true, ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	}
	currentSpecDigest, err := digest(cluster.Spec)
	if err != nil {
		return r.report(ctx, cluster, err)
	}
	if currentSpecDigest != s.SpecDigest {
		return r.report(ctx, cluster, manual("SpecChanged", "KafkaCluster spec changed during maintenance; restore the accepted spec"))
	}
	factory := r.ScaleFactory
	if factory == nil {
		factory = scale.NewMaintenanceScaler
	}
	cc, err := factory(ctx, cluster)
	if err != nil {
		return r.report(ctx, cluster, err)
	}
	if s.CancellationRequested {
		err = r.cancel(ctx, cluster, cc)
	} else {
		err = r.step(ctx, cluster, cc)
	}
	if err != nil {
		return r.report(ctx, cluster, err)
	}
	return true, ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *Reconciler) step(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler) error {
	s := cluster.Status.DiskReplacement
	switch s.Phase {
	case v1beta1.DiskAccepted:
		return r.advance(ctx, cluster, v1beta1.DiskPreflight)
	case v1beta1.DiskPreflight:
		state, err := cc.MaintenanceState(ctx)
		if err != nil {
			return err
		}
		// Save before disabling: retries must not overwrite the original settings.
		if !s.SelfHealingSaved {
			s.SelfHealing = maps.Clone(state.SelfHealing)
			s.SelfHealingSaved = true
			return r.save(ctx, cluster)
		}
		if err := r.ensurePaused(ctx, cc, s, state); err != nil {
			return err
		}
		if !state.Ready {
			return blocked("CruiseControlNotReady", "waiting for Cruise Control monitoring and model readiness before demotion")
		}
		health, err := r.safety(ctx, cluster, true)
		if err != nil {
			return err
		}
		s.AssignmentDigest = health.AssignmentDigest
		return r.advance(ctx, cluster, v1beta1.DiskDemoting)
	case v1beta1.DiskDemoting:
		return r.demote(ctx, cluster, cc)
	case v1beta1.DiskStopping:
		return r.stop(ctx, cluster, cc)
	case v1beta1.DiskReplacing:
		return r.replace(ctx, cluster, cc)
	case v1beta1.DiskRecovering:
		// Once recovery is verified, retry restoration without disabling self-healing again.
		if !s.RecoveryVerified {
			if err := r.paused(ctx, cc, s); err != nil {
				return err
			}
			if err := r.recoverBroker(ctx, cluster, false); err != nil {
				return err
			}
			cluster.Status.DiskReplacement.RecoveryVerified = true
			return r.save(ctx, cluster)
		}
		if err := r.recoveryHealth(ctx, cluster, false); err != nil {
			return err
		}
		return r.finish(ctx, cluster, cc, v1beta1.DiskCompleted)
	default:
		return manual("InvalidPhase", fmt.Sprintf("unknown maintenance phase %q", s.Phase))
	}
}

func (r *Reconciler) ensurePaused(ctx context.Context, cc scale.MaintenanceScaler, s *v1beta1.DiskReplacementStatus, state scale.MaintenanceState) error {
	if len(state.SelfHealing) != len(s.SelfHealing) {
		return manual("SelfHealingSettingsChanged", "Cruise Control self-healing types changed during maintenance")
	}
	disabled := map[string]bool{}
	changed := false
	for name := range s.SelfHealing {
		enabled, exists := state.SelfHealing[name]
		if !exists {
			return manual("SelfHealingSettingsChanged", "Cruise Control omitted a saved self-healing type")
		}
		disabled[name] = false
		changed = changed || enabled
	}
	if changed {
		if err := cc.SetSelfHealing(ctx, disabled); err != nil {
			return err
		}
		return blocked("PausingSelfHealing", "waiting for disabled Cruise Control self-healing readback")
	}
	if !state.Idle {
		return blocked("ConflictingCCOperation", "waiting for the existing Cruise Control execution to finish")
	}
	return nil
}

func (r *Reconciler) paused(ctx context.Context, cc scale.MaintenanceScaler, s *v1beta1.DiskReplacementStatus) error {
	state, err := cc.MaintenanceState(ctx)
	if err != nil {
		return err
	}
	return r.ensurePaused(ctx, cc, s, state)
}

func (r *Reconciler) demote(ctx context.Context, cluster *v1beta1.KafkaCluster, cc scale.MaintenanceScaler) error {
	s := cluster.Status.DiskReplacement
	if !s.DemotionRequested {
		state, err := cc.MaintenanceState(ctx)
		if err != nil {
			return err
		}
		if err := r.ensurePaused(ctx, cc, s, state); err != nil {
			return err
		}
		if !state.Ready {
			return blocked("CruiseControlNotReady", "waiting for Cruise Control monitoring and model readiness before demotion")
		}
		if _, err := r.safety(ctx, cluster, true); err != nil {
			return err
		}
		// Persist intent before the HTTP request. A lost response or restart must
		// not cause a second demotion submission with an unknown first outcome.
		s.DemotionRequested = true
		if err := r.save(ctx, cluster); err != nil {
			return err
		}
		id, err := cc.Demote(ctx, s.BrokerID)
		if err != nil {
			return manual("DemotionOutcomeUnknown", "demotion submission could not be verified: "+err.Error())
		}
		// Status updates can replace nested objects; use the current journal pointer.
		cluster.Status.DiskReplacement.CruiseControlTaskID = id
		r.event(cluster, corev1.EventTypeNormal, "DemotionStarted", "Cruise Control demotion submitted")
		return r.save(ctx, cluster)
	}
	if s.CruiseControlTaskID == "" {
		return manual("DemotionOutcomeUnknown", "demotion intent exists without a task ID; investigate before continuing")
	}
	state, err := cc.DemotionState(ctx, s.CruiseControlTaskID)
	if err != nil {
		return manual("DemotionOutcomeUnknown", err.Error())
	}
	if state == v1beta1.CruiseControlTaskCompletedWithError {
		return manual("DemotionFailed", "Cruise Control demotion failed; original storage is preserved")
	}
	if state != v1beta1.CruiseControlTaskCompleted {
		return blocked("DemotionPending", "waiting for Cruise Control demotion task completion")
	}
	if err := r.paused(ctx, cc, s); err != nil {
		return err
	}
	// CC task completion alone does not prove that Kafka has moved every leader.
	health, err := r.safety(ctx, cluster, true)
	if err != nil {
		return err
	}
	if health.LeaderCount != 0 {
		return blocked("LeadersRemaining", fmt.Sprintf("broker still has %d leaders; no deletion is allowed", health.LeaderCount))
	}
	return r.advance(ctx, cluster, v1beta1.DiskStopping)
}

func (r *Reconciler) safety(ctx context.Context, cluster *v1beta1.KafkaCluster, requireTarget bool) (kafkaclient.DiskReplacementHealth, error) {
	k, closeClient, err := r.KafkaProvider.NewFromCluster(r.Client, cluster)
	if err != nil {
		return kafkaclient.DiskReplacementHealth{}, err
	}
	defer closeClient()
	maintenance, ok := k.(kafkaclient.DiskReplacementClient)
	if !ok {
		return kafkaclient.DiskReplacementHealth{}, manual("SafetyUnavailable", "Kafka client does not support partition-level maintenance checks")
	}
	s := cluster.Status.DiskReplacement
	health, err := maintenance.DiskReplacementSafety(ctx, s.BrokerID, requireTarget)
	if err != nil {
		return health, blocked("ReplicaSafetyCheckFailed", err.Error())
	}
	if s.AssignmentDigest != "" && s.AssignmentDigest != health.AssignmentDigest {
		return health, manual("AssignmentsChanged", "affected partition assignments changed; investigate before proceeding")
	}
	if requireTarget {
		for _, path := range append([]string{s.Target.MountPath}, preservedPaths(s.PreservedVolumes)...) {
			found := false
			for _, dir := range health.LogDirs {
				if dir == path || len(dir) > len(path) && dir[:len(path)+1] == path+"/" {
					found = true
				}
			}
			if !found {
				return health, blocked("LogDirectoryUnavailable", "cannot verify readable log directory for "+path)
			}
		}
	}
	return health, nil
}

func (r *Reconciler) save(ctx context.Context, cluster *v1beta1.KafkaCluster) error {
	// Status updates can clear TypeMeta, which resource owner references still need.
	typeMeta := cluster.TypeMeta
	err := r.Status().Update(ctx, cluster)
	cluster.TypeMeta = typeMeta
	return err
}

func (r *Reconciler) advance(ctx context.Context, cluster *v1beta1.KafkaCluster, phase string) error {
	s := cluster.Status.DiskReplacement
	s.Phase, s.RetryCount, s.NextRetryTime = phase, 0, nil
	s.LastProgressTime = metav1.Now()
	meta.RemoveStatusCondition(&s.Conditions, "Blocked")
	if err := r.save(ctx, cluster); err != nil {
		return err
	}
	r.event(cluster, corev1.EventTypeNormal, phase, "Disk replacement entered "+phase)
	return nil
}

func (r *Reconciler) report(ctx context.Context, cluster *v1beta1.KafkaCluster, err error) (bool, ctrl.Result, error) {
	// A competing writer won; do not overwrite its journal with stale retry state.
	if apierrors.IsConflict(err) {
		return true, ctrl.Result{}, err
	}
	var b *blockedError
	if !errors.As(err, &b) {
		b = &blockedError{reason: "MaintenanceCheckFailed", detail: err.Error()}
	}
	s := cluster.Status.DiskReplacement
	previous := meta.FindStatusCondition(s.Conditions, "Blocked")
	changed := previous == nil || previous.Reason != b.reason || previous.Message != b.detail
	// Keep the phase while blocked so retries resume the same safety checkpoint.
	meta.SetStatusCondition(&s.Conditions, metav1.Condition{
		Type: "Blocked", Status: metav1.ConditionTrue, Reason: b.reason, Message: b.detail, ObservedGeneration: cluster.Generation,
	})
	if b.manual {
		meta.SetStatusCondition(&s.Conditions, metav1.Condition{
			Type: "ManualInterventionRequired", Status: metav1.ConditionTrue, Reason: b.reason, Message: b.detail,
		})
	}
	delay := min(10*time.Second*time.Duration(1<<min(s.RetryCount, 5)), 5*time.Minute)
	s.RetryCount = min(s.RetryCount+1, 10)
	next := metav1.NewTime(time.Now().Add(delay))
	s.NextRetryTime = &next
	if saveErr := r.save(ctx, cluster); saveErr != nil {
		return true, ctrl.Result{}, saveErr
	}
	if changed {
		r.event(cluster, corev1.EventTypeWarning, b.reason, b.detail)
		logr.FromContextOrDiscard(ctx).Error(err, "Disk replacement blocked", "phase", s.Phase, "brokerId", s.BrokerID)
	}
	return true, ctrl.Result{RequeueAfter: delay}, nil
}

func (r *Reconciler) event(cluster *v1beta1.KafkaCluster, eventType, reason, message string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(cluster, nil, eventType, reason, "DiskReplacement", "%s", message)
	}
}

func preservedPaths(volumes []v1beta1.PreservedVolume) []string {
	paths := make([]string, 0, len(volumes))
	for _, v := range volumes {
		paths = append(paths, v.MountPath)
	}
	return paths
}
