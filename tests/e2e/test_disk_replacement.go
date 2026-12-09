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

//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/gruntwork-io/terratest/modules/k8s"
	ginkgo "github.com/onsi/ginkgo/v2"
	gomega "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/banzaicloud/koperator/api/v1beta1"
)

func testDiskReplacement() bool {
	return ginkgo.When("CSI PVC disk replacement", func() {
		ginkgo.It("replaces only the labeled JBOD claim and preserves messages", func(ctx ginkgo.SpecContext) {
			options, err := kubectlOptionsForCurrentContext()
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			options.Namespace = koperatorLocalHelmDescriptor.Namespace
			gomega.Expect(waitForKafkaClusterWithPodStatusCheck(options, kafkaClusterName, kafkaClusterResourceReadinessTimeout)).To(gomega.Succeed())
			gomega.Eventually(ctx, func() (bool, error) {
				return hasNoInFlightCruiseControlOperation(options)
			}, multidiskRemovalTimeout, multidiskRemovalPollInterval).Should(gomega.BeTrue())

			claims, err := k8s.ListPersistentVolumeClaimsContextE(ginkgo.GinkgoT(), ctx, &options, metav1.ListOptions{
				LabelSelector: v1beta1.KafkaCRLabelKey + "=" + kafkaClusterName + "," + v1beta1.BrokerIdLabelKey + "=0",
			})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(claims).To(gomega.HaveLen(4))
			target := claims[0]
			siblings := map[string]types.UID{}
			for _, claim := range claims[1:] {
				siblings[claim.Name] = claim.UID
			}
			var oldPV corev1.PersistentVolume
			gomega.Expect(readDiskReplacementResource(options, &oldPV, "pv", target.Spec.VolumeName)).To(gomega.Succeed())
			gomega.Expect(oldPV.Spec.CSI).NotTo(gomega.BeNil(), "this opt-in test requires a CSI default StorageClass")
			if oldPV.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete {
				gomega.Expect(oldPV.Finalizers).To(gomega.ContainElement("external-provisioner.volume.kubernetes.io/finalizer"))
			}

			const topic = "replacement-sentinel"
			gomega.Expect(applyK8sResourceFromTemplate(options, kafkaTopicTemplate, map[string]interface{}{
				nameField: topic, "TopicName": topic, namespaceField: options.Namespace, "ReplicationFactor": 3, "Partition": 12,
			})).To(gomega.Succeed())
			gomega.Expect(waitK8sResourceCondition(options, kafkaTopicKind, "jsonpath={.status.state}=created", defaultTopicCreationWaitTime, "", topic)).To(gomega.Succeed())
			var cluster v1beta1.KafkaCluster
			gomega.Expect(readDiskReplacementResource(options, &cluster, kafkaKind, kafkaClusterName)).To(gomega.Succeed())
			listeners := cluster.Status.ListenerStatuses.InternalListeners["internal"]
			gomega.Expect(listeners).NotTo(gomega.BeEmpty())
			address := listeners[0].Address
			sentinel := fmt.Sprintf("before-disk-replacement-%d", time.Now().UnixNano())
			gomega.Expect(producingMessagesInternally(options, address, topic, sentinel, "")).To(gomega.Succeed())

			_, err = runKubectlSilent(options, "label", "pvc", target.Name, v1beta1.ReplaceDiskLabel+"=true")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Eventually(ctx, func(g gomega.Gomega) {
				g.Expect(readDiskReplacementResource(options, &cluster, kafkaKind, kafkaClusterName)).To(gomega.Succeed())
				s := cluster.Status.DiskReplacement
				g.Expect(s).NotTo(gomega.BeNil())
				g.Expect(s.Target.OriginalPVCUID).To(gomega.Equal(target.UID))
				g.Expect(s.Phase).To(gomega.Equal(v1beta1.DiskCompleted), "maintenance status: %+v", s)
			}, multidiskRemovalTimeout, multidiskRemovalPollInterval).Should(gomega.Succeed())
			s := cluster.Status.DiskReplacement
			gomega.Expect(s.RecoveryVerified).To(gomega.BeTrue())
			gomega.Expect(s.FinishedAt).NotTo(gomega.BeNil())
			var replacement corev1.PersistentVolumeClaim
			gomega.Expect(readDiskReplacementResource(options, &replacement, "pvc", s.Target.ReplacementPVCName)).To(gomega.Succeed())
			gomega.Expect(replacement.UID).NotTo(gomega.Equal(target.UID))
			gomega.Expect(replacement.Labels).NotTo(gomega.HaveKey(v1beta1.ReplaceDiskLabel))
			var newPV corev1.PersistentVolume
			gomega.Expect(readDiskReplacementResource(options, &newPV, "pv", replacement.Spec.VolumeName)).To(gomega.Succeed())
			gomega.Expect(newPV.Spec.CSI).NotTo(gomega.BeNil())
			gomega.Expect(newPV.Spec.CSI.VolumeHandle).NotTo(gomega.Equal(oldPV.Spec.CSI.VolumeHandle))
			for name, uid := range siblings {
				var claim corev1.PersistentVolumeClaim
				gomega.Expect(readDiskReplacementResource(options, &claim, "pvc", name)).To(gomega.Succeed())
				gomega.Expect(claim.UID).To(gomega.Equal(uid), "unselected JBOD claim changed")
			}
			messages, err := consumingMessagesInternally(options, address, topic, "")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(messages).To(gomega.ContainSubstring(sentinel))
			gomega.Expect(deleteK8sResource(options, defaultDeletionTimeout, kafkaTopicKind, "", topic)).To(gomega.Succeed())
		})
	})
}

func readDiskReplacementResource(options k8s.KubectlOptions, target interface{}, resource ...string) error {
	args := append([]string{getAction}, resource...)
	args = append(args, "-o", "json")
	raw, err := runKubectlSilent(options, args...)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(raw), target)
}
