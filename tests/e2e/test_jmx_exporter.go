// Copyright © 2023 Cisco Systems, Inc. and/or its affiliates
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

package e2e

import (
	"fmt"
	"strings"

	coreV1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gruntwork-io/terratest/modules/k8s"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func testJmxExporter() bool { //nolint:unparam // Note: respecting Ginkgo testing interface by returning bool.
	return When("Deploying JMX Exporter rules", Ordered, func() {
		var kubectlOptions k8s.KubectlOptions
		var err error

		It("Acquiring K8s config and context", func() {
			kubectlOptions, err = kubectlOptionsForCurrentContext()
			Expect(err).NotTo(HaveOccurred())
		})

		kubectlOptions.Namespace = koperatorLocalHelmDescriptor.Namespace
		requireJmxMetrics(kubectlOptions)
	})
}

func requireJmxMetrics(kubectlOptions k8s.KubectlOptions) {
	var kRaftEnabled bool
	var err error

	It("Acquiring kRaftEnabled", func() {
		kRaftEnabled, err = isKRaftEnabledForKafkaCluster(kubectlOptions, kafkaClusterName)
		Expect(err).NotTo(HaveOccurred(), "Failed to determine if KRaft mode is enabled")
	})

	It("All brokers should have kafka_server_ metrics available", func() {
		checkMetricExistsForBrokers(kubectlOptions, kafkaLabelSelectorAll, "kafka_server_", true)
	})

	if kRaftEnabled {
		When("KRaft mode is enabled", func() {
			It("Brokers/Controllers should have kafka_server_raft_metrics_current_state_ metric available", func() {
				checkMetricExistsForBrokers(kubectlOptions, kafkaLabelSelectorBrokers, "kafka_server_raft_metrics_current_state_", true)
				checkMetricExistsForBrokers(kubectlOptions, kafkaLabelSelectorControllers, "kafka_server_raft_metrics_current_state_", true)
			})
		})
	} else {
		When("ZK mode", func() {
			It("Brokers should not have kafka_server_raft_metrics_current_state_ metric available", func() {
				checkMetricExistsForBrokers(kubectlOptions, kafkaLabelSelectorBrokers, "kafka_server_raft_metrics_current_state_", false)
			})
		})
	}
}

func checkMetricExistsForBrokers(kubectlOptions k8s.KubectlOptions, kafkaBrokerLabelSelector string, metricPrefix string, expectedMetricExists bool) {
	listOptions := metav1.ListOptions{
		LabelSelector: kafkaBrokerLabelSelector,
	}

	pods, err := k8s.ListPodsE(GinkgoT(), &kubectlOptions, listOptions)
	Expect(err).NotTo(HaveOccurred(), "Failed to list pods")

	Expect(
		len(pods)).To(BeNumerically(">", 0),
		fmt.Sprintf("No Kafka pods found with the specified label selector: %s", kafkaBrokerLabelSelector),
	)

	for _, pod := range pods {
		actualMetricExists, err := metricExistsInPod(pod, kubectlOptions, metricPrefix)
		Expect(err).NotTo(HaveOccurred(), fmt.Sprintf("Failed to execute command inside pod %s", pod.Name))

		Expect(actualMetricExists).To(Equal(expectedMetricExists))
	}
}

func metricExistsInPod(pod coreV1.Pod, kubectlOptions k8s.KubectlOptions, metricPrefix string) (bool, error) {
	command := fmt.Sprintf("exec %s --container kafka -- sh -c 'curl -s http://localhost:%s/metrics | grep \"^%s\"'", pod.Name, jmxExporterPort, metricPrefix)
	output, err := k8s.RunKubectlAndGetOutputE(GinkgoT(),
		&kubectlOptions,
		strings.Split(command, " ")...)

	return strings.Contains(output, metricPrefix), err
}

func isKRaftEnabledForKafkaCluster(kubectlOptions k8s.KubectlOptions, kafkaClusterName string) (bool, error) {
	if kubectlOptions.Namespace == "" {
		return false, fmt.Errorf("kubectlOptions.Namespace must be set")
	}
	command := fmt.Sprintf("get %s %s -o jsonpath={.spec.KRaftMode}", kafkaKind, kafkaClusterName)
	kraftModeValue, err := k8s.RunKubectlAndGetOutputE(
		GinkgoT(),
		&kubectlOptions,
		strings.Split(command, " ")...)

	if err != nil {
		return false, fmt.Errorf("failed to get KafkaCluster '%s': %w", kafkaClusterName, err)
	}

	return strings.ToLower(kraftModeValue) == "true", nil
}
