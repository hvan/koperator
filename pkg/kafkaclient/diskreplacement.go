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

package kafkaclient

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type DiskReplacementHealth struct {
	LeaderCount      int
	AssignmentDigest string
	LogDirs          []string
}

type DiskReplacementClient interface {
	DiskReplacementSafety(context.Context, int32, bool) (DiskReplacementHealth, error)
}

// DiskReplacementSafety always fetches fresh metadata, including internal topics.
// requireTarget is false only after the old broker has been stopped.
func (k *kafkaClient) DiskReplacementSafety(ctx context.Context, brokerID int32, requireTarget bool) (DiskReplacementHealth, error) {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	reassignments, err := kmsg.NewPtrListPartitionReassignmentsRequest().RequestWith(ctx, k.client)
	if err != nil {
		return DiskReplacementHealth{}, fmt.Errorf("cannot verify replica reassignments: %w", err)
	}
	if err := kerr.ErrorForCode(reassignments.ErrorCode); err != nil {
		return DiskReplacementHealth{}, err
	}
	if len(reassignments.Topics) > 0 {
		return DiskReplacementHealth{}, fmt.Errorf("kafka replica reassignment is in progress")
	}
	meta, err := topicMetadataRequest().RequestWith(ctx, k.client)
	if err != nil {
		return DiskReplacementHealth{}, err
	}
	minISR, err := k.maintenanceMinISR(ctx, meta, brokerID)
	if err != nil {
		return DiskReplacementHealth{}, err
	}
	health, err := replacementHealth(meta, brokerID, minISR, requireTarget)
	if err != nil {
		return health, err
	}
	if requireTarget {
		dirs, err := kmsg.NewPtrDescribeLogDirsRequest().RequestWith(ctx, k.client.Broker(int(brokerID)))
		if err != nil {
			return health, fmt.Errorf("cannot verify broker log directories: %w", err)
		}
		if err := kerr.ErrorForCode(dirs.ErrorCode); err != nil {
			return health, err
		}
		if len(dirs.Dirs) == 0 {
			return health, fmt.Errorf("broker log-directory inventory is empty")
		}
		for _, dir := range dirs.Dirs {
			if err := kerr.ErrorForCode(dir.ErrorCode); err != nil {
				return health, fmt.Errorf("log directory %s is offline: %w", dir.Dir, err)
			}
			health.LogDirs = append(health.LogDirs, dir.Dir)
		}
		if err := verifyLocalPartitions(meta, brokerID, dirs.Dirs); err != nil {
			return health, err
		}
	}
	return health, nil
}

// Cross-check disk contents against metadata so a filtered inventory cannot hide
// replicas that would be destroyed with the disk.
func verifyLocalPartitions(meta *kmsg.MetadataResponse, brokerID int32, dirs []kmsg.DescribeLogDirsResponseDir) error {
	expected := map[string]bool{}
	for _, topic := range meta.Topics {
		for _, partition := range topic.Partitions {
			if slices.Contains(partition.Replicas, brokerID) {
				expected[*topic.Topic+"/"+strconv.Itoa(int(partition.Partition))] = true
			}
		}
	}
	for _, dir := range dirs {
		for _, topic := range dir.Topics {
			for _, partition := range topic.Partitions {
				key := topic.Topic + "/" + strconv.Itoa(int(partition.Partition))
				if !expected[key] || partition.IsFuture {
					return fmt.Errorf("local replica %s is missing from metadata, duplicated, or moving between disks", key)
				}
				delete(expected, key)
			}
		}
	}
	if len(expected) != 0 {
		return fmt.Errorf("broker log directories do not contain every assigned partition")
	}
	return nil
}

func (k *kafkaClient) maintenanceMinISR(ctx context.Context, meta *kmsg.MetadataResponse, brokerID int32) (map[string]int, error) {
	// Query every available replica broker: inherited topic defaults can differ
	// between brokers that may become leaders. Use the strictest effective value.
	topicsByBroker := map[int32]map[string]bool{}
	available := map[int32]bool{}
	for _, broker := range meta.Brokers {
		available[broker.NodeID] = true
	}
	for _, topic := range meta.Topics {
		if topic.Topic == nil || topic.ErrorCode != 0 {
			return nil, fmt.Errorf("incomplete topic inventory")
		}
		for _, partition := range topic.Partitions {
			if !slices.Contains(partition.Replicas, brokerID) {
				continue
			}
			for _, replica := range partition.Replicas {
				if !available[replica] {
					continue
				}
				if topicsByBroker[replica] == nil {
					topicsByBroker[replica] = map[string]bool{}
				}
				topicsByBroker[replica][*topic.Topic] = true
			}
		}
	}
	result := map[string]int{}
	for id, topics := range topicsByBroker {
		req := kmsg.NewPtrDescribeConfigsRequest()
		for topic := range topics {
			req.Resources = append(req.Resources, kmsg.DescribeConfigsRequestResource{
				ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: topic, ConfigNames: []string{"min.insync.replicas"},
			})
		}
		resp, err := req.RequestWith(ctx, k.client.Broker(int(id)))
		if err != nil {
			return nil, fmt.Errorf("cannot verify effective minISR on broker %d: %w", id, err)
		}
		if len(resp.Resources) != len(topics) {
			return nil, fmt.Errorf("incomplete minISR configuration response")
		}
		for _, resource := range resp.Resources {
			if !topics[resource.ResourceName] || resource.ResourceType != kmsg.ConfigResourceTypeTopic {
				return nil, fmt.Errorf("unexpected or repeated minISR configuration resource")
			}
			delete(topics, resource.ResourceName)
			if err := kerr.ErrorForCode(resource.ErrorCode); err != nil {
				return nil, err
			}
			found := false
			for _, config := range resource.Configs {
				if config.Name != "min.insync.replicas" || config.Value == nil {
					continue
				}
				value, err := strconv.Atoi(*config.Value)
				if err != nil || value < 1 {
					return nil, fmt.Errorf("invalid minISR for topic %s", resource.ResourceName)
				}
				result[resource.ResourceName] = max(result[resource.ResourceName], value)
				found = true
			}
			if !found {
				return nil, fmt.Errorf("minISR is missing for topic %s", resource.ResourceName)
			}
		}
	}
	return result, nil
}

func replacementHealth(meta *kmsg.MetadataResponse, brokerID int32, minISR map[string]int, requireTarget bool) (DiskReplacementHealth, error) {
	health := DiskReplacementHealth{}
	available := map[int32]bool{}
	for _, broker := range meta.Brokers {
		available[broker.NodeID] = true
	}
	if len(available) == 0 || (requireTarget && !available[brokerID]) {
		return health, fmt.Errorf("broker metadata is unavailable")
	}
	var assignments []string
	for _, topic := range meta.Topics {
		if topic.Topic == nil || topic.ErrorCode != 0 || len(topic.Partitions) == 0 {
			return health, fmt.Errorf("topic metadata is incomplete")
		}
		for _, partition := range topic.Partitions {
			// Include follower partitions on every target disk; unrelated partitions
			// are not minISR blockers for this operation.
			if !slices.Contains(partition.Replicas, brokerID) {
				continue
			}
			if partition.ErrorCode != 0 || partition.Leader < 0 || !available[partition.Leader] ||
				!slices.Contains(partition.ISR, partition.Leader) {
				return health, fmt.Errorf("topic %s partition %d has no healthy leader", *topic.Topic, partition.Partition)
			}
			required, exists := minISR[*topic.Topic]
			if !exists || required < 1 {
				return health, fmt.Errorf("effective minISR is unknown for topic %s", *topic.Topic)
			}
			// The target cannot count toward redundancy while stopped or rebuilding.
			survivors := map[int32]bool{}
			for _, id := range partition.ISR {
				if id != brokerID && available[id] && slices.Contains(partition.Replicas, id) && !slices.Contains(partition.OfflineReplicas, id) {
					survivors[id] = true
				}
			}
			if len(survivors) < required {
				return health, fmt.Errorf("topic %s partition %d requires %d surviving ISR; found %d",
					*topic.Topic, partition.Partition, required, len(survivors))
			}
			if requireTarget && (len(partition.ISR) != len(partition.Replicas) || len(partition.OfflineReplicas) > 0) {
				return health, fmt.Errorf("topic %s partition %d has not recovered full ISR", *topic.Topic, partition.Partition)
			}
			if requireTarget {
				for _, replica := range partition.Replicas {
					if !available[replica] || !slices.Contains(partition.ISR, replica) {
						return health, fmt.Errorf("topic %s partition %d has an unavailable replica", *topic.Topic, partition.Partition)
					}
				}
			}
			if partition.Leader == brokerID {
				health.LeaderCount++
			}
			// Demotion may reorder replicas without moving data. Hash membership,
			// not preference order, and include topic ID to detect topic recreation.
			replicas := slices.Clone(partition.Replicas)
			slices.Sort(replicas)
			assignments = append(assignments, fmt.Sprintf("%s/%x/%d/%v", *topic.Topic, topic.TopicID, partition.Partition, replicas))
		}
	}
	slices.Sort(assignments)
	health.AssignmentDigest = fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(assignments, "\n"))))
	return health, nil
}
