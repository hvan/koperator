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
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func replacementMetadata() *kmsg.MetadataResponse {
	name := "__consumer_offsets"
	return &kmsg.MetadataResponse{
		Brokers: []kmsg.MetadataResponseBroker{{NodeID: 0}, {NodeID: 1}, {NodeID: 2}},
		Topics: []kmsg.MetadataResponseTopic{{
			Topic: &name, IsInternal: true,
			Partitions: []kmsg.MetadataResponseTopicPartition{{
				Partition: 0, Leader: 1, Replicas: []int32{0, 1, 2}, ISR: []int32{0, 1, 2},
			}},
		}},
	}
}

func TestReplacementHealth(t *testing.T) {
	tests := []struct {
		name   string
		change func(*kmsg.MetadataResponse)
		minISR int
		online bool
		err    string
	}{
		{name: "healthy internal follower partition", minISR: 2, online: true},
		{name: "stopped target", minISR: 2, change: func(m *kmsg.MetadataResponse) {
			m.Brokers = m.Brokers[1:]
			m.Topics[0].Partitions[0].ISR = []int32{1, 2}
		}},
		{name: "target does not count towards minISR", minISR: 2, online: true, err: "found 1",
			change: func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].ISR = []int32{0, 1} }},
		{name: "strict topic minISR", minISR: 3, online: true, err: "found 2"},
		{name: "unknown minISR", online: true, err: "minISR is unknown"},
		{name: "offline leader", minISR: 2, online: true, err: "healthy leader",
			change: func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].Leader = -1 }},
		{name: "offline surviving replica", minISR: 2, online: true, err: "found 1",
			change: func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].OfflineReplicas = []int32{2} }},
		{name: "incomplete partition response", minISR: 2, online: true, err: "healthy leader",
			change: func(m *kmsg.MetadataResponse) { m.Topics[0].Partitions[0].ErrorCode = 5 }},
		{name: "unrelated unhealthy partition is not a minISR gate", minISR: 2, online: true,
			change: func(m *kmsg.MetadataResponse) {
				m.Topics[0].Partitions = append(m.Topics[0].Partitions, kmsg.MetadataResponseTopicPartition{
					Partition: 1, Leader: -1, Replicas: []int32{1, 2}, ISR: []int32{1},
				})
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := replacementMetadata()
			if tt.change != nil {
				tt.change(meta)
			}
			_, err := replacementHealth(meta, 0, map[string]int{"__consumer_offsets": tt.minISR}, tt.online)
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestReplacementAssignmentIdentity(t *testing.T) {
	meta := replacementMetadata()
	config := map[string]int{"__consumer_offsets": 2}
	before, err := replacementHealth(meta, 0, config, true)
	require.NoError(t, err)
	meta.Topics[0].Partitions[0].Replicas = []int32{1, 2, 0}
	after, err := replacementHealth(meta, 0, config, true)
	require.NoError(t, err)
	require.Equal(t, before.AssignmentDigest, after.AssignmentDigest, "demotion can reorder preferred replicas")
	meta.Topics[0].TopicID[0] = 1
	after, err = replacementHealth(meta, 0, config, true)
	require.NoError(t, err)
	require.NotEqual(t, before.AssignmentDigest, after.AssignmentDigest, "topic recreation changes its identity")
}

func TestDiskReplacementSafetyProtocol(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3), kfake.SeedTopics(1, "__consumer_offsets"))
	t.Cleanup(cluster.Close)
	k := openTestClient(t, cluster)
	var brokers []int32
	cluster.ControlKey(int16(kmsg.DescribeConfigs), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		brokers = append(brokers, cluster.CurrentNode())
		resp := req.ResponseKind().(*kmsg.DescribeConfigsResponse)
		value := "1"
		if cluster.CurrentNode() == 2 {
			value = "2"
		}
		for _, resource := range req.(*kmsg.DescribeConfigsRequest).Resources {
			resp.Resources = append(resp.Resources, kmsg.DescribeConfigsResponseResource{
				ResourceType: resource.ResourceType, ResourceName: resource.ResourceName,
				Configs: []kmsg.DescribeConfigsResponseResourceConfig{{Name: "min.insync.replicas", Value: &value}},
			})
		}
		return resp, nil, true
	})
	cluster.ControlKey(int16(kmsg.DescribeLogDirs), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		resp := req.ResponseKind().(*kmsg.DescribeLogDirsResponse)
		resp.Dirs = []kmsg.DescribeLogDirsResponseDir{{Dir: "/data/kafka",
			Topics: []kmsg.DescribeLogDirsResponseDirTopic{{Topic: "__consumer_offsets",
				Partitions: []kmsg.DescribeLogDirsResponseDirTopicPartition{{Partition: 0}},
			}},
		}}
		return resp, nil, true
	})
	health, err := k.(DiskReplacementClient).DiskReplacementSafety(context.Background(), 0, true)
	require.NoError(t, err)
	require.ElementsMatch(t, []int32{0, 1, 2}, brokers, "verify defaults on all candidate leaders")
	require.Equal(t, []string{"/data/kafka"}, health.LogDirs)

	cluster.ControlKey(int16(kmsg.ListPartitionReassignments), func(req kmsg.Request) (kmsg.Response, error, bool) {
		resp := req.ResponseKind().(*kmsg.ListPartitionReassignmentsResponse)
		resp.ErrorCode = 29
		return resp, nil, true
	})
	_, err = k.(DiskReplacementClient).DiskReplacementSafety(context.Background(), 0, true)
	require.Error(t, err, "unknown reassignment state must never count as idle")
}

func TestLocalPartitionsMustMatchMetadata(t *testing.T) {
	meta := replacementMetadata()
	dirs := []kmsg.DescribeLogDirsResponseDir{{Dir: "/data/kafka",
		Topics: []kmsg.DescribeLogDirsResponseDirTopic{{Topic: "__consumer_offsets",
			Partitions: []kmsg.DescribeLogDirsResponseDirTopicPartition{{Partition: 0}},
		}},
	}}
	require.NoError(t, verifyLocalPartitions(meta, 0, dirs))
	require.Error(t, verifyLocalPartitions(meta, 0, nil), "missing on-disk replicas cannot pass preflight")
	meta.Topics = nil
	require.Error(t, verifyLocalPartitions(meta, 0, dirs), "ACL-filtered metadata must not hide a local replica")
	meta = replacementMetadata()
	dirs[0].Topics[0].Partitions[0].IsFuture = true
	require.Error(t, verifyLocalPartitions(meta, 0, dirs), "wait for log-directory moves to finish")
}
