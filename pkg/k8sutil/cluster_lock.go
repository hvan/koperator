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

package k8sutil

import "sync"

var clusterReconcileLocks sync.Map

// LockCluster serializes first-party topology writers with maintenance acceptance.
// Kubernetes optimistic concurrency provides durable ownership across restarts.
// This lock is process-local; multiple operator replicas still need shared leader election.
func LockCluster(namespace, name string) func() {
	value, _ := clusterReconcileLocks.LoadOrStore(namespace+"/"+name, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}
