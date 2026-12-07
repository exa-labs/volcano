/*
Copyright 2026 The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package prioritypack

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

func ppDRANode(name string) *api.NodeInfo {
	ni := api.NewNodeInfo(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: v1.NodeStatus{
			Allocatable: v1.ResourceList{
				v1.ResourceCPU:    resource.MustParse("64"),
				v1.ResourceMemory: resource.MustParse("256Gi"),
			},
		},
	})
	ni.SetDRADeviceClasses(api.DRADeviceClasses{
		api.DefaultGPUDRADeviceClass: {Capacity: 8},
	})
	return ni
}

func ppDRATask(name, uid, claimKey string, draGPUs int64, priority int32, status api.TaskStatus) *api.TaskInfo {
	p := priority
	ti := api.NewTaskInfo(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(uid)},
		Spec: v1.PodSpec{
			Priority: &p,
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4")},
				},
			}},
		},
	})
	ti.Priority = priority
	ti.Status = status
	if draGPUs > 0 {
		ti.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: draGPUs}}
		if claimKey != "" {
			ti.ResourceClaimKeys = []string{claimKey}
			ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
				claimKey: {api.DefaultGPUDRADeviceClass: {Count: draGPUs}},
			}
		}
	}
	return ti
}

func TestPriorityPackScoresDRAGPUNodesAndPreemptCandidates(t *testing.T) {
	plugin := New(framework.Arguments{
		WeightArg:   10,
		ResourceArg: DefaultResource,
	}).(*priorityPackPlugin)

	// Node-same: already holds a priority -2 DRA pod (ceiling -2).
	// Node-low: holds 4 GPUs of priority -6 DRA pods (ceiling -6).
	// Node-empty: no GPUs held.
	nodeSame := ppDRANode("node-same")
	_ = nodeSame.AddTask(ppDRATask("hi-existing", "u1", "default/c1", 2, -2, api.Running))

	nodeLow := ppDRANode("node-low")
	_ = nodeLow.AddTask(ppDRATask("lo-existing", "u2", "default/c2", 4, -6, api.Running))

	nodeEmpty := ppDRANode("node-empty")

	arriving := ppDRATask("arriving", "u3", "default/c3", 1, -2, api.Pending)
	if !plugin.scores(arriving) {
		t.Fatalf("expected DRA GPU task to be scored by prioritypack")
	}

	scores := plugin.batchScores(arriving, []*api.NodeInfo{nodeSame, nodeLow, nodeEmpty})
	if scores["node-same"] != 1000 || scores["node-empty"] != 1000 || scores["node-low"] != 0 {
		t.Fatalf("unexpected DRA prioritypack scores: %v (want node-same=1000, node-empty=1000, node-low=0)", scores)
	}

	// Preempt candidate check: scoring through sessionNodes uses the live DRA node
	// even if preempt hands over a victim-stripped clone.
	strippedLow := nodeLow.Clone()
	strippedLow.RemoveTask(nodeLow.Tasks[api.PodKey(nodeLow.Tasks["default/lo-existing"].Pod)])
	liveNodes := map[string]*api.NodeInfo{
		"node-same":  nodeSame,
		"node-low":   nodeLow,
		"node-empty": nodeEmpty,
	}
	preemptScores := plugin.batchScores(arriving, sessionNodes(liveNodes, []*api.NodeInfo{nodeSame, strippedLow}))
	if preemptScores["node-same"] <= preemptScores["node-low"] {
		t.Fatalf("preempt candidate on DRA node with victims should still cost more than same-priority node: %v", preemptScores)
	}
}

func TestPriorityPackDRAObserveMetricsAndSharedClaims(t *testing.T) {
	plugin := New(framework.Arguments{
		WeightArg:   10,
		ResourceArg: DefaultResource,
	}).(*priorityPackPlugin)

	// Mixed node: 1 high-priority DRA pod (priority -2, 1 GPU) + 2 low-priority pods
	// sharing ONE 2-GPU claim (priority -6) -> 2 GPUs capped (not 4), 1 mixed node.
	mixed := ppDRANode("dra-mixed")
	_ = mixed.AddTask(ppDRATask("hi", "u1", "default/c-hi", 1, -2, api.Running))
	_ = mixed.AddTask(ppDRATask("lo-a", "u2", "default/c-shared", 2, -6, api.Running))
	_ = mixed.AddTask(ppDRATask("lo-b", "u3", "default/c-shared", 2, -6, api.Running))

	uniform := ppDRANode("dra-uniform")
	_ = uniform.AddTask(ppDRATask("u-a", "u4", "default/c-u", 4, -6, api.Running))

	plugin.observe(map[string]*api.NodeInfo{"dra-mixed": mixed, "dra-uniform": uniform})
	if got := testutil.ToFloat64(cappedResource.WithLabelValues(DefaultResource)); got != 2 {
		t.Fatalf("prioritypack_capped_resource = %v, want 2", got)
	}
	if got := testutil.ToFloat64(mixedNodes.WithLabelValues(DefaultResource)); got != 1 {
		t.Fatalf("prioritypack_mixed_nodes = %v, want 1", got)
	}

	// Explicit empty draDeviceClass disables DRA participation.
	disabled := New(framework.Arguments{
		WeightArg:         10,
		ResourceArg:       DefaultResource,
		DRADeviceClassArg: "",
	}).(*priorityPackPlugin)
	if disabled.scores(ppDRATask("p", "u5", "default/c5", 1, -2, api.Pending)) {
		t.Fatalf("expected prioritypack with draDeviceClass=\"\" to skip DRA task")
	}
}
