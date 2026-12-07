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

package binpack

import (
	"math"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

func buildBinpackNode(name, legacyGPUs string, draGPUs int64) *api.NodeInfo {
	alloc := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("64"),
		v1.ResourceMemory: resource.MustParse("256Gi"),
	}
	if legacyGPUs != "" {
		alloc[api.GPUResourceName] = resource.MustParse(legacyGPUs)
	}
	ni := api.NewNodeInfo(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     v1.NodeStatus{Allocatable: alloc, Capacity: alloc},
	})
	if draGPUs > 0 {
		ni.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: draGPUs},
		})
	}
	return ni
}

func buildBinpackTask(name, uid, cpu, mem, legacyGPUs, draClass string, draCount int64, status api.TaskStatus) *api.TaskInfo {
	reqs := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse(cpu),
		v1.ResourceMemory: resource.MustParse(mem),
	}
	if legacyGPUs != "" {
		reqs[api.GPUResourceName] = resource.MustParse(legacyGPUs)
	}
	ti := api.NewTaskInfo(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID(uid)},
		Spec: v1.PodSpec{
			Containers: []v1.Container{{
				Name:      "work",
				Resources: v1.ResourceRequirements{Requests: reqs},
			}},
		},
	})
	ti.Status = status
	if draClass != "" && draCount > 0 {
		claimKey := "default/claim-" + name
		ti.DRAResreq = map[string]*api.DRAResource{draClass: {Count: draCount}}
		ti.ResourceClaimKeys = []string{claimKey}
		ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
			claimKey: {draClass: {Count: draCount}},
		}
	}
	return ti
}

func TestBinpackScoresDRAGPUsAndMatchesLegacy(t *testing.T) {
	weight := calculateWeight(framework.Arguments{
		BinpackWeight:                      10,
		BinpackCPU:                         1,
		BinpackMemory:                      1,
		BinpackResources:                   "cpu,memory,nvidia.com/gpu",
		"binpack.resources.cpu":            1,
		"binpack.resources.memory":         1,
		"binpack.resources.nvidia.com/gpu": 10,
	})

	// Compare a legacy node (4/8 GPUs used) vs an identical DRA node (4/8 GPUs used).
	legacyFull := buildBinpackNode("legacy-full", "8", 0)
	legacyEmpty := buildBinpackNode("legacy-empty", "8", 0)
	_ = legacyFull.AddTask(buildBinpackTask("l-run", "u1", "8", "32Gi", "4", "", 0, api.Running))

	draFull := buildBinpackNode("dra-full", "", 8)
	draEmpty := buildBinpackNode("dra-empty", "", 8)
	_ = draFull.AddTask(buildBinpackTask("d-run", "u2", "8", "32Gi", "", api.DefaultGPUDRADeviceClass, 4, api.Running))

	legacyPod := buildBinpackTask("l-new", "u3", "4", "16Gi", "1", "", 0, api.Pending)
	draPod := buildBinpackTask("d-new", "u4", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 1, api.Pending)

	legacyFullScore := BinPackingScore(legacyPod, legacyFull, weight)
	legacyEmptyScore := BinPackingScore(legacyPod, legacyEmpty, weight)
	draFullScore := BinPackingScore(draPod, draFull, weight)
	draEmptyScore := BinPackingScore(draPod, draEmpty, weight)

	if math.Abs(legacyFullScore-draFullScore) > 1e-6 {
		t.Fatalf("DRA fuller-node score (%v) != identical legacy score (%v)", draFullScore, legacyFullScore)
	}
	if math.Abs(legacyEmptyScore-draEmptyScore) > 1e-6 {
		t.Fatalf("DRA empty-node score (%v) != identical legacy empty score (%v)", draEmptyScore, legacyEmptyScore)
	}
	if draFullScore <= draEmptyScore {
		t.Fatalf("expected fuller DRA node (%v) to outscore empty DRA node (%v)", draFullScore, draEmptyScore)
	}

	// In-session allocation: placing a second DRA pod sees the first pod's live DRA allocation.
	_ = draEmpty.AddTask(buildBinpackTask("d-alloc", "u5", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 2, api.Allocated))
	draAfterAlloc := BinPackingScore(draPod, draEmpty, weight)
	if draAfterAlloc <= draEmptyScore {
		t.Fatalf("in-session Allocated DRA task did not raise binpack score (%v <= %v)", draAfterAlloc, draEmptyScore)
	}
}

func TestBinpackDRAFutureOccupancyWithReleasingAndPipelined(t *testing.T) {
	weight := calculateWeight(framework.Arguments{
		BinpackWeight:                      10,
		BinpackCPU:                         1,
		BinpackMemory:                      1,
		BinpackResources:                   "cpu,memory,nvidia.com/gpu",
		"binpack.resources.nvidia.com/gpu": 10,
	})

	// Both nodes have plenty of idle CPU/memory, and 0 idle GPUs (all 8 GPUs used),
	// with 4 GPUs Releasing. Node B already has 2 GPUs Pipelined, so future occupancy
	// on Node B (6+1=7/8) is fuller than Node A (4+1=5/8).
	nodeA := buildBinpackNode("dra-a", "", 8)
	_ = nodeA.AddTask(buildBinpackTask("a-keep", "u1", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 4, api.Running))
	_ = nodeA.AddTask(buildBinpackTask("a-rel", "u2", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 4, api.Releasing))

	nodeB := buildBinpackNode("dra-b", "", 8)
	_ = nodeB.AddTask(buildBinpackTask("b-keep", "u3", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 4, api.Running))
	_ = nodeB.AddTask(buildBinpackTask("b-rel", "u4", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 4, api.Releasing))
	_ = nodeB.AddTask(buildBinpackTask("b-pipe", "u5", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 2, api.Pipelined))

	pending := buildBinpackTask("p-new", "u6", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 1, api.Pending)
	scoreA := BinPackingScore(pending, nodeA, weight)
	scoreB := BinPackingScore(pending, nodeB, weight)
	if scoreA <= 0 || scoreB <= 0 {
		t.Fatalf("expected positive future-occupancy scores on DRA releasing nodes, got A=%v B=%v", scoreA, scoreB)
	}
	if scoreB <= scoreA {
		t.Fatalf("expected node with pipelined DRA reservation (B=%v) to outscore node without (A=%v)", scoreB, scoreA)
	}
}

func TestBinpackDRADeviceClassOverrideAndOptOut(t *testing.T) {
	optOut := calculateWeight(framework.Arguments{
		BinpackWeight:                      10,
		BinpackCPU:                         1,
		BinpackMemory:                      1,
		BinpackResources:                   "cpu,memory,nvidia.com/gpu",
		"binpack.resources.nvidia.com/gpu": 10,
		"binpack.draDeviceClasses.nvidia.com/gpu": "",
	})
	nodeA := buildBinpackNode("dra-a", "", 8)
	nodeB := buildBinpackNode("dra-b", "", 8)
	_ = nodeB.AddTask(buildBinpackTask("run", "u1", "0", "0", "", api.DefaultGPUDRADeviceClass, 6, api.Running))
	pod := buildBinpackTask("pod", "u2", "4", "16Gi", "", api.DefaultGPUDRADeviceClass, 1, api.Pending)

	// With DRA disabled, GPU dimension drops out and both nodes tie on CPU/memory.
	if BinPackingScore(pod, nodeA, optOut) != BinPackingScore(pod, nodeB, optOut) {
		t.Fatalf("expected equal scores when DRA DeviceClass pairing is explicitly disabled")
	}

	// With default pairing, nodeB (6/8 GPUs used) strictly beats nodeA (0/8 GPUs used).
	def := calculateWeight(framework.Arguments{
		BinpackWeight:                      10,
		BinpackCPU:                         1,
		BinpackMemory:                      1,
		BinpackResources:                   "cpu,memory,nvidia.com/gpu",
		"binpack.resources.nvidia.com/gpu": 10,
	})
	if BinPackingScore(pod, nodeB, def) <= BinPackingScore(pod, nodeA, def) {
		t.Fatalf("expected default DRA GPU pairing to prefer fuller DRA node")
	}
}
