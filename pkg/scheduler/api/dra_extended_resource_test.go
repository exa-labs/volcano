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

package api

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// TestNodeInfoTaintedDRADevicesThroughTransitions walks a node that serves
// nvidia.com/gpu through DRA through the moves a session makes: a task on 2
// healthy and 2 tainted devices and a task on 4 healthy ones are evicted, a
// pending task is pipelined, and the moves are discarded, removed and cloned.
// At every step the node's used stays within its allocatable, and its future
// idle counts only the healthy devices the evictions give back.
func TestNodeInfoTaintedDRADevicesThroughTransitions(t *testing.T) {
	const gpu = v1.ResourceName("nvidia.com/gpu")
	request := func(gpus string) v1.ResourceList {
		return BuildResourceList("1", "1Gi", ScalarResource{Name: string(gpu), Value: gpus})
	}
	node := NewNodeInfo(buildNode("n1", nil, BuildResourceList("16", "64Gi", ScalarResource{Name: "pods", Value: "110"})))
	mixed := NewTaskInfo(buildPod("c1", "mixed", "n1", v1.PodRunning, request("4"), nil, nil))
	healthy := NewTaskInfo(buildPod("c1", "healthy", "n1", v1.PodRunning, request("4"), nil, nil))
	pending := NewTaskInfo(buildPod("c1", "pending", "", v1.PodPending, request("6"), nil, nil))
	for _, task := range []*TaskInfo{mixed, healthy} {
		if err := node.AddTask(task); err != nil {
			t.Fatal(err)
		}
	}
	// 8 devices, 2 of them tainted and held by mixed.
	node.SetDRAExtendedResources(DRAExtendedResources{gpu: {
		DeviceClass:    "gpu.nvidia.com",
		Capacity:       6,
		UnusableByTask: map[types.UID]int64{mixed.Pod.UID: 2},
	}})

	check := func(step string, allocatable, futureIdle float64) {
		t.Helper()
		if got := node.Allocatable.Get(gpu); got != allocatable*1000 {
			t.Errorf("%s: allocatable gpu: want %v, got %v", step, allocatable*1000, got)
		}
		if got := node.FutureIdle().Get(gpu); got != futureIdle*1000 {
			t.Errorf("%s: future idle gpu: want %v, got %v", step, futureIdle*1000, got)
		}
		if ok, names := node.Used.LessEqualWithResourcesName(node.Allocatable, Zero); !ok {
			t.Errorf("%s: used exceeds allocatable for %v: used %s, allocatable %s", step, names, node.Used, node.Allocatable)
		}
		if node.Idle.Get(gpu) < 0 {
			t.Errorf("%s: idle gpu below zero: %v", step, node.Idle.Get(gpu))
		}
	}
	check("both running", 8, 0)
	if got := node.Releasable(mixed).Get(gpu); got != 2000 {
		t.Errorf("mixed releasable gpu: want its 2 healthy devices, got %v", got)
	}
	if got := node.Releasable(healthy); got != healthy.Resreq {
		t.Errorf("healthy releasable: want its request itself, got %v", got)
	}

	evict := func(task *TaskInfo, status TaskStatus) {
		task.Status = status
		node.UpdateTask(task)
	}
	evict(mixed, Releasing)
	check("mixed releasing", 8, 2)
	evict(healthy, Releasing)
	check("both releasing", 8, 6)
	pending.Status = Pipelined
	if err := node.AddTask(pending); err != nil {
		t.Fatal(err)
	}
	check("pending pipelined", 8, 0)

	clone := node.Clone()
	if got, want := clone.FutureIdle().Get(gpu), node.FutureIdle().Get(gpu); got != want {
		t.Errorf("clone future idle gpu: want %v, got %v", want, got)
	}
	if got, want := clone.Allocatable.Get(gpu), node.Allocatable.Get(gpu); got != want {
		t.Errorf("clone allocatable gpu: want %v, got %v", want, got)
	}

	// Discarded: the pipelined task leaves, the evictions are undone.
	node.RemoveTask(pending)
	check("pipeline discarded", 8, 6)
	evict(healthy, Running)
	evict(mixed, Running)
	check("evictions discarded", 8, 0)

	// The mixed task's pod is gone: its tainted devices go with it.
	node.RemoveTask(mixed)
	check("mixed removed", 6, 2)
	mixed.Status = Running
	if err := node.AddTask(mixed); err != nil {
		t.Fatal(err)
	}
	check("mixed added back", 8, 0)
	node.RemoveTask(mixed)
	node.RemoveTask(healthy)
	check("both removed", 6, 6)
}
