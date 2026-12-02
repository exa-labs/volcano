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

package cache

import (
	"context"
	"fmt"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	kubefeatures "k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func TestRefreshDRAExtendedResources(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu, efa = v1.ResourceName("nvidia.com/gpu"), v1.ResourceName("vpc.amazonaws.com/efa")
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)
	gone := util.BuildPod("c1", "gone", "n1", v1.PodSucceeded, nil, "pg1", nil, nil)

	// The same devices published twice in one pool must not count twice. The
	// pool says it has both slices, so it is complete.
	n1Slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 4)
	n1Slice.Spec.Pool.ResourceSliceCount = 2
	duplicate := n1Slice.DeepCopy()
	duplicate.Name = "n1-gpu-duplicate"
	// A device every node reaches belongs to none of them.
	shared := util.BuildGPUResourceSlice("", "gpu.nvidia.com", 4)
	shared.Name = "shared"
	shared.Spec.NodeName = nil
	shared.Spec.AllNodes = ptr.To(true)
	shared.Spec.Pool.Name = "shared"
	efaSlice := util.BuildGPUResourceSlice("n1", "efa.amazonaws.com", 2)
	adminClaim := util.BuildAllocatedResourceClaim("c1", "admin", "gpu.nvidia.com", "n1", "gpu-3")
	adminClaim.Status.Allocation.Devices.Results[0].AdminAccess = ptr.To(true)

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	objects := []func() error{}
	for _, dc := range []*resourcev1.DeviceClass{
		util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)),
		util.BuildExtendedResourceDeviceClass("efa.amazonaws.com", "efa.amazonaws.com", string(efa)),
		util.BuildDeviceClass("unmapped", nil, nil),
	} {
		objects = append(objects, func() error {
			_, err := client.ResourceV1().DeviceClasses().Create(context.Background(), dc, metav1.CreateOptions{})
			return err
		})
	}
	for _, rs := range []*resourcev1.ResourceSlice{
		n1Slice, duplicate, shared, efaSlice,
		util.BuildGPUResourceSlice("n2", "gpu.nvidia.com", 8),
	} {
		objects = append(objects, func() error {
			_, err := client.ResourceV1().ResourceSlices().Create(context.Background(), rs, metav1.CreateOptions{})
			return err
		})
	}
	for _, rc := range []*resourcev1.ResourceClaim{
		// Held by a pod that uses spec.resourceClaims: counts as allocated.
		util.BuildAllocatedResourceClaim("c1", "user", "gpu.nvidia.com", "n1", "gpu-0"),
		// The extended resource claim of a pod on the node: its request counts instead.
		util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-1", "gpu-2"),
		// The extended resource claim of a finished pod still holds its device.
		util.BuildExtendedResourceClaim(gone, "gpu.nvidia.com", "n1", "gpu-3"),
		// Admin access takes no device.
		adminClaim,
	} {
		objects = append(objects, func() error {
			_, err := client.ResourceV1().ResourceClaims(rc.Namespace).Create(context.Background(), rc, metav1.CreateOptions{})
			return err
		})
	}
	for _, create := range objects {
		if err := create(); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)

	n1 := util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)
	n2 := util.BuildNode("n2", schedulingapi.BuildResourceList("16", "64Gi",
		schedulingapi.ScalarResource{Name: "pods", Value: "110"}, schedulingapi.ScalarResource{Name: string(gpu), Value: "8"}), nil)
	for _, node := range []*v1.Node{n1, n2} {
		if err := sc.AddOrUpdateNode(node); err != nil {
			t.Fatal(err)
		}
	}
	sc.AddPod(running)

	sc.SetDRAExtendedResourceEnabled(true)
	snapshot := sc.Snapshot()

	want := schedulingapi.DRAExtendedResources{
		gpu: {DeviceClass: "gpu.nvidia.com", Capacity: 4, Allocated: 2},
		efa: {DeviceClass: "efa.amazonaws.com", Capacity: 2, Allocated: 0},
	}
	if got := snapshot.Nodes["n1"].DRAExtendedResources; !got.Equal(want) {
		t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
	}
	if got := snapshot.Nodes["n2"].DRAExtendedResources; got != nil {
		t.Errorf("device-plugin node n2: want no DRA extended resources, got %v", got)
	}
	node := snapshot.Nodes["n1"]
	for name, want := range map[string]float64{
		"allocatable gpu": 4000, "used gpu": 4000, "idle gpu": 0,
		"allocatable efa": 2000, "idle efa": 2000,
	} {
		var got float64
		switch name {
		case "allocatable gpu":
			got = node.Allocatable.Get(gpu)
		case "used gpu":
			got = node.Used.Get(gpu)
		case "idle gpu":
			got = node.Idle.Get(gpu)
		case "allocatable efa":
			got = node.Allocatable.Get(efa)
		case "idle efa":
			got = node.Idle.Get(efa)
		}
		if got != want {
			t.Errorf("n1 %s: want %v, got %v", name, want, got)
		}
	}
	// The cache's own node holds the same, so binding checks agree with the session.
	if got := sc.Nodes["n1"].Allocatable.Get(gpu); got != 4000 {
		t.Errorf("cache node n1 allocatable gpu: want 4000, got %v", got)
	}
	if got := snapshot.Nodes["n2"].Allocatable.Get(gpu); got != 8000 {
		t.Errorf("n2 allocatable gpu: want 8000, got %v", got)
	}

	// A node update keeps the DRA devices.
	updated := n1.DeepCopy()
	updated.Labels = map[string]string{"updated": "true"}
	if err := sc.AddOrUpdateNode(updated); err != nil {
		t.Fatal(err)
	}
	if got := sc.Nodes["n1"].Allocatable.Get(gpu); got != 4000 {
		t.Errorf("cache node n1 allocatable gpu after a node update: want 4000, got %v", got)
	}

	// Turned off, the nodes are accounted from their status alone again.
	sc.SetDRAExtendedResourceEnabled(false)
	snapshot = sc.Snapshot()
	if got := snapshot.Nodes["n1"]; got.DRAExtendedResources != nil || got.Allocatable.Get(gpu) != 0 {
		t.Errorf("n1 with the feature off: want no DRA extended resources, got %v and allocatable gpu %v",
			got.DRAExtendedResources, got.Allocatable.Get(gpu))
	}
}

// TestRefreshDRAExtendedResourcesSharedDevices checks that a device the classes
// of two names both select is offered under one name only: the first in name
// order. The names' capacities then add up to the node's devices.
func TestRefreshDRAExtendedResourcesSharedDevices(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const driver = "accel.example.com"
	// big is the first name: its class selects the two big devices.
	// all comes second: its class selects all four devices.
	const big, all = v1.ResourceName("example.com/a-big"), v1.ResourceName("example.com/b-all")
	bigClass := util.BuildDeviceClass("big", []resourcev1.DeviceSelector{{
		CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == 'accel.example.com' && device.attributes['accel.example.com'].kind == 'big'`},
	}}, nil)
	bigClass.Spec.ExtendedResourceName = ptr.To(string(big))
	allClass := util.BuildExtendedResourceDeviceClass("all", driver, string(all))

	kind := func(k string) map[resourcev1.QualifiedName]resourcev1.DeviceAttribute {
		return map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"kind": {StringValue: ptr.To(k)}}
	}
	slice := util.BuildResourceSlice("n1-accel", driver, "n1",
		resourcev1.ResourcePool{Name: "n1", Generation: 1, ResourceSliceCount: 1},
		[]resourcev1.Device{
			util.BuildDevice("gpu-0", kind("big"), nil),
			util.BuildDevice("gpu-1", kind("big"), nil),
			util.BuildDevice("gpu-2", kind("small"), nil),
			util.BuildDevice("gpu-3", kind("small"), nil),
		})

	// A pod on the node that asked for all, and whose claim got a big device:
	// its request counts under all, and the big device stays allocated under
	// big, so neither name offers it again.
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(all), Value: "1"}), "pg1", nil, nil)
	extendedClaim := util.BuildExtendedResourceClaim(running, driver, "n1", "gpu-1")

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	for _, dc := range []*resourcev1.DeviceClass{bigClass, allClass} {
		if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(), dc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), slice, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResourceV1().ResourceClaims("c1").Create(context.Background(), extendedClaim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)

	n1 := util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)
	if err := sc.AddOrUpdateNode(n1); err != nil {
		t.Fatal(err)
	}
	sc.AddPod(running)
	sc.SetDRAExtendedResourceEnabled(true)
	node := sc.Snapshot().Nodes["n1"]

	want := schedulingapi.DRAExtendedResources{
		big: {DeviceClass: "big", Capacity: 2, Allocated: 1},
		all: {DeviceClass: "all", Capacity: 2, Allocated: 0},
	}
	if got := node.DRAExtendedResources; !got.Equal(want) {
		t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
	}
	if got := node.Allocatable.Get(big) + node.Allocatable.Get(all); got != 4000 {
		t.Errorf("n1 allocatable over both names: want the node's 4 devices (4000), got %v", got)
	}
	if got := node.Idle.Get(big) + node.Idle.Get(all); got != 2000 {
		t.Errorf("n1 idle over both names: want 2 free devices (2000), got %v", got)
	}
}

// TestRefreshDRAExtendedResourcesTaintedDevices checks that a device with a
// NoSchedule or NoExecute taint is not offered, since the claims generated
// for extended resources tolerate no taint: it is out of the capacity, free
// or held by a user claim. One a task's own claim holds for its request is
// counted with the task, which counts it as used, so the node's used never
// exceeds its allocatable.
func TestRefreshDRAExtendedResourcesTaintedDevices(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	taint := func(effect resourcev1.DeviceTaintEffect) []resourcev1.DeviceTaint {
		return []resourcev1.DeviceTaint{{Key: "example.com/unhealthy", Effect: effect}}
	}
	slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
	slice.Spec.Devices[3].Taints = taint(resourcev1.DeviceTaintEffectNoSchedule) // held by the running pod
	slice.Spec.Devices[4].Taints = taint(resourcev1.DeviceTaintEffectNoSchedule) // free
	slice.Spec.Devices[5].Taints = taint(resourcev1.DeviceTaintEffectNoExecute)  // free
	slice.Spec.Devices[6].Taints = taint(resourcev1.DeviceTaintEffectNoExecute)  // held by a user claim
	slice.Spec.Devices[7].Taints = taint(resourcev1.DeviceTaintEffectNone)       // free, the taint does not keep anyone off
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)

	for _, tc := range []struct {
		name   string
		taints bool
		want   schedulingapi.DRAExtendedResource
		// allocatable and idle are the node's gpu, in devices.
		allocatable, idle float64
	}{
		{
			name:   "DRADeviceTaints on",
			taints: true,
			// The 4 healthy devices; the user claim's device is tainted, so
			// not counted at all; the running pod holds one tainted device.
			want: schedulingapi.DRAExtendedResource{DeviceClass: "gpu.nvidia.com", Capacity: 4, Allocated: 0,
				UnusableByTask: map[types.UID]int64{running.UID: 1}},
			// The 4 healthy devices and the running pod's tainted one.
			allocatable: 5,
			// 5 less the running pod's 2.
			idle: 3,
		},
		{
			name:        "DRADeviceTaints off",
			want:        schedulingapi.DRAExtendedResource{DeviceClass: "gpu.nvidia.com", Capacity: 8, Allocated: 1},
			allocatable: 8,
			idle:        5,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRADeviceTaints, tc.taints)
			sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
			client := sc.Client()
			if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(),
				util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), slice, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, rc := range []*resourcev1.ResourceClaim{
				util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-2", "gpu-3"),
				util.BuildAllocatedResourceClaim("c1", "user", "gpu.nvidia.com", "n1", "gpu-6"),
			} {
				if _, err := client.ResourceV1().ResourceClaims(rc.Namespace).Create(context.Background(), rc, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			stop := make(chan struct{})
			defer close(stop)
			sc.Run(stop)
			sc.WaitForCacheSync(stop)
			if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
				t.Fatal(err)
			}
			sc.AddPod(running)
			sc.SetDRAExtendedResourceEnabled(true)
			node := sc.Snapshot().Nodes["n1"]

			want := schedulingapi.DRAExtendedResources{gpu: tc.want}
			if got := node.DRAExtendedResources; !got.Equal(want) {
				t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
			}
			if got := node.Allocatable.Get(gpu); got != tc.allocatable*1000 {
				t.Errorf("n1 allocatable gpu: want %v, got %v", tc.allocatable*1000, got)
			}
			if got := node.Idle.Get(gpu); got != tc.idle*1000 {
				t.Errorf("n1 idle gpu: want %v, got %v", tc.idle*1000, got)
			}
			// Gone, the running pod gives back only its healthy device.
			task := node.Tasks[schedulingapi.PodKey(running)]
			if got, want := node.Releasable(task).Get(gpu), 2000-(tc.allocatable-float64(tc.want.Capacity))*1000; got != want {
				t.Errorf("running pod releasable gpu: want %v, got %v", want, got)
			}
			node.RemoveTask(task)
			if got := node.Allocatable.Get(gpu); got != float64(tc.want.Capacity)*1000 {
				t.Errorf("n1 allocatable gpu without the running pod: want %v, got %v", tc.want.Capacity*1000, got)
			}
			if got, want := node.Idle.Get(gpu), float64(tc.want.Capacity-tc.want.Allocated)*1000; got != want {
				t.Errorf("n1 idle gpu without the running pod: want %v, got %v", want, got)
			}
			if ok, names := node.Used.LessEqualWithResourcesName(node.Allocatable, schedulingapi.Zero); !ok {
				t.Errorf("n1 used exceeds allocatable for %v: used %s, allocatable %s", names, node.Used, node.Allocatable)
			}
		})
	}
}

// TestRefreshDRAExtendedResourcesInexactPools checks that devices the
// allocator does not hand out as a plain count are not offered: those of a
// pool not all of whose slices are seen, and those that consume shared
// counters. They are out of the capacity, and the node's resource is marked
// inexact. Those a task's own claim holds for its request are counted with
// the task, so the node's used never exceeds its allocatable, and leave
// with it rather than turn idle. The node's other pool, complete and
// without counters, is offered as usual.
func TestRefreshDRAExtendedResourcesInexactPools(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAPartitionableDevices, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)
	exact := util.BuildResourceSlice("n1-exact", "gpu.nvidia.com", "n1",
		resourcev1.ResourcePool{Name: "n1-exact", Generation: 1, ResourceSliceCount: 1},
		[]resourcev1.Device{util.BuildDevice("x-0", nil, nil), util.BuildDevice("x-1", nil, nil), util.BuildDevice("x-2", nil, nil), util.BuildDevice("x-3", nil, nil)})

	for _, pool := range []string{"incomplete pool", "shared counters"} {
		t.Run(pool, func(t *testing.T) {
			// The running pod's claim holds gpu-0 and gpu-1 of pool n1.
			slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 4)
			slices := []*resourcev1.ResourceSlice{exact, slice}
			switch pool {
			case "incomplete pool":
				slice.Spec.Pool.ResourceSliceCount = 2
			case "shared counters":
				for i := range slice.Spec.Devices {
					slice.Spec.Devices[i].ConsumesCounters = []resourcev1.DeviceCounterConsumption{{
						CounterSet: "gpus",
						Counters:   map[string]resourcev1.Counter{"count": {Value: resource.MustParse("1")}},
					}}
				}
				slice.Spec.Pool.ResourceSliceCount = 2
				counters := util.BuildResourceSlice("n1-counters", "gpu.nvidia.com", "n1", slice.Spec.Pool, nil)
				counters.Spec.SharedCounters = []resourcev1.CounterSet{{
					Name:     "gpus",
					Counters: map[string]resourcev1.Counter{"count": {Value: resource.MustParse("2")}},
				}}
				slices = append(slices, counters)
			}
			sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
			client := sc.Client()
			if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(),
				util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, s := range slices {
				if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), s, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			claim := util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1")
			if _, err := client.ResourceV1().ResourceClaims(claim.Namespace).Create(context.Background(), claim, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			stop := make(chan struct{})
			defer close(stop)
			sc.Run(stop)
			sc.WaitForCacheSync(stop)
			if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
				t.Fatal(err)
			}
			sc.AddPod(running)
			sc.SetDRAExtendedResourceEnabled(true)
			node := sc.Snapshot().Nodes["n1"]

			want := schedulingapi.DRAExtendedResources{gpu: {DeviceClass: "gpu.nvidia.com", Capacity: 4, Allocated: 0,
				UnusableByTask: map[types.UID]int64{running.UID: 2}, Inexact: true}}
			if got := node.DRAExtendedResources; !got.Equal(want) {
				t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
			}
			// The exact pool's 4 devices and the 2 the running pod holds.
			if got := node.Allocatable.Get(gpu); got != 6000 {
				t.Errorf("n1 allocatable gpu: want 6000, got %v", got)
			}
			if got := node.Idle.Get(gpu); got != 4000 {
				t.Errorf("n1 idle gpu: want 4000, got %v", got)
			}
			task := node.Tasks[schedulingapi.PodKey(running)]
			if got := node.Releasable(task).Get(gpu); got != 0 {
				t.Errorf("running pod releasable gpu: want 0, got %v", got)
			}
			if ok, names := node.Used.LessEqualWithResourcesName(node.Allocatable, schedulingapi.Zero); !ok {
				t.Errorf("n1 used exceeds allocatable for %v: used %s, allocatable %s", names, node.Used, node.Allocatable)
			}
			node.RemoveTask(task)
			if got := node.Allocatable.Get(gpu); got != 4000 {
				t.Errorf("n1 allocatable gpu without the running pod: want 4000, got %v", got)
			}
			if got := node.Idle.Get(gpu); got != 4000 {
				t.Errorf("n1 idle gpu without the running pod: want 4000, got %v", got)
			}
		})
	}
}

// TestRefreshDRAExtendedResourcesPoolGeneration checks that only the newest
// generation of a pool counts, as the allocator uses only that one: a slice
// of an older generation, left while the driver republishes the pool, offers
// none of its devices.
func TestRefreshDRAExtendedResourcesPoolGeneration(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	old := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
	old.Name = "n1-gpu-old"
	current := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 2)
	current.Spec.Pool.Generation = 2
	// Another driver's pool of the same name is a pool of its own.
	efa := util.BuildGPUResourceSlice("n1", "efa.amazonaws.com", 1)

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	for _, dc := range []*resourcev1.DeviceClass{
		util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)),
		util.BuildExtendedResourceDeviceClass("efa.amazonaws.com", "efa.amazonaws.com", "vpc.amazonaws.com/efa"),
	} {
		if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(), dc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, rs := range []*resourcev1.ResourceSlice{old, current, efa} {
		if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), rs, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)
	if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
		t.Fatal(err)
	}
	sc.SetDRAExtendedResourceEnabled(true)
	node := sc.Snapshot().Nodes["n1"]

	want := schedulingapi.DRAExtendedResources{
		gpu:                     {DeviceClass: "gpu.nvidia.com", Capacity: 2},
		"vpc.amazonaws.com/efa": {DeviceClass: "efa.amazonaws.com", Capacity: 1},
	}
	if got := node.DRAExtendedResources; !got.Equal(want) {
		t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
	}
}

// TestRefreshDRAExtendedResourcesClaimBeyondRequest checks that a task's own
// extended resource claim stands in for the task's request only up to that
// request: a device the claim holds beyond it is counted as allocated, so the
// node does not offer it.
func TestRefreshDRAExtendedResourcesClaimBeyondRequest(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(),
		util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// Three devices for a request of two.
	claim := util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1", "gpu-2")
	if _, err := client.ResourceV1().ResourceClaims("c1").Create(context.Background(), claim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)
	if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
		t.Fatal(err)
	}
	sc.AddPod(running)
	sc.SetDRAExtendedResourceEnabled(true)
	node := sc.Snapshot().Nodes["n1"]

	want := schedulingapi.DRAExtendedResources{gpu: {DeviceClass: "gpu.nvidia.com", Capacity: 8, Allocated: 1}}
	if got := node.DRAExtendedResources; !got.Equal(want) {
		t.Errorf("n1 DRA extended resources: want %v, got %v", want, got)
	}
	if got := node.Idle.Get(gpu); got != 5000 {
		t.Errorf("n1 idle gpu: want the 5 devices no claim holds (5000), got %v", got)
	}
}

// TestRefreshDRAExtendedResourcesTwoClaimsOfOnePod checks that a task's
// request stands in for at most that many devices across all of the extended
// resource claims its pod owns: a second claim of the same pod, as a client
// other than the scheduler could write, is counted as allocated.
func TestRefreshDRAExtendedResourcesTwoClaimsOfOnePod(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
		schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(),
		util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// Two claims of two devices each for a request of two.
	first := util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1")
	second := util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", "gpu-2", "gpu-3")
	second.Name += "-2"
	second.UID += "-2"
	for _, claim := range []*resourcev1.ResourceClaim{first, second} {
		if _, err := client.ResourceV1().ResourceClaims("c1").Create(context.Background(), claim, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)
	if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
		t.Fatal(err)
	}
	sc.AddPod(running)
	sc.SetDRAExtendedResourceEnabled(true)
	node := sc.Snapshot().Nodes["n1"]

	if got := node.DRAExtendedResources[gpu].Allocated; got != 2 {
		t.Errorf("n1 allocated gpu devices: want the 2 beyond the request, got %d (%v)", got, node.DRAExtendedResources)
	}
	if got := node.Idle.Get(gpu); got != 4000 {
		t.Errorf("n1 idle gpu: want the 4 devices no claim holds (4000), got %v", got)
	}
}

// TestRefreshDRAExtendedResourcesHeldDevicesMissingFromTheGeneration checks
// a pool its driver is republishing: generation 1 lingers, and only part of
// generation 2 is published, so the pool is incomplete and the devices a
// running task's claim holds are in no slice of the newest generation that is
// seen. Those devices are still the task's: they count with it as unusable,
// so the node's used stays within its allocatable, and leave with it rather
// than turn free. Generation 1 offers nothing. Once the rest of generation 2
// arrives, the pool is complete and the devices count once, through the
// task's request.
func TestRefreshDRAExtendedResourcesHeldDevicesMissingFromTheGeneration(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)

	const gpu = v1.ResourceName("nvidia.com/gpu")
	devices := func(from, to int) []resourcev1.Device {
		var out []resourcev1.Device
		for i := from; i < to; i++ {
			out = append(out, util.BuildDevice(fmt.Sprintf("gpu-%d", i), nil, nil))
		}
		return out
	}
	generation2 := resourcev1.ResourcePool{Name: "n1", Generation: 2, ResourceSliceCount: 2}

	for _, tc := range []struct {
		name          string
		first, second *resourcev1.ResourceSlice
		// held is what the running pod's claim holds, for a request of 2.
		held []string
		// beyond is how many of them the request does not stand in for.
		beyond int64
	}{
		{
			name:   "the first slice holds other devices",
			first:  util.BuildResourceSlice("n1-gen2-a", "gpu.nvidia.com", "n1", generation2, devices(0, 4)),
			second: util.BuildResourceSlice("n1-gen2-b", "gpu.nvidia.com", "n1", generation2, devices(4, 8)),
			held:   []string{"gpu-6", "gpu-7"},
		},
		{
			name:   "the first slice holds no device",
			first:  util.BuildResourceSlice("n1-gen2-a", "gpu.nvidia.com", "n1", generation2, nil),
			second: util.BuildResourceSlice("n1-gen2-b", "gpu.nvidia.com", "n1", generation2, devices(0, 8)),
			held:   []string{"gpu-6", "gpu-7"},
		},
		{
			// No more than the request counts with the task while the
			// devices are unseen; once seen, the one beyond it is allocated.
			name:   "the claim holds more than the request",
			first:  util.BuildResourceSlice("n1-gen2-a", "gpu.nvidia.com", "n1", generation2, devices(0, 4)),
			second: util.BuildResourceSlice("n1-gen2-b", "gpu.nvidia.com", "n1", generation2, devices(4, 8)),
			held:   []string{"gpu-5", "gpu-6", "gpu-7"},
			beyond: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			running := util.BuildPod("c1", "running", "n1", v1.PodRunning,
				schedulingapi.BuildResourceList("1", "1Gi", schedulingapi.ScalarResource{Name: string(gpu), Value: "2"}), "pg1", nil, nil)
			generation1 := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
			generation1.Name += "-gen1"

			sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
			defer ShutdownMockSchedulerCache(sc)
			ctx := context.Background()
			client := sc.Client()
			if _, err := client.ResourceV1().DeviceClasses().Create(ctx,
				util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu)), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, slice := range []*resourcev1.ResourceSlice{generation1, tc.first} {
				if _, err := client.ResourceV1().ResourceSlices().Create(ctx, slice, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			// Allocated from generation 1, which generation 2 has not republished yet.
			claim := util.BuildExtendedResourceClaim(running, "gpu.nvidia.com", "n1", tc.held...)
			if _, err := client.ResourceV1().ResourceClaims(claim.Namespace).Create(ctx, claim, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			stop := make(chan struct{})
			defer close(stop)
			sc.Run(stop)
			if err := sc.AddOrUpdateNode(util.BuildNode("n1", schedulingapi.BuildResourceList("16", "64Gi", schedulingapi.ScalarResource{Name: "pods", Value: "110"}), nil)); err != nil {
				t.Fatal(err)
			}
			sc.AddPod(running)
			sc.SetDRAExtendedResourceEnabled(true)

			node := sc.Snapshot().Nodes["n1"]
			if node == nil {
				t.Fatal("n1 is not in the snapshot")
			}
			want := schedulingapi.DRAExtendedResources{gpu: {DeviceClass: "gpu.nvidia.com", Capacity: 0,
				UnusableByTask: map[types.UID]int64{running.UID: 2}, Inexact: true}}
			if got := node.DRAExtendedResources; !got.Equal(want) {
				t.Errorf("n1 DRA extended resources while generation 2 is half published: want %v, got %v", want, got)
			}
			// The 2 devices the running pod holds, all used by it.
			checkGPUAccounting(t, "while generation 2 is half published", node, gpu, 2000, 2000, 0)
			task := node.Tasks[schedulingapi.PodKey(running)]
			if got := node.Releasable(task).Get(gpu); got != 0 {
				t.Errorf("running pod releasable gpu while generation 2 is half published: want 0, got %v", got)
			}

			if _, err := client.ResourceV1().ResourceSlices().Create(ctx, tc.second, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
				slices, err := sc.sharedDRAManager.ResourceSlices().ListWithDeviceTaintRules()
				return len(slices) == 3, err
			}); err != nil {
				t.Fatalf("the second slice of generation 2 never reached the slice tracker: %v", err)
			}

			node = sc.Snapshot().Nodes["n1"]
			want = schedulingapi.DRAExtendedResources{gpu: {DeviceClass: "gpu.nvidia.com", Capacity: 8, Allocated: tc.beyond}}
			if got := node.DRAExtendedResources; !got.Equal(want) {
				t.Errorf("n1 DRA extended resources once generation 2 is complete: want %v, got %v", want, got)
			}
			// 8 devices, the 2 the running pod's request stands in for counted
			// once, through the request, and any beyond it as allocated.
			used := 2000 + float64(tc.beyond)*1000
			checkGPUAccounting(t, "once generation 2 is complete", node, gpu, 8000, used, 8000-used)
			task = node.Tasks[schedulingapi.PodKey(running)]
			if got := node.Releasable(task).Get(gpu); got != 2000 {
				t.Errorf("running pod releasable gpu once generation 2 is complete: want 2000, got %v", got)
			}
		})
	}
}

// checkGPUAccounting checks the node's allocatable, used, idle and future
// idle of gpu, and that used stays within allocatable.
func checkGPUAccounting(t *testing.T, when string, node *schedulingapi.NodeInfo, gpu v1.ResourceName, allocatable, used, idle float64) {
	t.Helper()
	if got := node.Allocatable.Get(gpu); got != allocatable {
		t.Errorf("n1 allocatable gpu %s: want %v, got %v", when, allocatable, got)
	}
	if got := node.Used.Get(gpu); got != used {
		t.Errorf("n1 used gpu %s: want %v, got %v", when, used, got)
	}
	if got := node.Idle.Get(gpu); got != idle {
		t.Errorf("n1 idle gpu %s: want %v, got %v", when, idle, got)
	}
	if got := node.FutureIdle().Get(gpu); got != idle {
		t.Errorf("n1 future idle gpu %s: want %v, got %v", when, idle, got)
	}
	if ok, names := node.Used.LessEqualWithResourcesName(node.Allocatable, schedulingapi.Zero); !ok {
		t.Errorf("n1 used exceeds allocatable %s for %v: used %s, allocatable %s", when, names, node.Used, node.Allocatable)
	}
}
