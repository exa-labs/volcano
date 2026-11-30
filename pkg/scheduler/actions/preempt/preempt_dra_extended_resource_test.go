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

package preempt

import (
	"context"
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/conformance"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/plugins/priority"
	"volcano.sh/volcano/pkg/scheduler/plugins/proportion"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// draPreemptTiers enables preemption by priority, with the predicates plugin
// serving extended resources through DRA. proportion's predicate is on
// because the topology-aware path reads the queue state its PrePredicate
// writes, as in the other topology-aware preempt tests.
func draPreemptTiers() []conf.Tier {
	trueValue := true
	return []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: conformance.PluginName, EnabledPreemptable: &trueValue},
		{
			Name:                gang.PluginName,
			EnabledJobReady:     &trueValue,
			EnabledJobPipelined: &trueValue,
			EnabledJobStarving:  &trueValue,
			EnabledPreemptable:  &trueValue,
		},
		{
			Name:               priority.PluginName,
			EnabledPreemptable: &trueValue,
			EnabledTaskOrder:   &trueValue,
			EnabledJobOrder:    &trueValue,
			EnabledJobStarving: &trueValue,
		},
		{
			Name:             predicates.PluginName,
			EnabledPredicate: &trueValue,
			Arguments: framework.Arguments{
				predicates.DynamicResourceAllocationEnable: true,
				predicates.DRAExtendedResourceEnable:       true,
			},
		},
		{
			Name:               proportion.PluginName,
			EnabledOverused:    &trueValue,
			EnabledAllocatable: &trueValue,
			EnabledQueueOrder:  &trueValue,
			EnabledPredicate:   &trueValue,
		},
	}}}
}

// TestPreemptDRAExtendedResource evicts several plain gpu pods from a node
// that serves nvidia.com/gpu through DRA, to make room for one larger plain
// gpu pod of a higher priority.
// It runs with both preemption paths: the default one and the topology-aware
// one, which simulates evictions on a cloned node.
func TestPreemptDRAExtendedResource(t *testing.T) {
	for _, topologyAware := range []bool{false, true} {
		t.Run(fmt.Sprintf("enableTopologyAwarePreemption=%v", topologyAware), func(t *testing.T) {
			testPreemptDRAExtendedResource(t, topologyAware)
		})
	}
}

func testPreemptDRAExtendedResource(t *testing.T, topologyAware bool) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	const gpu = "nvidia.com/gpu"
	highPrio := util.BuildPriorityClass("high-priority", 100000)
	lowPrio := util.BuildPriorityClass("low-priority", 10)
	preemptable := map[string]string{schedulingv1beta1.PodPreemptable: "true"}
	gpuRequest := func(gpus string) v1.ResourceList {
		return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: gpu, Value: gpus})
	}

	victim1 := util.BuildPodWithPriority("c1", "victim1", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
	victim2 := util.BuildPodWithPriority("c1", "victim2", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
	preemptor := util.BuildPodWithPriority("c1", "preemptor", "", v1.PodPending, gpuRequest("8"), "pg1", nil, nil, ptr.To(highPrio.Value))

	tiers := draPreemptTiers()

	test := uthelper.TestCommonStruct{
		Name: "plain gpu preemptor evicts two plain gpu victims on a DRA-only node",
		Plugins: map[string]framework.PluginBuilder{
			conformance.PluginName: conformance.New,
			gang.PluginName:        gang.New,
			priority.PluginName:    priority.New,
			predicates.PluginName:  predicates.New,
			proportion.PluginName:  proportion.New,
		},
		PriClass: []*schedulingv1.PriorityClass{highPrio, lowPrio},
		PodGroups: []*schedulingv1beta1.PodGroup{
			// minMember 0: gang lets every victim go.
			util.BuildPodGroupWithPrio("victims", "c1", "q1", 0, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg1", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
		},
		Pods:  []*v1.Pod{victim1, victim2, preemptor},
		Nodes: []*v1.Node{util.BuildNode("n1", api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)},
		Queues: []*schedulingv1beta1.Queue{
			util.BuildQueue("q1", 1, nil),
		},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", gpu)},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		// The victims' own extended resource claims hold every device of the node.
		ResourceClaims: []*resourcev1.ResourceClaim{
			util.BuildExtendedResourceClaim(victim1, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
			util.BuildExtendedResourceClaim(victim2, "gpu.nvidia.com", "n1", "gpu-4", "gpu-5", "gpu-6", "gpu-7"),
		},
		ExpectEvicted:   []string{"c1/victim1", "c1/victim2"},
		ExpectEvictNum:  2,
		ExpectPipeLined: map[string][]string{"c1/pg1": {"n1"}},
	}

	ssn := test.RegisterSession(tiers, []conf.Configuration{{Name: New().Name(),
		Arguments: map[string]interface{}{EnableTopologyAwarePreemptionKey: topologyAware}}})
	defer test.Close()

	n1 := ssn.Nodes["n1"]
	if got := n1.Allocatable.Get(gpu); got != 8000 {
		t.Fatalf("n1 allocatable gpu before preemption: want 8000, got %v", got)
	}
	// The victims' claims are their own: their devices count once, through the victims' requests.
	if got := n1.Used.Get(gpu); got != 8000 {
		t.Fatalf("n1 used gpu before preemption: want 8000, got %v", got)
	}

	test.Run([]framework.Action{New()})
	if err := test.CheckAll(0); err != nil {
		t.Fatal(err)
	}

	if got := n1.Releasing.Get(gpu); got != 8000 {
		t.Errorf("n1 releasing gpu: want 8000, got %v", got)
	}
	if got := n1.Pipelined.Get(gpu); got != 8000 {
		t.Errorf("n1 pipelined gpu: want 8000, got %v", got)
	}
	if ok, names := n1.Used.LessEqualWithResourcesName(n1.Allocatable, api.Zero); !ok {
		t.Errorf("n1 used exceeds allocatable for %v", names)
	}
	// A pipelined pod holds no devices yet: only the victims' claims do.
	devices, err := ssn.SharedDRAManager().ResourceClaims().ListAllAllocatedDevices()
	if err != nil {
		t.Fatal(err)
	}
	if devices.Len() != 8 {
		t.Errorf("allocated devices after preemption: want the victims' 8, got %d", devices.Len())
	}
}

// TestPreemptDRAExtendedResourceStaleClaim gives the preemptor an extended
// resource claim left from an earlier attempt, as a crash or a failed bind
// leaves one. The DRA plugin rejects every node for such a pod until the
// claim is gone, so evicting pods does not help it: nothing is evicted, and
// the claim is deleted so that a later session schedules the pod anew. When
// the claim cannot be deleted (here, the API server has no such pod), the
// rejection stands and still nothing is evicted.
func TestPreemptDRAExtendedResourceStaleClaim(t *testing.T) {
	for _, podInAPI := range []bool{true, false} {
		t.Run(fmt.Sprintf("podInAPI=%v", podInAPI), func(t *testing.T) {
			testPreemptDRAExtendedResourceStaleClaim(t, podInAPI)
		})
	}
}

func testPreemptDRAExtendedResourceStaleClaim(t *testing.T, podInAPI bool) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	const gpu = "nvidia.com/gpu"
	highPrio := util.BuildPriorityClass("high-priority", 100000)
	lowPrio := util.BuildPriorityClass("low-priority", 10)
	preemptable := map[string]string{schedulingv1beta1.PodPreemptable: "true"}
	gpuRequest := func(gpus string) v1.ResourceList {
		return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: gpu, Value: gpus})
	}
	victim1 := util.BuildPodWithPriority("c1", "victim1", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
	victim2 := util.BuildPodWithPriority("c1", "victim2", "n1", v1.PodRunning, gpuRequest("2"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
	preemptor := util.BuildPodWithPriority("c1", "preemptor", "", v1.PodPending, gpuRequest("4"), "pg1", nil, nil, ptr.To(highPrio.Value))
	// The preemptor's claim from a bind that failed after PreBind: allocated
	// and reserved for the pod, which is not bound.
	stale := util.BuildExtendedResourceClaim(preemptor, "gpu.nvidia.com", "n1", "gpu-6", "gpu-7")
	stale.Finalizers = []string{resourcev1.Finalizer}

	test := uthelper.TestCommonStruct{
		Name: "plain gpu preemptor with a stale extended resource claim",
		Plugins: map[string]framework.PluginBuilder{
			conformance.PluginName: conformance.New,
			gang.PluginName:        gang.New,
			priority.PluginName:    priority.New,
			predicates.PluginName:  predicates.New,
			proportion.PluginName:  proportion.New,
		},
		PriClass: []*schedulingv1.PriorityClass{highPrio, lowPrio},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroupWithPrio("victims", "c1", "q1", 0, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg1", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
		},
		Pods:           []*v1.Pod{victim1, victim2, preemptor},
		Nodes:          []*v1.Node{util.BuildNode("n1", api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)},
		Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", gpu)},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		ResourceClaims: []*resourcev1.ResourceClaim{
			util.BuildExtendedResourceClaim(victim1, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
			util.BuildExtendedResourceClaim(victim2, "gpu.nvidia.com", "n1", "gpu-4", "gpu-5"),
			stale,
		},
		ExpectEvicted:  []string{},
		ExpectEvictNum: 0,
	}
	ssn := test.RegisterSession(draPreemptTiers(), []conf.Configuration{{Name: New().Name(),
		Arguments: map[string]interface{}{EnableTopologyAwarePreemptionKey: false}}})
	defer test.Close()
	// The cleanup checks the pod in the API server before deleting its claim.
	if podInAPI {
		if _, err := ssn.KubeClient().CoreV1().Pods("c1").Create(context.Background(), preemptor, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create preemptor: %v", err)
		}
	}
	if got := ssn.Nodes["n1"].Idle.Get(gpu); got != 0 {
		t.Fatalf("n1 idle gpu: want 0, the stale claim holding 2 devices, got %v", got)
	}

	test.Run([]framework.Action{New()})
	if err := test.CheckAll(0); err != nil {
		t.Fatal(err)
	}
	_, err := ssn.KubeClient().ResourceV1().ResourceClaims("c1").Get(context.Background(), stale.Name, metav1.GetOptions{})
	if podInAPI && !apierrors.IsNotFound(err) {
		t.Errorf("stale claim %s: want deleted, got err %v", stale.Name, err)
	}
	if !podInAPI && err != nil {
		t.Errorf("stale claim %s: want kept, got err %v", stale.Name, err)
	}
}

// TestPreemptDRAExtendedResourceTaintedDevices gives n1 devices with a
// NoSchedule taint, which no plain extended resource request tolerates: the
// claims the DRA plugin generates for them carry no tolerations. Evicting pods
// cannot give the preemptor such a device, so a preemptor that only the
// tainted devices would let fit evicts nothing, whether they are free or held.
func TestPreemptDRAExtendedResourceTaintedDevices(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRADeviceTaints, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	const gpu = "nvidia.com/gpu"
	for _, tc := range []struct {
		name string
		// heldTainted runs a second victim on the tainted devices.
		heldTainted bool
	}{
		{name: "tainted devices free"},
		{name: "tainted devices held by a victim", heldTainted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			highPrio := util.BuildPriorityClass("high-priority", 100000)
			lowPrio := util.BuildPriorityClass("low-priority", 10)
			preemptable := map[string]string{schedulingv1beta1.PodPreemptable: "true"}
			gpuRequest := func(gpus string) v1.ResourceList {
				return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: gpu, Value: gpus})
			}
			victim1 := util.BuildPodWithPriority("c1", "victim1", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
			preemptor := util.BuildPodWithPriority("c1", "preemptor", "", v1.PodPending, gpuRequest("6"), "pg1", nil, nil, ptr.To(highPrio.Value))
			pods := []*v1.Pod{victim1, preemptor}
			claims := []*resourcev1.ResourceClaim{
				util.BuildExtendedResourceClaim(victim1, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
			}
			if tc.heldTainted {
				// Allocated before the taint was added; NoSchedule leaves it running.
				victim2 := util.BuildPodWithPriority("c1", "victim2", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
				pods = append(pods, victim2)
				claims = append(claims, util.BuildExtendedResourceClaim(victim2, "gpu.nvidia.com", "n1", "gpu-4", "gpu-5", "gpu-6", "gpu-7"))
			}
			slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
			for i := 4; i < 8; i++ {
				slice.Spec.Devices[i].Taints = []resourcev1.DeviceTaint{{Key: "example.com/unhealthy", Effect: resourcev1.DeviceTaintEffectNoSchedule}}
			}
			test := uthelper.TestCommonStruct{
				Name: "plain gpu preemptor and tainted DRA devices",
				Plugins: map[string]framework.PluginBuilder{
					conformance.PluginName: conformance.New,
					gang.PluginName:        gang.New,
					priority.PluginName:    priority.New,
					predicates.PluginName:  predicates.New,
					proportion.PluginName:  proportion.New,
				},
				PriClass: []*schedulingv1.PriorityClass{highPrio, lowPrio},
				PodGroups: []*schedulingv1beta1.PodGroup{
					util.BuildPodGroupWithPrio("victims", "c1", "q1", 0, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
					util.BuildPodGroupWithPrio("pg1", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
				},
				Pods:           pods,
				Nodes:          []*v1.Node{util.BuildNode("n1", api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)},
				Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
				DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", gpu)},
				ResourceSlices: []*resourcev1.ResourceSlice{slice},
				ResourceClaims: claims,
				ExpectEvicted:  []string{},
				ExpectEvictNum: 0,
			}
			ssn := test.RegisterSession(draPreemptTiers(), []conf.Configuration{{Name: New().Name(),
				Arguments: map[string]interface{}{EnableTopologyAwarePreemptionKey: false}}})
			defer test.Close()
			n1 := ssn.Nodes["n1"]
			if ok, names := n1.Used.LessEqualWithResourcesName(n1.Allocatable, api.Zero); !ok {
				t.Fatalf("n1 used exceeds allocatable for %v: used %s, allocatable %s", names, n1.Used, n1.Allocatable)
			}
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestPreemptDRAExtendedResourceInexactPools gives n1 eight devices that
// the DRA allocator cannot hand out as a plain count, while a low-priority
// victim holds four of them and a high-priority pod asks for all eight:
//   - incomplete pool: the pool's one slice says the pool has two, and the
//     allocator uses no device of a pool until it has seen all of them;
//   - shared counters: every device consumes one unit of a counter set that
//     holds four, so no claim gets more than four of them, even on an empty
//     node.
//
// Evicting the victim cannot let the preemptor fit, so in neither
// preemption mode may the DRA rejection be read as a shortage that
// evictions resolve: nothing is evicted or pipelined. The node never counts
// more used than allocatable.
func TestPreemptDRAExtendedResourceInexactPools(t *testing.T) {
	for _, pool := range []string{"incomplete pool", "shared counters"} {
		for _, topologyAware := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/enableTopologyAwarePreemption=%v", pool, topologyAware), func(t *testing.T) {
				testPreemptDRAExtendedResourceInexactPool(t, pool, topologyAware, false)
			})
		}
		// The control: the preemptor does not fit even with n1 empty.
		t.Run(pool+"/empty node", func(t *testing.T) {
			testPreemptDRAExtendedResourceInexactPool(t, pool, false, true)
		})
	}
}

func testPreemptDRAExtendedResourceInexactPool(t *testing.T, pool string, topologyAware, empty bool) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAPartitionableDevices, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	const gpu = "nvidia.com/gpu"
	highPrio := util.BuildPriorityClass("high-priority", 100000)
	lowPrio := util.BuildPriorityClass("low-priority", 10)
	preemptable := map[string]string{schedulingv1beta1.PodPreemptable: "true"}
	gpuRequest := func(gpus string) v1.ResourceList {
		return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: gpu, Value: gpus})
	}
	victim1 := util.BuildPodWithPriority("c1", "victim1", "n1", v1.PodRunning, gpuRequest("4"), "victims", preemptable, nil, ptr.To(lowPrio.Value))
	preemptor := util.BuildPodWithPriority("c1", "preemptor", "", v1.PodPending, gpuRequest("8"), "pg1", nil, nil, ptr.To(highPrio.Value))

	slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
	slices := []*resourcev1.ResourceSlice{slice}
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
		counters := util.BuildResourceSlice("n1-gpu.nvidia.com-counters", "gpu.nvidia.com", "n1", slice.Spec.Pool, nil)
		counters.Spec.SharedCounters = []resourcev1.CounterSet{{
			Name:     "gpus",
			Counters: map[string]resourcev1.Counter{"count": {Value: resource.MustParse("4")}},
		}}
		slice.Spec.Pool.ResourceSliceCount = 2
		counters.Spec.Pool.ResourceSliceCount = 2
		slices = append(slices, counters)
	}
	pods := []*v1.Pod{victim1, preemptor}
	claims := []*resourcev1.ResourceClaim{
		util.BuildExtendedResourceClaim(victim1, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
	}
	if empty {
		pods, claims = []*v1.Pod{preemptor}, nil
	}
	test := uthelper.TestCommonStruct{
		Name: "plain gpu preemptor on a " + pool,
		Plugins: map[string]framework.PluginBuilder{
			conformance.PluginName: conformance.New,
			gang.PluginName:        gang.New,
			priority.PluginName:    priority.New,
			predicates.PluginName:  predicates.New,
			proportion.PluginName:  proportion.New,
		},
		PriClass: []*schedulingv1.PriorityClass{highPrio, lowPrio},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroupWithPrio("victims", "c1", "q1", 0, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg1", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
		},
		Pods:            pods,
		Nodes:           []*v1.Node{util.BuildNode("n1", api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)},
		Queues:          []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
		DeviceClasses:   []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", gpu)},
		ResourceSlices:  slices,
		ResourceClaims:  claims,
		ExpectEvicted:   []string{},
		ExpectEvictNum:  0,
		ExpectPipeLined: map[string][]string{},
	}
	ssn := test.RegisterSession(draPreemptTiers(), []conf.Configuration{{Name: New().Name(),
		Arguments: map[string]interface{}{EnableTopologyAwarePreemptionKey: topologyAware}}})
	defer test.Close()

	n1 := ssn.Nodes["n1"]
	if empty {
		task := ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(preemptor.UID)]
		if err := ssn.PrePredicateFn(task); err != nil {
			t.Fatal(err)
		}
		if err := ssn.PredicateFn(task, n1); err == nil {
			t.Fatal("the DRA plugin found eight devices for the preemptor on an empty node")
		} else {
			t.Logf("on an empty node: %v", err)
		}
		return
	}
	if ok, names := n1.Used.LessEqualWithResourcesName(n1.Allocatable, api.Zero); !ok {
		t.Fatalf("n1 used exceeds allocatable for %v: used %s, allocatable %s", names, n1.Used, n1.Allocatable)
	}
	test.Run([]framework.Action{New()})
	if err := test.CheckAll(0); err != nil {
		t.Fatal(err)
	}
}

// TestPreemptDRAExtendedResourceTaintedHolders runs pods, or a claim no pod
// owns, on devices of n1 that carry a NoSchedule taint. The devices stay with
// their holders, but once freed no plain extended resource request can be
// given them. So evicting a pod on healthy devices makes room even while the
// tainted ones are held, and evicting a pod on tainted devices makes none.
// Both preemption paths are run.
func TestPreemptDRAExtendedResourceTaintedHolders(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRADeviceTaints, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	const gpu = "nvidia.com/gpu"
	healthy := []string{"gpu-0", "gpu-1", "gpu-2", "gpu-3"}
	tainted := []string{"gpu-4", "gpu-5", "gpu-6", "gpu-7"}
	// holder runs a 4-GPU pod of its own PodGroup on devices.
	type holder struct {
		name, priorityClass string
		preemptable         bool
		devices             []string
	}
	for _, tc := range []struct {
		name    string
		holders []holder
		// orphan adds a claim no pod owns on the tainted devices.
		orphan       bool
		wantEvicted  []string
		wantPipeline bool
	}{
		{
			name: "victim on healthy devices, keeper on tainted ones",
			holders: []holder{
				{name: "victim1", priorityClass: "low-priority", preemptable: true, devices: healthy},
				{name: "keeper", priorityClass: "high-priority", devices: tainted},
			},
			wantEvicted:  []string{"c1/victim1"},
			wantPipeline: true,
		},
		{
			name: "victim on healthy devices, a claim no pod owns on tainted ones",
			holders: []holder{
				{name: "victim1", priorityClass: "low-priority", preemptable: true, devices: healthy},
			},
			orphan:       true,
			wantEvicted:  []string{"c1/victim1"},
			wantPipeline: true,
		},
		{
			name: "keeper on healthy devices, victim on tainted ones",
			holders: []holder{
				{name: "keeper", priorityClass: "high-priority", devices: healthy},
				{name: "victim2", priorityClass: "low-priority", preemptable: true, devices: tainted},
			},
			wantEvicted: []string{},
		},
		{
			// The keeper is preemptable, but not by a pod of its priority.
			name: "keeper at the preemptor's priority on healthy devices, victim on tainted ones",
			holders: []holder{
				{name: "keeper", priorityClass: "high-priority", preemptable: true, devices: healthy},
				{name: "victim2", priorityClass: "low-priority", preemptable: true, devices: tainted},
			},
			wantEvicted: []string{},
		},
		{
			name: "lowest-priority pod on healthy devices, victim on tainted ones",
			holders: []holder{
				{name: "keeper", priorityClass: "lowest-priority", preemptable: true, devices: healthy},
				{name: "victim2", priorityClass: "low-priority", preemptable: true, devices: tainted},
			},
			wantEvicted:  []string{"c1/keeper"},
			wantPipeline: true,
		},
	} {
		for _, topologyAware := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/enableTopologyAwarePreemption=%v", tc.name, topologyAware), func(t *testing.T) {
				classes := map[string]*schedulingv1.PriorityClass{
					"high-priority":   util.BuildPriorityClass("high-priority", 100000),
					"low-priority":    util.BuildPriorityClass("low-priority", 10),
					"lowest-priority": util.BuildPriorityClass("lowest-priority", 5),
				}
				gpuRequest := func(gpus string) v1.ResourceList {
					return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: gpu, Value: gpus})
				}
				preemptor := util.BuildPodWithPriority("c1", "preemptor", "", v1.PodPending, gpuRequest("4"), "pg1", nil, nil, ptr.To(classes["high-priority"].Value))
				pods := []*v1.Pod{preemptor}
				podGroups := []*schedulingv1beta1.PodGroup{
					util.BuildPodGroupWithPrio("pg1", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
				}
				var claims []*resourcev1.ResourceClaim
				for _, h := range tc.holders {
					var labels map[string]string
					if h.preemptable {
						labels = map[string]string{schedulingv1beta1.PodPreemptable: "true"}
					} else {
						labels = map[string]string{schedulingv1beta1.PodPreemptable: "false"}
					}
					pod := util.BuildPodWithPriority("c1", h.name, "n1", v1.PodRunning, gpuRequest("4"), "pg-"+h.name, labels, nil, ptr.To(classes[h.priorityClass].Value))
					pods = append(pods, pod)
					podGroups = append(podGroups, util.BuildPodGroupWithPrio("pg-"+h.name, "c1", "q1", 0, nil, schedulingv1beta1.PodGroupRunning, h.priorityClass))
					claims = append(claims, util.BuildExtendedResourceClaim(pod, "gpu.nvidia.com", "n1", h.devices...))
				}
				if tc.orphan {
					claims = append(claims, util.BuildAllocatedResourceClaim("c1", "orphan", "gpu.nvidia.com", "n1", tainted...))
				}
				slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)
				for i := 4; i < 8; i++ {
					// Added after the devices were allocated; NoSchedule leaves their holders running.
					slice.Spec.Devices[i].Taints = []resourcev1.DeviceTaint{{Key: "example.com/unhealthy", Effect: resourcev1.DeviceTaintEffectNoSchedule}}
				}
				test := uthelper.TestCommonStruct{
					Name: tc.name,
					Plugins: map[string]framework.PluginBuilder{
						conformance.PluginName: conformance.New,
						gang.PluginName:        gang.New,
						priority.PluginName:    priority.New,
						predicates.PluginName:  predicates.New,
						proportion.PluginName:  proportion.New,
					},
					PriClass:       []*schedulingv1.PriorityClass{classes["high-priority"], classes["low-priority"], classes["lowest-priority"]},
					PodGroups:      podGroups,
					Pods:           pods,
					Nodes:          []*v1.Node{util.BuildNode("n1", api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)},
					Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
					DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", gpu)},
					ResourceSlices: []*resourcev1.ResourceSlice{slice},
					ResourceClaims: claims,
					ExpectEvicted:  tc.wantEvicted,
					ExpectEvictNum: len(tc.wantEvicted),
				}
				if tc.wantPipeline {
					test.ExpectPipeLined = map[string][]string{"c1/pg1": {"n1"}}
				}
				ssn := test.RegisterSession(draPreemptTiers(), []conf.Configuration{{Name: New().Name(),
					Arguments: map[string]interface{}{EnableTopologyAwarePreemptionKey: topologyAware}}})
				defer test.Close()
				n1 := ssn.Nodes["n1"]
				if ok, names := n1.Used.LessEqualWithResourcesName(n1.Allocatable, api.Zero); !ok {
					t.Fatalf("n1 used exceeds allocatable for %v: used %s, allocatable %s", names, n1.Used, n1.Allocatable)
				}
				test.Run([]framework.Action{New()})
				if err := test.CheckAll(0); err != nil {
					t.Fatal(err)
				}
				if ok, names := n1.Used.LessEqualWithResourcesName(n1.Allocatable, api.Zero); !ok {
					t.Errorf("n1 used exceeds allocatable after preemption for %v: used %s, allocatable %s", names, n1.Used, n1.Allocatable)
				}
			})
		}
	}
}
