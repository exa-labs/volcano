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

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/binpack"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// TestScoresOnDRAExtendedResourceNodes scores a plain gpu pod on nodes that
// serve nvidia.com/gpu through DRA beside a node that serves it through a
// device plugin, each half full: binpack and prioritypack must score the DRA
// node as they score the device-plugin node.
func TestScoresOnDRAExtendedResourceNodes(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	request := func(gpus string) v1.ResourceList {
		return api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: string(gpu), Value: gpus})
	}
	draNode := func(name string) *v1.Node {
		return util.BuildNode(name, api.BuildResourceList("64", "256Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)
	}
	// Same-priority holders on the DRA node dra and the device-plugin node dp,
	// a lower-priority holder on the DRA node mixed.
	onDRA := util.BuildPodWithPriority("c1", "on-dra", "dra", v1.PodRunning, request("4"), "running", nil, nil, ptr.To[int32](10))
	onDP := util.BuildPodWithPriority("c1", "on-dp", "dp", v1.PodRunning, request("4"), "running", nil, nil, ptr.To[int32](10))
	onMixed := util.BuildPodWithPriority("c1", "on-mixed", "mixed", v1.PodRunning, request("4"), "running", nil, nil, ptr.To[int32](1))
	pending := util.BuildPodWithPriority("c1", "pending", "", v1.PodPending, request("2"), "pg1", nil, nil, ptr.To[int32](10))

	test := uthelper.TestCommonStruct{
		Name: "scores on DRA and device-plugin nodes",
		Plugins: map[string]framework.PluginBuilder{
			predicates.PluginName: predicates.New,
			binpack.PluginName:    binpack.New,
			PluginName:            New,
		},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroup("running", "c1", "c1", 0, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1beta1.PodGroupInqueue),
		},
		Pods:   []*v1.Pod{onDRA, onDP, onMixed, pending},
		Queues: []*schedulingv1beta1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes: []*v1.Node{
			draNode("dra"),
			draNode("mixed"),
			util.BuildNode("dp", api.BuildResourceList("64", "256Gi",
				api.ScalarResource{Name: "pods", Value: "110"}, api.ScalarResource{Name: string(gpu), Value: "8"}), nil),
		},
		DeviceClasses: []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(gpu))},
		ResourceSlices: []*resourcev1.ResourceSlice{
			util.BuildGPUResourceSlice("dra", "gpu.nvidia.com", 8),
			util.BuildGPUResourceSlice("mixed", "gpu.nvidia.com", 8),
		},
		ResourceClaims: []*resourcev1.ResourceClaim{
			util.BuildExtendedResourceClaim(onDRA, "gpu.nvidia.com", "dra", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
			util.BuildExtendedResourceClaim(onMixed, "gpu.nvidia.com", "mixed", "gpu-0", "gpu-1", "gpu-2", "gpu-3"),
		},
	}

	trueValue, falseValue := true, false
	tiers := []conf.Tier{{Plugins: []conf.PluginOption{
		{
			Name:             predicates.PluginName,
			EnabledNodeOrder: &falseValue,
			Arguments: framework.Arguments{
				framework.DynamicResourceAllocationEnableArg: true,
				framework.DRAExtendedResourceEnableArg:       true,
			},
		},
		{
			Name:             binpack.PluginName,
			EnabledNodeOrder: &trueValue,
			Arguments: framework.Arguments{
				binpack.BinpackWeight:              10,
				binpack.BinpackResources:           string(gpu),
				"binpack.resources.nvidia.com/gpu": 10,
			},
		},
		{
			Name:             PluginName,
			EnabledNodeOrder: &trueValue,
			Arguments:        framework.Arguments{WeightArg: 10},
		},
	}}}
	ssn := test.RegisterSession(tiers, nil)
	defer test.Close()

	task := ssn.Jobs["c1/pg1"].Tasks[api.TaskID(pending.UID)]
	if task == nil {
		t.Fatal("pending task not found")
	}
	nodes := []*api.NodeInfo{ssn.Nodes["dra"], ssn.Nodes["dp"], ssn.Nodes["mixed"]}

	binpackScores := map[string]float64{}
	for _, node := range nodes {
		score, err := ssn.NodeOrderFn(task, node)
		if err != nil {
			t.Fatalf("binpack on %s: %v", node.Name, err)
		}
		binpackScores[node.Name] = score
	}
	packScores, err := ssn.BatchNodeOrderFn(task, nodes)
	if err != nil {
		t.Fatalf("prioritypack: %v", err)
	}
	t.Logf("binpack %v, prioritypack %v", binpackScores, packScores)

	if binpackScores["dra"] <= 0 || binpackScores["dra"] != binpackScores["dp"] {
		t.Errorf("binpack: want the DRA node scored like the device-plugin node, got dra %v, dp %v",
			binpackScores["dra"], binpackScores["dp"])
	}
	if packScores["dra"] <= 0 || packScores["dra"] != packScores["dp"] {
		t.Errorf("prioritypack: want the DRA node scored like the device-plugin node, got dra %v, dp %v",
			packScores["dra"], packScores["dp"])
	}
	if packScores["mixed"] >= packScores["dra"] {
		t.Errorf("prioritypack: want the node with a lower-priority holder scored below, got mixed %v, dra %v",
			packScores["mixed"], packScores["dra"])
	}
}
