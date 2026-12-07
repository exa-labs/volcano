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

package allocate

import (
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/binpack"
	"volcano.sh/volcano/pkg/scheduler/plugins/capacitycost"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/plugins/priority"
	"volcano.sh/volcano/pkg/scheduler/plugins/prioritypack"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func draGPUDeviceClass() *resourcev1.DeviceClass {
	return &resourcev1.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: api.DefaultGPUDRADeviceClass, ResourceVersion: "1"},
		Spec: resourcev1.DeviceClassSpec{
			Selectors: []resourcev1.DeviceSelector{{
				CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
			}},
		},
	}
}

func makeAllocDRAPod(name, nodeName string, gpus int, priority int32, pgName string) (*v1.Pod, *resourcev1.ResourceClaim) {
	p := priority
	claimName := name + "-gpu"
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID("uid-" + name),
			Annotations: map[string]string{
				schedulingv1beta1.KubeGroupNameAnnotationKey: pgName,
			},
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Priority: &p,
			ResourceClaims: []v1.PodResourceClaim{{
				Name:                      "gpu",
				ResourceClaimTemplateName: ptr.To("gpu-tmpl"),
			}},
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("4"),
						v1.ResourceMemory: resource.MustParse("16Gi"),
					},
					Claims: []v1.ResourceClaim{{Name: "gpu"}},
				},
			}},
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
			ResourceClaimStatuses: []v1.PodResourceClaimStatus{{
				Name:              "gpu",
				ResourceClaimName: ptr.To(claimName),
			}},
		},
	}
	claim := &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "default",
			Name:            claimName,
			ResourceVersion: "1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       name,
				UID:        pod.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: resourcev1.ResourceClaimSpec{
			Devices: resourcev1.DeviceClaim{
				Requests: []resourcev1.DeviceRequest{{
					Name: "gpu",
					Exactly: &resourcev1.ExactDeviceRequest{
						DeviceClassName: api.DefaultGPUDRADeviceClass,
						AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
						Count:           int64(gpus),
					},
				}},
			},
		},
	}
	if nodeName != "" {
		pod.Status.Phase = v1.PodRunning
		results := make([]resourcev1.DeviceRequestAllocationResult, 0, gpus)
		for i := 0; i < gpus; i++ {
			results = append(results, resourcev1.DeviceRequestAllocationResult{
				Request: "gpu",
				Driver:  api.DefaultGPUDRADeviceClass,
				Pool:    nodeName,
				Device:  fmt.Sprintf("gpu-%d", i),
			})
		}
		claim.Status.Allocation = &resourcev1.AllocationResult{
			Devices: resourcev1.DeviceAllocationResult{Results: results},
		}
	}
	return pod, claim
}

func makeAllocLegacyPod(name, nodeName string, gpus int, priority int32, pgName string) *v1.Pod {
	p := priority
	phase := v1.PodPending
	if nodeName != "" {
		phase = v1.PodRunning
	}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID("uid-" + name),
			Annotations: map[string]string{
				schedulingv1beta1.KubeGroupNameAnnotationKey: pgName,
			},
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Priority: &p,
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU:      resource.MustParse("4"),
						v1.ResourceMemory:   resource.MustParse("16Gi"),
						api.GPUResourceName: resource.MustParse(fmt.Sprintf("%d", gpus)),
					},
				},
			}},
		},
		Status: v1.PodStatus{Phase: phase},
	}
}

func TestAllocateMixedLegacyAndDRAScoringSimulation(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}

	// Nodes:
	// - dra-reserved-full: reserved DRA (6/8 GPUs used by priority -2)
	// - dra-reserved-low:  reserved DRA (6/8 GPUs used by priority -6)
	// - dra-reserved-empty: reserved DRA (0/8 GPUs used)
	// - dra-spot-full:     spot DRA (7/8 GPUs used by priority -2)
	// - legacy-reserved-full: reserved legacy (6/8 nvidia.com/gpu used by priority -2)
	// - legacy-reserved-empty: reserved legacy (0/8 nvidia.com/gpu used)
	mkDRANode := func(name, capType string) *v1.Node {
		return util.BuildNode(name, v1.ResourceList{
			"cpu":    resource.MustParse("64"),
			"memory": resource.MustParse("512Gi"),
			"pods":   resource.MustParse("110"),
		}, map[string]string{"karpenter.sh/capacity-type": capType})
	}
	mkLegacyNode := func(name, capType string) *v1.Node {
		return util.BuildNode(name, v1.ResourceList{
			"cpu":               resource.MustParse("64"),
			"memory":            resource.MustParse("512Gi"),
			"pods":              resource.MustParse("110"),
			api.GPUResourceName: resource.MustParse("8"),
		}, map[string]string{"karpenter.sh/capacity-type": capType})
	}

	runHi, cRunHi := makeAllocDRAPod("run-hi", "dra-reserved-full", 6, -2, "pg-run-hi")
	runLo, cRunLo := makeAllocDRAPod("run-lo", "dra-reserved-low", 6, -6, "pg-run-lo")
	runSpot, cRunSpot := makeAllocDRAPod("run-spot", "dra-spot-full", 7, -2, "pg-run-spot")
	runLeg := makeAllocLegacyPod("run-leg", "legacy-reserved-full", 6, -2, "pg-run-leg")

	// Pending priority -2 DRA pod:
	//   - capacitycost prefers reserved over spot (beats dra-spot-full)
	//   - prioritypack penalizes capping dra-reserved-low (-6)
	//   - binpack prefers dra-reserved-full (6/8) over dra-reserved-empty (0/8)
	//   => MUST land on dra-reserved-full!
	pendDRA, cPendDRA := makeAllocDRAPod("pend-dra", "", 1, -2, "pg-pend-dra")
	// Pending priority -2 legacy pod => MUST land on legacy-reserved-full!
	pendLeg := makeAllocLegacyPod("pend-leg", "", 1, -2, "pg-pend-leg")

	trueValue := true
	test := &uthelper.TestCommonStruct{
		Plugins: map[string]framework.PluginBuilder{
			priority.PluginName:     priority.New,
			gang.PluginName:         gang.New,
			predicates.PluginName:   predicates.New,
			binpack.PluginName:      binpack.New,
			prioritypack.PluginName: prioritypack.New,
			capacitycost.PluginName: capacitycost.New,
		},
		Nodes: []*v1.Node{
			mkDRANode("dra-reserved-full", "reserved"),
			mkDRANode("dra-reserved-low", "reserved"),
			mkDRANode("dra-reserved-empty", "reserved"),
			mkDRANode("dra-spot-full", "spot"),
			mkLegacyNode("legacy-reserved-full", "reserved"),
			mkLegacyNode("legacy-reserved-empty", "reserved"),
		},
		Pods: []*v1.Pod{runHi, runLo, runSpot, runLeg, pendDRA, pendLeg},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroup("pg-run-hi", "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg-run-lo", "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg-run-spot", "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg-run-leg", "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg-pend-dra", "default", "default", 1, nil, schedulingv1beta1.PodGroupInqueue),
			util.BuildPodGroup("pg-pend-leg", "default", "default", 1, nil, schedulingv1beta1.PodGroupInqueue),
		},
		Queues:        []*schedulingv1beta1.Queue{util.BuildQueue("default", 1, nil)},
		DeviceClasses: []*resourcev1.DeviceClass{draGPUDeviceClass()},
		ResourceSlices: []*resourcev1.ResourceSlice{
			util.BuildGPUResourceSlice("dra-reserved-full", api.DefaultGPUDRADeviceClass, 8),
			util.BuildGPUResourceSlice("dra-reserved-low", api.DefaultGPUDRADeviceClass, 8),
			util.BuildGPUResourceSlice("dra-reserved-empty", api.DefaultGPUDRADeviceClass, 8),
			util.BuildGPUResourceSlice("dra-spot-full", api.DefaultGPUDRADeviceClass, 8),
		},
		ResourceClaims: []*resourcev1.ResourceClaim{cRunHi, cRunLo, cRunSpot, cPendDRA},
		ExpectBindsNum: 2,
		ExpectBindMap: map[string]string{
			"default/pend-dra": "dra-reserved-full",
			"default/pend-leg": "legacy-reserved-full",
		},
	}

	tiers := []conf.Tier{
		{Plugins: []conf.PluginOption{
			{Name: priority.PluginName, EnabledJobOrder: &trueValue, EnabledTaskOrder: &trueValue},
			{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledTaskOrder: &trueValue},
		}},
		{Plugins: []conf.PluginOption{
			{
				Name:             predicates.PluginName,
				EnabledPredicate: &trueValue,
				Arguments: framework.Arguments{
					predicates.DynamicResourceAllocationEnable: true,
					predicates.DRAExtendedResourceEnable:       false,
				},
			},
			{
				Name:             binpack.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					binpack.BinpackWeight:              10,
					binpack.BinpackCPU:                 1,
					binpack.BinpackMemory:              1,
					binpack.BinpackResources:           "cpu,memory,nvidia.com/gpu",
					"binpack.resources.nvidia.com/gpu": 10,
				},
			},
			{
				Name:             prioritypack.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					prioritypack.WeightArg:   10,
					prioritypack.ResourceArg: prioritypack.DefaultResource,
				},
			},
			{
				Name:             capacitycost.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					capacitycost.WeightArg:       20,
					capacitycost.NodeLabelKeyArg: capacitycost.DefaultNodeLabelKey,
					capacitycost.OrderArg:        capacitycost.DefaultOrder,
				},
			},
		}},
	}

	test.RegisterSession(tiers, nil)
	defer test.Close()
	test.Run([]framework.Action{New()})

	if err := test.CheckBind(0); err != nil {
		t.Fatalf("mixed legacy + DRA allocation failed: %v", err)
	}
}

func TestAllocateDRAPriorityPackAvoidsCappingLowPriorityNode(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}

	mkDRANode := func(name, capType string) *v1.Node {
		return util.BuildNode(name, v1.ResourceList{
			"cpu":    resource.MustParse("64"),
			"memory": resource.MustParse("512Gi"),
			"pods":   resource.MustParse("110"),
		}, map[string]string{"karpenter.sh/capacity-type": capType})
	}

	// dra-low holds 6/8 GPUs at priority -6; dra-empty holds 0/8 GPUs.
	// Without DRA prioritypack, binpack would pack the arriving priority -2 pod
	// onto dra-low (capping 6 low-priority GPUs). With DRA prioritypack (weight 10),
	// avoiding the cap (1000 vs 0) outweighs binpack's fullness bonus, so it lands
	// on dra-empty.
	runLo, cRunLo := makeAllocDRAPod("run-lo", "dra-low", 6, -6, "pg-run-lo")
	pendHi, cPendHi := makeAllocDRAPod("pend-hi", "", 1, -2, "pg-pend-hi")

	trueValue := true
	test := &uthelper.TestCommonStruct{
		Plugins: map[string]framework.PluginBuilder{
			priority.PluginName:     priority.New,
			gang.PluginName:         gang.New,
			predicates.PluginName:   predicates.New,
			binpack.PluginName:      binpack.New,
			prioritypack.PluginName: prioritypack.New,
			capacitycost.PluginName: capacitycost.New,
		},
		Nodes: []*v1.Node{
			mkDRANode("dra-low", "reserved"),
			mkDRANode("dra-empty", "reserved"),
		},
		Pods: []*v1.Pod{runLo, pendHi},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroup("pg-run-lo", "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning),
			util.BuildPodGroup("pg-pend-hi", "default", "default", 1, nil, schedulingv1beta1.PodGroupInqueue),
		},
		Queues:        []*schedulingv1beta1.Queue{util.BuildQueue("default", 1, nil)},
		DeviceClasses: []*resourcev1.DeviceClass{draGPUDeviceClass()},
		ResourceSlices: []*resourcev1.ResourceSlice{
			util.BuildGPUResourceSlice("dra-low", api.DefaultGPUDRADeviceClass, 8),
			util.BuildGPUResourceSlice("dra-empty", api.DefaultGPUDRADeviceClass, 8),
		},
		ResourceClaims: []*resourcev1.ResourceClaim{cRunLo, cPendHi},
		ExpectBindsNum: 1,
		ExpectBindMap:  map[string]string{"default/pend-hi": "dra-empty"},
	}

	tiers := []conf.Tier{
		{Plugins: []conf.PluginOption{
			{Name: priority.PluginName, EnabledJobOrder: &trueValue, EnabledTaskOrder: &trueValue},
			{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledTaskOrder: &trueValue},
		}},
		{Plugins: []conf.PluginOption{
			{
				Name:             predicates.PluginName,
				EnabledPredicate: &trueValue,
				Arguments: framework.Arguments{
					predicates.DynamicResourceAllocationEnable: true,
					predicates.DRAExtendedResourceEnable:       false,
				},
			},
			{
				Name:             binpack.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					binpack.BinpackWeight:              10,
					binpack.BinpackCPU:                 1,
					binpack.BinpackMemory:              1,
					binpack.BinpackResources:           "cpu,memory,nvidia.com/gpu",
					"binpack.resources.nvidia.com/gpu": 10,
				},
			},
			{
				Name:             prioritypack.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					prioritypack.WeightArg:   10,
					prioritypack.ResourceArg: prioritypack.DefaultResource,
				},
			},
			{
				Name:             capacitycost.PluginName,
				EnabledNodeOrder: &trueValue,
				Arguments: framework.Arguments{
					capacitycost.WeightArg:       20,
					capacitycost.NodeLabelKeyArg: capacitycost.DefaultNodeLabelKey,
					capacitycost.OrderArg:        capacitycost.DefaultOrder,
				},
			},
		}},
	}

	test.RegisterSession(tiers, nil)
	defer test.Close()
	test.Run([]framework.Action{New()})

	if err := test.CheckBind(0); err != nil {
		t.Fatalf("DRA prioritypack allocation failed: %v", err)
	}
}
