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
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/dynamic-resource-allocation/deviceclass/extendedresourcecache"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/dynamicresources"
	"k8s.io/utils/ptr"

	schedulingv1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

const testGPU = v1.ResourceName("nvidia.com/gpu")

func draExtendedResourceTiers(enabled bool) []conf.Tier {
	trueValue := true
	return []conf.Tier{{
		Plugins: []conf.PluginOption{
			{
				Name:                gang.PluginName,
				EnabledJobReady:     &trueValue,
				EnabledPredicate:    &trueValue,
				EnabledJobPipelined: &trueValue,
				EnabledTaskOrder:    &trueValue,
			},
			{
				Name:             predicates.PluginName,
				EnabledPredicate: &trueValue,
				Arguments: framework.Arguments{
					predicates.DynamicResourceAllocationEnable: true,
					predicates.DRAExtendedResourceEnable:       enabled,
				},
			},
		},
	}}
}

func gpuPod(name, nodeName string, phase v1.PodPhase, gpus string, group string) *v1.Pod {
	return util.BuildPod("c1", name, nodeName, phase,
		api.BuildResourceList("1", "1Gi", api.ScalarResource{Name: string(testGPU), Value: gpus}), group, nil, nil)
}

func draOnlyNode(name string) *v1.Node {
	return util.BuildNode(name, api.BuildResourceList("16", "64Gi", api.ScalarResource{Name: "pods", Value: "110"}), nil)
}

func devicePluginNode(name, gpus string) *v1.Node {
	return util.BuildNode(name, api.BuildResourceList("16", "64Gi",
		api.ScalarResource{Name: "pods", Value: "110"}, api.ScalarResource{Name: string(testGPU), Value: gpus}), nil)
}

// createPods writes the test pods to the fake API server, so that PreBind can
// patch their status the way it does in a cluster. It also makes the fake
// client name claims from their generateName, as the API server does.
func createPods(t *testing.T, ssn *framework.Session, pods []*v1.Pod) {
	t.Helper()
	client := ssn.KubeClient().(*fake.Clientset)
	claims := ssn.SharedDRAManager().ResourceClaims()
	generated := 0
	// The fake clientset sets no resourceVersion, and the DRA manager's assume
	// cache drops informer updates of objects without one. Number the claim
	// writes, so that later updates, such as the allocation PreBind writes,
	// reach the cache as they do in a cluster.
	var version atomic.Int64
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
		claim.ResourceVersion = strconv.FormatInt(version.Add(1), 10)
		return false, nil, nil
	})
	client.PrependReactor("create", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.CreateAction).GetObject().(*resourcev1.ResourceClaim)
		if claim.Name != "" || claim.GenerateName == "" {
			return false, nil, nil
		}
		// The fake clientset ignores generateName.
		generated++
		claim = claim.DeepCopy()
		claim.Name = fmt.Sprintf("%s%05d", claim.GenerateName, generated)
		claim.ResourceVersion = strconv.FormatInt(version.Add(1), 10)
		if err := client.Tracker().Create(action.GetResource(), claim, claim.Namespace); err != nil {
			return true, nil, err
		}
		// The DRA plugin's PreBind looks the new claim up in its assume cache
		// and, while the informer has not delivered it yet, polls once a
		// second. Wait for the informer here, so a bind takes milliseconds
		// as the bind checks expect.
		err := wait.PollUntilContextTimeout(context.Background(), time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
			_, err := claims.Get(claim.Namespace, claim.Name)
			return err == nil, nil
		})
		return true, claim, err
	})
	for _, pod := range pods {
		if _, err := ssn.KubeClient().CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod %s: %v", pod.Name, err)
		}
	}
}

// assertNoLeakedAllocations checks how many devices the DRA manager holds,
// claims and in-flight allocations together. A negative want skips the check,
// for cases where the asynchronous bind may still be writing claims.
func assertNoLeakedAllocations(t *testing.T, ssn *framework.Session, want int) {
	t.Helper()
	if want < 0 {
		return
	}
	devices, err := ssn.SharedDRAManager().ResourceClaims().ListAllAllocatedDevices()
	if err != nil {
		t.Fatalf("list allocated devices: %v", err)
	}
	if devices.Len() != want {
		t.Fatalf("allocated devices: want %d, got %d (%v)", want, devices.Len(), devices.UnsortedList())
	}
}

// assertNodeAccounting checks the invariant that a node never hands out more
// of a resource than it has.
func assertNodeAccounting(t *testing.T, ssn *framework.Session) {
	t.Helper()
	for _, node := range ssn.Nodes {
		if ok, names := node.Used.LessEqualWithResourcesName(node.Allocatable, api.Zero); !ok {
			t.Errorf("node %s used exceeds allocatable for %v: used %s, allocatable %s", node.Name, names, node.Used, node.Allocatable)
		}
		if ok, names := api.EmptyResource().LessEqualWithResourcesName(node.Idle, api.Zero); !ok {
			t.Errorf("node %s idle is negative for %v: %s", node.Name, names, node.Idle)
		}
	}
}

func TestAllocateDRAExtendedResource(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	plugins := map[string]framework.PluginBuilder{
		gang.PluginName:       gang.New,
		predicates.PluginName: predicates.New,
	}

	gpuClass := util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))
	userClaim := util.BuildResourceClaim("c1", "user-claim",
		[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.nvidia.com", nil, nil, nil)}, nil, nil)
	userClaim.UID = types.UID("user-claim")
	// A claim some other pod already holds, using one device of n1.
	heldClaim := util.BuildAllocatedResourceClaim("c1", "held-claim", "gpu.nvidia.com", "n1", "gpu-0")

	tests := []struct {
		uthelper.TestCommonStruct
		enabled bool
		// allocatedDevices is how many devices the DRA manager holds after the action.
		allocatedDevices int
		check            func(t *testing.T, ssn *framework.Session)
	}{
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "plain gpu pod schedules onto a DRA-only node",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
				Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "8", "pg1")},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
				ExpectBindMap:  map[string]string{"c1/p1": "n1"},
				ExpectBindsNum: 1,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Binding: 1},
				},
			},
			enabled:          true,
			allocatedDevices: -1,
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "plain gpu pod stays pending on a DRA-only node when the argument is off",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
				Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "8", "pg1")},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
				ExpectBindMap:  map[string]string{},
				ExpectBindsNum: 0,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Pending: 1},
				},
			},
			enabled: false,
			check: func(t *testing.T, ssn *framework.Session) {
				if got := ssn.Nodes["n1"].Allocatable.Get(testGPU); got != 0 {
					t.Errorf("n1 allocatable gpu with the argument off: want 0, got %v", got)
				}
			},
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "DRA-only and device-plugin nodes both take plain gpu pods",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups: []*schedulingv1.PodGroup{
					util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
					util.BuildPodGroup("pg2", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
				},
				Pods: []*v1.Pod{
					gpuPod("p1", "", v1.PodPending, "8", "pg1"),
					gpuPod("p2", "", v1.PodPending, "8", "pg2"),
				},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1"), devicePluginNode("n2", "8")},
				ExpectBindsNum: 2,
				// Either pod may take either node; each node holds one.
				MinimalBindCheck: true,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Binding: 1},
					"c1/pg2": {api.Binding: 1},
				},
			},
			enabled:          true,
			allocatedDevices: -1,
			check: func(t *testing.T, ssn *framework.Session) {
				dp := ssn.Nodes["n2"]
				if dp.DRAExtendedResources != nil {
					t.Errorf("device-plugin node n2 has a DRA summary: %v", dp.DRAExtendedResources)
				}
				if got := dp.Allocatable.Get(testGPU); got != 8000 {
					t.Errorf("n2 allocatable gpu: want 8000, got %v", got)
				}
				if got := dp.Used.Get(testGPU); got != 8000 {
					t.Errorf("n2 used gpu: want 8000, got %v", got)
				}
				if got := ssn.Nodes["n1"].Used.Get(testGPU); got != 8000 {
					t.Errorf("n1 used gpu: want 8000, got %v", got)
				}
				if got := ssn.TotalResource.Get(testGPU); got != 16000 {
					t.Errorf("session total gpu: want 16000, got %v", got)
				}
			},
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "pod with a resource claim still schedules with the argument on",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceClaims: []*resourcev1.ResourceClaim{userClaim},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
				Pods: []*v1.Pod{
					util.BuildPodWithResourceClaim("c1", "p1", "", v1.PodPending, api.BuildResourceList("1", "1Gi"), "pg1", nil, nil,
						[]v1.ResourceClaim{{Name: "gpu", Request: "gpu"}}, []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To("user-claim")}}),
				},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
				ExpectBindMap:  map[string]string{"c1/p1": "n1"},
				ExpectBindsNum: 1,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Binding: 1},
				},
			},
			enabled:          true,
			allocatedDevices: -1,
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "gang of plain gpu pods spreads across DRA-only nodes",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8), util.BuildGPUResourceSlice("n2", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 2, nil, schedulingv1.PodGroupInqueue)},
				Pods: []*v1.Pod{
					gpuPod("p1", "", v1.PodPending, "8", "pg1"),
					gpuPod("p2", "", v1.PodPending, "8", "pg1"),
				},
				Queues:           []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:            []*v1.Node{draOnlyNode("n1"), draOnlyNode("n2")},
				ExpectBindsNum:   2,
				MinimalBindCheck: true,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Binding: 2},
				},
			},
			enabled:          true,
			allocatedDevices: -1,
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "gang that cannot fit on DRA-only nodes is discarded without leaking allocations",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8), util.BuildGPUResourceSlice("n2", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 3, nil, schedulingv1.PodGroupInqueue)},
				Pods: []*v1.Pod{
					gpuPod("p1", "", v1.PodPending, "8", "pg1"),
					gpuPod("p2", "", v1.PodPending, "8", "pg1"),
					gpuPod("p3", "", v1.PodPending, "8", "pg1"),
				},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1"), draOnlyNode("n2")},
				ExpectBindMap:  map[string]string{},
				ExpectBindsNum: 0,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Pending: 3},
				},
			},
			enabled:          true,
			allocatedDevices: 0,
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "exhausted DRA capacity rejects the second pod",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups: []*schedulingv1.PodGroup{
					util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
					util.BuildPodGroup("pg2", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
				},
				Pods: []*v1.Pod{
					gpuPod("p1", "", v1.PodPending, "6", "pg1"),
					gpuPod("p2", "", v1.PodPending, "6", "pg2"),
				},
				Queues:           []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:            []*v1.Node{draOnlyNode("n1")},
				ExpectBindsNum:   1,
				MinimalBindCheck: true,
			},
			enabled:          true,
			allocatedDevices: -1,
			check: func(t *testing.T, ssn *framework.Session) {
				binding := len(ssn.Jobs["c1/pg1"].TaskStatusIndex[api.Binding]) + len(ssn.Jobs["c1/pg2"].TaskStatusIndex[api.Binding])
				pending := len(ssn.Jobs["c1/pg1"].TaskStatusIndex[api.Pending]) + len(ssn.Jobs["c1/pg2"].TaskStatusIndex[api.Pending])
				if binding != 1 || pending != 1 {
					t.Errorf("want one pod binding and one pending, got %d binding and %d pending", binding, pending)
				}
				if got := ssn.Nodes["n1"].Used.Get(testGPU); got != 6000 {
					t.Errorf("n1 used gpu: want 6000, got %v", got)
				}
			},
		},
		{
			TestCommonStruct: uthelper.TestCommonStruct{
				Name:           "devices held by other claims are not handed out again",
				DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
				ResourceClaims: []*resourcev1.ResourceClaim{heldClaim},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups: []*schedulingv1.PodGroup{
					util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
					util.BuildPodGroup("pg2", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue),
				},
				Pods: []*v1.Pod{
					gpuPod("p1", "", v1.PodPending, "8", "pg1"),
					gpuPod("p2", "", v1.PodPending, "7", "pg2"),
				},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
				ExpectBindMap:  map[string]string{"c1/p2": "n1"},
				ExpectBindsNum: 1,
				ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
					"c1/pg1": {api.Pending: 1},
					"c1/pg2": {api.Binding: 1},
				},
			},
			enabled:          true,
			allocatedDevices: -1,
			check: func(t *testing.T, ssn *framework.Session) {
				n1 := ssn.Nodes["n1"]
				if got := n1.Allocatable.Get(testGPU); got != 8000 {
					t.Errorf("n1 allocatable gpu: want 8000, got %v", got)
				}
				if got := n1.Used.Get(testGPU); got != 8000 {
					t.Errorf("n1 used gpu: want 8000 (1 held by a claim, 7 by p2), got %v", got)
				}
			},
		},
	}

	for i, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			test.Plugins = plugins
			ssn := test.RegisterSession(draExtendedResourceTiers(test.enabled), nil)
			defer test.Close()
			createPods(t, ssn, test.Pods)
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(i); err != nil {
				t.Fatal(err)
			}
			assertNodeAccounting(t, ssn)
			assertNoLeakedAllocations(t, ssn, test.allocatedDevices)
			if test.check != nil {
				test.check(t, ssn)
			}
		})
	}
}

// TestAllocateDRAExtendedResourcePreBind follows a plain gpu pod through
// binding and checks what the scheduler writes to the API server.
func TestAllocateDRAExtendedResourcePreBind(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	pod := gpuPod("p1", "", v1.PodPending, "2", "pg1")
	test := uthelper.TestCommonStruct{
		Name: "plain gpu pod on a DRA-only node gets an extended resource claim",
		Plugins: map[string]framework.PluginBuilder{
			gang.PluginName:       gang.New,
			predicates.PluginName: predicates.New,
		},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{pod},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draOnlyNode("n1")},
		ExpectBindMap:  map[string]string{"c1/p1": "n1"},
		ExpectBindsNum: 1,
	}
	ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
	defer test.Close()
	createPods(t, ssn, test.Pods)
	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}

	client := ssn.KubeClient()
	claims, err := client.ResourceV1().ResourceClaims("c1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list claims: %v", err)
	}
	if len(claims.Items) != 1 {
		t.Fatalf("want one claim created by the scheduler, got %d", len(claims.Items))
	}
	claim := claims.Items[0]
	if got := claim.Annotations[resourcev1.ExtendedResourceClaimAnnotation]; got != "true" {
		t.Errorf("claim annotation %s: want \"true\", got %q", resourcev1.ExtendedResourceClaimAnnotation, got)
	}
	owner := metav1.GetControllerOf(&claim)
	if owner == nil || owner.Kind != "Pod" || owner.Name != pod.Name || owner.UID != pod.UID {
		t.Errorf("claim controller owner: want pod %s/%s, got %+v", pod.Name, pod.UID, owner)
	}
	if claim.Status.Allocation == nil || len(claim.Status.Allocation.Devices.Results) != 2 {
		t.Errorf("claim allocation: want 2 devices, got %+v", claim.Status.Allocation)
	}
	if len(claim.Status.ReservedFor) != 1 || claim.Status.ReservedFor[0].UID != pod.UID {
		t.Errorf("claim reservedFor: want the pod, got %+v", claim.Status.ReservedFor)
	}

	// The claim and the pod status go through the scheduler's own client:
	// in a cluster its requests carry the scheduler's service account.
	var created, statusPatched bool
	for _, action := range client.(interface {
		Actions() []k8stesting.Action
	}).Actions() {
		switch {
		case action.GetVerb() == "create" && action.GetResource().Resource == "resourceclaims":
			created = true
		case action.GetVerb() == "patch" && action.GetResource().Resource == "pods" && action.GetSubresource() == "status":
			statusPatched = true
		}
	}
	if !created || !statusPatched {
		t.Errorf("scheduler client actions: claim created %v, pod status patched %v", created, statusPatched)
	}

	got, err := client.CoreV1().Pods("c1").Get(context.Background(), pod.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	status := got.Status.ExtendedResourceClaimStatus
	if status == nil || status.ResourceClaimName != claim.Name {
		t.Fatalf("pod extendedResourceClaimStatus: want claim %s, got %+v", claim.Name, status)
	}
	if len(status.RequestMappings) != 1 || status.RequestMappings[0].ResourceName != string(testGPU) {
		t.Errorf("pod extendedResourceClaimStatus request mappings: got %+v", status.RequestMappings)
	}
	t.Logf("claim %s: owner %+v, annotations %v, generateName %s", claim.Name, owner, claim.Annotations, claim.GenerateName)
}

// TestAllocateDRAExtendedResourcePreBindFailure checks that a failed PreBind
// gives back the devices its allocation held.
func TestAllocateDRAExtendedResourcePreBindFailure(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	test := uthelper.TestCommonStruct{
		Name: "failed claim creation rolls the allocation back",
		Plugins: map[string]framework.PluginBuilder{
			gang.PluginName:       gang.New,
			predicates.PluginName: predicates.New,
		},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "2", "pg1")},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draOnlyNode("n1")},
		ExpectBindMap:  map[string]string{},
	}
	ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
	defer test.Close()
	createPods(t, ssn, test.Pods)
	ssn.KubeClient().(*fake.Clientset).PrependReactor("create", "resourceclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("injected create failure")
	})
	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	// CheckBind waited for the bind goroutine, whose PreBind failed and rolled back.
	assertNoLeakedAllocations(t, ssn, 0)
}

// TestAllocateDRAExtendedResourceMappingChangeAfterReserve changes the
// DeviceClass mapping of a plain gpu pod after its devices are reserved:
// the bind must finish or undo what the scheduling cycle reserved, never
// decide anew from the live mapping. The change comes before or after the
// bind context is created; then PreBind runs and rolls back, so the
// reserved claim must be written and the devices given back whatever the
// mapping says by then.
func TestAllocateDRAExtendedResourceMappingChangeAfterReserve(t *testing.T) {
	for _, tc := range []struct{ change, when string }{
		{"removed", "before the bind context"}, {"removed", "after the bind context"},
		{"remapped", "before the bind context"}, {"remapped", "after the bind context"},
	} {
		change := tc.change
		t.Run(tc.change+" "+tc.when, func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
			options.ServerOpts = &options.ServerOption{
				MinNodesToFind:             100,
				MinPercentageOfNodesToFind: 5,
				PercentageOfNodesToFind:    100,
			}
			var pp *predicates.PredicatesPlugin
			class := util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))
			test := uthelper.TestCommonStruct{
				Name: "mapping " + change + " " + tc.when,
				Plugins: map[string]framework.PluginBuilder{
					gang.PluginName: gang.New,
					predicates.PluginName: func(args framework.Arguments) framework.Plugin {
						pp = predicates.New(args).(*predicates.PredicatesPlugin)
						return pp
					},
				},
				DeviceClasses:  []*resourcev1.DeviceClass{class},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
				Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "2", "pg1")},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
			}
			ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
			defer test.Close()
			createPods(t, ssn, test.Pods)

			task := ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(test.Pods[0].UID)]
			if err := ssn.PrePredicateFn(task); err != nil {
				t.Fatal(err)
			}
			if err := ssn.PredicateFn(task, ssn.Nodes["n1"]); err != nil {
				t.Fatal(err)
			}
			stmt := framework.NewStatement(ssn)
			if err := stmt.Allocate(task, ssn.Nodes["n1"]); err != nil {
				t.Fatal(err)
			}
			assertNoLeakedAllocations(t, ssn, 2)

			changeMapping := func() {
				resolver := ssn.SharedDRAManager().DeviceClassResolver().(*extendedresourcecache.ExtendedResourceCache)
				switch change {
				case "removed":
					resolver.OnDelete(class)
				case "remapped":
					remapped := class.DeepCopy()
					remapped.Spec.ExtendedResourceName = ptr.To("example.com/other")
					resolver.OnUpdate(class, remapped)
				}
				if resolver.GetDeviceClass(testGPU) != nil {
					t.Fatal("the mapping is still there")
				}
			}

			task.Pod.Spec.NodeName = "n1"
			if tc.when == "before the bind context" {
				changeMapping()
			}
			bindCtx := ssn.CreateBindContext(task)
			if tc.when == "after the bind context" {
				changeMapping()
			}
			if err := pp.PreBind(context.Background(), bindCtx); err != nil {
				t.Logf("PreBind failed: %v", err)
			} else {
				claims, err := ssn.KubeClient().ResourceV1().ResourceClaims("c1").List(context.Background(), metav1.ListOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if len(claims.Items) != 1 || claims.Items[0].Status.Allocation == nil {
					t.Errorf("PreBind succeeded without writing the reserved claim: %+v", claims.Items)
				}
			}
			// Undo the bind as a failure after PreBind would: the claim PreBind
			// wrote is deleted, and the DRA manager drops its devices once its
			// informer sees the delete.
			pp.PreBindRollBack(context.Background(), bindCtx)
			if err := wait.PollUntilContextTimeout(context.Background(), time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
				devices, err := ssn.SharedDRAManager().ResourceClaims().ListAllAllocatedDevices()
				return err == nil && devices.Len() == 0, nil
			}); err != nil {
				assertNoLeakedAllocations(t, ssn, 0)
			}
			claims, err := ssn.KubeClient().ResourceV1().ResourceClaims("c1").List(context.Background(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if len(claims.Items) != 0 {
				t.Errorf("rollback left claims behind: %+v", claims.Items)
			}
		})
	}
}

// TestAllocateDRAExtendedResourceMappingRemovedDuringPreBind removes the
// mapping while PreBind creates the claim, and fails the create: the
// rollback must still give back the reserved devices.
func TestAllocateDRAExtendedResourceMappingRemovedDuringPreBind(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	class := util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))
	test := uthelper.TestCommonStruct{
		Name: "mapping removed during PreBind",
		Plugins: map[string]framework.PluginBuilder{
			gang.PluginName:       gang.New,
			predicates.PluginName: predicates.New,
		},
		DeviceClasses:  []*resourcev1.DeviceClass{class},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "2", "pg1")},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draOnlyNode("n1")},
		ExpectBindMap:  map[string]string{},
	}
	ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
	defer test.Close()
	createPods(t, ssn, test.Pods)
	resolver := ssn.SharedDRAManager().DeviceClassResolver().(*extendedresourcecache.ExtendedResourceCache)
	ssn.KubeClient().(*fake.Clientset).PrependReactor("create", "resourceclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		resolver.OnDelete(class)
		return true, nil, fmt.Errorf("injected create failure after the mapping went")
	})
	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	// CheckBind waited for the bind goroutine, whose PreBind failed and rolled back.
	assertNoLeakedAllocations(t, ssn, 0)
}

// TestAllocateDRAExtendedResourcePreBindFailsAfterTheMappingWent runs the
// allocate and bind flow for a plain gpu pod whose mapping goes once the
// scheduling cycle has decided the bind needs PreBind: PreBind creates the
// pod's extended resource claim, then fails to write its allocation. The
// failed PreBind is rolled back by the decision the cycle latched, not by
// the mapping as it now stands, so Unreserve deletes the claim PreBind
// created and the devices are free again.
func TestAllocateDRAExtendedResourcePreBindFailsAfterTheMappingWent(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	class := util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))
	test := uthelper.TestCommonStruct{
		Name: "PreBind fails after the mapping went",
		Plugins: map[string]framework.PluginBuilder{
			gang.PluginName:       gang.New,
			predicates.PluginName: predicates.New,
		},
		DeviceClasses:  []*resourcev1.DeviceClass{class},
		ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "2", "pg1")},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draOnlyNode("n1")},
		ExpectBindMap:  map[string]string{},
	}
	ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
	defer test.Close()
	createPods(t, ssn, test.Pods)
	resolver := ssn.SharedDRAManager().DeviceClassResolver().(*extendedresourcecache.ExtendedResourceCache)
	client := ssn.KubeClient().(*fake.Clientset)
	var created atomic.Bool
	client.PrependReactor("create", "resourceclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		resolver.OnDelete(class)
		created.Store(true)
		return false, nil, nil
	})
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		return true, nil, fmt.Errorf("allocation write refused")
	})

	test.Run([]framework.Action{New()})
	// The bind runs in the background; it reports the failed PreBind once
	// every pre-binder it ran is rolled back.
	recorder := ssn.EventRecorder().(*record.FakeRecorder)
	var events []string
	for failed := false; !failed; {
		select {
		case event := <-recorder.Events:
			events = append(events, event)
			failed = strings.Contains(event, "FailedScheduling")
		case <-time.After(30 * time.Second):
			t.Fatalf("no FailedScheduling event; got %q", events)
		}
	}
	if last := events[len(events)-1]; !strings.Contains(last, "allocation write refused") {
		t.Fatalf("PreBind failed for another reason: %s", last)
	}
	if !created.Load() {
		t.Fatal("PreBind never created the extended resource claim")
	}
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	claims, err := client.ResourceV1().ResourceClaims("c1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(claims.Items) != 0 {
		t.Errorf("the failed PreBind left its claim behind: %+v", claims.Items)
	}
	if err := wait.PollUntilContextTimeout(context.Background(), time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
		devices, err := ssn.SharedDRAManager().ResourceClaims().ListAllAllocatedDevices()
		return err == nil && devices.Len() == 0, nil
	}); err != nil {
		assertNoLeakedAllocations(t, ssn, 0)
	}
}

// TestAllocateDRAExtendedResourceBindingConditions binds a plain gpu pod to
// devices with binding conditions. The DRA plugin's PreBind then records an
// event and two binding-conditions metrics, which the scheduler must provide.
func TestAllocateDRAExtendedResourceBindingConditions(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAResourceClaimDeviceStatus, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRADeviceBindingConditions, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	slice := util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 4)
	for i := range slice.Spec.Devices {
		slice.Spec.Devices[i].BindingConditions = []string{"attached"}
		slice.Spec.Devices[i].BindingFailureConditions = []string{"failed"}
	}
	test := uthelper.TestCommonStruct{
		Name: "plain gpu pod bound to devices with binding conditions",
		Plugins: map[string]framework.PluginBuilder{
			gang.PluginName:       gang.New,
			predicates.PluginName: predicates.New,
		},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))},
		ResourceSlices: []*resourcev1.ResourceSlice{slice},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "2", "pg1")},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draOnlyNode("n1")},
		ExpectBindMap:  map[string]string{"c1/p1": "n1"},
		ExpectBindsNum: 1,
	}
	ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
	defer test.Close()
	createPods(t, ssn, test.Pods)
	// Play the driver: once the scheduler writes the allocation, report every
	// allocated device attached, so the binding conditions are met at once.
	ssn.KubeClient().(*fake.Clientset).PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
		if claim.Status.Allocation == nil {
			return false, nil, nil
		}
		claim.Status.Devices = nil
		for _, result := range claim.Status.Allocation.Devices.Results {
			claim.Status.Devices = append(claim.Status.Devices, resourcev1.AllocatedDeviceStatus{
				Driver: result.Driver,
				Pool:   result.Pool,
				Device: result.Device,
				Conditions: []metav1.Condition{{
					Type:               "attached",
					Status:             metav1.ConditionTrue,
					Reason:             "Attached",
					LastTransitionTime: metav1.Now(),
				}},
			})
		}
		return false, nil, nil
	})
	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	claims, err := ssn.KubeClient().ResourceV1().ResourceClaims("c1").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list claims: %v", err)
	}
	if len(claims.Items) != 1 || claims.Items[0].Status.Allocation == nil {
		t.Fatalf("want one allocated claim, got %+v", claims.Items)
	}
	for _, result := range claims.Items[0].Status.Allocation.Devices.Results {
		if len(result.BindingConditions) == 0 {
			t.Errorf("allocated device %s carries no binding conditions; the test does not reach the binding-conditions PreBind", result.Device)
		}
	}
	// PreBind announces the wait through the session's recorder.
	recorder := ssn.EventRecorder().(*record.FakeRecorder)
	var events []string
	for drained := false; !drained; {
		select {
		case event := <-recorder.Events:
			events = append(events, event)
		default:
			drained = true
		}
	}
	if !slices.ContainsFunc(events, func(event string) bool { return strings.Contains(event, "BindingConditionsPending") }) {
		t.Errorf("want a BindingConditionsPending event, got %q", events)
	}
}

// TestAllocateDRAExtendedResourceStaleClaim gives a pending plain gpu pod an
// extended resource claim left from an earlier attempt: created by a PreBind
// that crashed before writing the allocation, or allocated and reserved by a
// PreBind whose bind then failed. The DRA plugin rejects every node for the
// pod while the claim exists, so the claim is deleted, as the DRA plugin's
// PostFilter, which Volcano does not run, would delete it; the pod is
// scheduled anew in a later session.
func TestAllocateDRAExtendedResourceStaleClaim(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	for _, tc := range []struct {
		name      string
		allocated bool
		// boundInAPI binds the pod in the API server while the session still
		// sees it pending, as when the session is behind the bind.
		boundInAPI bool
		// conflict fails the first claim update with a conflict, as when
		// another writer updated the claim since it was read.
		conflict    bool
		wantDeleted bool
	}{
		{name: "unallocated claim is deleted", wantDeleted: true},
		{name: "allocated and reserved claim is deleted", allocated: true, wantDeleted: true},
		{name: "claim is deleted after a conflicting update", allocated: true, conflict: true, wantDeleted: true},
		{name: "claim of a pod bound in the API server is kept", allocated: true, boundInAPI: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocated := tc.allocated
			pod := gpuPod("p1", "", v1.PodPending, "2", "pg1")
			stale := util.BuildExtendedResourceClaim(pod, "gpu.nvidia.com", "n1", "gpu-0", "gpu-1")
			stale.Finalizers = []string{resourcev1.Finalizer}
			if !allocated {
				stale.Spec = resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: stale.Spec.Devices.Requests}}
				stale.Status = resourcev1.ResourceClaimStatus{}
			}
			test := uthelper.TestCommonStruct{
				Name: "pending gpu pod with a stale extended resource claim",
				Plugins: map[string]framework.PluginBuilder{
					gang.PluginName:       gang.New,
					predicates.PluginName: predicates.New,
				},
				DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))},
				ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
				ResourceClaims: []*resourcev1.ResourceClaim{stale},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
				Pods:           []*v1.Pod{pod},
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draOnlyNode("n1")},
				ExpectBindMap:  map[string]string{},
			}
			ssn := test.RegisterSession(draExtendedResourceTiers(true), nil)
			defer test.Close()
			inAPI := pod
			if tc.boundInAPI {
				inAPI = pod.DeepCopy()
				inAPI.Spec.NodeName = "n1"
			}
			createPods(t, ssn, []*v1.Pod{inAPI})
			var conflicts atomic.Int64
			if tc.conflict {
				ssn.KubeClient().(*fake.Clientset).PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if conflicts.Add(1) > 1 {
						return false, nil, nil
					}
					return true, nil, apierrors.NewConflict(resourcev1.Resource("resourceclaims"), stale.Name, fmt.Errorf("the object has been modified"))
				})
			}
			test.Run([]framework.Action{New()})
			if err := test.CheckBind(0); err != nil {
				t.Fatal(err)
			}
			if tc.conflict && conflicts.Load() < 2 {
				t.Errorf("claim updates: want the conflicting one and a retry, got %d", conflicts.Load())
			}
			_, err := ssn.KubeClient().ResourceV1().ResourceClaims("c1").Get(context.Background(), stale.Name, metav1.GetOptions{})
			if tc.wantDeleted && !apierrors.IsNotFound(err) {
				t.Errorf("stale claim %s: want deleted, got err %v", stale.Name, err)
			}
			if !tc.wantDeleted && err != nil {
				t.Errorf("claim %s: want kept, got err %v", stale.Name, err)
			}
		})
	}
}

// TestAllocateDRAExtendedResourceArgumentOff pins that, with the argument off,
// a plain extended resource pod is scheduled as it was before DRA extended
// resources were supported, even with the DRAExtendedResource feature gate on
// and a DeviceClass mapping the name: the DRA plugin skips the pod, nothing
// counts the DRA devices, and no claim is created.
func TestAllocateDRAExtendedResourceArgumentOff(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)

	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	plugins := map[string]framework.PluginBuilder{
		gang.PluginName:       gang.New,
		predicates.PluginName: predicates.New,
	}
	gpuClass := util.BuildExtendedResourceDeviceClass("gpu.nvidia.com", "gpu.nvidia.com", string(testGPU))

	tests := []uthelper.TestCommonStruct{
		{
			Name:           "plain gpu pod stays pending on a DRA-only node",
			DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
			ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
			PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
			Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "1", "pg1")},
			Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
			Nodes:          []*v1.Node{draOnlyNode("n1")},
			ExpectBindMap:  map[string]string{},
			ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
				"c1/pg1": {api.Pending: 1},
			},
		},
		{
			Name:           "plain gpu pod binds to the device-plugin node without a claim",
			DeviceClasses:  []*resourcev1.DeviceClass{gpuClass},
			ResourceSlices: []*resourcev1.ResourceSlice{util.BuildGPUResourceSlice("n1", "gpu.nvidia.com", 8)},
			PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
			Pods:           []*v1.Pod{gpuPod("p1", "", v1.PodPending, "1", "pg1")},
			Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
			Nodes:          []*v1.Node{draOnlyNode("n1"), devicePluginNode("n2", "8")},
			ExpectBindMap:  map[string]string{"c1/p1": "n2"},
			ExpectBindsNum: 1,
			ExpectTaskStatusNums: map[api.JobID]map[api.TaskStatus]int{
				"c1/pg1": {api.Binding: 1},
			},
		},
	}
	for i, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			test.Plugins = plugins
			ssn := test.RegisterSession(draExtendedResourceTiers(false), nil)
			defer test.Close()
			createPods(t, ssn, test.Pods)
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(i); err != nil {
				t.Fatal(err)
			}
			if got := ssn.Nodes["n1"].Allocatable.Get(testGPU); got != 0 {
				t.Errorf("n1 allocatable gpu: want 0, got %v", got)
			}
			if ssn.Nodes["n1"].DRAExtendedResources != nil {
				t.Errorf("n1 DRA extended resources: want none, got %v", ssn.Nodes["n1"].DRAExtendedResources)
			}
			if !ssn.GetCycleState(api.TaskID("c1-p1")).GetSkipFilterPlugins().Has(dynamicresources.Name) {
				t.Errorf("the DRA plugin took up the plain gpu pod; it must skip it with the argument off")
			}
			for _, action := range ssn.KubeClient().(*fake.Clientset).Actions() {
				if action.GetResource().Resource == "resourceclaims" && action.GetVerb() == "create" {
					t.Errorf("unexpected claim create: %v", action)
				}
			}
			assertNoLeakedAllocations(t, ssn, 0)
		})
	}
}
