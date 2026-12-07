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
	"testing"

	v1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	kubefeatures "k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func TestRefreshDRADeviceClassesSnapshot(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRADeviceTaints, true)

	gpuClass := &resourceapi.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu.nvidia.com", ResourceVersion: "1"},
		Spec: resourceapi.DeviceClassSpec{
			Selectors: []resourceapi.DeviceSelector{{
				CEL: &resourceapi.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
			}},
		},
	}

	// Node-a has 4 GPUs (gpu-0..3); gpu-3 is tainted NoSchedule.
	sliceA := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a-gpu", UID: "slice-a", ResourceVersion: "1"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: ptr.To("node-a"),
			Pool:     resourceapi.ResourcePool{Name: "node-a", Generation: 2, ResourceSliceCount: 1},
			Devices: []resourceapi.Device{
				{Name: "gpu-0"},
				{Name: "gpu-1"},
				{Name: "gpu-2"},
				{Name: "gpu-3", Taints: []resourceapi.DeviceTaint{{Key: "unhealthy", Effect: resourceapi.DeviceTaintEffectNoSchedule}}},
			},
		},
	}
	// Stale generation slice for node-a must be ignored.
	staleSliceA := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a-gpu-old", UID: "slice-a-old", ResourceVersion: "1"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: ptr.To("node-a"),
			Pool:     resourceapi.ResourcePool{Name: "node-a", Generation: 1, ResourceSliceCount: 1},
			Devices:  []resourceapi.Device{{Name: "gpu-stale-0"}, {Name: "gpu-stale-1"}},
		},
	}
	// Node-b has an incomplete pool (expects 2 slices, only 1 present) -> 0 usable capacity, Inexact=true.
	sliceB := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "node-b-gpu", UID: "slice-b", ResourceVersion: "1"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: ptr.To("node-b"),
			Pool:     resourceapi.ResourcePool{Name: "node-b", Generation: 1, ResourceSliceCount: 2},
			Devices:  []resourceapi.Device{{Name: "gpu-0"}},
		},
	}

	// Active task on node-a holds claim-active (gpu-0 usable + gpu-3 tainted).
	activeClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-active"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "gpu",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "gpu.nvidia.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           2,
					},
				}},
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-3"},
					},
				},
			},
		},
	}
	// External/orphan claim on node-a holds gpu-1 (no active task on node-a).
	orphanClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-orphan"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "gpu",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "gpu.nvidia.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
					},
				}},
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-1"},
					},
				},
			},
		},
	}
	// AdminAccess claim on gpu-2 must NOT count as ExternalAllocated or inflate task DRAResreq.
	adminClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-admin"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "admin-gpu",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "gpu.nvidia.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
						AdminAccess:     ptr.To(true),
					},
				}},
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "admin-gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-2", AdminAccess: ptr.To(true)},
					},
				},
			},
		},
	}

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(), gpuClass, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, rs := range []*resourceapi.ResourceSlice{sliceA, staleSliceA, sliceB} {
		if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), rs, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, rc := range []*resourceapi.ResourceClaim{activeClaim, orphanClaim, adminClaim} {
		if _, err := client.ResourceV1().ResourceClaims(rc.Namespace).Create(context.Background(), rc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)

	mkNode := func(name string) *v1.Node {
		return util.BuildNode(name, v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("32"),
			v1.ResourceMemory: resource.MustParse("128Gi"),
			v1.ResourcePods:   resource.MustParse("110"),
		}, nil)
	}
	for _, node := range []*v1.Node{mkNode("node-a"), mkNode("node-b")} {
		if err := sc.AddOrUpdateNode(node); err != nil {
			t.Fatal(err)
		}
	}

	activePod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "active-pod", UID: types.UID("uid-active")},
		Spec: v1.PodSpec{
			NodeName: "node-a",
			ResourceClaims: []v1.PodResourceClaim{{
				Name:                      "gpu",
				ResourceClaimTemplateName: ptr.To("gpu-template"),
			}},
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4")},
					Claims:   []v1.ResourceClaim{{Name: "gpu"}},
				},
			}},
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
			ResourceClaimStatuses: []v1.PodResourceClaimStatus{{
				Name:              "gpu",
				ResourceClaimName: ptr.To("claim-active"),
			}},
		},
	}
	adminPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "admin-pod", UID: types.UID("uid-admin")},
		Spec: v1.PodSpec{
			NodeName: "node-a",
			ResourceClaims: []v1.PodResourceClaim{{
				Name:              "admin",
				ResourceClaimName: ptr.To("claim-admin"),
			}},
			Containers: []v1.Container{{
				Name: "debug",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
					Claims:   []v1.ResourceClaim{{Name: "admin"}},
				},
			}},
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
	sc.AddPod(activePod)
	sc.AddPod(adminPod)

	// KEP-5004 DRAExtendedResource stays OFF; Snapshot still populates DRADeviceClasses.
	sc.SetDRAExtendedResourceEnabled(false)
	snapshot := sc.Snapshot()

	nodeA := snapshot.Nodes["node-a"]
	stA := nodeA.DRADeviceClasses["gpu.nvidia.com"]
	if stA.Capacity != 3 || stA.ExternalAllocated != 1 || stA.UnusableByClaim["default/claim-active"] != 1 || stA.Inexact {
		t.Fatalf("node-a DRADeviceClasses[gpu.nvidia.com] = %+v, want Capacity=3 ExternalAllocated=1 UnusableByClaim[default/claim-active]=1 Inexact=false", stA)
	}
	// AdminAccess pod must have 0 DRA GPU demand.
	adminTask := nodeA.Tasks[schedulingapi.PodKey(adminPod)]
	if got := schedulingapi.TaskDRACount(adminTask, "gpu.nvidia.com"); got != 0 {
		t.Fatalf("admin pod TaskDRACount = %d, want 0", got)
	}
	// Allocatable = 3 + 1 unusable = 4; Used = 1 external + 2 activePod = 3; Idle = 1 (gpu-2).
	acctA := nodeA.EffectiveResourceAccounting(schedulingapi.GPUResourceName, "gpu.nvidia.com")
	if acctA.Allocatable != 4000 || acctA.Used != 3000 || acctA.Idle != 1000 {
		t.Fatalf("node-a effective accounting = %+v, want Allocatable=4000 Used=3000 Idle=1000", acctA)
	}
	activeTask := nodeA.Tasks[schedulingapi.PodKey(activePod)]
	if rel := nodeA.EffectiveReleasable(activeTask, schedulingapi.GPUResourceName, "gpu.nvidia.com"); rel != 1000 {
		t.Fatalf("activePod EffectiveReleasable = %v, want 1000 (1 usable GPU)", rel)
	}

	stB := snapshot.Nodes["node-b"].DRADeviceClasses["gpu.nvidia.com"]
	if stB.Capacity != 0 || !stB.Inexact {
		t.Fatalf("node-b DRADeviceClasses[gpu.nvidia.com] = %+v, want Capacity=0 Inexact=true (incomplete pool)", stB)
	}
}

func TestDRADeviceClassesPerDeviceSelectionOverlapAndOpaqueClaims(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)

	// Two overlapping DeviceClasses selecting the same driver on a PerDeviceNodeSelection slice.
	classAll := &resourceapi.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu.nvidia.com", ResourceVersion: "1"},
		Spec: resourceapi.DeviceClassSpec{
			Selectors: []resourceapi.DeviceSelector{{
				CEL: &resourceapi.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
			}},
		},
	}
	classAlias := &resourceapi.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu.fast.nvidia.com", ResourceVersion: "1"},
		Spec: resourceapi.DeviceClassSpec{
			Selectors: []resourceapi.DeviceSelector{{
				CEL: &resourceapi.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
			}},
		},
	}
	perDevSlice := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-per-dev", UID: types.UID("slice-per-dev"), ResourceVersion: "1"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:                 "gpu.nvidia.com",
			PerDeviceNodeSelection: ptr.To(true),
			Pool:                   resourceapi.ResourcePool{Name: "cluster-pool", Generation: 1, ResourceSliceCount: 1},
			Devices: []resourceapi.Device{
				{Name: "gpu-0", NodeName: ptr.To("node-1")},
				{Name: "gpu-1", NodeName: ptr.To("node-1")},
				{Name: "gpu-2", NodeName: ptr.To("node-2")},
			},
		},
	}

	// Claim mixing ExactCount GPU + FirstAvailable NIC (must be marked opaque).
	mixedClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-mixed"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{
					{
						Name: "gpu",
						Exactly: &resourceapi.ExactDeviceRequest{
							DeviceClassName: "gpu.nvidia.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           2,
						},
					},
					{
						Name: "nic",
						FirstAvailable: []resourceapi.DeviceSubRequest{
							{Name: "opt", DeviceClassName: "nic.example.com", AllocationMode: resourceapi.DeviceAllocationModeExactCount, Count: 1},
						},
					},
				},
			},
		},
	}
	// Claim with per-request CEL selector and DeviceConstraint (must be marked opaque).
	constrainedClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-constrained"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "gpu",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "gpu.nvidia.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
						Selectors: []resourceapi.DeviceSelector{{
							CEL: &resourceapi.CELDeviceSelector{Expression: `device.attributes["gpu.nvidia.com"].productName == "H200"`},
						}},
					},
				}},
				Constraints: []resourceapi.DeviceConstraint{{
					Requests:       []string{"gpu"},
					MatchAttribute: ptr.To(resourceapi.FullyQualifiedName("gpu.nvidia.com/pcieRoot")),
				}},
			},
		},
	}

	// Claim mixing ExactCount GPU + AdminAccess NIC (AdminAccess relaxes exclusivity
	// but still constrains placement, so the claim must be marked opaque while
	// keeping GPU demand=2 and NIC demand=0).
	adminMixedClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-admin-mixed"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{
					{
						Name: "gpu",
						Exactly: &resourceapi.ExactDeviceRequest{
							DeviceClassName: "gpu.nvidia.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           2,
						},
					},
					{
						Name: "nic-admin",
						Exactly: &resourceapi.ExactDeviceRequest{
							DeviceClassName: "nic.example.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           1,
							AdminAccess:     ptr.To(true),
						},
					},
				},
			},
		},
	}

	// Direct claim pre-allocated on node-1; created BEFORE informer sync so
	// WaitForCacheSync deterministically observes it without racing watch events.
	directClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-direct-persist"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{{
					Name: "gpu",
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "gpu.nvidia.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
					},
				}},
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "cluster-pool", Device: "gpu-0"},
					},
				},
			},
		},
	}

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	for _, dc := range []*resourceapi.DeviceClass{classAll, classAlias} {
		if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(), dc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), perDevSlice, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, rc := range []*resourceapi.ResourceClaim{mixedClaim, constrainedClaim, adminMixedClaim, directClaim} {
		if _, err := client.ResourceV1().ResourceClaims(rc.Namespace).Create(context.Background(), rc, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)

	for _, name := range []string{"node-1", "node-2"} {
		node := util.BuildNode(name, v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse("32"),
			v1.ResourceMemory: resource.MustParse("128Gi"),
			v1.ResourcePods:   resource.MustParse("110"),
		}, nil)
		if err := sc.AddOrUpdateNode(node); err != nil {
			t.Fatal(err)
		}
	}

	snapshot := sc.Snapshot()
	st1 := snapshot.Nodes["node-1"].DRADeviceClasses["gpu.nvidia.com"]
	if st1.Capacity != 2 || st1.ExternalAllocated != 1 || st1.ExternalByClaim["default/claim-direct-persist"] != 1 || !st1.OverlapsOtherClass {
		t.Fatalf("node-1 DRADeviceClasses[gpu.nvidia.com] = %+v, want Capacity=2 ExternalAllocated=1 ExternalByClaim[default/claim-direct-persist]=1 OverlapsOtherClass=true", st1)
	}
	st2 := snapshot.Nodes["node-2"].DRADeviceClasses["gpu.nvidia.com"]
	if st2.Capacity != 1 || !st2.OverlapsOtherClass {
		t.Fatalf("node-2 DRADeviceClasses[gpu.nvidia.com] = %+v, want Capacity=1 OverlapsOtherClass=true", st2)
	}

	mkTemplatePod := func(name, claimName string) *v1.Pod {
		return &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("uid-" + name)},
			Spec: v1.PodSpec{
				ResourceClaims: []v1.PodResourceClaim{{
					Name:                      "c",
					ResourceClaimTemplateName: ptr.To("tpl"),
				}},
			},
			Status: v1.PodStatus{
				ResourceClaimStatuses: []v1.PodResourceClaimStatus{{
					Name:              "c",
					ResourceClaimName: ptr.To(claimName),
				}},
			},
		}
	}

	tiMixed, err := sc.NewTaskInfo(mkTemplatePod("pod-mixed", "claim-mixed"))
	if err != nil {
		t.Fatalf("NewTaskInfo(mixed): %v", err)
	}
	if !tiMixed.ResourceClaimOpaque["default/claim-mixed"] {
		t.Fatalf("expected mixed ExactCount+FirstAvailable claim to be marked opaque")
	}
	if got := schedulingapi.TaskDRACount(tiMixed, "gpu.nvidia.com"); got != 2 {
		t.Fatalf("mixed claim GPU count = %d, want 2 (scoring still sees ExactCount GPUs)", got)
	}

	tiConstrained, err := sc.NewTaskInfo(mkTemplatePod("pod-constrained", "claim-constrained"))
	if err != nil {
		t.Fatalf("NewTaskInfo(constrained): %v", err)
	}
	if !tiConstrained.ResourceClaimOpaque["default/claim-constrained"] {
		t.Fatalf("expected constrained/selector claim to be marked opaque")
	}

	tiAdminMixed, err := sc.NewTaskInfo(mkTemplatePod("pod-admin-mixed", "claim-admin-mixed"))
	if err != nil {
		t.Fatalf("NewTaskInfo(admin-mixed): %v", err)
	}
	if !tiAdminMixed.ResourceClaimOpaque["default/claim-admin-mixed"] {
		t.Fatalf("expected mixed ExactCount+AdminAccess claim to be marked opaque")
	}
	if got := schedulingapi.TaskDRACount(tiAdminMixed, "gpu.nvidia.com"); got != 2 {
		t.Fatalf("admin-mixed GPU count = %d, want 2", got)
	}
	if got := schedulingapi.TaskDRACount(tiAdminMixed, "nic.example.com"); got != 0 {
		t.Fatalf("admin-mixed AdminAccess NIC count = %d, want 0", got)
	}

	// Adopting the snapshot-external direct claim on node-1 must NOT double-count it!
	directPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "direct-holder", UID: types.UID("uid-direct-holder")},
		Spec: v1.PodSpec{
			NodeName: "node-1",
			ResourceClaims: []v1.PodResourceClaim{{
				Name:              "gpu",
				ResourceClaimName: ptr.To("claim-direct-persist"),
			}},
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
	directTask, err := sc.NewTaskInfo(directPod)
	if err != nil {
		t.Fatalf("NewTaskInfo(direct-holder): %v", err)
	}
	directTask.Status = schedulingapi.Allocated
	directTask.NodeName = ""
	n1Adopted := snapshot.Nodes["node-1"].Clone()
	if err := n1Adopted.AddTask(directTask); err != nil {
		t.Fatalf("AddTask(direct-holder): %v", err)
	}
	acctAdopted := n1Adopted.EffectiveResourceAccounting(schedulingapi.GPUResourceName, "gpu.nvidia.com")
	if acctAdopted.Used != 1000 || acctAdopted.Idle != 1000 {
		t.Fatalf("node-1 after adopting snapshot-external direct claim = %+v, want Used=1000 Idle=1000", acctAdopted)
	}

	// Adding the holder to the cache and taking a fresh snapshot moves it to PersistentByClaim,
	// and removing it from a clone keeps Used=1000 Idle=1000.
	sc.AddPod(directPod)
	snap2 := sc.Snapshot()
	n1 := snap2.Nodes["node-1"]
	if got := n1.DRADeviceClasses["gpu.nvidia.com"].PersistentByClaim["default/claim-direct-persist"]; got != 1 {
		t.Fatalf("PersistentByClaim[default/claim-direct-persist] = %d, want 1", got)
	}
	n1Clone := n1.Clone()
	n1Clone.RemoveTask(n1.Tasks[schedulingapi.PodKey(directPod)])
	acctAfter := n1Clone.EffectiveResourceAccounting(schedulingapi.GPUResourceName, "gpu.nvidia.com")
	if acctAfter.Used != 1000 || acctAfter.Idle != 1000 {
		t.Fatalf("node-1 after RemoveTask(direct-holder) = %+v, want Used=1000 Idle=1000", acctAfter)
	}
}

func TestMixedExactAndFirstAvailableClaimPreservesOccupiedGPUs(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)

	gpuClass := &resourceapi.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu.nvidia.com"},
		Spec: resourceapi.DeviceClassSpec{
			Selectors: []resourceapi.DeviceSelector{{
				CEL: &resourceapi.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
			}},
		},
	}
	slice := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1-gpu"},
		Spec: resourceapi.ResourceSliceSpec{
			NodeName: ptr.To("node-1"),
			Driver:   "gpu.nvidia.com",
			Pool:     resourceapi.ResourcePool{Name: "node-1", Generation: 1, ResourceSliceCount: 1},
			Devices:  []resourceapi.Device{{Name: "gpu-0"}, {Name: "gpu-1"}},
		},
	}
	// Single claim with BOTH an ExactCount request (gpu-0) and a FirstAvailable
	// fallback request (gpu-1) allocated on node-1.
	mixedClaim := &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-mixed-gpu"},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{
					{
						Name: "exact-gpu",
						Exactly: &resourceapi.ExactDeviceRequest{
							DeviceClassName: "gpu.nvidia.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           1,
						},
					},
					{
						Name: "fallback-gpu",
						FirstAvailable: []resourceapi.DeviceSubRequest{{
							Name:            "sub-0",
							DeviceClassName: "gpu.nvidia.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           1,
						}},
					},
				},
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{
						{Request: "exact-gpu", Driver: "gpu.nvidia.com", Pool: "node-1", Device: "gpu-0"},
						{Request: "fallback-gpu/sub-0", Driver: "gpu.nvidia.com", Pool: "node-1", Device: "gpu-1"},
					},
				},
			},
		},
	}

	sc := NewCustomMockSchedulerCache("test", nil, nil, nil, nil, nil)
	client := sc.Client()
	if _, err := client.ResourceV1().DeviceClasses().Create(context.Background(), gpuClass, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResourceV1().ResourceSlices().Create(context.Background(), slice, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ResourceV1().ResourceClaims(mixedClaim.Namespace).Create(context.Background(), mixedClaim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	sc.Run(stop)
	sc.WaitForCacheSync(stop)
	node := util.BuildNode("node-1", v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("32"),
		v1.ResourceMemory: resource.MustParse("128Gi"),
		v1.ResourcePods:   resource.MustParse("110"),
	}, nil)
	if err := sc.AddOrUpdateNode(node); err != nil {
		t.Fatal(err)
	}

	// Case A: Claim unattached at snapshot time -> ExternalAllocated=2, only the
	// 1 ExactCount device is adoptable under ExternalByClaim; binding a pod keeps
	// both GPUs occupied (Used=2, Idle=0).
	snapUnattached := sc.Snapshot()
	stUnattached := snapUnattached.Nodes["node-1"].DRADeviceClasses["gpu.nvidia.com"]
	if stUnattached.Capacity != 2 || stUnattached.ExternalAllocated != 2 || stUnattached.ExternalByClaim["default/claim-mixed-gpu"] != 1 {
		t.Fatalf("unattached mixed claim state = %+v, want Capacity=2 ExternalAllocated=2 ExternalByClaim=1", stUnattached)
	}
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "mixed-holder", UID: "uid-mixed-holder"},
		Spec: v1.PodSpec{
			NodeName:       "node-1",
			ResourceClaims: []v1.PodResourceClaim{{Name: "accel", ResourceClaimName: ptr.To("claim-mixed-gpu")}},
			Containers: []v1.Container{{
				Name:  "c",
				Image: "img",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")},
					Claims:   []v1.ResourceClaim{{Name: "accel"}},
				},
			}},
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}
	ti, err := sc.NewTaskInfo(pod)
	if err != nil {
		t.Fatalf("NewTaskInfo(mixed-holder): %v", err)
	}
	ti.Status = schedulingapi.Allocated
	ti.NodeName = ""
	nAdopted := snapUnattached.Nodes["node-1"].Clone()
	if err := nAdopted.AddTask(ti); err != nil {
		t.Fatalf("AddTask(mixed-holder): %v", err)
	}
	if _, used, idle, _, _ := nAdopted.EffectiveDRAClassAccounting("gpu.nvidia.com"); used != 2 || idle != 0 {
		t.Fatalf("after adopting unattached mixed claim: used=%d idle=%d, want used=2 idle=0", used, idle)
	}

	// Case B: Holder already running on node-1 at snapshot time -> ExactCount GPU
	// is accounted by the task, FirstAvailable GPU stays non-adoptable external
	// (ExternalAllocated=1, ExternalByClaim=0), so both GPUs remain occupied.
	sc.AddPod(pod)
	snapRunning := sc.Snapshot()
	nRunning := snapRunning.Nodes["node-1"]
	stRunning := nRunning.DRADeviceClasses["gpu.nvidia.com"]
	if stRunning.ExternalAllocated != 1 || stRunning.ExternalByClaim["default/claim-mixed-gpu"] != 0 {
		t.Fatalf("running mixed claim state = %+v, want ExternalAllocated=1 ExternalByClaim=0", stRunning)
	}
	if _, used, idle, _, _ := nRunning.EffectiveDRAClassAccounting("gpu.nvidia.com"); used != 2 || idle != 0 {
		t.Fatalf("running mixed claim accounting: used=%d idle=%d, want used=2 idle=0", used, idle)
	}
}
