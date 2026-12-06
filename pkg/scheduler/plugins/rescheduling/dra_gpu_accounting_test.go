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

package rescheduling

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
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	"volcano.sh/apis/pkg/apis/scheduling"
	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/api/evictioncost"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// The tests in this file run gpuFragmentation and capacityUpgrade against
// nodes serving GPUs via explicit DRA ResourceClaims (DeviceClass
// gpu.nvidia.com without extendedResourceName; KEP-5004 DRAExtendedResourceEnable
// is off), both pure-DRA and mixed with legacy nvidia.com/gpu nodes.

const nicClass = "nic.example.com"

type explicitDRAWorld struct {
	nodes      []*v1.Node
	pods       []*v1.Pod
	groups     []*schedulingv1beta1.PodGroup
	claims     []*resourcev1.ResourceClaim
	slices     []*resourcev1.ResourceSlice
	classes    []*resourcev1.DeviceClass
	gpuDevices map[string]int
	nicDevices map[string]int
}

func newExplicitDRAWorld() *explicitDRAWorld {
	return &explicitDRAWorld{
		classes: []*resourcev1.DeviceClass{
			{
				ObjectMeta: metav1.ObjectMeta{Name: api.DefaultGPUDRADeviceClass, ResourceVersion: "1"},
				Spec: resourcev1.DeviceClassSpec{
					Selectors: []resourcev1.DeviceSelector{{
						CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == "gpu.nvidia.com"`},
					}},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: nicClass, ResourceVersion: "1"},
				Spec: resourcev1.DeviceClassSpec{
					Selectors: []resourcev1.DeviceSelector{{
						CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == "nic.example.com"`},
					}},
				},
			},
		},
		gpuDevices: map[string]int{},
		nicDevices: map[string]int{},
	}
}

func (w *explicitDRAWorld) draNode(name string, gpus, nics int, labels map[string]string) {
	w.nodes = append(w.nodes, util.BuildNode(name, v1.ResourceList{
		"cpu":    *apiResource("64"),
		"memory": *apiResource("512Gi"),
		"pods":   *apiResource("110"),
	}, labels))
	if gpus > 0 {
		w.slices = append(w.slices, util.BuildGPUResourceSlice(name, api.DefaultGPUDRADeviceClass, gpus))
	}
	if nics > 0 {
		w.slices = append(w.slices, util.BuildGPUResourceSlice(name, nicClass, nics))
	}
}

func (w *explicitDRAWorld) legacyNode(name string, gpus int, labels map[string]string) {
	w.nodes = append(w.nodes, util.BuildNode(name, v1.ResourceList{
		"cpu":               *apiResource("64"),
		"memory":            *apiResource("512Gi"),
		"pods":              *apiResource("110"),
		api.GPUResourceName: *apiResource(fmt.Sprintf("%d", gpus)),
	}, labels))
}

func (w *explicitDRAWorld) addDRAPod(name, nodeName string, gpus, nics int, priority int32, started time.Time, directClaim bool, labels map[string]string) *v1.Pod {
	p := priority
	t0 := metav1.NewTime(started)
	claimName := name + "-accel"
	podClaim := v1.PodResourceClaim{Name: "accel"}
	if directClaim {
		podClaim.ResourceClaimName = ptr.To(claimName)
	} else {
		podClaim.ResourceClaimTemplateName = ptr.To("accel-template")
	}
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID("uid-" + name),
			Labels:    labels,
			Annotations: map[string]string{
				schedulingv1beta1.KubeGroupNameAnnotationKey: "pg-" + name,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "rs-" + name,
				UID:        types.UID("rs-uid-" + name),
				Controller: ptr.To(true),
			}},
		},
		Spec: v1.PodSpec{
			NodeName:       nodeName,
			Priority:       &p,
			ResourceClaims: []v1.PodResourceClaim{podClaim},
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU:    *apiResource("4"),
						v1.ResourceMemory: *apiResource("16Gi"),
					},
					Claims: []v1.ResourceClaim{{Name: "accel"}},
				},
			}},
		},
		Status: v1.PodStatus{
			Phase:     v1.PodRunning,
			StartTime: &t0,
			ResourceClaimStatuses: []v1.PodResourceClaimStatus{{
				Name:              "accel",
				ResourceClaimName: ptr.To(claimName),
			}},
		},
	}
	if nodeName == "" {
		pod.Status.Phase = v1.PodPending
		pod.Status.StartTime = nil
	}

	requests := []resourcev1.DeviceRequest{}
	var results []resourcev1.DeviceRequestAllocationResult
	if gpus > 0 {
		requests = append(requests, resourcev1.DeviceRequest{
			Name: "gpu",
			Exactly: &resourcev1.ExactDeviceRequest{
				DeviceClassName: api.DefaultGPUDRADeviceClass,
				AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
				Count:           int64(gpus),
			},
		})
		if nodeName != "" {
			for i := 0; i < gpus; i++ {
				results = append(results, resourcev1.DeviceRequestAllocationResult{
					Request: "gpu",
					Driver:  api.DefaultGPUDRADeviceClass,
					Pool:    nodeName,
					Device:  fmt.Sprintf("gpu-%d", w.gpuDevices[nodeName]),
				})
				w.gpuDevices[nodeName]++
			}
		}
	}
	if nics > 0 {
		requests = append(requests, resourcev1.DeviceRequest{
			Name: "nic",
			Exactly: &resourcev1.ExactDeviceRequest{
				DeviceClassName: nicClass,
				AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
				Count:           int64(nics),
			},
		})
		if nodeName != "" {
			for i := 0; i < nics; i++ {
				results = append(results, resourcev1.DeviceRequestAllocationResult{
					Request: "nic",
					Driver:  nicClass,
					Pool:    nodeName,
					Device:  fmt.Sprintf("gpu-%d", w.nicDevices[nodeName]),
				})
				w.nicDevices[nodeName]++
			}
		}
	}

	claim := &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: claimName},
		Spec: resourcev1.ResourceClaimSpec{
			Devices: resourcev1.DeviceClaim{Requests: requests},
		},
	}
	if nodeName != "" {
		claim.Status.Allocation = &resourcev1.AllocationResult{
			Devices: resourcev1.DeviceAllocationResult{Results: results},
		}
	}
	w.claims = append(w.claims, claim)
	w.pods = append(w.pods, pod)
	phase := schedulingv1beta1.PodGroupRunning
	if nodeName == "" {
		phase = schedulingv1beta1.PodGroupInqueue
	}
	w.groups = append(w.groups, util.BuildPodGroup("pg-"+name, "default", "default", 1, nil, phase))
	return pod
}

func (w *explicitDRAWorld) addLegacyPod(name, nodeName string, gpus int, priority int32, started time.Time, labels map[string]string) *v1.Pod {
	p := priority
	t0 := metav1.NewTime(started)
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID("uid-" + name),
			Labels:    labels,
			Annotations: map[string]string{
				schedulingv1beta1.KubeGroupNameAnnotationKey: "pg-" + name,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "rs-" + name,
				UID:        types.UID("rs-uid-" + name),
				Controller: ptr.To(true),
			}},
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Priority: &p,
			Containers: []v1.Container{{
				Name: "work",
				Resources: v1.ResourceRequirements{
					Requests: v1.ResourceList{
						v1.ResourceCPU:      *apiResource("4"),
						v1.ResourceMemory:   *apiResource("16Gi"),
						api.GPUResourceName: *apiResource(fmt.Sprintf("%d", gpus)),
					},
				},
			}},
		},
		Status: v1.PodStatus{
			Phase:     v1.PodRunning,
			StartTime: &t0,
		},
	}
	w.pods = append(w.pods, pod)
	w.groups = append(w.groups, util.BuildPodGroup("pg-"+name, "default", "default", 1, nil, schedulingv1beta1.PodGroupRunning))
	return pod
}

func (w *explicitDRAWorld) open(t *testing.T) *framework.Session {
	t.Helper()
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	trueValue := true
	test := &uthelper.TestCommonStruct{
		Plugins:        map[string]framework.PluginBuilder{predicates.PluginName: predicates.New},
		Nodes:          w.nodes,
		Pods:           w.pods,
		PodGroups:      w.groups,
		Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("default", 1, nil)},
		DeviceClasses:  w.classes,
		ResourceSlices: w.slices,
		ResourceClaims: w.claims,
	}
	ssn := test.RegisterSession([]conf.Tier{{Plugins: []conf.PluginOption{{
		Name:             predicates.PluginName,
		EnabledPredicate: &trueValue,
		Arguments: framework.Arguments{
			predicates.DynamicResourceAllocationEnable: true,
			predicates.DRAExtendedResourceEnable:       false,
		},
	}}}}, nil)
	t.Cleanup(test.Close)
	for _, node := range w.nodes {
		if _, err := ssn.KubeClient().CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node %s: %v", node.Name, err)
		}
	}
	for _, pg := range w.groups {
		if _, err := ssn.VCClient().SchedulingV1beta1().PodGroups(pg.Namespace).Create(context.Background(), pg, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create podgroup %s: %v", pg.Name, err)
		}
	}
	Session = ssn
	t.Cleanup(func() {
		Session = nil
		sessionCapacityUpgrade = nil
	})
	return ssn
}

func livePredicate(ssn *framework.Session) func(*api.TaskInfo, *api.NodeInfo) error {
	probes := map[types.UID]*api.TaskInfo{}
	preFailed := map[types.UID]error{}
	return func(task *api.TaskInfo, node *api.NodeInfo) error {
		uid := task.Pod.UID
		if err, ok := preFailed[uid]; ok {
			return err
		}
		probe, ok := probes[uid]
		if !ok {
			probe = probeTask(task)
			if err := ssn.PrePredicateFn(probe); err != nil {
				preFailed[uid] = err
				return err
			}
			probes[uid] = probe
		}
		return ssn.PredicateFn(probe, node)
	}
}

func TestGpuFragmentationDrainsExplicitDRANodes(t *testing.T) {
	now := time.Now()
	w := newExplicitDRAWorld()
	pool := map[string]string{"karpenter.sh/nodepool": "gpu-pool"}
	w.draNode("dra-src", 8, 0, pool)
	w.draNode("dra-dst", 8, 0, pool)

	// dra-src holds 1/8 GPUs (movable); dra-dst holds 6/8 GPUs -> dra-src drains onto dra-dst.
	w.addDRAPod("src-pod", "dra-src", 1, 0, -6, now.Add(-10*time.Minute), false, nil)
	w.addDRAPod("dst-pod", "dra-dst", 6, 0, -2, now.Add(-10*time.Minute), false, nil)

	ssn := w.open(t)
	// Confirm explicit-claim nodes keep scalar Allocatable["nvidia.com/gpu"] == 0.
	if got := ssn.Nodes["dra-src"].Allocatable.Get(api.GPUResourceName); got != 0 {
		t.Fatalf("expected scalar nvidia.com/gpu=0 on explicit DRA node, got %v", got)
	}

	conf := newGpuFragmentationConf()
	conf.DryRun = false
	drains := planGpuFragmentationDrains(ssn.Nodes, ssn.Jobs, runningByUID(ssn), conf, newCapacityUpgradeIndex(), now, livePredicate(ssn))
	if len(drains) != 1 || drains[0].source != "dra-src" || len(drains[0].moves) != 1 || drains[0].moves[0].destination != "dra-dst" {
		t.Fatalf("unexpected DRA drains: %+v", drains)
	}
	if drains[0].gain != 1000 {
		t.Fatalf("drain gain = %v, want 1000 (1 DRA GPU)", drains[0].gain)
	}

	// Drained-node penalty applies to DRA replacement pods.
	ssn.Nodes["dra-src"].Node.Annotations = map[string]string{drainSourceAnnotation: now.UTC().Format(time.RFC3339)}
	penaltyFn := gpuFragmentationNodeOrderFn(conf)
	score, err := penaltyFn(runningTasks(ssn)["src-pod"], ssn.Nodes["dra-src"])
	if err != nil || score != -drainedNodePenalty {
		t.Fatalf("gpuFragmentationNodeOrderFn on DRA pod = (%v, %v), want (%v, nil)", score, err, -drainedNodePenalty)
	}
}

func TestGpuFragmentationMixedClusterIsolationAndMultiClassAndGuards(t *testing.T) {
	now := time.Now()
	w := newExplicitDRAWorld()
	pool := map[string]string{"karpenter.sh/nodepool": "mixed"}

	// Legacy fuller node (6/8) + DRA emptier node (2/8): DRA victim MUST NOT move to legacy node.
	w.legacyNode("legacy-dst", 8, pool)
	w.draNode("dra-src", 8, 1, pool)
	// DRA node without NICs: multi-class GPU+NIC pod MUST NOT move there.
	w.draNode("dra-no-nic", 8, 0, pool)
	// DRA node with direct (non-template) claim pod: MUST NOT drain.
	w.draNode("dra-pinned", 8, 0, pool)

	w.addLegacyPod("leg-run", "legacy-dst", 6, -2, now.Add(-10*time.Minute), nil)
	w.addDRAPod("dra-gpu-nic", "dra-src", 2, 1, -6, now.Add(-10*time.Minute), false, nil)
	w.addDRAPod("dra-no-nic-run", "dra-no-nic", 4, 0, -2, now.Add(-10*time.Minute), false, nil)
	w.addDRAPod("dra-direct", "dra-pinned", 1, 0, -6, now.Add(-10*time.Minute), true, nil)

	ssn := w.open(t)
	conf := newGpuFragmentationConf()
	conf.DryRun = false
	conf.CrossPool = true
	drains := planGpuFragmentationDrains(ssn.Nodes, ssn.Jobs, runningByUID(ssn), conf, newCapacityUpgradeIndex(), now, livePredicate(ssn))
	if len(drains) != 0 {
		t.Fatalf("expected 0 drains (legacy mismatch, missing NIC class, direct claim guard), got %+v", drains)
	}

	// Now verify eviction-cost gate prices DRA drains accurately per GPU freed.
	w2 := newExplicitDRAWorld()
	w2.draNode("dra-a", 8, 0, pool)
	w2.draNode("dra-b", 8, 0, pool)
	w2.addDRAPod("expensive-dra", "dra-a", 2, 0, -6, now.Add(-2*time.Hour), false, nil)
	w2.addDRAPod("filler-dra", "dra-b", 4, 0, -2, now.Add(-10*time.Minute), false, nil)
	ssn2 := w2.open(t)
	conf2 := newGpuFragmentationConf()
	conf2.DryRun = false
	conf2.MaxEvictionCostGpuSecondsPerGpu = 600 // 2h run >> 600s/GPU cap
	conf2.EvictionCost.GateUnannounced = true
	drains2 := planGpuFragmentationDrains(ssn2.Nodes, ssn2.Jobs, runningByUID(ssn2), conf2, newCapacityUpgradeIndex(), now, livePredicate(ssn2))
	if len(drains2) != 0 {
		t.Fatalf("expected eviction-cost cap to block expensive 2h DRA drain, got %+v", drains2)
	}
}

func TestCapacityUpgradeExplicitDRAPodsHoldsAndDemand(t *testing.T) {
	now := time.Now()
	w := newExplicitDRAWorld()
	w.draNode("reserved-dra", 8, 0, map[string]string{
		"karpenter.sh/capacity-type":  "reserved",
		"topology.kubernetes.io/zone": "us-west-2a",
	})
	w.legacyNode("reserved-legacy", 8, map[string]string{
		"karpenter.sh/capacity-type":  "reserved",
		"topology.kubernetes.io/zone": "us-west-2a",
	})
	w.draNode("spot-dra", 8, 0, map[string]string{
		"karpenter.sh/capacity-type":  "spot",
		"topology.kubernetes.io/zone": "us-west-2a",
	})

	idLabels := map[string]string{"app": "trainer"}
	// Reserved DRA node has 6 GPUs used by a displaceable priority -9 pod and 2 idle.
	w.addDRAPod("filler-dra", "reserved-dra", 6, 0, -9, now.Add(-1*time.Hour), false, map[string]string{"app": "filler"})
	// Spot DRA pod needs 4 GPUs (fits reserved-dra only by displacing filler-dra; must NOT pick reserved-legacy).
	w.addDRAPod("mover-dra", "spot-dra", 4, 0, -4, now.Add(-30*time.Minute), false, idLabels)

	ssn := w.open(t)
	conf := newCapacityUpgradeConf()
	conf.DryRun = false
	conf.IdentityLabels = "app"
	maxDisplaced := int32(-9)
	conf.MaxDisplacedPriority = &maxDisplaced

	idx := indexCapacityUpgrade(ssn.Nodes)
	plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), conf, idx, now, sessionPredicate(), nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 DRA capacityUpgrade plan, got %d (%+v)", len(plans), plans)
	}
	if plans[0].nodes["reserved-dra"] != 4 || plans[0].target != "reserved" || plans[0].gpus != 4 {
		t.Fatalf("unexpected DRA upgrade plan: %+v", plans[0])
	}
	if len(plans[0].displaced["reserved-dra"]) != 1 || plans[0].displaced["reserved-dra"][0].Name != "filler-dra" {
		t.Fatalf("expected filler-dra displaced on reserved-dra, got %+v", plans[0].displaced)
	}

	// Verify holds predicate blocks a non-claimant DRA pod and lets the DRA successor claim the hold.
	if err := startCapacityUpgradeMove(plans[0], idx, conf, sessionStore{}); err != nil {
		t.Fatalf("startCapacityUpgradeMove: %v", err)
	}
	predFn := capacityUpgradePredicateFnWithDRA(idx, api.GPUResourceName, api.DefaultGPUDRADeviceClass)
	orderFn := capacityUpgradeNodeOrderFnWithDRA(idx, api.GPUResourceName, api.DefaultGPUDRADeviceClass)

	bystander := api.NewTaskInfo(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "bystander", Labels: map[string]string{"app": "other"}},
	})
	bystander.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 2}}
	if err := predFn(bystander, ssn.Nodes["reserved-dra"]); err == nil {
		t.Fatalf("expected hold predicate to reject non-claimant DRA pod on held reserved-dra")
	}

	successor := api.NewTaskInfo(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "successor", Labels: idLabels},
	})
	successor.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 4}}
	if err := predFn(successor, ssn.Nodes["reserved-dra"]); err != nil {
		t.Fatalf("expected hold predicate to admit DRA successor, got: %v", err)
	}
	if score, err := orderFn(successor, ssn.Nodes["reserved-dra"]); err != nil || score != heldNodePreference {
		t.Fatalf("expected DRA successor hold nodeOrder score %v, got (%v, %v)", heldNodePreference, score, err)
	}

	// Verify evictioncost gate prices DRA capacityUpgrade moves (> 0 GPU-seconds).
	book := evictioncost.NewBook(ssn.Jobs, api.GPUResourceName, evictioncost.DefaultDefaults(), now)
	if cost := book.Cost(runningTasks(ssn)["mover-dra"]); cost <= 0 {
		t.Fatalf("expected positive eviction cost for DRA mover, got %v", cost)
	}

	// Verify pending high-priority DRA demand protects idle reserved-dra from a lower-priority mover.
	w3 := newExplicitDRAWorld()
	w3.draNode("reserved-dra", 8, 0, map[string]string{"karpenter.sh/capacity-type": "reserved"})
	w3.draNode("spot-dra", 8, 0, map[string]string{"karpenter.sh/capacity-type": "spot"})
	w3.addDRAPod("low-mover", "spot-dra", 4, 0, -6, now.Add(-30*time.Minute), false, idLabels)
	w3.addDRAPod("high-pending", "", 8, 0, -2, now, false, map[string]string{"app": "urgent"})
	ssn3 := w3.open(t)
	ssn3.Jobs[api.JobID("default/pg-high-pending")].Priority = -2
	ssn3.Jobs[api.JobID("default/pg-low-mover")].Priority = -6
	demand := newUpgradeDemandWithDRA(ssn3.Jobs, api.GPUResourceName, api.DefaultGPUDRADeviceClass, nil, nil, sessionPredicate())
	idx3 := indexCapacityUpgrade(ssn3.Nodes)
	conf3 := newCapacityUpgradeConf()
	conf3.DryRun = false
	conf3.IdentityLabels = "app"
	plans3 := planCapacityUpgrades(ssn3.Nodes, ssn3.Jobs, runningByUID(ssn3), conf3, idx3, now, sessionPredicate(), demand)
	if len(plans3) != 0 {
		t.Fatalf("expected pending high-priority DRA demand to block low-priority DRA upgrade, got %+v", plans3)
	}
}

func TestDRAReschedulingSafetyGuards(t *testing.T) {
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)

	t.Run("opaque_selector_or_mixed_claim_not_moved", func(t *testing.T) {
		build := func(mutateClaim func(*resourcev1.ResourceClaim)) *framework.Session {
			w := newExplicitDRAWorld()
			pool := map[string]string{"karpenter.sh/nodepool": "pool-a"}
			w.draNode("fuller", 8, 0, pool)
			w.draNode("sparse", 8, 0, pool)
			w.addDRAPod("anchor", "fuller", 5, 0, -6, now.Add(-30*time.Minute), false, nil)
			w.addDRAPod("mixed-claim-pod", "sparse", 2, 0, -6, now.Add(-30*time.Minute), false, nil)
			if mutateClaim != nil {
				found := false
				for _, obj := range w.claims {
					if obj.Name == "mixed-claim-pod-accel" {
						mutateClaim(obj)
						found = true
					}
				}
				if !found {
					t.Fatalf("test fixture bug: claim mixed-claim-pod-accel not found")
				}
			}
			return w.open(t)
		}

		// Positive control: without an opaque request, sparse drains cleanly onto fuller.
		ssnCtrl := build(nil)
		conf := newGpuFragmentationConf()
		conf.DryRun = false
		if plans := planGpuFragmentationDrains(ssnCtrl.Nodes, ssnCtrl.Jobs, runningByUID(ssnCtrl), conf, newCapacityUpgradeIndex(), now, nil); len(plans) != 1 {
			t.Fatalf("control expected 1 drain plan for unconstrained template pod, got %+v", plans)
		}

		// Negative case 1: adding a FirstAvailable NIC request marks the claim opaque and blocks drain.
		ssnFirstAvail := build(func(c *resourcev1.ResourceClaim) {
			c.Spec.Devices.Requests = append(c.Spec.Devices.Requests, resourcev1.DeviceRequest{
				Name: "nic",
				FirstAvailable: []resourcev1.DeviceSubRequest{
					{Name: "opt", DeviceClassName: "nic.example.com", AllocationMode: resourcev1.DeviceAllocationModeExactCount, Count: 1},
				},
			})
		})
		var opaqueTask *api.TaskInfo
		for _, ti := range ssnFirstAvail.Nodes["sparse"].Tasks {
			if ti.Name == "mixed-claim-pod" {
				opaqueTask = ti
			}
		}
		if opaqueTask == nil || !opaqueTask.ResourceClaimOpaque["default/mixed-claim-pod-accel"] {
			t.Fatalf("expected mixed-claim-pod-accel to be marked ResourceClaimOpaque, got task=%+v", opaqueTask)
		}
		if plans := planGpuFragmentationDrains(ssnFirstAvail.Nodes, ssnFirstAvail.Jobs, runningByUID(ssnFirstAvail), conf, newCapacityUpgradeIndex(), now, nil); len(plans) != 0 {
			t.Fatalf("expected opaque mixed ExactCount+FirstAvailable claim not to be drained, got %+v", plans)
		}

		// Negative case 2: adding an AdminAccess NIC request marks the claim opaque and blocks drain.
		ssnAdmin := build(func(c *resourcev1.ResourceClaim) {
			c.Spec.Devices.Requests = append(c.Spec.Devices.Requests, resourcev1.DeviceRequest{
				Name: "nic-admin",
				Exactly: &resourcev1.ExactDeviceRequest{
					DeviceClassName: "nic.example.com",
					AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
					Count:           1,
					AdminAccess:     ptr.To(true),
				},
			})
		})
		if plans := planGpuFragmentationDrains(ssnAdmin.Nodes, ssnAdmin.Jobs, runningByUID(ssnAdmin), conf, newCapacityUpgradeIndex(), now, nil); len(plans) != 0 {
			t.Fatalf("expected opaque mixed ExactCount+AdminAccess claim not to be drained, got %+v", plans)
		}
	})

	t.Run("overlapping_device_classes_fail_closed_for_sequential_and_multi_class", func(t *testing.T) {
		node := api.NewNodeInfo(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "overlap-node"}})
		node.SetDRADeviceClasses(api.DRADeviceClasses{
			"nic.class-x":  {Capacity: 1, OverlapsOtherClass: true},
			"nic.class-y":  {Capacity: 1, OverlapsOtherClass: true},
			"gpu.disjoint": {Capacity: 4, OverlapsOtherClass: false},
		})
		idle := map[string]int64{"nic.class-x": 1, "nic.class-y": 1, "gpu.disjoint": 4}
		// Disjoint class still fits normally.
		if !draFitsNode(node, map[string]*api.DRAResource{"gpu.disjoint": {Count: 2}}, idle) {
			t.Fatalf("disjoint DeviceClass request should fit")
		}
		// Any request touching an overlapping class fails closed so two sequential
		// single-class pods (X=1 then Y=1) cannot spend one shared physical device twice.
		if draFitsNode(node, map[string]*api.DRAResource{"nic.class-x": {Count: 1}}, idle) {
			t.Fatalf("single-class request against overlapping class X must fail closed")
		}
		if draFitsNode(node, map[string]*api.DRAResource{"nic.class-y": {Count: 1}}, idle) {
			t.Fatalf("single-class request against overlapping class Y must fail closed")
		}
	})

	t.Run("direct_claim_pod_not_displaced_by_capacity_upgrade", func(t *testing.T) {
		w := newExplicitDRAWorld()
		w.draNode("reserved-dra", 8, 0, map[string]string{"karpenter.sh/capacity-type": "reserved"})
		w.draNode("spot-dra", 8, 0, map[string]string{"karpenter.sh/capacity-type": "spot"})
		// 6 GPUs owned by a direct ResourceClaimName low-priority pod -> persistent across eviction!
		w.addDRAPod("direct-filler", "reserved-dra", 6, 0, -10, now.Add(-30*time.Minute), true, nil)
		w.addDRAPod("mover", "spot-dra", 4, 0, -4, now.Add(-30*time.Minute), false, map[string]string{"app": "train"})
		ssn := w.open(t)
		conf := newCapacityUpgradeConf()
		conf.DryRun = false
		conf.IdentityLabels = "app"
		maxDisplaced := int32(-9)
		conf.MaxDisplacedPriority = &maxDisplaced
		idx := indexCapacityUpgrade(ssn.Nodes)
		if plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), conf, idx, now, sessionPredicate(), nil); len(plans) != 0 {
			t.Fatalf("expected direct-claim low-priority pod not to be displaced, got %+v", plans)
		}
	})

	t.Run("kep5004_alias_ledger_prevents_cross_mode_and_single_pod_double_booking", func(t *testing.T) {
		// KEP-5004 target has 8 physical GPUs (4 used -> 4 idle in BOTH scalar and DRA views).
		target := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "kep-target", Labels: map[string]string{"pool": "k"}},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("64"), v1.ResourceMemory: resource.MustParse("256Gi"), v1.ResourcePods: resource.MustParse("110")},
				Capacity:    v1.ResourceList{v1.ResourceCPU: resource.MustParse("64"), v1.ResourceMemory: resource.MustParse("256Gi"), v1.ResourcePods: resource.MustParse("110")},
			},
		})
		target.SetDRAExtendedResources(api.DRAExtendedResources{
			api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 4},
		})
		target.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 8, ExternalAllocated: 4},
		})

		// Single pod requesting BOTH 3 scalar GPUs AND 3 explicit DRA GPUs needs 6 physical GPUs (> 4 idle)!
		mixedNeed := api.NewResource(v1.ResourceList{api.GPUResourceName: resource.MustParse("3")})
		mixedDRA := map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 3}}
		if resourcesFitNode(target, mixedNeed, mixedDRA, target.Idle.Clone(), nodeDRAIdle(target), api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("single pod requesting 3 scalar + 3 explicit DRA GPUs must NOT fit into 4 aliased physical GPUs")
		}

		// Two sequential pods (3 explicit DRA, then 3 scalar) also must NOT both fit.
		ledger := newDrainLedger([]*api.NodeInfo{target}, newCapacityUpgradeIndex(), api.GPUResourceName, api.DefaultGPUDRADeviceClass)
		draVictim := api.NewTaskInfo(&v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "v-dra", UID: "u-dra"}})
		draVictim.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 3}}
		ledger.commit("src-dra", []gpuFragmentationMove{{victim: draVictim, destination: "kep-target"}}, api.GPUResourceName, api.DefaultGPUDRADeviceClass)
		if got := ledger.idle["kep-target"].Get(api.GPUResourceName); got != 1000 {
			t.Fatalf("KEP-5004 scalar idle after 3 DRA commit = %v, want 1000", got)
		}
		if got := ledger.draIdle["kep-target"][api.DefaultGPUDRADeviceClass]; got != 1 {
			t.Fatalf("KEP-5004 DRA idle after 3 DRA commit = %d, want 1", got)
		}
		if resourcesFitNode(target, mixedNeed, nil, ledger.idle["kep-target"], ledger.draIdle["kep-target"], api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("KEP-5004 scalar need (3) must NOT fit into 1 remaining physical GPU")
		}

		// Hold deduction on a KEP-5004 node must decrement BOTH scalar and DRA idle.
		holdIdx := &capacityUpgradeIndex{holds: map[string][]capacityHold{
			"kep-target": {{Move: "m1", Group: "g1", Gpus: 3, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 3}, Nodes: []string{"kep-target"}, Movers: []string{"u1"}}},
		}}
		holdIdle := target.Idle.Clone()
		holdDRA := nodeDRAIdle(target)
		subtractHoldFromIdle(target, holdIdle, holdDRA, holdIdx, api.GPUResourceName, api.DefaultGPUDRADeviceClass)
		if holdIdle.Get(api.GPUResourceName) != 1000 || holdDRA[api.DefaultGPUDRADeviceClass] != 1 {
			t.Fatalf("KEP-5004 hold deduction mismatch: scalar=%v dra=%d, want 1000 and 1",
				holdIdle.Get(api.GPUResourceName), holdDRA[api.DefaultGPUDRADeviceClass])
		}
	})

	t.Run("non_aliased_hybrid_node_keeps_holds_separate_and_movers_fit_reproves_secondary_dra", func(t *testing.T) {
		// Non-aliased hybrid node: 8 idle legacy nvidia.com/gpu, 0 idle explicit gpu.nvidia.com!
		hybrid := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "hybrid"},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{
					v1.ResourceCPU:      resource.MustParse("64"),
					v1.ResourceMemory:   resource.MustParse("256Gi"),
					v1.ResourcePods:     resource.MustParse("110"),
					api.GPUResourceName: resource.MustParse("8"),
				},
				Capacity: v1.ResourceList{
					v1.ResourceCPU:      resource.MustParse("64"),
					v1.ResourceMemory:   resource.MustParse("256Gi"),
					v1.ResourcePods:     resource.MustParse("110"),
					api.GPUResourceName: resource.MustParse("8"),
				},
			},
		})
		hybrid.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 4, ExternalAllocated: 4}, // 0 DRA GPUs idle!
		})

		draHold := capacityHold{
			Move:      "m-dra",
			Group:     "default/pg-dra",
			Nodes:     []string{"hybrid"},
			Movers:    []string{"uid-mover"},
			Identity:  map[string]string{"app": "train"},
			Gpus:      4,
			DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4},
		}
		idx := &capacityUpgradeIndex{
			holds: map[string][]capacityHold{"hybrid": {draHold}},
			moves: map[string]*capacityUpgradeMove{"m-dra": {
				id:        "m-dra",
				hold:      draHold,
				fragments: map[string]capacityHold{"hybrid": draHold},
			}},
		}
		// 8 idle legacy GPUs MUST NOT satisfy a 4-explicit-DRA-GPU hold!
		if targetsIdle(idx, idx.moves["m-dra"], map[string]*api.NodeInfo{"hybrid": hybrid}, nil, api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("targetsIdle must NOT treat 8 idle legacy GPUs as satisfying a 4-explicit-DRA-GPU hold")
		}

		// moversFit must re-prove secondary DRA classes (NIC) before eviction:
		// target has 8 idle DRA GPUs, 0 idle NICs, mover needs 4 GPUs + 2 NICs -> must return false!
		target := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "dra-target"},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{v1.ResourceCPU: resource.MustParse("64"), v1.ResourceMemory: resource.MustParse("256Gi"), v1.ResourcePods: resource.MustParse("110")},
				Capacity:    v1.ResourceList{v1.ResourceCPU: resource.MustParse("64"), v1.ResourceMemory: resource.MustParse("256Gi"), v1.ResourcePods: resource.MustParse("110")},
			},
		})
		target.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 8},
			"nic.example.com":            {Capacity: 2, ExternalAllocated: 2}, // NICs taken while hold waited!
		})
		mover := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "gpu-nic-mover", UID: "uid-mover"},
			Spec: v1.PodSpec{
				ResourceClaims: []v1.PodResourceClaim{{Name: "accel", ResourceClaimTemplateName: ptr.To("tpl")}},
			},
		})
		mover.NodeName = "spot-src"
		mover.DRAResreq = map[string]*api.DRAResource{
			api.DefaultGPUDRADeviceClass: {Count: 4},
			"nic.example.com":            {Count: 2},
		}
		move := &capacityUpgradeMove{
			id:   "m-nic",
			hold: capacityHold{Move: "m-nic", Nodes: []string{"dra-target"}, Movers: []string{"uid-mover"}, Gpus: 4, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4, "nic.example.com": 2}},
		}
		if moversFit(move, map[string]*api.NodeInfo{"dra-target": target}, []*api.TaskInfo{mover}, nil, api.GPUResourceName, api.DefaultGPUDRADeviceClass, nil) {
			t.Fatalf("moversFit must fail when mover's secondary DRA class (nic.example.com) is no longer idle on target")
		}
	})

	t.Run("kep5004_live_addtask_before_planner_reconciles_both_directions", func(t *testing.T) {
		pool := map[string]string{"karpenter.sh/nodepool": "kep-pool"}
		ctrlOwner := []metav1.OwnerReference{{
			APIVersion: "apps/v1",
			Kind:       "ReplicaSet",
			Name:       "rs",
			UID:        types.UID("owner-rs"),
			Controller: ptr.To(true),
		}}
		mkKEPNode := func(name string) *api.NodeInfo {
			ni := api.NewNodeInfo(&v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: pool},
				Status: v1.NodeStatus{
					Allocatable: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
					Capacity: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
				},
			})
			ni.SetDRAExtendedResources(api.DRAExtendedResources{
				api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 0},
			})
			ni.SetDRADeviceClasses(api.DRADeviceClasses{
				api.DefaultGPUDRADeviceClass: {Capacity: 8, ExternalAllocated: 0},
			})
			return ni
		}
		attachJob := func(name string, task *api.TaskInfo) *api.JobInfo {
			pg := scheduling.PodGroup{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name},
				Spec:       scheduling.PodGroupSpec{MinMember: 1},
			}
			j := api.NewJobInfo(api.JobID("default/" + name))
			j.SetPodGroup(&api.PodGroup{PodGroup: pg})
			task.Job = j.UID
			j.AddTaskInfo(task)
			return j
		}
		mkScalarTask := func(name, nodeName string, gpus int, pri int32, status api.TaskStatus) *api.TaskInfo {
			ti := api.NewTaskInfo(&v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "default",
					Name:            name,
					UID:             types.UID("u-" + name),
					OwnerReferences: ctrlOwner,
				},
				Spec: v1.PodSpec{
					NodeName: nodeName,
					Priority: ptr.To(pri),
					Containers: []v1.Container{{
						Name: "w",
						Resources: v1.ResourceRequirements{
							Requests: v1.ResourceList{api.GPUResourceName: resource.MustParse(fmt.Sprintf("%d", gpus))},
						},
					}},
				},
				Status: v1.PodStatus{Phase: v1.PodRunning, StartTime: &metav1.Time{Time: now.Add(-30 * time.Minute)}},
			})
			ti.Status = status
			ti.Priority = pri
			return ti
		}
		mkDRATask := func(name, nodeName string, gpus int64, pri int32, status api.TaskStatus) *api.TaskInfo {
			ti := api.NewTaskInfo(&v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "default",
					Name:            name,
					UID:             types.UID("u-" + name),
					OwnerReferences: ctrlOwner,
				},
				Spec: v1.PodSpec{
					NodeName:       nodeName,
					Priority:       ptr.To(pri),
					ResourceClaims: []v1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: ptr.To("tpl")}},
				},
				Status: v1.PodStatus{
					Phase:                 v1.PodRunning,
					StartTime:             &metav1.Time{Time: now.Add(-30 * time.Minute)},
					ResourceClaimStatuses: []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: ptr.To(name + "-gpu")}},
				},
			})
			ti.Status = status
			ti.Priority = pri
			ti.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: gpus}}
			ti.ResourceClaimKeys = []string{"default/" + name + "-gpu"}
			ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
				"default/" + name + "-gpu": {api.DefaultGPUDRADeviceClass: {Count: gpus}},
			}
			return ti
		}
		conf := newGpuFragmentationConf()
		conf.DryRun = false

		// Direction A: anchor (3 scalar GPUs on target) + victim (2 explicit DRA GPUs on sparse).
		// Positive control: before live AddTask, target has 5 idle GPUs -> sparse drains onto target!
		// Negative case: after live AddTask of a 4-GPU SCALAR pod on target (7/8 used, 1 idle),
		// nodeIdleWithDRA reconciles DRA idle to 1 -> 2-GPU explicit DRA victim MUST NOT drain!
		runDirA := func(addLiveScalar bool) []gpuFragmentationDrain {
			target := mkKEPNode("kep-target-a")
			sparse := mkKEPNode("kep-sparse-a")
			anchor := mkScalarTask("anchor-a", "kep-target-a", 3, 0, api.Running)
			victim := mkDRATask("dra-victim-a", "kep-sparse-a", 2, -6, api.Running)
			jobs := map[api.JobID]*api.JobInfo{
				"default/pg-anchor-a": attachJob("pg-anchor-a", anchor),
				"default/pg-victim-a": attachJob("pg-victim-a", victim),
			}
			if err := target.AddTask(anchor); err != nil {
				t.Fatal(err)
			}
			if err := sparse.AddTask(victim); err != nil {
				t.Fatal(err)
			}
			if addLiveScalar {
				live := mkScalarTask("live-scalar-a", "kep-target-a", 4, 0, api.Allocated)
				jobs["default/pg-live-a"] = attachJob("pg-live-a", live)
				if err := target.AddTask(live); err != nil {
					t.Fatal(err)
				}
			}
			nodes := map[string]*api.NodeInfo{"kep-target-a": target, "kep-sparse-a": sparse}
			running := map[types.UID]*api.TaskInfo{anchor.Pod.UID: anchor, victim.Pod.UID: victim}
			return planGpuFragmentationDrains(nodes, jobs, running, conf, newCapacityUpgradeIndex(), now, nil)
		}
		if plans := runDirA(false); len(plans) != 1 {
			t.Fatalf("Direction A positive control expected 1 drain plan, got %+v", plans)
		}
		if plans := runDirA(true); len(plans) != 0 {
			t.Fatalf("Direction A: live 4-GPU scalar AddTask left 1 idle GPU, but planner still drained 2-GPU DRA pod: %+v", plans)
		}

		// Direction B: anchor (3 explicit DRA GPUs on target) + victim (2 scalar GPUs on sparse).
		// Positive control: before live AddTask, target has 5 idle GPUs -> sparse drains onto target!
		// Negative case: after live AddTask of a 4-GPU EXPLICIT-DRA pod on target (7/8 used, 1 idle),
		// nodeIdleWithDRA reconciles scalar idle to 1 -> 2-GPU scalar victim MUST NOT drain!
		runDirB := func(addLiveDRA bool) []gpuFragmentationDrain {
			target := mkKEPNode("kep-target-b")
			sparse := mkKEPNode("kep-sparse-b")
			anchor := mkDRATask("anchor-b", "kep-target-b", 3, 0, api.Running)
			victim := mkScalarTask("scalar-victim-b", "kep-sparse-b", 2, -6, api.Running)
			jobs := map[api.JobID]*api.JobInfo{
				"default/pg-anchor-b": attachJob("pg-anchor-b", anchor),
				"default/pg-victim-b": attachJob("pg-victim-b", victim),
			}
			if err := target.AddTask(anchor); err != nil {
				t.Fatal(err)
			}
			if err := sparse.AddTask(victim); err != nil {
				t.Fatal(err)
			}
			if addLiveDRA {
				live := mkDRATask("live-dra-b", "kep-target-b", 4, 0, api.Allocated)
				jobs["default/pg-live-b"] = attachJob("pg-live-b", live)
				if err := target.AddTask(live); err != nil {
					t.Fatal(err)
				}
			}
			nodes := map[string]*api.NodeInfo{"kep-target-b": target, "kep-sparse-b": sparse}
			running := map[types.UID]*api.TaskInfo{anchor.Pod.UID: anchor, victim.Pod.UID: victim}
			return planGpuFragmentationDrains(nodes, jobs, running, conf, newCapacityUpgradeIndex(), now, nil)
		}
		if plans := runDirB(false); len(plans) != 1 {
			t.Fatalf("Direction B positive control expected 1 drain plan, got %+v", plans)
		}
		if plans := runDirB(true); len(plans) != 0 {
			t.Fatalf("Direction B: live 4-GPU explicit DRA AddTask left 1 idle GPU, but planner still drained 2-GPU scalar pod: %+v", plans)
		}
	})

	t.Run("secondary_kep5004_resource_alias_prevents_double_booking_and_protects_holds", func(t *testing.T) {
		nicRes := v1.ResourceName("nic.example.com/efa")
		nicClass := "efa.example.com"
		target := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "kep-nic-target"},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
				Capacity: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
			},
		})
		target.SetDRAExtendedResources(api.DRAExtendedResources{
			api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 0},
			nicRes:              {DeviceClass: nicClass, Capacity: 1, Allocated: 0},
		})
		target.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 8},
			nicClass:                     {Capacity: 1},
		})

		// Case 1 (single mixed pod): 1 scalar NIC + 1 explicit NIC cannot fit into 1 physical NIC.
		idle, draIdle := nodeIdleWithDRA(target)
		mixedNICNeed := api.NewResource(v1.ResourceList{
			api.GPUResourceName: resource.MustParse("1"),
			nicRes:              resource.MustParse("1"),
		})
		mixedNICDRA := map[string]*api.DRAResource{nicClass: {Count: 1}}
		if resourcesFitNode(target, mixedNICNeed, mixedNICDRA, idle, draIdle, api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("single pod requesting 1 scalar NIC + 1 explicit NIC must NOT fit into 1 aliased physical NIC")
		}

		// Case 2 (sequential cross-mode): committing a 1-GPU + 1-explicit-NIC pod consumes
		// the aliased scalar NIC idle down to 0, blocking a second 1-GPU + 1-scalar-NIC pod.
		ledger := newDrainLedger([]*api.NodeInfo{target}, newCapacityUpgradeIndex(), api.GPUResourceName, api.DefaultGPUDRADeviceClass)
		pod1 := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pod1", UID: "u-pod1"},
			Spec: v1.PodSpec{
				Containers: []v1.Container{{
					Name: "w",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{api.GPUResourceName: resource.MustParse("1")},
					},
				}},
			},
		})
		pod1.DRAResreq = map[string]*api.DRAResource{nicClass: {Count: 1}}
		ledger.commit("src-1", []gpuFragmentationMove{{victim: pod1, destination: "kep-nic-target"}}, api.GPUResourceName, api.DefaultGPUDRADeviceClass)
		if got := ledger.idle["kep-nic-target"].Get(nicRes); got != 0 {
			t.Fatalf("secondary KEP-5004 scalar NIC idle after explicit NIC commit = %v, want 0", got)
		}
		if resourcesFitNode(target, mixedNICNeed, nil, ledger.idle["kep-nic-target"], ledger.draIdle["kep-nic-target"], api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("second pod requesting 1 scalar NIC must NOT fit after explicit NIC consumed the only physical NIC")
		}

		// Case 3 (durable hold predicate): a hold reserving 1 efa.example.com NIC must block
		// (a) a scalar-NIC-only bystander, (b) a GPU+scalar-NIC bystander, and
		// (c) an explicit-NIC bystander after a live scalar NIC AddTask consumes the spare NIC.
		holdIdx := &capacityUpgradeIndex{
			holds: map[string][]capacityHold{
				"kep-nic-target": {{
					Move:      "m-nic",
					Group:     "default/pg-nic",
					Nodes:     []string{"kep-nic-target"},
					Movers:    []string{"uid-mover"},
					Identity:  map[string]string{"app": "train"},
					Gpus:      4,
					DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4, nicClass: 1},
				}},
			},
		}
		predFn := capacityUpgradePredicateFnWithDRA(holdIdx, api.GPUResourceName, api.DefaultGPUDRADeviceClass)

		scalarNICOnly := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "scalar-nic-only", Labels: map[string]string{"app": "other"}},
			Spec: v1.PodSpec{
				Containers: []v1.Container{{
					Name:      "w",
					Resources: v1.ResourceRequirements{Requests: v1.ResourceList{nicRes: resource.MustParse("1")}},
				}},
			},
		})
		if err := predFn(scalarNICOnly, target); err == nil {
			t.Fatalf("expected hold predicate to reject scalar-NIC-only bystander when aliased NIC class is held")
		}

		gpuPlusScalarNIC := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "gpu-plus-scalar-nic", Labels: map[string]string{"app": "other"}},
			Spec: v1.PodSpec{
				Containers: []v1.Container{{
					Name: "w",
					Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
						api.GPUResourceName: resource.MustParse("2"),
						nicRes:              resource.MustParse("1"),
					}},
				}},
			},
		})
		if err := predFn(gpuPlusScalarNIC, target); err == nil {
			t.Fatalf("expected hold predicate to reject GPU+scalar-NIC bystander when aliased NIC class is held")
		}

		// Two physical NICs, one held, one consumed mid-session by a live scalar NIC AddTask ->
		// remaining free NICs = 0, so an explicit-NIC bystander must be rejected!
		twoNICTarget := target.Clone()
		twoNICTarget.SetDRAExtendedResources(api.DRAExtendedResources{
			api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 0},
			nicRes:              {DeviceClass: nicClass, Capacity: 2, Allocated: 0},
		})
		twoNICTarget.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 8},
			nicClass:                     {Capacity: 2},
		})
		liveScalarNIC := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "live-scalar-nic", UID: "u-live-nic"},
			Spec: v1.PodSpec{
				Containers: []v1.Container{{
					Name:      "w",
					Resources: v1.ResourceRequirements{Requests: v1.ResourceList{nicRes: resource.MustParse("1")}},
				}},
			},
		})
		liveScalarNIC.Status = api.Allocated
		if err := twoNICTarget.AddTask(liveScalarNIC); err != nil {
			t.Fatal(err)
		}
		explicitNICBystander := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "explicit-nic-bystander", Labels: map[string]string{"app": "other"}},
		})
		explicitNICBystander.DRAResreq = map[string]*api.DRAResource{nicClass: {Count: 1}}
		if err := predFn(explicitNICBystander, twoNICTarget); err == nil {
			t.Fatalf("expected hold predicate to reject explicit-NIC bystander after live scalar NIC AddTask consumed the only unheld NIC")
		}
	})
}

func TestDRAReschedulingReplicasTiersHoldsAndFillers(t *testing.T) {
	now := time.Now()
	mkDRAReplicaPod := func(name, node string, gpus int64, prio int32, started time.Time, pgName, ownerUID string) (*v1.Pod, *api.TaskInfo) {
		tmpl := "tmpl-" + name
		claimName := name + "-gpu"
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      name,
				UID:       types.UID("uid-" + name),
				Labels:    map[string]string{"app": "rs-dra"},
				Annotations: map[string]string{
					schedulingv1beta1.KubeGroupNameAnnotationKey: pgName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-dra",
					UID: types.UID(ownerUID), Controller: ptr.To(true),
				}},
			},
			Spec: v1.PodSpec{
				NodeName: node,
				Priority: ptr.To(prio),
				Containers: []v1.Container{{
					Name: "w",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU:    resource.MustParse("4"),
							v1.ResourceMemory: resource.MustParse("16Gi"),
						},
					},
				}},
				ResourceClaims: []v1.PodResourceClaim{{
					Name:                      "gpu",
					ResourceClaimTemplateName: &tmpl,
				}},
			},
			Status: v1.PodStatus{
				Phase:     v1.PodRunning,
				StartTime: &metav1.Time{Time: started},
				ResourceClaimStatuses: []v1.PodResourceClaimStatus{{
					Name:              "gpu",
					ResourceClaimName: &claimName,
				}},
			},
		}
		ti := api.NewTaskInfo(pod)
		ti.Job = api.JobID("default/" + pgName)
		ti.Status = api.Running
		ti.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: gpus}}
		ti.ResourceClaimKeys = []string{"default/" + claimName}
		ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
			"default/" + claimName: {api.DefaultGPUDRADeviceClass: {Count: gpus}},
		}
		return pod, ti
	}
	mkDRANode := func(name string, gpus int64, labels map[string]string) *api.NodeInfo {
		n := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
				Capacity: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
			},
		})
		n.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: gpus}})
		return n
	}

	t.Run("dra_independent_replicas_repack_and_upgrade_budget", func(t *testing.T) {
		pool := map[string]string{"karpenter.sh/nodepool": "dra-rs", "karpenter.sh/capacity-type": "on-demand"}
		resLabels := map[string]string{"karpenter.sh/nodepool": "dra-rs", "karpenter.sh/capacity-type": "reserved"}
		nOld := mkDRANode("od-old", 8, pool)
		nYoung := mkDRANode("od-young", 8, pool)
		nDst := mkDRANode("res-dst", 8, resLabels)

		_, rOld := mkDRAReplicaPod("rs-old", "od-old", 2, -6, now.Add(-2*time.Hour), "pg-rs", "owner-rs")
		_, rYoung := mkDRAReplicaPod("rs-young", "od-young", 2, -6, now.Add(-2*time.Minute), "pg-rs", "owner-rs")
		_, anchor := mkDRAReplicaPod("anchor", "res-dst", 4, 0, now.Add(-2*time.Hour), "pg-anchor", "owner-anchor")
		for _, pair := range []struct {
			n *api.NodeInfo
			t *api.TaskInfo
		}{{nOld, rOld}, {nYoung, rYoung}, {nDst, anchor}} {
			if err := pair.n.AddTask(pair.t); err != nil {
				t.Fatal(err)
			}
		}

		pgRS := &api.PodGroup{
			PodGroup: scheduling.PodGroup{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default", Name: "pg-rs",
					Annotations: map[string]string{
						CapacityUpgradeCountAnnotation: "1", // already used 1 move; 2 replicas * MaxMovesPerGroup(1) = 2!
						groupEvictionAnnotation:        "1", // single-pod cap spent, but independent replicas ignore it
					},
				},
				Spec: scheduling.PodGroupSpec{MinMember: 1},
			},
		}
		pgAnchor := &api.PodGroup{
			PodGroup: scheduling.PodGroup{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pg-anchor"},
				Spec:       scheduling.PodGroupSpec{MinMember: 1},
			},
		}
		jobRS := &api.JobInfo{UID: "default/pg-rs", PodGroup: pgRS, Tasks: map[api.TaskID]*api.TaskInfo{rOld.UID: rOld, rYoung.UID: rYoung}}
		jobAnchor := &api.JobInfo{UID: "default/pg-anchor", PodGroup: pgAnchor, Tasks: map[api.TaskID]*api.TaskInfo{anchor.UID: anchor}}
		jobs := map[api.JobID]*api.JobInfo{jobRS.UID: jobRS, jobAnchor.UID: jobAnchor}
		nodes := map[string]*api.NodeInfo{nOld.Name: nOld, nYoung.Name: nYoung, nDst.Name: nDst}
		running := map[types.UID]*api.TaskInfo{rOld.Pod.UID: rOld, rYoung.Pod.UID: rYoung, anchor.Pod.UID: anchor}

		if !independentReplicasWithDRA(jobRS, api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("expected 2-replica explicit-DRA PodGroup to be recognized as independentReplicasWithDRA")
		}

		// gpuFragmentation: old replica drains onto res-dst despite groupEvictionAnnotation=1, young replica does NOT drain.
		gfConf := newGpuFragmentationConf()
		gfConf.DryRun = false
		gfConf.CrossPool = true
		drains := planGpuFragmentationDrains(nodes, jobs, running, gfConf, newCapacityUpgradeIndex(), now, nil)
		if len(drains) != 1 || drains[0].source != "od-old" || len(drains[0].moves) != 1 || drains[0].moves[0].victim.Name != "rs-old" {
			t.Fatalf("expected only old DRA replica to drain, got %+v", drains)
		}

		// capacityUpgrade: recognizes replica=true (replicas=2), scales movesLimit=2 so moves=1 still upgrades old replica!
		cuConf := newCapacityUpgradeConf()
		cuConf.DryRun = false
		cuConf.MaxMovesPerGroup = 1
		cuConf.MinPodAgeSeconds = 600
		plans := planCapacityUpgrades(nodes, jobs, running, cuConf, newCapacityUpgradeIndex(), now, nil, nil)
		if len(plans) != 1 || !plans[0].replica || len(plans[0].members) != 1 || plans[0].members[0].Name != "rs-old" {
			t.Fatalf("expected capacityUpgrade to plan 1 replica move for rs-old with replica=true, got %+v", plans)
		}
		if plans[0].draNodes["res-dst"][api.DefaultGPUDRADeviceClass] != 2 {
			t.Fatalf("expected plan draNodes[res-dst]=2, got %+v", plans[0].draNodes)
		}
	})

	t.Run("gpu_fragmentation_honors_dra_holds_and_cross_pool_tiers", func(t *testing.T) {
		odLabels := map[string]string{"karpenter.sh/nodepool": "p", "karpenter.sh/capacity-type": "on-demand"}
		resLabels := map[string]string{"karpenter.sh/nodepool": "p", "karpenter.sh/capacity-type": "reserved"}

		// od-fuller is 4/8 full on on-demand; res-emptier is 2/8 full on reserved ->
		// in crossPool mode, cheaper tier wins over fullness so od-fuller drains onto res-emptier.
		nOD := mkDRANode("od-fuller", 8, odLabels)
		nRes := mkDRANode("res-emptier", 8, resLabels)
		_, podOD := mkDRAReplicaPod("pod-od", "od-fuller", 4, -6, now.Add(-2*time.Hour), "pg-od", "owner-od")
		_, podRes := mkDRAReplicaPod("pod-res", "res-emptier", 2, -6, now.Add(-2*time.Hour), "pg-res", "owner-res")
		if err := nOD.AddTask(podOD); err != nil {
			t.Fatal(err)
		}
		if err := nRes.AddTask(podRes); err != nil {
			t.Fatal(err)
		}
		mkJob := func(pg string, ti *api.TaskInfo) *api.JobInfo {
			return &api.JobInfo{
				UID: api.JobID("default/" + pg),
				PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{
					ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: pg},
					Spec:       scheduling.PodGroupSpec{MinMember: 1},
				}},
				Tasks: map[api.TaskID]*api.TaskInfo{ti.UID: ti},
			}
		}
		jobs := map[api.JobID]*api.JobInfo{"default/pg-od": mkJob("pg-od", podOD), "default/pg-res": mkJob("pg-res", podRes)}
		nodes := map[string]*api.NodeInfo{nOD.Name: nOD, nRes.Name: nRes}
		running := map[types.UID]*api.TaskInfo{podOD.Pod.UID: podOD, podRes.Pod.UID: podRes}

		gfConf := newGpuFragmentationConf()
		gfConf.DryRun = false
		gfConf.CrossPool = true
		drains := planGpuFragmentationDrains(nodes, jobs, running, gfConf, newCapacityUpgradeIndex(), now, nil)
		if len(drains) != 1 || drains[0].source != "od-fuller" || drains[0].moves[0].destination != "res-emptier" {
			t.Fatalf("expected crossPool on-demand DRA node (4/8) to drain onto cheaper reserved DRA node (2/8), got %+v", drains)
		}

		// Adding a 4-GPU DRA hold on res-emptier leaves only 2 unheld DRA GPUs -> od-fuller (4 GPUs) MUST NOT drain onto it!
		holdIdx := newCapacityUpgradeIndex()
		holdIdx.addHold("res-emptier", capacityHold{
			Move: "m-dra", Group: "default/other", Nodes: []string{"res-emptier"},
			Movers: []string{"uid-other"}, Gpus: 4, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4},
			Identity: map[string]string{"app": "other"}, Until: now.Add(time.Hour).UTC().Format(time.RFC3339),
		})
		blocked := planGpuFragmentationDrains(nodes, jobs, running, gfConf, holdIdx, now, nil)
		if len(blocked) != 0 {
			t.Fatalf("expected DRA hold on res-emptier to prevent gpuFragmentation from draining od-fuller onto held GPUs, got %+v", blocked)
		}
	})

	t.Run("dra_filler_upgrades_into_idle_only_without_displacing", func(t *testing.T) {
		odLabels := map[string]string{"karpenter.sh/capacity-type": "on-demand"}
		resLabels := map[string]string{"karpenter.sh/capacity-type": "reserved"}

		runFiller := func(resFillerGPUs int64) []capacityUpgradePlan {
			nOD := mkDRANode("od-1", 4, odLabels)
			nRes := mkDRANode("res-1", 4, resLabels)
			_, mover := mkDRAReplicaPod("filler-mover", "od-1", 4, -8, now.Add(-2*time.Hour), "pg-fm", "owner-fm")
			if err := nOD.AddTask(mover); err != nil {
				t.Fatal(err)
			}
			jobs := map[api.JobID]*api.JobInfo{
				"default/pg-fm": {
					UID: "default/pg-fm",
					PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{
						ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pg-fm"},
						Spec:       scheduling.PodGroupSpec{MinMember: 1},
					}},
					Tasks: map[api.TaskID]*api.TaskInfo{mover.UID: mover},
				},
			}
			running := map[types.UID]*api.TaskInfo{mover.Pod.UID: mover}
			if resFillerGPUs > 0 {
				_, occupant := mkDRAReplicaPod("filler-occ", "res-1", resFillerGPUs, -8, now.Add(-2*time.Hour), "pg-fo", "owner-fo")
				if err := nRes.AddTask(occupant); err != nil {
					t.Fatal(err)
				}
				jobs["default/pg-fo"] = &api.JobInfo{
					UID: "default/pg-fo",
					PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{
						ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pg-fo"},
						Spec:       scheduling.PodGroupSpec{MinMember: 1},
					}},
					Tasks: map[api.TaskID]*api.TaskInfo{occupant.UID: occupant},
				}
				running[occupant.Pod.UID] = occupant
			}
			conf := newCapacityUpgradeConf()
			conf.DryRun = false
			conf.MaxDisplacedPriority = ptr.To(int32(-8))
			return planCapacityUpgrades(map[string]*api.NodeInfo{nOD.Name: nOD, nRes.Name: nRes}, jobs, running, conf, newCapacityUpgradeIndex(), now, nil, nil)
		}

		// Idle reserved DRA node: filler upgrades cleanly.
		if plans := runFiller(0); len(plans) != 1 || plans[0].members[0].Name != "filler-mover" {
			t.Fatalf("expected DRA filler to upgrade into idle reserved DRA GPUs, got %+v", plans)
		}
		// Occupied by another displaceable DRA filler: idle-only guard prevents displacement!
		if plans := runFiller(4); len(plans) != 0 {
			t.Fatalf("expected DRA filler (idleOnly=true) NOT to displace another DRA filler, got %+v", plans)
		}
	})

	t.Run("unresolved_dra_pending_sibling_defers_replica_move_and_repack", func(t *testing.T) {
		odLabels := map[string]string{"karpenter.sh/nodepool": "dra-rs", "karpenter.sh/capacity-type": "on-demand"}
		resLabels := map[string]string{"karpenter.sh/nodepool": "dra-rs", "karpenter.sh/capacity-type": "reserved"}
		nOD := mkDRANode("od-1", 8, odLabels)
		nRes := mkDRANode("res-1", 4, resLabels)

		_, runningRep := mkDRAReplicaPod("rs-running", "od-1", 4, -6, now.Add(-2*time.Hour), "pg-rs-unres", "owner-rs-unres")
		if err := nOD.AddTask(runningRep); err != nil {
			t.Fatal(err)
		}

		// Pending sibling whose generated ResourceClaim has NOT synced yet:
		// Pod.Spec.ResourceClaims is populated, but DRAResreq / ResourceClaimKeys are still empty.
		tmpl := "tmpl-rs-pending"
		pendingPod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "rs-pending",
				UID:       types.UID("uid-rs-pending"),
				Labels:    map[string]string{"app": "rs-dra"},
				Annotations: map[string]string{
					schedulingv1beta1.KubeGroupNameAnnotationKey: "pg-rs-unres",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-dra",
					UID: types.UID("owner-rs-unres"), Controller: ptr.To(true),
				}},
			},
			Spec: v1.PodSpec{
				Priority:       ptr.To(int32(-6)),
				ResourceClaims: []v1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: &tmpl}},
			},
			Status: v1.PodStatus{Phase: v1.PodPending},
		}
		pendingSibling := api.NewTaskInfo(pendingPod)
		pendingSibling.Job = "default/pg-rs-unres"
		pendingSibling.Status = api.Pending

		pg := &api.PodGroup{PodGroup: scheduling.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pg-rs-unres"},
			Spec:       scheduling.PodGroupSpec{MinMember: 1},
		}}
		job := &api.JobInfo{
			UID:      "default/pg-rs-unres",
			PodGroup: pg,
			Tasks:    map[api.TaskID]*api.TaskInfo{runningRep.UID: runningRep, pendingSibling.UID: pendingSibling},
		}
		jobs := map[api.JobID]*api.JobInfo{job.UID: job}
		nodes := map[string]*api.NodeInfo{nOD.Name: nOD, nRes.Name: nRes}
		running := map[types.UID]*api.TaskInfo{runningRep.Pod.UID: runningRep}

		cuConf := newCapacityUpgradeConf()
		cuConf.DryRun = false
		if plans := planCapacityUpgrades(nodes, jobs, running, cuConf, newCapacityUpgradeIndex(), now, nil, nil); len(plans) != 0 {
			t.Fatalf("expected capacityUpgrade to defer while pending DRA sibling claim is unresolved, got %+v", plans)
		}
		gfConf := newGpuFragmentationConf()
		gfConf.DryRun = false
		gfConf.CrossPool = true
		if drains := planGpuFragmentationDrains(nodes, jobs, running, gfConf, newCapacityUpgradeIndex(), now, nil); len(drains) != 0 {
			t.Fatalf("expected gpuFragmentation to defer while pending DRA sibling claim is unresolved, got %+v", drains)
		}

		// Once the pending sibling's generated claim syncs, capacityUpgrade plans
		// the move with Replica=true so the pre-existing sibling cannot steal the hold.
		genClaim := "rs-pending-gpu"
		pendingPod.Status.ResourceClaimStatuses = []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: &genClaim}}
		pendingSibling.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 4}}
		pendingSibling.ResourceClaimKeys = []string{"default/" + genClaim}
		pendingSibling.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
			"default/" + genClaim: {api.DefaultGPUDRADeviceClass: {Count: 4}},
		}
		plans := planCapacityUpgrades(nodes, jobs, running, cuConf, newCapacityUpgradeIndex(), now, nil, nil)
		if len(plans) != 1 || !plans[0].replica {
			t.Fatalf("expected 1 Replica=true plan after pending DRA sibling resolves, got %+v", plans)
		}
		hold := capacityHold{
			Move: "m-rs", Group: "default/pg-rs-unres", Nodes: []string{"res-1"},
			Movers: []string{string(runningRep.Pod.UID)}, Identity: plans[0].identity,
			Gpus: 4, DRACounts: plans[0].draNodes["res-1"], Replica: plans[0].replica,
			Until: now.Add(time.Hour).UTC().Format(time.RFC3339),
		}
		if holdMatches(hold, pendingSibling) {
			t.Fatalf("pre-existing pending DRA sibling must NOT match Replica=true hold before mover eviction")
		}
	})

	t.Run("secondary_kep5004_scalar_nic_displacement_lifecycle", func(t *testing.T) {
		nicRes := v1.ResourceName("nic.example.com/efa")
		nicClass := "efa.example.com"
		odLabels := map[string]string{"karpenter.sh/capacity-type": "on-demand"}
		resLabels := map[string]string{"karpenter.sh/capacity-type": "reserved"}

		mkKEPNICNode := func(name string, labels map[string]string) *api.NodeInfo {
			n := api.NewNodeInfo(&v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
				Status: v1.NodeStatus{
					Allocatable: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
					Capacity: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
				},
			})
			n.SetDRAExtendedResources(api.DRAExtendedResources{
				api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 0},
				nicRes:              {DeviceClass: nicClass, Capacity: 1, Allocated: 0},
			})
			n.SetDRADeviceClasses(api.DRADeviceClasses{
				api.DefaultGPUDRADeviceClass: {Capacity: 8},
				nicClass:                     {Capacity: 1},
			})
			return n
		}

		nOD := mkKEPNICNode("od-nic", odLabels)
		nRes := mkKEPNICNode("res-nic", resLabels)

		// Mover on on-demand: 4 explicit DRA GPUs + 1 explicit DRA NIC.
		_, mover := mkDRAReplicaPod("mover-gpu-nic", "od-nic", 4, -4, now.Add(-2*time.Hour), "pg-mover", "owner-mover")
		mover.DRAResreq[nicClass] = &api.DRAResource{Count: 1}
		mover.ResourceClaimDRAResreq["default/mover-gpu-nic-gpu"][nicClass] = &api.DRAResource{Count: 1}
		if err := nOD.AddTask(mover); err != nil {
			t.Fatal(err)
		}

		// Displaceable filler on reserved: 1 scalar GPU + 1 scalar NIC (occupying the sole physical NIC!).
		fillerPod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "filler-scalar-nic",
				UID:       types.UID("uid-filler-scalar-nic"),
				Labels:    map[string]string{"app": "filler"},
				Annotations: map[string]string{
					schedulingv1beta1.KubeGroupNameAnnotationKey: "pg-filler",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-filler",
					UID: types.UID("owner-filler"), Controller: ptr.To(true),
				}},
			},
			Spec: v1.PodSpec{
				NodeName: "res-nic",
				Priority: ptr.To(int32(-8)),
				Containers: []v1.Container{{
					Name: "w",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU:      resource.MustParse("4"),
							v1.ResourceMemory:   resource.MustParse("16Gi"),
							api.GPUResourceName: resource.MustParse("1"),
							nicRes:              resource.MustParse("1"),
						},
					},
				}},
			},
			Status: v1.PodStatus{
				Phase:     v1.PodRunning,
				StartTime: &metav1.Time{Time: now.Add(-2 * time.Hour)},
			},
		}
		filler := api.NewTaskInfo(fillerPod)
		filler.Job = "default/pg-filler"
		filler.Status = api.Running
		if err := nRes.AddTask(filler); err != nil {
			t.Fatal(err)
		}

		mkJob := func(pg string, ti *api.TaskInfo) *api.JobInfo {
			return &api.JobInfo{
				UID: api.JobID("default/" + pg),
				PodGroup: &api.PodGroup{PodGroup: scheduling.PodGroup{
					ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: pg},
					Spec:       scheduling.PodGroupSpec{MinMember: 1},
				}},
				Tasks: map[api.TaskID]*api.TaskInfo{ti.UID: ti},
			}
		}
		jobs := map[api.JobID]*api.JobInfo{
			"default/pg-mover":  mkJob("pg-mover", mover),
			"default/pg-filler": mkJob("pg-filler", filler),
		}
		nodes := map[string]*api.NodeInfo{nOD.Name: nOD, nRes.Name: nRes}
		running := map[types.UID]*api.TaskInfo{mover.Pod.UID: mover, filler.Pod.UID: filler}

		conf := newCapacityUpgradeConf()
		conf.DryRun = false
		conf.MaxDisplacedPriority = ptr.To(int32(-8))

		// Step 1: planCapacityUpgrades must displace the scalar-NIC filler to free the aliased NIC.
		idx := newCapacityUpgradeIndex()
		plans := planCapacityUpgrades(nodes, jobs, running, conf, idx, now, nil, nil)
		if len(plans) != 1 || len(plans[0].displaced["res-nic"]) != 1 || plans[0].displaced["res-nic"][0].Name != "filler-scalar-nic" {
			t.Fatalf("expected plan displacing filler-scalar-nic for aliased NIC, got %+v", plans)
		}
		if plans[0].draNodes["res-nic"][nicClass] != 1 {
			t.Fatalf("expected plan draNodes[res-nic][%s]=1, got %+v", nicClass, plans[0].draNodes)
		}

		// Step 2: hold written -> advanceCapacityUpgradeMoves must see NIC busy via alias-reconciled
		// targetsIdle=false and emit outcome="displacing" evicting filler-scalar-nic!
		hold := capacityHold{
			Move: "m-nic-disp", Group: "default/pg-mover", Nodes: []string{"res-nic"},
			Movers: []string{string(mover.Pod.UID)}, Displaced: []string{string(filler.Pod.UID)},
			Identity: plans[0].identity, Gpus: 4, DRACounts: plans[0].draNodes["res-nic"],
			Priority: mover.Priority, Moves: 1, Target: "reserved", From: "on-demand",
			Until: now.Add(time.Hour).UTC().Format(time.RFC3339),
		}
		idx.addHold("res-nic", hold)
		steps1 := advanceCapacityUpgradeMoves(idx, nodes, jobs, conf, now.Add(time.Second), nil)
		if len(steps1) != 1 || steps1[0].outcome != "displacing" || len(steps1[0].displaced) != 1 || steps1[0].displaced[0].Name != "filler-scalar-nic" {
			t.Fatalf("expected step 1 outcome=displacing evicting filler-scalar-nic, got %+v", steps1)
		}

		// Step 3: once filler-scalar-nic leaves res-nic, targetsIdle becomes true and mover evicts!
		nRes.RemoveTask(filler)
		delete(jobs["default/pg-filler"].Tasks, filler.UID)
		steps2 := advanceCapacityUpgradeMoves(idx, nodes, jobs, conf, now.Add(2*time.Second), nil)
		if len(steps2) != 1 || steps2[0].outcome != "evicting" || len(steps2[0].movers) != 1 || steps2[0].movers[0].Name != "mover-gpu-nic" {
			t.Fatalf("expected step 2 outcome=evicting for mover-gpu-nic after filler left, got %+v", steps2)
		}
	})

	t.Run("heterogeneous_gang_holds_progress_for_dra_and_scalar", func(t *testing.T) {
		// Case 1 (DRA heterogeneous gang): a-nic (4 idle GPUs + 1 NIC), b-gpu (8 idle GPUs, no NIC);
		// gang has a-plain (4 GPUs) and z-nic (4 GPUs + 1 NIC).
		f := newFixture(t)
		a := f.addNode(tierNode("a-nic", "reserved", "z"))
		f.addNode(tierNode("b-gpu", "reserved", "z"))
		source := f.addNode(tierNode("source", "on-demand", "z"))
		a.SetDRADeviceClasses(api.DRADeviceClasses{"nic.example.com": {Capacity: 1}})
		source.SetDRADeviceClasses(api.DRADeviceClasses{"nic.example.com": {Capacity: 1}})
		f.placeGroup(t, 1, nil, tierPod("anchor", a.Name, "anchor", 4, 0, time.Hour))
		plain := tierPod("a-plain", source.Name, "gang", 4, -6, time.Hour)
		nic := tierPod("z-nic", source.Name, "gang", 4, -6, time.Hour)
		nic.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "nic", ResourceClaimTemplateName: ptr.To("nic-template")}}
		nic.Status.ResourceClaimStatuses = []v1.PodResourceClaimStatus{{Name: "nic", ResourceClaimName: ptr.To("z-nic-claim")}}
		job := f.placeGroup(t, 2, nil, plain, nic)
		for _, task := range job.Tasks {
			if task.Name != "z-nic" {
				continue
			}
			source.RemoveTask(task)
			task.DRAResreq = map[string]*api.DRAResource{"nic.example.com": {Count: 1}}
			task.ResourceClaimKeys = []string{"default/z-nic-claim"}
			task.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{"default/z-nic-claim": {"nic.example.com": {Count: 1}}}
			if err := source.AddTask(task); err != nil {
				t.Fatal(err)
			}
		}
		conf := liveConf()
		store := newMemStore(f)
		plans := f.startOnly(t, conf, store)
		if len(plans) != 1 || plans[0].nodes["a-nic"] != 4 || plans[0].nodes["b-gpu"] != 4 || plans[0].draNodes["a-nic"]["nic.example.com"] != 1 {
			t.Fatalf("expected split DRA plan (plain->b-gpu, nic->a-nic), got %+v", plans)
		}
		steps, victims := f.advance(conf, store, testNow.Add(time.Second), nil)
		if len(victims) != 2 {
			t.Fatalf("heterogeneous DRA gang stalled despite idle targets: victims=%d steps=%+v", len(victims), steps)
		}

		// Case 2 (scalar-only heterogeneous memory gang): backward-compatibility check.
		f2 := newFixture(t)
		aMem := f2.addNode(tierNode("a-large-memory", "reserved", "z"))
		small := tierNode("b-small-memory", "reserved", "z").Node.DeepCopy()
		small.Status.Allocatable[v1.ResourceMemory] = resource.MustParse("64Gi")
		small.Status.Capacity[v1.ResourceMemory] = resource.MustParse("64Gi")
		f2.addNode(api.NewNodeInfo(small))
		f2.addNode(tierNode("source", "on-demand", "z"))
		f2.placeGroup(t, 1, nil, tierPod("anchor", aMem.Name, "anchor", 4, 0, time.Hour))
		plain2 := tierPod("a-plain", "source", "gang", 4, -6, time.Hour)
		large := tierPod("z-large-memory", "source", "gang", 4, -6, time.Hour)
		large.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("128Gi")
		f2.placeGroup(t, 2, nil, plain2, large)
		store2 := newMemStore(f2)
		plans2 := f2.startOnly(t, conf, store2)
		if len(plans2) != 1 || plans2[0].nodes[aMem.Name] != 4 || plans2[0].nodes["b-small-memory"] != 4 {
			t.Fatalf("expected split scalar memory plan, got %+v", plans2)
		}
		steps2, victims2 := f2.advance(conf, store2, testNow.Add(time.Second), nil)
		if len(victims2) != 2 {
			t.Fatalf("heterogeneous scalar gang stalled despite idle targets: victims=%d steps=%+v", len(victims2), steps2)
		}
	})

	t.Run("opaque_dra_pending_sibling_blocked_in_planners_and_hold_and_drain_predicates", func(t *testing.T) {
		w := newExplicitDRAWorld()
		w.draNode("source", 8, 0, map[string]string{capacityTypeLabel: "on-demand"})
		w.draNode("target", 4, 0, map[string]string{capacityTypeLabel: "reserved"})
		runningPod := w.addDRAPod("running", "source", 4, 0, -6, testNow.Add(-time.Hour), false, map[string]string{"app": "replicas"})
		pendingPod := w.addDRAPod("pending", "", 4, 0, -6, testNow.Add(-time.Hour), false, map[string]string{"app": "replicas"})
		pendingPod.Annotations[schedulingv1beta1.KubeGroupNameAnnotationKey] = runningPod.Annotations[schedulingv1beta1.KubeGroupNameAnnotationKey]
		pendingPod.OwnerReferences = runningPod.OwnerReferences
		w.claims[1].Spec.Devices.Requests = []resourcev1.DeviceRequest{{
			Name: "gpu",
			FirstAvailable: []resourcev1.DeviceSubRequest{{
				Name: "gpu-option", DeviceClassName: api.DefaultGPUDRADeviceClass,
				AllocationMode: resourcev1.DeviceAllocationModeExactCount, Count: 4,
			}},
		}}
		ssn := w.open(t)
		job := ssn.Jobs[api.JobID("default/pg-running")]
		var pendingTask *api.TaskInfo
		for _, task := range job.Tasks {
			if task.Name == "pending" {
				pendingTask = task
			}
		}
		if pendingTask == nil || len(pendingTask.ResourceClaimOpaque) == 0 {
			t.Fatalf("expected pending sibling to be marked ResourceClaimOpaque, got %+v", pendingTask)
		}

		// Both planners fail closed instead of misclassifying the group as Replica=false / singleton.
		if plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), liveConf(), newCapacityUpgradeIndex(), testNow, nil, nil); len(plans) != 0 {
			t.Fatalf("expected capacityUpgrade to refuse group with opaque pending sibling, got %+v", plans)
		}
		gfConf := newGpuFragmentationConf()
		gfConf.DryRun = false
		gfConf.CrossPool = true
		if drains := planGpuFragmentationDrains(ssn.Nodes, ssn.Jobs, runningByUID(ssn), gfConf, newCapacityUpgradeIndex(), testNow, nil); len(drains) != 0 {
			t.Fatalf("expected gpuFragmentation to refuse group with opaque pending sibling, got %+v", drains)
		}

		// Hold predicate rejects opaque non-claimant when target holds DRA devices.
		holdIdx := newCapacityUpgradeIndex()
		holdIdx.addHold("target", capacityHold{
			Move: "held", Group: "default/pg-running", Nodes: []string{"target"},
			Movers: []string{string(runningPod.UID)}, Identity: map[string]string{"app": "replicas"},
			Gpus: 4, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4}, Replica: true,
		})
		if err := capacityUpgradePredicateFnWithDRA(holdIdx, gpuRes, api.DefaultGPUDRADeviceClass)(pendingTask, ssn.Nodes["target"]); err == nil {
			t.Fatalf("expected hold predicate to reject opaque non-claimant on target with held DRA GPUs")
		}

		// Drain predicate rejects opaque pod on draining DRA node.
		drainIdx := newCapacityUpgradeIndex()
		drainIdx.drains["source"] = []capacityDrain{{Move: "m-drain", Until: testNow.Add(time.Hour).UTC().Format(time.RFC3339)}}
		if err := capacityUpgradePredicateFnWithDRA(drainIdx, gpuRes, api.DefaultGPUDRADeviceClass)(pendingTask, ssn.Nodes["source"]); err == nil {
			t.Fatalf("expected drain predicate to reject opaque pod on draining DRA node")
		}

		// Scalar KEP-5004 GPU hold with NO DRACounts must still reject opaque and
		// unresolved foreign DRA pods even when gpuDraDeviceClass is opted out ("")
		// or the node's KEP-5004 alias uses a custom DeviceClass.
		for _, tc := range []struct {
			name        string
			nodeClass   string
			configClass string
		}{
			{name: "opt_out_pairing", nodeClass: api.DefaultGPUDRADeviceClass, configClass: ""},
			{name: "custom_kep5004_class", nodeClass: "custom-gpu.example.com", configClass: api.DefaultGPUDRADeviceClass},
		} {
			kepNode := api.NewNodeInfo(&v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "kep-hold-" + tc.name},
				Status: v1.NodeStatus{
					Allocatable: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
					Capacity: v1.ResourceList{
						v1.ResourceCPU:    resource.MustParse("64"),
						v1.ResourceMemory: resource.MustParse("256Gi"),
						v1.ResourcePods:   resource.MustParse("110"),
					},
				},
			})
			kepNode.SetDRAExtendedResources(api.DRAExtendedResources{
				api.GPUResourceName: {DeviceClass: tc.nodeClass, Capacity: 8, Allocated: 0},
			})
			kepNode.SetDRADeviceClasses(api.DRADeviceClasses{tc.nodeClass: {Capacity: 8}})

			scalarHoldIdx := newCapacityUpgradeIndex()
			scalarHoldIdx.addHold(kepNode.Name, capacityHold{
				Move: "m-scalar", Group: "default/pg-scalar", Nodes: []string{kepNode.Name},
				Movers: []string{"uid-scalar-mover"}, Identity: map[string]string{"app": "scalar-mover"},
				Gpus: 8, Until: testNow.Add(time.Hour).UTC().Format(time.RFC3339),
			})
			pred := capacityUpgradePredicateFnWithDRA(scalarHoldIdx, gpuRes, tc.configClass)
			if err := pred(pendingTask, kepNode); err == nil {
				t.Fatalf("%s: opaque foreign DRA pod admitted onto KEP-5004 node despite all 8 GPUs held", tc.name)
			}

			// Unresolved foreign DRA pod must also be rejected.
			tmpl := "tmpl-foreign"
			unresForeign := api.NewTaskInfo(&v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "foreign-unres", UID: "u-foreign-unres", Labels: map[string]string{"app": "other"}},
				Spec:       v1.PodSpec{ResourceClaims: []v1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: &tmpl}}},
			})
			if err := pred(unresForeign, kepNode); err == nil {
				t.Fatalf("%s: unresolved foreign DRA pod admitted onto KEP-5004 node despite all 8 GPUs held", tc.name)
			}
		}
	})

	t.Run("ten_member_heterogeneous_scalar_gang_no_dfs_exhaustion", func(t *testing.T) {
		nicRes := v1.ResourceName("example.com/nic")
		buildTenNodeWorld := func(restrictedName string) (*fixture, []*api.TaskInfo) {
			f := newFixture(t)
			for i := 0; i < 10; i++ {
				n := tierNode(fmt.Sprintf("target-%02d", i), "reserved", "z").Node.DeepCopy()
				n.Status.Allocatable[gpuRes] = resource.MustParse("1")
				n.Status.Capacity[gpuRes] = resource.MustParse("1")
				if i == 0 {
					n.Status.Allocatable[nicRes] = resource.MustParse("1")
					n.Status.Capacity[nicRes] = resource.MustParse("1")
				}
				f.addNode(api.NewNodeInfo(n))
			}
			src := tierNode("source", "on-demand", "z").Node.DeepCopy()
			src.Status.Allocatable[gpuRes] = resource.MustParse("16")
			src.Status.Capacity[gpuRes] = resource.MustParse("16")
			src.Status.Allocatable[nicRes] = resource.MustParse("1")
			src.Status.Capacity[nicRes] = resource.MustParse("1")
			f.addNode(api.NewNodeInfo(src))

			pods := make([]*v1.Pod, 0, 10)
			restricted := tierPod(restrictedName, "source", "gang", 1, -6, time.Hour)
			restricted.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("16Gi")
			restricted.Spec.Containers[0].Resources.Requests[nicRes] = resource.MustParse("1")
			pods = append(pods, restricted)
			for i := 0; i < 9; i++ {
				flex := tierPod(fmt.Sprintf("b-flex-%02d", i), "source", "gang", 1, -6, time.Hour)
				flex.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("17Gi")
				pods = append(pods, flex)
			}
			job := f.placeGroup(t, 10, nil, pods...)
			movers := make([]*api.TaskInfo, 0, len(job.Tasks))
			for _, ti := range job.Tasks {
				movers = append(movers, ti)
			}
			return f, movers
		}

		// Case 1: planner-aligned fast path (a-restricted planned end-to-end across 10 targets).
		f, _ := buildTenNodeWorld("a-restricted")
		conf := liveConf()
		store := newMemStore(f)
		plans := f.startOnly(t, conf, store)
		if len(plans) != 1 || len(plans[0].nodes) != 10 {
			t.Fatalf("a-restricted: expected 10-target plan, got %+v", plans)
		}
		steps, victims := f.advance(conf, store, testNow.Add(time.Second), nil)
		if len(victims) != 10 {
			t.Fatalf("a-restricted: 10-member heterogeneous scalar gang stalled in moversFit: victims=%d steps=%+v", len(victims), steps)
		}

		// Case 2: MRV fallback (z-restricted sorts AFTER all 9 flexible movers by both
		// name and memory, so greedy fast-path fails and MRV immediately places it first).
		f2, movers2 := buildTenNodeWorld("z-restricted")
		targetNames := make([]string, 10)
		for i := 0; i < 10; i++ {
			targetNames[i] = fmt.Sprintf("target-%02d", i)
		}
		move := &capacityUpgradeMove{
			id:   "m-ten-mrv",
			hold: capacityHold{Move: "m-ten-mrv", Nodes: targetNames, Gpus: 10},
		}
		if !moversFit(move, f2.nodes, movers2, nil, gpuRes, api.DefaultGPUDRADeviceClass, nil) {
			t.Fatalf("z-restricted: MRV moversFit failed on feasible 10-member heterogeneous gang")
		}
	})

	t.Run("multi_hold_joint_physical_coverage_across_opt_out_and_custom_kep5004_alias", func(t *testing.T) {
		customClass := "custom-gpu.example.com"
		for _, tc := range []struct {
			name        string
			configClass *string
		}{
			{name: "opt_out_empty_pairing", configClass: ptr.To("")},
			{name: "default_pairing_vs_custom_alias", configClass: ptr.To(api.DefaultGPUDRADeviceClass)},
		} {
			f := newFixture(t)
			mkCustomKEPNode := func(name, tier string) *api.NodeInfo {
				raw := tierNode(name, tier, "z").Node.DeepCopy()
				delete(raw.Status.Allocatable, gpuRes)
				delete(raw.Status.Capacity, gpuRes)
				n := api.NewNodeInfo(raw)
				n.SetDRAExtendedResources(api.DRAExtendedResources{
					gpuRes: {DeviceClass: customClass, Capacity: 8, Allocated: 0},
				})
				n.SetDRADeviceClasses(api.DRADeviceClasses{customClass: {Capacity: 8}})
				return f.addNode(n)
			}
			target := mkCustomKEPNode("res-custom", "reserved")
			source := mkCustomKEPNode("od-custom", "on-demand")

			// Mover A: 4 scalar GPUs.
			podA := tierPod("mover-a", source.Name, "app-a", 4, -6, time.Hour)
			f.placeGroup(t, 1, nil, podA)

			// Mover B: 1 scalar GPU + 3 explicit custom-class GPUs (4 physical GPUs total).
			podB := tierPod("mover-b", source.Name, "app-b", 1, -6, time.Hour)
			podB.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: ptr.To("custom-tpl")}}
			podB.Status.ResourceClaimStatuses = []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: ptr.To("mover-b-gpu")}}
			jobB := f.placeGroup(t, 1, nil, podB)
			for _, task := range jobB.Tasks {
				source.RemoveTask(task)
				task.DRAResreq = map[string]*api.DRAResource{customClass: {Count: 3}}
				task.ResourceClaimKeys = []string{"default/mover-b-gpu"}
				task.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
					"default/mover-b-gpu": {customClass: {Count: 3}},
				}
				if err := source.AddTask(task); err != nil {
					t.Fatal(err)
				}
			}

			conf := liveConf()
			conf.GpuDraDeviceClass = tc.configClass
			conf.MaxPodMoves = 4
			store := newMemStore(f)
			plans := f.startOnly(t, conf, store)
			if len(plans) != 2 {
				t.Fatalf("%s: expected 2 valid plans sharing 8 physical GPUs, got %+v", tc.name, plans)
			}

			// Simulate a 1-GPU in-flight pod taking 1 physical GPU on target (leaving 7 idle < 8 held).
			bystander := tierPod("bystander", target.Name, "other", 1, 0, time.Minute)
			f.placeGroup(t, 1, nil, bystander)

			steps, victims := f.advance(conf, store, testNow.Add(time.Second), nil)
			if len(victims) != 0 {
				t.Fatalf("%s: evicted %d movers requiring 8 physical GPUs with only 7 idle: steps=%+v", tc.name, len(victims), steps)
			}

			// Also verify subtractHoldFromIdle decrements customClass draIdle by the scalar holds (5) + DRA holds (3) -> 0.
			idle, draIdle := nodeIdleWithDRA(target)
			subtractHoldFromIdle(target, idle, draIdle, f.index(), gpuRes, conf.gpuDraDeviceClass())
			if idle.Get(gpuRes) != 0 || draIdle[customClass] != 0 {
				t.Fatalf("%s: subtractHoldFromIdle left unheld physical GPUs: scalar=%v dra=%d, want 0 and 0", tc.name, idle.Get(gpuRes), draIdle[customClass])
			}

			// Once the bystander leaves (8 idle == 8 held), both movers advance cleanly!
			for _, task := range target.Tasks {
				if task.Name == "bystander" {
					target.RemoveTask(task)
					break
				}
			}
			steps2, victims2 := f.advance(conf, store, testNow.Add(2*time.Second), nil)
			if len(victims2) != 2 {
				t.Fatalf("%s: expected both movers to evict once 8 physical GPUs are idle, got victims=%d steps=%+v", tc.name, len(victims2), steps2)
			}
		}
	})

	t.Run("cross_strategy_mismatched_dra_pairing_preserves_scalar_and_dra_holds", func(t *testing.T) {
		// Producer (capacityUpgrade) opted out ("") places a hybrid mover needing
		// 4 scalar GPUs + 4 explicit gpu.nvidia.com GPUs onto a hybrid reserved node
		// (8 scalar + 8 separate explicit DRA GPUs), writing Gpus=4, ScalarGpus=4,
		// DRACounts[gpu.nvidia.com]=4.
		f := newFixture(t)
		target := f.addNode(tierNode("hybrid-target", "reserved", "z"))
		target.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 8}})
		moverSrc := f.addNode(tierNode("mover-src", "on-demand", "z"))
		moverSrc.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 8}})
		drainSrc := f.addNode(tierNode("drain-src", "on-demand", "z"))

		hybridMover := tierPod("hybrid-mover", moverSrc.Name, "hybrid-app", 4, -6, time.Hour)
		hybridMover.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "gpu", ResourceClaimTemplateName: ptr.To("gpu-tpl")}}
		hybridMover.Status.ResourceClaimStatuses = []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: ptr.To("hybrid-mover-gpu")}}
		moverJob := f.placeGroup(t, 1, nil, hybridMover)
		for _, task := range moverJob.Tasks {
			moverSrc.RemoveTask(task)
			task.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 4}}
			task.ResourceClaimKeys = []string{"default/hybrid-mover-gpu"}
			task.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
				"default/hybrid-mover-gpu": {api.DefaultGPUDRADeviceClass: {Count: 4}},
			}
			if err := moverSrc.AddTask(task); err != nil {
				t.Fatal(err)
			}
		}

		cuConf := liveConf()
		cuConf.GpuDraDeviceClass = ptr.To("") // capacityUpgrade opted out of DRA pairing
		store := newMemStore(f)
		plans := f.startOnly(t, cuConf, store)
		if len(plans) != 1 {
			t.Fatalf("expected 1 hybrid capacityUpgrade plan, got %+v", plans)
		}
		idx := f.index()
		holds := idx.holds[target.Name]
		if len(holds) != 1 || holds[0].Gpus != 4 || holds[0].ScalarGpus == nil || *holds[0].ScalarGpus != 4 || holds[0].DRACounts[api.DefaultGPUDRADeviceClass] != 4 {
			t.Fatalf("expected persisted hold Gpus=4 ScalarGpus=4 DRACounts=4, got %+v", holds)
		}

		// Two independent 3-scalar-GPU pods on drain-src (total 6 scalar GPUs > 4 unheld on hybrid-target).
		f.placeGroup(t, 1, nil, tierPod("v1", drainSrc.Name, "v1-app", 3, -6, time.Hour))
		f.placeGroup(t, 1, nil, tierPod("v2", drainSrc.Name, "v2-app", 3, -6, time.Hour))

		// Consumer (gpuFragmentation) runs with DEFAULT gpu.nvidia.com pairing and the
		// real hold predicate: cumulative ledger must still see 4 scalar GPUs held,
		// so draining BOTH 3-GPU pods (6 scalar GPUs) onto hybrid-target MUST be refused!
		gfConf := newGpuFragmentationConf()
		gfConf.DryRun = false
		gfConf.CrossPool = true
		holdPred := capacityUpgradePredicateFnWithDRA(idx, gpuRes, "")
		drains := planGpuFragmentationDrains(f.nodes, f.jobs, f.running, gfConf, idx, testNow, func(task *api.TaskInfo, node *api.NodeInfo) error {
			return holdPred(probeTask(task), node)
		})
		if len(drains) != 0 {
			t.Fatalf("drain overbooked capacityUpgrade scalar hold across mismatched DRA pairings: %+v", drains)
		}

		// Positive control: a single 4-scalar-GPU pod DOES fit into the 4 unheld scalar GPUs.
		f2 := newFixture(t)
		t2 := f2.addNode(tierNode("hybrid-target", "reserved", "z"))
		t2.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 8}})
		s2 := f2.addNode(tierNode("drain-src", "on-demand", "z"))
		f2.placeGroup(t, 1, nil, tierPod("fit-4", s2.Name, "fit-app", 4, -6, time.Hour))
		idx2 := newCapacityUpgradeIndex()
		idx2.addHold(t2.Name, holds[0])
		holdPred2 := capacityUpgradePredicateFnWithDRA(idx2, gpuRes, "")
		drains2 := planGpuFragmentationDrains(f2.nodes, f2.jobs, f2.running, gfConf, idx2, testNow, func(task *api.TaskInfo, node *api.NodeInfo) error {
			return holdPred2(probeTask(task), node)
		})
		if len(drains2) != 1 || drains2[0].source != "drain-src" || drains2[0].moves[0].destination != "hybrid-target" {
			t.Fatalf("expected 4-GPU pod to fit into 4 unheld scalar GPUs, got %+v", drains2)
		}

		// Reverse mismatch: producer used default gpu.nvidia.com pairing for a pure
		// 4-DRA-GPU hold (Gpus=4, ScalarGpus=0, DRACounts[gpu.nvidia.com]=4); consumer
		// opted out ("") must still see ScalarGpus=0 (all 8 scalar GPUs remain free!).
		zero := 0.0
		idx3 := newCapacityUpgradeIndex()
		idx3.addHold(t2.Name, capacityHold{
			Move: "m-pure-dra", Group: "default/pg-dra", Nodes: []string{t2.Name},
			Movers: []string{"uid-dra"}, Identity: map[string]string{"app": "dra"},
			Gpus: 4, ScalarGpus: &zero, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 4},
			Until: testNow.Add(time.Hour).UTC().Format(time.RFC3339),
		})
		if got := idx3.outstandingScalar(t2.Name, ""); got != 0 {
			t.Fatalf("reverse mismatch: expected outstandingScalar=0 for pure DRA hold with ScalarGpus=0, got %v", got)
		}
	})

	t.Run("secondary_kep5004_scalar_nic_mover_displaces_and_advances", func(t *testing.T) {
		const nicRes v1.ResourceName = "example.com/nic"
		const nicClass = "nic.example.com"

		f := newFixture(t)
		spot := f.addNode(tierNode("spot-nic-src", "spot", "zone-a"))
		res := f.addNode(tierNode("res-nic-dst", "reserved", "zone-a"))
		for _, n := range []*api.NodeInfo{spot, res} {
			n.Allocatable.SetScalar(nicRes, 1000)
			n.Idle.SetScalar(nicRes, 1000)
			n.DRAExtendedResources = map[v1.ResourceName]api.DRAExtendedResource{
				api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 8},
				nicRes:              {DeviceClass: nicClass, Capacity: 1},
			}
			n.SetDRADeviceClasses(api.DRADeviceClasses{
				api.DefaultGPUDRADeviceClass: {Capacity: 8},
				nicClass:                     {Capacity: 1},
			})
		}

		// Displaceable filler on reserved holds 1 scalar NIC + 1 explicit DRA GPU.
		fillerPod := tierPod("nic-filler", res.Name, "pg-filler", 0, -9, time.Hour)
		fillerPod.Spec.Containers[0].Resources.Requests[nicRes] = resource.MustParse("1")
		fillerPod.Spec.Containers[0].Resources.Limits = v1.ResourceList{nicRes: resource.MustParse("1")}
		fillerJob := f.placeGroup(t, 1, nil, fillerPod)
		var fillerTask *api.TaskInfo
		for _, tk := range fillerJob.Tasks {
			res.RemoveTask(tk)
			tk.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 1}}
			if err := res.AddTask(tk); err != nil {
				t.Fatal(err)
			}
			fillerTask = tk
		}

		// Mover on spot needs 4 explicit DRA GPUs + 1 SCALAR KEP-5004 NIC.
		moverPod := tierPod("mover-scalar-nic", spot.Name, "pg-mover-nic", 0, -4, time.Hour)
		moverPod.Spec.Containers[0].Resources.Requests[nicRes] = resource.MustParse("1")
		moverPod.Spec.Containers[0].Resources.Limits = v1.ResourceList{nicRes: resource.MustParse("1")}
		moverJob := f.placeGroup(t, 1, nil, moverPod)
		for _, tk := range moverJob.Tasks {
			spot.RemoveTask(tk)
			tk.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 4}}
			if err := spot.AddTask(tk); err != nil {
				t.Fatal(err)
			}
		}

		conf := liveConf()
		conf.MaxDisplacedPriority = ptr.To(int32(-8))
		store := newMemStore(f)
		plans := f.startOnly(t, conf, store)
		if len(plans) != 1 || len(plans[0].displaced[res.Name]) != 1 {
			t.Fatalf("expected 1 plan displacing scalar NIC filler, got %+v", plans)
		}
		idx := f.index()
		if got := idx.outstandingDRAClass(res.Name, nicClass); got != 1 {
			t.Fatalf("expected hold to persist secondary KEP-5004 scalar NIC as DRACounts[%s]=1, got %d", nicClass, got)
		}
		// Step 1: advance must NOT see targetsIdle while scalar NIC filler runs;
		// it must evict the filler instead of stalling in moversFit.
		steps := advanceCapacityUpgradeMoves(idx, f.nodes, f.jobs, conf, testNow, nil)
		if len(steps) != 1 || steps[0].outcome != "displacing" || len(steps[0].displaced) != 1 || steps[0].displaced[0].Name != "nic-filler" {
			t.Fatalf("expected advance to evict scalar NIC filler, got %+v", steps)
		}
		// Step 2: once filler exits, targetsIdle flips true and advance evicts mover.
		res.RemoveTask(fillerTask)
		delete(fillerJob.Tasks, fillerTask.UID)
		steps2 := advanceCapacityUpgradeMoves(idx, f.nodes, f.jobs, conf, testNow, nil)
		if len(steps2) != 1 || steps2[0].outcome != "evicting" || len(steps2[0].movers) != 1 || steps2[0].movers[0].Name != "mover-scalar-nic" {
			t.Fatalf("expected advance to evict mover once scalar NIC freed, got %+v", steps2)
		}
	})

	t.Run("hybrid_node_makeRoom_and_displacedToEvict_skip_unrelated_legacy_gpu_pods", func(t *testing.T) {
		f := newFixture(t)
		spot := f.addNode(tierNode("spot-hyb", "spot", "zone-a"))
		res := f.addNode(tierNode("res-hyb", "reserved", "zone-a"))
		// Hybrid non-aliased nodes: separate legacy nvidia.com/gpu (8) and DRA gpu.nvidia.com (2).
		spot.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 4}})
		res.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 2}})

		// a-legacy sorts before z-dra alphabetically at the same priority (-9),
		// but holds ONLY legacy scalar GPUs (cannot satisfy a DRA-only shortage).
		legacyJob := f.placeGroup(t, 1, nil, tierPod("a-legacy", res.Name, "pg-legacy", 2, -9, time.Hour))
		var legacyTask *api.TaskInfo
		for _, tk := range legacyJob.Tasks {
			legacyTask = tk
		}
		draJob := f.placeGroup(t, 1, nil, tierPod("z-dra", res.Name, "pg-zdra", 0, -9, time.Hour))
		var draTask *api.TaskInfo
		for _, tk := range draJob.Tasks {
			res.RemoveTask(tk)
			tk.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 2}}
			if err := res.AddTask(tk); err != nil {
				t.Fatal(err)
			}
			draTask = tk
		}

		moverJob := f.placeGroup(t, 1, nil, tierPod("dra-mover", spot.Name, "pg-mover", 0, -4, time.Hour))
		var moverTask *api.TaskInfo
		for _, tk := range moverJob.Tasks {
			spot.RemoveTask(tk)
			tk.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 2}}
			if err := spot.AddTask(tk); err != nil {
				t.Fatal(err)
			}
			moverTask = tk
		}

		conf := liveConf()
		conf.MaxDisplacedPriority = ptr.To(int32(-8))
		plans := planCapacityUpgrades(f.nodes, f.jobs, f.running, conf, f.index(), testNow, nil, nil)
		if len(plans) != 1 {
			t.Fatalf("expected 1 plan, got %+v", plans)
		}
		displaced := plans[0].displaced[res.Name]
		if len(displaced) != 1 || displaced[0].Name != "z-dra" {
			t.Fatalf("expected makeRoom to displace ONLY z-dra (skipping unrelated a-legacy), got %+v", displaced)
		}

		// Even if a persisted hold listed BOTH a-legacy and z-dra, displacedToEvict
		// must skip a-legacy because releasing it does not improve the DRA hold.
		zero := 0.0
		idx := newCapacityUpgradeIndex()
		idx.addHold(res.Name, capacityHold{
			Move: "m-hyb", Group: "default/pg-mover", Nodes: []string{res.Name},
			Movers:    []string{string(moverTask.Pod.UID)},
			Displaced: []string{string(legacyTask.Pod.UID), string(draTask.Pod.UID)},
			Identity:  map[string]string{"app": "mover"},
			Gpus:      2, ScalarGpus: &zero, DRACounts: map[string]int64{api.DefaultGPUDRADeviceClass: 2},
			Until: testNow.Add(time.Hour).UTC().Format(time.RFC3339),
		})
		evict := displacedToEvict(idx, idx.moves["m-hyb"], f.nodes, f.jobs, []*api.TaskInfo{moverTask}, api.GPUResourceName, api.DefaultGPUDRADeviceClass, nil)
		if len(evict) != 1 || evict[0].Name != "z-dra" {
			t.Fatalf("expected displacedToEvict to evict ONLY z-dra, got %+v", evict)
		}
	})

	t.Run("overlapping_device_class_blocked_by_scalar_kep5004_gpu_hold", func(t *testing.T) {
		node := api.NewNodeInfo(&v1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "res-overlap"},
			Status: v1.NodeStatus{
				Allocatable: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
				Capacity: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("64"),
					v1.ResourceMemory: resource.MustParse("256Gi"),
					v1.ResourcePods:   resource.MustParse("110"),
				},
			},
		})
		node.SetDRAExtendedResources(api.DRAExtendedResources{
			api.GPUResourceName: {DeviceClass: api.DefaultGPUDRADeviceClass, Capacity: 1},
		})
		node.SetDRADeviceClasses(api.DRADeviceClasses{
			api.DefaultGPUDRADeviceClass: {Capacity: 1, OverlapsOtherClass: true},
			"gpu.alt":                    {Capacity: 1, OverlapsOtherClass: true},
			"nic.disjoint":               {Capacity: 1, OverlapsOtherClass: false},
		})

		// 1. resourcesFitNode fails closed for scalar KEP-5004 GPU on overlapping class.
		scalarNeed := api.NewResource(v1.ResourceList{api.GPUResourceName: resource.MustParse("1")})
		idle, draIdle := nodeIdleWithDRA(node)
		if resourcesFitNode(node, scalarNeed, nil, idle, draIdle, api.GPUResourceName, api.DefaultGPUDRADeviceClass) {
			t.Fatalf("expected resourcesFitNode to fail closed on overlapping KEP-5004 GPU class")
		}

		// 2. Existing scalar KEP-5004 GPU hold must reject explicit bystander requesting
		// overlapping class "gpu.alt", while still allowing disjoint "nic.disjoint".
		idx := newCapacityUpgradeIndex()
		idx.addHold(node.Name, capacityHold{
			Move: "m-scalar-overlap", Group: "default/pg-scalar", Nodes: []string{node.Name},
			Movers: []string{"uid-scalar"}, Identity: map[string]string{"app": "scalar"},
			Gpus: 1, Until: testNow.Add(time.Hour).UTC().Format(time.RFC3339),
		})
		pred := capacityUpgradePredicateFnWithDRA(idx, api.GPUResourceName, api.DefaultGPUDRADeviceClass)

		altBystander := api.NewTaskInfo(tierPod("alt-bystander", "", "pg-alt", 0, 0, time.Hour))
		altBystander.DRAResreq = map[string]*api.DRAResource{"gpu.alt": {Count: 1}}
		if err := pred(altBystander, node); err == nil {
			t.Fatalf("expected overlapping gpu.alt bystander to be rejected against scalar KEP-5004 GPU hold")
		}

		disjointBystander := api.NewTaskInfo(tierPod("disjoint-bystander", "", "pg-disjoint", 0, 0, time.Hour))
		disjointBystander.DRAResreq = map[string]*api.DRAResource{"nic.disjoint": {Count: 1}}
		if err := pred(disjointBystander, node); err != nil {
			t.Fatalf("expected disjoint nic.disjoint bystander to be admitted, got %v", err)
		}
	})

	t.Run("pinned_direct_claim_pending_pod_does_not_block_unrelated_node_upgrade", func(t *testing.T) {
		featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)

		claimA := &resourcev1.ResourceClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "claim-pinned-a"},
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{{
						Name: "gpu",
						Exactly: &resourcev1.ExactDeviceRequest{
							DeviceClassName: api.DefaultGPUDRADeviceClass,
							AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
							Count:           4,
						},
					}},
				},
			},
			Status: resourcev1.ResourceClaimStatus{
				Allocation: &resourcev1.AllocationResult{
					NodeSelector: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{{
							MatchExpressions: []v1.NodeSelectorRequirement{{
								Key:      "kubernetes.io/hostname",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{"reserved-a"},
							}},
						}},
					},
				},
			},
		}
		claimC := claimA.DeepCopy()
		claimC.Name = "claim-pinned-c"
		claimC.Status.Allocation.NodeSelector.NodeSelectorTerms[0].MatchExpressions[0].Values = []string{"reserved-c"}

		w := newDRAWorld()
		w.claims = append(w.claims, claimA, claimC)
		w.node("reserved-a", map[string]string{
			"kubernetes.io/hostname":      "reserved-a",
			"karpenter.sh/capacity-type":  "reserved",
			"topology.kubernetes.io/zone": "zone-a",
		})
		w.node("reserved-b", map[string]string{
			"kubernetes.io/hostname":      "reserved-b",
			"karpenter.sh/capacity-type":  "reserved",
			"topology.kubernetes.io/zone": "zone-a",
		})
		w.node("spot-1", map[string]string{
			"kubernetes.io/hostname":      "spot-1",
			"karpenter.sh/capacity-type":  "spot",
			"topology.kubernetes.io/zone": "zone-a",
		})
		// Pending high-priority pods in the SAME PodGroup with identical GPU counts
		// but distinct direct claims (verifies demand deduplication does not collapse them).
		pendingA := successorPod("hungry-a", "pg-hungry", 0, -2, testNow)
		pendingA.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "accel", ResourceClaimName: ptr.To("claim-pinned-a")}}
		pendingC := successorPod("hungry-c", "pg-hungry", 0, -2, testNow)
		pendingC.Spec.ResourceClaims = []v1.PodResourceClaim{{Name: "accel", ResourceClaimName: ptr.To("claim-pinned-c")}}
		w.run(pendingA, 0)
		w.pods = append(w.pods, pendingC)
		// Lower-priority mover on spot-1 wants 4 GPUs.
		w.run(tierPod("mover", "spot-1", "pg-mover", 4, -6, time.Hour), 4)

		ssn := w.open(t)
		for _, n := range ssn.Nodes {
			n.SetDRADeviceClasses(api.DRADeviceClasses{api.DefaultGPUDRADeviceClass: {Capacity: 8}})
		}
		for _, j := range ssn.Jobs {
			for _, tk := range j.Tasks {
				if tk.Name == "hungry-a" || tk.Name == "hungry-c" {
					tk.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: 4}}
				}
			}
		}

		demand := newUpgradeDemandWithDRA(ssn.Jobs, api.GPUResourceName, api.DefaultGPUDRADeviceClass, nil, nil, sessionPredicate())
		if len(demand.preemptors) != 2 {
			t.Fatalf("expected both pinned-claim pending pods kept distinct in demand, got %d", len(demand.preemptors))
		}
		if demand.reclaim(sessionTask(t, ssn, "hungry-a"), ssn.Nodes["reserved-b"]) {
			t.Fatalf("hungry-a is pinned to reserved-a and must NOT claim reserved-b")
		}
		if !demand.reclaim(sessionTask(t, ssn, "hungry-a"), ssn.Nodes["reserved-a"]) {
			t.Fatalf("hungry-a SHOULD claim reserved-a where its allocated claim is pinned")
		}
		plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), liveConf(), indexCapacityUpgrade(ssn.Nodes), testNow, sessionPredicate(), demand)
		if len(plans) != 1 || plans[0].nodes["reserved-b"] != 4 {
			t.Fatalf("expected mover to still upgrade onto unpinned reserved-b, got %+v", plans)
		}
	})
}
