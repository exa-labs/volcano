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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// The tests in this file run the strategies against nodes that serve
// nvidia.com/gpu through DRA (KEP-5004) rather than a device plugin: the
// node advertises no GPU, a ResourceSlice publishes its devices, and every
// running GPU pod holds the extended resource claim the scheduler made for
// it. The planners' fit checks go through the real predicates plugin.

const draDriver = "gpu.nvidia.com"

// draWorld is a session over DRA GPU nodes.
type draWorld struct {
	nodes  []*v1.Node
	pods   []*v1.Pod
	groups []*schedulingv1beta1.PodGroup
	claims []*resourcev1.ResourceClaim
	// devices counts the devices handed out per node, so each pod gets its own.
	devices map[string]int
	// tainted lists, per node, the indices of devices with a NoSchedule taint.
	tainted map[string][]int
}

func newDRAWorld() *draWorld {
	return &draWorld{devices: map[string]int{}, tainted: map[string][]int{}}
}

// taint puts a NoSchedule taint on the node's devices of the given indices,
// as a driver does for an unhealthy device after it was allocated: the pods
// holding them keep running. It turns on DRADeviceTaints.
func (w *draWorld) taint(t *testing.T, node string, devices ...int) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRADeviceTaints, true)
	w.tainted[node] = append(w.tainted[node], devices...)
}

// node adds an 8-GPU DRA node with the given labels.
func (w *draWorld) node(name string, labels map[string]string) {
	w.nodes = append(w.nodes, util.BuildNode(name, v1.ResourceList{
		"cpu":    *apiResource("64"),
		"memory": *apiResource("512Gi"),
		"pods":   *apiResource("110"),
	}, labels))
}

// run adds a pod to the world in its own PodGroup; a pod bound to a node gets
// an extended resource claim holding the node's next free devices.
func (w *draWorld) run(pod *v1.Pod, gpus int) {
	w.pods = append(w.pods, pod)
	group := pod.Annotations[schedulingv1beta1.KubeGroupNameAnnotationKey]
	phase := schedulingv1beta1.PodGroupRunning
	if pod.Spec.NodeName == "" {
		phase = schedulingv1beta1.PodGroupInqueue
	}
	w.groups = append(w.groups, util.BuildPodGroup(group, pod.Namespace, "default", 1, nil, phase))
	if pod.Spec.NodeName == "" {
		return
	}
	devices := make([]string, 0, gpus)
	for i := 0; i < gpus; i++ {
		devices = append(devices, fmt.Sprintf("gpu-%d", w.devices[pod.Spec.NodeName]))
		w.devices[pod.Spec.NodeName]++
	}
	w.claims = append(w.claims, util.BuildExtendedResourceClaim(pod, draDriver, pod.Spec.NodeName, devices...))
}

// open opens a session over the world with the predicates plugin serving
// nvidia.com/gpu through DRA, and points the strategies at it. The nodes and
// PodGroups are also written to the fake API server, for the strategies'
// stamps.
func (w *draWorld) open(t *testing.T) *framework.Session {
	t.Helper()
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
	slices := make([]*resourcev1.ResourceSlice, 0, len(w.nodes))
	for _, node := range w.nodes {
		slice := util.BuildGPUResourceSlice(node.Name, draDriver, 8)
		for _, i := range w.tainted[node.Name] {
			slice.Spec.Devices[i].Taints = []resourcev1.DeviceTaint{{Key: "example.com/unhealthy", Effect: resourcev1.DeviceTaintEffectNoSchedule}}
		}
		slices = append(slices, slice)
	}
	trueValue := true
	test := &uthelper.TestCommonStruct{
		Plugins:        map[string]framework.PluginBuilder{predicates.PluginName: predicates.New},
		Nodes:          w.nodes,
		Pods:           w.pods,
		PodGroups:      w.groups,
		Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("default", 1, nil)},
		DeviceClasses:  []*resourcev1.DeviceClass{util.BuildExtendedResourceDeviceClass(draDriver, draDriver, string(gpuRes))},
		ResourceSlices: slices,
		ResourceClaims: w.claims,
	}
	ssn := test.RegisterSession([]conf.Tier{{Plugins: []conf.PluginOption{{
		Name:             predicates.PluginName,
		EnabledPredicate: &trueValue,
		Arguments: framework.Arguments{
			predicates.DynamicResourceAllocationEnable: true,
			predicates.DRAExtendedResourceEnable:       true,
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
	for _, node := range ssn.Nodes {
		if got := node.Allocatable.Get(gpuRes); got != 8000 {
			t.Fatalf("node %s: want 8 DRA GPUs allocatable, got %v", node.Name, got/1000)
		}
	}
	Session = ssn
	t.Cleanup(func() {
		Session = nil
		sessionCapacityUpgrade = nil
	})
	return ssn
}

// runningTasks lists the session's running tasks by pod name.
func runningTasks(ssn *framework.Session) map[string]*api.TaskInfo {
	tasks := map[string]*api.TaskInfo{}
	for _, job := range ssn.Jobs {
		for _, task := range job.Tasks {
			if task.Status == api.Running {
				tasks[task.Name] = task
			}
		}
	}
	return tasks
}

// runningByUID lists the session's running tasks by pod UID, as the
// strategies get them.
func runningByUID(ssn *framework.Session) map[types.UID]*api.TaskInfo {
	running := map[types.UID]*api.TaskInfo{}
	for _, task := range runningTasks(ssn) {
		running[task.Pod.UID] = task
	}
	return running
}

// sessionTask returns the session's task of the named pod.
func sessionTask(t *testing.T, ssn *framework.Session, name string) *api.TaskInfo {
	t.Helper()
	for _, job := range ssn.Jobs {
		for _, task := range job.Tasks {
			if task.Name == name {
				return task
			}
		}
	}
	t.Fatalf("no task %s in the session", name)
	return nil
}

// A running pod on a DRA node is repacked like one on a device-plugin node:
// its probe does not inherit the pod's own extended resource claim.
func TestGpuFragmentationRepacksDRAExtendedResourcePod(t *testing.T) {
	w := newDRAWorld()
	pool := map[string]string{"karpenter.sh/nodepool": testPool}
	w.node("source", pool)
	w.node("dest", pool)
	w.run(gpuPod("victim", "source", 1, nil, nil, true), 1)
	w.run(gpuPod("resident", "dest", 3, nil, nil, true), 3)
	ssn := w.open(t)

	probe := probeTask(sessionTask(t, ssn, "victim"))
	if err := ssn.PrePredicateFn(probe); err != nil {
		t.Fatalf("probe PrePredicate: %v", err)
	}
	if err := ssn.PredicateFn(probe, ssn.Nodes["dest"]); err != nil {
		t.Errorf("probe of the victim on dest: %v", err)
	}

	running := runningTasks(ssn)
	tasks := make([]*api.TaskInfo, 0, len(running))
	for _, task := range running {
		tasks = append(tasks, task)
	}
	RegisteredStrategyConfigs[GpuFragmentationStrategy] = map[string]interface{}{"dryRun": false}
	t.Cleanup(func() { delete(RegisteredStrategyConfigs, GpuFragmentationStrategy) })
	victims := victimsFnForGpuFragmentation(tasks)
	if len(victims) != 1 || victims[0].Name != "victim" {
		t.Fatalf("want victim repacked onto dest, got %v", names(victims))
	}
	if got := len(ssn.Nodes["source"].Tasks); got != 1 {
		t.Fatalf("the probe must not change the session: source holds %d tasks", got)
	}
}

// A running pod on a DRA spot node moves to an idle DRA reserved node.
func TestCapacityUpgradeMovesDRAExtendedResourcePod(t *testing.T) {
	w := newDRAWorld()
	w.node("spot-1", map[string]string{"karpenter.sh/nodepool": testPool, zoneLabel: "a", capacityTypeLabel: "spot"})
	w.node("reserved-1", map[string]string{"karpenter.sh/nodepool": testPool, zoneLabel: "a", capacityTypeLabel: "reserved"})
	w.run(tierPod("train", "spot-1", "pg-train", 1, -4, time.Hour), 1)
	ssn := w.open(t)

	plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), newCapacityUpgradeConf(), indexCapacityUpgrade(ssn.Nodes), testNow, sessionPredicate(), nil)
	if len(plans) != 1 || plans[0].nodes["reserved-1"] != 1 {
		t.Fatalf("want train moved to reserved-1, got %+v", plans)
	}
}

// capacityTiers adds a DRA spot node and a DRA reserved node in one zone.
func (w *draWorld) capacityTiers() {
	w.node("spot-1", map[string]string{"karpenter.sh/nodepool": testPool, zoneLabel: "a", capacityTypeLabel: "spot"})
	w.node("reserved-1", map[string]string{"karpenter.sh/nodepool": testPool, zoneLabel: "a", capacityTypeLabel: "reserved"})
}

// fillers runs count one-GPU pods at the given priority on node, each in its
// own PodGroup and holding its own device.
func (w *draWorld) fillers(node string, count int, priority int32, annotations map[string]string) {
	for i := 0; i < count; i++ {
		name := fmt.Sprintf("filler-%s-%d", node, i)
		pod := tierPod(name, node, "pg-"+name, 1, priority, time.Hour)
		for key, value := range annotations {
			pod.Annotations[key] = value
		}
		w.run(pod, 1)
	}
}

// On a full DRA reserved node, the pods below the displaced-priority ceiling
// are room, as on a device-plugin node: the planner's predicate leaves
// device counts to the planner.
func TestCapacityUpgradeDisplacesOnDRAExtendedResourceNode(t *testing.T) {
	w := newDRAWorld()
	w.capacityTiers()
	w.run(tierPod("train", "spot-1", "pg-train", 4, -4, time.Hour), 4)
	w.fillers("reserved-1", 8, -9, nil)
	ssn := w.open(t)

	if err := sessionPredicate()(sessionTask(t, ssn, "train"), ssn.Nodes["reserved-1"], false); err != nil {
		t.Errorf("train on reserved-1: %v", err)
	}
	plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), displacingConf(-9), indexCapacityUpgrade(ssn.Nodes), testNow, sessionPredicate(), nil)
	if len(plans) != 1 || plans[0].nodes["reserved-1"] != 4 {
		t.Fatalf("want train placed over the fillers on reserved-1, got %+v", plans)
	}
	if displaced := displacedNames(plans[0]); len(displaced) != 4 {
		t.Fatalf("want 4 fillers displaced, got %v", displaced)
	}
}

// Pending work that preempt would place on a DRA node by evicting its
// lower-priority pods speaks for the node, as on a device-plugin node: the
// mover is not placed in its way.
func TestCapacityUpgradeDemandReclaimsDRAExtendedResourceNode(t *testing.T) {
	w := newDRAWorld()
	w.capacityTiers()
	w.run(tierPod("train", "spot-1", "pg-train", 1, -4, time.Hour), 1)
	w.fillers("reserved-1", 4, -9, map[string]string{schedulingv1beta1.PodPreemptable: "true"})
	w.run(successorPod("hungry-0", "pg-hungry", 8, -2, testNow), 0)
	ssn := w.open(t)

	predicate := sessionPredicate()
	victims := func(preemptor *api.TaskInfo, preemptees []*api.TaskInfo) []*api.TaskInfo {
		out := make([]*api.TaskInfo, 0, len(preemptees))
		for _, preemptee := range preemptees {
			if preemptee.Priority < preemptor.Priority {
				out = append(out, preemptee)
			}
		}
		return out
	}
	demand := newUpgradeDemand(ssn.Jobs, gpuRes, nil, victims, predicate)
	if got := names(demand.preemptors); len(got) != 1 || got[0] != "hungry-0" {
		t.Fatalf("want hungry-0 as the only preemptor, got %v", got)
	}
	if !demand.reclaim(sessionTask(t, ssn, "hungry-0"), ssn.Nodes["reserved-1"]) {
		t.Errorf("hungry-0 could reclaim reserved-1: 4 idle devices and 4 held by lower-priority preemptable pods")
	}
	plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), newCapacityUpgradeConf(), indexCapacityUpgrade(ssn.Nodes), testNow, predicate, demand)
	if len(plans) != 0 {
		t.Fatalf("want reserved-1 left to hungry-0, got %+v", plans)
	}
}

// A pod holding tainted devices is repacked like any other: the source is
// emptied, and its replacement gets healthy devices on the destination.
func TestGpuFragmentationRepacksPodOnTaintedDRADevices(t *testing.T) {
	w := newDRAWorld()
	pool := map[string]string{"karpenter.sh/nodepool": testPool}
	w.node("source", pool)
	w.node("dest", pool)
	w.run(gpuPod("victim", "source", 1, nil, nil, true), 1)
	w.run(gpuPod("resident", "dest", 3, nil, nil, true), 3)
	w.taint(t, "source", 0)
	ssn := w.open(t)

	source := ssn.Nodes["source"]
	if ok, names := source.Used.LessEqualWithResourcesName(source.Allocatable, api.Zero); !ok {
		t.Fatalf("source used exceeds allocatable for %v: used %s, allocatable %s", names, source.Used, source.Allocatable)
	}
	running := runningTasks(ssn)
	tasks := make([]*api.TaskInfo, 0, len(running))
	for _, task := range running {
		tasks = append(tasks, task)
	}
	RegisteredStrategyConfigs[GpuFragmentationStrategy] = map[string]interface{}{"dryRun": false}
	t.Cleanup(func() { delete(RegisteredStrategyConfigs, GpuFragmentationStrategy) })
	victims := victimsFnForGpuFragmentation(tasks)
	if len(victims) != 1 || victims[0].Name != "victim" {
		t.Fatalf("want victim repacked onto dest, got %v", names(victims))
	}
}

// taintedTarget builds reserved-1 with a pod above the displaced-priority
// ceiling on its 4 healthy devices and 4 one-GPU fillers below the ceiling on
// its 4 tainted ones. The fillers' devices cannot be given to anyone once
// freed, so displacing or preempting them makes no room.
func taintedTarget(t *testing.T, fillerAnnotations map[string]string) *draWorld {
	w := newDRAWorld()
	w.capacityTiers()
	w.run(tierPod("keeper", "reserved-1", "pg-keeper", 4, 0, time.Hour), 4)
	w.fillers("reserved-1", 4, -9, fillerAnnotations)
	w.taint(t, "reserved-1", 4, 5, 6, 7)
	return w
}

func TestCapacityUpgradeDoesNotDisplaceOnTaintedDRADevices(t *testing.T) {
	w := taintedTarget(t, nil)
	w.run(tierPod("train", "spot-1", "pg-train", 4, -4, time.Hour), 4)
	ssn := w.open(t)

	plans := planCapacityUpgrades(ssn.Nodes, ssn.Jobs, runningByUID(ssn), displacingConf(-9), indexCapacityUpgrade(ssn.Nodes), testNow, sessionPredicate(), nil)
	if len(plans) != 0 {
		t.Fatalf("want no move: displacing the fillers frees only tainted devices, got %+v with displaced %v", plans, displacedNames(plans[0]))
	}
}

func TestCapacityUpgradeDemandIgnoresTaintedDRADevices(t *testing.T) {
	w := taintedTarget(t, map[string]string{schedulingv1beta1.PodPreemptable: "true"})
	w.run(successorPod("hungry-0", "pg-hungry", 4, -2, testNow), 0)
	ssn := w.open(t)

	victims := func(preemptor *api.TaskInfo, preemptees []*api.TaskInfo) []*api.TaskInfo {
		out := make([]*api.TaskInfo, 0, len(preemptees))
		for _, preemptee := range preemptees {
			if preemptee.Priority < preemptor.Priority {
				out = append(out, preemptee)
			}
		}
		return out
	}
	demand := newUpgradeDemand(ssn.Jobs, gpuRes, nil, victims, sessionPredicate())
	if demand.reclaim(sessionTask(t, ssn, "hungry-0"), ssn.Nodes["reserved-1"]) {
		t.Errorf("hungry-0 cannot reclaim reserved-1: its only victims hold tainted devices")
	}
}

// A move's hold on a node is covered by what its movers there give back once
// evicted (targetsIdle, displacedToEvict), and movers on tainted devices give
// back nothing.
func TestCapacityUpgradeHoldsCountMoversOnTaintedDRADevices(t *testing.T) {
	w := taintedTarget(t, nil)
	ssn := w.open(t)

	node := ssn.Nodes["reserved-1"]
	running := runningTasks(ssn)
	keeper := running["keeper"]
	fillers := make([]*api.TaskInfo, 0, 4)
	for i := 0; i < 4; i++ {
		fillers = append(fillers, running[fmt.Sprintf("filler-reserved-1-%d", i)])
	}
	if got := moversGpu(fillers, node, gpuRes); got != 0 {
		t.Errorf("fillers on tainted devices give back no GPU, got %v", got/gpuMilli)
	}
	if got := moversGpu(append(fillers, keeper), node, gpuRes); got != 4*gpuMilli {
		t.Errorf("keeper on healthy devices gives back its 4 GPUs, got %v", got/gpuMilli)
	}
}
