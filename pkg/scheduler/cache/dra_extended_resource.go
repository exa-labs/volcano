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
	"math"
	"sort"

	v1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/dynamic-resource-allocation/cel"
	"k8s.io/dynamic-resource-allocation/deviceclass/extendedresourcecache"
	"k8s.io/dynamic-resource-allocation/structured"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	kubefeatures "k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
)

// SetDRAExtendedResourceEnabled turns on, or off, the accounting of extended
// resources that nodes serve through DRA. While it is on, every Snapshot
// recomputes each node's DRAExtendedResources first.
func (sc *SchedulerCache) SetDRAExtendedResourceEnabled(enabled bool) {
	sc.draExtendedResourceEnabled.Store(enabled)
}

// registerExtendedResourceCache feeds DeviceClass events to the DRA manager's
// resolver from extended resource names to device classes. kube-scheduler
// registers it in its own event handlers; without it the resolver stays empty,
// and the DRA plugin treats no extended resource as backed by DRA.
// The registration it returns, nil when there is none, lets the cache wait
// until the resolver has seen every DeviceClass.
func registerExtendedResourceCache(draManager fwk.SharedDRAManager, informerFactory informers.SharedInformerFactory) toolscache.ResourceEventHandlerRegistration {
	erCache, ok := draManager.DeviceClassResolver().(*extendedresourcecache.ExtendedResourceCache)
	if !ok || erCache == nil {
		// The DRAExtendedResource feature gate is off.
		return nil
	}
	registration, err := informerFactory.Resource().V1().DeviceClasses().Informer().AddEventHandler(erCache)
	if err != nil {
		klog.ErrorS(err, "Failed to register the extended resource cache for DeviceClasses")
		return nil
	}
	return registration
}

// draExtendedResourceState caches, across snapshots, which devices of a slice
// a device class selects, so CEL selectors run only when a slice or class changes.
type draExtendedResourceState struct {
	celCache *cel.Cache
	// matches is keyed by slice UID and resource version, then by class name
	// and resource version.
	matches map[draSliceClassKey][]string
}

type draSliceClassKey struct {
	sliceUID, sliceVersion, className, classVersion string
}

// refreshDRAExtendedResources sets DRAExtendedResources on every node of the
// cache. It runs under sc.Mutex, at the start of each Snapshot.
func (sc *SchedulerCache) refreshDRAExtendedResources() {
	var resources map[string]schedulingapi.DRAExtendedResources
	if sc.draExtendedResourceEnabled.Load() && sc.sharedDRAManager != nil {
		if sc.draExtendedResourceState == nil {
			sc.draExtendedResourceState = &draExtendedResourceState{
				celCache: cel.NewCache(10, cel.Features{
					EnableConsumableCapacity: utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRAConsumableCapacity),
					EnableListTypeAttributes: utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRAListTypeAttributes),
				}),
			}
		}
		var err error
		resources, err = sc.draExtendedResourceState.build(context.TODO(), sc.sharedDRAManager, sc.Nodes)
		if err != nil {
			// Keep what the nodes hold: dropping it would hand the devices
			// that tasks already use to no one and mark the nodes out of sync.
			klog.ErrorS(err, "Failed to compute extended resources served through DRA, keeping the previous ones")
			return
		}
	}
	for name, node := range sc.Nodes {
		node.SetDRAExtendedResources(resources[name])
	}
}

// build computes, for each node, the extended resources it serves through
// DRA: those a DeviceClass maps, that the node's own allocatable does not
// report, and that it publishes matching devices for.
func (s *draExtendedResourceState) build(ctx context.Context, draManager fwk.SharedDRAManager,
	nodes map[string]*schedulingapi.NodeInfo) (map[string]schedulingapi.DRAExtendedResources, error) {
	classes, err := draManager.DeviceClasses().List()
	if err != nil {
		return nil, err
	}
	// The class each extended resource name resolves to, as the DRA plugin resolves it.
	mapped := map[v1.ResourceName]*resourceapi.DeviceClass{}
	for _, class := range classes {
		if class.Spec.ExtendedResourceName == nil {
			continue
		}
		name := v1.ResourceName(*class.Spec.ExtendedResourceName)
		if resolved := draManager.DeviceClassResolver().GetDeviceClass(name); resolved != nil && resolved.Name == class.Name {
			mapped[name] = resolved
		}
	}
	if len(mapped) == 0 {
		s.matches = nil
		return nil, nil
	}
	names := make([]v1.ResourceName, 0, len(mapped))
	for name := range mapped {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })

	slices, err := draManager.ResourceSlices().ListWithDeviceTaintRules()
	if err != nil {
		return nil, err
	}
	slices = newestPoolGeneration(slices)
	incomplete := incompletePools(slices)
	// Only devices local to one node count: a device that several nodes can
	// reach (allNodes or a node selector) would otherwise be counted on each of
	// them. Such devices are left to the DRA plugin alone.
	byNode := map[string][]*resourceapi.ResourceSlice{}
	var perDevice []*resourceapi.ResourceSlice
	for _, slice := range slices {
		if ptr.Deref(slice.Spec.PerDeviceNodeSelection, false) {
			perDevice = append(perDevice, slice)
			continue
		}
		if nodeName := ptr.Deref(slice.Spec.NodeName, ""); nodeName != "" {
			byNode[nodeName] = append(byNode[nodeName], slice)
		}
	}

	matches := map[draSliceClassKey][]string{}
	// devices is, per node and name, the IDs of the devices that serve it.
	devices := map[string]map[v1.ResourceName]sets.Set[structured.DeviceID]{}
	// unusable holds the devices among them that the node offers no extended
	// resource claim. They are left out of the node's capacity, free or held.
	// One that a task's own claim holds for the task's request is counted with
	// that task (UnusableByTask), as its request counts it as used.
	//   - Tainted devices: the claims the DRA plugin generates carry no
	//     tolerations, so a NoSchedule or NoExecute taint keeps every task off
	//     the device, as the allocator does while the DRADeviceTaints feature
	//     is on.
	//   - Inexact devices: those of a pool not all of whose slices are seen,
	//     which the allocator skips whole, and those that consume shared
	//     counters, of which it may give fewer than there are. A count of
	//     them would offer what the allocator cannot give, and evicting
	//     their holders would make no room it can use, so none is offered.
	unusable := sets.New[structured.DeviceID]()
	taintsApply := utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRADeviceTaints)
	// inexact tells, per node, the names some of whose devices are inexact.
	inexact := map[string]sets.Set[v1.ResourceName]{}
	// owner tells which node and name a device serves. A device that the classes
	// of several names select serves only the first of them in name order, so
	// the node never offers it twice: the names' capacities add up to the
	// node's devices.
	type deviceOwner struct {
		node string
		name v1.ResourceName
	}
	owners := map[structured.DeviceID]deviceOwner{}

	for nodeName, node := range nodes {
		if node.Node == nil {
			continue
		}
		var served []v1.ResourceName
		for _, name := range names {
			if servesThroughDRA(node, name) {
				served = append(served, name)
			}
		}
		if len(served) == 0 {
			continue
		}
		candidates := append(append([]*resourceapi.ResourceSlice{}, byNode[nodeName]...), perDevice...)
		for _, slice := range candidates {
			for _, name := range served {
				class := mapped[name]
				for _, device := range s.matchingDevices(ctx, slice, class, matches) {
					if ptr.Deref(slice.Spec.PerDeviceNodeSelection, false) && deviceNodeName(slice, device) != nodeName {
						continue
					}
					id := structured.MakeDeviceID(slice.Spec.Driver, slice.Spec.Pool.Name, device)
					if _, owned := owners[id]; owned {
						// Already counted: a duplicate slice, or an earlier name's class.
						continue
					}
					owners[id] = deviceOwner{node: nodeName, name: name}
					if devices[nodeName] == nil {
						devices[nodeName] = map[v1.ResourceName]sets.Set[structured.DeviceID]{}
					}
					if devices[nodeName][name] == nil {
						devices[nodeName][name] = sets.New[structured.DeviceID]()
					}
					devices[nodeName][name].Insert(id)
					spec := sliceDevice(slice, device)
					if incomplete.Has(poolKey{slice.Spec.Driver, slice.Spec.Pool.Name}) || (spec != nil && len(spec.ConsumesCounters) > 0) {
						unusable.Insert(id)
						if inexact[nodeName] == nil {
							inexact[nodeName] = sets.New[v1.ResourceName]()
						}
						inexact[nodeName].Insert(name)
					}
					if taintsApply && hasUntoleratedTaint(spec) {
						unusable.Insert(id)
					}
				}
			}
		}
	}
	s.matches = matches

	// Devices that claims hold outside the requests of the node's tasks.
	claims, err := draManager.ResourceClaims().List()
	if err != nil {
		return nil, err
	}
	allocated := map[string]map[v1.ResourceName]sets.Set[structured.DeviceID]{}
	// unusableByTask counts, per node and name, the unusable devices each
	// task holds for its request.
	unusableByTask := map[string]map[v1.ResourceName]map[types.UID]int64{}
	// standIn counts, per task and name, the devices already left to the
	// task's request, across every extended resource claim its pod owns: the
	// request stands in for no more devices than it asks for, however many
	// claims hold them. Claims go in a fixed order, so the same devices stand
	// in on every snapshot.
	type standInKey struct {
		task types.UID
		name v1.ResourceName
	}
	standIn := map[standInKey]int64{}
	// taskNodes tells, by pod UID, the node each task is on, for the devices
	// a claim holds that no slice seen shows; built when the first is met.
	var taskNodes map[types.UID]string
	claims = append([]*resourceapi.ResourceClaim(nil), claims...)
	sort.Slice(claims, func(i, j int) bool {
		if claims[i].Namespace != claims[j].Namespace {
			return claims[i].Namespace < claims[j].Namespace
		}
		return claims[i].Name < claims[j].Name
	})
	for _, claim := range claims {
		if claim.Status.Allocation == nil {
			continue
		}
		for _, result := range claim.Status.Allocation.Devices.Results {
			if ptr.Deref(result.AdminAccess, false) {
				// Admin access does not take the device from anyone.
				continue
			}
			id := structured.MakeDeviceID(result.Driver, result.Pool, result.Device)
			owner, owned := owners[id]
			if !owned {
				// No slice seen of the newest generation of the device's pool
				// shows the device, as while the driver republishes the pool,
				// or no class selects it any more. The allocator cannot give
				// it, but the task whose request it stands in for still holds
				// it: it counts with the task as unusable, never as free.
				if claim.Annotations[resourceapi.ExtendedResourceClaimAnnotation] != "true" {
					continue
				}
				if taskNodes == nil {
					taskNodes = map[types.UID]string{}
					for nodeName, node := range nodes {
						for _, task := range node.Tasks {
							if task.Pod != nil {
								taskNodes[task.Pod.UID] = nodeName
							}
						}
					}
				}
				nodeName, name, task, request := heldOutsideSlices(claim, result, nodes, taskNodes, names, mapped)
				if task == nil {
					continue
				}
				key := standInKey{task: task.Pod.UID, name: name}
				if standIn[key] >= request {
					// Beyond the request: no node counts the device.
					continue
				}
				standIn[key]++
				if unusableByTask[nodeName] == nil {
					unusableByTask[nodeName] = map[v1.ResourceName]map[types.UID]int64{}
				}
				if unusableByTask[nodeName][name] == nil {
					unusableByTask[nodeName][name] = map[types.UID]int64{}
				}
				unusableByTask[nodeName][name][task.Pod.UID]++
				if incomplete.Has(poolKey{result.Driver, result.Pool}) {
					if inexact[nodeName] == nil {
						inexact[nodeName] = sets.New[v1.ResourceName]()
					}
					inexact[nodeName].Insert(name)
				}
				continue
			}
			if task, request := heldByTask(claim, nodes[owner.node], owner.name); request > 0 {
				key := standInKey{task: task.Pod.UID, name: owner.name}
				if standIn[key] < request {
					standIn[key]++
					if unusable.Has(id) {
						if unusableByTask[owner.node] == nil {
							unusableByTask[owner.node] = map[v1.ResourceName]map[types.UID]int64{}
						}
						if unusableByTask[owner.node][owner.name] == nil {
							unusableByTask[owner.node][owner.name] = map[types.UID]int64{}
						}
						unusableByTask[owner.node][owner.name][task.Pod.UID]++
					}
					continue
				}
			}
			if unusable.Has(id) {
				// Out of the capacity, so not allocated either.
				continue
			}
			if allocated[owner.node] == nil {
				allocated[owner.node] = map[v1.ResourceName]sets.Set[structured.DeviceID]{}
			}
			if allocated[owner.node][owner.name] == nil {
				allocated[owner.node][owner.name] = sets.New[structured.DeviceID]()
			}
			allocated[owner.node][owner.name].Insert(id)
		}
	}

	out := make(map[string]schedulingapi.DRAExtendedResources, len(devices))
	for nodeName, byName := range devices {
		res := schedulingapi.DRAExtendedResources{}
		for name, ids := range byName {
			res[name] = schedulingapi.DRAExtendedResource{
				DeviceClass:    mapped[name].Name,
				Capacity:       int64(ids.Difference(unusable).Len()),
				Allocated:      int64(allocated[nodeName][name].Len()),
				UnusableByTask: unusableByTask[nodeName][name],
				Inexact:        inexact[nodeName].Has(name),
			}
		}
		out[nodeName] = res
	}
	// A node whose tasks hold devices that no slice seen shows, and that
	// shows no other device for the name, serves the name too: those devices
	// count with their tasks.
	for nodeName, byName := range unusableByTask {
		for name, byTask := range byName {
			if _, found := out[nodeName][name]; found {
				continue
			}
			if out[nodeName] == nil {
				out[nodeName] = schedulingapi.DRAExtendedResources{}
			}
			out[nodeName][name] = schedulingapi.DRAExtendedResource{
				DeviceClass:    mapped[name].Name,
				UnusableByTask: byTask,
				Inexact:        inexact[nodeName].Has(name),
			}
		}
	}
	return out, nil
}

// servesThroughDRA reports whether the node's own allocatable leaves the
// extended resource to DRA: a device plugin that reports it serves it instead.
func servesThroughDRA(node *schedulingapi.NodeInfo, name v1.ResourceName) bool {
	q, found := node.Node.Status.Allocatable[name]
	return !found || q.IsZero()
}

// heldOutsideSlices returns, for a device of an extended resource claim that
// no slice seen shows, the node, name and task that the device stands in
// for, as heldByTask does for one a slice shows, and how many devices the
// task's request stands in for; a nil task when there is none. The name is
// the one whose class the claim's request for the device asks for: the
// claims the DRA plugin generates for extended resources ask a class exactly.
func heldOutsideSlices(claim *resourceapi.ResourceClaim, result resourceapi.DeviceRequestAllocationResult,
	nodes map[string]*schedulingapi.NodeInfo, taskNodes map[types.UID]string,
	names []v1.ResourceName, mapped map[v1.ResourceName]*resourceapi.DeviceClass) (string, v1.ResourceName, *schedulingapi.TaskInfo, int64) {
	owner := metav1.GetControllerOf(claim)
	if owner == nil {
		return "", "", nil, 0
	}
	nodeName, found := taskNodes[owner.UID]
	if !found {
		return "", "", nil, 0
	}
	node := nodes[nodeName]
	if node == nil || node.Node == nil {
		return "", "", nil, 0
	}
	var className string
	for _, request := range claim.Spec.Devices.Requests {
		if request.Name == result.Request && request.Exactly != nil {
			className = request.Exactly.DeviceClassName
		}
	}
	if className == "" {
		return "", "", nil, 0
	}
	for _, name := range names {
		if mapped[name].Name != className || !servesThroughDRA(node, name) {
			continue
		}
		if task, request := heldByTask(claim, node, name); request > 0 {
			return nodeName, name, task, request
		}
	}
	return "", "", nil, 0
}

// heldByTask returns, when the claim is the extended resource claim of a pod
// the node already accounts for through the pod's own request for name, the
// name its device is counted under, that task and how many devices its
// request stands in for; 0 otherwise. Devices of the claim beyond the
// request, and a device the pod got for another name, stay counted as
// allocated, so the node does not offer them again.
func heldByTask(claim *resourceapi.ResourceClaim, node *schedulingapi.NodeInfo, name v1.ResourceName) (*schedulingapi.TaskInfo, int64) {
	if node == nil || claim.Annotations[resourceapi.ExtendedResourceClaimAnnotation] != "true" {
		return nil, 0
	}
	owner := metav1.GetControllerOf(claim)
	if owner == nil || owner.APIVersion != "v1" || owner.Kind != "Pod" {
		return nil, 0
	}
	task := nodeTask(node, claim.Namespace, owner.Name, owner.UID)
	if task == nil || task.InitResreq == nil {
		return nil, 0
	}
	return task, int64(math.Ceil(task.InitResreq.Get(name) / 1000))
}

func nodeTask(node *schedulingapi.NodeInfo, namespace, name string, uid types.UID) *schedulingapi.TaskInfo {
	for _, task := range node.Tasks {
		if task.Pod != nil && task.Pod.UID == uid && task.Pod.Namespace == namespace && task.Pod.Name == name {
			return task
		}
	}
	return nil
}

// matchingDevices returns the names of the slice's devices that the class selects.
func (s *draExtendedResourceState) matchingDevices(ctx context.Context, slice *resourceapi.ResourceSlice,
	class *resourceapi.DeviceClass, matches map[draSliceClassKey][]string) []string {
	key := draSliceClassKey{
		sliceUID:     string(slice.UID),
		sliceVersion: slice.ResourceVersion,
		className:    class.Name,
		classVersion: class.ResourceVersion,
	}
	if cached, found := s.matches[key]; found && key.sliceUID != "" && key.sliceVersion != "" {
		matches[key] = cached
		return cached
	}
	var out []string
	for _, device := range slice.Spec.Devices {
		if s.deviceMatchesClass(ctx, slice.Spec.Driver, device, class) {
			out = append(out, device.Name)
		}
	}
	matches[key] = out
	return out
}

// deviceMatchesClass evaluates the class's CEL selectors against the device,
// as the scheduler's NodeResourcesFit scorer does for DRA extended resources.
func (s *draExtendedResourceState) deviceMatchesClass(ctx context.Context, driver string, device resourceapi.Device,
	class *resourceapi.DeviceClass) bool {
	for _, selector := range class.Spec.Selectors {
		if selector.CEL == nil {
			continue
		}
		result := s.celCache.GetOrCompile(selector.CEL.Expression)
		if result.Error != nil {
			// The allocator cannot use the class either; it serves no device.
			klog.V(4).InfoS("DeviceClass selector does not compile", "deviceClass", class.Name, "err", result.Error)
			return false
		}
		ok, _, err := result.DeviceMatches(ctx, cel.Device{
			Driver:                   driver,
			AllowMultipleAllocations: device.AllowMultipleAllocations,
			Attributes:               device.Attributes,
			Capacity:                 device.Capacity,
		})
		if err != nil || !ok {
			// A selector that fails at runtime does not select the device, as in the allocator.
			return false
		}
	}
	return true
}

// newestPoolGeneration keeps the slices of each pool's newest generation. A
// driver that republishes a pool bumps its generation, and the slices of the
// older one may linger until it deletes them; the allocator uses only the
// newest, so only the newest counts here. Pools are told apart by driver and
// name.
func newestPoolGeneration(slices []*resourceapi.ResourceSlice) []*resourceapi.ResourceSlice {
	newest := map[poolKey]int64{}
	for _, slice := range slices {
		key := poolKey{slice.Spec.Driver, slice.Spec.Pool.Name}
		if generation, seen := newest[key]; !seen || slice.Spec.Pool.Generation > generation {
			newest[key] = slice.Spec.Pool.Generation
		}
	}
	out := make([]*resourceapi.ResourceSlice, 0, len(slices))
	for _, slice := range slices {
		if slice.Spec.Pool.Generation == newest[poolKey{slice.Spec.Driver, slice.Spec.Pool.Name}] {
			out = append(out, slice)
		}
	}
	return out
}

// poolKey tells resource pools apart, by driver and name.
type poolKey struct{ driver, pool string }

// incompletePools returns the pools whose slices do not number the pool's
// ResourceSliceCount, as the allocator judges a pool incomplete and then
// allocates none of its devices. A pool whose slices disagree on the count
// is returned too. The slices must be of each pool's newest generation.
func incompletePools(slices []*resourceapi.ResourceSlice) sets.Set[poolKey] {
	seen := map[poolKey]int64{}
	for _, slice := range slices {
		seen[poolKey{slice.Spec.Driver, slice.Spec.Pool.Name}]++
	}
	out := sets.New[poolKey]()
	for _, slice := range slices {
		key := poolKey{slice.Spec.Driver, slice.Spec.Pool.Name}
		if seen[key] != slice.Spec.Pool.ResourceSliceCount {
			out.Insert(key)
		}
	}
	return out
}

// sliceDevice returns the slice's device of the given name, or nil.
func sliceDevice(slice *resourceapi.ResourceSlice, name string) *resourceapi.Device {
	for i := range slice.Spec.Devices {
		if slice.Spec.Devices[i].Name == name {
			return &slice.Spec.Devices[i]
		}
	}
	return nil
}

// hasUntoleratedTaint reports whether the device carries a taint that keeps a
// request without tolerations off it. As in the allocator, only the NoSchedule
// and NoExecute effects do; None and unknown effects are ignored.
func hasUntoleratedTaint(device *resourceapi.Device) bool {
	if device == nil {
		return false
	}
	for _, taint := range device.Taints {
		if taint.Effect == resourceapi.DeviceTaintEffectNoSchedule || taint.Effect == resourceapi.DeviceTaintEffectNoExecute {
			return true
		}
	}
	return false
}

// deviceNodeName returns the one node a device of a slice with per-device node
// selection is local to, or "" when it is not local to one node.
func deviceNodeName(slice *resourceapi.ResourceSlice, name string) string {
	for _, device := range slice.Spec.Devices {
		if device.Name == name {
			return ptr.Deref(device.NodeName, "")
		}
	}
	return ""
}
