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
	"sort"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/dynamic-resource-allocation/cel"
	"k8s.io/dynamic-resource-allocation/structured"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	kubefeatures "k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingapi "volcano.sh/volcano/pkg/scheduler/api"
)

// draDeviceClassesState caches DeviceClass CEL selector matches across
// snapshots for per-node DRA DeviceClass accounting.
type draDeviceClassesState struct {
	celCache *cel.Cache
	matches  map[draSliceClassKey][]string
}

// refreshDRADeviceClasses updates DRADeviceClasses on every node in the cache.
// It runs under sc.Mutex at the start of each Snapshot whenever the
// DynamicResourceAllocation feature gate is enabled and the DRA manager is
// available.
func (sc *SchedulerCache) refreshDRADeviceClasses() {
	var resources map[string]schedulingapi.DRADeviceClasses
	if utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DynamicResourceAllocation) && sc.sharedDRAManager != nil {
		if sc.draDeviceClassesState == nil {
			sc.draDeviceClassesState = &draDeviceClassesState{
				celCache: cel.NewCache(10, cel.Features{
					EnableConsumableCapacity: utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRAConsumableCapacity),
					EnableListTypeAttributes: utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRAListTypeAttributes),
				}),
			}
		}
		var err error
		resources, err = sc.draDeviceClassesState.build(context.TODO(), sc.sharedDRAManager, sc.Nodes)
		if err != nil {
			// Keep the previous inventory rather than wiping node DRA capacity
			// on a transient lister error.
			klog.ErrorS(err, "Failed to compute per-node DRA DeviceClass inventory, keeping previous state")
			return
		}
	}
	for name, node := range sc.Nodes {
		node.SetDRADeviceClasses(resources[name])
	}
}

func (s *draDeviceClassesState) build(
	ctx context.Context,
	draManager fwk.SharedDRAManager,
	nodes map[string]*schedulingapi.NodeInfo,
) (map[string]schedulingapi.DRADeviceClasses, error) {
	classes, err := draManager.DeviceClasses().List()
	if err != nil {
		return nil, err
	}
	if len(classes) == 0 {
		s.matches = nil
		return nil, nil
	}
	classes = append([]*resourceapi.DeviceClass(nil), classes...)
	sort.Slice(classes, func(i, j int) bool { return classes[i].Name < classes[j].Name })

	slices, err := draManager.ResourceSlices().ListWithDeviceTaintRules()
	if err != nil {
		return nil, err
	}
	slices = newestPoolGeneration(slices)
	incomplete := incompletePools(slices)

	type deviceMembership struct {
		node  string
		class string
	}
	matches := map[draSliceClassKey][]string{}
	devices := map[string]map[string]sets.Set[structured.DeviceID]{}
	byDevice := map[structured.DeviceID][]deviceMembership{}
	unusable := sets.New[structured.DeviceID]()
	inexact := map[string]sets.Set[string]{}
	taintsApply := utilfeature.DefaultFeatureGate.Enabled(kubefeatures.DRADeviceTaints)

	// Iterate slice-first and index each slice's devices once in O(len(devices))
	// so each (slice, class) pair is evaluated at most once and distributed to
	// target nodes in O(1) per matched device (O(classes * total_devices) total,
	// avoiding quadratic/cubic scans on PerDeviceNodeSelection slices).
	for _, slice := range slices {
		perDev := ptr.Deref(slice.Spec.PerDeviceNodeSelection, false)
		sliceNode := ptr.Deref(slice.Spec.NodeName, "")
		if !perDev {
			if sliceNode == "" {
				continue
			}
			if ni := nodes[sliceNode]; ni == nil || ni.Node == nil {
				continue
			}
		}

		devByName := make(map[string]*resourceapi.Device, len(slice.Spec.Devices))
		hasKnownNode := !perDev
		for i := range slice.Spec.Devices {
			dev := &slice.Spec.Devices[i]
			devByName[dev.Name] = dev
			if perDev {
				if dn := ptr.Deref(dev.NodeName, ""); dn != "" {
					if ni := nodes[dn]; ni != nil && ni.Node != nil {
						hasKnownNode = true
					}
				}
			}
		}
		if !hasKnownNode {
			continue
		}

		poolIncomplete := incomplete.Has(poolKey{slice.Spec.Driver, slice.Spec.Pool.Name})
		for _, class := range classes {
			for _, devName := range s.matchingDevices(ctx, slice, class, matches) {
				spec := devByName[devName]
				if spec == nil {
					continue
				}
				nodeName := sliceNode
				if perDev {
					nodeName = ptr.Deref(spec.NodeName, "")
				}
				if nodeName == "" {
					continue
				}
				if ni := nodes[nodeName]; ni == nil || ni.Node == nil {
					continue
				}

				id := structured.MakeDeviceID(slice.Spec.Driver, slice.Spec.Pool.Name, devName)
				if devices[nodeName] == nil {
					devices[nodeName] = map[string]sets.Set[structured.DeviceID]{}
				}
				if devices[nodeName][class.Name] == nil {
					devices[nodeName][class.Name] = sets.New[structured.DeviceID]()
				}
				if devices[nodeName][class.Name].Has(id) {
					continue
				}
				devices[nodeName][class.Name].Insert(id)
				byDevice[id] = append(byDevice[id], deviceMembership{node: nodeName, class: class.Name})

				if poolIncomplete || len(spec.ConsumesCounters) > 0 {
					unusable.Insert(id)
					if inexact[nodeName] == nil {
						inexact[nodeName] = sets.New[string]()
					}
					inexact[nodeName].Insert(class.Name)
				}
				if taintsApply && hasUntoleratedTaint(spec) {
					unusable.Insert(id)
				}
			}
		}
	}
	s.matches = matches

	// Track which (node, class) inventories share at least one physical device
	// with another DeviceClass on the same node.
	overlaps := map[string]sets.Set[string]{}
	for _, memberships := range byDevice {
		if len(memberships) <= 1 {
			continue
		}
		byNodeClasses := map[string]sets.Set[string]{}
		for _, m := range memberships {
			if byNodeClasses[m.node] == nil {
				byNodeClasses[m.node] = sets.New[string]()
			}
			byNodeClasses[m.node].Insert(m.class)
		}
		for nodeName, classSet := range byNodeClasses {
			if classSet.Len() <= 1 {
				continue
			}
			if overlaps[nodeName] == nil {
				overlaps[nodeName] = sets.New[string]()
			}
			overlaps[nodeName].Insert(classSet.UnsortedList()...)
		}
	}

	// Index non-pipelined tasks' explicit ResourceClaim counts per
	// (node, claimKey, className) so allocated devices already accounted for
	// by active tasks are not double-counted in ExternalAllocated.
	type nodeClaimClassKey struct {
		node     string
		claimKey string
		class    string
	}
	claimCounts := map[nodeClaimClassKey]int64{}
	claimNodes := map[string][]string{}
	directClaims := map[string]bool{}
	for nodeName, node := range nodes {
		if node == nil {
			continue
		}
		seenNodeClaims := sets.New[string]()
		for _, ti := range node.Tasks {
			if ti == nil || ti.Status == schedulingapi.Pipelined || len(ti.ResourceClaimDRAResreq) == 0 {
				continue
			}
			if ti.Pod != nil {
				for _, rc := range ti.Pod.Spec.ResourceClaims {
					if rc.ResourceClaimName != nil && *rc.ResourceClaimName != "" {
						directClaims[ti.Pod.Namespace+"/"+*rc.ResourceClaimName] = true
					}
				}
			}
			for claimKey, byClass := range ti.ResourceClaimDRAResreq {
				if !seenNodeClaims.Has(claimKey) {
					seenNodeClaims.Insert(claimKey)
					claimNodes[claimKey] = append(claimNodes[claimKey], nodeName)
				}
				for className, req := range byClass {
					if req == nil || req.Count <= 0 {
						continue
					}
					key := nodeClaimClassKey{node: nodeName, claimKey: claimKey, class: className}
					if req.Count > claimCounts[key] {
						claimCounts[key] = req.Count
					}
				}
			}
		}
	}
	for claimKey := range claimNodes {
		sort.Strings(claimNodes[claimKey])
	}

	claims, err := draManager.ResourceClaims().List()
	if err != nil {
		return nil, err
	}
	claims = append([]*resourceapi.ResourceClaim(nil), claims...)
	sort.Slice(claims, func(i, j int) bool {
		if claims[i].Namespace != claims[j].Namespace {
			return claims[i].Namespace < claims[j].Namespace
		}
		return claims[i].Name < claims[j].Name
	})

	externalAllocated := map[string]map[string]sets.Set[structured.DeviceID]{}
	externalByClaim := map[string]map[string]map[string]int64{}
	explicitAllocated := map[string]map[string]int64{}
	unusableByClaim := map[string]map[string]map[string]int64{}
	persistentByClaim := map[string]map[string]map[string]int64{}
	standIn := map[nodeClaimClassKey]int64{}

	recordUnusable := func(nodeName, className, claimKey string) {
		if unusableByClaim[nodeName] == nil {
			unusableByClaim[nodeName] = map[string]map[string]int64{}
		}
		if unusableByClaim[nodeName][className] == nil {
			unusableByClaim[nodeName][className] = map[string]int64{}
		}
		unusableByClaim[nodeName][className][claimKey]++
	}
	recordExplicitUsable := func(nodeName, className, claimKey string) {
		if explicitAllocated[nodeName] == nil {
			explicitAllocated[nodeName] = map[string]int64{}
		}
		explicitAllocated[nodeName][className]++
		if directClaims[claimKey] {
			if persistentByClaim[nodeName] == nil {
				persistentByClaim[nodeName] = map[string]map[string]int64{}
			}
			if persistentByClaim[nodeName][className] == nil {
				persistentByClaim[nodeName][className] = map[string]int64{}
			}
			persistentByClaim[nodeName][className][claimKey]++
		}
	}

	for _, claim := range claims {
		if claim.Status.Allocation == nil {
			continue
		}
		claimKey := claim.Namespace + "/" + claim.Name
		exactRequestClass := map[string]string{}
		for _, req := range claim.Spec.Devices.Requests {
			if req.Exactly != nil && req.Exactly.DeviceClassName != "" &&
				!ptr.Deref(req.Exactly.AdminAccess, false) &&
				req.Exactly.AllocationMode != resourceapi.DeviceAllocationModeAll {
				exactRequestClass[req.Name] = req.Exactly.DeviceClassName
			}
		}
		for _, result := range claim.Status.Allocation.Devices.Results {
			if ptr.Deref(result.AdminAccess, false) {
				continue
			}
			id := structured.MakeDeviceID(result.Driver, result.Pool, result.Device)
			memberships := byDevice[id]
			if len(memberships) == 0 {
				className := exactRequestClass[result.Request]
				if className == "" {
					continue
				}
				for _, nodeName := range claimNodes[claimKey] {
					key := nodeClaimClassKey{node: nodeName, claimKey: claimKey, class: className}
					maxCount, found := claimCounts[key]
					if !found || standIn[key] >= maxCount {
						continue
					}
					standIn[key]++
					recordUnusable(nodeName, className, claimKey)
					if incomplete.Has(poolKey{result.Driver, result.Pool}) {
						if inexact[nodeName] == nil {
							inexact[nodeName] = sets.New[string]()
						}
						inexact[nodeName].Insert(className)
					}
					break
				}
				continue
			}
			exactClass := exactRequestClass[result.Request]
			for _, m := range memberships {
				key := nodeClaimClassKey{node: m.node, claimKey: claimKey, class: m.class}
				maxCount, found := claimCounts[key]
				if exactClass == m.class && found && standIn[key] < maxCount {
					standIn[key]++
					if unusable.Has(id) {
						recordUnusable(m.node, m.class, claimKey)
					} else {
						recordExplicitUsable(m.node, m.class, claimKey)
					}
					continue
				}
				if unusable.Has(id) {
					recordUnusable(m.node, m.class, claimKey)
					continue
				}
				if externalAllocated[m.node] == nil {
					externalAllocated[m.node] = map[string]sets.Set[structured.DeviceID]{}
				}
				if externalAllocated[m.node][m.class] == nil {
					externalAllocated[m.node][m.class] = sets.New[structured.DeviceID]()
				}
				if !externalAllocated[m.node][m.class].Has(id) {
					externalAllocated[m.node][m.class].Insert(id)
					// Only record an external device as adoptable under claimKey when
					// the claim had no active holder on this node at snapshot time AND
					// the result comes from a task-counted ExactCount request for this
					// class. Overflow or opaque (FirstAvailable/All) results remain in
					// externalAllocated without being subtracted when a task binds or
					// stays active on claimKey.
					if !found && exactClass == m.class {
						if externalByClaim[m.node] == nil {
							externalByClaim[m.node] = map[string]map[string]int64{}
						}
						if externalByClaim[m.node][m.class] == nil {
							externalByClaim[m.node][m.class] = map[string]int64{}
						}
						externalByClaim[m.node][m.class][claimKey]++
					}
				}
			}
		}
	}

	out := make(map[string]schedulingapi.DRADeviceClasses, len(devices))
	for nodeName, byClass := range devices {
		nodeClasses := schedulingapi.DRADeviceClasses{}
		for className, ids := range byClass {
			nodeClasses[className] = schedulingapi.DRADeviceClassState{
				Capacity:                  int64(ids.Difference(unusable).Len()),
				ExternalAllocated:         int64(externalAllocated[nodeName][className].Len()),
				ExternalByClaim:           externalByClaim[nodeName][className],
				UnusableByClaim:           unusableByClaim[nodeName][className],
				SnapshotExplicitAllocated: explicitAllocated[nodeName][className],
				PersistentByClaim:         persistentByClaim[nodeName][className],
				Inexact:                   inexact[nodeName].Has(className),
				OverlapsOtherClass:        overlaps[nodeName].Has(className),
			}
		}
		out[nodeName] = nodeClasses
	}
	for nodeName, byClass := range unusableByClaim {
		for className, byClaim := range byClass {
			if _, found := out[nodeName][className]; found {
				continue
			}
			if out[nodeName] == nil {
				out[nodeName] = schedulingapi.DRADeviceClasses{}
			}
			out[nodeName][className] = schedulingapi.DRADeviceClassState{
				UnusableByClaim:           byClaim,
				SnapshotExplicitAllocated: explicitAllocated[nodeName][className],
				PersistentByClaim:         persistentByClaim[nodeName][className],
				Inexact:                   inexact[nodeName].Has(className),
				OverlapsOtherClass:        overlaps[nodeName].Has(className),
			}
		}
	}
	return out, nil
}

func (s *draDeviceClassesState) matchingDevices(
	ctx context.Context,
	slice *resourceapi.ResourceSlice,
	class *resourceapi.DeviceClass,
	matches map[draSliceClassKey][]string,
) []string {
	key := draSliceClassKey{
		sliceUID:     string(slice.UID),
		sliceVersion: slice.ResourceVersion,
		className:    class.Name,
		classVersion: class.ResourceVersion,
	}
	if key.sliceUID != "" && key.sliceVersion != "" {
		if cached, found := matches[key]; found {
			return cached
		}
		if cached, found := s.matches[key]; found {
			matches[key] = cached
			return cached
		}
	}
	var out []string
	for _, device := range slice.Spec.Devices {
		if deviceMatchesClass(ctx, s.celCache, slice.Spec.Driver, device, class) {
			out = append(out, device.Name)
		}
	}
	if key.sliceUID != "" && key.sliceVersion != "" {
		matches[key] = out
	}
	return out
}

func deviceMatchesClass(
	ctx context.Context,
	celCache *cel.Cache,
	driver string,
	device resourceapi.Device,
	class *resourceapi.DeviceClass,
) bool {
	for _, selector := range class.Spec.Selectors {
		if selector.CEL == nil {
			continue
		}
		result := celCache.GetOrCompile(selector.CEL.Expression)
		if result.Error != nil {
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
			return false
		}
	}
	return true
}
