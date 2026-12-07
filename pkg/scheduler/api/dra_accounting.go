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

package api

import (
	"fmt"
	"maps"
	"sort"
	"strings"

	v1 "k8s.io/api/core/v1"
)

const (
	// DefaultGPUDRADeviceClass is the standard DRA DeviceClass paired with
	// GPUResourceName (nvidia.com/gpu) when plugins do not configure an
	// explicit class override.
	DefaultGPUDRADeviceClass = "gpu.nvidia.com"

	draScalarMilli = 1000
)

// DefaultDRADeviceClass returns the well-known DRA DeviceClass paired with
// resource when no explicit override is configured.
func DefaultDRADeviceClass(resource v1.ResourceName) string {
	if resource == GPUResourceName {
		return DefaultGPUDRADeviceClass
	}
	return ""
}

// DRADeviceClassState holds a node's node-local DRA device inventory for one
// DeviceClass, populated from ResourceSlices and ResourceClaims at snapshot
// time when DynamicResourceAllocation is enabled.
//
// Unlike DRAExtendedResource (KEP-5004), this inventory is not folded into
// NodeInfo.Allocatable/Idle/Used so hard resource-fit gates stay separated
// between legacy extended resources and explicit ResourceClaims on mixed
// clusters. GPU-aware scoring, eviction-cost, and rescheduling plugins query
// it through EffectiveResourceAccounting and EffectiveReleasable.
type DRADeviceClassState struct {
	// Capacity is the count of usable node-local devices matching this
	// DeviceClass (newest pool generation, excluding incomplete pools,
	// shared-counter devices, and untolerated NoSchedule/NoExecute taints when
	// DRADeviceTaints is enabled).
	Capacity int64
	// ExternalAllocated is the count of usable devices held by allocated
	// ResourceClaims that no non-pipelined task on this node accounts for in
	// its ResourceClaimDRAResreq (for example, claims whose pod is absent,
	// KEP-5004 extended-resource claims, or non-ExactCount claims). Active
	// tasks' explicit claims are summed live from NodeInfo.Tasks so in-session
	// Allocate/Pipeline/Release mutations are immediately reflected.
	ExternalAllocated int64
	// UnusableByClaim counts, per namespaced ResourceClaim key
	// ("namespace/name"), unusable devices held by that claim for this
	// DeviceClass on this node. Keying by claim (rather than a single pod UID)
	// keeps shared-claim accounting invariant across pod status transitions
	// and task removals: while any non-pipelined task on the node holds the
	// claim, its unusable devices stay in allocatable/used, and when the last
	// holder leaves they leave with it rather than becoming idle.
	UnusableByClaim map[string]int64
	// SnapshotExplicitAllocated is the count of usable devices held at
	// snapshot time by non-pipelined tasks' explicit ResourceClaims on this
	// node. On KEP-5004 nodes (where DRAExtendedResources already includes
	// snapshot explicit-claim occupancy in NodeInfo.Used), comparing live
	// explicit occupancy against SnapshotExplicitAllocated lets
	// EffectiveResourceAccounting reflect in-session AddTask/RemoveTask/
	// Releasing/Pipelined mutations without double-counting the snapshot.
	SnapshotExplicitAllocated int64
	// PersistentByClaim counts, per namespaced ResourceClaim key
	// ("namespace/name"), usable devices held at snapshot time by direct
	// (non-template) ResourceClaims whose allocations persist even if their
	// holder pods are removed from NodeInfo.Tasks (for example on victim-
	// stripped preemption clones).
	PersistentByClaim map[string]int64
	// ExternalByClaim counts, per namespaced ResourceClaim key
	// ("namespace/name"), usable devices counted in ExternalAllocated at
	// snapshot time for each allocated claim with no active holder on this
	// node. When a pending pod referencing such a claim is added during the
	// session, reconciling against ExternalByClaim prevents double-counting
	// the same devices in both ExternalAllocated and live task occupancy.
	ExternalByClaim map[string]int64
	// Inexact is true when some matching devices on the node belong to an
	// incomplete pool or consume shared counters.
	Inexact bool
	// OverlapsOtherClass is true when at least one device matching this
	// DeviceClass on the node is also selected by another DeviceClass, so
	// multi-class count checks cannot assume disjoint inventories.
	OverlapsOtherClass bool
}

func (s DRADeviceClassState) equal(other DRADeviceClassState) bool {
	return s.Capacity == other.Capacity &&
		s.ExternalAllocated == other.ExternalAllocated &&
		s.SnapshotExplicitAllocated == other.SnapshotExplicitAllocated &&
		maps.Equal(s.UnusableByClaim, other.UnusableByClaim) &&
		maps.Equal(s.PersistentByClaim, other.PersistentByClaim) &&
		maps.Equal(s.ExternalByClaim, other.ExternalByClaim) &&
		s.Inexact == other.Inexact &&
		s.OverlapsOtherClass == other.OverlapsOtherClass
}

// DRADeviceClasses maps a DeviceClass name to a node's DRADeviceClassState.
type DRADeviceClasses map[string]DRADeviceClassState

// Clone returns a deep copy of c.
func (c DRADeviceClasses) Clone() DRADeviceClasses {
	if c == nil {
		return nil
	}
	out := make(DRADeviceClasses, len(c))
	for name, state := range c {
		state.UnusableByClaim = maps.Clone(state.UnusableByClaim)
		state.PersistentByClaim = maps.Clone(state.PersistentByClaim)
		state.ExternalByClaim = maps.Clone(state.ExternalByClaim)
		out[name] = state
	}
	return out
}

// Equal reports whether c and other contain identical DeviceClass states.
func (c DRADeviceClasses) Equal(other DRADeviceClasses) bool {
	if len(c) != len(other) {
		return false
	}
	for name, state := range c {
		if o, found := other[name]; !found || !o.equal(state) {
			return false
		}
	}
	return true
}

func (c DRADeviceClasses) String() string {
	names := make([]string, 0, len(c))
	for name := range c {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		s := c[name]
		part := fmt.Sprintf("%s: capacity %d, external %d", name, s.Capacity, s.ExternalAllocated)
		if s.Inexact {
			part += ", inexact"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// SetDRADeviceClasses replaces the node's DRA DeviceClass inventory.
func (ni *NodeInfo) SetDRADeviceClasses(classes DRADeviceClasses) {
	if ni.DRADeviceClasses.Equal(classes) {
		return
	}
	ni.DRADeviceClasses = classes.Clone()
}

// NodeResourceAccounting summarizes a node's capacity and occupancy for one
// resource (combining scalar extended resources and an optional paired DRA
// DeviceClass) in scheduler milli-units (1000 per whole device).
type NodeResourceAccounting struct {
	Allocatable float64
	Used        float64
	Idle        float64
	Releasing   float64
	Pipelined   float64
}

// FutureIdle returns the projected idle capacity after releasing tasks leave
// and pipelined tasks arrive.
func (a NodeResourceAccounting) FutureIdle() float64 {
	return a.Idle + a.Releasing - a.Pipelined
}

// TaskDRACount returns the count of devices of draDeviceClass requested by
// task through explicit ResourceClaims.
func TaskDRACount(task *TaskInfo, draDeviceClass string) int64 {
	if task == nil || draDeviceClass == "" || len(task.DRAResreq) == 0 {
		return 0
	}
	req := task.DRAResreq[draDeviceClass]
	if req == nil || req.Count <= 0 {
		return 0
	}
	return req.Count
}

// TaskResourceRequest returns task's running resource request in scheduler
// milli-units, combining scalar Resreq and explicit DRA claims of
// draDeviceClass.
func TaskResourceRequest(task *TaskInfo, resource v1.ResourceName, draDeviceClass string) float64 {
	if task == nil {
		return 0
	}
	var total float64
	if task.Resreq != nil {
		total += task.Resreq.Get(resource)
	}
	if n := TaskDRACount(task, draDeviceClass); n > 0 {
		total += float64(n) * draScalarMilli
	}
	return total
}

// TaskInitResourceRequest returns task's init-aware resource request in
// scheduler milli-units, combining scalar InitResreq and explicit DRA claims
// of draDeviceClass.
func TaskInitResourceRequest(task *TaskInfo, resource v1.ResourceName, draDeviceClass string) float64 {
	if task == nil {
		return 0
	}
	var total float64
	if task.InitResreq != nil {
		total += task.InitResreq.Get(resource)
	}
	if n := TaskDRACount(task, draDeviceClass); n > 0 {
		total += float64(n) * draScalarMilli
	}
	return total
}

// TaskMaxResourceRequest returns the larger of task's running and init
// requests (combining scalar and DRA claims) in scheduler milli-units.
func TaskMaxResourceRequest(task *TaskInfo, resource v1.ResourceName, draDeviceClass string) float64 {
	return max(
		TaskResourceRequest(task, resource, draDeviceClass),
		TaskInitResourceRequest(task, resource, draDeviceClass),
	)
}

// taskClaimCounts calls fn(claimKey, count) for each ResourceClaim of task
// requesting draDeviceClass, returning whether task had per-claim entries.
func taskClaimCounts(task *TaskInfo, draDeviceClass string, fn func(claimKey string, count int64)) bool {
	if task == nil || draDeviceClass == "" || len(task.ResourceClaimDRAResreq) == 0 {
		return false
	}
	if len(task.ResourceClaimKeys) > 0 {
		for _, claimKey := range task.ResourceClaimKeys {
			perClaim := task.ResourceClaimDRAResreq[claimKey]
			if req := perClaim[draDeviceClass]; req != nil && req.Count > 0 {
				fn(claimKey, req.Count)
			}
		}
		return true
	}
	for claimKey, perClaim := range task.ResourceClaimDRAResreq {
		if req := perClaim[draDeviceClass]; req != nil && req.Count > 0 {
			fn(claimKey, req.Count)
		}
	}
	return true
}

// DeduplicatedTasksResourceRequest sums resource requests across tasks in
// scheduler milli-units, deduplicating shared DRA ResourceClaims by claim key
// so multiple pods referencing the same claim do not double-count its devices.
func DeduplicatedTasksResourceRequest(tasks []*TaskInfo, resource v1.ResourceName, draDeviceClass string) float64 {
	var scalar float64
	var draCount int64
	seenClaims := map[string]bool{}
	for _, task := range tasks {
		if task == nil {
			continue
		}
		if task.Resreq != nil {
			scalar += task.Resreq.Get(resource)
		}
		if draDeviceClass == "" {
			continue
		}
		if !taskClaimCounts(task, draDeviceClass, func(claimKey string, count int64) {
			if seenClaims[claimKey] {
				return
			}
			seenClaims[claimKey] = true
			draCount = SaturatingAdd(draCount, count)
		}) {
			if n := TaskDRACount(task, draDeviceClass); n > 0 {
				draCount = SaturatingAdd(draCount, n)
			}
		}
	}
	return scalar + float64(draCount)*draScalarMilli
}

// directClaimKeys returns the set of namespaced claim keys that task.Pod
// references by direct ResourceClaimName (rather than a pod-owned
// ResourceClaimTemplateName). A direct ResourceClaim's allocation survives pod
// deletion, so evicting the pod does not free its devices.
func directClaimKeys(pod *v1.Pod) map[string]bool {
	if pod == nil || len(pod.Spec.ResourceClaims) == 0 {
		return nil
	}
	var direct map[string]bool
	for _, rc := range pod.Spec.ResourceClaims {
		if rc.ResourceClaimName != nil && *rc.ResourceClaimName != "" {
			if direct == nil {
				direct = map[string]bool{}
			}
			direct[pod.Namespace+"/"+*rc.ResourceClaimName] = true
		}
	}
	return direct
}

// liveDRAClassUsage computes live explicit-claim device counts on ni for
// draDeviceClass, separating usable vs unusable held counts and snapshot-
// external claims adopted by live tasks so both standalone DRA accounting and
// KEP-5004 live delta reconciliation share one source of truth.
func (ni *NodeInfo) liveDRAClassUsage(draDeviceClass string, state DRADeviceClassState) (claimUsed, unusableHeld, adoptedExternal, releasing, pipelined int64) {
	activeClaims := map[string]int64{}
	releasingClaims := map[string]int64{}
	pipelinedClaims := map[string]int64{}
	directClaims := map[string]bool{}
	var unkeyedActive, unkeyedReleasing, unkeyedPipelined int64

	for _, ti := range ni.Tasks {
		if ti == nil {
			continue
		}
		for ck := range directClaimKeys(ti.Pod) {
			directClaims[ck] = true
		}
		switch ti.Status {
		case Releasing:
			if !taskClaimCounts(ti, draDeviceClass, func(claimKey string, count int64) {
				if count > releasingClaims[claimKey] {
					releasingClaims[claimKey] = count
				}
			}) {
				if len(directClaimKeys(ti.Pod)) == 0 {
					unkeyedReleasing = SaturatingAdd(unkeyedReleasing, TaskDRACount(ti, draDeviceClass))
				} else {
					unkeyedActive = SaturatingAdd(unkeyedActive, TaskDRACount(ti, draDeviceClass))
				}
			}
		case Pipelined:
			if !taskClaimCounts(ti, draDeviceClass, func(claimKey string, count int64) {
				if count > pipelinedClaims[claimKey] {
					pipelinedClaims[claimKey] = count
				}
			}) {
				unkeyedPipelined = SaturatingAdd(unkeyedPipelined, TaskDRACount(ti, draDeviceClass))
			}
		default:
			if !taskClaimCounts(ti, draDeviceClass, func(claimKey string, count int64) {
				if count > activeClaims[claimKey] {
					activeClaims[claimKey] = count
				}
			}) {
				unkeyedActive = SaturatingAdd(unkeyedActive, TaskDRACount(ti, draDeviceClass))
			}
		}
	}

	var claimReleasing, claimPipelined int64
	var unusableReleasing int64
	for claimKey, count := range activeClaims {
		claimUsed = SaturatingAdd(claimUsed, count)
		unusable := state.UnusableByClaim[claimKey]
		unusableHeld = SaturatingAdd(unusableHeld, unusable)
		if ext := state.ExternalByClaim[claimKey]; ext > 0 {
			usableClaim := max(count-unusable, 0)
			adoptedExternal = SaturatingAdd(adoptedExternal, min(usableClaim, ext))
		}
	}
	for claimKey, count := range releasingClaims {
		if _, stillActive := activeClaims[claimKey]; stillActive {
			continue
		}
		claimUsed = SaturatingAdd(claimUsed, count)
		unusable := state.UnusableByClaim[claimKey]
		unusableHeld = SaturatingAdd(unusableHeld, unusable)
		if ext := state.ExternalByClaim[claimKey]; ext > 0 {
			usableClaim := max(count-unusable, 0)
			adoptedExternal = SaturatingAdd(adoptedExternal, min(usableClaim, ext))
		}
		if directClaims[claimKey] || state.PersistentByClaim[claimKey] > 0 || state.ExternalByClaim[claimKey] > 0 {
			// Direct / snapshot-external ResourceClaim allocations survive pod termination.
			continue
		}
		claimReleasing = SaturatingAdd(claimReleasing, count)
		unusableReleasing = SaturatingAdd(unusableReleasing, unusable)
	}
	// Snapshot direct claims whose holder pods have since been removed from
	// ni.Tasks (for example on victim-stripped preemption clones) still keep
	// their devices allocated until the ResourceClaim itself is deallocated.
	for claimKey, count := range state.PersistentByClaim {
		if _, inActive := activeClaims[claimKey]; inActive {
			continue
		}
		if _, inReleasing := releasingClaims[claimKey]; inReleasing {
			continue
		}
		unusable := state.UnusableByClaim[claimKey]
		claimUsed = SaturatingAdd(claimUsed, SaturatingAdd(count, unusable))
		unusableHeld = SaturatingAdd(unusableHeld, unusable)
	}
	for claimKey, count := range pipelinedClaims {
		if _, inActive := activeClaims[claimKey]; inActive {
			continue
		}
		if _, inReleasing := releasingClaims[claimKey]; inReleasing {
			continue
		}
		if state.PersistentByClaim[claimKey] > 0 || state.ExternalByClaim[claimKey] > 0 {
			continue
		}
		claimPipelined = SaturatingAdd(claimPipelined, count)
	}

	claimUsed = SaturatingAdd(claimUsed, SaturatingAdd(unkeyedActive, unkeyedReleasing))
	rawReleasing := SaturatingAdd(claimReleasing, unkeyedReleasing)
	if rawReleasing > unusableReleasing {
		releasing = rawReleasing - unusableReleasing
	}
	pipelined = SaturatingAdd(claimPipelined, unkeyedPipelined)
	return claimUsed, unusableHeld, adoptedExternal, releasing, pipelined
}

// EffectiveDRAClassAccounting returns a node's live DRA device counts
// (allocatable, used, idle, releasing, pipelined) for draDeviceClass,
// combining the snapshot ResourceSlice inventory with live NodeInfo.Tasks
// state and deduplicating shared ResourceClaims.
func (ni *NodeInfo) EffectiveDRAClassAccounting(draDeviceClass string) (allocatable, used, idle, releasing, pipelined int64) {
	if ni == nil || draDeviceClass == "" {
		return 0, 0, 0, 0, 0
	}
	state, ok := ni.DRADeviceClasses[draDeviceClass]
	if !ok {
		return 0, 0, 0, 0, 0
	}

	claimUsed, unusableHeld, adoptedExternal, releasing, pipelined := ni.liveDRAClassUsage(draDeviceClass, state)
	baseCap := max(state.Capacity, 0)
	allocatable = SaturatingAdd(baseCap, unusableHeld)
	external := min(max(state.ExternalAllocated, 0), baseCap)
	external = max(external-adoptedExternal, 0)
	used = SaturatingAdd(external, claimUsed)
	if allocatable > used {
		idle = allocatable - used
	}
	return allocatable, used, idle, releasing, pipelined
}

// EffectiveResourceAccounting returns the node's combined scalar and paired
// DRA DeviceClass accounting in scheduler milli-units. When KEP-5004
// (DRAExtendedResources) already folds draDeviceClass into resource, the
// snapshot capacity is not added a second time, while live in-session
// explicit-claim mutations (AddTask/RemoveTask/Releasing/Pipelined) are
// reconciled against SnapshotExplicitAllocated and ExternalByClaim.
func (ni *NodeInfo) EffectiveResourceAccounting(resource v1.ResourceName, draDeviceClass string) NodeResourceAccounting {
	if ni == nil {
		return NodeResourceAccounting{}
	}
	acct := NodeResourceAccounting{
		Allocatable: ni.Allocatable.Get(resource),
		Used:        ni.Used.Get(resource),
		Idle:        ni.Idle.Get(resource),
		Releasing:   ni.Releasing.Get(resource),
		Pipelined:   ni.Pipelined.Get(resource),
	}
	if draDeviceClass == "" {
		return acct
	}
	if ext, ok := ni.DRAExtendedResources[resource]; ok && ext.DeviceClass == draDeviceClass {
		state, hasState := ni.DRADeviceClasses[draDeviceClass]
		if !hasState {
			return acct
		}
		claimUsed, unusableHeld, adoptedExternal, explicitReleasing, explicitPipelined := ni.liveDRAClassUsage(draDeviceClass, state)
		liveUsableExplicit := max(claimUsed-unusableHeld-adoptedExternal, 0)
		deltaUsable := liveUsableExplicit - max(state.SnapshotExplicitAllocated, 0)
		if deltaUsable != 0 {
			deltaMilli := float64(deltaUsable) * draScalarMilli
			acct.Used = max(acct.Used+deltaMilli, 0)
			if acct.Allocatable > acct.Used {
				acct.Idle = acct.Allocatable - acct.Used
			} else {
				acct.Idle = 0
			}
		}
		acct.Releasing += float64(explicitReleasing) * draScalarMilli
		acct.Pipelined += float64(explicitPipelined) * draScalarMilli
		return acct
	}
	alloc, used, idle, releasing, pipelined := ni.EffectiveDRAClassAccounting(draDeviceClass)
	acct.Allocatable += float64(alloc) * draScalarMilli
	acct.Used += float64(used) * draScalarMilli
	acct.Idle += float64(idle) * draScalarMilli
	acct.Releasing += float64(releasing) * draScalarMilli
	acct.Pipelined += float64(pipelined) * draScalarMilli
	return acct
}

// EffectiveDRAReleasable returns how many usable devices of draDeviceClass the
// node regains when task leaves it:
//   - direct ResourceClaimName claims are persistent across pod deletion and
//     return 0;
//   - shared ResourceClaims still held by another active (non-releasing,
//     non-pipelined) task on the node return 0;
//   - unusable devices held by each released claim (UnusableByClaim) are
//     subtracted per claim.
func (ni *NodeInfo) EffectiveDRAReleasable(task *TaskInfo, draDeviceClass string) int64 {
	if ni == nil || task == nil || draDeviceClass == "" {
		return 0
	}
	direct := directClaimKeys(task.Pod)
	state := ni.DRADeviceClasses[draDeviceClass]

	if len(task.ResourceClaimDRAResreq) > 0 {
		otherActive := map[string]bool{}
		for _, other := range ni.Tasks {
			if other == nil || other == task {
				continue
			}
			if task.Pod != nil && other.Pod != nil && other.Pod.UID == task.Pod.UID {
				continue
			}
			if other.Status == Releasing || other.Status == Pipelined {
				continue
			}
			taskClaimCounts(other, draDeviceClass, func(claimKey string, _ int64) {
				otherActive[claimKey] = true
			})
		}
		var releasable int64
		taskClaimCounts(task, draDeviceClass, func(claimKey string, count int64) {
			if direct[claimKey] || otherActive[claimKey] {
				return
			}
			unusable := state.UnusableByClaim[claimKey]
			if count > unusable {
				releasable = SaturatingAdd(releasable, count-unusable)
			}
		})
		return releasable
	}

	if len(direct) > 0 {
		return 0
	}
	return TaskDRACount(task, draDeviceClass)
}

// EffectiveReleasable returns what the node regains of resource (and its
// paired draDeviceClass) when task leaves, in scheduler milli-units.
func (ni *NodeInfo) EffectiveReleasable(task *TaskInfo, resource v1.ResourceName, draDeviceClass string) float64 {
	if ni == nil || task == nil {
		return 0
	}
	total := ni.Releasable(task).Get(resource)
	if draDeviceClass != "" {
		total += float64(ni.EffectiveDRAReleasable(task, draDeviceClass)) * draScalarMilli
	}
	return total
}
