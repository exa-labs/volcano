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
	"k8s.io/apimachinery/pkg/types"
)

// DRAExtendedResource is what a node holds of one extended resource that it
// serves through Dynamic Resource Allocation rather than a device plugin
// (KEP-5004): the node reports no allocatable for the name, and a DeviceClass
// maps the name to devices the node publishes in ResourceSlices.
type DRAExtendedResource struct {
	// DeviceClass is the class that maps the extended resource name.
	DeviceClass string
	// Capacity is the number of distinct devices on the node that match the
	// class and that a task can be given, now or once their holders are gone.
	// Unusable devices are left out, free or held:
	//   - a device with a NoSchedule or NoExecute taint: the claims the DRA
	//     plugin generates for extended resources tolerate no taint, so no
	//     task can be given it again;
	//   - a device that is not one of a count of interchangeable devices (see
	//     Inexact): the node offers none of them rather than more than the
	//     allocator can give.
	Capacity int64
	// Allocated is the number of those devices that ResourceClaims hold and
	// that no task on the node accounts for in its own request: claims of pods
	// that use spec.resourceClaims, extended resource claims whose pod is
	// gone, and devices of a task's claim beyond the task's request. Devices
	// of a task's own extended resource claim are counted through the task's
	// request instead.
	Allocated int64
	// UnusableByTask counts, per pod UID of a task on the node, the unusable
	// devices among those the task's own extended resource claim holds for its
	// request. A held device that no slice seen of the newest generation of
	// its pool shows, as while a driver republishes the pool, is unusable too:
	// the allocator cannot give it, though the task holds it. The task's
	// request counts them as used, so they count in the node's allocatable
	// while the task holds them, and leave it with the task: no task is given
	// them again, so evicting the task frees only the rest of its request.
	UnusableByTask map[types.UID]int64
	// Inexact is set when some of the matching devices belong to a pool the
	// allocator does not hand out as a count of interchangeable devices: a
	// pool not all of whose slices have been seen, which the allocator does
	// not use at all, or devices that consume shared counters, of which it
	// may give fewer than there are. Those devices are unusable here, and a
	// DRA rejection of a task asking for the name is never read as a shortage
	// that evicting tasks resolves.
	Inexact bool
}

// unusableHeld is the number of unusable devices that tasks on the node hold.
func (r DRAExtendedResource) unusableHeld() int64 {
	var n int64
	for _, count := range r.UnusableByTask {
		n += count
	}
	return n
}

func (r DRAExtendedResource) equal(other DRAExtendedResource) bool {
	return r.DeviceClass == other.DeviceClass && r.Capacity == other.Capacity &&
		r.Allocated == other.Allocated && maps.Equal(r.UnusableByTask, other.UnusableByTask) &&
		r.Inexact == other.Inexact
}

// DRAExtendedResources is a node's DRAExtendedResource per extended resource name.
type DRAExtendedResources map[v1.ResourceName]DRAExtendedResource

// Clone returns a copy of r.
func (r DRAExtendedResources) Clone() DRAExtendedResources {
	if r == nil {
		return nil
	}
	out := make(DRAExtendedResources, len(r))
	for name, res := range r {
		res.UnusableByTask = maps.Clone(res.UnusableByTask)
		out[name] = res
	}
	return out
}

// Equal reports whether r and other hold the same resources.
func (r DRAExtendedResources) Equal(other DRAExtendedResources) bool {
	if len(r) != len(other) {
		return false
	}
	for name, res := range r {
		if o, found := other[name]; !found || !o.equal(res) {
			return false
		}
	}
	return true
}

func (r DRAExtendedResources) String() string {
	names := make([]string, 0, len(r))
	for name := range r {
		names = append(names, string(name))
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		res := r[v1.ResourceName(name)]
		part := fmt.Sprintf("%s(class %s): capacity %d, allocated %d, unusable held by tasks %d", name, res.DeviceClass, res.Capacity, res.Allocated, res.unusableHeld())
		if res.Inexact {
			part += ", inexact"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// SetDRAExtendedResources replaces the extended resources the node serves
// through DRA and recomputes the node's resources from its tasks. nil removes
// them, leaving the node accounted from its status alone.
func (ni *NodeInfo) SetDRAExtendedResources(resources DRAExtendedResources) {
	if ni.DRAExtendedResources.Equal(resources) {
		return
	}
	ni.DRAExtendedResources = resources.Clone()
	if ni.Node != nil {
		ni.setNode(ni.Node)
	}
}

// addDRAExtendedResources folds the devices the node serves through DRA into
// its resources, so every fit check, score and quota that reads Allocatable,
// Idle, FutureIdle and Used sees them like device-plugin resources. It must run
// on resources freshly computed from the node, before tasks are added: tasks
// then take their requests out of Idle as they do for any other resource.
// Devices that claims hold outside any task's request count as used. The
// unusable devices tasks hold are added with those tasks (addDRAUnusableHeld).
func (ni *NodeInfo) addDRAExtendedResources() {
	for name, res := range ni.DRAExtendedResources {
		capacity := float64(res.Capacity) * 1000
		allocated := float64(min(max(res.Allocated, 0), res.Capacity)) * 1000
		ni.Allocatable.AddScalar(name, capacity)
		ni.Capacity.AddScalar(name, capacity)
		ni.Idle.AddScalar(name, capacity-allocated)
		ni.Used.AddScalar(name, allocated)
	}
}

// draUnusableHeld returns, as a resource, the unusable devices (see
// DRAExtendedResource.Capacity) that the task holds on the node for its
// request; nil when it holds none.
func (ni *NodeInfo) draUnusableHeld(ti *TaskInfo) *Resource {
	if len(ni.DRAExtendedResources) == 0 || ti.Pod == nil {
		return nil
	}
	var held *Resource
	for name, res := range ni.DRAExtendedResources {
		if n := res.UnusableByTask[ti.Pod.UID]; n > 0 {
			if held == nil {
				held = EmptyResource()
			}
			held.SetScalar(name, float64(n)*1000)
		}
	}
	return held
}

// addDRAUnusableHeld adds the unusable devices a task holds to the node's
// allocatable, capacity and idle, as the task is added to the node: its
// request then takes them out of idle with the rest. subDRAUnusableHeld
// takes them out again as the task leaves, so that its devices that no one
// can be given leave with it rather than turn idle.
func (ni *NodeInfo) addDRAUnusableHeld(held *Resource) {
	if held == nil {
		return
	}
	ni.Allocatable.Add(held)
	ni.Capacity.Add(held)
	ni.Idle.Add(held)
}

func (ni *NodeInfo) subDRAUnusableHeld(held *Resource) {
	if held == nil {
		return
	}
	ni.Allocatable.sub(held)
	ni.Capacity.sub(held)
	ni.Idle.sub(held)
}

// Releasable returns what the node gets back once the task leaves it: the
// task's request, less the unusable DRA devices it holds, which no extended
// resource request is given while they stay so. A task releasing, and a
// task removed from the node, give the node that much; planners that count
// a pod's eviction as room must count no more. For a task that holds no
// such device, which is every task of a node whose resources a device
// plugin reports, it is the task's request itself, which the caller must
// not modify.
func (ni *NodeInfo) Releasable(ti *TaskInfo) *Resource {
	held := ni.draUnusableHeld(ti)
	if held == nil {
		return ti.Resreq
	}
	out := ti.Resreq.Clone()
	for name, quantity := range held.ScalarResources {
		out.SetScalar(name, max(out.Get(name)-quantity, 0))
	}
	return out
}
