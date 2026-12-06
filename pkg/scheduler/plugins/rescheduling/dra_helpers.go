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
	"fmt"
	"math"
	"sort"
	"strings"

	v1 "k8s.io/api/core/v1"

	"volcano.sh/volcano/pkg/scheduler/api"
)

// resolveGpuDraDeviceClass returns the DRA DeviceClass paired with gpu: the
// explicit override when configured (empty disables DRA pairing), or
// api.DefaultDRADeviceClass(gpu) when omitted.
func resolveGpuDraDeviceClass(gpu v1.ResourceName, override *string) string {
	if override != nil {
		return strings.TrimSpace(*override)
	}
	return api.DefaultDRADeviceClass(gpu)
}

// hasUnmovableDRAClaim reports whether task holds a DRA ResourceClaim that a
// rescheduling strategy cannot safely relocate by evicting the pod:
//   - a direct ResourceClaimName (pre-existing/shared claim whose allocation
//     stays pinned to the source node after pod recreation);
//   - any claim marked opaque (per-request CEL selectors, device constraints
//     such as matchAttribute topology rules, consumable capacity requests,
//     AdminAccess requests, FirstAvailable, or allocationMode=All requests)
//     whose feasibility cannot be proved by count-only DeviceClass checks; or
//   - a template claim whose generated claim was not parsed into
//     ResourceClaimDRAResreq / DRAResreq.
func hasUnmovableDRAClaim(task *api.TaskInfo) bool {
	if task == nil || task.Pod == nil || len(task.Pod.Spec.ResourceClaims) == 0 {
		return false
	}
	if len(task.ResourceClaimOpaque) > 0 {
		return true
	}
	statusByName := make(map[string]string, len(task.Pod.Status.ResourceClaimStatuses))
	for _, st := range task.Pod.Status.ResourceClaimStatuses {
		if st.ResourceClaimName != nil && *st.ResourceClaimName != "" {
			statusByName[st.Name] = *st.ResourceClaimName
		}
	}
	for _, claim := range task.Pod.Spec.ResourceClaims {
		if claim.ResourceClaimTemplateName == nil || *claim.ResourceClaimTemplateName == "" {
			return true
		}
		if generated, ok := statusByName[claim.Name]; ok {
			claimKey := task.Pod.Namespace + "/" + generated
			if len(task.ResourceClaimDRAResreq[claimKey]) == 0 {
				return true
			}
		}
	}
	return len(task.DRAResreq) == 0 && len(task.ResourceClaimDRAResreq) == 0
}

// hasUnresolvedDRAClaim reports whether task declares PodSpec ResourceClaims
// whose backing ResourceClaim metadata has not been synced into the scheduler
// cache yet (making its DRA GPU / device demand unknown rather than zero).
func hasUnresolvedDRAClaim(task *api.TaskInfo) bool {
	if task == nil || task.Pod == nil || len(task.Pod.Spec.ResourceClaims) == 0 {
		return false
	}
	known := make(map[string]bool, len(task.ResourceClaimKeys)+len(task.ResourceClaimDRAResreq)+len(task.ResourceClaimOpaque))
	for _, k := range task.ResourceClaimKeys {
		known[k] = true
	}
	for k := range task.ResourceClaimDRAResreq {
		known[k] = true
	}
	for k := range task.ResourceClaimOpaque {
		known[k] = true
	}
	if len(known) == 0 && len(task.DRAResreq) == 0 {
		return true
	}
	if len(known) > 0 {
		statusByName := make(map[string]string, len(task.Pod.Status.ResourceClaimStatuses))
		for _, st := range task.Pod.Status.ResourceClaimStatuses {
			if st.ResourceClaimName != nil && *st.ResourceClaimName != "" {
				statusByName[st.Name] = *st.ResourceClaimName
			}
		}
		for _, claim := range task.Pod.Spec.ResourceClaims {
			var claimName string
			if claim.ResourceClaimName != nil && *claim.ResourceClaimName != "" {
				claimName = *claim.ResourceClaimName
			} else {
				claimName = statusByName[claim.Name]
			}
			if claimName == "" {
				return true
			}
			if !known[task.Pod.Namespace+"/"+claimName] {
				return true
			}
		}
	}
	return false
}

// hasUnknownDRAClaim reports whether task has DRA ResourceClaims whose exact
// device counts cannot be determined (either not yet synced into the cache, or
// marked opaque such as FirstAvailable / AdminAccess / allocationMode=All /
// per-request CEL selectors / device constraints / consumable capacity).
func hasUnknownDRAClaim(task *api.TaskInfo) bool {
	if task == nil || task.Pod == nil || len(task.Pod.Spec.ResourceClaims) == 0 {
		return false
	}
	return len(task.ResourceClaimOpaque) > 0 || hasUnresolvedDRAClaim(task)
}

// hasUnknownLiveDRAClaim reports whether any live (non-completed,
// non-releasing) task in job has unquantifiable DRA ResourceClaim demand.
// Deferring rescheduling decisions for such a group prevents misclassifying a
// multi-replica DRA PodGroup as a singleton before a pending sibling's claim
// metadata catches up or when a sibling uses an opaque claim.
func hasUnknownLiveDRAClaim(job *api.JobInfo) bool {
	if job == nil {
		return false
	}
	for _, task := range job.Tasks {
		if liveStatus(task.Status) && hasUnknownDRAClaim(task) {
			return true
		}
	}
	return false
}

// isKEP5004Aliased reports whether node already folds draClass into scalar
// resource res through DRAExtendedResources (KEP-5004), meaning scalar
// idle[res] and draIdle[draClass] represent the same physical devices and must
// stay in lockstep when planning moves.
func isKEP5004Aliased(node *api.NodeInfo, res v1.ResourceName, draClass string) bool {
	if node == nil || draClass == "" {
		return false
	}
	ext, ok := node.DRAExtendedResources[res]
	return ok && ext.DeviceClass == draClass
}

// nodeDRAIdle returns a node's live idle device counts per DRA DeviceClass.
func nodeDRAIdle(node *api.NodeInfo) map[string]int64 {
	if node == nil || len(node.DRADeviceClasses) == 0 {
		return nil
	}
	out := make(map[string]int64, len(node.DRADeviceClasses))
	for class := range node.DRADeviceClasses {
		_, _, idle, _, _ := node.EffectiveDRAClassAccounting(class)
		out[class] = idle
	}
	return out
}

// nodeDRAFutureIdle returns a node's projected future-idle device counts per
// DRA DeviceClass (idle + releasing - pipelined, floored at 0).
func nodeDRAFutureIdle(node *api.NodeInfo) map[string]int64 {
	if node == nil || len(node.DRADeviceClasses) == 0 {
		return nil
	}
	out := make(map[string]int64, len(node.DRADeviceClasses))
	for class := range node.DRADeviceClasses {
		_, _, idle, releasing, pipelined := node.EffectiveDRAClassAccounting(class)
		out[class] = max(idle+releasing-pipelined, 0)
	}
	return out
}

// nodeIdleWithDRA seeds both scalar and DRA idle snapshots for a node,
// reconciling every KEP-5004 extended-resource alias (GPU and secondary
// resources alike) through EffectiveResourceAccounting so in-session scalar
// and explicit-DRA AddTask/RemoveTask mutations are reflected in both views.
func nodeIdleWithDRA(node *api.NodeInfo) (*api.Resource, map[string]int64) {
	idle := node.Idle.Clone()
	draIdle := nodeDRAIdle(node)
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		acct := node.EffectiveResourceAccounting(res, ext.DeviceClass)
		idle.SetScalar(res, acct.Idle)
		if draIdle != nil {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] = int64(acct.Idle / gpuMilli)
			}
		}
	}
	return idle, draIdle
}

// nodeFutureIdleWithDRA mirrors nodeIdleWithDRA for projected future-idle
// capacity (idle + releasing - pipelined, floored at 0).
func nodeFutureIdleWithDRA(node *api.NodeInfo) (*api.Resource, map[string]int64) {
	idle := node.FutureIdle()
	draIdle := nodeDRAFutureIdle(node)
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		acct := node.EffectiveResourceAccounting(res, ext.DeviceClass)
		future := max(acct.FutureIdle(), 0)
		idle.SetScalar(res, future)
		if draIdle != nil {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] = int64(future / gpuMilli)
			}
		}
	}
	return idle, draIdle
}

func cloneDRAIdle(in map[string]int64) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// draFitsNode reports whether every DeviceClass in req fits in idle on node.
// Whenever any requested DeviceClass overlaps another DeviceClass on node
// (sharing physical devices), this fails closed so neither a multi-class pod
// nor sequential single-class placements across overlapping classes can spend
// the same physical device twice.
func draFitsNode(node *api.NodeInfo, req map[string]*api.DRAResource, idle map[string]int64) bool {
	for class, r := range req {
		if r == nil || r.Count <= 0 {
			continue
		}
		if node != nil && node.DRADeviceClasses[class].OverlapsOtherClass {
			return false
		}
		if idle[class] < r.Count {
			return false
		}
	}
	return true
}

func draReqCount(req map[string]*api.DRAResource, class string) int64 {
	if class == "" || req == nil || req[class] == nil || req[class].Count <= 0 {
		return 0
	}
	return req[class].Count
}

// resourcesFitNode verifies scalar fit, DRA per-class fit (including overlap
// rejection), and—for EVERY KEP-5004 extended-resource alias on node (both the
// primary GPU resource and any secondary resource such as a NIC)—joint
// physical demand against both scalar and DRA views regardless of whether the
// task requests scalar-only, explicit-DRA-only, or both.
func resourcesFitNode(
	node *api.NodeInfo,
	need *api.Resource,
	draReq map[string]*api.DRAResource,
	idle *api.Resource,
	draIdle map[string]int64,
	_ v1.ResourceName,
	_ string,
) bool {
	if !need.LessEqual(idle, api.Zero) || !draFitsNode(node, draReq, draIdle) {
		return false
	}
	if node == nil {
		return true
	}
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		scalarNeed := need.Get(res)
		explicitNeed := draReqCount(draReq, ext.DeviceClass)
		if scalarNeed <= 0 && explicitNeed <= 0 {
			continue
		}
		if node.DRADeviceClasses[ext.DeviceClass].OverlapsOtherClass {
			return false
		}
		jointMilli := scalarNeed + float64(explicitNeed)*gpuMilli
		if jointMilli > idle.Get(res) {
			return false
		}
		if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
			if int64(math.Ceil(jointMilli/gpuMilli)) > draIdle[ext.DeviceClass] {
				return false
			}
		}
	}
	return true
}

// consumeFromIdle deducts need and draReq from a node's scalar and DRA idle
// buckets, keeping EVERY KEP-5004 aliased scalar/DRA pair synchronized so no
// cross-mode plan can spend the same physical devices twice.
func consumeFromIdle(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, need *api.Resource, draReq map[string]*api.DRAResource, _ v1.ResourceName, _ string) {
	idle.Sub(need)
	for class, r := range draReq {
		if r != nil && r.Count > 0 && draIdle != nil {
			draIdle[class] -= r.Count
		}
	}
	if node == nil {
		return
	}
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		if s := need.Get(res); s > 0 && draIdle != nil {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] -= int64(math.Ceil(s / gpuMilli))
			}
		}
		if d := draReqCount(draReq, ext.DeviceClass); d > 0 {
			idle.SetScalar(res, idle.Get(res)-float64(d)*gpuMilli)
		}
	}
}

// consumeFromIdleClamped mirrors consumeFromIdle while flooring every dimension
// at zero (for ledger snapshots that later plans consume).
func consumeFromIdleClamped(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, need *api.Resource, draReq map[string]*api.DRAResource, _ v1.ResourceName, _ string) {
	subClamped(idle, need)
	for class, r := range draReq {
		if r != nil && r.Count > 0 && draIdle != nil {
			draIdle[class] = max(draIdle[class]-r.Count, 0)
		}
	}
	if node == nil {
		return
	}
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		if s := need.Get(res); s > 0 && draIdle != nil {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] = max(draIdle[ext.DeviceClass]-int64(math.Ceil(s/gpuMilli)), 0)
			}
		}
		if d := draReqCount(draReq, ext.DeviceClass); d > 0 {
			idle.SetScalar(res, max(idle.Get(res)-float64(d)*gpuMilli, 0))
		}
	}
}

// releaseIntoIdle credits a node's scalar and DRA idle buckets with the
// resources freed when task leaves, keeping EVERY KEP-5004 aliased pair in sync.
func releaseIntoIdle(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, task *api.TaskInfo, _ v1.ResourceName, _ string) {
	if node == nil || task == nil {
		return
	}
	relScalar := node.Releasable(task)
	idle.Add(relScalar)
	for class := range task.DRAResreq {
		if n := node.EffectiveDRAReleasable(task, class); n > 0 && draIdle != nil {
			draIdle[class] += n
		}
	}
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		if rs := relScalar.Get(res); rs > 0 && draIdle != nil {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] += int64(rs / gpuMilli)
			}
		}
		if rd := node.EffectiveDRAReleasable(task, ext.DeviceClass); rd > 0 {
			idle.SetScalar(res, idle.Get(res)+float64(rd)*gpuMilli)
		}
	}
}

// subtractHoldFromIdle deducts outstanding capacity-upgrade holds from a node's
// scalar and per-DeviceClass DRA idle buckets without mixing unlike pools on
// non-aliased nodes, while keeping EVERY KEP-5004 aliased pair synchronized.
func subtractHoldFromIdle(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) {
	if idx == nil || node == nil {
		return
	}
	scalarOut := idx.outstandingScalar(node.Name, draClass)
	draOut := idx.outstandingDRA(node.Name)

	if scalarOut > 0 {
		if node.Allocatable.Get(gpu) > 0 {
			idle.SetScalar(gpu, max(idle.Get(gpu)-scalarOut, 0))
		}
		if ext, ok := node.DRAExtendedResources[gpu]; ok && ext.DeviceClass != "" && len(draIdle) > 0 {
			if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
				draIdle[ext.DeviceClass] = max(draIdle[ext.DeviceClass]-int64(math.Ceil(scalarOut/gpuMilli)), 0)
			}
		}
	}
	for class, count := range draOut {
		if count <= 0 {
			continue
		}
		if len(draIdle) > 0 {
			draIdle[class] = max(draIdle[class]-count, 0)
		}
		for res, ext := range node.DRAExtendedResources {
			if ext.DeviceClass == class && node.Allocatable.Get(res) > 0 {
				idle.SetScalar(res, max(idle.Get(res)-float64(count)*gpuMilli, 0))
			}
		}
	}
}

func draRequestKey(req map[string]*api.DRAResource) string {
	if len(req) == 0 {
		return ""
	}
	classes := make([]string, 0, len(req))
	for class, r := range req {
		if r != nil && r.Count > 0 {
			classes = append(classes, class)
		}
	}
	if len(classes) == 0 {
		return ""
	}
	sort.Strings(classes)
	parts := make([]string, 0, len(classes))
	for _, class := range classes {
		parts = append(parts, fmt.Sprintf("%s=%d", class, req[class].Count))
	}
	return strings.Join(parts, ",")
}
