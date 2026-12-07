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

// Capacity-upgrade moves are transactions that span many scheduler sessions,
// so their state lives on the cluster, not in memory:
//
//   - A hold on a target node (CapacityUpgradeHoldsAnnotation) reserves a
//     GPU quantity for one move. The hold predicate rejects every other
//     GPU pod that would eat into that quantity, so the GPUs stay free for
//     the mover's successor across the sessions the move takes, and nothing
//     but that successor can take the place of a pod the move displaces.
//   - A drain on a source node (CapacityUpgradeDrainsAnnotation) marks a
//     node whose GPUs are being vacated by a move. The drain predicate lets a
//     GPU pod use only the node's real idle GPUs, never the ones still held by
//     terminating pods, so the successor cannot be pipelined back onto the
//     capacity its predecessor is releasing.
//
// A move advances through phases derived from that state every session:
// held (holds written; the pods the hold displaces are evicted, then the
// move waits for the held GPUs to be idle and the movers to still fit) ->
// placing (drains written, movers evicted, waiting for the
// successor to bind onto the held GPUs) -> done (hold claimed by the
// successor and released). A hold that does not progress within its TTL
// expires and is released, and a hold whose fragments are inconsistent is
// abandoned; both leave the cluster no worse than before the move started.
// Nothing but the movers and the pods their holds name as displaced is ever
// evicted.

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
)

const (
	// CapacityUpgradeHoldsAnnotation carries the JSON list of capacityHold
	// fragments on a target node.
	CapacityUpgradeHoldsAnnotation = "exa.ai/capacity-upgrade-holds"
	// CapacityUpgradeDrainsAnnotation carries the JSON list of capacityDrain
	// entries on a source node.
	CapacityUpgradeDrainsAnnotation = "exa.ai/capacity-upgrade-drains"
	// CapacityUpgradeCountAnnotation is the number of moves a PodGroup (and
	// the PodGroups it succeeded) has been through; it bounds restarts.
	CapacityUpgradeCountAnnotation = "exa.ai/capacity-upgrade-count"
	// capacityUpgradeProbeAnnotation marks the in-memory probe tasks the
	// planner evaluates against target nodes so the hold predicates do not
	// treat them as foreign pods.
	capacityUpgradeProbeAnnotation = "exa.ai/capacity-upgrade-probe"
	// ownerIdentityKey is the identity pseudo-label used for pods that lack
	// the configured identity labels: the controller owner's UID.
	ownerIdentityKey = "exa.ai/owner-uid"
	// gpuMilli converts between scheduler resource units and GPU counts.
	gpuMilli = 1000
)

// capacityHold is one node's share of a move's target reservation.
type capacityHold struct {
	// Move identifies the transaction: "<namespace>/<podgroup>@<started>".
	Move string `json:"move"`
	// Group is the mover PodGroup's job key ("<namespace>/<podgroup>").
	Group string `json:"group"`
	// Nodes lists every node carrying a fragment of this move; a move whose
	// fragments do not all exist is abandoned rather than executed.
	Nodes []string `json:"nodes"`
	// Movers are the UIDs of the pods the move evicts.
	Movers []string `json:"movers"`
	// Displaced are the UIDs of the pods running on this node that the
	// move evicts to make room for its reservation here.
	Displaced []string `json:"displaced,omitempty"`
	// Identity is the label set a pod must carry to claim this hold.
	Identity map[string]string `json:"identity"`
	// Gpus is the GPU count reserved on this node.
	Gpus float64 `json:"gpus"`
	// ScalarGpus, when set (on holds carrying DRACounts), records the exact
	// scalar GPU count reserved by the producer so consumers with a different
	// DRA DeviceClass pairing never misinterpret Gpus - DRACounts[class].
	ScalarGpus *float64 `json:"scalarGpus,omitempty"`
	// DRACounts maps each DRA DeviceClass name to the explicit ResourceClaim
	// device count reserved on this node (empty for scalar GPU holds).
	DRACounts map[string]int64 `json:"draCounts,omitempty"`
	// Priority is the mover's priority; the successor must not be outbid.
	Priority int32 `json:"priority"`
	// Moves is the mover PodGroup's move count including this move; it is
	// carried to the successor PodGroup on claim.
	Moves int `json:"moves"`
	// Replica marks the move of one of several independent pods sharing
	// the mover's PodGroup. Its claim lifts the group's cooldown clock
	// instead of restarting it, so the next replica may move; a move that
	// expires or is abandoned leaves the clock set when it started.
	Replica bool `json:"replica,omitempty"`
	// Target and From are the capacity types for logs and metrics.
	Target string `json:"target"`
	From   string `json:"from"`
	// Until is the RFC3339 deadline of the current phase.
	Until string `json:"until"`
	// EvictedAt is set once the movers have been evicted (placing phase).
	EvictedAt string `json:"evictedAt,omitempty"`
	// Siblings, set with EvictedAt, are the UIDs of the pods other than the
	// movers that carried the hold's identity at the eviction and could
	// still land on the hold's nodes (pending, or already there). None of
	// them is the successor, however close its creation is to EvictedAt:
	// both times have one-second resolution, so createdAfter alone cannot
	// tell a replica created in the eviction's second from the successor.
	Siblings []string `json:"siblings,omitempty"`
}

// capacityDrain marks a node whose GPUs a move is vacating.
type capacityDrain struct {
	Move  string `json:"move"`
	Until string `json:"until"`
}

// gang reports whether the move restarts more than one pod.
func (h capacityHold) gang() bool { return len(h.Movers) > 1 }

func (h capacityHold) kind() string {
	if h.gang() {
		return "gang"
	}
	return "pod"
}

// capacityUpgradeMove is a move reassembled from its node fragments.
type capacityUpgradeMove struct {
	id string
	// hold is the merged view: the latest deadline and any EvictedAt.
	hold capacityHold
	// fragments maps each node that carries the move to its fragment.
	fragments map[string]capacityHold
}

// evicted reports whether the movers have been evicted (placing phase).
func (m *capacityUpgradeMove) evicted() bool { return m.hold.EvictedAt != "" }

// complete reports whether every node the move lists carries a fragment.
func (m *capacityUpgradeMove) complete() bool {
	for _, node := range m.hold.Nodes {
		if _, ok := m.fragments[node]; !ok {
			return false
		}
	}
	return len(m.fragments) == len(m.hold.Nodes)
}

// capacityUpgradeIndex is the cluster's capacity-upgrade state as read from
// node annotations at session open.
type capacityUpgradeIndex struct {
	holds  map[string][]capacityHold
	drains map[string][]capacityDrain
	moves  map[string]*capacityUpgradeMove
	// groups marks mover PodGroups with a move in flight.
	groups map[string]bool
	// movers marks pods a move in flight evicts.
	movers map[types.UID]bool
	// displaced marks pods a move in flight evicts from its target nodes;
	// their GPUs are promised to that move's hold.
	displaced map[types.UID]bool
	// malformed lists nodes whose annotations could not be decoded.
	malformed map[string]string
}

func newCapacityUpgradeIndex() *capacityUpgradeIndex {
	return &capacityUpgradeIndex{
		holds:     map[string][]capacityHold{},
		drains:    map[string][]capacityDrain{},
		moves:     map[string]*capacityUpgradeMove{},
		groups:    map[string]bool{},
		movers:    map[types.UID]bool{},
		displaced: map[types.UID]bool{},
		malformed: map[string]string{},
	}
}

// indexCapacityUpgrade decodes every node's hold and drain annotations. A
// node whose annotation does not decode is recorded as malformed and
// contributes nothing; maintenance clears it.
func indexCapacityUpgrade(nodes map[string]*api.NodeInfo) *capacityUpgradeIndex {
	idx := newCapacityUpgradeIndex()
	for _, node := range nodes {
		if node.Node == nil {
			continue
		}
		var holds []capacityHold
		var drains []capacityDrain
		if raw, ok := node.Node.Annotations[CapacityUpgradeHoldsAnnotation]; ok && raw != "" {
			decoded, err := decodeHolds(raw)
			if err != nil {
				idx.malformed[node.Name] = fmt.Sprintf("holds: %v", err)
				continue
			}
			holds = decoded
		}
		if raw, ok := node.Node.Annotations[CapacityUpgradeDrainsAnnotation]; ok && raw != "" {
			if err := json.Unmarshal([]byte(raw), &drains); err != nil {
				idx.malformed[node.Name] = fmt.Sprintf("drains: %v", err)
				continue
			}
		}
		for _, hold := range holds {
			idx.addHold(node.Name, hold)
		}
		if len(drains) > 0 {
			idx.drains[node.Name] = drains
		}
	}
	return idx
}

// decodeHolds parses a node's hold annotation; any fragment that cannot
// identify its move or its reservation makes the whole annotation
// malformed, since a partially trusted node could let a move proceed with
// only some of its reservation.
func decodeHolds(raw string) ([]capacityHold, error) {
	var holds []capacityHold
	if err := json.Unmarshal([]byte(raw), &holds); err != nil {
		return nil, err
	}
	for _, hold := range holds {
		if hold.Move == "" || hold.Group == "" || hold.Gpus <= 0 || (hold.ScalarGpus != nil && *hold.ScalarGpus < 0) || len(hold.Nodes) == 0 || len(hold.Movers) == 0 {
			return nil, fmt.Errorf("fragment for move %q missing move, group, gpus, nodes or movers", hold.Move)
		}
	}
	return holds, nil
}

func (idx *capacityUpgradeIndex) addHold(node string, hold capacityHold) {
	idx.holds[node] = append(idx.holds[node], hold)
	move, ok := idx.moves[hold.Move]
	if !ok {
		move = &capacityUpgradeMove{id: hold.Move, hold: hold, fragments: map[string]capacityHold{}}
		idx.moves[hold.Move] = move
	}
	move.fragments[node] = hold
	if hold.Until > move.hold.Until {
		move.hold.Until = hold.Until
	}
	if hold.EvictedAt != "" && move.hold.EvictedAt == "" {
		move.hold.EvictedAt = hold.EvictedAt
		move.hold.Siblings = hold.Siblings
	}
	idx.groups[hold.Group] = true
	for _, uid := range hold.Movers {
		idx.movers[types.UID(uid)] = true
	}
	for _, uid := range hold.Displaced {
		idx.displaced[types.UID(uid)] = true
	}
}

// removeMove drops every fragment and drain of a move.
func (idx *capacityUpgradeIndex) removeMove(id string) (touched []string) {
	for node, holds := range idx.holds {
		kept := holds[:0:0]
		for _, hold := range holds {
			if hold.Move != id {
				kept = append(kept, hold)
			}
		}
		if len(kept) != len(holds) {
			idx.holds[node] = kept
			touched = append(touched, node)
		}
	}
	for node, drains := range idx.drains {
		kept := drains[:0:0]
		for _, drain := range drains {
			if drain.Move != id {
				kept = append(kept, drain)
			}
		}
		if len(kept) != len(drains) {
			idx.drains[node] = kept
			touched = append(touched, node)
		}
	}
	if move, ok := idx.moves[id]; ok {
		delete(idx.groups, move.hold.Group)
		for _, uid := range move.hold.Movers {
			delete(idx.movers, types.UID(uid))
		}
		for _, fragment := range move.fragments {
			for _, uid := range fragment.Displaced {
				delete(idx.displaced, types.UID(uid))
			}
		}
		delete(idx.moves, id)
	}
	sort.Strings(touched)
	return touched
}

// outstanding is the GPU quantity (scheduler units) held on a node by every
// move in flight.
func (idx *capacityUpgradeIndex) outstanding(node string) float64 {
	total := 0.0
	for _, hold := range idx.holds[node] {
		total += hold.Gpus * gpuMilli
	}
	return total
}

// scalarGPUs returns the hold's scalar GPU reservation in scheduler units.
// When ScalarGpus was persisted by the producer it is authoritative regardless
// of the consumer's DRA DeviceClass pairing; otherwise (pure scalar holds or
// holds written before ScalarGpus existed) it falls back to Gpus minus the
// paired DeviceClass count.
func (h capacityHold) scalarGPUs(fallbackDraClass string) float64 {
	if h.ScalarGpus != nil {
		return max(*h.ScalarGpus, 0) * gpuMilli
	}
	draGPUs := 0.0
	if fallbackDraClass != "" {
		draGPUs = float64(h.DRACounts[fallbackDraClass]) * gpuMilli
	}
	return max(h.Gpus*gpuMilli-draGPUs, 0)
}

// outstandingScalar is the scalar GPU quantity (scheduler units) held on a
// node, honoring producer-recorded ScalarGpus when present.
func (idx *capacityUpgradeIndex) outstandingScalar(node string, draClass string) float64 {
	total := 0.0
	for _, hold := range idx.holds[node] {
		total += hold.scalarGPUs(draClass)
	}
	return total
}

// outstandingDRA returns the total explicit DRA device counts held on node
// across all moves in flight, keyed by DeviceClass.
func (idx *capacityUpgradeIndex) outstandingDRA(node string) map[string]int64 {
	var out map[string]int64
	for _, hold := range idx.holds[node] {
		for class, count := range hold.DRACounts {
			if count <= 0 {
				continue
			}
			if out == nil {
				out = map[string]int64{}
			}
			out[class] += count
		}
	}
	return out
}

func (idx *capacityUpgradeIndex) outstandingDRAClass(node, class string) int64 {
	if class == "" {
		return 0
	}
	var total int64
	for _, hold := range idx.holds[node] {
		total += hold.DRACounts[class]
	}
	return total
}

// drained reports whether a node carries at least one drain.
func (idx *capacityUpgradeIndex) drained(node string) bool {
	return len(idx.drains[node]) > 0
}

// held reports whether a node carries at least one hold.
func (idx *capacityUpgradeIndex) held(node string) bool {
	return len(idx.holds[node]) > 0
}

// committed reports whether a move in flight relies on the task: it is a
// mover or a pod the move displaces (the move evicts it), or a successor
// claiming a hold on its node.
func (idx *capacityUpgradeIndex) committed(task *api.TaskInfo) bool {
	if task.Pod == nil {
		return false
	}
	return idx.movers[task.Pod.UID] || idx.displaced[task.Pod.UID] || idx.claimant(task.NodeName, task)
}

// claimant reports whether a task on the node may claim one of the node's
// holds (see holdMatches). The hold predicate, the hold preference, the
// displaceable pods and the claim itself all go by it, so they agree on
// which pod the held GPUs are for.
func (idx *capacityUpgradeIndex) claimant(node string, task *api.TaskInfo) bool {
	for _, hold := range idx.holds[node] {
		if holdMatches(hold, task) {
			return true
		}
	}
	return false
}

// holdMatches reports whether task may claim hold: it carries the hold's
// identity, is not one of its movers, and can be their successor.
//
//   - Once the movers are evicted, the successor is a pod created at or
//     after the eviction that is not one of the hold's Siblings.
//   - Before, a replica move has no successor yet: every other replica of
//     the group carries the mover's identity, and one that took the held
//     GPUs would keep the mover from ever being evicted. Other moves admit
//     a pod carrying the identity (a gang its owner restarted on its own).
func holdMatches(hold capacityHold, task *api.TaskInfo) bool {
	if task.Pod == nil {
		return false
	}
	for _, uid := range hold.Movers {
		if types.UID(uid) == task.Pod.UID {
			return false
		}
	}
	if hold.EvictedAt == "" {
		if hold.Replica {
			return false
		}
	} else {
		evictedAt, err := time.Parse(time.RFC3339, hold.EvictedAt)
		if err != nil || !createdAfter(task, evictedAt) {
			return false
		}
		for _, uid := range hold.Siblings {
			if types.UID(uid) == task.Pod.UID {
				return false
			}
		}
	}
	return identityMatches(hold.Identity, task.Pod)
}

// identityMatches reports whether pod carries every identity entry.
func identityMatches(identity map[string]string, pod *v1.Pod) bool {
	if len(identity) == 0 {
		return false
	}
	for key, want := range identity {
		if key == ownerIdentityKey {
			owner := metav1.GetControllerOf(pod)
			if owner == nil || string(owner.UID) != want {
				return false
			}
			continue
		}
		if pod.Labels[key] != want {
			return false
		}
	}
	return true
}

// podIdentity derives the label set the pod's successor will carry: the
// first configured identity label set the pod carries in full, else its
// controller owner's UID. A pod with neither has no identity and cannot be
// moved, since its successor could never be recognised.
func podIdentity(pod *v1.Pod, identitySets [][]string) (map[string]string, bool) {
	for _, keys := range identitySets {
		if identity, ok := labelIdentity(pod, keys); ok {
			return identity, true
		}
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.UID == "" {
		return nil, false
	}
	return map[string]string{ownerIdentityKey: string(owner.UID)}, true
}

// labelIdentity is the pod's values for keys, or false when any is missing
// or empty.
func labelIdentity(pod *v1.Pod, keys []string) (map[string]string, bool) {
	if len(keys) == 0 {
		return nil, false
	}
	identity := make(map[string]string, len(keys))
	for _, key := range keys {
		value, ok := pod.Labels[key]
		if !ok || value == "" {
			return nil, false
		}
		identity[key] = value
	}
	return identity, true
}

// groupIdentity is the identity shared by every member, or false when the
// members disagree (the successor could not be told from a sibling gang).
func groupIdentity(members []*api.TaskInfo, identitySets [][]string) (map[string]string, bool) {
	var identity map[string]string
	for _, member := range members {
		id, ok := podIdentity(member.Pod, identitySets)
		if !ok {
			return nil, false
		}
		if identity == nil {
			identity = id
			continue
		}
		if len(id) != len(identity) {
			return nil, false
		}
		for key, value := range identity {
			if id[key] != value {
				return nil, false
			}
		}
	}
	return identity, identity != nil
}

func taskGpuWithDRA(task *api.TaskInfo, gpu v1.ResourceName, draClass string) float64 {
	return api.TaskMaxResourceRequest(task, gpu, draClass)
}

func releasableGpuWithDRA(node *api.NodeInfo, task *api.TaskInfo, gpu v1.ResourceName, draClass string) float64 {
	scalarUnusable := task.Resreq.Get(gpu) - node.Releasable(task).Get(gpu)
	scalarReleasable := max(taskGpuNeed(task, gpu).Get(gpu)-scalarUnusable, 0)
	if draClass == "" {
		return scalarReleasable
	}
	return scalarReleasable + float64(node.EffectiveDRAReleasable(task, draClass))*gpuMilli
}

// isProbe reports whether the task is one of the planner's fit probes.
func isProbe(task *api.TaskInfo) bool {
	return task.Pod != nil && task.Pod.Annotations[capacityUpgradeProbeAnnotation] == "true"
}

// capacityUpgradePredicateFn is the hold and drain predicate. It runs for
// every GPU pod in allocate, preempt and backfill:
//
//   - On a held node, a pod that is not a claimant of one of the node's holds
//     may use only the GPUs left after every hold is honoured, measured
//     against the node's future idle exactly as allocate does; a claimant is
//     unrestricted.
//   - On a drained node, every pod may use only the node's real idle GPUs.
//     Releasing capacity — the drained movers — is off limits until it is
//     actually free, at which point the drain has nothing left to protect
//     and node scoring decides.
//
// Rejections are UnschedulableAndUnresolvable so preempt cannot route around
// them by evicting more pods.
func capacityUpgradePredicateFn(idx *capacityUpgradeIndex, gpu v1.ResourceName) api.PredicateFn {
	return capacityUpgradePredicateFnWithDRA(idx, gpu, api.DefaultDRADeviceClass(gpu))
}

func capacityUpgradePredicateFnWithDRA(idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) api.PredicateFn {
	return func(task *api.TaskInfo, node *api.NodeInfo) error {
		if task.Pod == nil || node == nil || isProbe(task) {
			return nil
		}
		drained := idx.drained(node.Name)
		hasHolds := idx.outstanding(node.Name) > 0 || len(idx.outstandingDRA(node.Name)) > 0
		if !drained && !hasHolds {
			return nil
		}

		aliasedClasses := make(map[string]bool, len(node.DRAExtendedResources))
		for _, ext := range node.DRAExtendedResources {
			if ext.DeviceClass != "" {
				aliasedClasses[ext.DeviceClass] = true
			}
		}

		if drained {
			if hasUnknownDRAClaim(task) && (len(node.DRADeviceClasses) > 0 || len(node.DRAExtendedResources) > 0) {
				return api.NewFitErrWithStatus(task, node, &api.Status{
					Code:   api.UnschedulableAndUnresolvable,
					Reason: "capacityUpgrade: node is draining, opaque or unresolved DRA claim cannot be verified against idle capacity",
				})
			}
			for res, ext := range node.DRAExtendedResources {
				if ext.DeviceClass == "" {
					continue
				}
				jointNeed := task.InitResreq.Get(res) + float64(api.TaskDRACount(task, ext.DeviceClass))*gpuMilli
				if jointNeed <= 0 {
					continue
				}
				acct := node.EffectiveResourceAccounting(res, ext.DeviceClass)
				idle := acct.Idle - acct.Pipelined
				if jointNeed > idle {
					return api.NewFitErrWithStatus(task, node, &api.Status{
						Code:   api.UnschedulableAndUnresolvable,
						Reason: fmt.Sprintf("capacityUpgrade: node is draining, %v %s idle", idle/gpuMilli, res),
					})
				}
			}
			if _, gpuAliased := node.DRAExtendedResources[gpu]; !gpuAliased {
				if scalarNeed := task.InitResreq.Get(gpu); scalarNeed > 0 {
					idle := node.Idle.Get(gpu) - node.Pipelined.Get(gpu)
					if scalarNeed > idle {
						return api.NewFitErrWithStatus(task, node, &api.Status{
							Code:   api.UnschedulableAndUnresolvable,
							Reason: fmt.Sprintf("capacityUpgrade: node is draining, %v GPUs idle", idle/gpuMilli),
						})
					}
				}
			}
			for class, req := range task.DRAResreq {
				if req == nil || req.Count <= 0 || aliasedClasses[class] {
					continue
				}
				_, _, dIdle, _, dPipe := node.EffectiveDRAClassAccounting(class)
				if req.Count > dIdle-dPipe {
					return api.NewFitErrWithStatus(task, node, &api.Status{
						Code:   api.UnschedulableAndUnresolvable,
						Reason: fmt.Sprintf("capacityUpgrade: node is draining, %d %s devices idle", dIdle-dPipe, class),
					})
				}
			}
		}

		if !hasHolds || idx.claimant(node.Name, task) {
			return nil
		}

		if hasUnknownDRAClaim(task) {
			gpuExt, gpuExtendedAliased := node.DRAExtendedResources[gpu]
			if len(idx.outstandingDRA(node.Name)) > 0 || (gpuExtendedAliased && gpuExt.DeviceClass != "" && idx.outstanding(node.Name) > 0) {
				return api.NewFitErrWithStatus(task, node, &api.Status{
					Code:   api.UnschedulableAndUnresolvable,
					Reason: "capacityUpgrade: opaque or unresolved DRA claim cannot bypass held capacity",
				})
			}
		}

		// Fail closed when any overlapping DeviceClass pool on node has held
		// capacity (explicit DRA or KEP-5004 aliased scalar) and the bystander
		// requests an overlapping DeviceClass (explicitly or via KEP-5004).
		hasOverlappingHold := false
		for class, held := range idx.outstandingDRA(node.Name) {
			if held > 0 && node.DRADeviceClasses[class].OverlapsOtherClass {
				hasOverlappingHold = true
				break
			}
		}
		if !hasOverlappingHold {
			for res, ext := range node.DRAExtendedResources {
				if ext.DeviceClass == "" || !node.DRADeviceClasses[ext.DeviceClass].OverlapsOtherClass {
					continue
				}
				if (res == gpu && idx.outstandingScalar(node.Name, draClass) > 0) ||
					idx.outstandingDRAClass(node.Name, ext.DeviceClass) > 0 {
					hasOverlappingHold = true
					break
				}
			}
		}
		if hasOverlappingHold {
			taskUsesOverlap := false
			for class, req := range task.DRAResreq {
				if req != nil && req.Count > 0 && node.DRADeviceClasses[class].OverlapsOtherClass {
					taskUsesOverlap = true
					break
				}
			}
			if !taskUsesOverlap {
				for res, ext := range node.DRAExtendedResources {
					if ext.DeviceClass != "" && node.DRADeviceClasses[ext.DeviceClass].OverlapsOtherClass && task.InitResreq.Get(res) > 0 {
						taskUsesOverlap = true
						break
					}
				}
			}
			if taskUsesOverlap {
				return api.NewFitErrWithStatus(task, node, &api.Status{
					Code:   api.UnschedulableAndUnresolvable,
					Reason: "capacityUpgrade: overlapping DRA DeviceClass cannot bypass held capacity",
				})
			}
		}

		// Check every KEP-5004 aliased resource (primary GPU and secondary
		// resources such as NICs) with reconciled scalar+DRA occupancy so a
		// scalar-only, DRA-only, or mixed bystander cannot consume held devices.
		for res, ext := range node.DRAExtendedResources {
			if ext.DeviceClass == "" {
				continue
			}
			heldMilli := float64(idx.outstandingDRAClass(node.Name, ext.DeviceClass)) * gpuMilli
			if res == gpu {
				heldMilli += idx.outstandingScalar(node.Name, draClass)
			}
			if heldMilli <= 0 {
				continue
			}
			jointNeed := task.InitResreq.Get(res) + float64(api.TaskDRACount(task, ext.DeviceClass))*gpuMilli
			if jointNeed <= 0 {
				continue
			}
			acct := node.EffectiveResourceAccounting(res, ext.DeviceClass)
			if jointNeed > acct.FutureIdle()-heldMilli {
				return api.NewFitErrWithStatus(task, node, &api.Status{
					Code:   api.UnschedulableAndUnresolvable,
					Reason: fmt.Sprintf("capacityUpgrade: %v %s held for a capacity upgrade", heldMilli/gpuMilli, res),
				})
			}
		}

		if _, gpuAliased := node.DRAExtendedResources[gpu]; !gpuAliased {
			if scalarNeed := task.InitResreq.Get(gpu); scalarNeed > 0 {
				if outstanding := idx.outstandingScalar(node.Name, draClass); outstanding > 0 {
					if scalarNeed > node.FutureIdle().Get(gpu)-outstanding {
						return api.NewFitErrWithStatus(task, node, &api.Status{
							Code:   api.UnschedulableAndUnresolvable,
							Reason: fmt.Sprintf("capacityUpgrade: %v GPUs held for a capacity upgrade", outstanding/gpuMilli),
						})
					}
				}
			}
		}
		for class, req := range task.DRAResreq {
			if req == nil || req.Count <= 0 || aliasedClasses[class] {
				continue
			}
			held := idx.outstandingDRAClass(node.Name, class)
			if held <= 0 {
				continue
			}
			_, _, dIdle, dRel, dPipe := node.EffectiveDRAClassAccounting(class)
			if req.Count > (dIdle+dRel-dPipe)-held {
				return api.NewFitErrWithStatus(task, node, &api.Status{
					Code:   api.UnschedulableAndUnresolvable,
					Reason: fmt.Sprintf("capacityUpgrade: %d %s devices held for a capacity upgrade", held, class),
				})
			}
		}
		return nil
	}
}

// heldNodePreference outweighs every other node-order signal (capacitycost
// scores tiers in the low thousands, binpack 0-100 per weight) so a
// successor lands on the capacity held for it rather than on any other node
// that happens to fit; it never vetoes, so a successor that cannot use its
// hold still schedules.
const heldNodePreference = float64(100000)

// capacityUpgradeNodeOrderFn steers a hold's claimant onto the nodes
// holding for it.
func capacityUpgradeNodeOrderFn(idx *capacityUpgradeIndex, gpu v1.ResourceName) api.NodeOrderFn {
	return capacityUpgradeNodeOrderFnWithDRA(idx, gpu, api.DefaultDRADeviceClass(gpu))
}

func capacityUpgradeNodeOrderFnWithDRA(idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) api.NodeOrderFn {
	return func(task *api.TaskInfo, node *api.NodeInfo) (float64, error) {
		if task.Pod == nil || api.TaskInitResourceRequest(task, gpu, draClass) <= 0 {
			return 0, nil
		}
		if idx.claimant(node.Name, task) {
			return heldNodePreference, nil
		}
		return 0, nil
	}
}

// nodeState is the desired annotation state of one node.
type nodeState struct {
	holds  []capacityHold
	drains []capacityDrain
}

// groupStamp is a PodGroup cooldown/count update; an empty last removes the
// cooldown clock, and repack also spends the gpuFragmentation eviction cap
// shared with this strategy.
type groupStamp struct {
	namespace, name string
	last            string
	moves           int
	repack          bool
}

// moveStep is one move's action for this session. Node writes come first;
// if any fails the step's evictions are skipped and the step is retried,
// from the cluster state, next session.
type moveStep struct {
	id   string
	hold capacityHold
	// gpus is the move's total GPU count across fragments.
	gpus    float64
	outcome string
	reason  string
	nodes   map[string]nodeState
	// first lists the nodes written before the rest. Source drains are
	// written before the hold records the eviction, so a write that fails
	// part-way never leaves movers evicted (this session or a later one)
	// without their sources drained.
	first  []string
	groups []groupStamp
	// movers are evicted once the writes succeed.
	movers []*api.TaskInfo
	// displaced are the pods evicted from the move's target nodes to make
	// room for it; a step evicts these or the movers, never both.
	displaced []*api.TaskInfo
}

// advanceCapacityUpgradeMoves derives this session's actions from the moves
// in flight. It is pure: it mutates idx to the desired end state and returns
// the steps that realise it, in order.
func advanceCapacityUpgradeMoves(
	idx *capacityUpgradeIndex,
	nodes map[string]*api.NodeInfo,
	jobs map[api.JobID]*api.JobInfo,
	conf *capacityUpgradeConf,
	now time.Time,
	predicate capacityUpgradePredicate,
) []moveStep {
	gpu := v1.ResourceName(conf.GpuResource)
	draClass := conf.gpuDraDeviceClass()
	ttl := time.Duration(conf.HoldTTLSeconds) * time.Second
	steps := make([]moveStep, 0)

	for node, reason := range idx.malformed {
		step := moveStep{id: node, outcome: "malformed", reason: reason, nodes: map[string]nodeState{}}
		delete(idx.holds, node)
		delete(idx.drains, node)
		step.nodes[node] = nodeState{}
		steps = append(steps, step)
	}

	ids := make([]string, 0, len(idx.moves))
	for id := range idx.moves {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		move := idx.moves[id]
		hold := move.hold
		step := moveStep{id: id, hold: hold, nodes: map[string]nodeState{}}
		for _, fragment := range move.fragments {
			step.gpus += fragment.Gpus
		}

		until, err := time.Parse(time.RFC3339, hold.Until)
		var evictedErr error
		if move.evicted() {
			_, evictedErr = time.Parse(time.RFC3339, hold.EvictedAt)
		}
		switch {
		case err != nil:
			step.outcome, step.reason = "abandoned", "unparseable deadline"
		case evictedErr != nil:
			step.outcome, step.reason = "abandoned", "unparseable eviction time"
		case !move.complete():
			step.outcome, step.reason = "abandoned", "fragments missing"
		case !now.Before(until):
			step.outcome = "expired"
			if move.evicted() {
				step.reason = "successor never claimed the hold"
			} else {
				step.reason = "held capacity never idle"
			}
		}
		for _, node := range hold.Nodes {
			if step.outcome == "" && nodes[node] == nil {
				step.outcome, step.reason = "abandoned", "target node "+node+" gone"
			}
		}
		if step.outcome != "" {
			for _, node := range idx.removeMove(id) {
				step.nodes[node] = nodeState{holds: idx.holds[node], drains: idx.drains[node]}
			}
			steps = append(steps, step)
			continue
		}

		movers := runningMovers(hold, jobs)

		if move.evicted() {
			// Placing: release each fragment its successor has claimed;
			// re-evict movers that are somehow still running (an earlier
			// eviction did not take). Only a successor counts (see
			// holdMatches): a sibling of the mover that already ran on the
			// target, or was pending at the eviction, carries the same
			// identity but is not the successor.
			step.movers = append(step.movers, movers...)
			claimed := 0
			successors := map[api.JobID]*api.JobInfo{}
			for _, node := range hold.Nodes {
				fragment := move.fragments[node]
				got := 0.0
				for _, task := range nodes[node].Tasks {
					if !holdMatches(fragment, task) || !placedStatus(task.Status) {
						continue
					}
					got += taskGpuWithDRA(task, gpu, draClass)
					if job := jobs[task.Job]; job != nil && job.PodGroup != nil {
						successors[task.Job] = job
					}
				}
				if got >= fragment.Gpus*gpuMilli {
					claimed++
				}
			}
			if claimed == len(hold.Nodes) {
				step.outcome, step.reason = "claimed", "successor bound onto held capacity"
				last := now.UTC().Format(time.RFC3339)
				if hold.Replica {
					last = ""
				}
				for _, job := range successors {
					step.groups = append(step.groups, groupStamp{
						namespace: job.PodGroup.Namespace, name: job.PodGroup.Name,
						last: last, moves: hold.Moves,
					})
				}
				sort.Slice(step.groups, func(i, j int) bool {
					return step.groups[i].namespace+"/"+step.groups[i].name < step.groups[j].namespace+"/"+step.groups[j].name
				})
				for _, node := range idx.removeMove(id) {
					step.nodes[node] = nodeState{holds: idx.holds[node], drains: idx.drains[node]}
				}
				steps = append(steps, step)
				continue
			}
			if len(step.movers) > 0 {
				step.outcome, step.reason = "evicting", "movers still running after eviction"
				steps = append(steps, step)
			}
			continue
		}

		// Held: once every target node really has its share idle, drain
		// the sources and evict the movers. Until then the pods the hold
		// displaces are evicted to make that share. A share short for any
		// other reason (a pod bound between planning and the hold write
		// took some of it) only comes back when that pod finishes on its
		// own.
		if len(movers) == 0 {
			// The movers are gone without this move evicting them (the
			// job finished or was deleted); nothing can claim the hold.
			step.outcome, step.reason = "abandoned", "movers gone before eviction"
			for _, node := range idx.removeMove(id) {
				step.nodes[node] = nodeState{holds: idx.holds[node], drains: idx.drains[node]}
			}
			steps = append(steps, step)
			continue
		}
		if !targetsIdle(idx, move, nodes, movers, gpu, draClass) {
			if displaced := displacedToEvict(idx, move, nodes, jobs, movers, gpu, draClass, displacedCost(conf, jobs, now)); len(displaced) > 0 && moversFit(move, nodes, movers, moveDisplacedTasks(move, nodes), gpu, draClass, predicate) {
				step.displaced = displaced
				step.outcome, step.reason = "displacing", "making room on held capacity"
				steps = append(steps, step)
			}
			continue
		}
		if !moversFit(move, nodes, movers, nil, gpu, draClass, predicate) {
			continue
		}

		evictedStamp := now.UTC().Format(time.RFC3339)
		deadline := now.Add(ttl).UTC().Format(time.RFC3339)
		siblings := holdSiblings(hold, jobs)
		sources := map[string]bool{}
		for _, mover := range movers {
			if mover.NodeName != "" {
				sources[mover.NodeName] = true
			}
		}
		for node := range sources {
			drains := idx.drains[node]
			replaced := false
			for i := range drains {
				if drains[i].Move == id {
					drains[i].Until = deadline
					replaced = true
				}
			}
			if !replaced {
				drains = append(drains, capacityDrain{Move: id, Until: deadline})
			}
			idx.drains[node] = drains
		}
		for node, holds := range idx.holds {
			for i := range holds {
				if holds[i].Move == id {
					holds[i].EvictedAt = evictedStamp
					holds[i].Until = deadline
					holds[i].Siblings = siblings
				}
			}
			idx.holds[node] = holds
		}
		hold.EvictedAt, hold.Until, hold.Siblings = evictedStamp, deadline, siblings
		move.hold = hold
		for node := range move.fragments {
			move.fragments[node] = idx.holdOf(node, id)
		}
		touched := map[string]bool{}
		for node := range sources {
			touched[node] = true
			step.first = append(step.first, node)
		}
		sort.Strings(step.first)
		for _, node := range hold.Nodes {
			touched[node] = true
		}
		for node := range touched {
			step.nodes[node] = nodeState{holds: idx.holds[node], drains: idx.drains[node]}
		}
		step.hold = hold
		step.movers = movers
		step.outcome, step.reason = "evicting", "held capacity idle"
		steps = append(steps, step)
	}

	// Drains whose move is over, or which outlived their deadline, protect
	// nothing.
	for node, drains := range idx.drains {
		kept := drains[:0:0]
		for _, drain := range drains {
			until, err := time.Parse(time.RFC3339, drain.Until)
			if _, live := idx.moves[drain.Move]; live && err == nil && now.Before(until) {
				kept = append(kept, drain)
			}
		}
		if len(kept) != len(drains) {
			idx.drains[node] = kept
			steps = append(steps, moveStep{
				id: node, outcome: "drain_released", reason: "move finished",
				nodes: map[string]nodeState{node: {holds: idx.holds[node], drains: kept}},
			})
		}
	}
	return steps
}

func (idx *capacityUpgradeIndex) holdOf(node, id string) capacityHold {
	for _, hold := range idx.holds[node] {
		if hold.Move == id {
			return hold
		}
	}
	return capacityHold{}
}

// runningMovers returns the move's mover pods that are still running.
func runningMovers(hold capacityHold, jobs map[api.JobID]*api.JobInfo) []*api.TaskInfo {
	job := jobs[api.JobID(hold.Group)]
	if job == nil {
		return nil
	}
	wanted := map[types.UID]bool{}
	for _, uid := range hold.Movers {
		wanted[types.UID(uid)] = true
	}
	movers := make([]*api.TaskInfo, 0, len(hold.Movers))
	for _, task := range job.Tasks {
		if task.Pod != nil && wanted[task.Pod.UID] && task.Status == api.Running {
			movers = append(movers, task)
		}
	}
	sort.Slice(movers, func(i, j int) bool { return movers[i].Name < movers[j].Name })
	return movers
}

// holdSiblings lists, sorted, the UIDs of the pods other than the hold's
// movers that carry its identity and could still land on its nodes: every
// live one not yet bound to another node. They are recorded as the hold's
// Siblings when the movers are evicted.
func holdSiblings(hold capacityHold, jobs map[api.JobID]*api.JobInfo) []string {
	targets := make(map[string]bool, len(hold.Nodes))
	for _, node := range hold.Nodes {
		targets[node] = true
	}
	movers := make(map[types.UID]bool, len(hold.Movers))
	for _, uid := range hold.Movers {
		movers[types.UID(uid)] = true
	}
	siblings := make([]string, 0)
	for _, job := range jobs {
		for _, task := range job.Tasks {
			if task.Pod == nil || movers[task.Pod.UID] || !liveStatus(task.Status) {
				continue
			}
			if placedStatus(task.Status) && !targets[task.NodeName] {
				continue
			}
			if identityMatches(hold.Identity, task.Pod) {
				siblings = append(siblings, string(task.Pod.UID))
			}
		}
	}
	sort.Strings(siblings)
	return siblings
}

// createdAfter reports whether the task's pod was created at or after the
// given time.
func createdAfter(task *api.TaskInfo, at time.Time) bool {
	created := task.Pod.CreationTimestamp
	return !created.IsZero() && !created.Time.Before(at)
}

// placedStatus reports whether a task's status means it has been bound to
// its node (a task merely allocated or pipelined in the current session
// can still fall through before binding).
func placedStatus(status api.TaskStatus) bool {
	switch status {
	case api.Binding, api.Bound, api.Running:
		return true
	}
	return false
}

// holdCoveredByIdle reports whether a node's reconciled scalar and per-class
// DRA idle buckets cover every GPU and DRA DeviceClass held on it.
func holdCoveredByIdle(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) bool {
	if ext, ok := node.DRAExtendedResources[gpu]; ok && ext.DeviceClass != "" {
		// Reconcile scalar GPU holds and explicit DRA holds targeting the
		// node's actual KEP-5004 GPU DeviceClass together regardless of the
		// configured draClass pairing (handles opt-out "" and custom classes).
		jointHeld := idx.outstandingScalar(node.Name, draClass) + float64(idx.outstandingDRAClass(node.Name, ext.DeviceClass))*gpuMilli
		if draClass == ext.DeviceClass {
			jointHeld = max(jointHeld, idx.outstanding(node.Name))
		}
		if idle.Get(gpu) < jointHeld {
			return false
		}
	} else if scalarOut := idx.outstandingScalar(node.Name, draClass); scalarOut > 0 {
		if idle.Get(gpu) < scalarOut {
			return false
		}
	}
	for class, need := range idx.outstandingDRA(node.Name) {
		if need > 0 && draIdle[class] < need {
			return false
		}
	}
	for res, ext := range node.DRAExtendedResources {
		if res == gpu || ext.DeviceClass == "" {
			continue
		}
		if need := idx.outstandingDRAClass(node.Name, ext.DeviceClass); need > 0 {
			if idle.Get(res) < float64(need)*gpuMilli {
				return false
			}
		}
	}
	return true
}

// podHelpsHoldShortfall reports whether releasing task reduces at least one
// unmet hold requirement checked by holdCoveredByIdle.
func podHelpsHoldShortfall(node *api.NodeInfo, idle *api.Resource, draIdle map[string]int64, task *api.TaskInfo, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) bool {
	relScalar := node.Releasable(task)
	if ext, ok := node.DRAExtendedResources[gpu]; ok && ext.DeviceClass != "" {
		jointHeld := idx.outstandingScalar(node.Name, draClass) + float64(idx.outstandingDRAClass(node.Name, ext.DeviceClass))*gpuMilli
		if draClass == ext.DeviceClass {
			jointHeld = max(jointHeld, idx.outstanding(node.Name))
		}
		if idle.Get(gpu) < jointHeld {
			if relScalar.Get(gpu) > 0 || node.EffectiveDRAReleasable(task, ext.DeviceClass) > 0 {
				return true
			}
		}
	} else if scalarOut := idx.outstandingScalar(node.Name, draClass); scalarOut > 0 && idle.Get(gpu) < scalarOut {
		if relScalar.Get(gpu) > 0 {
			return true
		}
	}
	for class, need := range idx.outstandingDRA(node.Name) {
		if need <= 0 || draIdle[class] >= need {
			continue
		}
		if node.EffectiveDRAReleasable(task, class) > 0 {
			return true
		}
		for res, ext := range node.DRAExtendedResources {
			if ext.DeviceClass == class && relScalar.Get(res) > 0 {
				return true
			}
		}
	}
	for res, ext := range node.DRAExtendedResources {
		if res == gpu || ext.DeviceClass == "" {
			continue
		}
		if need := idx.outstandingDRAClass(node.Name, ext.DeviceClass); need > 0 && idle.Get(res) < float64(need)*gpuMilli {
			if relScalar.Get(res) > 0 || node.EffectiveDRAReleasable(task, ext.DeviceClass) > 0 {
				return true
			}
		}
	}
	return false
}

// targetsIdle reports whether every target node's alias-reconciled idle GPUs
// and held DRA DeviceClasses (plus what this move's own movers running there
// will free) cover everything held on it, keeping unlike pools separate unless
// aliased via KEP-5004.
func targetsIdle(idx *capacityUpgradeIndex, move *capacityUpgradeMove, nodes map[string]*api.NodeInfo, movers []*api.TaskInfo, gpu v1.ResourceName, draClass string) bool {
	for _, name := range move.hold.Nodes {
		node := nodes[name]
		idle, draIdle := nodeIdleWithDRA(node)
		for _, mover := range movers {
			if mover.NodeName == name {
				if len(mover.DRAResreq) > 0 && draIdle == nil {
					draIdle = map[string]int64{}
				}
				releaseIntoIdle(node, idle, draIdle, mover, gpu, draClass)
			}
		}
		if !holdCoveredByIdle(node, idle, draIdle, idx, gpu, draClass) {
			return false
		}
	}
	return true
}

// moversGpu is the GPU quantity the movers give back on the node once they
// leave it.
func moversGpu(movers []*api.TaskInfo, node *api.NodeInfo, gpu v1.ResourceName) float64 {
	return moversGpuWithDRA(movers, node, gpu, api.DefaultDRADeviceClass(gpu))
}

func moversGpuWithDRA(movers []*api.TaskInfo, node *api.NodeInfo, gpu v1.ResourceName, draClass string) float64 {
	total := 0.0
	for _, mover := range movers {
		if mover.NodeName == node.Name {
			total += releasableGpuWithDRA(node, mover, gpu, draClass)
		}
	}
	return total
}

// displacedToEvict returns the pods the move still has to evict from its
// target nodes. A node whose alias-reconciled future-idle GPUs and held DRA
// DeviceClasses (idle or terminating, plus the move's own movers there)
// already cover everything held on it needs nothing more: its displaced pods
// are on their way out, or the room came from elsewhere and they stay. On any
// other node the fragment's displaced pods that are still running are evicted
// until the node is covered. The tasks returned are the jobs' (the session's),
// not the node-local clones. A non-nil cost evicts the cheapest first;
// otherwise pods go by name.
func displacedToEvict(
	idx *capacityUpgradeIndex,
	move *capacityUpgradeMove,
	nodes map[string]*api.NodeInfo,
	jobs map[api.JobID]*api.JobInfo,
	movers []*api.TaskInfo,
	gpu v1.ResourceName,
	draClass string,
	cost func(*api.TaskInfo) float64,
) []*api.TaskInfo {
	evict := make([]*api.TaskInfo, 0)
	for _, name := range move.hold.Nodes {
		node := nodes[name]
		futureIdle, futureDRA := nodeFutureIdleWithDRA(node)
		for _, mover := range movers {
			if mover.NodeName == name {
				if len(mover.DRAResreq) > 0 && futureDRA == nil {
					futureDRA = map[string]int64{}
				}
				releaseIntoIdle(node, futureIdle, futureDRA, mover, gpu, draClass)
			}
		}
		if holdCoveredByIdle(node, futureIdle, futureDRA, idx, gpu, draClass) {
			continue
		}
		wanted := map[types.UID]bool{}
		for _, uid := range move.fragments[name].Displaced {
			wanted[types.UID(uid)] = true
		}
		running := make([]*api.TaskInfo, 0, len(wanted))
		for _, task := range node.Tasks {
			if task.Pod == nil || !wanted[task.Pod.UID] || task.Status != api.Running {
				continue
			}
			if job := jobs[task.Job]; job != nil && job.Tasks[task.UID] != nil {
				running = append(running, job.Tasks[task.UID])
			}
		}
		sort.Slice(running, func(i, j int) bool {
			if cost != nil {
				if ci, cj := cost(running[i]), cost(running[j]); ci != cj {
					return ci < cj
				}
			}
			return running[i].Name < running[j].Name
		})
		for _, task := range running {
			if holdCoveredByIdle(node, futureIdle, futureDRA, idx, gpu, draClass) {
				break
			}
			if !podHelpsHoldShortfall(node, futureIdle, futureDRA, task, idx, gpu, draClass) {
				continue
			}
			evict = append(evict, task)
			if len(task.DRAResreq) > 0 && futureDRA == nil {
				futureDRA = map[string]int64{}
			}
			releaseIntoIdle(node, futureIdle, futureDRA, task, gpu, draClass)
		}
	}
	return evict
}

func moveDisplacedTasks(move *capacityUpgradeMove, nodes map[string]*api.NodeInfo) map[string][]*api.TaskInfo {
	out := make(map[string][]*api.TaskInfo, len(move.hold.Nodes))
	for _, name := range move.hold.Nodes {
		node := nodes[name]
		if node == nil {
			continue
		}
		wanted := map[types.UID]bool{}
		for _, uid := range move.fragments[name].Displaced {
			wanted[types.UID(uid)] = true
		}
		for _, task := range node.Tasks {
			if task.Pod != nil && wanted[task.Pod.UID] && task.Status == api.Running {
				out[name] = append(out[name], task)
			}
		}
	}
	return out
}

// moversFit re-proves that every mover can still be placed onto move's target
// nodes using live scalar + DRA DeviceClass idle capacity (crediting movers
// already on each target, plus expectedDisplaced when deciding whether to
// displace them) and predicates, so a mover is never evicted after its
// secondary DRA devices (such as NICs) or predicates stopped fitting.
func moversFit(
	move *capacityUpgradeMove,
	nodes map[string]*api.NodeInfo,
	movers []*api.TaskInfo,
	expectedDisplaced map[string][]*api.TaskInfo,
	gpu v1.ResourceName,
	draClass string,
	predicate capacityUpgradePredicate,
) bool {
	type targetState struct {
		node    *api.NodeInfo
		idle    *api.Resource
		draIdle map[string]int64
	}
	targets := make([]targetState, 0, len(move.hold.Nodes))
	for _, name := range move.hold.Nodes {
		node := nodes[name]
		if node == nil {
			return false
		}
		var idle *api.Resource
		var draIdle map[string]int64
		if expectedDisplaced != nil {
			idle, draIdle = nodeFutureIdleWithDRA(node)
		} else {
			idle, draIdle = nodeIdleWithDRA(node)
		}
		for _, mover := range movers {
			if mover.NodeName == name {
				if len(mover.DRAResreq) > 0 && draIdle == nil {
					draIdle = map[string]int64{}
				}
				releaseIntoIdle(node, idle, draIdle, mover, gpu, draClass)
			}
		}
		for _, disp := range expectedDisplaced[name] {
			if len(disp.DRAResreq) > 0 && draIdle == nil {
				draIdle = map[string]int64{}
			}
			releaseIntoIdle(node, idle, draIdle, disp, gpu, draClass)
		}
		targets = append(targets, targetState{node: node, idle: idle, draIdle: draIdle})
	}

	// Planner-aligned mover order (matches simulateUpgradeInZone: largest GPU
	// request first, then Name).
	ordered := append([]*api.TaskInfo(nil), movers...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if gi, gj := taskGpuWithDRA(ordered[i], gpu, draClass), taskGpuWithDRA(ordered[j], gpu, draClass); gi != gj {
			return gi > gj
		}
		return ordered[i].Name < ordered[j].Name
	})

	needs := make([]*api.Resource, len(ordered))
	for i, mover := range ordered {
		if hasUnmovableDRAClaim(mover) {
			return false
		}
		needs[i] = taskGpuNeed(mover, gpu)
	}

	// Memoize predicate checks per (mover, target) across fast-path and search.
	predCache := make([]map[int]bool, len(ordered))
	predOK := func(mIdx, tIdx int) bool {
		if predicate == nil {
			return true
		}
		if predCache[mIdx] == nil {
			predCache[mIdx] = make(map[int]bool, len(targets))
		}
		if ok, seen := predCache[mIdx][tIdx]; seen {
			return ok
		}
		ok := predicate(ordered[mIdx], targets[tIdx].node, move.hold.gang()) == nil
		predCache[mIdx][tIdx] = ok
		return ok
	}

	// Match upgradeTarget.idleGpu so target traversal order agrees with
	// simulateUpgradeInZone (including non-aliased hybrid scalar+DRA nodes).
	remainingIdleGpu := func(t targetState) float64 {
		if isKEP5004Aliased(t.node, gpu, draClass) {
			return t.idle.Get(gpu)
		}
		total := t.idle.Get(gpu)
		if draClass != "" {
			total += float64(t.draIdle[draClass]) * gpuMilli
		}
		return total
	}

	cloneTargets := func(src []targetState) []targetState {
		out := make([]targetState, len(src))
		for i, t := range src {
			out[i] = targetState{
				node:    t.node,
				idle:    t.idle.Clone(),
				draIdle: cloneDRAIdle(t.draIdle),
			}
		}
		return out
	}

	sortedTargetOrder := func(ts []targetState) []int {
		order := make([]int, len(ts))
		for i := range ts {
			order[i] = i
		}
		sort.SliceStable(order, func(i, j int) bool {
			gi, gj := remainingIdleGpu(ts[order[i]]), remainingIdleGpu(ts[order[j]])
			if gi != gj {
				return gi > gj
			}
			return ts[order[i]].node.Name < ts[order[j]].node.Name
		})
		return order
	}

	// Fast path: replay the planner's exact greedy order (most-idle-GPUs-first
	// per mover). Any unchanged placement produced by simulateUpgradeInZone
	// succeeds here in O(M * T) without backtracking.
	fastTargets := cloneTargets(targets)
	fastOK := true
	for mIdx, mover := range ordered {
		placed := false
		for _, tIdx := range sortedTargetOrder(fastTargets) {
			if !resourcesFitNode(fastTargets[tIdx].node, needs[mIdx], mover.DRAResreq, fastTargets[tIdx].idle, fastTargets[tIdx].draIdle, gpu, draClass) {
				continue
			}
			if !predOK(mIdx, tIdx) {
				continue
			}
			consumeFromIdle(fastTargets[tIdx].node, fastTargets[tIdx].idle, fastTargets[tIdx].draIdle, needs[mIdx], mover.DRAResreq, gpu, draClass)
			placed = true
			break
		}
		if !placed {
			fastOK = false
			break
		}
	}
	if fastOK {
		return true
	}

	// Fallback: Minimum Remaining Values (MRV) with forward-checking and
	// bounded backtracking. Always picks the unplaced mover with the fewest
	// currently feasible targets (immediately failing if any unplaced mover has
	// 0 feasible targets), avoiding symmetric DFS exhaustion on heterogeneous
	// multi-node gangs whose capacities shifted since planning.
	totalDRACount := func(t *api.TaskInfo) int64 {
		var total int64
		for _, r := range t.DRAResreq {
			if r != nil && r.Count > 0 {
				total += r.Count
			}
		}
		return total
	}
	placedMover := make([]bool, len(ordered))
	const maxSearchSteps = 2048
	steps := 0
	var search func(remaining int) bool
	search = func(remaining int) bool {
		if remaining == 0 {
			return true
		}
		if steps >= maxSearchSteps {
			return false
		}
		steps++

		order := sortedTargetOrder(targets)
		bestMover := -1
		var bestFeasible []int
		for mIdx, mover := range ordered {
			if placedMover[mIdx] {
				continue
			}
			feasible := make([]int, 0, len(order))
			for _, tIdx := range order {
				if resourcesFitNode(targets[tIdx].node, needs[mIdx], mover.DRAResreq, targets[tIdx].idle, targets[tIdx].draIdle, gpu, draClass) && predOK(mIdx, tIdx) {
					feasible = append(feasible, tIdx)
				}
			}
			if len(feasible) == 0 {
				// Forward-check failure: an unplaced mover already has no feasible target.
				return false
			}
			better := bestMover == -1 || len(feasible) < len(bestFeasible)
			if !better && len(feasible) == len(bestFeasible) {
				mi, mj := ordered[mIdx], ordered[bestMover]
				if gi, gj := taskGpuWithDRA(mi, gpu, draClass), taskGpuWithDRA(mj, gpu, draClass); gi != gj {
					better = gi > gj
				} else if di, dj := totalDRACount(mi), totalDRACount(mj); di != dj {
					better = di > dj
				} else if needs[mIdx].Memory != needs[bestMover].Memory {
					better = needs[mIdx].Memory > needs[bestMover].Memory
				} else if needs[mIdx].MilliCPU != needs[bestMover].MilliCPU {
					better = needs[mIdx].MilliCPU > needs[bestMover].MilliCPU
				} else {
					better = mi.Name < mj.Name
				}
			}
			if better {
				bestMover = mIdx
				bestFeasible = feasible
			}
		}

		placedMover[bestMover] = true
		mover := ordered[bestMover]
		need := needs[bestMover]
		for _, tIdx := range bestFeasible {
			savedIdle := targets[tIdx].idle.Clone()
			savedDRA := cloneDRAIdle(targets[tIdx].draIdle)
			consumeFromIdle(targets[tIdx].node, targets[tIdx].idle, targets[tIdx].draIdle, need, mover.DRAResreq, gpu, draClass)
			if search(remaining - 1) {
				return true
			}
			targets[tIdx].idle = savedIdle
			targets[tIdx].draIdle = savedDRA
		}
		placedMover[bestMover] = false
		return false
	}
	return search(len(ordered))
}

// capacityUpgradeStore writes capacity-upgrade state to the cluster.
type capacityUpgradeStore interface {
	writeNode(name string, state nodeState) error
	stampGroup(stamp groupStamp) error
}

// applyMoveSteps executes steps in order: node state first, then PodGroup
// stamps, then it reports the pods to evict. A step whose node write fails
// is logged and skipped; the cluster state it read from is unchanged, so the
// next session retries it. Returns the movers and displaced pods of the
// steps that fully applied.
func applyMoveSteps(steps []moveStep, store capacityUpgradeStore) []*api.TaskInfo {
	evictions := make([]*api.TaskInfo, 0)
	for _, step := range steps {
		if err := writeNodeStates(step.nodes, step.first, store); err != nil {
			klog.Errorf("capacityUpgrade: move %s %s: %v", step.id, step.outcome, err)
			capacityUpgradeStampFailures.WithLabelValues("hold").Inc()
			continue
		}
		for _, stamp := range step.groups {
			if err := store.stampGroup(stamp); err != nil {
				// The successor keeps running on the right capacity; only
				// its cooldown/budget carry-over is lost, which is safe.
				klog.Errorf("capacityUpgrade: move %s: carry cooldown to %s/%s: %v", step.id, stamp.namespace, stamp.name, err)
				capacityUpgradeStampFailures.WithLabelValues("successor").Inc()
			}
		}
		if step.hold.Move != "" {
			klog.V(2).Infof("capacityUpgrade: move %s (%s, %d pods, %v GPUs, %s -> %s) %s: %s",
				step.id, step.hold.kind(), len(step.hold.Movers), step.gpus,
				step.hold.From, step.hold.Target, step.outcome, step.reason)
		} else {
			klog.V(2).Infof("capacityUpgrade: node %s %s: %s", step.id, step.outcome, step.reason)
		}
		switch step.outcome {
		case "claimed":
			capacityUpgradeHoldOutcomes.WithLabelValues(step.outcome, step.hold.kind()).Inc()
			capacityUpgradePods.WithLabelValues(step.hold.Target, step.hold.kind(), "moved").Add(float64(len(step.hold.Movers)))
			capacityUpgradeGpus.WithLabelValues(step.hold.Target, step.hold.kind(), "moved").Add(step.gpus)
			capacityUpgradeMoves.WithLabelValues(step.hold.Target, step.hold.kind(), "moved").Inc()
		case "expired", "abandoned":
			capacityUpgradeHoldOutcomes.WithLabelValues(step.outcome, step.hold.kind()).Inc()
		case "malformed":
			capacityUpgradeHoldOutcomes.WithLabelValues(step.outcome, "node").Inc()
		}
		for _, mover := range step.movers {
			klog.V(2).Infof("capacityUpgrade: evicting mover %s/%s from %s for move %s",
				mover.Namespace, mover.Name, mover.NodeName, step.id)
			capacityUpgradeEvictions.WithLabelValues(step.hold.kind()).Inc()
		}
		for _, pod := range step.displaced {
			klog.V(2).Infof("capacityUpgrade: displacing %s/%s (priority %d) from %s for move %s",
				pod.Namespace, pod.Name, pod.Priority, pod.NodeName, step.id)
			capacityUpgradeDisplaced.WithLabelValues(step.hold.kind()).Inc()
		}
		evictions = append(append(evictions, step.movers...), step.displaced...)
	}
	return evictions
}

// writeNodeStates writes every node's state, the first nodes in the given
// order and then the rest in name order, stopping at the first failure.
func writeNodeStates(states map[string]nodeState, first []string, store capacityUpgradeStore) error {
	names := make([]string, 0, len(states))
	leading := map[string]bool{}
	for _, name := range first {
		if _, ok := states[name]; ok && !leading[name] {
			leading[name] = true
			names = append(names, name)
		}
	}
	rest := make([]string, 0, len(states))
	for name := range states {
		if !leading[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	names = append(names, rest...)
	for _, name := range names {
		if err := store.writeNode(name, states[name]); err != nil {
			return fmt.Errorf("write node %s: %w", name, err)
		}
	}
	return nil
}

// nodeAnnotations encodes a node's desired state as annotation values; an
// empty list becomes nil so a merge patch removes the annotation.
func nodeAnnotations(state nodeState) (map[string]*string, error) {
	annotations := map[string]*string{
		CapacityUpgradeHoldsAnnotation:  nil,
		CapacityUpgradeDrainsAnnotation: nil,
	}
	if len(state.holds) > 0 {
		body, err := json.Marshal(state.holds)
		if err != nil {
			return nil, fmt.Errorf("encode holds: %w", err)
		}
		value := string(body)
		annotations[CapacityUpgradeHoldsAnnotation] = &value
	}
	if len(state.drains) > 0 {
		body, err := json.Marshal(state.drains)
		if err != nil {
			return nil, fmt.Errorf("encode drains: %w", err)
		}
		value := string(body)
		annotations[CapacityUpgradeDrainsAnnotation] = &value
	}
	return annotations, nil
}

// groupAnnotations encodes a PodGroup stamp as annotation values.
func groupAnnotations(stamp groupStamp) map[string]*string {
	last, count, one := stamp.last, strconv.Itoa(stamp.moves), "1"
	annotations := map[string]*string{
		CapacityUpgradeLastAnnotation:  &last,
		CapacityUpgradeCountAnnotation: &count,
	}
	if last == "" {
		annotations[CapacityUpgradeLastAnnotation] = nil
	}
	if stamp.repack {
		annotations[groupEvictionAnnotation] = &one
	}
	return annotations
}

// annotationPatch is the JSON merge patch setting (or, for nil values,
// removing) the given metadata annotations.
func annotationPatch(annotations map[string]*string) ([]byte, error) {
	return json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{"annotations": annotations}})
}

// sessionStore writes through the session's clients.
type sessionStore struct{}

func (sessionStore) writeNode(name string, state nodeState) error {
	annotations, err := nodeAnnotations(state)
	if err != nil {
		return err
	}
	patch, err := annotationPatch(annotations)
	if err != nil {
		return fmt.Errorf("encode patch: %w", err)
	}
	_, err = Session.KubeClient().CoreV1().Nodes().Patch(
		context.TODO(), name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

func (sessionStore) stampGroup(stamp groupStamp) error {
	patch, err := annotationPatch(groupAnnotations(stamp))
	if err != nil {
		return fmt.Errorf("encode patch: %w", err)
	}
	if _, err := Session.VCClient().SchedulingV1beta1().PodGroups(stamp.namespace).Patch(
		context.TODO(), stamp.name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("stamp podgroup %s/%s: %w", stamp.namespace, stamp.name, err)
	}
	return nil
}

// podGroupMoves is the PodGroup's move count; ok is false for a malformed
// count, which the caller treats as exhausted so a bad annotation can never
// unlock extra restarts.
func podGroupMoves(pg *api.PodGroup) (count int, ok bool) {
	raw, found := pg.Annotations[CapacityUpgradeCountAnnotation]
	if !found || raw == "" {
		return 0, true
	}
	count, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || count < 0 {
		return 0, false
	}
	return count, true
}

// parseIdentitySets parses the identity label configuration: alternatives
// separated by ";", each a comma-separated label set. Empty sets are
// dropped.
func parseIdentitySets(raw string) [][]string {
	sets := make([][]string, 0)
	for _, alternative := range strings.Split(raw, ";") {
		labels := make([]string, 0)
		for _, part := range strings.Split(alternative, ",") {
			if part = strings.TrimSpace(part); part != "" {
				labels = append(labels, part)
			}
		}
		if len(labels) > 0 {
			sets = append(sets, labels)
		}
	}
	return sets
}

// moveID names a move after its mover PodGroup and start time.
func moveID(group string, at time.Time) string {
	return group + "@" + at.UTC().Format(time.RFC3339)
}
