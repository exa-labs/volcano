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
	"sort"
	"strings"

	v1 "k8s.io/api/core/v1"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
)

// pendingDemand tells the planner which target nodes are spoken for. Idle
// GPUs on a target are only worth moving into when they will stay the
// mover's: a pending task that outranks the mover and that preempt could
// pipeline onto the node today (evicting what the preemptable plugins let
// it) takes the node as soon as preempt runs, and a mover placed into that
// gap is the first pod it evicts. Such a move costs the mover two restarts
// and frees nothing the pending task would not have taken anyway.
type pendingDemand interface {
	// claimant returns a pending task that would reclaim node from the
	// candidate, or nil when the node's idle GPUs are safe to move into.
	claimant(node *api.NodeInfo, cand capacityUpgradeCandidate) *api.TaskInfo
}

// upgradeDemand is the pendingDemand preempt's own rules imply: a preemptor
// is a pending GPU task of a starving job that is past the queue gate; it
// reclaims a node when its request fits the node's future idle plus what
// its victims there release; it evicts the mover only from its own queue
// and only when its job outranks the mover's.
type upgradeDemand struct {
	// preemptors are the pending GPU tasks that may preempt, one per
	// distinct request per job, highest job priority first.
	preemptors []*api.TaskInfo
	jobs       map[api.JobID]*api.JobInfo
	// victims returns the preemptees the preemptor may evict, as the
	// session's Preemptable does.
	victims func(preemptor *api.TaskInfo, preemptees []*api.TaskInfo) []*api.TaskInfo
	// predicate probes whether the preemptor may run on a node at all.
	predicate capacityUpgradePredicate
	gpu       v1.ResourceName
	draClass  string
	// reclaims caches, per preemptor and node, whether the preemptor could
	// be pipelined onto the node; node state does not change within a pass.
	reclaims map[string]bool
}

// newUpgradeDemand collects the pending preemptors from the session's jobs.
// starving reports whether a job is short of resources (nil: every job with
// pending GPU tasks counts).
func newUpgradeDemand(
	jobs map[api.JobID]*api.JobInfo,
	gpu v1.ResourceName,
	starving func(job *api.JobInfo) bool,
	victims func(preemptor *api.TaskInfo, preemptees []*api.TaskInfo) []*api.TaskInfo,
	predicate capacityUpgradePredicate,
) *upgradeDemand {
	return newUpgradeDemandWithDRA(jobs, gpu, api.DefaultDRADeviceClass(gpu), starving, victims, predicate)
}

func newUpgradeDemandWithDRA(
	jobs map[api.JobID]*api.JobInfo,
	gpu v1.ResourceName,
	draClass string,
	starving func(job *api.JobInfo) bool,
	victims func(preemptor *api.TaskInfo, preemptees []*api.TaskInfo) []*api.TaskInfo,
	predicate capacityUpgradePredicate,
) *upgradeDemand {
	demand := &upgradeDemand{jobs: jobs, victims: victims, predicate: predicate, gpu: gpu, draClass: draClass, reclaims: map[string]bool{}}
	for _, job := range jobs {
		if job.IsPending() || len(job.TaskStatusIndex[api.Pending]) == 0 {
			continue
		}
		if starving != nil && !starving(job) {
			continue
		}
		requests := map[string]bool{}
		pending := make([]*api.TaskInfo, 0, len(job.TaskStatusIndex[api.Pending]))
		for _, task := range job.TaskStatusIndex[api.Pending] {
			pending = append(pending, task)
		}
		sort.Slice(pending, func(i, j int) bool { return pending[i].Name < pending[j].Name })
		for _, task := range pending {
			if task.Pod == nil || api.TaskInitResourceRequest(task, gpu, draClass) <= 0 {
				continue
			}
			key := task.InitResreq.String() + "|" + draRequestKey(task.DRAResreq) + "|" + draClaimConstraintKey(task.Pod)
			if requests[key] {
				continue
			}
			requests[key] = true
			demand.preemptors = append(demand.preemptors, task)
		}
	}
	sort.SliceStable(demand.preemptors, func(i, j int) bool {
		pi, pj := jobs[demand.preemptors[i].Job].Priority, jobs[demand.preemptors[j].Job].Priority
		if pi != pj {
			return pi > pj
		}
		return demand.preemptors[i].Name < demand.preemptors[j].Name
	})
	return demand
}

func (d *upgradeDemand) claimant(node *api.NodeInfo, cand capacityUpgradeCandidate) *api.TaskInfo {
	mover := cand.job
	for _, preemptor := range d.preemptors {
		job := d.jobs[preemptor.Job]
		if job.Queue != mover.Queue || job.Priority <= mover.Priority {
			continue
		}
		if d.reclaim(preemptor, node) {
			return preemptor
		}
	}
	return nil
}

// reclaim reports whether preempt could pipeline the preemptor onto node:
// the node admits it and its request fits the node's future idle plus what
// its victims there (same queue, other jobs, as the preemptable chain
// allows) would release.
func (d *upgradeDemand) reclaim(preemptor *api.TaskInfo, node *api.NodeInfo) bool {
	key := string(preemptor.UID) + "/" + node.Name
	if verdict, ok := d.reclaims[key]; ok {
		return verdict
	}
	verdict := d.fits(preemptor, node)
	d.reclaims[key] = verdict
	return verdict
}

func (d *upgradeDemand) fits(preemptor *api.TaskInfo, node *api.NodeInfo) bool {
	if api.TaskInitResourceRequest(preemptor, d.gpu, d.draClass) > node.EffectiveResourceAccounting(d.gpu, d.draClass).Allocatable {
		return false
	}
	job := d.jobs[preemptor.Job]
	room, draRoom := nodeFutureIdleWithDRA(node)
	preemptees := make([]*api.TaskInfo, 0, len(node.Tasks))
	for _, task := range node.Tasks {
		if !api.PreemptableStatus(task.Status) || !task.Preemptable || task.Job == preemptor.Job {
			continue
		}
		victim, found := d.jobs[task.Job]
		if !found || victim.Queue != job.Queue {
			continue
		}
		preemptees = append(preemptees, task.Clone())
	}
	if d.victims != nil {
		for _, victim := range d.victims(preemptor, preemptees) {
			if len(victim.DRAResreq) > 0 && draRoom == nil {
				draRoom = map[string]int64{}
			}
			releaseIntoIdle(node, room, draRoom, victim, d.gpu, d.draClass)
		}
	}
	if !resourcesFitNode(node, preemptor.InitResreq, preemptor.DRAResreq, room, draRoom, d.gpu, d.draClass) {
		return false
	}
	if !allocatedClaimsMatchNode(preemptor, node) {
		return false
	}
	// Pending gang members pin each other through pod affinity that no
	// running peer satisfies yet; the node must not be ruled out on that.
	return d.predicate == nil || d.predicate(preemptor, node, true) == nil
}

// draClaimConstraintKey distinguishes pending pods whose ResourceClaims can
// impose different node constraints (e.g. a direct or already-created claim
// allocated to a specific node) so demand deduplication does not collapse them.
func draClaimConstraintKey(pod *v1.Pod) string {
	if pod == nil || len(pod.Spec.ResourceClaims) == 0 {
		return ""
	}
	statusByName := make(map[string]string, len(pod.Status.ResourceClaimStatuses))
	for _, st := range pod.Status.ResourceClaimStatuses {
		if st.ResourceClaimName != nil && *st.ResourceClaimName != "" {
			statusByName[st.Name] = *st.ResourceClaimName
		}
	}
	parts := make([]string, 0, len(pod.Spec.ResourceClaims))
	for _, rc := range pod.Spec.ResourceClaims {
		if rc.ResourceClaimName != nil && *rc.ResourceClaimName != "" {
			parts = append(parts, "claim:"+*rc.ResourceClaimName)
		} else if name := statusByName[rc.Name]; name != "" {
			parts = append(parts, "status:"+name)
		} else if rc.ResourceClaimTemplateName != nil && *rc.ResourceClaimTemplateName != "" {
			parts = append(parts, "tpl:"+*rc.ResourceClaimTemplateName)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// allocatedClaimsMatchNode reports whether every already-allocated
// ResourceClaim referenced by a pending task allows scheduling on node.
// probeTask strips ResourceClaims so hypothetical replacements can be probed
// on candidate destinations, but a pending task with an existing allocated
// claim is already pinned by claim.Status.Allocation.NodeSelector.
func allocatedClaimsMatchNode(task *api.TaskInfo, node *api.NodeInfo) bool {
	if Session == nil || Session.SharedDRAManager() == nil || task == nil || task.Pod == nil ||
		len(task.Pod.Spec.ResourceClaims) == 0 || node == nil || node.Node == nil {
		return true
	}
	claimLister := Session.SharedDRAManager().ResourceClaims()
	if claimLister == nil {
		return true
	}
	statusByName := make(map[string]string, len(task.Pod.Status.ResourceClaimStatuses))
	for _, st := range task.Pod.Status.ResourceClaimStatuses {
		if st.ResourceClaimName != nil && *st.ResourceClaimName != "" {
			statusByName[st.Name] = *st.ResourceClaimName
		}
	}
	for _, rc := range task.Pod.Spec.ResourceClaims {
		var claimName string
		if rc.ResourceClaimName != nil && *rc.ResourceClaimName != "" {
			claimName = *rc.ResourceClaimName
		} else if name := statusByName[rc.Name]; name != "" {
			claimName = name
		}
		if claimName == "" {
			continue
		}
		claim, err := claimLister.Get(task.Pod.Namespace, claimName)
		if err != nil || claim == nil || claim.Status.Allocation == nil || claim.Status.Allocation.NodeSelector == nil {
			continue
		}
		matched, err := corev1helpers.MatchNodeSelectorTerms(node.Node, claim.Status.Allocation.NodeSelector)
		if err != nil || !matched {
			return false
		}
	}
	return true
}

// sessionDemandWithDRA builds the pendingDemand from the live session: preempt's
// job gates, the session's Preemptable chain and the planner's predicate.
func sessionDemandWithDRA(gpu v1.ResourceName, draClass string, predicate capacityUpgradePredicate) *upgradeDemand {
	starving := func(job *api.JobInfo) bool {
		if vr := Session.JobValid(job); vr != nil && !vr.Pass {
			return false
		}
		return Session.JobStarving(job)
	}
	return newUpgradeDemandWithDRA(Session.Jobs, gpu, draClass, starving, Session.Preemptable, predicate)
}

// demandGuard applies a pendingDemand to one candidate's placement, caching
// the verdict per node and counting the nodes passed over.
type demandGuard struct {
	demand  pendingDemand
	cand    capacityUpgradeCandidate
	verdict map[string]*api.TaskInfo
	skipped int
}

func newDemandGuard(demand pendingDemand, cand capacityUpgradeCandidate) *demandGuard {
	if demand == nil {
		return nil
	}
	return &demandGuard{demand: demand, cand: cand, verdict: map[string]*api.TaskInfo{}}
}

// spokenFor reports whether node must be left alone for this candidate.
func (g *demandGuard) spokenFor(node *api.NodeInfo) bool {
	if g == nil {
		return false
	}
	claimant, seen := g.verdict[node.Name]
	if !seen {
		claimant = g.demand.claimant(node, g.cand)
		g.verdict[node.Name] = claimant
		if claimant != nil {
			g.skipped++
			capacityUpgradeTargetsSkipped.WithLabelValues("pending_demand").Inc()
			klog.V(4).Infof("capacityUpgrade: %s/%s not placed on %s: pending %s/%s (priority %d) would reclaim it",
				g.cand.job.Namespace, g.cand.job.Name, node.Name, claimant.Namespace, claimant.Name, claimant.Priority)
		}
	}
	return claimant != nil
}
