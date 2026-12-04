/*
Copyright 2018 The Kubernetes Authors.
Copyright 2018-2025 The Volcano Authors.

Modifications made by Volcano authors:
- Added topology-aware preemption
- Enhanced with predicate error caching and BestEffort constraints
- Added victim selection algorithms with scoring and ordering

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

package preempt

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	fwk "k8s.io/kube-scheduler/framework"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/api/evictioncost"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/metrics"
	"volcano.sh/volcano/pkg/scheduler/util"
)

const (
	EnableTopologyAwarePreemptionKey = "enableTopologyAwarePreemption"

	// This setting has no effect unless topology-aware preemption is enabled.
	EnableNodeOrderScoreInPreemptionKey = "enableNodeOrderScoreInPreemption"

	// Scale float node-order scores for the int64 candidate comparator.
	nodeOrderScorePrecision = 1000

	TopologyAwarePreemptWorkerNumKey = "topologyAwarePreemptWorkerNum"

	MinCandidateNodesPercentageKey = "minCandidateNodesPercentage"
	MinCandidateNodesAbsoluteKey   = "minCandidateNodesAbsolute"
	MaxCandidateNodesAbsoluteKey   = "maxCandidateNodesAbsolute"

	// GangPlacementRetriesKey bounds how many times a starving job's preemption
	// transaction is retried with the previously chosen nodes excluded when the
	// job could not be pipelined as a whole. 0 disables retries.
	GangPlacementRetriesKey = "gangPlacementRetries"

	// PreemptionBackoffSecondsKey is the interval a starving job is skipped
	// for after its preemption transaction is discarded; it doubles with
	// each consecutive failure up to PreemptionMaxBackoffSecondsKey and is
	// reset once a transaction for the job commits. 0 disables the backoff.
	PreemptionBackoffSecondsKey    = "preemptionBackoffSeconds"
	PreemptionMaxBackoffSecondsKey = "preemptionMaxBackoffSeconds"
)

type Action struct {
	ssn *framework.Session

	enablePredicateErrorCache bool

	enableTopologyAwarePreemption bool

	enableNodeOrderScoreInPreemption bool

	topologyAwarePreemptWorkerNum int
	minCandidateNodesPercentage   int
	minCandidateNodesAbsolute     int
	maxCandidateNodesAbsolute     int
	gangPlacementRetries          int
	preemptionBackoffSeconds      int
	preemptionMaxBackoffSeconds   int

	// evictionCost chooses victims by the work their eviction throws away
	// (see evictioncost); book prices them for one Execute.
	evictionCost         evictioncost.Mode
	evictionCostDefaults evictioncost.Defaults
	book                 *evictioncost.Book

	// backoff persists across sessions: the action is registered once and
	// Execute is called on the same instance every scheduling cycle.
	backoff *preemptBackoff
}

func New() *Action {
	return &Action{
		enablePredicateErrorCache:        true,
		enableTopologyAwarePreemption:    false,
		enableNodeOrderScoreInPreemption: true,
		topologyAwarePreemptWorkerNum:    16,
		minCandidateNodesPercentage:      10,
		minCandidateNodesAbsolute:        1,
		maxCandidateNodesAbsolute:        100,
		gangPlacementRetries:             2,
		preemptionBackoffSeconds:         0,
		preemptionMaxBackoffSeconds:      60,
		backoff:                          newPreemptBackoff(),
	}
}

func (pmpt *Action) Name() string {
	return "preempt"
}

func (pmpt *Action) Initialize() {}

func (pmpt *Action) parseArguments(ssn *framework.Session) {
	arguments := framework.GetArgOfActionFromConf(ssn.Configurations, pmpt.Name())
	arguments.GetBool(&pmpt.enablePredicateErrorCache, conf.EnablePredicateErrCacheKey)
	arguments.GetBool(&pmpt.enableTopologyAwarePreemption, EnableTopologyAwarePreemptionKey)
	arguments.GetBool(&pmpt.enableNodeOrderScoreInPreemption, EnableNodeOrderScoreInPreemptionKey)
	arguments.GetInt(&pmpt.topologyAwarePreemptWorkerNum, TopologyAwarePreemptWorkerNumKey)
	arguments.GetInt(&pmpt.minCandidateNodesPercentage, MinCandidateNodesPercentageKey)
	arguments.GetInt(&pmpt.minCandidateNodesAbsolute, MinCandidateNodesAbsoluteKey)
	arguments.GetInt(&pmpt.maxCandidateNodesAbsolute, MaxCandidateNodesAbsoluteKey)
	arguments.GetInt(&pmpt.gangPlacementRetries, GangPlacementRetriesKey)
	arguments.GetInt(&pmpt.preemptionBackoffSeconds, PreemptionBackoffSecondsKey)
	arguments.GetInt(&pmpt.preemptionMaxBackoffSeconds, PreemptionMaxBackoffSecondsKey)
	pmpt.backoff.configure(
		time.Duration(pmpt.preemptionBackoffSeconds)*time.Second,
		time.Duration(pmpt.preemptionMaxBackoffSeconds)*time.Second,
	)
	pmpt.evictionCost = evictioncost.ModeOf(arguments[evictioncost.ModeKey])
	gpu := string(evictioncost.GPUResource)
	arguments.GetString(&gpu, evictioncost.GPUResourceKey)
	draClass := api.DefaultDRADeviceClass(v1.ResourceName(gpu))
	if _, ok := arguments[evictioncost.GPUDRADeviceClassKey]; ok {
		arguments.GetString(&draClass, evictioncost.GPUDRADeviceClassKey)
	}
	pmpt.evictionCostDefaults = evictioncost.DefaultDefaults()
	arguments.GetFloat64(&pmpt.evictionCostDefaults.StartupSeconds, evictioncost.StartupSecondsKey)
	arguments.GetFloat64(&pmpt.evictionCostDefaults.TerminationSeconds, evictioncost.TerminationSecondsKey)
	pmpt.book = evictioncost.NewBookWithDRA(ssn.Jobs, v1.ResourceName(gpu), draClass, pmpt.evictionCostDefaults, time.Now())
	pmpt.ssn = ssn
}

// victimCost orders victims by eviction cost when evictionCost is on; nil
// keeps today's order.
func (pmpt *Action) victimCost() func(*api.TaskInfo) float64 {
	if pmpt.evictionCost != evictioncost.ModeOn {
		return nil
	}
	return pmpt.book.Cost
}

// nodeCost scores candidate nodes by their victims' eviction cost when
// evictionCost is on; nil keeps today's scoring.
func (pmpt *Action) nodeCost() func([]*api.TaskInfo) float64 {
	if pmpt.evictionCost != evictioncost.ModeOn {
		return nil
	}
	return pmpt.book.Selection
}

// commit commits the statement and records its evictions.
func (pmpt *Action) commit(stmt *framework.Statement) {
	hasEvictions := stmt.HasEvictions()
	// Commit clears the statement's operations; read them first.
	evicted := stmt.EvictedTasks()
	stmt.Commit()
	if hasEvictions {
		metrics.RegisterEvictionTransaction(pmpt.Name())
	}
	strategy := "normal"
	if pmpt.enableTopologyAwarePreemption {
		strategy = "topology_aware"
	}
	metrics.RegisterEvictions(pmpt.Name(), strategy, len(evicted), pmpt.book.GangCosts(evicted))
}

func (pmpt *Action) Execute(ssn *framework.Session) {
	klog.V(5).Infof("Enter Preempt ...")
	defer klog.V(5).Infof("Leaving Preempt ...")

	pmpt.parseArguments(ssn)

	preemptorsMap := map[api.QueueID]*util.PriorityQueue{}
	preemptorTasks := map[api.JobID]*util.PriorityQueue{}

	underRequestByQueue := map[api.QueueID][]*api.JobInfo{}
	starving := sets.New[api.JobID]()
	defer func() { pmpt.backoff.prune(starving) }()

	for _, job := range ssn.Jobs {
		if job.IsPending() {
			continue
		}

		if vr := ssn.JobValid(job); vr != nil && !vr.Pass {
			klog.V(4).Infof("Job <%s/%s> Queue <%s> skip preemption, reason: %v, message %v", job.Namespace, job.Name, job.Queue, vr.Reason, vr.Message)
			continue
		}

		if _, found := ssn.Queues[job.Queue]; !found {
			klog.V(3).Infof("Queue <%s> not found for Job <%s/%s>, skip preemption", job.Queue, job.Namespace, job.Name)
			continue
		}

		// check job if starving for more resources.
		if !ssn.JobStarving(job) {
			continue
		}

		// TODO: Currently, jobs containing networkTopology do not support preemption. Related issue: https://github.com/volcano-sh/volcano/issues/4374
		if job.ContainsNetworkTopology() {
			klog.V(3).Infof("Job <%s/%s> Queue <%s> skip preemption, reason: jobs containing networkTopology do not support preemption",
				job.Namespace, job.Name, job.Queue)
			continue
		}

		starving.Insert(job.UID)
		if pmpt.backoff.shouldSkip(job.UID) {
			klog.V(4).Infof("Job <%s/%s> Queue <%s> skip preemption, reason: backing off after failed preemption",
				job.Namespace, job.Name, job.Queue)
			metrics.RegisterPreemptionBackoffSkip()
			continue
		}

		if _, found := preemptorsMap[job.Queue]; !found {
			preemptorsMap[job.Queue] = util.NewPriorityQueue(ssn.JobOrderFn)
		}
		preemptorsMap[job.Queue].Push(job)
		underRequestByQueue[job.Queue] = append(underRequestByQueue[job.Queue], job)
		preemptorTasks[job.UID] = pendingPreemptorTasks(ssn, job)
	}

	// If plugin defines queue order function, use it to order queues.
	queues := util.NewPriorityQueue(ssn.QueueOrderFn)
	for queueID := range preemptorsMap {
		if queue, found := ssn.Queues[queueID]; found {
			queues.Push(queue)
		}
	}

	// The predicate error cache is keyed by task role within a job, so helpers
	// are held per job: sharing one across jobs buys nothing, and a job's
	// helper is replaced when a placement attempt is abandoned.
	predicateHelpers := map[api.JobID]util.PredicateHelper{}
	// Preemption between Jobs within Queue.
	for {
		if queues.Empty() {
			break
		}

		queue := queues.Pop().(*api.QueueInfo)
		for {
			preemptors := preemptorsMap[queue.UID]

			// If no preemptors, no preemption.
			if preemptors == nil || preemptors.Empty() {
				klog.V(4).Infof("No preemptors in Queue <%s>, break.", queue.Name)
				break
			}

			preemptorJob := preemptors.Pop().(*api.JobInfo)

			// Commit changes only if job is pipelined, otherwise try next job.
			if !pmpt.preemptForJob(ssn, preemptorJob, preemptorTasks, predicateHelpers) {
				pmpt.backoff.recordFailure(preemptorJob.UID)
				continue
			}
			pmpt.backoff.recordSuccess(preemptorJob.UID)
		}

		// Preemption between Task within Job.
		for _, job := range underRequestByQueue[queue.UID] {
			// Here we need to use a scoped intraJob priority queue instead of overwriting preemptorTasks[job.UID].
			// The original preemptorTasks map is populated during job discovery (lines above)
			// and consumed by the "Preemption between Jobs within Queue" loop.
			// Overwriting it here causes preemptors from other queues' starving jobs to be
			// lost due to non-deterministic Go map iteration order in multi-queue scenarios.
			intraJobPreemptors := pendingPreemptorTasks(ssn, job)
			for {
				if intraJobPreemptors.Empty() {
					break
				}

				preemptor := intraJobPreemptors.Pop().(*api.TaskInfo)

				stmt := framework.NewStatement(ssn)
				assigned, err := pmpt.preempt(ssn, stmt, preemptor, func(task *api.TaskInfo) bool {
					// Ignore non running task.
					if !api.PreemptableStatus(task.Status) {
						return false
					}
					// A task with neither ordinary requests nor DRA claims cannot preempt one that has them.
					// DRA-only tasks compete for devices, so empty ordinary requests do not
					// disqualify them from preemption.
					if !preemptor.HasSchedulingResourceRequests() && task.HasSchedulingResourceRequests() {
						return false
					}
					// should skip not preemptable pod
					if !task.Preemptable {
						return false
					}

					// Preempt tasks within job.
					return preemptor.Job == task.Job
				}, jobPredicateHelper(predicateHelpers, job.UID), nil)
				if err != nil {
					klog.V(3).Infof("Preemptor <%s/%s> failed to preempt Task , err: %s", preemptor.Namespace, preemptor.Name, err)
				}

				// Only commit if preemption was successful, otherwise discard to rollback evictions.
				// This is consistent with between-job preemption which checks JobPipelined before committing.
				if !assigned {
					stmt.Discard()
					break
				}
				pmpt.commit(stmt)
				pmpt.backoff.recordSuccess(job.UID)
			}
		}
	}
}

func (pmpt *Action) UnInitialize() {}

// pendingPreemptorTasks queues the job's pending, non-gated tasks in task order.
func pendingPreemptorTasks(ssn *framework.Session, job *api.JobInfo) *util.PriorityQueue {
	tasks := util.NewPriorityQueue(ssn.TaskOrderFn)
	for _, task := range job.TaskStatusIndex[api.Pending] {
		if task.SchGated {
			continue
		}
		tasks.Push(task)
	}
	return tasks
}

// jobPredicateHelper returns the job's predicate helper, creating it on first use.
func jobPredicateHelper(helpers map[api.JobID]util.PredicateHelper, jobID api.JobID) util.PredicateHelper {
	if helper, found := helpers[jobID]; found {
		return helper
	}
	helper := util.NewPredicateHelper()
	helpers[jobID] = helper
	return helper
}

// pipelinedNodes returns the nodes hosting the job's pipelined tasks, skipping
// tasks listed in ignore (those pipelined by an earlier, committed statement).
func pipelinedNodes(job *api.JobInfo, ignore sets.Set[api.TaskID]) sets.Set[string] {
	nodes := sets.New[string]()
	for uid, task := range job.TaskStatusIndex[api.Pipelined] {
		if !ignore.Has(uid) {
			nodes.Insert(task.NodeName)
		}
	}
	return nodes
}

// preemptForJob runs preemption transactions for a starving job until one
// leaves the job pipelined and is committed, or the retry budget is spent.
//
// Tasks are placed one at a time, so the node chosen for an early task can
// leave later tasks with no candidate at all — e.g. a gang bound together by
// a topology pod affinity whose first task lands in a domain that has no
// other preemptable node. A single pass would discard the transaction every
// session and the job would starve indefinitely while a viable placement
// existed elsewhere. Each retry excludes the nodes the previous attempt
// pipelined onto, steering the whole gang into a different region of the
// cluster.
//
// Each retry replaces the job's predicate helper: its error cache is keyed
// by task role, so failures recorded for one sibling under the abandoned
// placement would otherwise be replayed against the others — in this attempt
// and in every later use of the helper for this job.
//
// Returns whether the transaction was committed.
func (pmpt *Action) preemptForJob(
	ssn *framework.Session,
	job *api.JobInfo,
	preemptorTasks map[api.JobID]*util.PriorityQueue,
	predicateHelpers map[api.JobID]util.PredicateHelper,
) bool {
	committedTasks := sets.KeySet(job.TaskStatusIndex[api.Pipelined])
	excludedNodes := sets.New[string]()
	for attempt := 0; ; attempt++ {
		stmt := framework.NewStatement(ssn)
		pmpt.preemptJobTasks(ssn, stmt, job, preemptorTasks[job.UID], jobPredicateHelper(predicateHelpers, job.UID), excludedNodes)
		if ssn.JobPipelined(job) {
			pmpt.commit(stmt)
			return true
		}

		chosen := pipelinedNodes(job, committedTasks)
		stmt.Discard()

		if attempt >= pmpt.gangPlacementRetries || chosen.Len() == 0 {
			if attempt > 0 {
				clearLastTxContexts(job)
			}
			return false
		}

		klog.V(3).Infof("Job <%s/%s> not pipelined after placing tasks on %v, retrying preemption without those nodes",
			job.Namespace, job.Name, sets.List(chosen))
		excludedNodes = excludedNodes.Union(chosen)
		predicateHelpers[job.UID] = util.NewPredicateHelper()
		preemptorTasks[job.UID] = pendingPreemptorTasks(ssn, job)
	}
}

// clearLastTxContexts drops the transaction context Discard left on the job's
// pending tasks. After a retried placement fails for good, that context is
// the last attempt's, made with the better nodes excluded; publishing it as
// the tasks' scheduling reason and nominated node would steer allocate's
// next session toward the worst placement tried.
func clearLastTxContexts(job *api.JobInfo) {
	for _, task := range job.TaskStatusIndex[api.Pending] {
		task.ClearLastTxContext()
	}
}

// preemptJobTasks preempts for the job's queued tasks in order within a single
// statement, stopping once the job is no longer starving or no tasks remain.
func (pmpt *Action) preemptJobTasks(
	ssn *framework.Session,
	stmt *framework.Statement,
	job *api.JobInfo,
	tasks *util.PriorityQueue,
	predicateHelper util.PredicateHelper,
	excludedNodes sets.Set[string],
) {
	for {
		// If job is not request more resource, then stop preempting.
		if !ssn.JobStarving(job) {
			break
		}

		// If not preemptor tasks, next job.
		if tasks.Empty() {
			klog.V(3).Infof("No preemptor task in job <%s/%s>.", job.Namespace, job.Name)
			break
		}

		preemptor := tasks.Pop().(*api.TaskInfo)

		_, err := pmpt.preempt(ssn, stmt, preemptor, func(task *api.TaskInfo) bool {
			// Ignore non running task.
			if !api.PreemptableStatus(task.Status) {
				return false
			}
			// A task with neither ordinary requests nor DRA claims cannot preempt one that has them.
			// DRA-only tasks compete for devices, so empty ordinary requests do not
			// disqualify them from preemption.
			if !preemptor.HasSchedulingResourceRequests() && task.HasSchedulingResourceRequests() {
				return false
			}
			if !task.Preemptable {
				return false
			}
			victimJob, found := ssn.Jobs[task.Job]
			if !found {
				return false
			}
			// Preempt other jobs within queue
			return victimJob.Queue == job.Queue && preemptor.Job != task.Job
		}, predicateHelper, excludedNodes)
		if err != nil {
			klog.V(3).Infof("Preemptor <%s/%s> failed to preempt Task , err: %s", preemptor.Namespace, preemptor.Name, err)
		}
	}
}

func (pmpt *Action) preempt(
	ssn *framework.Session,
	stmt *framework.Statement,
	preemptor *api.TaskInfo,
	filter func(*api.TaskInfo) bool,
	predicateHelper util.PredicateHelper,
	excludedNodes sets.Set[string],
) (bool, error) {
	// Policy-only eligibility (e.g. preemptionPolicy=Never) does not depend on predicates.
	if err := pmpt.taskEligibleToPreempt(preemptor); err != nil {
		return false, err
	}

	if err := ssn.PrePredicateFn(preemptor); err != nil {
		return false, fmt.Errorf("PrePredicate for task %s/%s failed for: %v", preemptor.Namespace, preemptor.Name, err)
	}

	// Nominated-node eligibility depends on predicates, so it must run after PrePredicateFn.
	if err := pmpt.nominatedNodeEligibleToPreempt(preemptor); err != nil {
		return false, err
	}

	// we should filter out those nodes that are UnschedulableAndUnresolvable status got in allocate action
	allNodes := ssn.FilterOutUnschedulableAndUnresolvableNodesForTask(preemptor)
	if excludedNodes.Len() > 0 {
		// Drop the nodes abandoned gang placement attempts chose before
		// PredicateNodes samples its candidates, so the exclusion cannot
		// shrink an already truncated sample.
		allNodes = slices.DeleteFunc(slices.Clone(allNodes), func(n *api.NodeInfo) bool {
			return excludedNodes.Has(n.Name)
		})
	}
	predicateNodes, fitErrors := predicateHelper.PredicateNodes(preemptor, allNodes, ssn.PredicateForPreemptAction, pmpt.enablePredicateErrorCache, ssn.NodesInShard)

	// When predicate filtering returns no candidates the cluster is effectively
	// fully utilised — exactly when preemption is most needed. Fall back to the
	// resource-constrained subset of allNodes (i.e. exclude nodes newly marked
	// UnschedulableAndUnresolvable by predicate plugins, e.g. nodeSelector or
	// affinity mismatches discovered at predicate time) so victim selection can
	// still run. Structurally incompatible nodes are skipped because preemption
	// can never make them schedulable for this task.
	if len(predicateNodes) == 0 && fitErrors != nil {
		unresolvable := fitErrors.GetUnschedulableAndUnresolvableNodes()
		for _, n := range allNodes {
			if _, skip := unresolvable[n.Name]; !skip {
				predicateNodes = append(predicateNodes, n)
			}
		}
	}

	candidateNodes := util.GetPredicatedNodeByShard(predicateNodes, ssn.NodesInShard)
	var preemptSuccess bool
	var err error
	//try to preempt in order if multiple candidate Nodes group with priority exist
	for _, nodes := range candidateNodes {
		if pmpt.enableTopologyAwarePreemption {
			if preemptSuccess, err = pmpt.topologyAwarePreempt(ssn, stmt, preemptor, filter, nodes); preemptSuccess {
				break
			}
		} else if preemptSuccess, err = pmpt.normalPreempt(ssn, stmt, preemptor, filter, nodes); preemptSuccess {
			break
		}
	}
	return preemptSuccess, err
}

func (pmpt *Action) normalPreempt(
	ssn *framework.Session,
	stmt *framework.Statement,
	preemptor *api.TaskInfo,
	filter func(*api.TaskInfo) bool,
	predicateNodes []*api.NodeInfo,
) (bool, error) {
	selectedNodes := sortNodesByGradient(ssn, preemptor, predicateNodes)

	job, found := ssn.Jobs[preemptor.Job]
	if !found {
		return false, fmt.Errorf("not found Job %s in Session", preemptor.Job)
	}

	currentQueue := ssn.Queues[job.Queue]

	assigned := false

	for _, node := range selectedNodes {
		klog.V(3).Infof("Considering Task <%s/%s> on Node <%s>.",
			preemptor.Namespace, preemptor.Name, node.Name)

		var preemptees []*api.TaskInfo
		for _, task := range node.Tasks {
			if filter == nil {
				preemptees = append(preemptees, task.Clone())
			} else if filter(task) {
				preemptees = append(preemptees, task.Clone())
			}
		}
		victims := ssn.Preemptable(preemptor, preemptees)
		metrics.UpdatePreemptionVictimsCount(len(victims))

		if err := util.ValidateVictims(preemptor, node, victims); err != nil {
			klog.V(3).Infof("No validated victims on Node <%s>: %v", node.Name, err)
			continue
		}

		// Use a temporary statement per node attempt so that eviction operations
		// are isolated. On success the operations are merged into the caller's
		// statement; on failure they are discarded, so evictions are only committed
		// when preemption succeeds.
		nodeStmt := framework.NewStatement(ssn)

		victimsQueue := ssn.BuildVictimsPriorityQueueByCost(victims, preemptor, pmpt.victimCost())
		// Preempt victims for tasks, pick lowest priority task first.
		preempted := api.EmptyResource()
		idleBefore := node.FutureIdle()
		preemptorFits := preemptorFitsOnNode(ssn, currentQueue, preemptor, node)

		for !victimsQueue.Empty() {
			if preemptorFits {
				break
			}
			preemptee := victimsQueue.Pop().(*api.TaskInfo)
			klog.V(3).Infof("Try to preempt Task <%s/%s> for Task <%s/%s>",
				preemptee.Namespace, preemptee.Name, preemptor.Namespace, preemptor.Name)
			nodeStmt.Evict(preemptee, "preempt")
			preempted.Add(preemptee.Resreq)
			preemptorFits = preemptorFitsOnNode(ssn, currentQueue, preemptor, node)
		}

		evictionOccurred := false
		if !preempted.IsEmpty() {
			evictionOccurred = true
		}

		metrics.RegisterPreemptionAttempts()
		klog.V(3).Infof("Preempted <%v> for Task <%s/%s> requested <%v>.",
			preempted, preemptor.Namespace, preemptor.Name, preemptor.InitResreq)

		// If preemptor's queue is not allocatable, it means preemptor cannot be allocated. So no need care about the node idle resource
		if preemptorFits {
			if err := nodeStmt.Pipeline(preemptor, node.Name, evictionOccurred); err != nil {
				klog.Errorf("Failed to pipeline Task <%s/%s> on Node <%s>",
					preemptor.Namespace, preemptor.Name, node.Name)
				// Pipeline failed: discard all evictions for this node and try the next one.
				nodeStmt.Discard()
				continue
			}

			// Pipeline succeeded: merge this node's operations into the caller's statement.
			stmt.Merge(nodeStmt)
			assigned = true
			if pmpt.evictionCost == evictioncost.ModeShadow {
				shadow := pmpt.book.Shadow(
					ssn.VictimsInOrder(victims, preemptor, nil),
					ssn.VictimsInOrder(victims, preemptor, pmpt.book.Cost),
					preemptor.InitResreq, idleBefore)
				metrics.RegisterEvictionCostShadow(pmpt.Name(), shadow.Differs(), shadow.Baseline.GPUSeconds, shadow.CostAware.GPUSeconds)
				pmpt.book.LogShadow(pmpt.Name(), "normal", preemptor, shadow)
			}

			break
		}

		// Not enough resources on this node even after evictions: discard and try next node.
		nodeStmt.Discard()
	}

	return assigned, nil
}

// preemptorFitsOnNode checks whether the preemptor fits the node after tentative evictions.
// A job may not be allocatable because:
// 1. The cluster has free resources, but the queue is not allocatable.
// 2. The cluster has no free resources, and the queue is not allocatable.
// 3. The cluster has no free resources, but the queue is allocatable.
// 4. The node has sufficient aggregate resources, but PredicateFn fails because vNPU or vGPU resources are fragmented.
// Same-queue preemption handles cases 1 and 2. Reclaim handles case 3. For case 4, normal preemption continues until
// the predicate passes after enough victims are evicted.
func preemptorFitsOnNode(ssn *framework.Session, queue *api.QueueInfo, preemptor *api.TaskInfo, node *api.NodeInfo) bool {
	return ssn.Allocatable(queue, preemptor) &&
		preemptor.InitResreq.LessEqual(node.FutureIdle(), api.Zero) &&
		ssn.PredicateFn(preemptor, node) == nil
}

// taskEligibleToPreempt checks policy-only preconditions that do not depend on predicates.
func (pmpt *Action) taskEligibleToPreempt(preemptor *api.TaskInfo) error {
	if preemptor.Pod.Spec.PreemptionPolicy != nil && *preemptor.Pod.Spec.PreemptionPolicy == v1.PreemptNever {
		return fmt.Errorf("not eligible to preempt other tasks due to preemptionPolicy is Never")
	}
	return nil
}

// nominatedNodeEligibleToPreempt decides whether a task carrying a NominatedNodeName
// should still enter the preempt flow. It relies on PredicateFn and must run after
// PrePredicateFn has initialized the task's pre-predicate state.
func (pmpt *Action) nominatedNodeEligibleToPreempt(preemptor *api.TaskInfo) error {
	nomNodeName := preemptor.Pod.Status.NominatedNodeName
	if len(nomNodeName) == 0 {
		return nil
	}

	nodeInfo, ok := pmpt.ssn.Nodes[nomNodeName]
	if !ok {
		// The nominated node may have been deleted before the preemptor bound.
		// Its nomination is no longer useful, so allow normal preemption to
		// select another candidate node.
		return nil
	}

	err := pmpt.ssn.PredicateFn(preemptor, nodeInfo)
	if err != nil {
		fitError, ok := err.(*api.FitError)
		if !ok {
			return fmt.Errorf("not eligible due to the predicate returned a non-FitError error, the error is: %v", err)
		}

		// If the nominated node is UnschedulableAndUnresolvable, the pod should be considered for preempting again.
		if fitError.Status.ContainsUnschedulableAndUnresolvable() {
			return nil
		}
	}

	// Predicate success does not bypass this guard: if a lower-priority victim is already
	// terminating on the nominated node, do not trigger another round of preemption there.
	preemptorPodPriority := PodPriority(preemptor.Pod)
	for _, p := range nodeInfo.Pods() {
		if PodPriority(p) < preemptorPodPriority && podTerminatingByPreemption(p) {
			return fmt.Errorf("not eligible due to a terminating pod caused by preemption on the nominated node")
		}
	}
	return nil
}

// pipelineOnFittingNode pipelines the preemptor without evicting anyone when
// some node's future idle resources already fit it — typically capacity being
// released by victims of earlier preemptions in the same session. Node-order
// plugins (binpack et al.) choose among fitting nodes, so successive tasks of
// a preempting job stack into holes already opened by their siblings instead
// of each evicting a fresh victim on another node. normalPreempt gets this
// behavior from its zero-victim path (ValidateVictims allows empty victim
// sets); the topology-aware path requires at least one victim per candidate,
// so without this it must evict somewhere even when eviction is unnecessary.
func (pmpt *Action) pipelineOnFittingNode(
	ssn *framework.Session,
	stmt *framework.Statement,
	preemptor *api.TaskInfo,
	predicateNodes []*api.NodeInfo,
) bool {
	job, found := ssn.Jobs[preemptor.Job]
	if !found {
		return false
	}

	if !ssn.Allocatable(ssn.Queues[job.Queue], preemptor) {
		return false
	}

	// predicateNodes may include nodes kept only because their predicate
	// failures are resolvable by eviction (e.g. anti-affinity); a resource fit
	// alone doesn't make the task runnable there, so re-check predicates
	// against the current session state before pipelining without victims.
	var fittingNodes []*api.NodeInfo
	for _, node := range predicateNodes {
		if preemptor.InitResreq.LessEqual(node.FutureIdle(), api.Zero) &&
			ssn.PredicateFn(preemptor, node) == nil {
			fittingNodes = append(fittingNodes, node)
		}
	}
	if len(fittingNodes) == 0 {
		return false
	}

	best := fittingNodes[0]
	if len(fittingNodes) > 1 {
		sortedNodes := sortNodesByGradient(ssn, preemptor, fittingNodes)
		if len(sortedNodes) == 0 {
			return false
		}
		best = sortedNodes[0]
	}

	klog.V(3).Infof("Task <%s/%s> fits future idle of Node <%s>, pipelining without evictions",
		preemptor.Namespace, preemptor.Name, best.Name)

	// Statement.Pipeline rolls itself back on failure.
	if err := stmt.Pipeline(preemptor, best.Name, false); err != nil {
		klog.Errorf("Failed to pipeline Task <%s/%s> on Node <%s>: %v",
			preemptor.Namespace, preemptor.Name, best.Name, err)
	}

	// Ignore pipeline error, will be corrected in next scheduling loop.
	return true
}

// sortNodesByGradient orders candidate nodes so that nodes whose current Idle
// resources satisfy the task come before nodes that only fit after releasing
// resources free up, mirroring allocate's gradient partition in
// prioritizeNodes. Nodes are scored and sorted within each gradient.
func sortNodesByGradient(ssn *framework.Session, task *api.TaskInfo, nodes []*api.NodeInfo) []*api.NodeInfo {
	var idleFitNodes, futureFitNodes []*api.NodeInfo
	for _, node := range nodes {
		if task.InitResreq.LessEqual(node.Idle, api.Zero) {
			idleFitNodes = append(idleFitNodes, node)
		} else {
			futureFitNodes = append(futureFitNodes, node)
		}
	}

	sorted := make([]*api.NodeInfo, 0, len(nodes))
	for _, gradient := range [][]*api.NodeInfo{idleFitNodes, futureFitNodes} {
		if len(gradient) == 0 {
			continue
		}
		nodeScores := util.PrioritizeNodes(task, gradient, ssn.BatchNodeOrderFn, ssn.NodeOrderMapFn, ssn.NodeOrderReduceFn)
		sorted = append(sorted, util.SortNodes(nodeScores)...)
	}
	return sorted
}

func (pmpt *Action) topologyAwarePreempt(
	ssn *framework.Session,
	stmt *framework.Statement,
	preemptor *api.TaskInfo,
	filter func(*api.TaskInfo) bool,
	predicateNodes []*api.NodeInfo,
) (bool, error) {
	if pmpt.pipelineOnFittingNode(ssn, stmt, preemptor, predicateNodes) {
		return true, nil
	}

	// Find all preemption candidates (dry run, no side effects on stmt).
	candidates, nodeToStatusMap, err := pmpt.findCandidates(preemptor, filter, predicateNodes, stmt)
	if err != nil && len(candidates) == 0 {
		return false, err
	}

	// Return error when there are no candidates that fit the pod.
	if len(candidates) == 0 {
		// Specify nominatedNodeName to clear the pod's nominatedNodeName status, if applicable.
		return false, fmt.Errorf("no candidates that fit the pod, the status of the nodes are %v", nodeToStatusMap)
	}

	// Find the best candidate.
	bestCandidate := selectCandidate(candidates, ssn, preemptor, pmpt.enableNodeOrderScoreInPreemption, pmpt.nodeCost())
	if bestCandidate == nil || len(bestCandidate.Name()) == 0 {
		return false, fmt.Errorf("no candidate node for preemption")
	}
	if pmpt.evictionCost == evictioncost.ModeShadow {
		// Nodes that tie on cost are not a different decision.
		aware := selectCandidate(candidates, ssn, preemptor, pmpt.enableNodeOrderScoreInPreemption, pmpt.book.Selection)
		shadow := evictioncost.ShadowResult{
			Baseline:  pmpt.book.Side(bestCandidate.Victims(), bestCandidate.Name()),
			CostAware: pmpt.book.Side(aware.Victims(), aware.Name()),
		}
		metrics.RegisterEvictionCostShadow(pmpt.Name(), shadow.Differs(), shadow.Baseline.GPUSeconds, shadow.CostAware.GPUSeconds)
		pmpt.book.LogShadow(pmpt.Name(), "topology_aware", preemptor, shadow)
	}

	// Use a temporary statement so that eviction side effects are only applied
	// after the entire preemption attempt (evictions + pipeline) succeeds.
	tmpStmt := framework.NewStatement(ssn)

	prepareCandidate(bestCandidate, preemptor.Pod, tmpStmt)
	if err := tmpStmt.Pipeline(preemptor, bestCandidate.Name(), true); err != nil {
		klog.Errorf("Failed to pipeline Task <%s/%s> on Node <%s>",
			preemptor.Namespace, preemptor.Name, bestCandidate.Name())
		// Pipeline failed: discard all evictions to prevent side effects.
		tmpStmt.Discard()
		return false, err
	}

	// Success: merge temporary statement into the caller's statement.
	stmt.Merge(tmpStmt)
	return true, nil
}

func (pmpt *Action) findCandidates(
	preemptor *api.TaskInfo,
	filter func(*api.TaskInfo) bool,
	predicateNodes []*api.NodeInfo,
	stmt *framework.Statement,
) ([]*candidate, map[string]api.Status, error) {
	if len(predicateNodes) == 0 {
		klog.V(3).Infof("No nodes are eligible to preempt task %s/%s", preemptor.Namespace, preemptor.Name)
		return nil, nil, nil
	}
	klog.V(3).Infof("Task <%s/%s> has %d predicate nodes for preemption", preemptor.Namespace, preemptor.Name, len(predicateNodes))

	nodeToStatusMap := make(map[string]api.Status)

	offset, numCandidates := pmpt.GetOffsetAndNumCandidates(len(predicateNodes))

	candidates, nodeStatuses, err := pmpt.DryRunPreemption(preemptor, predicateNodes, offset, numCandidates, filter, stmt)
	for node, nodeStatus := range nodeStatuses {
		nodeToStatusMap[node] = nodeStatus
	}

	return candidates, nodeToStatusMap, err
}

// prepareCandidate evicts the victim pods before nominating the selected candidate
func prepareCandidate(c *candidate, pod *v1.Pod, stmt *framework.Statement) {
	for _, victim := range c.Victims() {
		klog.V(3).Infof("Try to preempt Task <%s/%s> for Task <%s/%s>",
			victim.Namespace, victim.Name, pod.Namespace, pod.Name)
		stmt.Evict(victim, "preempt")
	}

	metrics.RegisterPreemptionAttempts()
}

// podTerminatingByPreemption returns true if the pod is in the termination state caused by preempt action.
func podTerminatingByPreemption(p *v1.Pod) bool {
	if p.DeletionTimestamp == nil {
		return false
	}

	for _, condition := range p.Status.Conditions {
		if condition.Type == v1.DisruptionTarget {
			return condition.Status == v1.ConditionTrue && condition.Reason == v1.PodReasonPreemptionByScheduler
		}
	}
	return false
}

// PodPriority returns priority of the given pod.
func PodPriority(pod *v1.Pod) int32 {
	if pod.Spec.Priority != nil {
		return *pod.Spec.Priority
	}
	// When priority of a running pod is nil, it means it was created at a time
	// that there was no global default priority class and the priority class
	// name of the pod was empty. So, we resolve to the static default priority.
	return 0
}

// calculateNumCandidates returns the number of candidates the FindCandidates
// method must produce from dry running based on the constraints given by
// <minCandidateNodesPercentage> and <minCandidateNodesAbsolute>. The number of
// candidates returned will never be greater than <numNodes>.
func (pmpt *Action) calculateNumCandidates(numNodes int) int {
	n := (numNodes * pmpt.minCandidateNodesPercentage) / 100

	if n < pmpt.minCandidateNodesAbsolute {
		n = pmpt.minCandidateNodesAbsolute
	}

	if n > pmpt.maxCandidateNodesAbsolute {
		n = pmpt.maxCandidateNodesAbsolute
	}

	if n > numNodes {
		n = numNodes
	}

	return n
}

// offset is used to randomly select a starting point in the potentialNodes array.
// This helps distribute the preemption checks across different nodes and avoid
// always starting from the beginning of the node list, which could lead to
// uneven distribution of preemption attempts.
// GetOffsetAndNumCandidates chooses a random offset and calculates the number
// of candidates that should be shortlisted for dry running preemption.
func (pmpt *Action) GetOffsetAndNumCandidates(numNodes int) (int, int) {
	return rand.Intn(numNodes), pmpt.calculateNumCandidates(numNodes)
}

func (pmpt *Action) DryRunPreemption(
	preemptor *api.TaskInfo,
	potentialNodes []*api.NodeInfo,
	offset int,
	numCandidates int,
	filter func(*api.TaskInfo) bool,
	stmt *framework.Statement,
) ([]*candidate, map[string]api.Status, error) {
	candidates := newCandidateList(numCandidates)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nodeStatuses := make(map[string]api.Status)
	var statusesLock sync.Mutex
	var errs []error

	job, found := pmpt.ssn.Jobs[preemptor.Job]
	if !found {
		return nil, nil, fmt.Errorf("not found Job %s in Session", preemptor.Job)
	}

	currentQueue := pmpt.ssn.Queues[job.Queue]

	state := pmpt.ssn.GetCycleState(preemptor.UID)

	checkNode := func(i int) {
		node := potentialNodes[(int(offset)+i)%len(potentialNodes)]
		if err := preemptableCapacityFits(preemptor, node, filter); err != nil {
			statusesLock.Lock()
			nodeStatuses[node.Name] = *api.AsStatus(err)
			statusesLock.Unlock()
			return
		}
		nodeInfoCopy := node.Clone()
		stateCopy := state.Clone()

		victims, status := SelectVictimsOnNode(ctx, stateCopy, preemptor, currentQueue, nodeInfoCopy, pmpt.ssn, filter, stmt, pmpt.victimCost())
		if status.IsSuccess() && len(victims) != 0 {
			c := &candidate{
				victims: victims,
				name:    nodeInfoCopy.Name,
			}
			candidates.add(c)
			if candidates.size() >= numCandidates {
				cancel()
			}
			return
		}
		if status.IsSuccess() && len(victims) == 0 {
			status = api.AsStatus(fmt.Errorf("expected at least one victim pod on node %q", nodeInfoCopy.Name))
		}
		statusesLock.Lock()
		if status.Code == api.Error {
			errs = append(errs, status.AsError())
		}
		nodeStatuses[nodeInfoCopy.Name] = *status
		statusesLock.Unlock()
	}

	workqueue.ParallelizeUntil(ctx, pmpt.topologyAwarePreemptWorkerNum, len(potentialNodes), checkNode)
	return candidates.get(), nodeStatuses, utilerrors.NewAggregate(errs)
}

// preemptableCapacityFits is the cheap upper bound on what a dry run against
// the node can free: the node's future idle plus the requests of every task
// the filter admits. Preemptable plugins can only shrink that victim set, so
// when the preemptor does not fit even this bound the dry run — which clones
// the node, its tasks and the cycle state — cannot succeed and is skipped.
func preemptableCapacityFits(preemptor *api.TaskInfo, node *api.NodeInfo, filter func(*api.TaskInfo) bool) error {
	releasable := node.FutureIdle()
	for _, task := range node.Tasks {
		if filter == nil || filter(task) {
			releasable.Add(node.Releasable(task))
		}
	}
	if !preemptor.InitResreq.LessEqual(releasable, api.Zero) {
		return fmt.Errorf("not enough preemptable resources on node %q: requested <%v>, but at most <%v> can be freed",
			node.Name, preemptor.InitResreq, releasable)
	}
	return nil
}

type candidate struct {
	victims []*api.TaskInfo
	name    string
}

// Victims returns s.victims.
func (s *candidate) Victims() []*api.TaskInfo {
	return s.victims
}

// Name returns s.name.
func (s *candidate) Name() string {
	return s.name
}

type candidateList struct {
	idx   int32
	items []*candidate
}

func newCandidateList(size int) *candidateList {
	return &candidateList{idx: -1, items: make([]*candidate, size)}
}

// add adds a new candidate to the internal array atomically.
func (cl *candidateList) add(c *candidate) {
	if idx := atomic.AddInt32(&cl.idx, 1); idx < int32(len(cl.items)) {
		cl.items[idx] = c
	}
}

// size returns the number of candidate stored. Note that some add() operations
// might still be executing when this is called, so care must be taken to
// ensure that all add() operations complete before accessing the elements of
// the list.
func (cl *candidateList) size() int {
	n := int(atomic.LoadInt32(&cl.idx) + 1)
	if n >= len(cl.items) {
		n = len(cl.items)
	}
	return n
}

// get returns the internal candidate array. This function is NOT atomic and
// assumes that all add() operations have been completed.
func (cl *candidateList) get() []*candidate {
	return cl.items[:cl.size()]
}

// SelectVictimsOnNode finds minimum set of pods on the given node that should be preempted in order to make enough room
// for "pod" to be scheduled. A non-nil cost evicts the cheapest of equal-priority victims first and reprieves the
// costliest first.
func SelectVictimsOnNode(
	ctx context.Context,
	state fwk.CycleState,
	preemptor *api.TaskInfo,
	currentQueue *api.QueueInfo,
	nodeInfo *api.NodeInfo,
	ssn *framework.Session,
	filter func(*api.TaskInfo) bool,
	stmt *framework.Statement,
	cost func(*api.TaskInfo) float64,
) ([]*api.TaskInfo, *api.Status) {
	var potentialVictims []*api.TaskInfo

	removeTask := func(rti *api.TaskInfo) error {
		err := ssn.SimulateRemoveTaskFn(ctx, state, preemptor, rti, nodeInfo)
		if err != nil {
			return err
		}
		nodeInfo.RemoveTask(rti)
		return nil
	}

	addTask := func(ati *api.TaskInfo) error {
		err := ssn.SimulateAddTaskFn(ctx, state, preemptor, ati, nodeInfo)
		if err != nil {
			return err
		}

		if err := nodeInfo.AddTask(ati); err != nil {
			return err
		}
		return nil
	}

	var preemptees []*api.TaskInfo
	for _, task := range nodeInfo.Tasks {
		if filter == nil {
			preemptees = append(preemptees, task.Clone())
		} else if filter(task) {
			preemptees = append(preemptees, task.Clone())
		}
	}

	klog.V(3).Infof("all preemptees: %v", preemptees)

	allVictims := ssn.Preemptable(preemptor, preemptees)
	metrics.UpdatePreemptionVictimsCount(len(allVictims))

	if err := util.ValidateVictims(preemptor, nodeInfo, allVictims); err != nil {
		klog.V(3).Infof("No validated victims on Node <%s>: %v", nodeInfo.Name, err)
		return nil, api.AsStatus(fmt.Errorf("no validated victims on Node <%s>: %v", nodeInfo.Name, err))
	}

	klog.V(3).Infof("allVictims: %v", allVictims)

	victimsQueue := ssn.BuildVictimsPriorityQueueByCost(allVictims, preemptor, cost)

	for !victimsQueue.Empty() {
		task := victimsQueue.Pop().(*api.TaskInfo)
		potentialVictims = append(potentialVictims, task)
		if err := removeTask(task); err != nil {
			return nil, api.AsStatus(err)
		}

		if ssn.SimulateAllocatableFn(ctx, state, currentQueue, preemptor) && preemptor.InitResreq.LessEqual(nodeInfo.FutureIdle(), api.Zero) {
			if err := ssn.SimulatePredicateFn(ctx, state, preemptor, nodeInfo); err == nil {
				klog.V(3).Infof("Pod %v/%v can be scheduled on node %v after preempt %v/%v, stop evicting more pods", preemptor.Namespace, preemptor.Name, nodeInfo.Name, task.Namespace, task.Name)
				break
			}
		}
	}

	// No potential victims are found, and so we don't need to evaluate the node again since its state didn't change.
	if len(potentialVictims) == 0 {
		return nil, api.AsStatus(fmt.Errorf("no preemption victims found for incoming pod"))
	}

	// If the new pod does not fit after removing all potential victim pods,
	// we are almost done and this node is not suitable for preemption. The only
	// condition that we could check is if the "pod" is failing to schedule due to
	// inter-pod affinity to one or more victims, but we have decided not to
	// support this case for performance reasons. Having affinity to lower
	// priority pods is not a recommended configuration anyway.
	if err := ssn.SimulatePredicateFn(ctx, state, preemptor, nodeInfo); err != nil {
		return nil, api.AsStatus(fmt.Errorf("failed to predicate pod %s/%s on node %s: %v", preemptor.Namespace, preemptor.Name, nodeInfo.Name, err))
	}

	var victims []*api.TaskInfo

	klog.V(3).Infof("potentialVictims---: %v, nodeInfo: %v", potentialVictims, nodeInfo.Name)

	// TODO: consider the PDB violation here

	reprievePod := func(pi *api.TaskInfo) (bool, error) {
		if err := addTask(pi); err != nil {
			klog.ErrorS(err, "Failed to add task", "task", klog.KObj(pi.Pod))
			return false, err
		}

		var fits bool
		if ssn.SimulateAllocatableFn(ctx, state, currentQueue, preemptor) && preemptor.InitResreq.LessEqual(nodeInfo.FutureIdle(), api.Zero) {
			err := ssn.SimulatePredicateFn(ctx, state, preemptor, nodeInfo)
			fits = err == nil
		}

		if !fits {
			if err := removeTask(pi); err != nil {
				return false, err
			}
			victims = append(victims, pi)
			klog.V(3).Info("Pod is a potential preemption victim on node", "pod", klog.KObj(pi.Pod), "node", klog.KObj(nodeInfo.Node))
		}
		klog.V(4).Infof("reprievePod for task: %v, fits: %v", pi.Name, fits)
		return fits, nil
	}

	// Reverse potentialVictims to reprieve higher priority pods first.
	// potentialVictims is collected from victimsQueue.Pop() which returns lower priority first,
	// so we need to reverse it to ensure higher priority pods are reprieved first.
	for i, j := 0, len(potentialVictims)-1; i < j; i, j = i+1, j-1 {
		potentialVictims[i], potentialVictims[j] = potentialVictims[j], potentialVictims[i]
	}

	// Now we try to reprieve non-violating victims.
	if cost != nil {
		fits := func() bool {
			return ssn.SimulateAllocatableFn(ctx, state, currentQueue, preemptor) &&
				preemptor.InitResreq.LessEqual(nodeInfo.FutureIdle(), api.Zero) &&
				ssn.SimulatePredicateFn(ctx, state, preemptor, nodeInfo) == nil
		}
		whole := func(task *api.TaskInfo) bool {
			job, ok := ssn.Jobs[task.Job]
			return ok && job.MinAvailable > 1
		}
		var err error
		if victims, err = reprieveGangs(potentialVictims, allVictims, cost, ssn.SameVictimPriority, whole, addTask, removeTask, fits); err != nil {
			return nil, api.AsStatus(err)
		}
	} else {
		for _, p := range potentialVictims {
			if _, err := reprievePod(p); err != nil {
				return nil, api.AsStatus(err)
			}
		}
	}

	klog.V(3).Infof("Task <%s/%s> victims on Node <%s>: %v", preemptor.Namespace, preemptor.Name, nodeInfo.Name, victims)

	return victims, &api.Status{
		Reason: "",
	}
}

// reprieveGangs reprieves jobs, costliest first: a job keeps all its removed
// members or is charged. A charged job pays the same whatever it loses, so
// its other eligible members on the node are removed too, and the room they
// free may reprieve cheaper jobs. Members of a gang (whole) go with it;
// members of a charged job that can run alone are then reprieved one by one
// with the room left over, since keeping them costs nothing more.
func reprieveGangs(
	potential, eligible []*api.TaskInfo,
	cost func(*api.TaskInfo) float64,
	same func(l, r *api.TaskInfo) bool,
	whole func(*api.TaskInfo) bool,
	add, remove func(*api.TaskInfo) error,
	fits func() bool,
) ([]*api.TaskInfo, error) {
	gang := func(task *api.TaskInfo) string {
		if task.Job == "" {
			return string(task.UID)
		}
		return string(task.Job)
	}
	reprieveCostliestFirst(potential, cost, same)
	removed := map[api.TaskID]bool{}
	for _, task := range potential {
		removed[task.UID] = true
	}
	var victims, alone []*api.TaskInfo
	decided := map[string]bool{}
	for _, first := range potential {
		key := gang(first)
		if decided[key] {
			continue
		}
		decided[key] = true
		var members []*api.TaskInfo
		for _, task := range potential {
			if gang(task) == key {
				members = append(members, task)
			}
		}
		for _, member := range members {
			if err := add(member); err != nil {
				return nil, err
			}
		}
		if fits() {
			continue
		}
		for _, member := range members {
			if err := remove(member); err != nil {
				return nil, err
			}
		}
		var extras []*api.TaskInfo
		for _, task := range eligible {
			if gang(task) == key && !removed[task.UID] {
				if err := remove(task); err != nil {
					return nil, err
				}
				removed[task.UID] = true
				extras = append(extras, task)
			}
		}
		if whole(first) {
			victims = append(victims, members...)
			victims = append(victims, extras...)
		} else {
			// Members the victim order did not pick come back first, so the
			// ones it picked are the ones left out.
			alone = append(alone, extras...)
			alone = append(alone, members...)
		}
	}
	for _, task := range alone {
		if err := add(task); err != nil {
			return nil, err
		}
		if fits() {
			continue
		}
		if err := remove(task); err != nil {
			return nil, err
		}
		victims = append(victims, task)
	}
	return victims, nil
}

// reprieveCostliestFirst reorders each run of victims that rank equally
// before cost (same), as the cost-ordered victim queue emits them, costliest
// first, so the reprieve keeps the expensive ones and the cheap ones are
// evicted.
func reprieveCostliestFirst(victims []*api.TaskInfo, cost func(*api.TaskInfo) float64, same func(l, r *api.TaskInfo) bool) {
	for start := 0; start < len(victims); {
		end := start + 1
		for end < len(victims) && same(victims[end], victims[start]) {
			end++
		}
		run := victims[start:end]
		sort.SliceStable(run, func(i, j int) bool { return cost(run[i]) > cost(run[j]) })
		start = end
	}
}

// SelectCandidate chooses the best-fit candidate from given <candidates> and return it.
// NOTE: This method is exported for easier testing in default preemption.
func SelectCandidate(candidates []*candidate, ssn *framework.Session, preemptor *api.TaskInfo, enableNodeOrderScore bool) *candidate {
	return selectCandidate(candidates, ssn, preemptor, enableNodeOrderScore, nil)
}

// selectCandidate is SelectCandidate with an optional total eviction cost of
// a node's victims as a scoring criterion (see defaultPreemptionScoreFuncs).
func selectCandidate(candidates []*candidate, ssn *framework.Session, preemptor *api.TaskInfo, enableNodeOrderScore bool, cost func([]*api.TaskInfo) float64) *candidate {
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		return candidates[0]
	}

	victimsMap := CandidatesToVictimsMap(candidates)
	scoreFuncs := orderedScoreFuncs(ssn, preemptor, victimsMap, enableNodeOrderScore, cost)
	candidateNode := pickOneNodeForPreemption(victimsMap, scoreFuncs)

	// Same as candidatesToVictimsMap, this logic is not applicable for out-of-tree
	// preemption plugins that exercise different candidates on the same nominated node.
	if victims := victimsMap[candidateNode]; victims != nil {
		return &candidate{
			victims: victims,
			name:    candidateNode,
		}
	}

	// We shouldn't reach here.
	klog.Error(errors.New("no candidate selected"), "Should not reach here", "candidates", candidates)
	// To not break the whole flow, return the first candidate.
	return candidates[0]
}

func CandidatesToVictimsMap(candidates []*candidate) map[string][]*api.TaskInfo {
	m := make(map[string][]*api.TaskInfo, len(candidates))
	for _, c := range candidates {
		m[c.Name()] = c.Victims()
	}
	return m
}

// OrderedScoreFuncs returns the ordered candidate-node scoring functions.
func OrderedScoreFuncs(
	ssn *framework.Session,
	preemptor *api.TaskInfo,
	nodesToVictims map[string][]*api.TaskInfo,
	enableNodeOrderScore bool,
) []func(node string) int64 {
	return orderedScoreFuncs(ssn, preemptor, nodesToVictims, enableNodeOrderScore, nil)
}

// orderedScoreFuncs places the node-order score right after the leading
// criteria: the highest victim priority, then (given a cost) the victims'
// total eviction cost.
func orderedScoreFuncs(
	ssn *framework.Session,
	preemptor *api.TaskInfo,
	nodesToVictims map[string][]*api.TaskInfo,
	enableNodeOrderScore bool,
	cost func([]*api.TaskInfo) float64,
) []func(node string) int64 {
	defaults := defaultPreemptionScoreFuncs(nodesToVictims, cost)
	if !enableNodeOrderScore {
		if cost == nil {
			return nil
		}
		return defaults
	}

	lead := 1
	if cost != nil {
		lead = 2
	}
	nodeOrderScore := nodeOrderScoreFunc(ssn, preemptor, nodesToVictims)
	funcs := append([]func(node string) int64{}, defaults[:lead]...)
	funcs = append(funcs, nodeOrderScore)
	return append(funcs, defaults[lead:]...)
}

// defaultPreemptionScoreFuncs returns the default ordered candidate-node
// scoring functions. Given a cost, the lowest total eviction cost of the
// victims follows the highest victim priority and replaces the latest start
// time, which only approximated it.
func defaultPreemptionScoreFuncs(nodesToVictims map[string][]*api.TaskInfo, cost func([]*api.TaskInfo) float64) []func(node string) int64 {
	minHighestPriorityScoreFunc := func(node string) int64 {
		// highestPodPriority is the highest priority among the victims on this
		// node. Cost-aware reprieve returns them in no priority order, so scan
		// them all rather than trust the first.
		highestPodPriority := PodPriority(nodesToVictims[node][0].Pod)
		for _, task := range nodesToVictims[node][1:] {
			if priority := PodPriority(task.Pod); priority > highestPodPriority {
				highestPodPriority = priority
			}
		}
		// The smaller the highestPodPriority, the higher the score.
		return -int64(highestPodPriority)
	}
	minSumPrioritiesScoreFunc := func(node string) int64 {
		var sumPriorities int64
		for _, task := range nodesToVictims[node] {
			// We add MaxInt32+1 to all priorities to make all of them >= 0. This is
			// needed so that a node with a few pods with negative priority is not
			// picked over a node with a smaller number of pods with the same negative
			// priority (and similar scenarios).
			sumPriorities += int64(PodPriority(task.Pod)) + int64(math.MaxInt32+1)
		}
		// The smaller the sumPriorities, the higher the score.
		return -sumPriorities
	}
	minNumPodsScoreFunc := func(node string) int64 {
		// The smaller the length of pods, the higher the score.
		return -int64(len(nodesToVictims[node]))
	}
	latestStartTimeScoreFunc := func(node string) int64 {
		// Get the earliest start time of all pods on the current node.
		earliestStartTimeOnNode := GetEarliestPodStartTime(nodesToVictims[node])
		if earliestStartTimeOnNode == nil {
			klog.Error(errors.New("earliestStartTime is nil for node"), "Should not reach here", "node", node)
			return int64(math.MinInt64)
		}
		// The bigger the earliestStartTimeOnNode, the higher the score.
		return earliestStartTimeOnNode.UnixNano()
	}

	if cost != nil {
		minEvictionCostScoreFunc := func(node string) int64 {
			// The cheaper the victims' restart, the higher the score.
			return -int64(math.Round(cost(nodesToVictims[node])))
		}
		return []func(string) int64{
			minHighestPriorityScoreFunc,
			minEvictionCostScoreFunc,
			minSumPrioritiesScoreFunc,
			minNumPodsScoreFunc,
		}
	}

	return []func(string) int64{
		// A node with a minimum highest priority victim is preferable.
		minHighestPriorityScoreFunc,
		// A node with the smallest sum of priorities is preferable.
		minSumPrioritiesScoreFunc,
		// A node with the minimum number of pods is preferable.
		minNumPodsScoreFunc,
		// A node with the latest start time of all highest priority victims is preferable.
		latestStartTimeScoreFunc,
	}
}

// nodeOrderScoreFunc returns a candidate-node score based on the scheduler's
// node-order plugins after removing the candidate's victims.
func nodeOrderScoreFunc(
	ssn *framework.Session,
	preemptor *api.TaskInfo,
	nodesToVictims map[string][]*api.TaskInfo,
) func(node string) int64 {
	nodes := make([]*api.NodeInfo, 0, len(nodesToVictims))
	for name, victims := range nodesToVictims {
		node, found := ssn.Nodes[name]
		if !found {
			continue
		}

		nodeAfterEviction := node.Clone()
		for _, victim := range victims {
			if _, onNode := nodeAfterEviction.Tasks[api.PodKey(victim.Pod)]; !onNode {
				klog.V(3).Infof("Victim task <%s/%s> is not on node <%s> for node-order scoring; using live node state",
					victim.Namespace, victim.Name, name)
				nodeAfterEviction = node
				break
			}
			nodeAfterEviction.RemoveTask(victim)
		}
		nodes = append(nodes, nodeAfterEviction)
	}

	nodeScores := util.PrioritizeNodes(
		preemptor,
		nodes,
		ssn.BatchNodeOrderFn,
		ssn.NodeOrderMapFn,
		ssn.NodeOrderReduceFn,
	)
	nodeOrderScores := make(map[string]int64, len(nodes))
	for score, scoredNodes := range nodeScores {
		for _, node := range scoredNodes {
			nodeOrderScores[node.Name] = int64(math.Round(score * nodeOrderScorePrecision))
		}
	}
	return func(node string) int64 {
		score, found := nodeOrderScores[node]
		if !found {
			return math.MinInt64
		}
		return score
	}
}

// pickOneNodeForPreemption chooses one node among the given nodes.
// It assumes pods in each map entry are ordered by decreasing priority.
// If the scoreFuncs is not empty, It picks a node based on score scoreFuncs returns.
// If the scoreFuncs is empty, it picks a node based on the following criteria:
// 1. A node with minimum highest priority victim is picked.
// 2. Ties are broken by sum of priorities of all victims.
// 3. If there are still ties, node with the minimum number of victims is picked.
// 4. If there are still ties, node with the latest start time of all highest priority victims is picked.
// 5. If there are still ties, the first such node is picked (sort of randomly).
// The 'minNodes1' and 'minNodes2' are being reused here to save the memory
// allocation and garbage collection time.
func pickOneNodeForPreemption(nodesToVictims map[string][]*api.TaskInfo, scoreFuncs []func(node string) int64) string {
	if len(nodesToVictims) == 0 {
		return ""
	}

	allCandidates := make([]string, 0, len(nodesToVictims))
	for node := range nodesToVictims {
		allCandidates = append(allCandidates, node)
	}

	if len(scoreFuncs) == 0 {
		scoreFuncs = defaultPreemptionScoreFuncs(nodesToVictims, nil)
	}

	for _, f := range scoreFuncs {
		selectedNodes := []string{}
		maxScore := int64(math.MinInt64)
		for _, node := range allCandidates {
			score := f(node)
			if score > maxScore {
				maxScore = score
				selectedNodes = []string{}
			}
			if score == maxScore {
				selectedNodes = append(selectedNodes, node)
			}
		}
		if len(selectedNodes) == 1 {
			return selectedNodes[0]
		}
		allCandidates = selectedNodes
	}

	return allCandidates[0]
}

// GetEarliestPodStartTime returns the earliest start time of all pods that
// have the highest priority among all victims.
func GetEarliestPodStartTime(tasks []*api.TaskInfo) *metav1.Time {
	if len(tasks) == 0 {
		// should not reach here.
		klog.Background().Error(nil, "victims.Pods is empty. Should not reach here")
		return nil
	}

	earliestPodStartTime := GetPodStartTime(tasks[0].Pod)
	maxPriority := PodPriority(tasks[0].Pod)

	for _, task := range tasks {
		if podPriority := PodPriority(task.Pod); podPriority == maxPriority {
			if podStartTime := GetPodStartTime(task.Pod); podStartTime.Before(earliestPodStartTime) {
				earliestPodStartTime = podStartTime
			}
		} else if podPriority > maxPriority {
			maxPriority = podPriority
			earliestPodStartTime = GetPodStartTime(task.Pod)
		}
	}

	return earliestPodStartTime
}

// GetPodStartTime returns start time of the given pod or current timestamp
// if it hasn't started yet.
func GetPodStartTime(pod *v1.Pod) *metav1.Time {
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime
	}
	// Assumed pods and bound pods that haven't started don't have a StartTime yet.
	return &metav1.Time{Time: time.Now()}
}
