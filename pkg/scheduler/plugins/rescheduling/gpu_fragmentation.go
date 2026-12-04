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
	"os"
	"sort"
	"time"

	"github.com/mitchellh/mapstructure"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/plugins/capacitycost"
)

// GpuFragmentationStrategy drains fragmented nodes, emptiest first, until the
// pass's victim budget is spent: every GPU pod on a drained node must be
// movable and provably fit, under a simulated first-fit-decreasing placement
// over capacity shared by all drains in the pass, onto other nodes in the
// same pool that are at least as (fractionally) full. With crossPool enabled
// the pool boundary disappears: all GPU nodes form one candidate set, the
// workloads' own node selection (evaluated through the session predicates) is
// the only placement filter, and the capacity tier (the capacitycost rank,
// reserved < spot < on-demand by default) orders the drains: a node never
// drains onto a pricier tier, drains onto a cheaper tier regardless of
// fullness, and pricier tiers drain first. Replacements are recreated by the
// pods' controllers and scheduled normally; binpack scoring plus a penalty on
// the recently drained source steer them to the fuller nodes. A per-node
// cooldown (a node drained or filled by a drain cannot be drained again until
// it expires) and per-workload eviction limits are the anti-thrash mechanism.
//
// Next to the capacityUpgrade strategy, moves in flight win: a node holding
// GPUs for a move is not drained, its held GPUs are not a destination, and a
// pod a move evicts or relies on is not movable. The rescheduling plugin
// runs capacityUpgrade first in a pass (see victimOrder), so this covers the
// moves it started in the same pass too.
const GpuFragmentationStrategy = "gpuFragmentation"

// DefaultGpuFragmentationConf holds the default (dry-run) configuration.
var DefaultGpuFragmentationConf = map[string]interface{}{
	"dryRun":            true,
	"gpuResource":       "nvidia.com/gpu",
	"poolLabel":         "karpenter.sh/nodepool",
	"optOutLabel":       "exa.ai/repack-eligible",
	"crossPool":         false,
	"nodeLabelKey":      capacitycost.DefaultNodeLabelKey,
	"order":             capacitycost.DefaultOrder,
	"unlabeledRank":     capacitycost.DefaultUnlabeledRank,
	"cooldownSeconds":   1800,
	"maxVictims":        8,
	"maxVictimPriority": -1,
}

// KillSwitchEnv disables the strategy entirely when set to "true" on the
// scheduler process, e.g. `kubectl -n volcano set env deploy/<scheduler>
// EXA_GPU_REPACK_DISABLED=true`.
const KillSwitchEnv = "EXA_GPU_REPACK_DISABLED"

const (
	lastEvictionAnnotation = "exa.ai/repack-last-eviction"
	// drainSourceAnnotation marks only the drained source so the node-order
	// penalty steers replacements away from it — the cooldown clock
	// (lastEvictionAnnotation) also lands on destinations, which must NOT
	// be penalized: they are where the replacements should go.
	drainSourceAnnotation   = "exa.ai/repack-drain-source"
	groupEvictionAnnotation = "exa.ai/repack-evictions"
	doNotDisruptAnnotation  = "karpenter.sh/do-not-disrupt"
)

// crossPoolName is the single group name (and metrics pool label) used when
// crossPool merges every GPU node into one candidate set.
const crossPoolName = "cross-pool"

type gpuFragmentationConf struct {
	DryRun            bool    `mapstructure:"dryRun"`
	GpuResource       string  `mapstructure:"gpuResource"`
	GpuDraDeviceClass *string `mapstructure:"gpuDraDeviceClass"`
	PoolLabel         string  `mapstructure:"poolLabel"`
	// OptOutLabel excludes a pod from repacking when set to "false".
	OptOutLabel string `mapstructure:"optOutLabel"`
	// CrossPool widens consolidation to every GPU node in the cluster,
	// including nodes without the pool label. Predicates (the workload's own
	// nodeSelector, required affinity, taints) become the only placement
	// filter, and the per-pass victim budget applies cluster-wide instead of
	// per pool.
	CrossPool bool `mapstructure:"crossPool"`
	// NodeLabelKey, Order and UnlabeledRank define the capacity tier exactly
	// as in the capacitycost plugin (and the capacityUpgrade strategy); keep
	// them identical in the scheduler configuration so placement, upgrades
	// and repacking agree on what is cheaper. They apply in crossPool mode
	// only.
	NodeLabelKey  string `mapstructure:"nodeLabelKey"`
	Order         string `mapstructure:"order"`
	UnlabeledRank int    `mapstructure:"unlabeledRank"`
	// CooldownSeconds is how long a node that was drained, or received a
	// drain's victims, is held from being drained itself. It is per node, so
	// one drain never holds the rest of the pool. It is also the minimum age
	// of a movable pod in a PodGroup of independent replicas (see
	// movableTask), so a replacement a drain just caused is not moved again
	// before the nodes it landed on have cooled.
	CooldownSeconds int `mapstructure:"cooldownSeconds"`
	// MaxVictims caps total evictions per pass, so it also bounds how many
	// nodes a pass drains. A node's move set is atomic: it is only taken when
	// the whole set fits in the remaining budget. The default of 8 covers the
	// largest drainable set on an 8-GPU node: 7 one-GPU pods, since a
	// fully-used node is never a source.
	MaxVictims int `mapstructure:"maxVictims"`
	// MaxVictimPriority is the highest pod priority still movable. Pods
	// without an explicit priority count as 0, so the default (-1) restricts
	// repacking to negative-priority (interruptible) workloads.
	MaxVictimPriority int32 `mapstructure:"maxVictimPriority"`
	// MaxEvictionCostGpuSecondsPerGpu, when set, skips a drain whose victims'
	// eviction cost per GPU freed exceeds it and drains the cheapest of
	// equally full sources first (see evictionCostGate). Unset (0), sources
	// are ordered and drained as without it.
	MaxEvictionCostGpuSecondsPerGpu float64          `mapstructure:"maxEvictionCostGpuSecondsPerGpu"`
	EvictionCost                    evictionCostGate `mapstructure:",squash"`
}

func newGpuFragmentationConf() *gpuFragmentationConf {
	conf := &gpuFragmentationConf{EvictionCost: newEvictionCostGate()}
	_ = mapstructure.Decode(DefaultGpuFragmentationConf, conf)
	return conf
}

func (c *gpuFragmentationConf) gpuDraDeviceClass() string {
	return resolveGpuDraDeviceClass(v1.ResourceName(c.GpuResource), c.GpuDraDeviceClass)
}

func (c *gpuFragmentationConf) parse(configs map[string]interface{}) {
	if len(configs) == 0 {
		return
	}
	if err := mapstructure.Decode(configs, c); err != nil {
		klog.Errorf("gpuFragmentation: bad strategy params, keeping defaults: %v", err)
		*c = *newGpuFragmentationConf()
	}
}

// tier returns the node's capacity rank (0 = cheapest) in crossPool mode.
// Per-pool mode ranks every node equal, keeping fullness the only order.
func (c *gpuFragmentationConf) tier() func(*api.NodeInfo) int {
	if !c.CrossPool {
		return func(*api.NodeInfo) int { return 0 }
	}
	return capacitycost.NewRanker(c.NodeLabelKey, c.Order, c.UnlabeledRank).Rank
}

var victimsFnForGpuFragmentation = func(tasks []*api.TaskInfo) []*api.TaskInfo {
	if Session == nil {
		return nil
	}
	if os.Getenv(KillSwitchEnv) == "true" {
		klog.V(2).Infof("gpuFragmentation: disabled via %s", KillSwitchEnv)
		return nil
	}
	conf := newGpuFragmentationConf()
	if params, ok := RegisteredStrategyConfigs[GpuFragmentationStrategy].(map[string]interface{}); ok {
		conf.parse(params)
	}
	gpuRepackPasses.Inc()
	gpu := v1.ResourceName(conf.GpuResource)
	draClass := conf.gpuDraDeviceClass()
	// Without the capacityUpgrade strategy no move is in flight: its hold
	// annotations, if any are left, are maintained and honoured by nothing.
	idx := sessionCapacityUpgrade
	if idx == nil {
		idx = newCapacityUpgradeIndex()
	}

	running := make(map[types.UID]*api.TaskInfo, len(tasks))
	for _, task := range tasks {
		if task.Pod != nil {
			running[task.Pod.UID] = task
		}
	}

	// Probe and PrePredicate once per victim, not per (victim, candidate,
	// source): predicate cost otherwise scales O(sources x candidates x
	// victims) with a pod deep-copy per call.
	probes := make(map[types.UID]*api.TaskInfo)
	preFailed := make(map[types.UID]error)
	drains := planGpuFragmentationDrains(Session.Nodes, Session.Jobs, running, conf, idx, time.Now(), func(task *api.TaskInfo, node *api.NodeInfo) error {
		uid := task.Pod.UID
		if err, ok := preFailed[uid]; ok {
			return err
		}
		probe, ok := probes[uid]
		if !ok {
			probe = probeTask(task)
			if probe == nil {
				preFailed[uid] = fmt.Errorf("task has no pod")
				return preFailed[uid]
			}
			if err := Session.PrePredicateFn(probe); err != nil {
				preFailed[uid] = err
				return err
			}
			probes[uid] = probe
		}
		return Session.PredicateFn(probe, node)
	})

	victims := make([]*api.TaskInfo, 0)
	for _, drain := range drains {
		if conf.DryRun {
			klog.V(2).Infof("gpuFragmentation[dry-run]: would drain %s (pool %s): %d pods, frees %v GPUs -> %v",
				drain.source, drain.pool, len(drain.moves), drain.gain, drain.destinations())
			drain.observe("dry_run", len(drain.moves))
			continue
		}
		// The drain set is atomic in planning; keep execution as close to
		// that as possible: one node stamp for the whole set (plus the
		// destinations, which outlive the drained source), aborting the set
		// when the clock cannot be recorded.
		if err := stampGpuFragmentationNodes(drain); err != nil {
			klog.Errorf("gpuFragmentation: skip drain of %s, failed to record cooldown: %v", drain.source, err)
			gpuRepackStampFailures.WithLabelValues("source").Inc()
			continue
		}
		klog.V(2).Infof("gpuFragmentation: draining %s (pool %s): %d pods, frees %v GPUs -> %v",
			drain.source, drain.pool, len(drain.moves), drain.gain, drain.destinations())
		evicted := 0
		for _, move := range drain.moves {
			if err := stampGpuFragmentationVictim(move.victim, gpu, draClass); err != nil {
				klog.Errorf("gpuFragmentation: skip eviction of %s/%s, failed to record move: %v",
					move.victim.Namespace, move.victim.Name, err)
				gpuRepackStampFailures.WithLabelValues("victim").Inc()
				continue
			}
			klog.V(2).Infof("gpuFragmentation: evicting %s/%s from %s (destination %s fits)",
				move.victim.Namespace, move.victim.Name, drain.source, move.destination)
			victims = append(victims, move.victim)
			evicted++
		}
		drain.observe("live", evicted)
		gpuRepackLastDrain.WithLabelValues(drain.pool).SetToCurrentTime()
	}
	recordShuffleEvictions(GpuFragmentationStrategy, conf.EvictionCost.bookWithDRA(Session.Jobs, gpu, draClass, time.Now()), victims)
	return victims
}

// gpuFragmentationNodeOrderFn steers replacement pods away from nodes whose
// repack cooldown clock is still running. Without it, an equally-utilized
// drained node scores identically to the intended destination under binpack
// and the replacement lands on either at random, undoing the drain.
func gpuFragmentationNodeOrderFn(conf *gpuFragmentationConf) api.NodeOrderFn {
	gpu := v1.ResourceName(conf.GpuResource)
	draClass := conf.gpuDraDeviceClass()
	return func(task *api.TaskInfo, node *api.NodeInfo) (float64, error) {
		if node.Node == nil {
			return 0, nil
		}
		if api.TaskMaxResourceRequest(task, gpu, draClass) <= 0 {
			return 0, nil
		}
		raw, ok := node.Node.Annotations[drainSourceAnnotation]
		if !ok {
			return 0, nil
		}
		last, err := time.Parse(time.RFC3339, raw)
		if err != nil || time.Since(last) >= time.Duration(conf.CooldownSeconds)*time.Second {
			return 0, nil
		}
		return -drainedNodePenalty, nil
	}
}

// drainedNodePenalty outweighs a binpack tie (binpack scores 0-100 per
// weight) without vetoing the node: a replacement can still land on a
// cooling node when nothing else fits.
const drainedNodePenalty = float64(100)

type gpuFragmentationDrain struct {
	pool   string
	source string
	moves  []gpuFragmentationMove
	gain   float64
}

// observe records the drain in the strategy's Prometheus counters. gain is
// in the scheduler's milli-units, so it is scaled back to whole GPUs.
func (d gpuFragmentationDrain) observe(mode string, victims int) {
	gpuRepackDrains.WithLabelValues(d.pool, mode).Inc()
	gpuRepackVictims.WithLabelValues(d.pool, mode).Add(float64(victims))
	gpuRepackGpusFreed.WithLabelValues(d.pool, mode).Add(d.gain / 1000)
}

func (d gpuFragmentationDrain) destinations() []string {
	names := make([]string, 0, len(d.moves))
	for _, move := range d.moves {
		names = append(names, move.destination)
	}
	return names
}

// probeTask builds an unbound copy of a running task so session predicates
// evaluate it against candidate destinations rather than its current node.
//
// The copy is a new pod, as the task's successor will be, so it gets a UID
// of its own. With the running pod's UID, the DRA plugin would find the
// pod's own extended resource claim (KEP-5004), which it matches by owner
// UID, and reject every node as for a claim left from a failed bind; and the
// probe's cycle state would replace the running task's, which the session
// keys by task UID. Callers key their probes by the running task's UID.
func probeTask(task *api.TaskInfo) *api.TaskInfo {
	if task.Pod == nil {
		return nil
	}
	pod := task.Pod.DeepCopy()
	pod.UID = uuid.NewUUID()
	pod.Spec.NodeName = ""
	pod.Status = v1.PodStatus{}
	if len(pod.Spec.ResourceClaims) > 0 {
		// Template-backed ResourceClaims do not exist yet for the hypothetical
		// replacement pod; clearing them lets PreFilter/Filter check all
		// non-DRA predicates (affinity, nodeSelector, taints, CPU/memory) while
		// the planner's ledger verifies every claimed DRA DeviceClass count.
		pod.Spec.ResourceClaims = nil
		for i := range pod.Spec.Containers {
			pod.Spec.Containers[i].Resources.Claims = nil
		}
		for i := range pod.Spec.InitContainers {
			pod.Spec.InitContainers[i].Resources.Claims = nil
		}
	}
	return api.NewTaskInfo(pod)
}

// planGpuFragmentationDrains drains nodes emptiest-first within each pool
// (or across the cluster when crossPool merges it into a single group) until
// conf.MaxVictims evictions are planned. A node drains only when every GPU
// task on it is movable (see movableTask), its own cooldown clock has
// expired, and a simulated first-fit-decreasing placement fits all of them
// onto other pool nodes that are at least as full (fractionally, so
// mixed-size pools compare fullness fairly) or, in crossPool mode, on a
// cheaper capacity tier, passing resources and predicates. Drains within a
// pass share one idle-capacity ledger and never reuse a node already drained
// or filled by an earlier drain, so the plans compose without double-booking.
// In crossPool mode pricier tiers drain first: such a drain frees a billable
// node and moves its pods onto cheaper capacity, while a drain within the
// cheapest tier only defragments it, and the idle capacity a drain takes is
// spent for the rest of the pass. Equally-utilized nodes tie-break toward
// the one running lower-priority victims, then fewer victims, so the
// cheapest-to-disrupt workload moves. The capacityUpgrade moves in flight
// (idx) are left alone: a node holding GPUs for one is never drained (it is
// about to fill, so its fullness is stale), the GPUs it holds are not idle
// to any drain, and a pod a move relies on is not movable.
func planGpuFragmentationDrains(
	nodes map[string]*api.NodeInfo,
	jobs map[api.JobID]*api.JobInfo,
	running map[types.UID]*api.TaskInfo,
	conf *gpuFragmentationConf,
	idx *capacityUpgradeIndex,
	now time.Time,
	predicate func(*api.TaskInfo, *api.NodeInfo) error,
) []gpuFragmentationDrain {
	gpu := v1.ResourceName(conf.GpuResource)
	draClass := conf.gpuDraDeviceClass()
	rank := conf.tier()
	pools := make(map[string][]*api.NodeInfo)
	for _, node := range nodes {
		if node.Node == nil || node.EffectiveResourceAccounting(gpu, draClass).Allocatable <= 0 {
			continue
		}
		if conf.CrossPool {
			pools[crossPoolName] = append(pools[crossPoolName], node)
			continue
		}
		pool, ok := node.Node.Labels[conf.PoolLabel]
		if !ok || pool == "" {
			continue
		}
		pools[pool] = append(pools[pool], node)
	}

	poolNames := make([]string, 0, len(pools))
	for pool := range pools {
		poolNames = append(poolNames, pool)
	}
	sort.Strings(poolNames)

	drains := make([]gpuFragmentationDrain, 0)
	planned := 0
	book := conf.EvictionCost.bookWithDRA(jobs, gpu, draClass, now)
	byCost := conf.EvictionCost.orders(conf.MaxEvictionCostGpuSecondsPerGpu)
	for _, pool := range poolNames {
		if conf.MaxVictims > 0 && planned >= conf.MaxVictims {
			break
		}
		members := pools[pool]
		type drainable struct {
			source  *api.NodeInfo
			victims []*api.TaskInfo
			// price is the victims' eviction cost per GPU freed.
			price price
		}
		sources := make([]drainable, 0, len(members))
		for _, member := range members {
			if !nodeCooled(member, conf, now) || idx.held(member.Name) {
				continue
			}
			victims := movableGpuTasks(member, jobs, running, conf, idx, gpu, draClass, now)
			if len(victims) == 0 {
				continue
			}
			sources = append(sources, drainable{source: member, victims: victims, price: conf.EvictionCost.drainPrice(book, member, victims, gpu, draClass)})
		}
		sort.SliceStable(sources, func(i, j int) bool {
			if ri, rj := rank(sources[i].source), rank(sources[j].source); ri != rj {
				return ri > rj
			}
			ui, uj := gpuFullness(sources[i].source, gpu, draClass), gpuFullness(sources[j].source, gpu, draClass)
			if ui != uj {
				return ui < uj
			}
			if byCost && sources[i].price.total != sources[j].price.total {
				return sources[i].price.total < sources[j].price.total
			}
			pi, pj := maxVictimPriority(sources[i].victims), maxVictimPriority(sources[j].victims)
			if pi != pj {
				return pi < pj
			}
			if len(sources[i].victims) != len(sources[j].victims) {
				return len(sources[i].victims) < len(sources[j].victims)
			}
			return sources[i].source.Name < sources[j].source.Name
		})
		ledger := newDrainLedger(members, idx, gpu, draClass)
		for _, cand := range sources {
			source, victims := cand.source, cand.victims
			if conf.MaxVictims > 0 && planned+len(victims) > conf.MaxVictims {
				// Falling through to a later source under budget pressure
				// would silently invert the tier and emptiest-first order.
				break
			}
			if ledger.touched(source.Name) {
				continue
			}
			overCap := conf.EvictionCost.over(conf.MaxEvictionCostGpuSecondsPerGpu, cand.price.gated)
			caught := func(moves []gpuFragmentationMove, outcome string) {
				conf.EvictionCost.count(gpuRepackSkipped)
				conf.EvictionCost.log(capDecision{
					strategy: GpuFragmentationStrategy, unit: "gpu_seconds_per_gpu",
					price: cand.price, limit: conf.MaxEvictionCostGpuSecondsPerGpu, book: book,
					describe: func() (string, string, string, []*api.TaskInfo) {
						return "source=" + source.Name, drainTargets(moves), outcome, victims
					},
				})
			}
			if overCap && !conf.EvictionCost.DryRun {
				// Count the skip only if the drain could have happened.
				if moves := simulateDrain(members, source, victims, gpu, draClass, rank, ledger.clone(), predicate); len(moves) > 0 {
					caught(moves, "skipped")
				}
				continue
			}
			moves := simulateDrain(members, source, victims, gpu, draClass, rank, ledger, predicate)
			if len(moves) == 0 {
				continue
			}
			if overCap {
				caught(moves, "drained")
			}
			drains = append(drains, gpuFragmentationDrain{
				pool:   pool,
				source: source.Name,
				moves:  moves,
				gain:   source.EffectiveResourceAccounting(gpu, draClass).Used,
			})
			planned += len(moves)
		}
	}
	return drains
}

// nodeCooled reports whether the node's own cooldown clock permits draining
// it. A missing clock is cooled; an unparseable or future one is not, since
// a corrupt stamp must fail safe rather than unlock the node.
func nodeCooled(node *api.NodeInfo, conf *gpuFragmentationConf, now time.Time) bool {
	raw, ok := node.Node.Annotations[lastEvictionAnnotation]
	if !ok {
		return true
	}
	last, err := time.Parse(time.RFC3339, raw)
	if err != nil || last.After(now) {
		return false
	}
	return now.Sub(last) >= time.Duration(conf.CooldownSeconds)*time.Second
}

// drainLedger carries the capacity already promised by earlier drains in the
// pass: idle resources per node, net of the GPUs capacityUpgrade holds and
// of simulated placements, plus the set of nodes an earlier drain emptied or
// filled. A drained source is about to lose its pods, so its live fullness
// is stale and it must not receive; a destination is about to gain pods and
// will be stamped, so it must not be drained in the same pass.
type drainLedger struct {
	nodes   map[string]*api.NodeInfo
	idle    map[string]*api.Resource
	draIdle map[string]map[string]int64
	drained map[string]bool
	filled  map[string]bool
}

func newDrainLedger(members []*api.NodeInfo, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) *drainLedger {
	ledger := &drainLedger{
		nodes:   make(map[string]*api.NodeInfo, len(members)),
		idle:    make(map[string]*api.Resource, len(members)),
		draIdle: make(map[string]map[string]int64, len(members)),
		drained: make(map[string]bool),
		filled:  make(map[string]bool),
	}
	for _, node := range members {
		ledger.nodes[node.Name] = node
		idle, dra := nodeIdleWithDRA(node)
		subtractHoldFromIdle(node, idle, dra, idx, gpu, draClass)
		ledger.idle[node.Name] = idle
		if len(dra) > 0 {
			ledger.draIdle[node.Name] = dra
		}
	}
	return ledger
}

// touched reports whether an earlier drain in the pass emptied or filled the
// node, either of which disqualifies it as a further source.
func (l *drainLedger) touched(node string) bool {
	return l.drained[node] || l.filled[node]
}

// commit records a planned drain: the source can no longer receive, the
// destinations can no longer be drained, and the destinations' idle capacity
// shrinks by what they absorbed.
func (l *drainLedger) commit(source string, moves []gpuFragmentationMove, gpu v1.ResourceName, draClass string) {
	l.drained[source] = true
	for _, move := range moves {
		l.filled[move.destination] = true
		consumeFromIdle(l.nodes[move.destination], l.idle[move.destination], l.draIdle[move.destination], taskGpuNeed(move.victim, gpu), move.victim.DRAResreq, gpu, draClass)
	}
}

// gpuFullness is the node's GPU utilization as a fraction of allocatable, so
// differently-sized nodes in one pool compare fairly: which node survives a
// consolidation should not depend on absolute GPU counts (or names).
func gpuFullness(node *api.NodeInfo, gpu v1.ResourceName, draClass string) float64 {
	acct := node.EffectiveResourceAccounting(gpu, draClass)
	if acct.Allocatable <= 0 {
		return 0
	}
	return acct.Used / acct.Allocatable
}

// movableGpuTasks returns every GPU-consuming task on the node iff all of
// them are safe to move (see movableTask) and without pinned/untracked DRA
// claims. Draining is all-or-nothing — one immovable GPU task (or an
// external/orphan DRA allocation) keeps the node's GPUs stranded, so evicting
// the others would churn pods without freeing the node.
func movableGpuTasks(
	node *api.NodeInfo,
	jobs map[api.JobID]*api.JobInfo,
	running map[types.UID]*api.TaskInfo,
	conf *gpuFragmentationConf,
	idx *capacityUpgradeIndex,
	gpu v1.ResourceName,
	draClass string,
	now time.Time,
) []*api.TaskInfo {
	acct := node.EffectiveResourceAccounting(gpu, draClass)
	if acct.Used <= 0 || acct.Used >= acct.Allocatable {
		return nil
	}
	if draClass != "" {
		if ext, ok := node.DRAExtendedResources[gpu]; !ok || ext.DeviceClass != draClass {
			if state, ok := node.DRADeviceClasses[draClass]; ok && state.ExternalAllocated > 0 {
				// External/dangling DRA allocations stay pinned on the node
				// even if every task leaves, so draining cannot free the node.
				return nil
			}
		}
	}
	victims := make([]*api.TaskInfo, 0, len(node.Tasks))
	for _, task := range node.Tasks {
		if api.TaskMaxResourceRequest(task, gpu, draClass) <= 0 {
			continue
		}
		if hasUnmovableDRAClaim(task) {
			return nil
		}
		sessionTask := movableTask(task, jobs, running, conf, idx, gpu, draClass, now)
		if sessionTask == nil {
			return nil
		}
		victims = append(victims, sessionTask)
	}
	sort.Slice(victims, func(i, j int) bool { return victims[i].Name < victims[j].Name })
	return victims
}

// movableTask returns the session-side counterpart of a node-local task iff
// the task is safe to move, nil otherwise: running, not relied on by a
// capacityUpgrade move in flight (as its mover, a pod it displaces or its
// successor), not opted out, not protected, at or below the movable priority
// ceiling, owned by a controller that will recreate it, and not part of a
// gang (minMember > 1). The workload's eviction limit depends on its
// PodGroup (see independentReplicas):
//
//   - A PodGroup with a single live GPU task carries an eviction cap
//     (groupEvictionAnnotation), spent by the first eviction, whether by
//     this strategy or by a capacityUpgrade move.
//   - A PodGroup of independent replicas (minMember <= 1 and several live
//     GPU tasks, as the PodGroup a ReplicaSet's pods share) is not capped: a
//     cap on the shared group would pin every replica for the group's
//     lifetime after its first eviction. Instead each replica must have
//     been running for at least the cooldown, so a replacement that an
//     eviction just created is never evicted again before the nodes it
//     landed on have cooled. The pod's start time is durable, so the limit
//     holds across scheduler restarts without any stamp.
func movableTask(
	task *api.TaskInfo,
	jobs map[api.JobID]*api.JobInfo,
	running map[types.UID]*api.TaskInfo,
	conf *gpuFragmentationConf,
	idx *capacityUpgradeIndex,
	gpu v1.ResourceName,
	draClass string,
	now time.Time,
) *api.TaskInfo {
	if task.Pod == nil {
		return nil
	}
	// node.Tasks holds node-local clones; the eviction path mutates the
	// victim's status in place, so the session-side task must be returned
	// or node resource accounting corrupts and the scheduler panics.
	sessionTask, isRunning := running[task.Pod.UID]
	if !isRunning || idx.committed(task) {
		return nil
	}
	if task.Pod.Labels[conf.OptOutLabel] == "false" {
		return nil
	}
	if task.Pod.Annotations[doNotDisruptAnnotation] == "true" {
		return nil
	}
	priority := int32(0)
	if task.Pod.Spec.Priority != nil {
		priority = *task.Pod.Spec.Priority
	}
	if priority > conf.MaxVictimPriority {
		return nil
	}
	if metav1.GetControllerOf(task.Pod) == nil {
		return nil
	}
	if task.Job == "" {
		return nil
	}
	job, ok := jobs[task.Job]
	if !ok || job.PodGroup == nil {
		return nil
	}
	if job.PodGroup.Spec.MinMember > 1 {
		return nil
	}
	if draClass != "" && hasUnknownLiveDRAClaim(job) {
		return nil
	}
	if independentReplicasWithDRA(job, gpu, draClass) {
		started := podStartTime(task.Pod)
		if started.IsZero() || now.Sub(started) < time.Duration(conf.CooldownSeconds)*time.Second {
			return nil
		}
		return sessionTask
	}
	if raw, ok := job.PodGroup.Annotations[groupEvictionAnnotation]; ok && raw != "0" {
		return nil
	}
	return sessionTask
}

// independentReplicas reports whether the job's PodGroup holds several live
// GPU pods that are not a gang (minMember <= 1), each a workload of its own.
// Planning and stamping both go by it, and capacityUpgrade counts replicas
// the same way.
func independentReplicas(job *api.JobInfo, gpu v1.ResourceName) bool {
	return independentReplicasWithDRA(job, gpu, api.DefaultDRADeviceClass(gpu))
}

func independentReplicasWithDRA(job *api.JobInfo, gpu v1.ResourceName, draClass string) bool {
	return job.PodGroup != nil && job.PodGroup.Spec.MinMember <= 1 && liveGpuTasksWithDRA(job, gpu, draClass) > 1
}

// liveGpuTasks counts the job's GPU tasks that are neither finished nor
// terminating. The scheduler cache keeps both in the job (the finished pods
// of a Job that runs its pods one after another, a replica on its way out),
// and neither is a workload that may still be moved.
func liveGpuTasks(job *api.JobInfo, gpu v1.ResourceName) int {
	return liveGpuTasksWithDRA(job, gpu, api.DefaultDRADeviceClass(gpu))
}

func liveGpuTasksWithDRA(job *api.JobInfo, gpu v1.ResourceName, draClass string) int {
	live := 0
	for _, task := range job.Tasks {
		if api.TaskMaxResourceRequest(task, gpu, draClass) <= 0 {
			continue
		}
		if liveStatus(task.Status) {
			live++
		}
	}
	return live
}

// liveStatus reports whether a task's pod is neither finished nor
// terminating.
func liveStatus(status api.TaskStatus) bool {
	return status != api.Releasing && !api.CompletedStatus(status)
}

// maxVictimPriority returns the highest pod priority in the victim set;
// pods without an explicit priority count as 0.
func maxVictimPriority(victims []*api.TaskInfo) int32 {
	var max int32
	for i, victim := range victims {
		priority := int32(0)
		if victim.Pod != nil && victim.Pod.Spec.Priority != nil {
			priority = *victim.Pod.Spec.Priority
		}
		if i == 0 || priority > max {
			max = priority
		}
	}
	return max
}

type gpuFragmentationMove struct {
	victim      *api.TaskInfo
	destination string
}

// simulateDrain proves the whole victim set fits on other pool nodes today
// via first-fit-decreasing placement over the ledger's idle capacity, so two
// victims — in this drain or an earlier one in the pass — cannot both claim
// the same free GPU. Destinations must not rank above the source's capacity
// tier (rank); on the source's own tier they must be at least as
// (fractionally) full as the source (equally-full nodes consolidate in one
// deterministic direction — the planner's source ordering — instead of
// swapping pods), while a cheaper tier takes the victims however full it is.
// Destinations must not have been drained earlier in the pass, and are tried
// cheapest tier first, fullest-first within a tier. Returns nil unless every
// victim places, in which case the drain is committed to the ledger; the
// replacements are not pinned — binpack and capacity scoring make the
// cheaper, fuller nodes the likely landing spots.
//
// The simulation covers resources, not placed-pod-dependent predicates:
// predicates run against live node state, so constraints that react to pods
// already on a node (anti-affinity, topology spread) can admit fewer victims
// at execution time than the simulation placed, leaving replacements Pending.
func simulateDrain(
	members []*api.NodeInfo,
	source *api.NodeInfo,
	victims []*api.TaskInfo,
	gpu v1.ResourceName,
	draClass string,
	rank func(*api.NodeInfo) int,
	ledger *drainLedger,
	predicate func(*api.TaskInfo, *api.NodeInfo) error,
) []gpuFragmentationMove {
	if len(victims) == 0 {
		return nil
	}
	sourceFullness := gpuFullness(source, gpu, draClass)
	sourceRank := rank(source)
	type candidate struct {
		node    *api.NodeInfo
		rank    int
		idle    *api.Resource
		draIdle map[string]int64
	}
	candidates := make([]candidate, 0, len(members))
	for _, dest := range members {
		if dest.Name == source.Name || ledger.drained[dest.Name] {
			continue
		}
		destRank := rank(dest)
		if destRank > sourceRank || (destRank == sourceRank && gpuFullness(dest, gpu, draClass) < sourceFullness) {
			continue
		}
		candidates = append(candidates, candidate{
			node:    dest,
			rank:    destRank,
			idle:    ledger.idle[dest.Name].Clone(),
			draIdle: cloneDRAIdle(ledger.draIdle[dest.Name]),
		})
	}
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].rank != candidates[j].rank {
			return candidates[i].rank < candidates[j].rank
		}
		ui, uj := gpuFullness(candidates[i].node, gpu, draClass), gpuFullness(candidates[j].node, gpu, draClass)
		if ui != uj {
			return ui > uj
		}
		return candidates[i].node.Name < candidates[j].node.Name
	})

	ordered := make([]*api.TaskInfo, len(victims))
	copy(ordered, victims)
	sort.SliceStable(ordered, func(i, j int) bool {
		return api.TaskMaxResourceRequest(ordered[i], gpu, draClass) > api.TaskMaxResourceRequest(ordered[j], gpu, draClass)
	})

	moves := make([]gpuFragmentationMove, 0, len(ordered))
placement:
	for _, victim := range ordered {
		need := taskGpuNeed(victim, gpu)
		for i := range candidates {
			if !resourcesFitNode(candidates[i].node, need, victim.DRAResreq, candidates[i].idle, candidates[i].draIdle, gpu, draClass) {
				continue
			}
			if predicate != nil {
				if err := predicate(victim, candidates[i].node); err != nil {
					continue
				}
			}
			consumeFromIdle(candidates[i].node, candidates[i].idle, candidates[i].draIdle, need, victim.DRAResreq, gpu, draClass)
			moves = append(moves, gpuFragmentationMove{victim: victim, destination: candidates[i].node.Name})
			continue placement
		}
		return nil
	}
	ledger.commit(source.Name, moves, gpu, draClass)
	return moves
}

// taskGpuNeed picks the larger of the task's init and running resource
// requests, keyed on the GPU dimension.
func taskGpuNeed(task *api.TaskInfo, gpu v1.ResourceName) *api.Resource {
	if task.Resreq.Get(gpu) > task.InitResreq.Get(gpu) {
		return task.Resreq
	}
	return task.InitResreq
}

// stampGpuFragmentationNodes durably records the drain's cooldown clock
// before any eviction, once per drain rather than once per victim. The
// destinations are stamped too: they are the nodes that just absorbed the
// victims, and the clock keeps them from being drained in turn before the
// replacements have settled — the emptied source is usually reaped, so its
// clock alone would protect nothing. A source stamp failure aborts the drain
// so the budget cannot be overspent; a destination stamp failure is logged
// but not fatal, since the source's drain-source penalty still steers
// replacements and the per-PodGroup eviction cap still bounds churn.
func stampGpuFragmentationNodes(drain gpuFragmentationDrain) error {
	now := time.Now().UTC().Format(time.RFC3339)
	sourcePatch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q,%q:%q}}}`,
		lastEvictionAnnotation, now, drainSourceAnnotation, now))
	if _, err := Session.KubeClient().CoreV1().Nodes().Patch(
		context.TODO(), drain.source, types.MergePatchType, sourcePatch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("stamp node %s: %w", drain.source, err)
	}
	nodePatch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, lastEvictionAnnotation, now))
	stamped := map[string]bool{drain.source: true}
	for _, move := range drain.moves {
		if stamped[move.destination] {
			continue
		}
		stamped[move.destination] = true
		if _, err := Session.KubeClient().CoreV1().Nodes().Patch(
			context.TODO(), move.destination, types.MergePatchType, nodePatch, metav1.PatchOptions{}); err != nil {
			klog.Errorf("gpuFragmentation: failed to stamp destination %s: %v", move.destination, err)
		}
	}
	return nil
}

// stampGpuFragmentationVictim spends the victim PodGroup's eviction cap
// before eviction. Failure aborts this victim's eviction so its cap cannot
// be silently overspent. A PodGroup of independent replicas has no cap (see
// movableTask) and is not stamped.
func stampGpuFragmentationVictim(victim *api.TaskInfo, gpu v1.ResourceName, draClass string) error {
	job := Session.Jobs[victim.Job]
	if job == nil || job.PodGroup == nil {
		return fmt.Errorf("podgroup for %s/%s not found", victim.Namespace, victim.Name)
	}
	if independentReplicasWithDRA(job, gpu, draClass) {
		return nil
	}
	pgPatch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:"1"}}}`, groupEvictionAnnotation))
	if _, err := Session.VCClient().SchedulingV1beta1().PodGroups(job.PodGroup.Namespace).Patch(
		context.TODO(), job.PodGroup.Name, types.MergePatchType, pgPatch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("stamp podgroup %s/%s: %w", job.PodGroup.Namespace, job.PodGroup.Name, err)
	}
	return nil
}
