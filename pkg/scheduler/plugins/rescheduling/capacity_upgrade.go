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
	"os"
	"sort"
	"time"

	"github.com/mitchellh/mapstructure"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/plugins/capacitycost"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
)

// CapacityUpgradeStrategy moves running GPU work from expensive capacity to
// cheaper capacity once the cheaper tier can hold it. Capacity tiers come
// from the same node-label rank as the capacitycost plugin (reserved < spot
// < on-demand by default); nodes without the label have no tier and are
// neither sources nor targets. A PodGroup is a candidate when at least one
// member runs above the cheapest tier, every member is at or below the
// priority ceiling, old enough, not opted out, its cooldown clock has expired
// and its move budget is not spent. Fit is proven per pass against a shared
// ledger of the target tier's idle capacity, net of capacity already held by
// moves in flight. By default nothing running on a target is evicted to make
// room: a group moves only into GPUs that are idle already, so no move can
// displace another workload and set off a chain of moves. Idle GPUs that
// pending work outranking the mover could reclaim through preempt are not
// a target either (see capacity_upgrade_demand.go): the mover would only
// be evicted again once preempt takes the node.
//
// maxDisplacedPriority opens one exception for filler workloads: running
// pods on a target at or below that priority count as room next to the
// idle GPUs, and a move evicts the ones its placement relies on. The same
// pods move only into GPUs that are idle already and never displace
// anything, so a displaced pod that relands on costlier capacity moves back
// only once cheaper GPUs are idle again, and the chain ends with it.
//
// The strategy owns the whole move as a transaction (see
// capacity_upgrade_holds.go): it writes a hold for the mover onto each
// target node and stamps the mover's cooldown and budget, then evicts the
// pods the hold displaces. Once the held GPUs are idle it drains the mover's
// source nodes and evicts the mover; the
// successor the controller creates is the only pod allowed onto the held
// GPUs and cannot be pipelined back onto the capacity its predecessor is
// still releasing. Gangs (PodGroups with minMember > 1) move as a whole; a
// PodGroup of independent pods (the PodGroup a ReplicaSet's pods share)
// moves one pod at a time, each replica a workload of its own: the group's
// move budget scales with its replica count, and a replica whose successor
// claimed its hold lifts the group's cooldown, so the next replica may move
// in the next pass.
const CapacityUpgradeStrategy = "capacityUpgrade"

// DefaultCapacityUpgradeConf holds the default (dry-run) configuration.
var DefaultCapacityUpgradeConf = map[string]interface{}{
	"dryRun":            true,
	"gpuResource":       "nvidia.com/gpu",
	"nodeLabelKey":      capacitycost.DefaultNodeLabelKey,
	"order":             capacitycost.DefaultOrder,
	"unlabeledRank":     capacitycost.DefaultUnlabeledRank,
	"zoneLabel":         "topology.kubernetes.io/zone",
	"optOutLabel":       "exa.ai/capacity-upgrade-eligible",
	"protectedLabel":    "exa.ai/gang-protection",
	"identityLabels":    "exa-run-name,node-id;execution-id,node-id",
	"cooldownSeconds":   1800,
	"minPodAgeSeconds":  600,
	"holdTtlSeconds":    600,
	"maxPodMoves":       8,
	"maxGangMoves":      2,
	"maxMovesPerGroup":  2,
	"maxVictimPriority": -1,
}

// CapacityUpgradeKillSwitchEnv disables the strategy entirely when set to
// "true" on the scheduler process. Moves already in flight still finish or
// expire; only new moves stop.
const CapacityUpgradeKillSwitchEnv = "EXA_CAPACITY_UPGRADE_DISABLED"

// CapacityUpgradeLastAnnotation is the PodGroup's cooldown clock: the
// RFC3339 time of its last move by this strategy.
const CapacityUpgradeLastAnnotation = "exa.ai/capacity-upgrade-last"

type capacityUpgradeConf struct {
	// DryRun logs the moves a pass would start without starting them.
	DryRun            bool    `mapstructure:"dryRun"`
	GpuResource       string  `mapstructure:"gpuResource"`
	GpuDraDeviceClass *string `mapstructure:"gpuDraDeviceClass"`
	// NodeLabelKey, Order and UnlabeledRank define the capacity rank exactly
	// as in the capacitycost plugin; keep them identical in the scheduler
	// configuration so placement and migration agree on what is cheaper.
	NodeLabelKey  string `mapstructure:"nodeLabelKey"`
	Order         string `mapstructure:"order"`
	UnlabeledRank int    `mapstructure:"unlabeledRank"`
	// ZoneLabel groups target nodes so a gang is only placed inside a
	// single zone.
	ZoneLabel string `mapstructure:"zoneLabel"`
	// OptOutLabel excludes a pod (and thereby its whole PodGroup) when set
	// to "false".
	OptOutLabel string `mapstructure:"optOutLabel"`
	// ProtectedLabel marks pods whose karpenter.sh/do-not-disrupt
	// annotation is lifecycle protection against node disruption managed
	// by the gang's owner, not an opt-out from scheduler-driven moves.
	// Any other pod carrying do-not-disrupt is never moved or evicted.
	ProtectedLabel string `mapstructure:"protectedLabel"`
	// IdentityLabels identify a workload across restarts: a successor
	// carrying the mover's values may claim its hold. Alternatives are
	// separated by ";", each a comma-separated label set; a pod is identified
	// by the first set it carries in full, so a run-level name that survives
	// a relaunch under a new execution takes precedence over the execution
	// id, which only survives an in-place retry. Pods carrying none are
	// identified by their controller owner.
	IdentityLabels string `mapstructure:"identityLabels"`
	// CooldownSeconds holds a PodGroup after a move so a job that bounces
	// between tiers is not moved again immediately. In a PodGroup of
	// independent replicas it holds the group only after a move that did not
	// complete: a replica's successor claiming its hold lifts the clock.
	CooldownSeconds int `mapstructure:"cooldownSeconds"`
	// MinPodAgeSeconds keeps freshly started pods in place: a pod younger
	// than this has done too little work to be worth restarting.
	MinPodAgeSeconds int `mapstructure:"minPodAgeSeconds"`
	// HoldTTLSeconds bounds each phase of a move; a move that does not
	// progress within it is released.
	HoldTTLSeconds int `mapstructure:"holdTtlSeconds"`
	// MaxPodMoves caps single-pod movers per pass.
	MaxPodMoves int `mapstructure:"maxPodMoves"`
	// MaxGangMoves caps gang moves started per pass.
	MaxGangMoves int `mapstructure:"maxGangMoves"`
	// MaxMovesPerGroup caps how often a workload (a PodGroup and the
	// PodGroups that succeed it) is restarted by this strategy. A PodGroup
	// of independent replicas gets the cap once per live replica, so each
	// replica is, on average, restarted no more often than a single pod.
	MaxMovesPerGroup int `mapstructure:"maxMovesPerGroup"`
	// MaxVictimPriority is the highest pod priority still movable; pods
	// without an explicit priority count as 0.
	MaxVictimPriority int32 `mapstructure:"maxVictimPriority"`
	// MaxDisplacedPriority, when set, lets a move make room for itself:
	// running GPU pods on a target node at or below this priority count as
	// claimable capacity next to the node's idle GPUs, and the move evicts
	// the ones its placement relies on. Pods at or below it still move, but
	// only into idle GPUs: their moves never displace anything, so a
	// displaced pod cannot set off a move that displaces another. Unset (the
	// default), a move only ever takes idle GPUs and restarts nothing but
	// the mover.
	MaxDisplacedPriority *int32 `mapstructure:"maxDisplacedPriority"`
	// MaxEvictionCostGpuSeconds, when set, skips a move whose eviction cost (the
	// mover's gang plus every job it displaces) exceeds it, and evicts the
	// cheapest displaced pods first (see evictionCostGate). Unset (0), moves
	// are planned and carried out as without it.
	MaxEvictionCostGpuSeconds float64          `mapstructure:"maxEvictionCostGpuSeconds"`
	EvictionCost              evictionCostGate `mapstructure:",squash"`
}

// displaces reports whether pods of the given priority are room to be made
// on a target node rather than workloads to move.
func (c *capacityUpgradeConf) displaces(priority int32) bool {
	return c.MaxDisplacedPriority != nil && priority <= *c.MaxDisplacedPriority
}

// shielded reports whether the strategy must leave the pod where it is: it
// opted out, has no controller to recreate it, or is disruption-protected
// by anything other than its owner's lifecycle protection.
func (c *capacityUpgradeConf) shielded(pod *v1.Pod) bool {
	if pod.Labels[c.OptOutLabel] == "false" || metav1.GetControllerOf(pod) == nil {
		return true
	}
	return pod.Annotations[doNotDisruptAnnotation] == "true" && pod.Labels[c.ProtectedLabel] != "true"
}

func newCapacityUpgradeConf() *capacityUpgradeConf {
	conf := &capacityUpgradeConf{EvictionCost: newEvictionCostGate()}
	_ = mapstructure.Decode(DefaultCapacityUpgradeConf, conf)
	return conf
}

func (c *capacityUpgradeConf) gpuDraDeviceClass() string {
	return resolveGpuDraDeviceClass(v1.ResourceName(c.GpuResource), c.GpuDraDeviceClass)
}

func (c *capacityUpgradeConf) parse(configs map[string]interface{}) {
	if len(configs) == 0 {
		return
	}
	if err := mapstructure.Decode(configs, c); err != nil {
		klog.Errorf("capacityUpgrade: bad strategy params, keeping defaults: %v", err)
		*c = *newCapacityUpgradeConf()
	}
}

func (c *capacityUpgradeConf) ranker() *capacitycost.Ranker {
	return capacitycost.NewRanker(c.NodeLabelKey, c.Order, c.UnlabeledRank)
}

func (c *capacityUpgradeConf) identityLabels() [][]string {
	return parseIdentitySets(c.IdentityLabels)
}

// movesLimit is how many moves the candidate's PodGroup may go through, 0
// for no limit: MaxMovesPerGroup, once per live replica for independent
// replicas.
func (c *capacityUpgradeConf) movesLimit(cand capacityUpgradeCandidate) int {
	if c.MaxMovesPerGroup <= 0 {
		return 0
	}
	if cand.replica {
		return c.MaxMovesPerGroup * cand.replicas
	}
	return c.MaxMovesPerGroup
}

// loadCapacityUpgradeConf builds the strategy configuration from the
// registered parameters.
func loadCapacityUpgradeConf() *capacityUpgradeConf {
	conf := newCapacityUpgradeConf()
	if params, ok := RegisteredStrategyConfigs[CapacityUpgradeStrategy].(map[string]interface{}); ok {
		conf.parse(params)
	}
	return conf
}

// capacityUpgradePlan is one PodGroup's planned move.
type capacityUpgradePlan struct {
	job     *api.JobInfo
	members []*api.TaskInfo
	// gang is true when the members must restart together.
	gang bool
	// replica is true when the mover is one of several independent pods
	// sharing its PodGroup.
	replica bool
	// target and from are the capacity types the move goes to and from.
	target, from string
	zone         string
	// nodes maps each target node to the GPU count placed on it.
	nodes map[string]float64
	// scalarNodes maps each target node to the scalar GPU count placed on it
	// (independent of any configured DRA DeviceClass pairing).
	scalarNodes map[string]float64
	// draNodes maps each target node to the explicit DRA DeviceClass counts
	// placed on it (empty when no explicit DRA claims are placed).
	draNodes map[string]map[string]int64
	// gpus is the group's total GPU count.
	gpus float64
	// displaced maps each target node to the pods running there that the
	// placement relies on evicting.
	displaced map[string][]*api.TaskInfo
	priority  int32
	identity  map[string]string
	// moves is the mover's move count including this move.
	moves int
	at    time.Time
}

// displacedCount is the number of pods the move evicts to make room.
func (p capacityUpgradePlan) displacedCount() int {
	total := 0
	for _, pods := range p.displaced {
		total += len(pods)
	}
	return total
}

func (p capacityUpgradePlan) kind() string {
	if p.gang {
		return "gang"
	}
	return "pod"
}

func (p capacityUpgradePlan) nodeNames() []string {
	names := make([]string, 0, len(p.nodes))
	for name := range p.nodes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// observe records the plan in the strategy's Prometheus counters.
func (p capacityUpgradePlan) observe(mode string) {
	capacityUpgradeMoves.WithLabelValues(p.target, p.kind(), mode).Inc()
	capacityUpgradePods.WithLabelValues(p.target, p.kind(), mode).Add(float64(len(p.members)))
	capacityUpgradeGpus.WithLabelValues(p.target, p.kind(), mode).Add(p.gpus)
}

// capacityUpgradePredicate evaluates a member against a target node; gang
// tells the caller whether peer affinity must be relaxed.
type capacityUpgradePredicate func(task *api.TaskInfo, node *api.NodeInfo, gang bool) error

// sessionPredicate is the planner's fit check: each member is probed as a
// fresh, unbound copy of itself through the session's PrePredicate and
// Predicate chains, with the probe marked so the hold predicates let it
// through (the ledger accounts for holds).
//
// Resource fit is the caller's: the planner counts idle GPUs and the pods it
// would displace, the demand guard the victims preempt would evict. A
// device-plugin node passes the predicates whatever its GPUs hold, so a DRA
// node short only of devices (KEP-5004) passes too, rather than failing for
// devices that the displaced pods or the victims hold. Predicate plugins
// after predicates in the tier order are then not consulted for that node.
func sessionPredicate() capacityUpgradePredicate {
	probes := make(map[types.UID]*api.TaskInfo)
	preFailed := make(map[types.UID]error)
	return func(task *api.TaskInfo, node *api.NodeInfo, gang bool) error {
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
			if probe.Pod.Annotations == nil {
				probe.Pod.Annotations = map[string]string{}
			}
			probe.Pod.Annotations[capacityUpgradeProbeAnnotation] = "true"
			if gang {
				// Gang peers currently pin each other to the source zone
				// through pod affinity; the planner enforces a single
				// target zone itself, so the peer terms must not veto.
				if probe.Pod.Spec.Affinity != nil {
					probe.Pod.Spec.Affinity.PodAffinity = nil
					probe.Pod.Spec.Affinity.PodAntiAffinity = nil
				}
			}
			if err := Session.PrePredicateFn(probe); err != nil {
				preFailed[uid] = err
				return err
			}
			probes[uid] = probe
		}
		if err := Session.PredicateFn(probe, node); err != nil && !predicates.IsDRAExtendedResourceShortage(err) {
			return err
		}
		return nil
	}
}

// sessionCapacityUpgrade is the session's single view of the moves in
// flight. The hold/drain predicate, the hold preference, move maintenance
// and planning all read and update the same index, so a hold released or
// written earlier in the session is honoured by everything that runs after.
var sessionCapacityUpgrade *capacityUpgradeIndex

// capacityUpgradeSessionIndex returns the session's index, decoding the
// node annotations on first use.
func capacityUpgradeSessionIndex() *capacityUpgradeIndex {
	if sessionCapacityUpgrade == nil {
		sessionCapacityUpgrade = indexCapacityUpgrade(Session.Nodes)
	}
	return sessionCapacityUpgrade
}

// victimsFnForCapacityUpgradeMoves advances the moves in flight; it runs in
// every session so a move progresses as soon as the cluster lets it.
var victimsFnForCapacityUpgradeMoves = func(tasks []*api.TaskInfo) []*api.TaskInfo {
	if Session == nil {
		return nil
	}
	conf := loadCapacityUpgradeConf()
	idx := capacityUpgradeSessionIndex()
	if len(idx.moves) == 0 && len(idx.malformed) == 0 && len(idx.drains) == 0 {
		return nil
	}
	steps := advanceCapacityUpgradeMoves(idx, Session.Nodes, Session.Jobs, conf, time.Now(), sessionPredicate())
	victims := applyMoveSteps(steps, sessionStore{})
	recordShuffleEvictions(CapacityUpgradeStrategy, conf.EvictionCost.bookWithDRA(Session.Jobs, v1.ResourceName(conf.GpuResource), conf.gpuDraDeviceClass(), time.Now()), victims)
	return victims
}

// victimsFnForCapacityUpgrade plans and starts new moves; it runs on the
// rescheduling interval. It evicts nothing itself: a started move is a hold
// on target GPUs, and victimsFnForCapacityUpgradeMoves evicts the pods the
// hold displaces and then, once the hold and its source drains are durable,
// the mover.
var victimsFnForCapacityUpgrade = func(tasks []*api.TaskInfo) []*api.TaskInfo {
	if Session == nil {
		return nil
	}
	if os.Getenv(CapacityUpgradeKillSwitchEnv) == "true" {
		klog.V(2).Infof("capacityUpgrade: disabled via %s", CapacityUpgradeKillSwitchEnv)
		return nil
	}
	conf := loadCapacityUpgradeConf()
	capacityUpgradePasses.Inc()

	running := make(map[types.UID]*api.TaskInfo, len(tasks))
	for _, task := range tasks {
		if task.Pod != nil {
			running[task.Pod.UID] = task
		}
	}

	idx := capacityUpgradeSessionIndex()
	predicate := sessionPredicate()
	plans := planCapacityUpgrades(Session.Nodes, Session.Jobs, running, conf, idx, time.Now(), predicate, sessionDemandWithDRA(v1.ResourceName(conf.GpuResource), conf.gpuDraDeviceClass(), predicate))

	for _, plan := range plans {
		pg := plan.job.PodGroup
		if conf.DryRun {
			klog.V(2).Infof("capacityUpgrade[dry-run]: would move %s %s/%s (%d pods, %v GPUs) %s -> %s on %v, displacing %d pods",
				plan.kind(), pg.Namespace, pg.Name, len(plan.members), plan.gpus,
				plan.from, plan.target, plan.nodeNames(), plan.displacedCount())
			plan.observe("dry_run")
			continue
		}
		if err := startCapacityUpgradeMove(plan, idx, conf, sessionStore{}); err != nil {
			klog.Errorf("capacityUpgrade: not moving %s %s/%s: %v", plan.kind(), pg.Namespace, pg.Name, err)
			continue
		}
		klog.V(2).Infof("capacityUpgrade: holding %v for %s %s/%s (%d pods, %v GPUs) %s -> %s, displacing %d pods",
			plan.nodeNames(), plan.kind(), pg.Namespace, pg.Name, len(plan.members), plan.gpus,
			plan.from, plan.target, plan.displacedCount())
		plan.observe("held")
	}
	return nil
}

// startCapacityUpgradeMove makes the move durable: it writes a hold
// fragment onto every target node, naming the pods the move displaces
// there, then stamps the mover's cooldown and budget. A write failure rolls
// back the fragments already written; a
// fragment that cannot be rolled back is a durable hold like any other, so
// maintenance carries it on (the hold itself records the move count the
// successor inherits) or expires it. The index is updated so later plans in
// the pass see the new holds.
func startCapacityUpgradeMove(plan capacityUpgradePlan, idx *capacityUpgradeIndex, conf *capacityUpgradeConf, store capacityUpgradeStore) error {
	pg := plan.job.PodGroup
	at := plan.at.UTC().Format(time.RFC3339)
	group := pg.Namespace + "/" + pg.Name
	id := moveID(group, plan.at)
	movers := make([]string, 0, len(plan.members))
	for _, member := range plan.members {
		movers = append(movers, string(member.Pod.UID))
	}
	names := plan.nodeNames()
	until := plan.at.Add(time.Duration(conf.HoldTTLSeconds) * time.Second).UTC().Format(time.RFC3339)
	fragment := func(name string) capacityHold {
		var displaced []string
		for _, pod := range plan.displaced[name] {
			displaced = append(displaced, string(pod.Pod.UID))
		}
		var draCounts map[string]int64
		var scalarGpus *float64
		if len(plan.draNodes[name]) > 0 {
			draCounts = cloneDRAIdle(plan.draNodes[name])
			v := plan.scalarNodes[name]
			scalarGpus = &v
		}
		return capacityHold{
			Move: id, Group: group, Nodes: names, Movers: movers, Displaced: displaced, Identity: plan.identity,
			Gpus: plan.nodes[name], ScalarGpus: scalarGpus, DRACounts: draCounts, Priority: plan.priority, Moves: plan.moves, Replica: plan.replica,
			Target: plan.target, From: plan.from, Until: until,
		}
	}
	written := make([]string, 0, len(names))
	rollback := func() {
		for _, done := range written {
			if rerr := store.writeNode(done, nodeState{holds: idx.holds[done], drains: idx.drains[done]}); rerr != nil {
				klog.Errorf("capacityUpgrade: roll back hold on %s for %s: %v", done, id, rerr)
			}
		}
	}
	for _, name := range names {
		holds := append(append([]capacityHold{}, idx.holds[name]...), fragment(name))
		if err := store.writeNode(name, nodeState{holds: holds, drains: idx.drains[name]}); err != nil {
			capacityUpgradeStampFailures.WithLabelValues("hold").Inc()
			rollback()
			return fmt.Errorf("hold %s on %s (at %s): %w", id, name, at, err)
		}
		written = append(written, name)
	}
	if err := stampCapacityUpgradeMover(plan, store); err != nil {
		capacityUpgradeStampFailures.WithLabelValues("mover").Inc()
		rollback()
		return fmt.Errorf("stamp mover for %s: %w", id, err)
	}
	for _, name := range names {
		idx.addHold(name, fragment(name))
	}
	return nil
}

// stampCapacityUpgradeMover records the cooldown clock and move count on the
// mover's PodGroup, and for a single pod spends the shared repack eviction
// cap so gpuFragmentation does not move the replacement again in the same
// window. A replica's PodGroup has no such cap: gpuFragmentation holds
// young replicas by their age instead.
func stampCapacityUpgradeMover(plan capacityUpgradePlan, store capacityUpgradeStore) error {
	pg := plan.job.PodGroup
	return store.stampGroup(groupStamp{
		namespace: pg.Namespace, name: pg.Name,
		last: plan.at.UTC().Format(time.RFC3339), moves: plan.moves,
		repack: !plan.gang && !plan.replica,
	})
}

// planCapacityUpgrades returns the moves a pass would start, highest-priority
// then oldest PodGroup first, until the per-pass budgets are spent. For each
// candidate PodGroup, target tiers are tried cheapest first and the first
// tier that fits the whole group (within one zone, for gangs) wins. Fit is
// simulated first-fit-decreasing over a ledger shared by every plan in the
// pass and seeded with the holds in flight, so two plans cannot claim the
// same capacity or count on displacing the same pod. Target nodes that
// pending demand would reclaim from the group are passed over (demand may
// be nil).
func planCapacityUpgrades(
	nodes map[string]*api.NodeInfo,
	jobs map[api.JobID]*api.JobInfo,
	running map[types.UID]*api.TaskInfo,
	conf *capacityUpgradeConf,
	idx *capacityUpgradeIndex,
	now time.Time,
	predicate capacityUpgradePredicate,
	demand pendingDemand,
) []capacityUpgradePlan {
	gpu := v1.ResourceName(conf.GpuResource)
	draClass := conf.gpuDraDeviceClass()
	ranker := conf.ranker()
	if ranker.MaxRank() <= 0 {
		return nil
	}

	// Target nodes per rank, restricted to labelled GPU nodes.
	byRank := make(map[int][]*api.NodeInfo)
	for _, node := range nodes {
		if node.Node == nil || node.EffectiveResourceAccounting(gpu, draClass).Allocatable <= 0 {
			continue
		}
		if _, labelled := node.Node.Labels[conf.NodeLabelKey]; !labelled {
			continue
		}
		rank := ranker.Rank(node)
		byRank[rank] = append(byRank[rank], node)
	}
	for _, members := range byRank {
		sort.Slice(members, func(i, j int) bool { return members[i].Name < members[j].Name })
	}

	candidates := make([]capacityUpgradeCandidate, 0)
	for _, job := range jobs {
		cand, ok := capacityUpgradeCandidateFor(job, nodes, running, conf, ranker, gpu, idx, now)
		if ok {
			candidates = append(candidates, cand)
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].priority != candidates[j].priority {
			return candidates[i].priority > candidates[j].priority
		}
		if !candidates[i].started.Equal(candidates[j].started) {
			return candidates[i].started.Before(candidates[j].started)
		}
		return candidates[i].job.UID < candidates[j].job.UID
	})

	ledger := newUpgradeLedger(nodes, running, conf, idx, gpu, draClass)
	book := conf.EvictionCost.bookWithDRA(jobs, gpu, draClass, now)
	if conf.EvictionCost.orders(conf.MaxEvictionCostGpuSeconds) {
		ledger.cost = book.Cost
	}
	plans := make([]capacityUpgradePlan, 0)
	pods, gangs := 0, 0
	for _, cand := range candidates {
		if cand.gang && conf.MaxGangMoves > 0 && gangs >= conf.MaxGangMoves {
			continue
		}
		if !cand.gang && conf.MaxPodMoves > 0 && pods+len(cand.members) > conf.MaxPodMoves {
			continue
		}
		if ledger.anyTaken(cand.members) {
			// An earlier plan in the pass counts on displacing a member.
			continue
		}
		var placement *capacityUpgradePlacement
		targetRank := 0
		guard := newDemandGuard(demand, cand)
		// overCap: a placement was found whose eviction cost is over the
		// cap. Live, the next tier is tried, since another placement may
		// displace less; dry run keeps the first placement.
		overCap := false
		// firstOver and firstOverCost are the first placement found over the
		// cap, logged once the move is decided.
		var firstOver *capacityUpgradePlacement
		var firstOverCost price
		for rank := 0; rank < cand.maxRank; rank++ {
			targets := byRank[rank]
			if len(targets) == 0 {
				continue
			}
			placement = simulateUpgrade(targets, cand, conf, gpu, draClass, ledger, predicate, guard)
			if placement == nil {
				continue
			}
			if cost := conf.EvictionCost.movePrice(book, cand.members, placement.displaced); conf.EvictionCost.over(conf.MaxEvictionCostGpuSeconds, cost.gated) {
				if firstOver == nil {
					firstOver, firstOverCost = placement, cost
				}
				overCap = true
				if !conf.EvictionCost.DryRun {
					placement = nil
					continue
				}
			}
			targetRank = rank
			break
		}
		if overCap && (placement == nil || conf.EvictionCost.DryRun) {
			conf.EvictionCost.count(capacityUpgradeSkipped)
		}
		if firstOver != nil {
			over, final, cand := firstOver, placement, cand
			conf.EvictionCost.log(capDecision{
				strategy: CapacityUpgradeStrategy, unit: "gpu_seconds",
				price: firstOverCost, limit: conf.MaxEvictionCostGpuSeconds, book: book,
				describe: func() (string, string, string, []*api.TaskInfo) {
					target, displaced := moveTargets(over, nodes, conf.NodeLabelKey)
					outcome := "skipped"
					switch final {
					case nil:
					case over:
						outcome = "moved"
					default:
						movedTo, _ := moveTargets(final, nodes, conf.NodeLabelKey)
						outcome = "moved_to=" + movedTo
					}
					return "mover=" + moverName(book, cand.job, cand.members), target, outcome, displaced
				},
			})
		}
		if placement == nil {
			if guard != nil && guard.skipped > 0 {
				klog.V(3).Infof("capacityUpgrade: %s/%s not moved: %d target node(s) spoken for by pending work",
					cand.job.Namespace, cand.job.Name, guard.skipped)
			}
			continue
		}
		ledger.commit(placement, cand.members)
		plan := capacityUpgradePlan{
			job:         cand.job,
			members:     cand.members,
			gang:        cand.gang,
			replica:     cand.replica,
			target:      nodes[placement.nodeNames()[0]].Node.Labels[conf.NodeLabelKey],
			from:        cand.from,
			zone:        placement.zone,
			nodes:       placement.placed,
			scalarNodes: placement.placedScalar,
			draNodes:    placement.placedDRACounts,
			gpus:        cand.gpus / gpuMilli,
			displaced:   placement.displaced,
			priority:    cand.priority,
			identity:    cand.identity,
			moves:       cand.moves + 1,
			at:          now,
		}
		klog.V(4).Infof("capacityUpgrade: %s/%s fits rank %d", cand.job.Namespace, cand.job.Name, targetRank)
		plans = append(plans, plan)
		if cand.gang {
			gangs++
		} else {
			pods += len(cand.members)
		}
	}
	return plans
}

// capacityUpgradeCandidate is a PodGroup eligible for a move.
type capacityUpgradeCandidate struct {
	job     *api.JobInfo
	members []*api.TaskInfo
	gang    bool
	// replicas is the group's live GPU pod count; replica is true when
	// there are several and they are not a gang.
	replicas int
	replica  bool
	// idleOnly is true when a member is at or below the displaced priority
	// ceiling: the move may only take idle GPUs, never displace a pod.
	idleOnly bool
	// priority is the group's highest member priority.
	priority int32
	// started is the group's oldest member start time.
	started time.Time
	// maxRank is the most expensive rank a member runs on; targets must
	// rank strictly below it.
	maxRank int
	// from is the capacity type label of that most expensive node.
	from string
	// gpus is the group's total GPU request in scheduler units.
	gpus float64
	// identity is what the successor will be recognised by.
	identity map[string]string
	// moves is the group's move count so far.
	moves int
}

// capacityUpgradeCandidateFor decides whether a job may move and gathers
// what the planner needs. Every GPU member must be at or below the priority
// ceiling, controlled, not opted out and not disruption-protected (unless
// the protection is the owner's lifecycle protection). A mover must also be
// ready: running, old enough and not being evicted by a move in flight. A
// gang (minMember > 1) moves whole, so every GPU member must be ready; a
// PodGroup of independent pods moves its single most expensive, oldest
// ready member, so a sibling that is not ready (a pending replica, or the
// young successor of the group's last move) only drops out of the pick. At
// least one mover must run above the cheapest tier; the group's cooldown
// must have expired, its budget must remain, no move for it may be in
// flight and its movers must share an identity. A mover at or below the
// displaced priority ceiling makes the move idle-only.
func capacityUpgradeCandidateFor(
	job *api.JobInfo,
	nodes map[string]*api.NodeInfo,
	running map[types.UID]*api.TaskInfo,
	conf *capacityUpgradeConf,
	ranker *capacitycost.Ranker,
	gpu v1.ResourceName,
	idx *capacityUpgradeIndex,
	now time.Time,
) (capacityUpgradeCandidate, bool) {
	draClass := conf.gpuDraDeviceClass()
	cand := capacityUpgradeCandidate{job: job}
	if job.PodGroup == nil || len(job.Tasks) == 0 {
		return cand, false
	}
	if draClass != "" && hasUnknownLiveDRAClaim(job) {
		return cand, false
	}
	if idx.groups[job.PodGroup.Namespace+"/"+job.PodGroup.Name] {
		return cand, false
	}
	if !podGroupCooled(job.PodGroup, conf, now) {
		return cand, false
	}
	moves, ok := podGroupMoves(job.PodGroup)
	if !ok {
		return cand, false
	}
	cand.moves = moves
	cand.gang = job.PodGroup.Spec.MinMember > 1
	minAge := time.Duration(conf.MinPodAgeSeconds) * time.Second
	ranks := map[types.UID]int{}
	for _, task := range job.Tasks {
		if task.Pod == nil {
			return cand, false
		}
		if api.TaskMaxResourceRequest(task, gpu, draClass) <= 0 {
			// Non-GPU members (a launcher, a sidecar job) ride along with
			// the gang but neither gate nor size the move.
			continue
		}
		if task.Priority > conf.MaxVictimPriority || conf.shielded(task.Pod) || hasUnmovableDRAClaim(task) {
			return cand, false
		}
		sessionTask, isRunning := running[task.Pod.UID]
		started := podStartTime(task.Pod)
		node, onNode := nodes[task.NodeName]
		if !isRunning || sessionTask.Status != api.Running || idx.movers[task.Pod.UID] || idx.displaced[task.Pod.UID] ||
			started.IsZero() || now.Sub(started) < minAge || !onNode || node.Node == nil {
			if cand.gang {
				return cand, false
			}
			continue
		}
		rank := ranker.Rank(node)
		ranks[task.Pod.UID] = rank
		if rank > cand.maxRank {
			cand.maxRank = rank
			cand.from = node.Node.Labels[conf.NodeLabelKey]
		}
		if len(cand.members) == 0 {
			cand.priority = task.Priority
			cand.started = started
		} else {
			if task.Priority > cand.priority {
				cand.priority = task.Priority
			}
			if started.Before(cand.started) {
				cand.started = started
			}
		}
		cand.members = append(cand.members, sessionTask)
	}
	if len(cand.members) == 0 || cand.maxRank == 0 {
		return cand, false
	}
	cand.replicas = liveGpuTasksWithDRA(job, gpu, draClass)
	cand.replica = !cand.gang && cand.replicas > 1
	if limit := conf.movesLimit(cand); limit > 0 && cand.moves >= limit {
		return cand, false
	}
	sort.Slice(cand.members, func(i, j int) bool { return cand.members[i].Name < cand.members[j].Name })
	if !cand.gang && len(cand.members) > 1 {
		// Independent pods sharing a PodGroup: move one at a time, the
		// oldest of those on the most expensive tier.
		var pick *api.TaskInfo
		for _, member := range cand.members {
			if ranks[member.Pod.UID] != cand.maxRank {
				continue
			}
			if pick == nil || podStartTime(member.Pod).Before(podStartTime(pick.Pod)) {
				pick = member
			}
		}
		cand.members = []*api.TaskInfo{pick}
		cand.priority = pick.Priority
		cand.started = podStartTime(pick.Pod)
	}
	for _, member := range cand.members {
		cand.gpus += taskGpuWithDRA(member, gpu, draClass)
		if conf.displaces(member.Priority) {
			cand.idleOnly = true
		}
	}
	identity, ok := groupIdentity(cand.members, conf.identityLabels())
	if !ok {
		return cand, false
	}
	cand.identity = identity
	return cand, true
}

// podStartTime is the pod's start time, or zero when it has not started.
func podStartTime(pod *v1.Pod) time.Time {
	if pod.Status.StartTime != nil {
		return pod.Status.StartTime.Time
	}
	return time.Time{}
}

// podGroupCooled reports whether the PodGroup's cooldown clock permits a
// move. A missing clock is cooled; an unparseable or future one is not.
func podGroupCooled(pg *api.PodGroup, conf *capacityUpgradeConf, now time.Time) bool {
	raw, ok := pg.Annotations[CapacityUpgradeLastAnnotation]
	if !ok {
		return true
	}
	last, err := time.Parse(time.RFC3339, raw)
	if err != nil || last.After(now) {
		return false
	}
	return now.Sub(last) >= time.Duration(conf.CooldownSeconds)*time.Second
}

// upgradeLedger tracks, per target node, the GPU capacity still claimable in
// this pass: idle resources net of holds in flight and of what earlier plans
// in the pass already took, plus the displaceable pods no plan relies on
// yet. No other running pod is part of it.
type upgradeLedger struct {
	idle    map[string]*api.Resource
	draIdle map[string]map[string]int64
	// displaceable lists each node's pods a plan may evict to make room,
	// lowest priority then smallest first; empty unless the displaced
	// priority ceiling is set.
	displaceable map[string][]*api.TaskInfo
	// taken marks the displaceable pods an earlier plan in the pass relies
	// on evicting, so two plans cannot count on the same pod.
	taken map[types.UID]bool
	// cost, once the eviction-cost gate is in force, makes room with the
	// cheapest displaceable pods of a priority.
	cost func(*api.TaskInfo) float64
}

// newUpgradeLedger seeds the ledger from the session: each node's idle
// resources net of the GPUs held by moves in flight, and its displaceable
// pods.
func newUpgradeLedger(nodes map[string]*api.NodeInfo, running map[types.UID]*api.TaskInfo, conf *capacityUpgradeConf, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) *upgradeLedger {
	ledger := &upgradeLedger{
		idle:         make(map[string]*api.Resource, len(nodes)),
		draIdle:      make(map[string]map[string]int64, len(nodes)),
		displaceable: make(map[string][]*api.TaskInfo),
		taken:        make(map[types.UID]bool),
	}
	for _, node := range nodes {
		idle, dra := nodeIdleWithDRA(node)
		subtractHoldFromIdle(node, idle, dra, idx, gpu, draClass)
		ledger.idle[node.Name] = idle
		if len(dra) > 0 {
			ledger.draIdle[node.Name] = dra
		}
		if pods := displaceablePods(node, running, conf, idx, gpu, draClass); len(pods) > 0 {
			ledger.displaceable[node.Name] = pods
		}
	}
	return ledger
}

// displaceablePods returns the pods on node a plan may evict to make room,
// lowest priority first and smallest first within a priority: running GPU
// pods at or below the displaced priority ceiling that the strategy is not
// shielded from and that no move in flight counts on already (as a mover, as
// a successor on its held GPUs, or as a pod being displaced, whose GPUs are
// promised to that move's hold). The tasks returned are the session's (from
// running), never the node-local clones: Session.Evict reconciles the task
// it is handed against the node's copy, so handing it the copy itself
// corrupts the node's accounting.
func displaceablePods(node *api.NodeInfo, running map[types.UID]*api.TaskInfo, conf *capacityUpgradeConf, idx *capacityUpgradeIndex, gpu v1.ResourceName, draClass string) []*api.TaskInfo {
	if conf.MaxDisplacedPriority == nil {
		return nil
	}
	pods := make([]*api.TaskInfo, 0)
	for _, task := range node.Tasks {
		// A pod whose GPUs are all DRA devices a taint keeps every
		// extended resource request off frees nothing.
		if task.Pod == nil || !conf.displaces(task.Priority) || releasableGpuWithDRA(node, task, gpu, draClass) <= 0 || conf.shielded(task.Pod) {
			continue
		}
		uid := task.Pod.UID
		if idx.movers[uid] || idx.displaced[uid] || idx.claimant(node.Name, task) {
			continue
		}
		sessionTask, isRunning := running[uid]
		if !isRunning || sessionTask.Status != api.Running {
			continue
		}
		pods = append(pods, sessionTask)
	}
	sort.Slice(pods, func(i, j int) bool {
		if pods[i].Priority != pods[j].Priority {
			return pods[i].Priority < pods[j].Priority
		}
		if gi, gj := releasableGpuWithDRA(node, pods[i], gpu, draClass), releasableGpuWithDRA(node, pods[j], gpu, draClass); gi != gj {
			return gi < gj
		}
		return pods[i].Name < pods[j].Name
	})
	return pods
}

// commit records a plan: the target nodes lose the capacity the placement
// consumed, and the pods it displaces and its movers are spoken for, so no
// later plan in the pass displaces a mover or moves a displaced pod.
func (l *upgradeLedger) commit(placement *capacityUpgradePlacement, movers []*api.TaskInfo) {
	for node, idle := range placement.idle {
		l.idle[node] = idle
	}
	for node, dra := range placement.draIdle {
		l.draIdle[node] = dra
	}
	for _, pods := range placement.displaced {
		for _, pod := range pods {
			l.taken[pod.Pod.UID] = true
		}
	}
	for _, mover := range movers {
		l.taken[mover.Pod.UID] = true
	}
}

// anyTaken reports whether an earlier plan in the pass counts on one of the
// tasks.
func (l *upgradeLedger) anyTaken(tasks []*api.TaskInfo) bool {
	for _, task := range tasks {
		if l.taken[task.Pod.UID] {
			return true
		}
	}
	return false
}

// capacityUpgradePlacement is a proven placement of one group.
type capacityUpgradePlacement struct {
	// placed maps each target node to the GPU count placed on it.
	placed map[string]float64
	// placedScalar maps each target node to the scalar GPU count placed on it.
	placedScalar map[string]float64
	// placedDRACounts maps each target node to explicit DRA device counts
	// placed on it per DeviceClass.
	placedDRACounts map[string]map[string]int64
	zone            string
	// idle is the ledger's idle map for the touched nodes after placement.
	idle map[string]*api.Resource
	// draIdle is the ledger's per-DeviceClass idle map for touched nodes.
	draIdle map[string]map[string]int64
	// displaced maps each target node to the pods the placement relies on
	// evicting there.
	displaced map[string][]*api.TaskInfo
}

func (p *capacityUpgradePlacement) nodeNames() []string {
	names := make([]string, 0, len(p.placed))
	for name := range p.placed {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// simulateUpgrade proves the whole group fits on the target nodes today,
// placing members largest-first onto the node with the most idle capacity
// that passes predicates. Idle capacity on a node is its ledger idle plus the
// resources of the group's own members already running there (they restart,
// so their GPUs come free). A member that fits no node's idle capacity is
// placed where displacing the node's displaceable pods makes it fit, unless
// the group is idle-only; no other running pod is counted. Nodes the guard
// reports spoken for are skipped. For gangs, the target set is one zone at a
// time; the first zone that fits wins. Returns nil unless every member
// places.
func simulateUpgrade(
	targets []*api.NodeInfo,
	cand capacityUpgradeCandidate,
	conf *capacityUpgradeConf,
	gpu v1.ResourceName,
	draClass string,
	ledger *upgradeLedger,
	predicate capacityUpgradePredicate,
	guard *demandGuard,
) *capacityUpgradePlacement {
	zones := map[string][]*api.NodeInfo{}
	zoneNames := make([]string, 0)
	if cand.gang && conf.ZoneLabel != "" {
		for _, node := range targets {
			zone := node.Node.Labels[conf.ZoneLabel]
			if _, seen := zones[zone]; !seen {
				zoneNames = append(zoneNames, zone)
			}
			zones[zone] = append(zones[zone], node)
		}
		sort.Strings(zoneNames)
	} else {
		zones[""] = targets
		zoneNames = append(zoneNames, "")
	}

	ordered := make([]*api.TaskInfo, len(cand.members))
	copy(ordered, cand.members)
	sort.SliceStable(ordered, func(i, j int) bool {
		return taskGpuWithDRA(ordered[i], gpu, draClass) > taskGpuWithDRA(ordered[j], gpu, draClass)
	})

	for _, zone := range zoneNames {
		placement := simulateUpgradeInZone(zones[zone], ordered, cand, gpu, draClass, ledger, predicate, guard)
		if placement != nil {
			placement.zone = zone
			return placement
		}
	}
	return nil
}

// upgradeTarget is a target node's claimable capacity during one
// simulation.
type upgradeTarget struct {
	node *api.NodeInfo
	// idle is what this group may claim without evicting anyone further:
	// the ledger's idle plus the GPUs of its own members running here and
	// of the pods it already displaces.
	idle    *api.Resource
	draIdle map[string]int64
	// queue holds the node's displaceable pods nothing relies on yet, in
	// the ledger's order.
	queue []*api.TaskInfo
	// displaced are the pods this group's placement relies on evicting.
	displaced []*api.TaskInfo
	// ledger is the ledger's idle for the node, which only this group's
	// placements reduce; later plans in the pass never count on GPUs the
	// mover has yet to release.
	ledger          *api.Resource
	draLedger       map[string]int64
	placed          float64
	placedScalar    float64
	placedDRACounts map[string]int64
	// cost is the ledger's; see upgradeLedger.
	cost func(*api.TaskInfo) float64
}

func (t *upgradeTarget) idleGpu(gpu v1.ResourceName, draClass string) float64 {
	total := t.idle.Get(gpu)
	if draClass != "" {
		if ext, ok := t.node.DRAExtendedResources[gpu]; !ok || ext.DeviceClass != draClass {
			total += float64(t.draIdle[draClass]) * gpuMilli
		}
	}
	return total
}

// subClamped subtracts rr from r dimension by dimension, flooring at zero:
// a placement onto a group's own releasing GPUs leaves the node no idle
// capacity for later plans, never a negative amount.
func subClamped(r, rr *api.Resource) {
	r.MilliCPU = max(r.MilliCPU-rr.MilliCPU, 0)
	r.Memory = max(r.Memory-rr.Memory, 0)
	for name, quantity := range rr.ScalarResources {
		r.SetScalar(name, max(r.Get(name)-quantity, 0))
	}
}

// makeRoom returns the queued pods to displace so that need fits the
// target, and the queue left without them; ok is false when need does not
// fit even with every queued pod gone. Pods go lowest priority first and,
// within a priority, the smallest one that covers the GPU shortfall on its
// own, else the largest, so as few pods and GPUs as possible are disturbed.
// With an eviction cost, only the pods of the priority that are cheapest per
// GPU of the shortfall they cover are candidates.
func (t *upgradeTarget) makeRoom(need *api.Resource, draNeed map[string]*api.DRAResource, gpu v1.ResourceName, draClass string) (displaced, rest []*api.TaskInfo, ok bool) {
	idle := t.idle.Clone()
	draIdle := cloneDRAIdle(t.draIdle)
	if draIdle == nil && len(draNeed) > 0 {
		draIdle = map[string]int64{}
	}
	rest = append(rest, t.queue...)
	for !resourcesFitNode(t.node, need, draNeed, idle, draIdle, gpu, draClass) {
		if len(rest) == 0 {
			return nil, nil, false
		}
		// Find the lowest priority level that contains at least one pod able
		// to reduce an unmet resource requirement; never evict a pod whose
		// freed resources cannot help any shortage (e.g. legacy GPU pods for
		// a DRA-only shortage on a non-aliased hybrid node).
		targetPrio := int32(0)
		haveHelpful := false
		haveGpuHelper := false
		for _, pod := range rest {
			if haveHelpful && pod.Priority != targetPrio {
				break
			}
			covered, totalShort := gpuShortfallCovered(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass)
			if !podHelpsUnmetNeed(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass, covered) {
				continue
			}
			if !haveHelpful {
				targetPrio = pod.Priority
				haveHelpful = true
			}
			if totalShort > 0 && covered > 0 {
				haveGpuHelper = true
			}
		}
		if !haveHelpful {
			return nil, nil, false
		}
		cheapest := math.Inf(1)
		if t.cost != nil {
			for _, pod := range rest {
				if pod.Priority < targetPrio {
					continue
				}
				if pod.Priority > targetPrio {
					break
				}
				covered, totalShort := gpuShortfallCovered(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass)
				if !podHelpsUnmetNeed(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass, covered) {
					continue
				}
				if haveGpuHelper && covered <= 0 {
					continue
				}
				cheapest = math.Min(cheapest, t.costForCovered(pod, covered, totalShort))
			}
		}
		pick := -1
		for i, pod := range rest {
			if pod.Priority < targetPrio {
				continue
			}
			if pod.Priority > targetPrio {
				break
			}
			covered, totalShort := gpuShortfallCovered(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass)
			if !podHelpsUnmetNeed(t.node, pod, need, draNeed, idle, draIdle, gpu, draClass, covered) {
				continue
			}
			if haveGpuHelper && covered <= 0 {
				continue
			}
			if t.cost != nil && t.costForCovered(pod, covered, totalShort) > cheapest {
				continue
			}
			pick = i
			if totalShort > 0 && covered >= totalShort {
				break
			}
		}
		if pick < 0 {
			return nil, nil, false
		}
		releaseIntoIdle(t.node, idle, draIdle, rest[pick], gpu, draClass)
		displaced = append(displaced, rest[pick])
		rest = append(rest[:pick], rest[pick+1:]...)
	}
	return displaced, rest, true
}

// gpuShortfallCovered computes the remaining GPU shortfall across the node's
// scalar and DRA GPU buckets (combined when KEP-5004 aliased, separate
// otherwise) and how much of that shortfall releasing pod actually covers.
func gpuShortfallCovered(
	node *api.NodeInfo,
	pod *api.TaskInfo,
	need *api.Resource,
	draNeed map[string]*api.DRAResource,
	idle *api.Resource,
	draIdle map[string]int64,
	gpu v1.ResourceName,
	draClass string,
) (covered, totalShortfall float64) {
	if isKEP5004Aliased(node, gpu, draClass) {
		jointNeed := need.Get(gpu) + float64(draReqCount(draNeed, draClass))*gpuMilli
		avail := min(idle.Get(gpu), float64(draIdle[draClass])*gpuMilli)
		totalShortfall = max(jointNeed-avail, 0)
		covered = min(releasableGpuWithDRA(node, pod, gpu, draClass), totalShortfall)
		return covered, totalShortfall
	}
	scalarShort := max(need.Get(gpu)-idle.Get(gpu), 0)
	var draShort float64
	if d := draReqCount(draNeed, draClass); d > draIdle[draClass] {
		draShort = float64(d-draIdle[draClass]) * gpuMilli
	}
	totalShortfall = scalarShort + draShort
	scalarUnusable := pod.Resreq.Get(gpu) - node.Releasable(pod).Get(gpu)
	scalarRel := max(taskGpuNeed(pod, gpu).Get(gpu)-scalarUnusable, 0)
	var draRel float64
	if draClass != "" {
		draRel = float64(node.EffectiveDRAReleasable(pod, draClass)) * gpuMilli
	}
	covered = min(scalarRel, scalarShort) + min(draRel, draShort)
	return covered, totalShortfall
}

// podHelpsUnmetNeed reports whether releasing pod reduces at least one unmet
// requirement in resourcesFitNode.
func podHelpsUnmetNeed(
	node *api.NodeInfo,
	pod *api.TaskInfo,
	need *api.Resource,
	draNeed map[string]*api.DRAResource,
	idle *api.Resource,
	draIdle map[string]int64,
	gpu v1.ResourceName,
	draClass string,
	gpuCovered float64,
) bool {
	if gpuCovered > 0 {
		return true
	}
	relScalar := node.Releasable(pod)
	if need.MilliCPU > idle.MilliCPU && relScalar.MilliCPU > 0 {
		return true
	}
	if need.Memory > idle.Memory && relScalar.Memory > 0 {
		return true
	}
	for r, reqQty := range need.ScalarResources {
		if r == gpu {
			continue
		}
		if reqQty > idle.Get(r) && relScalar.Get(r) > 0 {
			return true
		}
	}
	for class, req := range draNeed {
		if req == nil || req.Count <= 0 || draIdle[class] >= req.Count {
			continue
		}
		if node.EffectiveDRAReleasable(pod, class) > 0 {
			return true
		}
		for res, ext := range node.DRAExtendedResources {
			if ext.DeviceClass == class && relScalar.Get(res) > 0 {
				return true
			}
		}
	}
	for res, ext := range node.DRAExtendedResources {
		if ext.DeviceClass == "" {
			continue
		}
		jointMilli := need.Get(res) + float64(draReqCount(draNeed, ext.DeviceClass))*gpuMilli
		if jointMilli <= 0 {
			continue
		}
		shortScalar := jointMilli > idle.Get(res)
		shortDRA := false
		if _, hasClass := node.DRADeviceClasses[ext.DeviceClass]; hasClass {
			shortDRA = int64(math.Ceil(jointMilli/gpuMilli)) > draIdle[ext.DeviceClass]
		}
		if shortScalar || shortDRA {
			if relScalar.Get(res) > 0 || node.EffectiveDRAReleasable(pod, ext.DeviceClass) > 0 {
				return true
			}
		}
	}
	return false
}

// costForCovered is the pod's eviction cost per GPU of the shortfall it
// actually covers: GPUs beyond the shortfall or in an unrelated pool buy
// nothing. With no GPU shortfall it costs its full price.
func (t *upgradeTarget) costForCovered(pod *api.TaskInfo, covered, shortfall float64) float64 {
	if shortfall <= 0 {
		return t.cost(pod)
	}
	if covered <= 0 {
		return math.Inf(1)
	}
	return t.cost(pod) / covered
}

func simulateUpgradeInZone(
	nodes []*api.NodeInfo,
	ordered []*api.TaskInfo,
	cand capacityUpgradeCandidate,
	gpu v1.ResourceName,
	draClass string,
	ledger *upgradeLedger,
	predicate capacityUpgradePredicate,
	guard *demandGuard,
) *capacityUpgradePlacement {
	if len(nodes) == 0 {
		return nil
	}
	targets := make([]*upgradeTarget, 0, len(nodes))
	for _, node := range nodes {
		if guard.spokenFor(node) {
			continue
		}
		idle := ledger.idle[node.Name].Clone()
		draIdle := cloneDRAIdle(ledger.draIdle[node.Name])
		for _, member := range cand.members {
			if member.NodeName == node.Name {
				if len(member.DRAResreq) > 0 && draIdle == nil {
					draIdle = map[string]int64{}
				}
				releaseIntoIdle(node, idle, draIdle, member, gpu, draClass)
			}
		}
		queue := make([]*api.TaskInfo, 0, len(ledger.displaceable[node.Name]))
		for _, pod := range ledger.displaceable[node.Name] {
			if !ledger.taken[pod.Pod.UID] {
				queue = append(queue, pod)
			}
		}
		targets = append(targets, &upgradeTarget{
			node:      node,
			idle:      idle,
			draIdle:   draIdle,
			queue:     queue,
			ledger:    ledger.idle[node.Name].Clone(),
			draLedger: cloneDRAIdle(ledger.draIdle[node.Name]),
			cost:      ledger.cost,
		})
	}

	for _, member := range ordered {
		need := taskGpuNeed(member, gpu)
		// Prefer nodes with the most idle GPUs so a gang spreads over as
		// few nodes as possible; ties go to name for determinism.
		sort.SliceStable(targets, func(i, j int) bool {
			ii, ij := targets[i].idleGpu(gpu, draClass), targets[j].idleGpu(gpu, draClass)
			if ii != ij {
				return ii > ij
			}
			return targets[i].node.Name < targets[j].node.Name
		})
		// place puts the member on the first target that takes it: within
		// idle capacity alone, or (displace) only where pods have to be
		// displaced for it. Idle capacity anywhere is tried first, so
		// nothing is displaced that did not have to be.
		place := func(displace bool) bool {
			for _, target := range targets {
				fits := resourcesFitNode(target.node, need, member.DRAResreq, target.idle, target.draIdle, gpu, draClass)
				if fits == displace {
					continue
				}
				displaced, rest := []*api.TaskInfo(nil), target.queue
				if displace {
					var ok bool
					if displaced, rest, ok = target.makeRoom(need, member.DRAResreq, gpu, draClass); !ok {
						continue
					}
				}
				if predicate != nil {
					if err := predicate(member, target.node, cand.gang); err != nil {
						continue
					}
				}
				for _, pod := range displaced {
					if len(pod.DRAResreq) > 0 && target.draIdle == nil {
						target.draIdle = map[string]int64{}
					}
					releaseIntoIdle(target.node, target.idle, target.draIdle, pod, gpu, draClass)
				}
				target.queue = rest
				target.displaced = append(target.displaced, displaced...)
				consumeFromIdle(target.node, target.idle, target.draIdle, need, member.DRAResreq, gpu, draClass)
				consumeFromIdleClamped(target.node, target.ledger, target.draLedger, need, member.DRAResreq, gpu, draClass)
				target.placed += taskGpuWithDRA(member, gpu, draClass) / gpuMilli
				target.placedScalar += need.Get(gpu) / gpuMilli
				for class, req := range member.DRAResreq {
					if req != nil && req.Count > 0 {
						if target.placedDRACounts == nil {
							target.placedDRACounts = map[string]int64{}
						}
						target.placedDRACounts[class] += req.Count
					}
				}
				// Persist secondary KEP-5004 scalar device demand (e.g. scalar
				// NICs served by a DeviceClass) in placedDRACounts so hold
				// coverage, displacement, and admission protect the aliased
				// physical pool identically for scalar and explicit DRA forms.
				for res, ext := range target.node.DRAExtendedResources {
					if res == gpu || ext.DeviceClass == "" {
						continue
					}
					if qty := need.Get(res); qty > 0 {
						if target.placedDRACounts == nil {
							target.placedDRACounts = map[string]int64{}
						}
						target.placedDRACounts[ext.DeviceClass] += int64(math.Ceil(qty / gpuMilli))
					}
				}
				return true
			}
			return false
		}
		if !place(false) && (cand.idleOnly || !place(true)) {
			return nil
		}
	}

	placement := &capacityUpgradePlacement{
		placed:          map[string]float64{},
		placedScalar:    map[string]float64{},
		placedDRACounts: map[string]map[string]int64{},
		idle:            make(map[string]*api.Resource),
		draIdle:         make(map[string]map[string]int64),
		displaced:       map[string][]*api.TaskInfo{},
	}
	for _, target := range targets {
		if target.placed <= 0 {
			continue
		}
		placement.placed[target.node.Name] = target.placed
		placement.placedScalar[target.node.Name] = target.placedScalar
		if len(target.placedDRACounts) > 0 {
			placement.placedDRACounts[target.node.Name] = target.placedDRACounts
		}
		placement.idle[target.node.Name] = target.ledger
		if len(target.draLedger) > 0 {
			placement.draIdle[target.node.Name] = target.draLedger
		}
		if len(target.displaced) > 0 {
			placement.displaced[target.node.Name] = target.displaced
		}
	}
	return placement
}
