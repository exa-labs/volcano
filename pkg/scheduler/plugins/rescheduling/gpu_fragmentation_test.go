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
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"volcano.sh/apis/pkg/apis/scheduling"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func apiResource(value string) *resource.Quantity {
	q := resource.MustParse(value)
	return &q
}

const testPool = "b200-pool"

func gpuNode(name string, allocatableGPUs int64, annotations map[string]string) *api.NodeInfo {
	node := util.BuildNode(name, v1.ResourceList{
		"cpu":            *apiResource("64"),
		"memory":         *apiResource("512Gi"),
		"nvidia.com/gpu": *apiResource(fmt.Sprintf("%d", allocatableGPUs)),
		"pods":           *apiResource("110"),
	}, map[string]string{"karpenter.sh/nodepool": testPool})
	node.Annotations = annotations
	return api.NewNodeInfo(node)
}

func gpuPod(name, nodeName string, gpus int64, labels, annotations map[string]string, controlled bool) *v1.Pod {
	pod := util.BuildPod("default", name, nodeName, v1.PodRunning, v1.ResourceList{
		"cpu":            *apiResource("4"),
		"memory":         *apiResource("16Gi"),
		"nvidia.com/gpu": *apiResource(fmt.Sprintf("%d", gpus)),
	}, "pg-"+name, labels, nil)
	for k, v := range annotations {
		pod.Annotations[k] = v
	}
	if controlled {
		controller := true
		pod.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "owner", UID: types.UID("owner-" + name), Controller: &controller,
		}}
	}
	priority := int32(-1)
	pod.Spec.Priority = &priority
	return pod
}

type fixture struct {
	nodes   map[string]*api.NodeInfo
	jobs    map[api.JobID]*api.JobInfo
	running map[types.UID]*api.TaskInfo
	// demand is the pending-demand guard capacityUpgrade plans with (nil:
	// no pending work is considered).
	demand pendingDemand
}

func newFixture(t *testing.T) *fixture {
	return &fixture{
		nodes:   map[string]*api.NodeInfo{},
		jobs:    map[api.JobID]*api.JobInfo{},
		running: map[types.UID]*api.TaskInfo{},
	}
}

func (f *fixture) addNode(node *api.NodeInfo) *api.NodeInfo {
	f.nodes[node.Name] = node
	return node
}

func (f *fixture) placePod(t *testing.T, node *api.NodeInfo, pod *v1.Pod, minMember int32, groupEvictions string) *api.TaskInfo {
	task := api.NewTaskInfo(pod)
	if err := node.AddTask(task); err != nil {
		t.Fatalf("AddTask(%s): %v", pod.Name, err)
	}
	job := api.NewJobInfo(task.Job, task)
	pg := &api.PodGroup{PodGroup: scheduling.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "pg-" + pod.Name, Namespace: pod.Namespace},
		Spec:       scheduling.PodGroupSpec{MinMember: minMember, Queue: "default"},
	}}
	if groupEvictions != "" {
		pg.Annotations = map[string]string{groupEvictionAnnotation: groupEvictions}
	}
	job.SetPodGroup(pg)
	f.jobs[task.Job] = job
	f.running[pod.UID] = task
	return task
}

// plannedMove is the per-victim flattening of the planner's drain sets,
// keeping assertions on individual moves straightforward.
type plannedMove struct {
	victim      *api.TaskInfo
	pool        string
	source      string
	destination string
}

// plan plans a pass's drains against the capacityUpgrade moves the nodes'
// annotations carry.
func (f *fixture) plan(conf *gpuFragmentationConf, predicate func(*api.TaskInfo, *api.NodeInfo) error) []plannedMove {
	return f.planWith(f.index(), conf, predicate)
}

// planWith plans a pass's drains against the given capacityUpgrade index.
func (f *fixture) planWith(idx *capacityUpgradeIndex, conf *gpuFragmentationConf, predicate func(*api.TaskInfo, *api.NodeInfo) error) []plannedMove {
	drains := planGpuFragmentationDrains(f.nodes, f.jobs, f.running, conf, idx, time.Now(), predicate)
	plans := make([]plannedMove, 0)
	for _, drain := range drains {
		for _, move := range drain.moves {
			plans = append(plans, plannedMove{
				victim:      move.victim,
				pool:        drain.pool,
				source:      drain.source,
				destination: move.destination,
			})
		}
	}
	return plans
}

func eligible() map[string]string {
	return map[string]string{"exa.ai/repack-eligible": "true"}
}

func optedOut() map[string]string {
	return map[string]string{"exa.ai/repack-eligible": "false"}
}

func TestPlanSelectsSoleEligiblePodWithFullerDestination(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 plan, got %d", len(plans))
	}
	if plans[0].source != "source" || plans[0].destination != "dest" || plans[0].victim.Name != "victim" {
		t.Fatalf("unexpected plan: %+v", plans[0])
	}
}

func TestPlanSelectsUnlabeledPodByDefault(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, nil, nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].victim.Name != "victim" {
		t.Fatalf("expected unlabeled pod to be eligible by default, got %+v", plans)
	}
}

func TestPlanSkipsOptedOutPod(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, optedOut(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans for opted-out pod, got %+v", plans)
	}
}

func TestPlanSkipsDoNotDisruptAndUncontrolled(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	source2 := f.addNode(gpuNode("source2", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("protected", "source", 1, eligible(),
		map[string]string{"karpenter.sh/do-not-disrupt": "true"}, true), 1, "")
	f.placePod(t, source2, gpuPod("bare", "source2", 1, eligible(), nil, false), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans, got %+v", plans)
	}
}

func TestPlanSkipsVictimAbovePriorityCeiling(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	victim := gpuPod("victim", "source", 1, eligible(), nil, true)
	zero := int32(0)
	victim.Spec.Priority = &zero
	f.placePod(t, source, victim, 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans for priority-0 victim, got %+v", plans)
	}

	nilPriority := gpuPod("victim", "source", 1, eligible(), nil, true)
	nilPriority.Spec.Priority = nil
	g := newFixture(t)
	source2 := g.addNode(gpuNode("source", 8, nil))
	dest2 := g.addNode(gpuNode("dest", 8, nil))
	g.placePod(t, source2, nilPriority, 1, "")
	g.placePod(t, dest2, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")
	if plans := g.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans for nil-priority (default 0) victim, got %+v", plans)
	}

	conf := newGpuFragmentationConf()
	conf.MaxVictimPriority = 0
	if plans := g.plan(conf, nil); len(plans) != 1 {
		t.Fatalf("expected 1 plan with raised ceiling, got %+v", plans)
	}
}

// The eviction path (Session.Evict -> JobInfo.UpdateTaskStatus) mutates the
// victim's status in place before NodeInfo.RemoveTask reads it back out of
// node.Tasks. Returning the node-local clone therefore flips the node copy to
// Releasing and RemoveTask subtracts from an empty ni.Releasing, panicking.
// The plan must carry the session-side task, never the node-local clone.
func TestPlanVictimIsSessionTaskAndEvictionAccountingHolds(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	sessionTask := f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 plan, got %d", len(plans))
	}
	victim := plans[0].victim
	if victim != sessionTask {
		t.Fatalf("plan victim must be the session-side task, got node-local clone")
	}
	for _, nodeCopy := range source.Tasks {
		if victim == nodeCopy {
			t.Fatalf("plan victim must not alias a node-local task copy")
		}
	}

	// Replay Session.Evict's node-side sequence and assert accounting survives.
	f.jobs[victim.Job].UpdateTaskStatus(victim, api.Releasing)
	source.UpdateTask(victim)
	if got := source.Releasing.Get("nvidia.com/gpu"); got != 1000 {
		t.Fatalf("expected 1 GPU releasing on source, got %v", got)
	}
}

func TestPlanSkipsMultiMemberGang(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 2, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans for minMember>1, got %+v", plans)
	}
}

// replicaPod builds a GPU pod in the PodGroup group shared with other
// replicas, started age ago.
func replicaPod(name, nodeName, group string, gpus int64, age time.Duration) *v1.Pod {
	pod := inGroup(gpuPod(name, nodeName, gpus, nil, nil, true), group)
	started := metav1.NewTime(time.Now().Add(-age))
	pod.Status.StartTime = &started
	return pod
}

// replicaSource is a node holding a single-pod workload and one replica of
// a 3-replica PodGroup with the given minMember and annotations, all
// replicas started age ago; dest has room for both of the node's pods, and
// the other replicas run on a full node.
func replicaSource(t *testing.T, minMember int32, annotations map[string]string, age time.Duration) *fixture {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.addNode(gpuNode("full", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")
	f.placeGroup(t, minMember, annotations,
		replicaPod("web-0", "source", "pg-web", 1, age),
		replicaPod("web-1", "full", "pg-web", 4, age),
		replicaPod("web-2", "full", "pg-web", 4, age))
	return f
}

// One replica of a PodGroup of independent replicas (a ReplicaSet's shared
// PodGroup) moves like a single-pod workload instead of pinning its node,
// and an eviction cap a single-pod rule spent on the shared group does not
// pin the group's replicas for its lifetime.
func TestPlanDrainsNodeHoldingAReplicaOfASharedPodGroup(t *testing.T) {
	for name, annotations := range map[string]map[string]string{
		"unstamped":   nil,
		"cap spent":   {groupEvictionAnnotation: "1"},
		"cap unspent": {groupEvictionAnnotation: "0"},
	} {
		t.Run(name, func(t *testing.T) {
			f := replicaSource(t, 1, annotations, 2*time.Hour)
			plans := f.plan(newGpuFragmentationConf(), nil)
			if len(plans) != 2 {
				t.Fatalf("expected source drained of both pods, got %+v", plans)
			}
			moved := map[string]bool{}
			for _, plan := range plans {
				if plan.source != "source" || plan.destination != "dest" {
					t.Fatalf("unexpected plan: %+v", plan)
				}
				moved[plan.victim.Name] = true
			}
			if !moved["victim"] || !moved["web-0"] {
				t.Fatalf("expected victim and web-0 moved, got %v", moved)
			}
			if plans[0].victim != f.running[plans[0].victim.Pod.UID] || plans[1].victim != f.running[plans[1].victim.Pod.UID] {
				t.Fatalf("plan victims must be the session tasks")
			}
		})
	}
}

// A replica younger than the cooldown is not moved: it may be the
// replacement an earlier drain created, and its node stays put until it has
// settled. A replica without a start time is treated as young.
func TestPlanHoldsYoungReplicaOfASharedPodGroup(t *testing.T) {
	conf := newGpuFragmentationConf()
	cooldown := time.Duration(conf.CooldownSeconds) * time.Second
	if plans := replicaSource(t, 1, nil, cooldown-time.Minute).plan(conf, nil); len(plans) != 0 {
		t.Fatalf("expected a young replica to pin its node, got %+v", plans)
	}
	if plans := replicaSource(t, 1, nil, cooldown+time.Minute).plan(conf, nil); len(plans) != 2 {
		t.Fatalf("expected a replica past the cooldown to move, got %+v", plans)
	}
	f := replicaSource(t, 1, nil, 2*time.Hour)
	for _, task := range f.jobs["default/pg-web"].Tasks {
		task.Pod.Status.StartTime = nil
	}
	if plans := f.plan(conf, nil); len(plans) != 0 {
		t.Fatalf("expected a replica without a start time to pin its node, got %+v", plans)
	}
}

// A gang (minMember > 1) never moves piecemeal, however many members it
// has.
func TestPlanSkipsMultiTaskGang(t *testing.T) {
	if plans := replicaSource(t, 2, nil, 2*time.Hour).plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans for a gang member, got %+v", plans)
	}
}

func TestPlanSkipsSpentEvictionCap(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "1")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans with spent cap, got %+v", plans)
	}
}

// A Job that runs its pods one after another keeps its finished pods in the
// scheduler cache next to the running one, as it keeps a pod that is
// terminating. Neither is a replica: the running pod is the PodGroup's only
// workload and keeps the single-pod eviction cap, which its eviction spends.
func TestPlanCapsAPodGroupWithOneLivePod(t *testing.T) {
	for name, gone := range map[string]func(pod *v1.Pod){
		"succeeded":   func(pod *v1.Pod) { pod.Status.Phase = v1.PodSucceeded },
		"failed":      func(pod *v1.Pod) { pod.Status.Phase = v1.PodFailed },
		"terminating": func(pod *v1.Pod) { pod.DeletionTimestamp = &metav1.Time{Time: time.Now()} },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			source := f.addNode(gpuNode("source", 8, nil))
			dest := f.addNode(gpuNode("dest", 8, nil))
			f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")
			job := f.placeGroup(t, 1, map[string]string{groupEvictionAnnotation: "1"},
				replicaPod("step-1", source.Name, "pg-serial", 1, 2*time.Hour))
			previous := replicaPod("step-0", "", "pg-serial", 1, 3*time.Hour)
			gone(previous)
			if task := f.registerTask(api.NewTaskInfo(previous), 1, nil).Tasks[api.TaskID(previous.UID)]; liveStatus(task.Status) {
				t.Fatalf("fixture: step-0 should be gone, has status %v", task.Status)
			}

			if independentReplicas(job, gpuRes) {
				t.Fatalf("expected one live pod not to make replicas")
			}
			if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
				t.Fatalf("expected the spent cap to hold step-1, got %+v", plans)
			}
			delete(job.PodGroup.Annotations, groupEvictionAnnotation)
			if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 1 || plans[0].victim.Name != "step-1" {
				t.Fatalf("expected step-1 movable once, got %+v", plans)
			}
		})
	}
}

// holdOn writes a capacityUpgrade hold of gpus GPUs onto node for a move of
// mover that displaces the given pods there.
func holdOn(node *api.NodeInfo, gpus float64, mover *api.TaskInfo, displaced ...*api.TaskInfo) {
	hold := capacityHold{
		Move: string(mover.Job) + "@t", Group: string(mover.Job), Nodes: []string{node.Name},
		Movers: []string{string(mover.Pod.UID)}, Identity: map[string]string{ownerIdentityKey: "owner-" + mover.Name},
		Gpus: gpus, Until: time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
	}
	for _, pod := range displaced {
		hold.Displaced = append(hold.Displaced, string(pod.Pod.UID))
	}
	if node.Node.Annotations == nil {
		node.Node.Annotations = map[string]string{}
	}
	node.Node.Annotations[CapacityUpgradeHoldsAnnotation] = mustJSON([]capacityHold{hold})
}

// A capacityUpgrade move in flight wins over a repack: its mover stays until
// the move evicts it, a pod it displaces leaves only for it, and the GPUs it
// holds are no drain's destination. Each case drains without the move.
func TestPlanLeavesCapacityUpgradeMovesAlone(t *testing.T) {
	for name, build := range map[string]func(f *fixture, inFlight bool){
		"mover": func(f *fixture, inFlight bool) {
			source := f.addNode(gpuNode("source", 8, nil))
			dest := f.addNode(gpuNode("dest", 8, nil))
			held := f.addNode(gpuNode("held", 8, nil))
			mover := f.placePod(t, source, gpuPod("mover", "source", 1, eligible(), nil, true), 1, "")
			f.placePod(t, dest, gpuPod("resident", "dest", 4, optedOut(), nil, true), 1, "")
			if inFlight {
				holdOn(held, 1, mover)
			}
		},
		"displaced": func(f *fixture, inFlight bool) {
			far := f.addNode(gpuNode("far", 8, nil))
			held := f.addNode(gpuNode("held", 8, nil))
			dest := f.addNode(gpuNode("dest", 8, nil))
			mover := f.placePod(t, far, gpuPod("mover", "far", 1, optedOut(), nil, true), 1, "")
			filler := f.placePod(t, held, gpuPod("filler", "held", 1, eligible(), nil, true), 1, "")
			f.placePod(t, dest, gpuPod("resident", "dest", 4, optedOut(), nil, true), 1, "")
			if inFlight {
				holdOn(held, 1, mover, filler)
			}
		},
		"held GPUs": func(f *fixture, inFlight bool) {
			far := f.addNode(gpuNode("far", 8, nil))
			source := f.addNode(gpuNode("source", 8, nil))
			dest := f.addNode(gpuNode("dest", 8, nil))
			mover := f.placePod(t, far, gpuPod("mover", "far", 1, optedOut(), nil, true), 1, "")
			f.placePod(t, source, gpuPod("other", "source", 2, eligible(), nil, true), 1, "")
			f.placePod(t, dest, gpuPod("resident", "dest", 6, optedOut(), nil, true), 1, "")
			if inFlight {
				holdOn(dest, 2, mover)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			free := newFixture(t)
			build(free, false)
			if plans := free.plan(newGpuFragmentationConf(), nil); len(plans) == 0 {
				t.Fatalf("fixture: expected a drain without the move")
			}
			f := newFixture(t)
			build(f, true)
			if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
				t.Fatalf("expected the move left alone, got %+v", plans)
			}
		})
	}
}

func TestPlanCooldownHoldsStampedSource(t *testing.T) {
	recent := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	for _, annotation := range []string{recent, future, "not-a-timestamp"} {
		f := newFixture(t)
		source := f.addNode(gpuNode("source", 8, map[string]string{lastEvictionAnnotation: annotation}))
		dest := f.addNode(gpuNode("dest", 8, nil))
		f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
		f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

		if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
			t.Fatalf("expected cooldown (%q) to hold source, got %+v", annotation, plans)
		}
	}
}

func TestPlanCooldownIsPerNodeNotPerPool(t *testing.T) {
	recent := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	f := newFixture(t)
	cooling := f.addNode(gpuNode("cooling", 8, map[string]string{lastEvictionAnnotation: recent}))
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, cooling, gpuPod("cooling-victim", "cooling", 1, eligible(), nil, true), 1, "")
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	// The cooling node's clock holds only that node: the untouched source
	// still drains, and the cooling node remains a valid destination.
	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "source" || plans[0].victim.Name != "victim" {
		t.Fatalf("expected the uncooled node to drain, got %+v", plans)
	}

	f.placePod(t, cooling, gpuPod("cooling-resident", "cooling", 4, nil, nil, true), 1, "")
	delete(f.nodes, "dest")
	plans = f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "source" || plans[0].destination != "cooling" {
		t.Fatalf("expected the cooling node to still receive, got %+v", plans)
	}
}

func TestPlanDrainsSeveralNodesPerPassWithinBudget(t *testing.T) {
	f := newFixture(t)
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, dest, gpuPod("resident", "dest", 4, nil, nil, true), 1, "")
	for _, name := range []string{"source-a", "source-b", "source-c"} {
		source := f.addNode(gpuNode(name, 8, nil))
		f.placePod(t, source, gpuPod(name+"-victim", name, 1, eligible(), nil, true), 1, "")
	}

	conf := newGpuFragmentationConf()
	plans := f.plan(conf, nil)
	if len(plans) != 3 {
		t.Fatalf("expected all three sources to drain in one pass, got %+v", plans)
	}
	for _, plan := range plans {
		if plan.destination != "dest" {
			t.Fatalf("expected every victim on dest, got %+v", plan)
		}
	}

	conf.MaxVictims = 2
	if plans := f.plan(conf, nil); len(plans) != 2 {
		t.Fatalf("expected maxVictims=2 to stop after two drains, got %+v", plans)
	}
}

func TestPlanLedgerPreventsDoubleBookingAcrossDrains(t *testing.T) {
	f := newFixture(t)
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, dest, gpuPod("resident", "dest", 5, nil, nil, true), 1, "")
	for _, name := range []string{"source-a", "source-b"} {
		source := f.addNode(gpuNode(name, 8, nil))
		f.placePod(t, source, gpuPod(name+"-victim", name, 2, eligible(), nil, true), 1, "")
	}

	// dest has 3 idle GPUs: room for one 2-GPU victim, not two.
	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "source-a" {
		t.Fatalf("expected exactly one drain onto dest's remaining capacity, got %+v", plans)
	}
}

func TestPlanDrainedSourceNeverReceivesInSamePass(t *testing.T) {
	f := newFixture(t)
	emptier := f.addNode(gpuNode("emptier", 8, nil))
	fuller := f.addNode(gpuNode("fuller", 8, nil))
	f.placePod(t, emptier, gpuPod("emptier-victim", "emptier", 1, eligible(), nil, true), 1, "")
	f.placePod(t, fuller, gpuPod("fuller-victim", "fuller", 2, eligible(), nil, true), 1, "")

	// emptier drains onto fuller. fuller is then a destination, so it must
	// not be drained in turn (which would bounce emptier's victim twice),
	// and emptier is drained, so it cannot receive fuller's victim.
	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "emptier" || plans[0].destination != "fuller" {
		t.Fatalf("expected a single emptier -> fuller drain, got %+v", plans)
	}
}

func TestPlanExpiredCooldownAllowsMove(t *testing.T) {
	old := time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339)
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, map[string]string{lastEvictionAnnotation: old}))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 1 {
		t.Fatalf("expected 1 plan after cooldown expiry, got %+v", plans)
	}
}

func TestPlanRequiresStrictlyFullerDestinationWithRoom(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	emptier := f.addNode(gpuNode("emptier", 8, nil))
	full := f.addNode(gpuNode("full", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 3, eligible(), nil, true), 1, "")
	f.placePod(t, emptier, gpuPod("small", "emptier", 1, optedOut(), nil, true), 1, "")
	f.placePod(t, full, gpuPod("big", "full", 7, optedOut(), nil, true), 1, "")

	// emptier is less full than source; full has only 1 free GPU for a 3-GPU victim.
	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no feasible destination, got %+v", plans)
	}
}

func TestPlanDrainsMultiPodNode(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim-a", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, source, gpuPod("victim-b", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 2 {
		t.Fatalf("expected 2 plans draining the node, got %+v", plans)
	}
	for _, plan := range plans {
		if plan.source != "source" || plan.destination != "dest" {
			t.Fatalf("unexpected plan: %+v", plan)
		}
	}
}

func TestPlanSkipsNodeWithImmovableGpuPod(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, source, gpuPod("pinned", "source", 1, optedOut(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans when a GPU pod on source is immovable, got %+v", plans)
	}
}

func TestPlanConsolidatesEquallyEmptyNodes(t *testing.T) {
	f := newFixture(t)
	nodeA := f.addNode(gpuNode("node-a", 4, nil))
	nodeB := f.addNode(gpuNode("node-b", 4, nil))
	f.placePod(t, nodeA, gpuPod("pod-a", "node-a", 1, eligible(), nil, true), 1, "")
	f.placePod(t, nodeB, gpuPod("pod-b", "node-b", 1, eligible(), nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 consolidation plan, got %+v", plans)
	}
	if plans[0].source != "node-a" || plans[0].destination != "node-b" || plans[0].victim.Name != "pod-a" {
		t.Fatalf("expected deterministic node-a -> node-b consolidation, got %+v", plans[0])
	}
}

func TestPlanEqualUsageTieBreaksTowardLowerPriorityVictims(t *testing.T) {
	f := newFixture(t)
	nodeA := f.addNode(gpuNode("node-a", 4, nil))
	nodeB := f.addNode(gpuNode("node-b", 4, nil))
	podA := gpuPod("pod-a", "node-a", 1, eligible(), nil, true)
	podB := gpuPod("pod-b", "node-b", 1, eligible(), nil, true)
	low := int32(-100)
	podB.Spec.Priority = &low
	f.placePod(t, nodeA, podA, 1, "")
	f.placePod(t, nodeB, podB, 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 plan, got %+v", plans)
	}
	if plans[0].source != "node-b" || plans[0].destination != "node-a" || plans[0].victim.Name != "pod-b" {
		t.Fatalf("expected the lower-priority workload (node-b) to move, got %+v", plans[0])
	}
}

func TestPlanSimulatedIdlePreventsDoubleBooking(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim-a", "source", 2, eligible(), nil, true), 1, "")
	f.placePod(t, source, gpuPod("victim-b", "source", 2, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 5, nil, nil, true), 1, "")

	// dest has 3 idle GPUs; both 2-GPU victims cannot fit, so no partial drain.
	if plans := f.plan(newGpuFragmentationConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no plans when the full set cannot place, got %+v", plans)
	}
}

func TestPlanNodeMoveSetIsAtomicUnderVictimBudget(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim-a", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, source, gpuPod("victim-b", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	conf := newGpuFragmentationConf()
	conf.MaxVictims = 1
	if plans := f.plan(conf, nil); len(plans) != 0 {
		t.Fatalf("expected no plans when the set exceeds the budget, got %+v", plans)
	}
}

func TestPlanRespectsPredicateVeto(t *testing.T) {
	f := newFixture(t)
	source := f.addNode(gpuNode("source", 8, nil))
	dest := f.addNode(gpuNode("dest", 8, nil))
	f.placePod(t, source, gpuPod("victim", "source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", "dest", 3, nil, nil, true), 1, "")

	veto := func(*api.TaskInfo, *api.NodeInfo) error { return fmt.Errorf("no") }
	if plans := f.plan(newGpuFragmentationConf(), veto); len(plans) != 0 {
		t.Fatalf("expected predicate veto to block plan, got %+v", plans)
	}
}

func TestPlanOneVictimAcrossPools(t *testing.T) {
	f := newFixture(t)
	for _, pool := range []string{"pool-a", "pool-b"} {
		source := gpuNode(pool+"-source", 8, nil)
		source.Node.Labels["karpenter.sh/nodepool"] = pool
		dest := gpuNode(pool+"-dest", 8, nil)
		dest.Node.Labels["karpenter.sh/nodepool"] = pool
		f.addNode(source)
		f.addNode(dest)
		f.placePod(t, source, gpuPod(pool+"-victim", source.Name, 1, eligible(), nil, true), 1, "")
		f.placePod(t, dest, gpuPod(pool+"-resident", dest.Name, 3, nil, nil, true), 1, "")
	}

	conf := newGpuFragmentationConf()
	conf.MaxVictims = 1
	if plans := f.plan(conf, nil); len(plans) != 1 {
		t.Fatalf("expected maxVictims=1 to cap plans, got %d", len(plans))
	}
	conf.MaxVictims = 2
	if plans := f.plan(conf, nil); len(plans) != 2 {
		t.Fatalf("expected 2 plans with maxVictims=2, got %d", len(plans))
	}
}

func TestPlanCrossPoolConsolidatesAcrossPoolBoundary(t *testing.T) {
	f := newFixture(t)
	source := gpuNode("pool-a-source", 8, nil)
	source.Node.Labels["karpenter.sh/nodepool"] = "pool-a"
	dest := gpuNode("pool-b-dest", 8, nil)
	dest.Node.Labels["karpenter.sh/nodepool"] = "pool-b"
	f.addNode(source)
	f.addNode(dest)
	f.placePod(t, source, gpuPod("victim", source.Name, 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", dest.Name, 3, nil, nil, true), 1, "")

	conf := newGpuFragmentationConf()
	if plans := f.plan(conf, nil); len(plans) != 0 {
		t.Fatalf("expected per-pool mode to block cross-pool move, got %d plans", len(plans))
	}
	conf.CrossPool = true
	plans := f.plan(conf, nil)
	if len(plans) != 1 {
		t.Fatalf("expected 1 cross-pool plan, got %d", len(plans))
	}
	if plans[0].source != "pool-a-source" || plans[0].destination != "pool-b-dest" || plans[0].pool != crossPoolName {
		t.Fatalf("unexpected plan: %+v", plans[0])
	}
}

func TestPlanCrossPoolIncludesUnlabeledNodesAndRespectsPredicate(t *testing.T) {
	f := newFixture(t)
	source := gpuNode("labeled-source", 8, nil)
	dest := gpuNode("unlabeled-dest", 8, nil)
	delete(dest.Node.Labels, "karpenter.sh/nodepool")
	f.addNode(source)
	f.addNode(dest)
	f.placePod(t, source, gpuPod("victim", source.Name, 1, eligible(), nil, true), 1, "")
	f.placePod(t, dest, gpuPod("resident", dest.Name, 3, nil, nil, true), 1, "")

	conf := newGpuFragmentationConf()
	conf.CrossPool = true
	plans := f.plan(conf, nil)
	if len(plans) != 1 || plans[0].destination != "unlabeled-dest" {
		t.Fatalf("expected drain onto unlabeled node, got %+v", plans)
	}
	// The workload's own node selection, surfaced through the predicate, is
	// the only placement filter in cross-pool mode.
	veto := func(task *api.TaskInfo, node *api.NodeInfo) error {
		return fmt.Errorf("nodeSelector mismatch on %s", node.Name)
	}
	if plans := f.plan(conf, veto); len(plans) != 0 {
		t.Fatalf("expected predicate veto to block cross-pool move, got %d plans", len(plans))
	}
}

// tieredNode is an 8-GPU node of the given capacity type ("" leaves it
// unlabeled) in a pool of its own, so only crossPool drains across it.
func tieredNode(name, capacityType string) *api.NodeInfo {
	node := gpuNode(name, 8, nil)
	node.Node.Labels["karpenter.sh/nodepool"] = "pool-" + name
	if capacityType != "" {
		node.Node.Labels[capacityTypeLabel] = capacityType
	}
	return node
}

func crossPoolConf() *gpuFragmentationConf {
	conf := newGpuFragmentationConf()
	conf.CrossPool = true
	return conf
}

// A drain never moves pods onto a pricier capacity tier, however much
// fuller it is.
func TestPlanCrossPoolNeverDrainsOntoAPricierTier(t *testing.T) {
	for _, tiers := range [][2]string{{"reserved", "spot"}, {"spot", "on-demand"}, {"reserved", "on-demand"}, {"", "spot"}} {
		t.Run(tiers[0]+"->"+tiers[1], func(t *testing.T) {
			f := newFixture(t)
			cheap := f.addNode(tieredNode("cheap", tiers[0]))
			pricey := f.addNode(tieredNode("pricey", tiers[1]))
			f.placePod(t, cheap, gpuPod("victim", "cheap", 1, eligible(), nil, true), 1, "")
			f.placePod(t, pricey, gpuPod("resident", "pricey", 6, optedOut(), nil, true), 1, "")

			if plans := f.plan(crossPoolConf(), nil); len(plans) != 0 {
				t.Fatalf("expected no drain onto the pricier tier, got %+v", plans)
			}
		})
	}
}

// A drain onto a cheaper tier needs no fuller destination: an emptier
// reserved node takes a spot node's pods. Per-pool mode, where fullness is
// the only order, keeps the old direction.
func TestPlanCrossPoolDrainsOntoACheaperTierHoweverEmpty(t *testing.T) {
	build := func(cheapTier string) *fixture {
		f := newFixture(t)
		spot := f.addNode(tieredNode("spot", "spot"))
		cheap := f.addNode(tieredNode("cheap", cheapTier))
		f.placePod(t, spot, gpuPod("victim", "spot", 3, eligible(), nil, true), 1, "")
		f.placePod(t, cheap, gpuPod("resident", "cheap", 1, eligible(), nil, true), 1, "")
		return f
	}
	for _, cheapTier := range []string{"reserved", ""} {
		plans := build(cheapTier).plan(crossPoolConf(), nil)
		if len(plans) != 1 || plans[0].source != "spot" || plans[0].destination != "cheap" || plans[0].victim.Name != "victim" {
			t.Fatalf("expected spot drained onto the emptier %q node, got %+v", cheapTier, plans)
		}
	}

	f := build("reserved")
	for _, node := range f.nodes {
		node.Node.Labels["karpenter.sh/nodepool"] = testPool
	}
	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "cheap" || plans[0].destination != "spot" {
		t.Fatalf("expected per-pool mode to drain the emptier node regardless of tier, got %+v", plans)
	}
}

// Destinations are tried cheapest tier first and fullest first within a
// tier; on the source's own tier they must be at least as full as it.
func TestPlanCrossPoolPrefersCheapestTierThenFullest(t *testing.T) {
	build := func(victimGpus int64) *fixture {
		f := newFixture(t)
		source := f.addNode(tieredNode("source", "spot"))
		f.placePod(t, source, gpuPod("victim", "source", victimGpus, eligible(), nil, true), 1, "")
		for name, fill := range map[string]struct {
			tier string
			gpus int64
		}{
			"spot-fuller":  {"spot", 6},
			"spot-emptier": {"spot", 1},
			"reserved-a":   {"reserved", 2},
			"reserved-b":   {"reserved", 4},
		} {
			node := f.addNode(tieredNode(name, fill.tier))
			f.placePod(t, node, gpuPod(name+"-resident", name, fill.gpus, optedOut(), nil, true), 1, "")
		}
		return f
	}

	plans := build(1).plan(crossPoolConf(), nil)
	if len(plans) != 1 || plans[0].destination != "reserved-b" {
		t.Fatalf("expected the fullest reserved node, got %+v", plans)
	}
	plans = build(5).plan(crossPoolConf(), nil)
	if len(plans) != 1 || plans[0].destination != "reserved-a" {
		t.Fatalf("expected the reserved node with room, got %+v", plans)
	}

	// Without reserved room the victim stays on its tier, and only on a
	// node at least as full as the source.
	f := build(2)
	for _, name := range []string{"reserved-a", "reserved-b"} {
		delete(f.nodes, name)
	}
	plans = f.plan(crossPoolConf(), nil)
	if len(plans) != 1 || plans[0].destination != "spot-fuller" {
		t.Fatalf("expected the fuller spot node, got %+v", plans)
	}
	delete(f.nodes, "spot-fuller")
	if plans := f.plan(crossPoolConf(), nil); len(plans) != 0 {
		t.Fatalf("expected no drain onto an emptier node of the same tier, got %+v", plans)
	}
}

// The pricier tier drains first: under a budget for one drain, a spot node
// moves onto reserved capacity before an emptier reserved node is
// consolidated.
func TestPlanCrossPoolDrainsPricierTierFirst(t *testing.T) {
	f := newFixture(t)
	reservedSource := f.addNode(tieredNode("reserved-source", "reserved"))
	spotSource := f.addNode(tieredNode("spot-source", "spot"))
	reservedDest := f.addNode(tieredNode("reserved-dest", "reserved"))
	f.placePod(t, reservedSource, gpuPod("reserved-victim", "reserved-source", 1, eligible(), nil, true), 1, "")
	f.placePod(t, spotSource, gpuPod("spot-victim", "spot-source", 2, eligible(), nil, true), 1, "")
	f.placePod(t, reservedDest, gpuPod("resident", "reserved-dest", 5, optedOut(), nil, true), 1, "")

	conf := crossPoolConf()
	conf.MaxVictims = 1
	plans := f.plan(conf, nil)
	if len(plans) != 1 || plans[0].source != "spot-source" || plans[0].destination != "reserved-dest" {
		t.Fatalf("expected the spot node drained first, got %+v", plans)
	}

	// Both drain when the budget allows; the spot drain takes reserved-dest
	// first, the reserved one fits its remaining room.
	plans = f.plan(crossPoolConf(), nil)
	if len(plans) != 2 || plans[0].source != "spot-source" || plans[1].source != "reserved-source" {
		t.Fatalf("expected spot then reserved drained, got %+v", plans)
	}
}

func TestProbeTaskUnbindsPod(t *testing.T) {
	pod := gpuPod("victim", "source", 1, eligible(), nil, true)
	task := api.NewTaskInfo(pod)
	probe := probeTask(task)
	if probe.Pod.Spec.NodeName != "" {
		t.Fatalf("probe pod still bound to %q", probe.Pod.Spec.NodeName)
	}
	if pod.Spec.NodeName != "source" {
		t.Fatalf("original pod mutated")
	}
	if probe.Pod.UID == "" || probe.Pod.UID == pod.UID || probe.UID == task.UID {
		t.Fatalf("probe shares the pod's identity: pod %q, probe pod %q, probe task %q", pod.UID, probe.Pod.UID, probe.UID)
	}
}

func TestPlanComparesFullnessAsFractionAcrossNodeSizes(t *testing.T) {
	f := newFixture(t)
	big := f.addNode(gpuNode("big", 8, nil))
	small := f.addNode(gpuNode("small", 4, nil))
	// big: 1/8 used (0.125) < small: 1/4 used (0.25) — the big node is the
	// less-utilized one and must drain onto the small node, even though both
	// use the same absolute GPU count.
	f.placePod(t, big, gpuPod("victim", "big", 1, eligible(), nil, true), 1, "")
	f.placePod(t, small, gpuPod("resident", "small", 1, nil, nil, true), 1, "")

	plans := f.plan(newGpuFragmentationConf(), nil)
	if len(plans) != 1 || plans[0].source != "big" || plans[0].destination != "small" {
		t.Fatalf("expected fractional fullness to drain big onto small, got %+v", plans)
	}
}

func TestNodeOrderPenalizesRecentlyDrainedSource(t *testing.T) {
	conf := newGpuFragmentationConf()
	orderFn := gpuFragmentationNodeOrderFn(conf)
	task := api.NewTaskInfo(gpuPod("replacement", "", 1, nil, nil, true))

	now := time.Now().UTC().Format(time.RFC3339)
	drained := gpuNode("drained", 8, map[string]string{drainSourceAnnotation: now})
	destination := gpuNode("destination", 8, map[string]string{lastEvictionAnnotation: now})
	expired := gpuNode("expired", 8, map[string]string{
		drainSourceAnnotation: time.Now().Add(-2 * time.Duration(conf.CooldownSeconds) * time.Second).UTC().Format(time.RFC3339),
	})

	if score, _ := orderFn(task, drained); score != -drainedNodePenalty {
		t.Fatalf("expected penalty on recently drained source, got %v", score)
	}
	if score, _ := orderFn(task, destination); score != 0 {
		t.Fatalf("cooldown-only destination must not be penalized, got %v", score)
	}
	if score, _ := orderFn(task, expired); score != 0 {
		t.Fatalf("expired drain stamp must not be penalized, got %v", score)
	}

	nonGpu := api.NewTaskInfo(util.BuildPod("default", "cpu-pod", "", v1.PodRunning, v1.ResourceList{
		"cpu": *apiResource("1"),
	}, "pg-cpu-pod", nil, nil))
	if score, _ := orderFn(nonGpu, drained); score != 0 {
		t.Fatalf("non-GPU pods must not be steered, got %v", score)
	}
}
