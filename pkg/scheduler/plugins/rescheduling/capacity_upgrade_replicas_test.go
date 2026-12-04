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

// Tests for capacityUpgrade moves of independent replicas sharing one
// PodGroup (the PodGroup a ReplicaSet's pods share): each replica is a
// workload of its own, so the group's budget scales with its replicas and a
// completed replica move does not hold the rest of the group for the
// cooldown, while a move that does not complete still does.

import (
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"volcano.sh/volcano/pkg/scheduler/api"
)

// replicaGroup places count 1-GPU replicas of PodGroup pg-web on node, all
// started an hour before testNow, and returns the job.
func replicaGroup(t *testing.T, f *fixture, node string, count int, annotations map[string]string) *api.JobInfo {
	pods := make([]*v1.Pod, 0, count)
	for i := 0; i < count; i++ {
		pods = append(pods, tierPod(fmt.Sprintf("web-%d", i), node, "pg-web", 1, -4, time.Hour))
	}
	return f.placeGroup(t, 1, annotations, pods...)
}

// pass plans and starts every move at now, as one rescheduling pass does.
func (f *fixture) pass(t *testing.T, conf *capacityUpgradeConf, store *memStore, now time.Time) []capacityUpgradePlan {
	idx := f.index()
	plans := planCapacityUpgrades(f.nodes, f.jobs, f.running, conf, idx, now, nil, f.demand)
	for _, plan := range plans {
		if err := startCapacityUpgradeMove(plan, idx, conf, store); err != nil {
			t.Fatalf("startCapacityUpgradeMove: %v", err)
		}
	}
	return plans
}

// completeReplicaMove drives a started single-pod move to its claim: the
// mover is evicted once the held GPUs are idle, and its successor (a new
// replica of the same PodGroup, named successor) starts on the target.
// Returns the evicted mover, still releasing.
func (f *fixture) completeReplicaMove(t *testing.T, conf *capacityUpgradeConf, store *memStore, plan capacityUpgradePlan, successor string, started time.Time) *api.TaskInfo {
	_, evictions := f.advance(conf, store, started.Add(time.Minute), nil)
	if len(evictions) != 1 || !sameTask(evictions[0], plan.members[0]) {
		t.Fatalf("expected %s evicted, got %v", plan.members[0].Name, names(evictions))
	}
	mover := evictions[0]
	f.evict(t, mover)
	pod := successorPod(successor, plan.job.PodGroup.Name, 1, mover.Priority, started.Add(90*time.Second))
	startedAt := metav1.NewTime(started.Add(100 * time.Second))
	pod.Status.StartTime = &startedAt
	f.bind(t, pod, plan.nodeNames()[0], 1)
	steps, _ := f.advance(conf, store, started.Add(2*time.Minute), nil)
	if len(steps) != 1 || steps[0].outcome != "claimed" {
		t.Fatalf("expected %s to claim the hold, got %+v", successor, steps)
	}
	return mover
}

// A Deployment's replicas move one per pass, each pass right after the last
// replica's move completed: neither the cooldown nor the per-group budget,
// both sized for a single workload, stall the rest of the group.
func TestUpgradeMovesReplicasOfASharedPodGroupPassAfterPass(t *testing.T) {
	f := newFixture(t)
	f.addNode(tierNode("spot-1", "spot", "a"))
	f.addNode(tierNode("reserved-1", "reserved", "a"))
	job := replicaGroup(t, f, "spot-1", 4, nil)
	conf := liveConf()
	store := newMemStore(f)
	store.applyGroups = true

	var releasing *api.TaskInfo
	for i := 0; i < 3; i++ {
		at := testNow.Add(time.Duration(i) * 5 * time.Minute)
		plans := f.pass(t, conf, store, at)
		want := fmt.Sprintf("web-%d", i)
		if len(plans) != 1 || plans[0].members[0].Name != want || !plans[0].replica || plans[0].moves != i+1 {
			t.Fatalf("pass %d: expected %s moved as the group's move %d, got %+v", i, want, i+1, plans)
		}
		if holds := f.holdsOn(t, "reserved-1"); len(holds) != 1 || !holds[0].Replica {
			t.Fatalf("pass %d: expected the hold marked as a replica move, got %+v", i, holds)
		}
		last := store.groups[len(store.groups)-1]
		if last.name != "pg-web" || last.last != at.Format(time.RFC3339) || last.repack {
			t.Fatalf("pass %d: expected the start to set the clock without spending the repack cap, got %+v", i, last)
		}
		// One replica at a time: while the move is in flight no other
		// replica of the group is planned.
		if plans := planCapacityUpgrades(f.nodes, f.jobs, f.running, conf, f.index(), at.Add(30*time.Second), nil, f.demand); len(plans) != 0 {
			t.Fatalf("pass %d: expected no second move while one is in flight, got %+v", i, plans)
		}
		// The previous mover may still be terminating; it neither blocks
		// the group nor counts as a replica.
		if releasing != nil {
			f.remove(t, releasing)
		}
		releasing = f.completeReplicaMove(t, conf, store, plans[0], fmt.Sprintf("web-%d-moved", i), at)
		if _, set := job.PodGroup.Annotations[CapacityUpgradeLastAnnotation]; set {
			t.Fatalf("pass %d: expected the claim to lift the group's clock, got %v", i, job.PodGroup.Annotations)
		}
		if got := job.PodGroup.Annotations[CapacityUpgradeCountAnnotation]; got != fmt.Sprint(i+1) {
			t.Fatalf("pass %d: expected move count %d, got %q", i, i+1, got)
		}
		if _, set := job.PodGroup.Annotations[groupEvictionAnnotation]; set {
			t.Fatalf("pass %d: a replica move must not spend the repack cap", i)
		}
	}
}

// A replica move that does not complete holds the group for the cooldown
// from its start, as for any other workload.
func TestUpgradeReplicaMoveThatExpiresCoolsTheGroup(t *testing.T) {
	f := newFixture(t)
	f.addNode(tierNode("spot-1", "spot", "a"))
	f.addNode(tierNode("reserved-1", "reserved", "a"))
	replicaGroup(t, f, "spot-1", 2, nil)
	conf := liveConf()
	store := newMemStore(f)
	store.applyGroups = true

	if plans := f.pass(t, conf, store, testNow); len(plans) != 1 || !plans[0].replica {
		t.Fatalf("expected a replica move, got %+v", plans)
	}
	veto := func(*api.TaskInfo, *api.NodeInfo, bool) error { return fmt.Errorf("tainted") }
	steps, _ := f.advance(conf, store, testNow.Add(11*time.Minute), veto)
	if len(steps) != 1 || steps[0].outcome != "expired" {
		t.Fatalf("expected the move to expire, got %+v", steps)
	}
	if plans := f.pass(t, conf, store, testNow.Add(12*time.Minute)); len(plans) != 0 {
		t.Fatalf("expected the group cooling after the expired move, got %+v", plans)
	}
	cooled := testNow.Add(time.Duration(conf.CooldownSeconds) * time.Second)
	if plans := f.pass(t, conf, store, cooled); len(plans) != 1 || plans[0].moves != 2 {
		t.Fatalf("expected the next move once the cooldown from the expired start passed, got %+v", plans)
	}
}

// A group's budget is maxMovesPerGroup per live replica; a lone replica,
// a single pod and a gang keep the plain budget.
func TestUpgradeReplicaBudgetScalesWithReplicas(t *testing.T) {
	plan := func(build func(f *fixture)) []capacityUpgradePlan {
		f := newFixture(t)
		f.addNode(tierNode("spot-1", "spot", "a"))
		f.addNode(tierNode("spot-2", "spot", "a"))
		f.addNode(tierNode("reserved-1", "reserved", "a"))
		f.addNode(tierNode("reserved-2", "reserved", "a"))
		build(f)
		return f.planUpgrades(newCapacityUpgradeConf(), nil)
	}
	count := func(n int) map[string]string {
		return map[string]string{CapacityUpgradeCountAnnotation: fmt.Sprint(n)}
	}

	if plans := plan(func(f *fixture) { replicaGroup(t, f, "spot-1", 2, count(3)) }); len(plans) != 1 || plans[0].moves != 4 {
		t.Fatalf("expected 2 replicas to allow a 4th move, got %+v", plans)
	}
	if plans := plan(func(f *fixture) { replicaGroup(t, f, "spot-1", 2, count(4)) }); len(plans) != 0 {
		t.Fatalf("expected 2 replicas to stop at 4 moves, got %+v", plans)
	}
	if plans := plan(func(f *fixture) { replicaGroup(t, f, "spot-1", 1, count(2)) }); len(plans) != 0 {
		t.Fatalf("expected a lone replica to keep the plain budget, got %+v", plans)
	}
	// A replica on its way out is not a live replica.
	if plans := plan(func(f *fixture) {
		job := replicaGroup(t, f, "spot-1", 2, count(2))
		f.evict(t, job.Tasks["default-web-1"])
	}); len(plans) != 0 {
		t.Fatalf("expected a terminating replica not to raise the budget, got %+v", plans)
	}
	if plans := plan(func(f *fixture) {
		replicaGroup(t, f, "spot-1", 2, map[string]string{CapacityUpgradeCountAnnotation: "garbage"})
	}); len(plans) != 0 {
		t.Fatalf("expected a malformed count to exhaust the budget, got %+v", plans)
	}
	gang := func(n int) func(f *fixture) {
		return func(f *fixture) {
			f.placeGroup(t, 2, count(n),
				tierPod("w0", "spot-1", "pg-gang", 1, -4, time.Hour),
				tierPod("w1", "spot-2", "pg-gang", 1, -4, time.Hour))
		}
	}
	if plans := plan(gang(1)); len(plans) != 1 || !plans[0].gang || plans[0].replica {
		t.Fatalf("expected the gang to move as a gang, got %+v", plans)
	}
	if plans := plan(gang(2)); len(plans) != 0 {
		t.Fatalf("expected the gang to keep the plain budget, got %+v", plans)
	}
}

// A lone replica moves as a single pod: its claim restarts the clock, and
// it spends the repack cap.
func TestUpgradeLoneReplicaKeepsTheCooldown(t *testing.T) {
	f := newFixture(t)
	f.addNode(tierNode("spot-1", "spot", "a"))
	f.addNode(tierNode("reserved-1", "reserved", "a"))
	job := replicaGroup(t, f, "spot-1", 1, nil)
	conf := liveConf()
	store := newMemStore(f)
	store.applyGroups = true

	plans := f.pass(t, conf, store, testNow)
	if len(plans) != 1 || plans[0].replica {
		t.Fatalf("expected a single-pod move, got %+v", plans)
	}
	if job.PodGroup.Annotations[groupEvictionAnnotation] != "1" {
		t.Fatalf("expected the single-pod move to spend the repack cap, got %v", job.PodGroup.Annotations)
	}
	f.completeReplicaMove(t, conf, store, plans[0], "web-0-moved", testNow)
	if got := job.PodGroup.Annotations[CapacityUpgradeLastAnnotation]; got != testNow.Add(2*time.Minute).Format(time.RFC3339) {
		t.Fatalf("expected the claim to restart the clock, got %q", got)
	}
}

// pendingReplica registers a pending replica of pg-web created at the given
// time.
func (f *fixture) pendingReplica(name string, created time.Time) *api.TaskInfo {
	task := api.NewTaskInfo(successorPod(name, "pg-web", 1, -4, created))
	f.registerTask(task, 1, nil)
	return task
}

// A replica move holds its GPUs for the mover's successor alone. Every
// other replica of the group carries the mover's identity, so without that
// a replica already pending when the move starts takes the GPUs as soon as
// the displaced filler frees them (allocate runs before move maintenance in
// a session), the mover can then never be evicted, and the move expires
// with its cooldown and budget spent. The siblings stay off the held GPUs
// before the eviction and after it, a sibling created in the eviction's own
// second included, and the successor the eviction makes takes them.
func TestUpgradeReplicaHoldIsForTheSuccessorAlone(t *testing.T) {
	f := newFixture(t)
	f.addNode(tierNode("spot-1", "spot", "a"))
	reserved := f.addNode(tierNode("reserved-1", "reserved", "a"))
	mover := f.only(t, f.placeGroup(t, 1, nil, tierPod("web-0", "spot-1", "pg-web", 1, -4, time.Hour)))
	pending := f.pendingReplica("web-pending", testNow.Add(-5*time.Minute))
	f.fillers(t, "reserved-1", 8, 1, -9)
	conf := displacingConf(-9)
	store := newMemStore(f)

	plans := f.pass(t, conf, store, testNow)
	if len(plans) != 1 || !sameTask(plans[0].members[0], mover) || !plans[0].replica || len(displacedNames(plans[0])) != 1 {
		t.Fatalf("expected web-0 moved as a replica over one filler, got %+v", plans)
	}
	// keptOff runs a session's allocate for a sibling: neither the hold
	// predicate nor the hold preference may hand it the held GPU.
	keptOff := func(phase string, sibling *api.TaskInfo) {
		t.Helper()
		idx := f.index()
		if got := allocateLike(sibling, []*api.NodeInfo{reserved}, capacityUpgradePredicateFn(idx, gpuRes)); got != "" {
			t.Fatalf("%s: %s took the GPU held for web-0's successor on %s", phase, sibling.Name, got)
		}
		if score, _ := capacityUpgradeNodeOrderFn(idx, gpuRes)(sibling, reserved); score != 0 {
			t.Fatalf("%s: %s steered onto the held node (score %v)", phase, sibling.Name, score)
		}
	}

	// Session 2: the hold displaces one filler.
	steps, evictions := f.advance(conf, store, testNow.Add(10*time.Second), nil)
	if len(steps) != 1 || steps[0].outcome != "displacing" || len(evictions) != 1 {
		t.Fatalf("expected one filler displaced, got %+v / %v", steps, names(evictions))
	}
	filler := evictions[0]
	f.evict(t, filler)

	// Session 3: the filler is terminating; its GPU is not pipelined to the
	// sibling. Session 4: the filler is gone; its idle GPU is not bound to
	// the sibling either, so maintenance evicts the mover. A sibling is
	// created in the very second of the eviction.
	keptOff("filler terminating", pending)
	f.remove(t, filler)
	keptOff("held GPU idle", pending)
	evictedAt := testNow.Add(time.Minute)
	late := f.pendingReplica("web-late", evictedAt)
	steps, evictions = f.advance(conf, store, evictedAt, nil)
	if len(steps) != 1 || steps[0].reason != "held capacity idle" || len(evictions) != 1 || !sameTask(evictions[0], mover) {
		t.Fatalf("expected web-0 evicted onto the held GPU, got %+v / %v", steps, names(evictions))
	}
	want := []string{string(pending.Pod.UID), string(late.Pod.UID)}
	sort.Strings(want)
	if holds := f.holdsOn(t, "reserved-1"); len(holds) != 1 || !reflect.DeepEqual(holds[0].Siblings, want) {
		t.Fatalf("expected the hold to record the pending siblings %v, got %+v", want, holds)
	}
	f.evict(t, mover)

	// Session 5: the siblings still stay off; the successor is steered
	// onto the held GPU.
	keptOff("placing", pending)
	keptOff("placing", late)
	successor := api.NewTaskInfo(successorPod("web-0-moved", "pg-web", 1, -4, evictedAt.Add(30*time.Second)))
	idx := f.index()
	if got := allocateLike(successor, []*api.NodeInfo{reserved}, capacityUpgradePredicateFn(idx, gpuRes)); got != "reserved-1" {
		t.Fatalf("expected the successor admitted onto the held GPU, got %q", got)
	}
	if score, _ := capacityUpgradeNodeOrderFn(idx, gpuRes)(successor, reserved); score != heldNodePreference {
		t.Fatalf("expected the successor steered onto the held node, got %v", score)
	}

	// A sibling that lands on the held node all the same (created in the
	// eviction's second, so createdAfter cannot tell it apart) does not
	// claim the hold; the successor does.
	f.jobs[late.Job].DeleteTaskInfo(late)
	landed := f.bind(t, late.Pod, "reserved-1", 1)
	if steps, _ := f.advance(conf, store, evictedAt.Add(40*time.Second), nil); len(steps) != 0 {
		t.Fatalf("expected no claim by the sibling, got %+v", steps)
	}
	f.remove(t, landed)
	f.bind(t, successor.Pod, "reserved-1", 1)
	if steps, _ := f.advance(conf, store, evictedAt.Add(time.Minute), nil); len(steps) != 1 || steps[0].outcome != "claimed" {
		t.Fatalf("expected the successor to claim the hold, got %+v", steps)
	}
}

// Siblings that are not ready to move (pending, or young) do not hold the
// replicas that are; a gang member that is not ready holds the gang.
func TestUpgradeReplicaNotReadyOnlyDropsOutOfThePick(t *testing.T) {
	f := newFixture(t)
	f.addNode(tierNode("spot-1", "spot", "a"))
	f.addNode(tierNode("reserved-1", "reserved", "a"))
	f.placeGroup(t, 1, nil,
		tierPod("web-old", "spot-1", "pg-web", 1, -4, time.Hour),
		tierPod("web-young", "spot-1", "pg-web", 1, -4, time.Minute))
	f.registerTask(api.NewTaskInfo(successorPod("web-pending", "pg-web", 1, -4, testNow)), 1, nil)

	plans := f.planUpgrades(newCapacityUpgradeConf(), nil)
	if len(plans) != 1 || plans[0].members[0].Name != "web-old" || !plans[0].replica {
		t.Fatalf("expected the ready replica moved, got %+v", plans)
	}

	g := newFixture(t)
	g.addNode(tierNode("spot-1", "spot", "a"))
	g.addNode(tierNode("reserved-1", "reserved", "a"))
	g.placeGroup(t, 2, nil,
		tierPod("w0", "spot-1", "pg-gang", 1, -4, time.Hour),
		tierPod("w1", "spot-1", "pg-gang", 1, -4, time.Minute))
	if plans := g.planUpgrades(newCapacityUpgradeConf(), nil); len(plans) != 0 {
		t.Fatalf("expected a young gang member to hold the gang, got %+v", plans)
	}
}
