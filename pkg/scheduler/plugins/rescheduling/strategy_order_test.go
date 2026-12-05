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

// Tests for the strategies sharing a pass: the rescheduling plugin opens a
// real session with both capacityUpgrade and gpuFragmentation configured and
// collects the victims the way the shuffle action does.

import (
	"context"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// strategyWorld is the cluster state a rescheduling session opens over.
type strategyWorld struct {
	nodes  []*v1.Node
	pods   []*v1.Pod
	groups []*schedulingv1beta1.PodGroup
}

// strategyPass is one session of the rescheduling plugin over a world, with
// the strategies due to run.
type strategyPass struct {
	ssn  *framework.Session
	test *uthelper.TestCommonStruct
}

// openPass opens a session over the world with the rescheduling plugin and
// the given strategies, live, in the given order. The nodes and PodGroups are
// also written to the fake API server, for the strategies' writes.
func openPass(t *testing.T, world strategyWorld, strategies ...string) *strategyPass {
	t.Helper()
	configured := make([]interface{}, 0, len(strategies))
	for _, name := range strategies {
		configured = append(configured, map[string]interface{}{
			"name":   name,
			"params": map[string]interface{}{"dryRun": false},
		})
	}
	previous := lastRescheduleTime
	lastRescheduleTime = time.Time{}
	t.Cleanup(func() { lastRescheduleTime = previous })

	enabled := true
	test := &uthelper.TestCommonStruct{
		Plugins:   map[string]framework.PluginBuilder{PluginName: New},
		Nodes:     world.nodes,
		Pods:      world.pods,
		PodGroups: world.groups,
		Queues:    []*schedulingv1beta1.Queue{util.BuildQueue("default", 1, nil)},
	}
	ssn := test.RegisterSession([]conf.Tier{{Plugins: []conf.PluginOption{{
		Name:             PluginName,
		EnabledPredicate: &enabled,
		EnabledNodeOrder: &enabled,
		EnabledVictim:    &enabled,
		Arguments: framework.Arguments{
			"interval":   "5m",
			"strategies": configured,
		},
	}}}}, nil)
	pass := &strategyPass{ssn: ssn, test: test}
	t.Cleanup(pass.close)
	for _, node := range world.nodes {
		if _, err := ssn.KubeClient().CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create node %s: %v", node.Name, err)
		}
	}
	for _, pg := range world.groups {
		if _, err := ssn.VCClient().SchedulingV1beta1().PodGroups(pg.Namespace).Create(context.Background(), pg, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create podgroup %s: %v", pg.Name, err)
		}
	}
	return pass
}

// close closes the session once.
func (p *strategyPass) close() {
	if p.test != nil {
		p.test.Close()
		p.test = nil
	}
}

// victims runs the session's victim functions over its running pods, as the
// shuffle action does, and returns the victims' names.
func (p *strategyPass) victims() []string {
	running := make([]*api.TaskInfo, 0)
	for _, job := range p.ssn.Jobs {
		for _, task := range job.Tasks {
			if task.Status == api.Running {
				running = append(running, task)
			}
		}
	}
	out := make([]string, 0)
	for victim := range p.ssn.VictimTasks(running) {
		out = append(out, victim.Name)
	}
	return out
}

// next closes the session and returns the world as the next session sees
// it: the nodes and PodGroups with the annotations the session wrote.
func (p *strategyPass) next(t *testing.T, world strategyWorld) strategyWorld {
	t.Helper()
	nextWorld := strategyWorld{pods: world.pods}
	for _, node := range world.nodes {
		written, err := p.ssn.KubeClient().CoreV1().Nodes().Get(context.Background(), node.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get node %s: %v", node.Name, err)
		}
		nextWorld.nodes = append(nextWorld.nodes, written)
	}
	for _, pg := range world.groups {
		written, err := p.ssn.VCClient().SchedulingV1beta1().PodGroups(pg.Namespace).Get(context.Background(), pg.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get podgroup %s: %v", pg.Name, err)
		}
		nextWorld.groups = append(nextWorld.groups, written)
	}
	p.close()
	return nextWorld
}

// holdsIn decodes the holds annotation of the named node in the world.
func holdsIn(t *testing.T, world strategyWorld, name string) []capacityHold {
	t.Helper()
	for _, node := range world.nodes {
		if node.Name != name {
			continue
		}
		raw, ok := node.Annotations[CapacityUpgradeHoldsAnnotation]
		if !ok {
			return nil
		}
		holds, err := decodeHolds(raw)
		if err != nil {
			t.Fatalf("holds on %s: %v", name, err)
		}
		return holds
	}
	t.Fatalf("no node %s", name)
	return nil
}

// upgradeOrRepack is a pod both strategies want in the same pass: train
// runs alone on a spot node of a pool whose reserved node is fuller, so
// gpuFragmentation would drain spot-1 onto reserved-1 and capacityUpgrade
// would move train there.
func upgradeOrRepack() strategyWorld {
	world := strategyWorld{
		nodes: []*v1.Node{tierNode("spot-1", "spot", "a").Node, tierNode("reserved-1", "reserved", "a").Node},
		pods: []*v1.Pod{
			tierPod("train", "spot-1", "pg-train", 1, -4, time.Hour),
			// Above both strategies' priority ceilings: neither moves it.
			tierPod("resident", "reserved-1", "pg-resident", 4, 0, time.Hour),
		},
	}
	for _, pod := range world.pods {
		world.groups = append(world.groups, util.BuildPodGroup(
			pod.Annotations[schedulingv1beta1.KubeGroupNameAnnotationKey], pod.Namespace, "default", 1, nil, schedulingv1beta1.PodGroupRunning))
	}
	return world
}

// When both strategies pick the same pod in one pass, the capacity upgrade
// wins whatever order they are configured in: gpuFragmentation does not
// evict the mover of the move capacityUpgrade starts, and the move goes on
// to evict the mover onto the held GPUs instead of being abandoned.
func TestCapacityUpgradeWinsOverRepackInTheSamePass(t *testing.T) {
	for name, strategies := range map[string][]string{
		"upgrade first": {CapacityUpgradeStrategy, GpuFragmentationStrategy},
		"repack first":  {GpuFragmentationStrategy, CapacityUpgradeStrategy},
	} {
		t.Run(name, func(t *testing.T) {
			world := upgradeOrRepack()
			first := openPass(t, world, strategies...)
			if victims := first.victims(); len(victims) != 0 {
				t.Fatalf("expected the pass to start a move and evict nothing, got %v", victims)
			}
			world = first.next(t, world)
			holds := holdsIn(t, world, "reserved-1")
			if len(holds) != 1 || holds[0].Group != "default/pg-train" || holds[0].EvictedAt != "" {
				t.Fatalf("expected a hold for train on reserved-1, got %+v", holds)
			}

			second := openPass(t, world, strategies...)
			if victims := second.victims(); len(victims) != 1 || victims[0] != "train" {
				t.Fatalf("expected the move to evict train, got %v", victims)
			}
			world = second.next(t, world)
			if holds := holdsIn(t, world, "reserved-1"); len(holds) != 1 || holds[0].EvictedAt == "" {
				t.Fatalf("expected the hold to record train's eviction, got %+v", holds)
			}
		})
	}
}

func TestVictimOrderRunsCapacityUpgradeFirst(t *testing.T) {
	configured := []Strategy{{Name: "lowNodeUtilization"}, {Name: GpuFragmentationStrategy}, {Name: CapacityUpgradeStrategy}}
	got := victimOrder(configured)
	want := []string{CapacityUpgradeStrategy, "lowNodeUtilization", GpuFragmentationStrategy}
	for i, strategy := range got {
		if strategy.Name != want[i] {
			t.Fatalf("expected %v, got %+v", want, got)
		}
	}
	if len(got) != len(want) || configured[0].Name != "lowNodeUtilization" {
		t.Fatalf("expected %v without touching the configuration, got %+v", want, got)
	}
}
