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

package preempt

import (
	"fmt"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/api/evictioncost"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/conformance"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/plugins/priority"
	"volcano.sh/volcano/pkg/scheduler/plugins/proportion"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// gpuPod is a one-GPU pod started at the given time.
func gpuPod(name, node, group string, phase v1.PodPhase, started time.Time, annotations map[string]string) *v1.Pod {
	pod := util.BuildPod("c1", name, node, phase,
		api.BuildResourceList("1", "1G", api.ScalarResource{Name: "nvidia.com/gpu", Value: "1"}),
		group, map[string]string{schedulingv1beta1.PodPreemptable: "true"}, nil)
	for k, v := range annotations {
		pod.Annotations[k] = v
	}
	if !started.IsZero() {
		pod.Status.StartTime = &metav1.Time{Time: started}
	}
	return pod
}

func gpuNode(name string) *v1.Node {
	return util.BuildNode(name, api.BuildResourceList("2", "2G",
		api.ScalarResource{Name: "pods", Value: "10"}, api.ScalarResource{Name: "nvidia.com/gpu", Value: "1"}), nil)
}

// Two one-GPU nodes, each full with one low-priority victim. The victim on
// n1 started later, so today's latest-start-time tie-break picks n1; it has
// an hour of work it cannot resume (1 x (30 + 3600) GPU-seconds). The one
// on n2 checkpointed a minute ago (1 x (30 + 300 + 60)), so evictionCost on
// picks n2. Shadow acts like off.
func TestTopologyAwarePreemptEvictionCost(t *testing.T) {
	now := time.Now()
	rfc := func(at time.Time) string { return at.UTC().Format(time.RFC3339) }
	trueValue := true
	tiers := []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: conformance.PluginName, EnabledPreemptable: &trueValue},
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: priority.PluginName, EnabledTaskOrder: &trueValue, EnabledJobOrder: &trueValue, EnabledPreemptable: &trueValue,
			EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: proportion.PluginName, EnabledOverused: &trueValue, EnabledQueueOrder: &trueValue},
		{Name: predicates.PluginName, EnabledPreemptable: &trueValue, EnabledPredicate: &trueValue},
	}}}

	for mode, evicted := range map[string]string{"": "c1/fresh", "off": "c1/fresh", "shadow": "c1/fresh", "on": "c1/checkpointed"} {
		t.Run("mode="+mode, func(t *testing.T) {
			test := uthelper.TestCommonStruct{
				Plugins: map[string]framework.PluginBuilder{
					conformance.PluginName: conformance.New, gang.PluginName: gang.New, priority.PluginName: priority.New,
					proportion.PluginName: proportion.New, predicates.PluginName: predicates.New,
				},
				PriClass: []*schedulingv1.PriorityClass{util.BuildPriorityClass("high-priority", 100000), util.BuildPriorityClass("low-priority", 10)},
				PodGroups: []*schedulingv1beta1.PodGroup{
					util.BuildPodGroupWithPrio("pg-fresh", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
					util.BuildPodGroupWithPrio("pg-ckpt", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
					util.BuildPodGroupWithPrio("pg-new", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
				},
				Pods: []*v1.Pod{
					gpuPod("fresh", "n1", "pg-fresh", v1.PodRunning, now.Add(-time.Hour), nil),
					gpuPod("checkpointed", "n2", "pg-ckpt", v1.PodRunning, now.Add(-2*time.Hour), map[string]string{
						evictioncost.AnnotationResume:         evictioncost.ResumeCheckpoint,
						evictioncost.AnnotationProductiveAt:   rfc(now.Add(-2*time.Hour + 5*time.Minute)),
						evictioncost.AnnotationLastCheckpoint: rfc(now.Add(-time.Minute)),
					}),
					gpuPod("preemptor", "", "pg-new", v1.PodPending, time.Time{}, nil),
				},
				Nodes:          []*v1.Node{gpuNode("n1"), gpuNode("n2")},
				Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
				ExpectEvicted:  []string{evicted},
				ExpectEvictNum: 1,
			}
			args := map[string]interface{}{
				EnableTopologyAwarePreemptionKey:    true,
				EnableNodeOrderScoreInPreemptionKey: false,
				MinCandidateNodesAbsoluteKey:        2,
				MaxCandidateNodesAbsoluteKey:        2,
			}
			if mode != "" {
				args[evictioncost.ModeKey] = mode
			}
			test.RegisterSession(tiers, []conf.Configuration{{Name: "preempt", Arguments: args}})
			defer test.Close()
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Reprieve charges gangs: one 6-GPU node holds job A (two 2-GPU members
// with an hour of work it cannot resume) and stateless 1-GPU pods b and c.
// A 3-GPU preemptor needs room that b and c alone cannot free, so A is
// charged anyway and both its members go, while b and c stay. The GPU
// resource is configured, so the costs are only right if the key is read.
func TestReprieveChargesGangOnce(t *testing.T) {
	const gpuName = "example.com/gpu"
	now := time.Now()
	pod := func(name, node, group string, phase v1.PodPhase, gpus string, annotations map[string]string) *v1.Pod {
		p := util.BuildPod("c1", name, node, phase, api.BuildResourceList("1", "1G", api.ScalarResource{Name: gpuName, Value: gpus}),
			group, map[string]string{schedulingv1beta1.PodPreemptable: "true"}, nil)
		for k, v := range annotations {
			p.Annotations[k] = v
		}
		if phase == v1.PodRunning {
			p.Status.StartTime = &metav1.Time{Time: now.Add(-time.Hour)}
		}
		return p
	}
	scratch := map[string]string{evictioncost.AnnotationResume: evictioncost.ResumeScratch}
	stateless := map[string]string{evictioncost.AnnotationResume: evictioncost.ResumeStateless}
	trueValue := true
	tiers := []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: conformance.PluginName, EnabledPreemptable: &trueValue},
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: priority.PluginName, EnabledTaskOrder: &trueValue, EnabledJobOrder: &trueValue, EnabledPreemptable: &trueValue,
			EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: proportion.PluginName, EnabledOverused: &trueValue, EnabledQueueOrder: &trueValue},
		{Name: predicates.PluginName, EnabledPreemptable: &trueValue, EnabledPredicate: &trueValue},
	}}}
	test := uthelper.TestCommonStruct{
		Plugins: map[string]framework.PluginBuilder{
			conformance.PluginName: conformance.New, gang.PluginName: gang.New, priority.PluginName: priority.New,
			proportion.PluginName: proportion.New, predicates.PluginName: predicates.New,
		},
		PriClass: []*schedulingv1.PriorityClass{util.BuildPriorityClass("high-priority", 100000), util.BuildPriorityClass("low-priority", 10)},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroupWithPrio("pg-a", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg-b", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg-c", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
			util.BuildPodGroupWithPrio("pg-new", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
		},
		Pods: []*v1.Pod{
			pod("a1", "n1", "pg-a", v1.PodRunning, "2", scratch),
			pod("a2", "n1", "pg-a", v1.PodRunning, "2", scratch),
			pod("b", "n1", "pg-b", v1.PodRunning, "1", stateless),
			pod("c", "n1", "pg-c", v1.PodRunning, "1", stateless),
			pod("preemptor", "", "pg-new", v1.PodPending, "3", nil),
		},
		Nodes: []*v1.Node{util.BuildNode("n1", api.BuildResourceList("8", "8G",
			api.ScalarResource{Name: "pods", Value: "10"}, api.ScalarResource{Name: gpuName, Value: "6"}), nil)},
		Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
		ExpectEvicted:  []string{"c1/a1", "c1/a2"},
		ExpectEvictNum: 2,
	}
	test.RegisterSession(tiers, []conf.Configuration{{Name: "preempt", Arguments: map[string]interface{}{
		EnableTopologyAwarePreemptionKey:    true,
		EnableNodeOrderScoreInPreemptionKey: false,
		MinCandidateNodesAbsoluteKey:        1,
		MaxCandidateNodesAbsoluteKey:        1,
		evictioncost.ModeKey:                true,
		evictioncost.GPUResourceKey:         gpuName,
	}}})
	defer test.Close()
	test.Run([]framework.Action{New()})
	if err := test.CheckAll(0); err != nil {
		t.Fatal(err)
	}
}

// A job whose members can run alone (minMember 1) fills a 4-GPU node. A
// 1-GPU preemptor needs one member gone, with eviction cost on as off: the
// job is charged either way, and its other members cost nothing to keep.
func TestReprieveKeepsMembersThatRunAlone(t *testing.T) {
	now := time.Now()
	trueValue := true
	tiers := []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: conformance.PluginName, EnabledPreemptable: &trueValue},
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: priority.PluginName, EnabledTaskOrder: &trueValue, EnabledJobOrder: &trueValue, EnabledPreemptable: &trueValue,
			EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: proportion.PluginName, EnabledOverused: &trueValue, EnabledQueueOrder: &trueValue},
		{Name: predicates.PluginName, EnabledPreemptable: &trueValue, EnabledPredicate: &trueValue},
	}}}
	for _, mode := range []string{"off", "on"} {
		t.Run("mode="+mode, func(t *testing.T) {
			pods := []*v1.Pod{gpuPod("preemptor", "", "pg-new", v1.PodPending, time.Time{}, nil)}
			for i := 0; i < 4; i++ {
				pods = append(pods, gpuPod(fmt.Sprintf("m%d", i), "n1", "pg-a", v1.PodRunning, now.Add(-time.Duration(4-i)*time.Hour), nil))
			}
			test := uthelper.TestCommonStruct{
				Plugins: map[string]framework.PluginBuilder{
					conformance.PluginName: conformance.New, gang.PluginName: gang.New, priority.PluginName: priority.New,
					proportion.PluginName: proportion.New, predicates.PluginName: predicates.New,
				},
				PriClass: []*schedulingv1.PriorityClass{util.BuildPriorityClass("high-priority", 100000), util.BuildPriorityClass("low-priority", 10)},
				PodGroups: []*schedulingv1beta1.PodGroup{
					util.BuildPodGroupWithPrio("pg-a", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "low-priority"),
					util.BuildPodGroupWithPrio("pg-new", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "high-priority"),
				},
				Pods: pods,
				Nodes: []*v1.Node{util.BuildNode("n1", api.BuildResourceList("8", "8G",
					api.ScalarResource{Name: "pods", Value: "10"}, api.ScalarResource{Name: "nvidia.com/gpu", Value: "4"}), nil)},
				Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
				ExpectEvicted:  []string{"c1/m3"},
				ExpectEvictNum: 1,
			}
			test.RegisterSession(tiers, []conf.Configuration{{Name: "preempt", Arguments: map[string]interface{}{
				EnableTopologyAwarePreemptionKey:    true,
				EnableNodeOrderScoreInPreemptionKey: false,
				MinCandidateNodesAbsoluteKey:        1,
				MaxCandidateNodesAbsoluteKey:        1,
				evictioncost.ModeKey:                mode,
			}}})
			defer test.Close()
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// costPreemptTiers enables what cost-aware preemption consults: victim
// eligibility (conformance, priority), gang readiness and the predicates.
func costPreemptTiers() []conf.Tier {
	trueValue := true
	return []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: conformance.PluginName, EnabledPreemptable: &trueValue},
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: priority.PluginName, EnabledTaskOrder: &trueValue, EnabledJobOrder: &trueValue, EnabledPreemptable: &trueValue,
			EnabledJobPipelined: &trueValue, EnabledJobStarving: &trueValue},
		{Name: predicates.PluginName, EnabledPredicate: &trueValue},
	}}}
}

// costGPUPod is a pod of the given priority asking for gpus GPUs; running
// when it has a node, started an hour ago.
func costGPUPod(name, node, group, gpus string, priority int32, annotations map[string]string) *v1.Pod {
	phase := v1.PodRunning
	if node == "" {
		phase = v1.PodPending
	}
	pod := gpuPod(name, node, group, phase, time.Now().Add(-time.Hour), annotations)
	pod.Spec.Priority = &priority
	pod.Spec.Containers[0].Resources.Requests = api.BuildResourceList("1", "1G", api.ScalarResource{Name: "nvidia.com/gpu", Value: gpus})
	return pod
}

func costGPUNode(name, gpus string) *v1.Node {
	return util.BuildNode(name, api.BuildResourceList("20", "20G",
		api.ScalarResource{Name: "pods", Value: "20"}, api.ScalarResource{Name: "nvidia.com/gpu", Value: gpus}), nil)
}

// The candidate node is ranked by the highest priority among all its
// victims, whatever order the gang reprieve returns them in. A priority-100
// pod needs 3 GPUs. n1 holds a (priority 10, alone) and b1 (priority 1, one
// member of gang b with minMember 2; b2 runs on n3); n2 holds c (priority 5).
// Every victim is stateless, so the costs tie. n1's victims are b1 and a,
// with highest priority 10; n2's is c, with 5. n2 must be chosen.
func TestTopologyAwarePreemptCostRanksNodesByHighestVictimPriority(t *testing.T) {
	stateless := map[string]string{evictioncost.AnnotationResume: evictioncost.ResumeStateless}
	test := uthelper.TestCommonStruct{
		Plugins: map[string]framework.PluginBuilder{
			conformance.PluginName: conformance.New, gang.PluginName: gang.New, priority.PluginName: priority.New,
			predicates.PluginName: predicates.New,
		},
		PriClass: []*schedulingv1.PriorityClass{
			util.BuildPriorityClass("incoming", 100), util.BuildPriorityClass("high", 10),
			util.BuildPriorityClass("mid", 5), util.BuildPriorityClass("low", 1),
		},
		PodGroups: []*schedulingv1beta1.PodGroup{
			util.BuildPodGroupWithPrio("a", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "high"),
			util.BuildPodGroupWithPrio("b", "c1", "q1", 2, nil, schedulingv1beta1.PodGroupRunning, "low"),
			util.BuildPodGroupWithPrio("c", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupRunning, "mid"),
			util.BuildPodGroupWithPrio("new", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "incoming"),
		},
		Pods: []*v1.Pod{
			costGPUPod("a", "n1", "a", "1", 10, stateless),
			costGPUPod("b1", "n1", "b", "2", 1, stateless),
			costGPUPod("b2", "n3", "b", "2", 1, stateless),
			costGPUPod("c", "n2", "c", "3", 5, stateless),
			costGPUPod("incoming", "", "new", "3", 100, nil),
		},
		Nodes:          []*v1.Node{costGPUNode("n1", "3"), costGPUNode("n2", "3"), costGPUNode("n3", "2")},
		Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
		ExpectEvicted:  []string{"c1/c"},
		ExpectEvictNum: 1,
	}
	test.RegisterSession(costPreemptTiers(), []conf.Configuration{{Name: "preempt", Arguments: map[string]interface{}{
		EnableTopologyAwarePreemptionKey:    true,
		EnableNodeOrderScoreInPreemptionKey: false,
		MinCandidateNodesAbsoluteKey:        3,
		MaxCandidateNodesAbsoluteKey:        3,
		evictioncost.ModeKey:                "on",
	}}})
	defer test.Close()
	test.Run([]framework.Action{New()})
	if err := test.CheckAll(0); err != nil {
		t.Fatal(err)
	}
}

// Gangs (minMember > 1) mixed with a pod that runs alone, on one full node,
// with eviction cost on.
//   - Whole-gang removal: on 4 GPUs, a 2-GPU preemptor. Gang g's members
//     restart from scratch, so g costs more than the stateless pod s, and g
//     (g1 2 GPUs, g2 1 GPU) cannot be kept, since s alone frees only 1 GPU.
//     Losing g1 breaks the gang, so g2 goes with it, although putting g2
//     back alone would still leave room; s is kept.
//   - Rollback: on 5 GPUs, a 3-GPU preemptor. Gang h's members (h1, h2, 1
//     GPU each) are stateless and the pod s (3 GPUs) restarts from scratch,
//     so h is removed first and frees only 2 GPUs, and s is removed too.
//     h is then put back whole, so only s is evicted and h keeps both
//     members.
func TestTopologyAwarePreemptCostGangVictims(t *testing.T) {
	scratch := map[string]string{evictioncost.AnnotationResume: evictioncost.ResumeScratch}
	stateless := map[string]string{evictioncost.AnnotationResume: evictioncost.ResumeStateless}
	for _, tc := range []struct {
		name string
		// gpus is the node's, preemptor the incoming pod's.
		gpus, preemptor string
		gangs           map[string]int32
		pods            []*v1.Pod
		evicted         []string
	}{{
		name:      "a broken gang goes whole",
		gpus:      "4",
		preemptor: "2",
		gangs:     map[string]int32{"g": 2, "s": 1},
		pods: []*v1.Pod{
			costGPUPod("g1", "n1", "g", "2", 1, scratch),
			costGPUPod("g2", "n1", "g", "1", 1, scratch),
			costGPUPod("s", "n1", "s", "1", 1, stateless),
		},
		evicted: []string{"c1/g1", "c1/g2"},
	}, {
		name:      "a gang that fits is put back whole",
		gpus:      "5",
		preemptor: "3",
		gangs:     map[string]int32{"h": 2, "s": 1},
		pods: []*v1.Pod{
			costGPUPod("h1", "n1", "h", "1", 1, stateless),
			costGPUPod("h2", "n1", "h", "1", 1, stateless),
			costGPUPod("s", "n1", "s", "3", 1, scratch),
		},
		evicted: []string{"c1/s"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			podGroups := []*schedulingv1beta1.PodGroup{
				util.BuildPodGroupWithPrio("new", "c1", "q1", 1, nil, schedulingv1beta1.PodGroupInqueue, "incoming"),
			}
			for name, minMember := range tc.gangs {
				podGroups = append(podGroups, util.BuildPodGroupWithPrio(name, "c1", "q1", minMember, nil, schedulingv1beta1.PodGroupRunning, "low"))
			}
			test := uthelper.TestCommonStruct{
				Plugins: map[string]framework.PluginBuilder{
					conformance.PluginName: conformance.New, gang.PluginName: gang.New, priority.PluginName: priority.New,
					predicates.PluginName: predicates.New,
				},
				PriClass:       []*schedulingv1.PriorityClass{util.BuildPriorityClass("incoming", 100), util.BuildPriorityClass("low", 1)},
				PodGroups:      podGroups,
				Pods:           append(tc.pods, costGPUPod("incoming", "", "new", tc.preemptor, 100, nil)),
				Nodes:          []*v1.Node{costGPUNode("n1", tc.gpus)},
				Queues:         []*schedulingv1beta1.Queue{util.BuildQueue("q1", 1, nil)},
				ExpectEvicted:  tc.evicted,
				ExpectEvictNum: len(tc.evicted),
			}
			test.RegisterSession(costPreemptTiers(), []conf.Configuration{{Name: "preempt", Arguments: map[string]interface{}{
				EnableTopologyAwarePreemptionKey:    true,
				EnableNodeOrderScoreInPreemptionKey: false,
				MinCandidateNodesAbsoluteKey:        1,
				MaxCandidateNodesAbsoluteKey:        1,
				evictioncost.ModeKey:                "on",
			}}})
			defer test.Close()
			test.Run([]framework.Action{New()})
			if err := test.CheckAll(0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Victims of equal priority on one node: the cheapest is evicted first and
// reprieved last.
func TestReprieveCostliestFirst(t *testing.T) {
	victims := []*api.TaskInfo{
		{Name: "low-cheap", Priority: 1}, {Name: "low-dear", Priority: 1},
		{Name: "mid-cheap", Priority: 5}, {Name: "mid-mid", Priority: 5}, {Name: "mid-dear", Priority: 5},
	}
	cost := map[string]float64{"low-cheap": 1, "low-dear": 9, "mid-cheap": 1, "mid-mid": 5, "mid-dear": 9}
	reprieveCostliestFirst(victims, func(task *api.TaskInfo) float64 { return cost[task.Name] },
		func(l, r *api.TaskInfo) bool { return l.Priority == r.Priority })
	want := []string{"low-dear", "low-cheap", "mid-dear", "mid-mid", "mid-cheap"}
	for i, task := range victims {
		if task.Name != want[i] {
			t.Fatalf("position %d: got %s, want %s", i, task.Name, want[i])
		}
	}
}
