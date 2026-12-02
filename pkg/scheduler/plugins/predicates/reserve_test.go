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

package predicates

import (
	"context"
	"errors"
	"testing"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	k8sframework "k8s.io/kubernetes/pkg/scheduler/framework"

	schedulingv1beta1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

// reserveCall is one Reserve or Unreserve a recordingReservePlugin saw.
type reserveCall struct {
	pod      string
	nodeName string
	state    fwk.CycleState
}

// recordingReservePlugin records its Reserve and Unreserve calls, and fails
// every Reserve when err is set.
type recordingReservePlugin struct {
	name                string
	err                 error
	reserves, unreserve []reserveCall
}

var _ k8sframework.ReservePlugin = &recordingReservePlugin{}

func (p *recordingReservePlugin) Name() string { return p.name }

func (p *recordingReservePlugin) Reserve(_ context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) *fwk.Status {
	p.reserves = append(p.reserves, reserveCall{pod: pod.Name, nodeName: nodeName, state: state})
	if p.err != nil {
		return fwk.AsStatus(p.err)
	}
	return nil
}

func (p *recordingReservePlugin) Unreserve(_ context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) {
	p.unreserve = append(p.unreserve, reserveCall{pod: pod.Name, nodeName: nodeName, state: state})
}

// TestReserveLifecycle checks which tasks the predicates plugin runs the
// Reserve plugins for and that every reservation is released once, with the
// node and cycle state it was made with, by Discard, by a failed Reserve or
// at session close, unless the task was dispatched to bind.
func TestReserveLifecycle(t *testing.T) {
	trueValue := true
	tiers := []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: PluginName, EnabledPredicate: &trueValue},
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledJobPipelined: &trueValue},
	}}}

	for _, tc := range []struct {
		name string
		// failReserve makes plugin "b" fail every Reserve.
		failReserve bool
		// run operates on the session; p1 and p2 are pending, r1 runs on n1.
		run func(t *testing.T, ssn *framework.Session, task func(name string) *api.TaskInfo)
		// wantReserves and wantUnreserves are the calls each plugin sees,
		// once the session closed.
		wantReserves, wantUnreserves []reserveCall
	}{{
		name: "Discard unreserves on the allocated node",
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Allocate(task("p1"), ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate: %v", err)
			}
			stmt.Discard()
		},
		wantReserves:   []reserveCall{{pod: "p1", nodeName: "n1"}},
		wantUnreserves: []reserveCall{{pod: "p1", nodeName: "n1"}},
	}, {
		name:        "a failed Reserve unreserves every plugin once",
		failReserve: true,
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Allocate(task("p1"), ssn.Nodes["n1"]); err == nil {
				t.Fatal("Allocate: want the Reserve error, got nil")
			}
			// The allocate action rolls a failed Allocate back.
			if err := stmt.UnAllocate(task("p1")); err != nil {
				t.Fatalf("UnAllocate: %v", err)
			}
		},
		wantUnreserves: []reserveCall{{pod: "p1", nodeName: "n1"}},
	}, {
		// Session.Allocate (backfill) dispatches a task once its job is
		// ready; a task whose Reserve failed must not be.
		name:        "a failed Reserve in Session.Allocate takes the task off the node",
		failReserve: true,
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			if err := ssn.Allocate(task("p1"), ssn.Nodes["n1"]); err == nil {
				t.Fatal("Allocate: want the Reserve error, got nil")
			}
			if got := task("p1"); got.Status != api.Pending || got.NodeName != "" {
				t.Errorf("p1 %s on node %q after the failed Allocate, want Pending on none", got.Status, got.NodeName)
			}
			if _, found := ssn.Nodes["n1"].Tasks[api.PodKey(task("p1").Pod)]; found {
				t.Error("p1 is still on n1 after the failed Allocate")
			}
		},
		wantUnreserves: []reserveCall{{pod: "p1", nodeName: "n1"}},
	}, {
		name: "Pipeline does not reserve",
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Pipeline(task("p1"), "n1", false); err != nil {
				t.Fatalf("Pipeline: %v", err)
			}
			stmt.Discard()
		},
	}, {
		name: "discarding an eviction neither reserves nor unreserves the running pod",
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Evict(task("r1"), "test"); err != nil {
				t.Fatalf("Evict: %v", err)
			}
			stmt.Discard()
		},
	}, {
		name: "session close unreserves an undispatched task, not a binding one",
		run: func(t *testing.T, ssn *framework.Session, task func(string) *api.TaskInfo) {
			committed := framework.NewStatement(ssn)
			if err := committed.Allocate(task("p1"), ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate p1: %v", err)
			}
			committed.Commit()
			if task("p1").Status != api.Binding {
				t.Fatalf("p1 %s after Commit, want Binding", task("p1").Status)
			}
			if err := framework.NewStatement(ssn).Allocate(task("p2"), ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate p2: %v", err)
			}
		},
		wantReserves:   []reserveCall{{pod: "p1", nodeName: "n1"}, {pod: "p2", nodeName: "n1"}},
		wantUnreserves: []reserveCall{{pod: "p2", nodeName: "n1"}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var plugin *PredicatesPlugin
			test := uthelper.TestCommonStruct{
				Name: tc.name,
				Plugins: map[string]framework.PluginBuilder{
					PluginName: func(arguments framework.Arguments) framework.Plugin {
						plugin = New(arguments).(*PredicatesPlugin)
						return plugin
					},
					gang.PluginName: gang.New,
				},
				Pods: []*v1.Pod{
					util.BuildPod("c1", "p1", "", v1.PodPending, api.BuildResourceList("1", "1G"), "pg1", nil, nil),
					util.BuildPod("c1", "p2", "", v1.PodPending, api.BuildResourceList("1", "1G"), "pg2", nil, nil),
					util.BuildPod("c1", "r1", "n1", v1.PodRunning, api.BuildResourceList("1", "1G"), "pg-run", nil, nil),
				},
				Nodes: []*v1.Node{util.BuildNode("n1", api.BuildResourceList("4", "4Gi", api.ScalarResource{Name: "pods", Value: "10"}), nil)},
				PodGroups: []*schedulingv1beta1.PodGroup{
					util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1beta1.PodGroupInqueue),
					util.BuildPodGroup("pg2", "c1", "c1", 1, nil, schedulingv1beta1.PodGroupInqueue),
					util.BuildPodGroup("pg-run", "c1", "c1", 1, nil, schedulingv1beta1.PodGroupRunning),
				},
				Queues: []*schedulingv1beta1.Queue{util.BuildQueue("c1", 1, nil)},
			}
			ssn := test.RegisterSession(tiers, nil)
			defer test.Close()

			a := &recordingReservePlugin{name: "a"}
			b := &recordingReservePlugin{name: "b"}
			if tc.failReserve {
				b.err = errors.New("reserve failed")
			}
			plugin.ReservePlugins = map[string]k8sframework.ReservePlugin{a.name: a, b.name: b}
			task := func(name string) *api.TaskInfo {
				for _, job := range ssn.Jobs {
					for _, task := range job.Tasks {
						if task.Name == name {
							return task
						}
					}
				}
				t.Fatalf("no task %s", name)
				return nil
			}
			states := map[string]fwk.CycleState{}
			for _, name := range []string{"p1", "p2", "r1"} {
				states[name] = ssn.GetCycleState(task(name).UID)
			}

			tc.run(t, ssn, task)
			framework.CloseSession(ssn)

			for _, p := range []*recordingReservePlugin{a, b} {
				wantReserves := tc.wantReserves
				if tc.failReserve && (p == b || len(a.reserves) > 0) {
					// Plugins run in map order: "a" reserves only if it ran first.
					wantReserves = []reserveCall{{pod: "p1", nodeName: "n1"}}
				}
				checkCalls(t, p.name+" Reserve", p.reserves, wantReserves, states)
				checkCalls(t, p.name+" Unreserve", p.unreserve, tc.wantUnreserves, states)
			}

			// The running pod is on its node in the plugin's snapshot whatever
			// happened to it.
			nodeInfo, err := plugin.Handle.SnapshotSharedLister().NodeInfos().Get("n1")
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, podInfo := range nodeInfo.GetPods() {
				found = found || podInfo.GetPod().Name == "r1"
			}
			if !found {
				t.Error("r1 is not on n1 in the predicates snapshot")
			}
		})
	}
}

func checkCalls(t *testing.T, what string, got, want []reserveCall, states map[string]fwk.CycleState) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: got %d calls %+v, want %d %+v", what, len(got), got, len(want), want)
		return
	}
	for i := range want {
		if got[i].pod != want[i].pod || got[i].nodeName != want[i].nodeName {
			t.Errorf("%s call %d: got pod %s on node %q, want pod %s on node %q", what, i, got[i].pod, got[i].nodeName, want[i].pod, want[i].nodeName)
		}
		if got[i].state != states[want[i].pod] {
			t.Errorf("%s call %d: not the cycle state of %s", what, i, want[i].pod)
		}
	}
}
