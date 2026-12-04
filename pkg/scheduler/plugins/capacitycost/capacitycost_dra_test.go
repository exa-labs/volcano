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

package capacitycost

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

func TestCapacityCostScoresDRAGPUTasks(t *testing.T) {
	plugin := New(framework.Arguments{
		WeightArg:       20,
		NodeLabelKeyArg: DefaultNodeLabelKey,
		OrderArg:        DefaultOrder,
		ResourceArg:     DefaultResource,
	}).(*capacityCostPlugin)

	mkTask := func(draClass string, count int64) *api.TaskInfo {
		ti := api.NewTaskInfo(&v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "p"},
			Spec: v1.PodSpec{
				Containers: []v1.Container{{
					Name: "work",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			},
		})
		if draClass != "" && count > 0 {
			ti.DRAResreq = map[string]*api.DRAResource{draClass: {Count: count}}
		}
		return ti
	}

	draGPU := mkTask(api.DefaultGPUDRADeviceClass, 1)
	draNICOnly := mkTask("nic.example.com", 1)
	cpuOnly := mkTask("", 0)

	if !plugin.scores(draGPU) {
		t.Fatalf("expected DRA GPU task to be scored by capacitycost")
	}
	if plugin.scores(draNICOnly) {
		t.Fatalf("expected non-GPU DRA task not to be scored by capacitycost")
	}
	if plugin.scores(cpuOnly) {
		t.Fatalf("expected CPU-only task not to be scored by capacitycost")
	}

	// Verify explicit opt-out.
	disabled := New(framework.Arguments{
		WeightArg:         20,
		ResourceArg:       DefaultResource,
		DRADeviceClassArg: "",
	}).(*capacityCostPlugin)
	if disabled.scores(draGPU) {
		t.Fatalf("expected capacitycost with draDeviceClass=\"\" not to score DRA GPU task")
	}
}
