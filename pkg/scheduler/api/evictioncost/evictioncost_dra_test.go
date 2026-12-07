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

package evictioncost

import (
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"volcano.sh/volcano/pkg/scheduler/api"
)

func draTask(name, uid string, start time.Time, claimKey, draClass string, draCount int64, legacyGPUs string) *api.TaskInfo {
	reqs := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("4"),
		v1.ResourceMemory: resource.MustParse("16Gi"),
	}
	if legacyGPUs != "" {
		reqs[GPUResource] = resource.MustParse(legacyGPUs)
	}
	t0 := metav1.NewTime(start)
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      name,
			UID:       types.UID(uid),
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{{
				Name:      "work",
				Resources: v1.ResourceRequirements{Requests: reqs},
			}},
		},
		Status: v1.PodStatus{StartTime: &t0},
	}
	ti := api.NewTaskInfo(pod)
	ti.Status = api.Running
	if draClass != "" && draCount > 0 {
		ti.DRAResreq = map[string]*api.DRAResource{draClass: {Count: draCount}}
		if claimKey != "" {
			ti.ResourceClaimKeys = []string{claimKey}
			ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
				claimKey: {draClass: {Count: draCount}},
			}
		}
	}
	return ti
}

func TestEvictionCostDRAGangAndSharedClaim(t *testing.T) {
	now := time.Unix(2000, 0)
	started := now.Add(-600 * time.Second)

	legacy := draTask("legacy", "u1", started, "", "", 0, "4")
	dra1 := draTask("dra-1", "u2", started, "default/c1", api.DefaultGPUDRADeviceClass, 2, "")
	dra2 := draTask("dra-2", "u3", started, "default/c2", api.DefaultGPUDRADeviceClass, 2, "")

	legacyFacts, ok := Gang([]*api.TaskInfo{legacy}, GPUResource, float64(now.Unix()))
	if !ok || legacyFacts.GPUs != 4 {
		t.Fatalf("legacyFacts = %+v, ok=%v, want GPUs=4", legacyFacts, ok)
	}
	draFacts, ok := Gang([]*api.TaskInfo{dra1, dra2}, GPUResource, float64(now.Unix()))
	if !ok || draFacts.GPUs != 4 {
		t.Fatalf("draFacts = %+v, ok=%v, want GPUs=4", draFacts, ok)
	}
	if GPUSeconds(draFacts, float64(now.Unix()), DefaultDefaults()) != GPUSeconds(legacyFacts, float64(now.Unix()), DefaultDefaults()) {
		t.Fatalf("4-GPU DRA gang cost (%v) != 4-GPU legacy cost (%v)",
			GPUSeconds(draFacts, float64(now.Unix()), DefaultDefaults()),
			GPUSeconds(legacyFacts, float64(now.Unix()), DefaultDefaults()))
	}

	// Shared claim across 2 gang members counts once (2 GPUs, not 4).
	sharedA := draTask("shared-a", "u4", started, "default/shared", api.DefaultGPUDRADeviceClass, 2, "")
	sharedB := draTask("shared-b", "u5", started, "default/shared", api.DefaultGPUDRADeviceClass, 2, "")
	sharedFacts, _ := Gang([]*api.TaskInfo{sharedA, sharedB}, GPUResource, float64(now.Unix()))
	if sharedFacts.GPUs != 2 {
		t.Fatalf("shared claim gang GPUs = %v, want 2", sharedFacts.GPUs)
	}

	// Explicit empty DRA class disables DRA GPU counting in Book.
	job := &api.JobInfo{
		UID:             "job-dra",
		Namespace:       "default",
		Name:            "job-dra",
		Tasks:           map[api.TaskID]*api.TaskInfo{dra1.UID: dra1},
		TaskStatusIndex: map[api.TaskStatus]api.TasksMap{api.Running: {dra1.UID: dra1}},
	}
	dra1.Job = job.UID
	bookDefault := NewBook(map[api.JobID]*api.JobInfo{job.UID: job}, GPUResource, DefaultDefaults(), now)
	if bookDefault.Cost(dra1) <= 0 {
		t.Fatalf("default Book priced DRA task at %v, want > 0", bookDefault.Cost(dra1))
	}
	bookDisabled := NewBookWithDRA(map[api.JobID]*api.JobInfo{job.UID: job}, GPUResource, "", DefaultDefaults(), now)
	if bookDisabled.Cost(dra1) != 0 {
		t.Fatalf("disabled-DRA Book priced DRA task at %v, want 0", bookDisabled.Cost(dra1))
	}
}
