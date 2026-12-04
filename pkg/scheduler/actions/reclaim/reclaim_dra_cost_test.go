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

package reclaim

import (
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"volcano.sh/apis/pkg/apis/scheduling"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/api/evictioncost"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
)

func TestReclaimEvictionCostPricesDRAGPUVictimsAndRespectsOverride(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-30 * time.Minute))
	mkDRATask := func(name, jobName, draClass string, count int64) (*api.JobInfo, *api.TaskInfo) {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("uid-" + name)},
			Status:     v1.PodStatus{Phase: v1.PodRunning, StartTime: &started},
		}
		ti := api.NewTaskInfo(pod)
		ti.Status = api.Running
		ti.DRAResreq = map[string]*api.DRAResource{draClass: {Count: count}}
		ti.ResourceClaimKeys = []string{"default/" + name + "-accel"}
		ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
			"default/" + name + "-accel": {draClass: {Count: count}},
		}
		pg := scheduling.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: jobName},
			Spec:       scheduling.PodGroupSpec{MinMember: 1},
		}
		job := api.NewJobInfo(api.JobID("default/" + jobName))
		job.SetPodGroup(&api.PodGroup{PodGroup: pg})
		ti.Job = job.UID
		job.AddTaskInfo(ti)
		return job, ti
	}

	smallJob, smallTask := mkDRATask("small-dra", "pg-small", api.DefaultGPUDRADeviceClass, 1)
	bigJob, bigTask := mkDRATask("big-dra", "pg-big", api.DefaultGPUDRADeviceClass, 4)
	customJob, customTask := mkDRATask("custom-dra", "pg-custom", "accel.custom.io", 2)
	jobs := map[api.JobID]*api.JobInfo{
		smallJob.UID:  smallJob,
		bigJob.UID:    bigJob,
		customJob.UID: customJob,
	}

	// Default configuration: pairs nvidia.com/gpu with gpu.nvidia.com.
	action := New()
	action.parseArguments(&framework.Session{
		Jobs: jobs,
		Configurations: []conf.Configuration{{
			Name: action.Name(),
			Arguments: framework.Arguments{
				evictioncost.ModeKey: string(evictioncost.ModeOn),
			},
		}},
	})
	if action.evictionCost != evictioncost.ModeOn || action.book == nil {
		t.Fatalf("expected evictionCost=on and non-nil book after parseArguments")
	}
	if smallCost, bigCost := action.book.Cost(smallTask), action.book.Cost(bigTask); !(smallCost > 0 && bigCost > smallCost) {
		t.Fatalf("expected 4-GPU DRA cost > 1-GPU DRA cost > 0, got small=%v big=%v", smallCost, bigCost)
	}
	if got := action.book.Cost(customTask); got != 0 {
		t.Fatalf("expected non-default DRA class cost 0 under default config, got %v", got)
	}

	// Non-default DeviceClass override prices accel.custom.io instead of gpu.nvidia.com.
	actionCustom := New()
	actionCustom.parseArguments(&framework.Session{
		Jobs: jobs,
		Configurations: []conf.Configuration{{
			Name: actionCustom.Name(),
			Arguments: framework.Arguments{
				evictioncost.ModeKey:              string(evictioncost.ModeOn),
				evictioncost.GPUDRADeviceClassKey: "accel.custom.io",
			},
		}},
	})
	if got := actionCustom.book.Cost(customTask); got <= 0 {
		t.Fatalf("expected positive cost for accel.custom.io under explicit override, got %v", got)
	}
	if got := actionCustom.book.Cost(bigTask); got != 0 {
		t.Fatalf("expected 0 cost for gpu.nvidia.com when overridden to accel.custom.io, got %v", got)
	}

	// Explicit empty override disables DRA GPU pricing.
	actionOptOut := New()
	actionOptOut.parseArguments(&framework.Session{
		Jobs: jobs,
		Configurations: []conf.Configuration{{
			Name: actionOptOut.Name(),
			Arguments: framework.Arguments{
				evictioncost.ModeKey:              string(evictioncost.ModeOn),
				evictioncost.GPUDRADeviceClassKey: "",
			},
		}},
	})
	if got := actionOptOut.book.Cost(bigTask); got != 0 {
		t.Fatalf("expected 0 cost with evictionCostGpuDraDeviceClass=\"\", got %v", got)
	}
}
