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

func TestPreemptEvictionCostPricesDRAGPUVictimsAndRespectsOverride(t *testing.T) {
	started := metav1.NewTime(time.Now().Add(-30 * time.Minute))
	mkDRATask := func(name, jobName string, count int64) (*api.JobInfo, *api.TaskInfo) {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: types.UID("uid-" + name)},
			Status:     v1.PodStatus{Phase: v1.PodRunning, StartTime: &started},
		}
		ti := api.NewTaskInfo(pod)
		ti.Status = api.Running
		ti.DRAResreq = map[string]*api.DRAResource{api.DefaultGPUDRADeviceClass: {Count: count}}
		ti.ResourceClaimKeys = []string{"default/" + name + "-gpu"}
		ti.ResourceClaimDRAResreq = map[string]map[string]*api.DRAResource{
			"default/" + name + "-gpu": {api.DefaultGPUDRADeviceClass: {Count: count}},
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

	smallJob, smallTask := mkDRATask("small-dra", "pg-small", 1)
	bigJob, bigTask := mkDRATask("big-dra", "pg-big", 4)
	jobs := map[api.JobID]*api.JobInfo{smallJob.UID: smallJob, bigJob.UID: bigJob}

	// Default configuration: evictionCost=on pairs nvidia.com/gpu with gpu.nvidia.com.
	action := New()
	ssnDefault := &framework.Session{
		Jobs: jobs,
		Configurations: []conf.Configuration{{
			Name: action.Name(),
			Arguments: framework.Arguments{
				evictioncost.ModeKey: string(evictioncost.ModeOn),
			},
		}},
	}
	action.parseArguments(ssnDefault)
	costFn := action.victimCost()
	if costFn == nil {
		t.Fatalf("expected non-nil victimCost when evictionCost=on")
	}
	smallCost, bigCost := costFn(smallTask), costFn(bigTask)
	if !(smallCost > 0 && bigCost > smallCost) {
		t.Fatalf("expected 4-GPU DRA victim cost > 1-GPU DRA victim cost > 0, got small=%v big=%v", smallCost, bigCost)
	}

	// Explicit opt-out: evictionCostDraDeviceClass="" disables DRA GPU pricing.
	actionOptOut := New()
	ssnOptOut := &framework.Session{
		Jobs: jobs,
		Configurations: []conf.Configuration{{
			Name: actionOptOut.Name(),
			Arguments: framework.Arguments{
				evictioncost.ModeKey:              string(evictioncost.ModeOn),
				evictioncost.GPUDRADeviceClassKey: "",
			},
		}},
	}
	actionOptOut.parseArguments(ssnOptOut)
	optOutFn := actionOptOut.victimCost()
	if got := optOutFn(bigTask); got != 0 {
		t.Fatalf("expected 0 cost with evictionCostDraDeviceClass=\"\", got %v", got)
	}
}
