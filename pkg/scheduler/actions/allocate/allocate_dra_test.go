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

package allocate

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"

	schedulingv1 "volcano.sh/apis/pkg/apis/scheduling/v1beta1"
	"volcano.sh/volcano/cmd/scheduler/app/options"
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

const draDriver = "gpu.example.com"

// draTiers runs gang and predicates with the DRA predicates on.
func draTiers() []conf.Tier {
	trueValue := true
	return []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledPredicate: &trueValue, EnabledJobPipelined: &trueValue, EnabledTaskOrder: &trueValue},
		{Name: predicates.PluginName, EnabledPredicate: &trueValue, Arguments: framework.Arguments{
			predicates.DynamicResourceAllocationEnable: trueValue,
		}},
	}}}
}

func enableDRA(t *testing.T) {
	t.Helper()
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
}

// draClaim is an unallocated claim for one device of draDriver.
func draClaim(name string) *resourcev1.ResourceClaim {
	claim := util.BuildResourceClaim("c1", name,
		[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", draDriver, nil, nil, nil)}, nil, nil)
	claim.UID = types.UID("c1-" + name)
	return claim
}

// draSlice publishes one device of draDriver on node.
func draSlice(node string) *resourcev1.ResourceSlice {
	return util.BuildResourceSlice(node+"-gpu", draDriver, node,
		resourcev1.ResourcePool{Name: node, Generation: 1, ResourceSliceCount: 1},
		[]resourcev1.Device{util.BuildDevice("gpu-0", nil, nil)})
}

func draDeviceClass() *resourcev1.DeviceClass {
	return util.BuildDeviceClass(draDriver, []resourcev1.DeviceSelector{
		{CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == '` + draDriver + `'`}},
	}, nil)
}

// draPod is a pending pod of podGroup with 1 CPU that uses claim.
func draPod(name, podGroup, claim string) *v1.Pod {
	return util.BuildPodWithResourceClaim("c1", name, "", v1.PodPending, api.BuildResourceList("1", "1G"), podGroup, nil, nil,
		[]v1.ResourceClaim{{Name: "gpu", Request: "gpu"}}, []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To(claim)}})
}

func draNode(name string) *v1.Node {
	return util.BuildNode(name, api.BuildResourceList("2", "4Gi", api.ScalarResource{Name: "pods", Value: "10"}), nil)
}

// assertNoPendingClaims fails the test for every claim the session's DRA
// manager still holds a pending allocation for.
func assertNoPendingClaims(t *testing.T, ssn *framework.Session, when string, claims ...*resourcev1.ResourceClaim) {
	t.Helper()
	for _, claim := range claims {
		if ssn.SharedDRAManager().ResourceClaims().ClaimHasPendingAllocation(claim.UID) {
			t.Errorf("%s: claim %s still has a pending allocation", when, claim.Name)
		}
	}
	allocated, err := ssn.SharedDRAManager().ResourceClaims().ListAllAllocatedDevices()
	if err != nil {
		t.Fatalf("ListAllAllocatedDevices: %v", err)
	}
	if allocated.Len() != 0 {
		t.Errorf("%s: want no allocated devices, got %v", when, allocated)
	}
}

// TestAllocateDRAGangPipelinedAcrossSessions schedules a two-pod gang whose
// pods each use a claim for one device. In the first session one node is
// free and the other is held by a terminating pod, so one member is
// allocated and the other pipelined: the gang is pipelined and allocate
// neither commits nor discards its statement. The allocated member's
// Reserve put its claim's allocation in flight in the DRA manager, which
// outlives the session. Once the terminating pod is gone, the next session
// must bind both members; a claim left in flight would fail its pod's
// PrePredicate ("in the process of being allocated") in every later
// session and the gang could never be scheduled.
func TestAllocateDRAGangPipelinedAcrossSessions(t *testing.T) {
	enableDRA(t)

	claim1, claim2 := draClaim("claim1"), draClaim("claim2")
	p1, p2 := draPod("p1", "pg-gang", "claim1"), draPod("p2", "pg-gang", "claim2")
	now := metav1.Now()
	holder := util.BuildPod("c1", "holder", "n2", v1.PodRunning, api.BuildResourceList("2", "2G"), "pg-holder", nil, nil)
	holder.DeletionTimestamp = &now

	test := uthelper.TestCommonStruct{
		Name:           "pipelined DRA gang schedules once the node frees",
		Plugins:        map[string]framework.PluginBuilder{gang.PluginName: gang.New, predicates.PluginName: predicates.New},
		ResourceClaims: []*resourcev1.ResourceClaim{claim1, claim2},
		ResourceSlices: []*resourcev1.ResourceSlice{draSlice("n1"), draSlice("n2")},
		DeviceClasses:  []*resourcev1.DeviceClass{draDeviceClass()},
		PodGroups: []*schedulingv1.PodGroup{
			util.BuildPodGroup("pg-holder", "c1", "c1", 1, nil, schedulingv1.PodGroupRunning),
			util.BuildPodGroup("pg-gang", "c1", "c1", 2, nil, schedulingv1.PodGroupInqueue),
		},
		Pods:   []*v1.Pod{holder, p1, p2},
		Queues: []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:  []*v1.Node{draNode("n1"), draNode("n2")},
	}
	ssn := test.RegisterSession(draTiers(), nil)
	defer test.Close()

	test.Run([]framework.Action{New()})
	gangJob := ssn.Jobs[api.JobID("c1/pg-gang")]
	statuses := map[api.TaskStatus]int{}
	for _, task := range gangJob.Tasks {
		statuses[task.Status]++
	}
	if statuses[api.Allocated] != 1 || statuses[api.Pipelined] != 1 {
		t.Fatalf("first session: want one member allocated and one pipelined, got %v", statuses)
	}
	if err := test.CheckBind(0); err != nil {
		t.Fatalf("first session: %v", err)
	}

	test.SchedulerCache().DeletePod(holder)
	ssn = test.ReopenSession(draTiers(), nil)
	assertNoPendingClaims(t, ssn, "after the pipelined gang's session closed", claim1, claim2)

	test.Run([]framework.Action{New()})
	test.ExpectBindsNum, test.MinimalBindCheck = 2, true
	test.ExpectTaskStatusNums = map[api.JobID]map[api.TaskStatus]int{"c1/pg-gang": {api.Binding: 2}}
	if err := test.CheckBind(1); err != nil {
		t.Errorf("second session: %v", err)
	}
	if err := test.CheckTaskStatusNums(1); err != nil {
		t.Errorf("second session: %v", err)
	}
}

// TestAllocateDRAPreBindFailureReleasesClaims binds a pod with two claims
// while the API server refuses every claim write. The DRA plugin's PreBind
// fails on the first claim with both claims' allocations still in flight;
// only the failed PreBinder's own rollback releases them. Left in flight,
// they fail the pod's every later PrePredicate.
func TestAllocateDRAPreBindFailureReleasesClaims(t *testing.T) {
	enableDRA(t)

	claim1, claim2 := draClaim("claim1"), draClaim("claim2")
	pod := draPod("p1", "pg1", "claim1")
	pod.Spec.ResourceClaims = append(pod.Spec.ResourceClaims, v1.PodResourceClaim{Name: "gpu2", ResourceClaimName: ptr.To("claim2")})
	pod.Spec.Containers[0].Resources.Claims = append(pod.Spec.Containers[0].Resources.Claims, v1.ResourceClaim{Name: "gpu2", Request: "gpu"})
	slice := draSlice("n1")
	slice.Spec.Devices = append(slice.Spec.Devices, util.BuildDevice("gpu-1", nil, nil))

	test := uthelper.TestCommonStruct{
		Name:           "failed PreBind releases the pod's claims",
		Plugins:        map[string]framework.PluginBuilder{gang.PluginName: gang.New, predicates.PluginName: predicates.New},
		ResourceClaims: []*resourcev1.ResourceClaim{claim1, claim2},
		ResourceSlices: []*resourcev1.ResourceSlice{slice},
		DeviceClasses:  []*resourcev1.DeviceClass{draDeviceClass()},
		PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods:           []*v1.Pod{pod},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{draNode("n1")},
	}
	ssn := test.RegisterSession(draTiers(), nil)
	defer test.Close()
	var refused atomic.Int32
	ssn.KubeClient().(*fake.Clientset).PrependReactor("update", "resourceclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		refused.Add(1)
		return true, nil, errors.New("claim write refused")
	})

	test.Run([]framework.Action{New()})
	claims := ssn.SharedDRAManager().ResourceClaims()
	if err := wait.PollUntilContextTimeout(context.Background(), 10*time.Millisecond, 10*time.Second, true, func(context.Context) (bool, error) {
		return refused.Load() > 0 && !claims.ClaimHasPendingAllocation(claim1.UID) && !claims.ClaimHasPendingAllocation(claim2.UID), nil
	}); err != nil {
		t.Fatalf("after %d refused claim writes, claim1 pending %v, claim2 pending %v: %v", refused.Load(),
			claims.ClaimHasPendingAllocation(claim1.UID), claims.ClaimHasPendingAllocation(claim2.UID), err)
	}
}

// TestAllocateDRAStatementLifecycle drives one pod with a claim through
// Statement and Session operations and checks what each leaves in the DRA
// manager and on the pod.
func TestAllocateDRAStatementLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		// minMember is the pod group's minimum, 1 unless the case needs the
		// job to stay not ready.
		minMember int32
		// run operates on the task in the session, with its PrePredicate and
		// Predicate on n1 already run.
		run func(t *testing.T, ssn *framework.Session, task *api.TaskInfo, claim *resourcev1.ResourceClaim)
	}{{
		// Statement.Pipeline does not set the pod's node: Reserve would look
		// up the claim's allocation for node "" and fail, and a pipelined
		// task is not bound in this session anyway.
		name: "Pipeline does not reserve",
		run: func(t *testing.T, ssn *framework.Session, task *api.TaskInfo, claim *resourcev1.ResourceClaim) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Pipeline(task, "n1", false); err != nil {
				t.Fatalf("Pipeline: %v", err)
			}
			assertNoPendingClaims(t, ssn, "after Pipeline", claim)
			stmt.Commit()
		},
	}, {
		name: "Discard releases what Allocate reserved",
		run: func(t *testing.T, ssn *framework.Session, task *api.TaskInfo, claim *resourcev1.ResourceClaim) {
			stmt := framework.NewStatement(ssn)
			if err := stmt.Allocate(task, ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate: %v", err)
			}
			if !ssn.SharedDRAManager().ResourceClaims().ClaimHasPendingAllocation(claim.UID) {
				t.Fatal("Allocate did not reserve the claim")
			}
			if task.Pod.Spec.NodeName != "n1" {
				t.Errorf("after Allocate: pod node %q, want n1", task.Pod.Spec.NodeName)
			}
			stmt.Discard()
			assertNoPendingClaims(t, ssn, "after Discard", claim)
			if task.Pod.Spec.NodeName != "" {
				t.Errorf("after Discard: pod node %q, want none", task.Pod.Spec.NodeName)
			}
		},
	}, {
		// The statement of a job that is not ready is left neither committed
		// nor discarded; closing the session releases its reservations.
		name:      "closing the session releases an uncommitted Allocate",
		minMember: 2,
		run: func(t *testing.T, ssn *framework.Session, task *api.TaskInfo, claim *resourcev1.ResourceClaim) {
			if err := framework.NewStatement(ssn).Allocate(task, ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate: %v", err)
			}
		},
	}, {
		// Session.Allocate (backfill) dispatches only once the job is ready.
		name:      "closing the session releases an undispatched Session.Allocate",
		minMember: 2,
		run: func(t *testing.T, ssn *framework.Session, task *api.TaskInfo, claim *resourcev1.ResourceClaim) {
			if err := ssn.Allocate(task, ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Allocate: %v", err)
			}
			if task.Status != api.Allocated {
				t.Fatalf("task %s, want Allocated", task.Status)
			}
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			enableDRA(t)
			minMember := tc.minMember
			if minMember == 0 {
				minMember = 1
			}
			claim := draClaim("claim1")
			pod := draPod("p1", "pg1", "claim1")
			pods := []*v1.Pod{pod}
			if minMember > 1 {
				pods = append(pods, draPod("p2", "pg1", "claim2"))
			}
			test := uthelper.TestCommonStruct{
				Name:           tc.name,
				Plugins:        map[string]framework.PluginBuilder{gang.PluginName: gang.New, predicates.PluginName: predicates.New},
				ResourceClaims: []*resourcev1.ResourceClaim{claim, draClaim("claim2")},
				ResourceSlices: []*resourcev1.ResourceSlice{draSlice("n1")},
				DeviceClasses:  []*resourcev1.DeviceClass{draDeviceClass()},
				PodGroups:      []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", minMember, nil, schedulingv1.PodGroupInqueue)},
				Pods:           pods,
				Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
				Nodes:          []*v1.Node{draNode("n1")},
			}
			ssn := test.RegisterSession(draTiers(), nil)
			defer test.Close()

			task := ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(pod.UID)]
			if err := ssn.PrePredicateFn(task); err != nil {
				t.Fatalf("PrePredicate: %v", err)
			}
			if err := ssn.PredicateFn(task, ssn.Nodes["n1"]); err != nil {
				t.Fatalf("Predicate: %v", err)
			}
			tc.run(t, ssn, task, claim)
			// The pod the cache got from the informer is shared with every
			// session: placing the task must not write to it.
			if pod.Spec.NodeName != "" {
				t.Errorf("the informer's pod was given node %q", pod.Spec.NodeName)
			}

			ssn = test.ReopenSession(draTiers(), nil)
			assertNoPendingClaims(t, ssn, "after the session closed", claim)
			task = ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(pod.UID)]
			if err := ssn.PrePredicateFn(task); err != nil {
				t.Errorf("PrePredicate in the next session: %v", err)
			}
		})
	}
}
