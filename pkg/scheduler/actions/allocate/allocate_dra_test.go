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
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"k8s.io/component-base/featuregate"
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

// draTiers runs gang and predicates, with the DRA predicates argument set
// to draEnable.
func draTiers(draEnable bool) []conf.Tier {
	trueValue := true
	return []conf.Tier{{Plugins: []conf.PluginOption{
		{Name: gang.PluginName, EnabledJobReady: &trueValue, EnabledPredicate: &trueValue, EnabledJobPipelined: &trueValue, EnabledTaskOrder: &trueValue},
		{Name: predicates.PluginName, EnabledPredicate: &trueValue, Arguments: framework.Arguments{
			predicates.DynamicResourceAllocationEnable: draEnable,
		}},
	}}}
}

// explicitClaimCase is one pod referencing an existing claim for one device
// of gpu.example.com on node n1, whose only GPU is that device.
func explicitClaimCase(device resourcev1.Device) uthelper.TestCommonStruct {
	return uthelper.TestCommonStruct{
		Plugins: map[string]framework.PluginBuilder{gang.PluginName: gang.New, predicates.PluginName: predicates.New},
		ResourceClaims: []*resourcev1.ResourceClaim{
			util.BuildResourceClaim("c1", "claim1",
				[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.example.com", nil, nil, nil)}, nil, nil),
		},
		ResourceSlices: []*resourcev1.ResourceSlice{
			util.BuildResourceSlice("n1-slice1", "gpu.example.com", "n1",
				resourcev1.ResourcePool{Name: "gpu-worker", Generation: 1, ResourceSliceCount: 1}, []resourcev1.Device{device}),
		},
		DeviceClasses: []*resourcev1.DeviceClass{
			util.BuildDeviceClass("gpu.example.com", []resourcev1.DeviceSelector{
				{CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == 'gpu.example.com'`}},
			}, nil),
		},
		PodGroups: []*schedulingv1.PodGroup{util.BuildPodGroup("pg1", "c1", "c1", 1, nil, schedulingv1.PodGroupInqueue)},
		Pods: []*v1.Pod{
			util.BuildPodWithResourceClaim("c1", "p1", "", v1.PodPending, api.BuildResourceList("1", "1G"), "pg1", nil, nil,
				[]v1.ResourceClaim{{Name: "gpu", Request: "gpu"}}, []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To("claim1")}}),
		},
		Queues:         []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
		Nodes:          []*v1.Node{util.BuildNode("n1", api.BuildResourceList("2", "4Gi", api.ScalarResource{Name: "pods", Value: "10"}), nil)},
		ExpectBindMap:  map[string]string{"c1/p1": "n1"},
		ExpectBindsNum: 1,
	}
}

func setDRAServerOptions() {
	options.ServerOpts = &options.ServerOption{
		MinNodesToFind:             100,
		MinPercentageOfNodesToFind: 5,
		PercentageOfNodesToFind:    100,
	}
}

// TestAllocateWithDRABindingConditions binds a pod with an ordinary
// explicit claim to a device with binding conditions. The DRA plugin's
// PreBind then records a BindingConditionsPending event and two
// binding-conditions metrics, which the scheduler must provide.
func TestAllocateWithDRABindingConditions(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAResourceClaimDeviceStatus, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRADeviceBindingConditions, true)
	setDRAServerOptions()

	device := util.BuildDevice("gpu-1", nil, nil)
	device.BindingConditions = []string{"attached"}
	device.BindingFailureConditions = []string{"failed"}
	test := explicitClaimCase(device)
	test.Name = "explicit claim bound to a device with binding conditions"
	ssn := test.RegisterSession(draTiers(true), nil)
	defer test.Close()

	client := ssn.KubeClient().(*fake.Clientset)
	// The fake clientset sets no resourceVersion, and the DRA manager's
	// assume cache drops informer updates of objects without a newer one.
	// Number the claim writes after the fixture's "1", so the device status
	// the driver reports reaches the cache as it does in a cluster.
	var version atomic.Int64
	version.Store(1)
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
		claim.ResourceVersion = strconv.FormatInt(version.Add(1), 10)
		return false, nil, nil
	})
	// Play the driver: once the scheduler writes the allocation, report the
	// allocated device attached, so the binding conditions are met at once.
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
		if action.GetSubresource() != "status" || claim.Status.Allocation == nil {
			return false, nil, nil
		}
		claim.Status.Devices = nil
		for _, result := range claim.Status.Allocation.Devices.Results {
			claim.Status.Devices = append(claim.Status.Devices, resourcev1.AllocatedDeviceStatus{
				Driver: result.Driver,
				Pool:   result.Pool,
				Device: result.Device,
				Conditions: []metav1.Condition{{
					Type:               "attached",
					Status:             metav1.ConditionTrue,
					Reason:             "Attached",
					LastTransitionTime: metav1.Now(),
				}},
			})
		}
		return false, nil, nil
	})

	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	claim, err := client.ResourceV1().ResourceClaims("c1").Get(context.Background(), "claim1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get claim: %v", err)
	}
	if claim.Status.Allocation == nil || len(claim.Status.Allocation.Devices.Results) != 1 ||
		len(claim.Status.Allocation.Devices.Results[0].BindingConditions) == 0 {
		t.Fatalf("want claim1 allocated one device with binding conditions, got %+v", claim.Status.Allocation)
	}
	// PreBind announces the wait through the session's recorder.
	recorder := ssn.EventRecorder().(*record.FakeRecorder)
	var events []string
	for drained := false; !drained; {
		select {
		case event := <-recorder.Events:
			events = append(events, event)
		default:
			drained = true
		}
	}
	if !slices.ContainsFunc(events, func(event string) bool { return strings.Contains(event, "BindingConditionsPending") }) {
		t.Errorf("want a BindingConditionsPending event, got %q", events)
	}
}

// TestAllocateWithDRAPreBindFailure checks that a PreBind the DRA plugin
// fails releases what the pod's scheduling cycle reserved: the claims'
// pending allocations in the DRA manager and any reservation already
// written, so the pod can be scheduled again.
//   - A claim write fails: the pod has two explicit claims and every claim
//     write is refused, so PreBind fails on the first claim with the
//     second one's allocation still pending. Left pending, it rejects the
//     pod's every later PrePredicate as "in the process of being
//     allocated".
//   - The driver reports a binding failure: PreBind writes the allocation
//     and the reservation, then the device's binding failure condition
//     comes up. Left in place, the claim stays reserved for a pod that was
//     not bound.
func TestAllocateWithDRAPreBindFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		// gates are turned on beside DynamicResourceAllocation.
		gates []featuregate.Feature
		// setup changes the fixture and returns the error PreBind must fail
		// with.
		setup func(test *uthelper.TestCommonStruct) string
		// prepare adds the fake API server's reactors.
		prepare func(client *fake.Clientset)
		// check runs once the bind failed.
		check func(t *testing.T, ssn *framework.Session, client *fake.Clientset, task *api.TaskInfo)
	}{{
		name: "a claim write fails",
		setup: func(test *uthelper.TestCommonStruct) string {
			test.ResourceSlices[0].Spec.Devices = append(test.ResourceSlices[0].Spec.Devices, util.BuildDevice("gpu-2", nil, nil))
			claim2 := test.ResourceClaims[0].DeepCopy()
			claim2.Name, claim2.UID = "claim2", "c1-claim2"
			test.ResourceClaims = append(test.ResourceClaims, claim2)
			pod := test.Pods[0]
			pod.Spec.ResourceClaims = append(pod.Spec.ResourceClaims, v1.PodResourceClaim{Name: "gpu2", ResourceClaimName: ptr.To("claim2")})
			pod.Spec.Containers[0].Resources.Claims = append(pod.Spec.Containers[0].Resources.Claims, v1.ResourceClaim{Name: "gpu2", Request: "gpu"})
			return "claim write refused"
		},
		prepare: func(client *fake.Clientset) {
			client.PrependReactor("update", "resourceclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("claim write refused")
			})
		},
		check: func(t *testing.T, ssn *framework.Session, client *fake.Clientset, task *api.TaskInfo) {
			for _, uid := range []types.UID{"c1-claim1", "c1-claim2"} {
				if pending := ssn.SharedDRAManager().ResourceClaims().GetPendingAllocation(uid); pending != nil {
					t.Errorf("claim %s: allocation still pending after the failed PreBind: %+v", uid, pending)
				}
			}
			if err := ssn.PrePredicateFn(task); err != nil {
				t.Errorf("the pod's next PrePredicate: %v", err)
			}
		},
	}, {
		name:  "the driver reports a binding failure",
		gates: []featuregate.Feature{features.DRAResourceClaimDeviceStatus, features.DRADeviceBindingConditions},
		setup: func(test *uthelper.TestCommonStruct) string {
			device := &test.ResourceSlices[0].Spec.Devices[0]
			device.BindingConditions = []string{"attached"}
			device.BindingFailureConditions = []string{"failed"}
			return "device binding failed"
		},
		prepare: func(client *fake.Clientset) {
			// Number the claim writes after the fixture's "1" so they reach
			// the assume cache (TestAllocateWithDRABindingConditions), and
			// play the driver: report every allocated device failed.
			var version atomic.Int64
			version.Store(1)
			client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
				claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
				claim.ResourceVersion = strconv.FormatInt(version.Add(1), 10)
				if action.GetSubresource() != "status" || claim.Status.Allocation == nil {
					return false, nil, nil
				}
				claim.Status.Devices = nil
				for _, result := range claim.Status.Allocation.Devices.Results {
					claim.Status.Devices = append(claim.Status.Devices, resourcev1.AllocatedDeviceStatus{
						Driver: result.Driver,
						Pool:   result.Pool,
						Device: result.Device,
						Conditions: []metav1.Condition{{
							Type:               "failed",
							Status:             metav1.ConditionTrue,
							Reason:             "Failed",
							LastTransitionTime: metav1.Now(),
						}},
					})
				}
				return false, nil, nil
			})
		},
		check: func(t *testing.T, ssn *framework.Session, client *fake.Clientset, task *api.TaskInfo) {
			claim, err := client.ResourceV1().ResourceClaims("c1").Get(context.Background(), "claim1", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get claim: %v", err)
			}
			if claim.Status.Allocation == nil {
				t.Fatal("claim1 was never allocated: the binding failure was not what failed PreBind")
			}
			if len(claim.Status.ReservedFor) != 0 {
				t.Errorf("claim1 still reserved for %+v after the failed PreBind", claim.Status.ReservedFor)
			}
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
			for _, gate := range tc.gates {
				featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, gate, true)
			}
			setDRAServerOptions()

			test := explicitClaimCase(util.BuildDevice("gpu-1", nil, nil))
			test.Name = tc.name
			test.ResourceClaims[0].UID = "c1-claim1"
			wantErr := tc.setup(&test)
			test.ExpectBindMap, test.ExpectBindsNum = map[string]string{}, 0
			ssn := test.RegisterSession(draTiers(true), nil)
			defer test.Close()
			client := ssn.KubeClient().(*fake.Clientset)
			tc.prepare(client)

			test.Run([]framework.Action{New()})
			// The bind runs in the background; it reports the failed PreBind
			// once every pre-binder it ran is rolled back.
			recorder := ssn.EventRecorder().(*record.FakeRecorder)
			var events []string
			for failed := false; !failed; {
				select {
				case event := <-recorder.Events:
					events = append(events, event)
					failed = strings.Contains(event, "FailedScheduling")
				case <-time.After(30 * time.Second):
					t.Fatalf("no FailedScheduling event; got %q", events)
				}
			}
			if last := events[len(events)-1]; !strings.Contains(last, wantErr) {
				t.Fatalf("PreBind failed for another reason than %q: %s", wantErr, last)
			}
			if err := test.CheckBind(0); err != nil {
				t.Error(err)
			}
			task := ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(test.Pods[0].UID)]
			tc.check(t, ssn, client, task)
		})
	}
}

// TestAllocateWithDRAArgumentOff runs the whole allocate and bind flow with
// the DRA feature gate on and predicate.DynamicResourceAllocationEnable
// false. The scheduler then treats resource claims as it does with the
// gate off: the pod binds without its claim being allocated, the scheduler
// writes no claim, and its bind context carries no PreBind state for the
// DRA plugin to complete.
func TestAllocateWithDRAArgumentOff(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	setDRAServerOptions()

	test := explicitClaimCase(util.BuildDevice("gpu-1", nil, nil))
	test.Name = "explicit claim with the DRA argument off"
	ssn := test.RegisterSession(draTiers(false), nil)
	defer test.Close()

	job := ssn.Jobs[api.JobID("c1/pg1")]
	task := job.Tasks[api.TaskID(test.Pods[0].UID)]
	if bindCtx := ssn.CreateBindContext(task); len(bindCtx.Extensions) != 0 {
		t.Errorf("bind context extensions with DRA off: want none, got %v", bindCtx.Extensions)
	}

	client := ssn.KubeClient().(*fake.Clientset)
	fixtureActions := len(client.Actions())
	test.Run([]framework.Action{New()})
	if err := test.CheckBind(0); err != nil {
		t.Fatal(err)
	}
	for _, action := range client.Actions()[fixtureActions:] {
		if action.GetResource().Resource == "resourceclaims" && action.GetVerb() != "get" && action.GetVerb() != "list" && action.GetVerb() != "watch" {
			t.Errorf("scheduler wrote a claim with DRA off: %s %s", action.GetVerb(), action.GetSubresource())
		}
	}
	claim, err := client.ResourceV1().ResourceClaims("c1").Get(context.Background(), "claim1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get claim: %v", err)
	}
	if claim.Status.Allocation != nil || len(claim.Status.ReservedFor) != 0 {
		t.Errorf("claim1 changed with DRA off: %+v", claim.Status)
	}
}

// TestAllocateDRAPipelinedStatementUnreservesOnSessionClose verifies that DRA
// reservations taken during a session for tasks that are never dispatched to
// bind (either an uncommitted pipelined gang in allocate, or a committed
// Statement.Pipeline in preempt/reclaim) are unreserved when the session
// closes. Otherwise the claim stays permanently in inFlightAllocations
// ("is in the process of being allocated") and the node's devices leak in
// SharedDRAManager even after the pod is deleted.
func TestAllocateDRAPipelinedStatementUnreservesOnSessionClose(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	setDRAServerOptions()

	t.Run("pipelined gang in allocate", func(t *testing.T) {
		claim1 := util.BuildResourceClaim("c1", "claim1",
			[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.example.com", nil, nil, nil)}, nil, nil)
		claim1.UID = "c1-claim1"
		claim2 := util.BuildResourceClaim("c1", "claim2",
			[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.example.com", nil, nil, nil)}, nil, nil)
		claim2.UID = "c1-claim2"

		now := metav1.Now()
		holder := util.BuildPod("c1", "holder", "n2", v1.PodRunning, api.BuildResourceList("2", "2G"), "pg-holder", nil, nil)
		holder.DeletionTimestamp = &now

		p1 := util.BuildPodWithResourceClaim("c1", "p1", "", v1.PodPending, api.BuildResourceList("1", "1G"), "pg-gang", nil, nil,
			[]v1.ResourceClaim{{Name: "gpu", Request: "gpu"}}, []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To("claim1")}})
		p2 := util.BuildPodWithResourceClaim("c1", "p2", "", v1.PodPending, api.BuildResourceList("1", "1G"), "pg-gang", nil, nil,
			[]v1.ResourceClaim{{Name: "gpu", Request: "gpu"}}, []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To("claim2")}})

		test := uthelper.TestCommonStruct{
			Name:           "pipelined DRA gang releases reservations at session close",
			Plugins:        map[string]framework.PluginBuilder{gang.PluginName: gang.New, predicates.PluginName: predicates.New},
			ResourceClaims: []*resourcev1.ResourceClaim{claim1, claim2},
			ResourceSlices: []*resourcev1.ResourceSlice{
				util.BuildResourceSlice("n1-slice1", "gpu.example.com", "n1",
					resourcev1.ResourcePool{Name: "n1", Generation: 1, ResourceSliceCount: 1},
					[]resourcev1.Device{util.BuildDevice("gpu-0", nil, nil)}),
				util.BuildResourceSlice("n2-slice1", "gpu.example.com", "n2",
					resourcev1.ResourcePool{Name: "n2", Generation: 1, ResourceSliceCount: 1},
					[]resourcev1.Device{util.BuildDevice("gpu-0", nil, nil)}),
			},
			DeviceClasses: []*resourcev1.DeviceClass{
				util.BuildDeviceClass("gpu.example.com", []resourcev1.DeviceSelector{
					{CEL: &resourcev1.CELDeviceSelector{Expression: `device.driver == 'gpu.example.com'`}},
				}, nil),
			},
			PodGroups: []*schedulingv1.PodGroup{
				util.BuildPodGroup("pg-holder", "c1", "c1", 1, nil, schedulingv1.PodGroupRunning),
				util.BuildPodGroup("pg-gang", "c1", "c1", 2, nil, schedulingv1.PodGroupInqueue),
			},
			Pods:   []*v1.Pod{holder, p1, p2},
			Queues: []*schedulingv1.Queue{util.BuildQueue("c1", 1, nil)},
			Nodes: []*v1.Node{
				util.BuildNode("n1", api.BuildResourceList("2", "4Gi", api.ScalarResource{Name: "pods", Value: "10"}), nil),
				util.BuildNode("n2", api.BuildResourceList("2", "4Gi", api.ScalarResource{Name: "pods", Value: "10"}), nil),
			},
			ExpectBindMap:  map[string]string{},
			ExpectBindsNum: 0,
		}

		ssn := test.RegisterSession(draTiers(true), nil)
		defer test.Close()
		draMgr := ssn.SharedDRAManager()
		test.Run([]framework.Action{New()})

		gangJob := ssn.Jobs[api.JobID("c1/pg-gang")]
		t1 := gangJob.Tasks[api.TaskID(p1.UID)]
		t2 := gangJob.Tasks[api.TaskID(p2.UID)]
		if t1.Status != api.Allocated || t2.Status != api.Pipelined {
			t.Fatalf("expected p1=Allocated and p2=Pipelined before CloseSession, got p1=%s p2=%s", t1.Status, t2.Status)
		}

		// Closing the session must unreserve p1 even though allocate neither
		// committed nor discarded the pipelined gang's statement.
		framework.CloseSession(ssn)

		for _, uid := range []types.UID{claim1.UID, claim2.UID} {
			if pending := draMgr.ResourceClaims().GetPendingAllocation(uid); pending != nil {
				t.Errorf("claim %s still inFlightAllocations after pipelined gang session closed: %+v", uid, pending)
			}
		}
		allocated, err := draMgr.ResourceClaims().ListAllAllocatedDevices()
		if err != nil {
			t.Fatalf("ListAllAllocatedDevices: %v", err)
		}
		if allocated.Len() != 0 {
			t.Errorf("leaked allocated DRA devices after pipelined gang session closed: want 0, got %d (%v)", allocated.Len(), allocated)
		}
	})

	t.Run("committed Statement.Pipeline", func(t *testing.T) {
		test := explicitClaimCase(util.BuildDevice("gpu-1", nil, nil))
		test.Name = "committed pipeline releases DRA reservation at session close"
		test.ResourceClaims[0].UID = "c1-claim1"
		ssn := test.RegisterSession(draTiers(true), nil)
		defer test.Close()
		draMgr := ssn.SharedDRAManager()

		task := ssn.Jobs[api.JobID("c1/pg1")].Tasks[api.TaskID(test.Pods[0].UID)]
		if err := ssn.PrePredicateFn(task); err != nil {
			t.Fatalf("PrePredicateFn: %v", err)
		}
		if err := ssn.PredicateFn(task, ssn.Nodes["n1"]); err != nil {
			t.Fatalf("PredicateFn: %v", err)
		}
		stmt := framework.NewStatement(ssn)
		if err := stmt.Pipeline(task, "n1", true); err != nil {
			t.Fatalf("Pipeline: %v", err)
		}
		stmt.Commit()
		framework.CloseSession(ssn)

		if pending := draMgr.ResourceClaims().GetPendingAllocation("c1-claim1"); pending != nil {
			t.Errorf("claim1 still inFlightAllocations after committed Pipeline session closed: %+v", pending)
		}
		allocated, err := draMgr.ResourceClaims().ListAllAllocatedDevices()
		if err != nil {
			t.Fatalf("ListAllAllocatedDevices: %v", err)
		}
		if allocated.Len() != 0 {
			t.Errorf("leaked allocated DRA devices after committed Pipeline session closed: want 0, got %d (%v)", allocated.Len(), allocated)
		}
	})
}
