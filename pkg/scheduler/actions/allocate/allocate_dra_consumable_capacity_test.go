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
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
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
	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/cache"
	"volcano.sh/volcano/pkg/scheduler/conf"
	"volcano.sh/volcano/pkg/scheduler/framework"
	"volcano.sh/volcano/pkg/scheduler/plugins/gang"
	"volcano.sh/volcano/pkg/scheduler/plugins/predicates"
	"volcano.sh/volcano/pkg/scheduler/uthelper"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func buildConsumableClaim(namespace, name, uid, className string, capName resourcev1.QualifiedName, qty string) *resourcev1.ResourceClaim {
	req := util.BuildDeviceRequest("bw", className, nil, nil, nil)
	req.Exactly.Capacity = &resourcev1.CapacityRequirements{
		Requests: map[resourcev1.QualifiedName]resource.Quantity{
			capName: resource.MustParse(qty),
		},
	}
	claim := util.BuildResourceClaim(namespace, name, []resourcev1.DeviceRequest{req}, nil, nil)
	claim.UID = types.UID(uid)
	return claim
}

// TestAllocateWithDRAConsumableCapacity verifies that Volcano's allocate action
// and predicates dynamicresources plugin honor DRAConsumableCapacity:
//   - Two pods sharing a consumable-capacity device fit and receive distinct ShareIDs.
//   - A third pod whose request exceeds remaining capacity stays Pending.
//   - Freeing one pod and its claim allows the third pod to bind in a later session.
func TestAllocateWithDRAConsumableCapacity(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAConsumableCapacity, true)
	setDRAServerOptions()

	const (
		ns        = "c1"
		driver    = "netbw.example.com"
		className = "netbw.example.com"
		capName   = resourcev1.QualifiedName("bandwidth")
	)

	device := resourcev1.Device{
		Name:                     "nic-0",
		AllowMultipleAllocations: ptr.To(true),
		Capacity: map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{
			capName: {
				Value: resource.MustParse("10G"),
				RequestPolicy: &resourcev1.CapacityRequestPolicy{
					Default: ptr.To(resource.MustParse("1G")),
					ValidRange: &resourcev1.CapacityRequestPolicyRange{
						Min:  ptr.To(resource.MustParse("1G")),
						Max:  ptr.To(resource.MustParse("10G")),
						Step: ptr.To(resource.MustParse("1G")),
					},
				},
			},
		},
	}

	claim1 := buildConsumableClaim(ns, "claim1", "uid-claim1", className, capName, "4G")
	claim2 := buildConsumableClaim(ns, "claim2", "uid-claim2", className, capName, "4G")
	claim3 := buildConsumableClaim(ns, "claim3", "uid-claim3", className, capName, "4G")

	p1 := util.BuildPodWithResourceClaim(ns, "p1", "", v1.PodPending, api.BuildResourceList("1", "1Gi"), "pg1", nil, nil,
		[]v1.ResourceClaim{{Name: "bw", Request: "bw"}}, []v1.PodResourceClaim{{Name: "bw", ResourceClaimName: ptr.To("claim1")}})
	p2 := util.BuildPodWithResourceClaim(ns, "p2", "", v1.PodPending, api.BuildResourceList("1", "1Gi"), "pg2", nil, nil,
		[]v1.ResourceClaim{{Name: "bw", Request: "bw"}}, []v1.PodResourceClaim{{Name: "bw", ResourceClaimName: ptr.To("claim2")}})
	p3 := util.BuildPodWithResourceClaim(ns, "p3", "", v1.PodPending, api.BuildResourceList("1", "1Gi"), "pg3", nil, nil,
		[]v1.ResourceClaim{{Name: "bw", Request: "bw"}}, []v1.PodResourceClaim{{Name: "bw", ResourceClaimName: ptr.To("claim3")}})

	binder := util.NewFakeBinder(4)
	evictor := util.NewFakeEvictor(0)
	stop := make(chan struct{})
	defer close(stop)

	sc := cache.NewCustomMockSchedulerCache("utmock-scheduler", binder, evictor, &util.FakeStatusUpdater{}, nil, nil)
	client := sc.Client().(*fake.Clientset)

	// Bump ResourceVersion on claim writes so the assume cache accepts informer updates.
	var version atomic.Int64
	version.Store(1)
	client.PrependReactor("update", "resourceclaims", func(action k8stesting.Action) (bool, runtime.Object, error) {
		claim := action.(k8stesting.UpdateAction).GetObject().(*resourcev1.ResourceClaim)
		claim.ResourceVersion = strconv.FormatInt(version.Add(1), 10)
		return false, nil, nil
	})

	ctx := context.Background()
	dc := util.BuildDeviceClass(className, []resourcev1.DeviceSelector{
		{CEL: &resourcev1.CELDeviceSelector{Expression: "device.driver == 'netbw.example.com'"}},
	}, nil)
	if _, err := client.ResourceV1().DeviceClasses().Create(ctx, dc, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create DeviceClass: %v", err)
	}
	for _, claim := range []*resourcev1.ResourceClaim{claim1, claim2, claim3} {
		if _, err := client.ResourceV1().ResourceClaims(ns).Create(ctx, claim, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create ResourceClaim %s: %v", claim.Name, err)
		}
	}
	slice := util.BuildResourceSlice("n1-netbw", driver, "n1",
		resourcev1.ResourcePool{Name: "n1", Generation: 1, ResourceSliceCount: 1},
		[]resourcev1.Device{device})
	if _, err := client.ResourceV1().ResourceSlices().Create(ctx, slice, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create ResourceSlice: %v", err)
	}

	sc.Run(stop)
	sc.WaitForCacheSync(stop)

	if err := sc.AddOrUpdateNode(util.BuildNode("n1", api.BuildResourceList("8", "16Gi", api.ScalarResource{Name: "pods", Value: "20"}), nil)); err != nil {
		t.Fatalf("AddOrUpdateNode: %v", err)
	}
	for _, pod := range []*v1.Pod{p1, p2, p3} {
		sc.AddPod(pod)
	}
	for _, pg := range []*schedulingv1.PodGroup{
		util.BuildPodGroup("pg1", ns, "q1", 1, nil, schedulingv1.PodGroupInqueue),
		util.BuildPodGroup("pg2", ns, "q1", 1, nil, schedulingv1.PodGroupInqueue),
		util.BuildPodGroup("pg3", ns, "q1", 1, nil, schedulingv1.PodGroupInqueue),
	} {
		sc.AddPodGroupV1beta1(pg)
	}
	sc.AddQueueV1beta1(util.BuildQueue("q1", 1, nil))

	uthelper.RegisterPlugins(map[string]framework.PluginBuilder{
		gang.PluginName:       gang.New,
		predicates.PluginName: predicates.New,
	})
	defer framework.CleanupPluginBuilders()

	tiers := draTiers(true)
	alloc := New()
	conf.EnabledActionMap = map[string]bool{alloc.Name(): true}

	// Session 1: two pods requesting 4G each fit on the 10G device; the third
	// (4G > 2G remaining) must stay Pending.
	ssn1 := framework.OpenSession(sc, tiers, nil)
	alloc.Initialize()
	alloc.Execute(ssn1)
	alloc.UnInitialize()
	framework.CloseSession(ssn1)

	for i := 0; i < 2; i++ {
		select {
		case <-binder.Channel:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for bind %d/2; got binds=%v", i+1, binder.Binds())
		}
	}
	// Ensure no third bind arrives unexpectedly.
	select {
	case extra := <-binder.Channel:
		t.Fatalf("unexpected third bind %q in session 1 (only 2G remaining on 10G device)", extra)
	case <-time.After(100 * time.Millisecond):
	}

	binds1 := binder.Binds()
	if len(binds1) != 2 {
		t.Fatalf("expected exactly 2 pods bound in session 1, got %d (%v)", len(binds1), binds1)
	}

	podToClaim := map[string]string{
		ns + "/p1": "claim1",
		ns + "/p2": "claim2",
		ns + "/p3": "claim3",
	}
	podByKey := map[string]*v1.Pod{
		ns + "/p1": p1,
		ns + "/p2": p2,
		ns + "/p3": p3,
	}
	var boundKeys []string
	var pendingKey string
	for _, key := range []string{ns + "/p1", ns + "/p2", ns + "/p3"} {
		if node, ok := binds1[key]; ok {
			if node != "n1" {
				t.Fatalf("pod %s bound to unexpected node %q", key, node)
			}
			boundKeys = append(boundKeys, key)
		} else {
			pendingKey = key
		}
	}
	if len(boundKeys) != 2 || pendingKey == "" {
		t.Fatalf("expected 2 bound pods and 1 pending pod, got bound=%v pending=%q", boundKeys, pendingKey)
	}

	// Verify both bound claims were allocated on nic-0 with distinct ShareIDs and 4G consumed.
	shareIDs := make(map[types.UID]bool)
	wantQty := resource.MustParse("4G")
	for _, key := range boundKeys {
		cName := podToClaim[key]
		c, err := client.ResourceV1().ResourceClaims(ns).Get(ctx, cName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s: %v", cName, err)
		}
		if c.Status.Allocation == nil || len(c.Status.Allocation.Devices.Results) != 1 {
			t.Fatalf("expected %s allocated 1 device, got %+v", cName, c.Status.Allocation)
		}
		res := c.Status.Allocation.Devices.Results[0]
		if res.Device != "nic-0" {
			t.Fatalf("%s allocated unexpected device %q", cName, res.Device)
		}
		if res.ShareID == nil {
			t.Fatalf("%s missing ShareID on shared consumable device", cName)
		}
		if shareIDs[*res.ShareID] {
			t.Fatalf("duplicate ShareID %s across shared claims", *res.ShareID)
		}
		shareIDs[*res.ShareID] = true
		gotQty := res.ConsumedCapacity[capName]
		if gotQty.Cmp(wantQty) != 0 {
			t.Fatalf("%s consumed bandwidth = %s, want %s", cName, gotQty.String(), wantQty.String())
		}
	}

	// Verify the third pod's claim remains unallocated.
	pendingClaimName := podToClaim[pendingKey]
	pendingClaim, err := client.ResourceV1().ResourceClaims(ns).Get(ctx, pendingClaimName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s: %v", pendingClaimName, err)
	}
	if pendingClaim.Status.Allocation != nil {
		t.Fatalf("expected pending claim %s to be unallocated, got %+v", pendingClaimName, pendingClaim.Status.Allocation)
	}

	// Free the first bound pod and deallocate its claim so 4G of capacity returns to nic-0.
	freedKey := boundKeys[0]
	freedPod := podByKey[freedKey]
	freedClaimName := podToClaim[freedKey]
	sc.DeletePod(freedPod)
	freedClaim, err := client.ResourceV1().ResourceClaims(ns).Get(ctx, freedClaimName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get freed claim %s: %v", freedClaimName, err)
	}
	freedClaimCopy := freedClaim.DeepCopy()
	freedClaimCopy.Status.Allocation = nil
	freedClaimCopy.Status.ReservedFor = nil
	if _, err := client.ResourceV1().ResourceClaims(ns).UpdateStatus(ctx, freedClaimCopy, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("deallocate %s: %v", freedClaimName, err)
	}

	// Wait until SharedDRAManager observes the deallocation (only 1 share left).
	draMgr := sc.SharedDRAManager()
	if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
		c, err := draMgr.ResourceClaims().Get(ns, freedClaimName)
		if err != nil {
			return false, err
		}
		return c.Status.Allocation == nil, nil
	}); err != nil {
		t.Fatalf("SharedDRAManager did not observe deallocation of %s: %v", freedClaimName, err)
	}

	// Session 2: with 6G free (10G - 4G held by the remaining bound pod), the
	// previously pending third pod must now bind to n1 and share nic-0.
	ssn2 := framework.OpenSession(sc, tiers, nil)
	alloc.Initialize()
	alloc.Execute(ssn2)
	alloc.UnInitialize()
	framework.CloseSession(ssn2)

	select {
	case bound := <-binder.Channel:
		if bound != pendingKey {
			t.Fatalf("expected %s to bind in session 2, got %s", pendingKey, bound)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("expected previously pending pod %s to bind after freeing %s; binds=%v", pendingKey, freedKey, binder.Binds())
	}

	binds2 := binder.Binds()
	if node := binds2[pendingKey]; node != "n1" {
		t.Fatalf("pod %s bound to unexpected node %q", pendingKey, node)
	}

	finalClaim, err := client.ResourceV1().ResourceClaims(ns).Get(ctx, pendingClaimName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get final %s: %v", pendingClaimName, err)
	}
	if finalClaim.Status.Allocation == nil || len(finalClaim.Status.Allocation.Devices.Results) != 1 {
		t.Fatalf("expected %s allocated after freeing %s, got %+v", pendingClaimName, freedClaimName, finalClaim.Status.Allocation)
	}
	finalRes := finalClaim.Status.Allocation.Devices.Results[0]
	if finalRes.Device != "nic-0" || finalRes.ShareID == nil {
		t.Fatalf("expected %s allocated on nic-0 with ShareID, got %+v", pendingClaimName, finalRes)
	}
	if shareIDs[*finalRes.ShareID] {
		t.Fatalf("expected fresh ShareID for %s, got reused %s", pendingClaimName, *finalRes.ShareID)
	}
	if got := finalRes.ConsumedCapacity[capName]; got.Cmp(wantQty) != 0 {
		t.Fatalf("%s consumed bandwidth = %s, want %s", pendingClaimName, got.String(), wantQty.String())
	}
}
