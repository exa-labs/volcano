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

package cache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	toolscache "k8s.io/client-go/tools/cache"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	kubefeatures "k8s.io/kubernetes/pkg/features"

	"volcano.sh/volcano/pkg/scheduler/util"
)

// TestRunWaitsForTheDRACaches checks that Run returns only once the caches the
// first Snapshot reads DRA state from hold what the API server held when the
// scheduler started. The informers syncing is not enough: the claim assume
// cache, the ResourceSlice tracker and the extended resource cache each fill
// from an informer event handler of their own, and a Snapshot taken before
// those handlers ran sees pods whose claims, devices or class mappings it
// does not know.
//
// Each case holds one cache's initial event handling at its first event,
// with a handler of the test's own that the cache delivers to from that same
// handling, and checks that Run does not return while it is held, though
// everything else Run waits for has synced. Once released, Run returns with
// every object in the caches. The extended resource cache's handler is an
// informer handler of its own, which no handler of the test's can hold; its
// registration is among those Run waits for, and every class's mapping is
// checked once Run returns.
func TestRunWaitsForTheDRACaches(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DynamicResourceAllocation, true)
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRAExtendedResource, true)
	// DeviceTaintRules turn the slice tracker from a lister into a cache.
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, kubefeatures.DRADeviceTaintRules, true)

	for _, tc := range []struct {
		name string
		// hold adds the handler to the cache the case holds.
		hold func(t *testing.T, sc *SchedulerCache, handler toolscache.ResourceEventHandler)
	}{
		{
			name: "claim assume cache",
			hold: func(t *testing.T, sc *SchedulerCache, handler toolscache.ResourceEventHandler) {
				sc.resourceClaimCache.AddEventHandler(handler)
			},
		},
		{
			name: "slice tracker",
			hold: func(t *testing.T, sc *SchedulerCache, handler toolscache.ResourceEventHandler) {
				if sc.resourceSliceTracker == nil {
					t.Fatal("the slice tracker did not start")
				}
				if _, err := sc.resourceSliceTracker.AddEventHandler(handler); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const objects = 3
			sc := NewDefaultMockSchedulerCache("volcano")
			defer ShutdownMockSchedulerCache(sc)
			ctx := context.Background()
			for i := 0; i < objects; i++ {
				claim := util.BuildResourceClaim("c1", fmt.Sprintf("claim-%d", i),
					[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.example.com", nil, nil, nil)}, nil, nil)
				if _, err := sc.kubeClient.ResourceV1().ResourceClaims("c1").Create(ctx, claim, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				slice := util.BuildResourceSlice(fmt.Sprintf("n%d-gpu", i), "gpu.example.com", fmt.Sprintf("n%d", i),
					resourcev1.ResourcePool{Name: fmt.Sprintf("n%d", i), Generation: 1, ResourceSliceCount: 1},
					[]resourcev1.Device{util.BuildDevice("gpu-0", nil, nil)})
				if _, err := sc.kubeClient.ResourceV1().ResourceSlices().Create(ctx, slice, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				class := util.BuildExtendedResourceDeviceClass(fmt.Sprintf("class-%d", i), "gpu.example.com", fmt.Sprintf("example.com/r-%d", i))
				if _, err := sc.kubeClient.ResourceV1().DeviceClasses().Create(ctx, class, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}

			held := make(chan struct{})
			release := make(chan struct{})
			var holdOnce, releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
			// Released before the informers stop, so the held handler never outlives the test.
			stop := make(chan struct{})
			defer close(stop)
			defer releaseHold()
			// The first event the cache delivers, an add or, where the tracker
			// saw the slice through a DeviceClass first, an update.
			hold := func() {
				holdOnce.Do(func() {
					close(held)
					<-release
				})
			}
			tc.hold(t, sc, toolscache.ResourceEventHandlerFuncs{
				AddFunc:    func(interface{}) { hold() },
				UpdateFunc: func(interface{}, interface{}) { hold() },
			})

			ran := make(chan struct{})
			go func() {
				sc.Run(stop)
				close(ran)
			}()
			select {
			case <-held:
			case <-time.After(30 * time.Second):
				t.Fatal("the cache never delivered its first object")
			}
			// Everything else Run waits for syncs while the cache is held: the
			// held cache's registration is the one left.
			if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
				unsynced := 0
				for _, registration := range sc.registeredHandlers {
					if !registration.HasSynced() {
						unsynced++
					}
				}
				return unsynced <= 1, nil
			}); err != nil {
				t.Fatalf("the handlers other than the held cache's never synced: %v", err)
			}
			// Run checks the handlers every handlerSyncPollPeriod, so were the
			// held cache not among them it would return well within this.
			select {
			case <-ran:
				t.Fatal("Run returned while the cache was still handling its initial objects")
			case <-time.After(10 * handlerSyncPollPeriod):
			}

			releaseHold()
			select {
			case <-ran:
			case <-time.After(30 * time.Second):
				t.Fatal("Run did not return once the cache was released")
			}
			if got, err := sc.sharedDRAManager.ResourceClaims().List(); err != nil || len(got) != objects {
				t.Errorf("claims in the assume cache when Run returned: want %d, got %d (%v)", objects, len(got), err)
			}
			if got, err := sc.sharedDRAManager.ResourceSlices().ListWithDeviceTaintRules(); err != nil || len(got) != objects {
				t.Errorf("slices in the tracker when Run returned: want %d, got %d (%v)", objects, len(got), err)
			}
			for i := 0; i < objects; i++ {
				name := v1.ResourceName(fmt.Sprintf("example.com/r-%d", i))
				if sc.sharedDRAManager.DeviceClassResolver().GetDeviceClass(name) == nil {
					t.Errorf("%s has no device class when Run returned", name)
				}
			}
		})
	}
}
