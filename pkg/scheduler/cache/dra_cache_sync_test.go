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

	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/util/assumecache"

	"volcano.sh/volcano/pkg/scheduler/util"
)

// TestDRACacheSyncsWaitForTheClaimCache checks that the syncs
// WaitForCacheSync waits for report the claim assume cache synced only once
// it has handled every claim its informer listed. The informer reporting
// synced is not enough: the assume cache fills from an event handler of its
// own, and a snapshot taken while that handler is behind misses claims and
// the devices they hold.
//
// The test holds the assume cache's handler at its first claim, through a
// handler of the test's own that the assume cache delivers to from that
// same handling.
func TestDRACacheSyncsWaitForTheClaimCache(t *testing.T) {
	const claims = 3
	var objects []runtime.Object
	for i := 0; i < claims; i++ {
		objects = append(objects, util.BuildResourceClaim("c1", fmt.Sprintf("claim-%d", i),
			[]resourcev1.DeviceRequest{util.BuildDeviceRequest("gpu", "gpu.example.com", nil, nil, nil)}, nil, nil))
	}
	factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(objects...), 0)
	claimCache := assumecache.NewAssumeCache(klog.Background(), factory.Resource().V1().ResourceClaims().Informer(), "ResourceClaim", "", nil)

	held := make(chan struct{})
	release := make(chan struct{})
	var holdOnce, releaseOnce sync.Once
	releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
	claimCache.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: func(interface{}) {
		holdOnce.Do(func() {
			close(held)
			<-release
		})
	}})
	syncs := draCacheSyncs(claimCache, nil)

	stop := make(chan struct{})
	defer close(stop)
	// Released before the informers stop, so the held handler never outlives the test.
	defer releaseHold()
	factory.Start(stop)
	for informer, synced := range factory.WaitForCacheSync(stop) {
		if !synced {
			t.Fatalf("informer %v did not sync", informer)
		}
	}
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("the claim cache never delivered its first claim")
	}
	if cache.WaitForCacheSync(closedAfter(100*time.Millisecond), syncs...) {
		t.Fatal("the DRA caches report synced while the claim cache is still handling its initial claims")
	}

	releaseHold()
	if err := wait.PollUntilContextTimeout(context.Background(), 10*time.Millisecond, 30*time.Second, true, func(context.Context) (bool, error) {
		for _, synced := range syncs {
			if !synced() {
				return false, nil
			}
		}
		return true, nil
	}); err != nil {
		t.Fatalf("the DRA caches never reported synced once released: %v", err)
	}
	if got := len(claimCache.List(nil)); got != claims {
		t.Errorf("claims in the assume cache once synced: want %d, got %d", claims, got)
	}
}

// closedAfter returns a channel closed after d.
func closedAfter(d time.Duration) <-chan struct{} {
	ch := make(chan struct{})
	time.AfterFunc(d, func() { close(ch) })
	return ch
}
