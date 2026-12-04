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

package api

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func makeTestNode(name string, gpus string) *NodeInfo {
	alloc := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("64"),
		v1.ResourceMemory: resource.MustParse("256Gi"),
	}
	if gpus != "" {
		alloc[GPUResourceName] = resource.MustParse(gpus)
	}
	return NewNodeInfo(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     v1.NodeStatus{Allocatable: alloc, Capacity: alloc},
	})
}

func makeDRATask(name, uid, claimKey, draClass string, draCount int64, legacyGPUs string, status TaskStatus) *TaskInfo {
	reqs := v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse("4"),
		v1.ResourceMemory: resource.MustParse("16Gi"),
	}
	if legacyGPUs != "" {
		reqs[GPUResourceName] = resource.MustParse(legacyGPUs)
	}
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
	}
	ti := NewTaskInfo(pod)
	ti.Status = status
	if draClass != "" && draCount > 0 {
		ti.DRAResreq = map[string]*DRAResource{
			draClass: {Count: draCount},
		}
		if claimKey != "" {
			ti.ResourceClaimKeys = []string{claimKey}
			ti.ResourceClaimDRAResreq = map[string]map[string]*DRAResource{
				claimKey: {draClass: {Count: draCount}},
			}
		}
	}
	return ti
}

func TestDefaultDRADeviceClass(t *testing.T) {
	if got := DefaultDRADeviceClass(GPUResourceName); got != DefaultGPUDRADeviceClass {
		t.Fatalf("DefaultDRADeviceClass(%q) = %q, want %q", GPUResourceName, got, DefaultGPUDRADeviceClass)
	}
	if got := DefaultDRADeviceClass(v1.ResourceCPU); got != "" {
		t.Fatalf("DefaultDRADeviceClass(cpu) = %q, want empty", got)
	}
}

func TestTaskResourceRequestAndDeduplication(t *testing.T) {
	legacy := makeDRATask("legacy", "u1", "", "", 0, "2", Running)
	draA := makeDRATask("dra-a", "u2", "default/shared-claim", DefaultGPUDRADeviceClass, 2, "", Running)
	draB := makeDRATask("dra-b", "u3", "default/shared-claim", DefaultGPUDRADeviceClass, 2, "", Running)
	draSolo := makeDRATask("dra-solo", "u4", "default/solo-claim", DefaultGPUDRADeviceClass, 1, "", Running)

	if got := TaskResourceRequest(legacy, GPUResourceName, DefaultGPUDRADeviceClass); got != 2000 {
		t.Fatalf("legacy request = %v, want 2000", got)
	}
	if got := TaskResourceRequest(draA, GPUResourceName, DefaultGPUDRADeviceClass); got != 2000 {
		t.Fatalf("draA request = %v, want 2000", got)
	}
	if got := TaskResourceRequest(draA, GPUResourceName, ""); got != 0 {
		t.Fatalf("draA request with DRA disabled = %v, want 0", got)
	}

	// Shared claim across draA and draB must count once (2 GPUs), plus legacy (2) + solo (1) = 5 GPUs.
	sum := DeduplicatedTasksResourceRequest([]*TaskInfo{legacy, draA, draB, draSolo}, GPUResourceName, DefaultGPUDRADeviceClass)
	if sum != 5000 {
		t.Fatalf("DeduplicatedTasksResourceRequest = %v, want 5000", sum)
	}
}

func TestEffectiveResourceAccountingDRALifecycleAndClone(t *testing.T) {
	node := makeTestNode("dra-node", "")
	node.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {Capacity: 8},
	})

	t1 := makeDRATask("p1", "u1", "default/c1", DefaultGPUDRADeviceClass, 2, "", Running)
	t2 := makeDRATask("p2", "u2", "default/c2", DefaultGPUDRADeviceClass, 3, "", Releasing)
	t3 := makeDRATask("p3", "u3", "default/c3", DefaultGPUDRADeviceClass, 1, "", Pipelined)
	for _, ti := range []*TaskInfo{t1, t2, t3} {
		if err := node.AddTask(ti); err != nil {
			t.Fatalf("AddTask(%s): %v", ti.Name, err)
		}
	}

	acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Allocatable != 8000 || acct.Used != 5000 || acct.Idle != 3000 || acct.Releasing != 3000 || acct.Pipelined != 1000 {
		t.Fatalf("unexpected DRA accounting: %+v", acct)
	}
	if got := acct.FutureIdle(); got != 5000 {
		t.Fatalf("FutureIdle = %v, want 5000", got)
	}

	// Clone preserves DRADeviceClasses and removing a victim updates live occupancy independently.
	cloned := node.Clone()
	cloned.RemoveTask(t1)
	clonedAcct := cloned.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if clonedAcct.Used != 3000 || clonedAcct.Idle != 5000 {
		t.Fatalf("cloned node after RemoveTask(t1): %+v, want Used=3000 Idle=5000", clonedAcct)
	}
	origAcct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if origAcct.Used != 5000 {
		t.Fatalf("original node mutated by clone removal: %+v", origAcct)
	}
}

func TestEffectiveResourceAccountingSharedClaimAndTaints(t *testing.T) {
	node := makeTestNode("dra-node", "")
	node.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {
			Capacity:          7,
			ExternalAllocated: 1,
			UnusableByClaim:   map[string]int64{"default/tainted": 1},
		},
	})

	// Shared claim: one active, one releasing -> claim still used, not releasing.
	sharedActive := makeDRATask("sa", "u-sa", "default/shared", DefaultGPUDRADeviceClass, 2, "", Running)
	sharedReleasing := makeDRATask("sr", "u-sr", "default/shared", DefaultGPUDRADeviceClass, 2, "", Releasing)
	tainted := makeDRATask("tainted", "u-tainted", "default/tainted", DefaultGPUDRADeviceClass, 2, "", Releasing)
	for _, ti := range []*TaskInfo{sharedActive, sharedReleasing, tainted} {
		if err := node.AddTask(ti); err != nil {
			t.Fatalf("AddTask(%s): %v", ti.Name, err)
		}
	}

	// Allocatable = 7 usable + 1 unusable held by tainted = 8.
	// Used = 1 external + 2 shared + 2 tainted = 5. Idle = 3.
	// Releasing = 0 (shared still held by sharedActive) + (2 - 1 unusable) = 1.
	acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Allocatable != 8000 || acct.Used != 5000 || acct.Idle != 3000 || acct.Releasing != 1000 {
		t.Fatalf("unexpected accounting: %+v", acct)
	}
	if got := node.EffectiveReleasable(sharedReleasing, GPUResourceName, DefaultGPUDRADeviceClass); got != 0 {
		t.Fatalf("EffectiveReleasable(sharedReleasing) = %v, want 0 (sharedActive still holds claim)", got)
	}
	if got := node.EffectiveReleasable(tainted, GPUResourceName, DefaultGPUDRADeviceClass); got != 1000 {
		t.Fatalf("EffectiveReleasable(tainted) = %v, want 1000 (1 of 2 devices unusable)", got)
	}
}

func TestSharedUnusableClaimSurvivesReleasingAndRemovalOrders(t *testing.T) {
	// Two pods A and B share one claim whose single device is tainted/unusable.
	// Unusable ownership is keyed by claim, so transitioning or removing either
	// pod first must preserve unusable accounting for the remaining holder.
	for _, removeFirst := range []string{"a", "b"} {
		t.Run("remove_"+removeFirst, func(t *testing.T) {
			node := makeTestNode("dra-node", "")
			node.SetDRADeviceClasses(DRADeviceClasses{
				DefaultGPUDRADeviceClass: {
					Capacity:        7,
					UnusableByClaim: map[string]int64{"default/shared-tainted": 1},
				},
			})
			a := makeDRATask("a", "uid-a", "default/shared-tainted", DefaultGPUDRADeviceClass, 1, "", Running)
			b := makeDRATask("b", "uid-b", "default/shared-tainted", DefaultGPUDRADeviceClass, 1, "", Running)
			for _, ti := range []*TaskInfo{a, b} {
				if err := node.AddTask(ti); err != nil {
					t.Fatalf("AddTask(%s): %v", ti.Name, err)
				}
			}
			first, second := a, b
			if removeFirst == "b" {
				first, second = b, a
			}
			// Mark first pod Releasing via UpdateTask (AddTask clones tasks),
			// and verify NodeInfo.Tasks actually reflects Releasing before
			// asserting EffectiveDRAReleasable(second) == 0.
			updatedFirst := first.Clone()
			updatedFirst.Status = Releasing
			node.UpdateTask(updatedFirst)
			if got := node.Tasks[PodKey(first.Pod)].Status; got != Releasing {
				t.Fatalf("node.Tasks[%s].Status = %v, want Releasing", first.Name, got)
			}
			if got := node.EffectiveDRAReleasable(second, DefaultGPUDRADeviceClass); got != 0 {
				t.Fatalf("EffectiveDRAReleasable(second) while first Releasing = %d, want 0", got)
			}
			// Remove first pod from a clone: second still holds the unusable claim,
			// so allocatable stays 8 (7 + 1 unusable), used=1, idle=7, releasable=0.
			cloned := node.Clone()
			cloned.RemoveTask(updatedFirst)
			acct := cloned.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
			if acct.Allocatable != 8000 || acct.Used != 1000 || acct.Idle != 7000 {
				t.Fatalf("accounting after removing %s = %+v, want Allocatable=8000 Used=1000 Idle=7000", removeFirst, acct)
			}
			if got := cloned.EffectiveDRAReleasable(second, DefaultGPUDRADeviceClass); got != 0 {
				t.Fatalf("EffectiveDRAReleasable(second) after removing %s = %d, want 0", removeFirst, got)
			}
		})
	}
}

func TestDirectResourceClaimNotReleasable(t *testing.T) {
	node := makeTestNode("dra-node", "")
	node.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {
			Capacity:          8,
			PersistentByClaim: map[string]int64{"default/persistent-gpu": 4},
		},
	})
	claimName := "persistent-gpu"
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "direct-pod", UID: types.UID("uid-direct")},
		Spec: v1.PodSpec{
			ResourceClaims: []v1.PodResourceClaim{{
				Name:              "gpu",
				ResourceClaimName: &claimName,
			}},
		},
	}
	ti := NewTaskInfo(pod)
	ti.Status = Releasing
	ti.DRAResreq = map[string]*DRAResource{DefaultGPUDRADeviceClass: {Count: 4}}
	ti.ResourceClaimKeys = []string{"default/persistent-gpu"}
	ti.ResourceClaimDRAResreq = map[string]map[string]*DRAResource{
		"default/persistent-gpu": {DefaultGPUDRADeviceClass: {Count: 4}},
	}
	if err := node.AddTask(ti); err != nil {
		t.Fatal(err)
	}
	if got := node.EffectiveDRAReleasable(ti, DefaultGPUDRADeviceClass); got != 0 {
		t.Fatalf("direct claim EffectiveDRAReleasable = %d, want 0", got)
	}
	acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Used != 4000 || acct.Idle != 4000 || acct.Releasing != 0 {
		t.Fatalf("direct Releasing claim accounting = %+v, want Used=4000 Idle=4000 Releasing=0", acct)
	}

	// Removing the last holder (e.g. on a victim-stripped preemption clone) must
	// NOT turn the persistent direct ResourceClaim's devices into idle capacity!
	cloned := node.Clone()
	cloned.RemoveTask(ti)
	acctAfterRemove := cloned.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acctAfterRemove.Used != 4000 || acctAfterRemove.Idle != 4000 {
		t.Fatalf("standalone direct claim after RemoveTask = %+v, want Used=4000 Idle=4000", acctAfterRemove)
	}

	// Same invariant on a KEP-5004 node: removing the direct-claim pod must NOT
	// subtract its persistent devices via deltaUsable.
	kep := makeTestNode("kep-direct", "")
	tiKep := ti.Clone()
	tiKep.NodeName = ""
	if err := kep.AddTask(tiKep); err != nil {
		t.Fatal(err)
	}
	kep.SetDRAExtendedResources(DRAExtendedResources{
		GPUResourceName: {DeviceClass: DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 4},
	})
	kep.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {
			Capacity:                  8,
			SnapshotExplicitAllocated: 4,
			PersistentByClaim:         map[string]int64{"default/persistent-gpu": 4},
		},
	})
	kepClone := kep.Clone()
	kepClone.RemoveTask(tiKep)
	kepAfter := kepClone.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if kepAfter.Used != 4000 || kepAfter.Idle != 4000 {
		t.Fatalf("KEP-5004 direct claim after RemoveTask = %+v, want Used=4000 Idle=4000", kepAfter)
	}
}

func TestEffectiveResourceAccountingDoesNotDoubleCountKEP5004(t *testing.T) {
	node := makeTestNode("kep5004-node", "")
	node.SetDRAExtendedResources(DRAExtendedResources{
		GPUResourceName: {
			DeviceClass: DefaultGPUDRADeviceClass,
			Capacity:    8,
			Allocated:   2,
		},
	})
	node.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {
			Capacity:          8,
			ExternalAllocated: 2,
		},
	})

	acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Allocatable != 8000 || acct.Used != 2000 || acct.Idle != 6000 {
		t.Fatalf("KEP-5004 node double-counted DRA inventory: %+v", acct)
	}
}

func TestEffectiveResourceAccountingKEP5004LiveExplicitMutations(t *testing.T) {
	// Snapshot has 8 physical GPUs on a KEP-5004 node with 2 GPUs already held
	// by an existing explicit DRA pod (counted in both DRAExtendedResources.Allocated
	// and DRADeviceClasses.SnapshotExplicitAllocated).
	node := makeTestNode("kep5004-live", "")
	existing := makeDRATask("existing", "u-existing", "default/existing", DefaultGPUDRADeviceClass, 2, "", Running)
	if err := node.AddTask(existing); err != nil {
		t.Fatal(err)
	}
	node.SetDRAExtendedResources(DRAExtendedResources{
		GPUResourceName: {
			DeviceClass: DefaultGPUDRADeviceClass,
			Capacity:    8,
			Allocated:   2,
		},
	})
	node.SetDRADeviceClasses(DRADeviceClasses{
		DefaultGPUDRADeviceClass: {
			Capacity:                  8,
			SnapshotExplicitAllocated: 2,
		},
	})

	// Baseline snapshot: no double-counting (Used=2, Idle=6).
	acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Allocatable != 8000 || acct.Used != 2000 || acct.Idle != 6000 || acct.Releasing != 0 || acct.Pipelined != 0 {
		t.Fatalf("baseline KEP-5004 accounting = %+v, want Alloc=8000 Used=2000 Idle=6000", acct)
	}

	// Mid-session AddTask of an explicit 4-GPU Allocated pod updates Used/Idle live!
	added := makeDRATask("added", "u-added", "default/added", DefaultGPUDRADeviceClass, 4, "", Allocated)
	if err := node.AddTask(added); err != nil {
		t.Fatal(err)
	}
	acct = node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Used != 6000 || acct.Idle != 2000 {
		t.Fatalf("after explicit AddTask(4): %+v, want Used=6000 Idle=2000", acct)
	}

	// Mid-session Pipelined explicit 2-GPU pod updates Pipelined live!
	pipelined := makeDRATask("pipe", "u-pipe", "default/pipe", DefaultGPUDRADeviceClass, 2, "", Pipelined)
	if err := node.AddTask(pipelined); err != nil {
		t.Fatal(err)
	}
	// Transition existing explicit 2-GPU pod to Releasing updates Releasing live!
	relExisting := existing.Clone()
	relExisting.Status = Releasing
	node.UpdateTask(relExisting)
	acct = node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Used != 6000 || acct.Idle != 2000 || acct.Releasing != 2000 || acct.Pipelined != 2000 {
		t.Fatalf("after Releasing+Pipelined: %+v, want Used=6000 Idle=2000 Releasing=2000 Pipelined=2000", acct)
	}

	// Removing added explicit pod restores Idle=6000 live!
	node.RemoveTask(added)
	acct = node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
	if acct.Used != 2000 || acct.Idle != 6000 {
		t.Fatalf("after RemoveTask(added): %+v, want Used=2000 Idle=6000", acct)
	}
}

func TestExternalDirectClaimAdoptionLifecycleStandaloneAndKEP5004(t *testing.T) {
	// Snapshot has 8 devices with a pre-allocated direct claim C holding 4
	// devices and NO active holder on the node yet:
	//   snapshot -> 1st live holder -> 2nd shared holder -> remove both holders
	// Physical occupancy must stay Used=4000 / Idle=4000 at every step!
	mkDirectHolder := func(name string, uid types.UID) *TaskInfo {
		claimName := "claim-c"
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: uid},
			Spec: v1.PodSpec{
				ResourceClaims: []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: &claimName}},
			},
		}
		ti := NewTaskInfo(pod)
		ti.Status = Allocated
		ti.DRAResreq = map[string]*DRAResource{DefaultGPUDRADeviceClass: {Count: 4}}
		ti.ResourceClaimKeys = []string{"default/claim-c"}
		ti.ResourceClaimDRAResreq = map[string]map[string]*DRAResource{
			"default/claim-c": {DefaultGPUDRADeviceClass: {Count: 4}},
		}
		return ti
	}

	for _, kep5004 := range []bool{false, true} {
		name := "standalone"
		if kep5004 {
			name = "kep5004"
		}
		t.Run(name, func(t *testing.T) {
			node := makeTestNode("adopt-"+name, "")
			if kep5004 {
				node.SetDRAExtendedResources(DRAExtendedResources{
					GPUResourceName: {DeviceClass: DefaultGPUDRADeviceClass, Capacity: 8, Allocated: 4},
				})
			}
			node.SetDRADeviceClasses(DRADeviceClasses{
				DefaultGPUDRADeviceClass: {
					Capacity:          8,
					ExternalAllocated: 4,
					ExternalByClaim:   map[string]int64{"default/claim-c": 4},
				},
			})

			check := func(step string, wantUsed, wantIdle float64) {
				t.Helper()
				acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
				if acct.Used != wantUsed || acct.Idle != wantIdle {
					t.Fatalf("%s (%s): got Used=%v Idle=%v, want Used=%v Idle=%v", name, step, acct.Used, acct.Idle, wantUsed, wantIdle)
				}
			}

			// Step 0: unadopted snapshot external claim.
			check("snapshot", 4000, 4000)

			// Step 1: 1st live holder adopts claim-c -> no double-counting!
			h1 := mkDirectHolder("h1", "u-h1")
			if err := node.AddTask(h1); err != nil {
				t.Fatal(err)
			}
			check("after_1st_holder", 4000, 4000)

			// Step 2: 2nd shared holder joins claim-c -> still Used=4000 Idle=4000!
			h2 := mkDirectHolder("h2", "u-h2")
			if err := node.AddTask(h2); err != nil {
				t.Fatal(err)
			}
			check("after_2nd_shared_holder", 4000, 4000)

			// Step 3: brand-new explicit claim (2 GPUs) adds +2 -> Used=6000 Idle=2000!
			fresh := makeDRATask("fresh", "u-fresh", "default/fresh", DefaultGPUDRADeviceClass, 2, "", Allocated)
			if err := node.AddTask(fresh); err != nil {
				t.Fatal(err)
			}
			check("after_fresh_2gpu", 6000, 2000)

			// Step 4: remove both holders of claim-c + fresh -> claim-c stays Used=4000 Idle=4000!
			node.RemoveTask(h1)
			check("after_remove_h1", 6000, 2000)
			node.RemoveTask(h2)
			check("after_remove_h2", 6000, 2000)
			node.RemoveTask(fresh)
			check("after_remove_fresh", 4000, 4000)
		})
	}

	// Snapshot-external claim holding an unusable (NoSchedule-tainted) device:
	// adopting it must keep the healthy free device idle on both standalone DRA and KEP-5004!
	for _, kep5004 := range []bool{false, true} {
		name := "unusable_standalone"
		if kep5004 {
			name = "unusable_kep5004"
		}
		t.Run(name, func(t *testing.T) {
			node := makeTestNode("adopt-"+name, "")
			if kep5004 {
				node.SetDRAExtendedResources(DRAExtendedResources{
					GPUResourceName: {DeviceClass: DefaultGPUDRADeviceClass, Capacity: 1, Allocated: 0},
				})
			}
			node.SetDRADeviceClasses(DRADeviceClasses{
				DefaultGPUDRADeviceClass: {
					Capacity:        1, // 1 healthy free device; tainted device is excluded from Capacity
					UnusableByClaim: map[string]int64{"default/claim-tainted": 1},
				},
			})
			claimName := "claim-tainted"
			holder := NewTaskInfo(&v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "tainted-holder", UID: "u-tainted-holder"},
				Spec:       v1.PodSpec{ResourceClaims: []v1.PodResourceClaim{{Name: "gpu", ResourceClaimName: &claimName}}},
			})
			holder.Status = Allocated
			holder.DRAResreq = map[string]*DRAResource{DefaultGPUDRADeviceClass: {Count: 1}}
			holder.ResourceClaimKeys = []string{"default/claim-tainted"}
			holder.ResourceClaimDRAResreq = map[string]map[string]*DRAResource{
				"default/claim-tainted": {DefaultGPUDRADeviceClass: {Count: 1}},
			}
			if err := node.AddTask(holder); err != nil {
				t.Fatal(err)
			}
			acct := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
			if acct.Idle != 1000 {
				t.Fatalf("%s: healthy free device hidden after adopting tainted external claim: %+v, want Idle=1000", name, acct)
			}
			node.RemoveTask(holder)
			acctAfter := node.EffectiveResourceAccounting(GPUResourceName, DefaultGPUDRADeviceClass)
			if acctAfter.Idle != 1000 {
				t.Fatalf("%s: after RemoveTask(holder): %+v, want Idle=1000", name, acctAfter)
			}
		})
	}
}
