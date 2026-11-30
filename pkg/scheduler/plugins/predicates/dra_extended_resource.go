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

package predicates

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	v1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/dynamicresources"
	schedutil "k8s.io/kubernetes/pkg/scheduler/util"

	"volcano.sh/volcano/pkg/scheduler/api"
)

// draCannotAllocateAllClaims is the reason the DRA plugin's Filter gives when
// the node's free devices cannot satisfy the pod's claims.
const draCannotAllocateAllClaims = "cannot allocate all claims"

// draExtendedResourceRequest returns what the task requests of extended
// resources the node serves through DRA, and whether it requests any. It
// returns false for a task with ResourceClaims of its own, whose devices the
// node's accounting does not cover.
func (pp *PredicatesPlugin) draExtendedResourceRequest(task *api.TaskInfo, node *api.NodeInfo) (*api.Resource, bool) {
	if !pp.enabledPredicates.draExtendedResourceEnable || len(node.DRAExtendedResources) == 0 ||
		len(task.Pod.Spec.ResourceClaims) > 0 || task.InitResreq == nil {
		return nil, false
	}
	request := api.EmptyResource()
	for name, quantity := range task.InitResreq.ScalarResources {
		if quantity <= 0 || !schedutil.IsDRAExtendedResourceName(name) {
			continue
		}
		if _, served := node.DRAExtendedResources[name]; served {
			request.SetScalar(name, quantity)
		}
	}
	return request, len(request.ScalarResources) > 0
}

// adjustDRAExtendedResourceStatus reconciles a DRA Filter failure with the
// node's own accounting of the devices it serves through DRA.
//
// The DRA plugin allocates against the devices free right now, and has no way
// to simulate evictions: it rejects a node whose devices are held by pods that
// preemption or reclaim is evicting, as UnschedulableAndUnresolvable, with the
// reason "cannot allocate all claims". Only that reason is reconciled: every
// other rejection, such as a claim left from an earlier attempt, invalid
// resource pools or a claim not available on the node, holds whatever the
// node's devices do, so evicting pods cannot resolve it. For a
// task that asks for DRA devices only through extended resources, the node's
// FutureIdle already counts those devices, so:
//   - when Idle covers the request, the plugin knows better (another claim or
//     an in-flight allocation holds a device) and its status stands;
//   - when only FutureIdle covers it, the devices are being released: the task
//     may be pipelined there, and the status is dropped. A pipelined task does
//     not reserve devices; it is allocated, and runs the plugin again, once
//     the devices are free;
//   - when neither does, evicting tasks could free them: the status becomes
//     Unschedulable, which preemption and reclaim may resolve.
//
// None of that holds where the node's count of devices is not what the
// allocator can give (DRAExtendedResource.Inexact): a pool not all of whose
// slices are seen, or devices that consume shared counters. Evicting tasks
// there may free devices the allocator still cannot give, so the status
// stands, as it does for every other rejection.
//
// It returns nil when the status is dropped.
func (pp *PredicatesPlugin) adjustDRAExtendedResourceStatus(task *api.TaskInfo, node *api.NodeInfo, pluginName string, status *api.Status) *api.Status {
	if pluginName != dynamicresources.Name || status.Code != api.UnschedulableAndUnresolvable ||
		status.Reason != draCannotAllocateAllClaims {
		return status
	}
	request, ok := pp.draExtendedResourceRequest(task, node)
	if !ok {
		return status
	}
	for name := range request.ScalarResources {
		if node.DRAExtendedResources[name].Inexact {
			return status
		}
	}
	if request.LessEqual(node.Idle, api.Zero) {
		return status
	}
	for name, quantity := range request.ScalarResources {
		// Capacity leaves out the unusable devices, which no task is given.
		if quantity > float64(node.DRAExtendedResources[name].Capacity)*1000 {
			// More than the node can give: no eviction helps.
			return status
		}
	}
	// Future idle counts what releasing tasks give back, which leaves out
	// the unusable devices they hold (NodeInfo.Releasable).
	if request.LessEqual(node.FutureIdle(), api.Zero) {
		klog.V(4).Infof("Task <%s/%s> waits on node <%s> for DRA devices being released: %s",
			task.Namespace, task.Name, node.Name, status.Reason)
		return nil
	}
	names := make([]string, 0, len(request.ScalarResources))
	for name := range request.ScalarResources {
		names = append(names, string(name))
	}
	sort.Strings(names)
	return &api.Status{
		Code:                  api.Unschedulable,
		Reason:                fmt.Sprintf("%s: insufficient DRA devices for %v", status.Reason, names),
		Plugin:                status.Plugin,
		InsufficientResources: names,
	}
}

// IsDRAExtendedResourceShortage reports whether err is a predicate failure
// whose every reason is the shortage adjustDRAExtendedResourceStatus reports:
// the node serves the task's extended resources through DRA but has too few
// devices free for it. Every other predicate passed.
//
// Volcano's predicates leave a device plugin's extended resources to the
// caller, which compares the request with the node's idle resources; they
// check DRA devices only because the DRA plugin allocates them. A caller that
// accounts for resources itself, such as a planner that counts the pods it
// would displace as room, can read such a failure as a pass, so that a DRA
// node is treated as a device-plugin node would be.
func IsDRAExtendedResourceShortage(err error) bool {
	var fitErr *api.FitError
	if !errors.As(err, &fitErr) || len(fitErr.Status) == 0 {
		return false
	}
	for _, status := range fitErr.Status {
		if status == nil || status.Code != api.Unschedulable || status.Plugin != dynamicresources.Name ||
			len(status.InsufficientResources) == 0 {
			return false
		}
	}
	return true
}

// deleteStaleDRAExtendedResourceClaim deletes the extended resource claim
// (KEP-5004) left from an earlier attempt to schedule a pending pod, and
// reports whether it deleted one.
//
// The DRA plugin makes that claim in PreBind. When the pod is not bound after
// all, because the scheduler crashed or a later PreBind or the bind failed,
// and the claim's deletion in Unreserve failed too, the claim stays. The DRA
// plugin's PreFilter then finds it and its Filter rejects every node, until
// its PostFilter deletes the claim. Volcano does not run PostFilter, so the
// claim is deleted here, as that PostFilter deletes it: whether or not it is
// allocated, for a pod that is not bound.
//
// The session may be behind the API server, so the pod and the claim are read
// from it first: the pod must still be the claim's owner and unbound, and the
// claim reserved for no pod but its owner.
func (pp *PredicatesPlugin) deleteStaleDRAExtendedResourceClaim(task *api.TaskInfo) (bool, error) {
	if !pp.enabledPredicates.draExtendedResourceEnable || task.Pod == nil ||
		task.Status != api.Pending || task.Pod.Spec.NodeName != "" || !requestsDRAExtendedResourceName(task) {
		return false, nil
	}
	claims, err := pp.Handle.SharedDRAManager().ResourceClaims().List()
	if err != nil {
		return false, fmt.Errorf("list ResourceClaims: %w", err)
	}
	var stale *resourceapi.ResourceClaim
	for _, claim := range claims {
		if isExtendedResourceClaimOf(claim, task.Pod) {
			stale = claim
			break
		}
	}
	if stale == nil {
		return false, nil
	}

	ctx := context.TODO()
	client := pp.Handle.ClientSet()
	pod, err := client.CoreV1().Pods(task.Namespace).Get(ctx, task.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get pod: %w", err)
	}
	if pod.UID != task.Pod.UID || pod.Spec.NodeName != "" {
		return false, nil
	}
	// The claim is read again on every attempt: another writer (the DRA
	// controller, a kubelet) may have changed it, and it is deleted only
	// while it is still this pod's and reserved for no one else. A conflict
	// on the finalizer's removal is retried, as the kube-scheduler does for
	// its own extended resource claims.
	var claim *resourceapi.ResourceClaim
	ours := false
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ours = false
		got, err := client.ResourceV1().ResourceClaims(stale.Namespace).Get(ctx, stale.Name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("get ResourceClaim %s: %w", stale.Name, err)
		}
		if !isExtendedResourceClaimOf(got, pod) {
			return nil
		}
		for _, consumer := range got.Status.ReservedFor {
			if consumer.UID != pod.UID {
				return nil
			}
		}
		if i := slices.Index(got.Finalizers, resourceapi.Finalizer); i >= 0 {
			got.Finalizers = slices.Delete(got.Finalizers, i, i+1)
			if got, err = client.ResourceV1().ResourceClaims(got.Namespace).Update(ctx, got, metav1.UpdateOptions{}); err != nil {
				// Wrapped, a conflict is still retried.
				return fmt.Errorf("remove finalizer from ResourceClaim %s: %w", stale.Name, err)
			}
		}
		claim, ours = got, true
		return nil
	})
	if err != nil {
		return false, err
	}
	if !ours {
		return false, nil
	}
	err = client.ResourceV1().ResourceClaims(claim.Namespace).Delete(ctx, claim.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &claim.UID},
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete ResourceClaim %s: %w", stale.Name, err)
	}
	klog.V(3).Infof("Deleted stale extended resource claim %s/%s of pending pod %s/%s",
		claim.Namespace, claim.Name, task.Namespace, task.Name)
	return true, nil
}

// requestsDRAExtendedResourceName reports whether the task requests a
// resource that DRA may serve as an extended resource.
func requestsDRAExtendedResourceName(task *api.TaskInfo) bool {
	if task.InitResreq == nil {
		return false
	}
	for name, quantity := range task.InitResreq.ScalarResources {
		if quantity > 0 && schedutil.IsDRAExtendedResourceName(name) {
			return true
		}
	}
	return false
}

// isExtendedResourceClaimOf reports whether claim is the extended resource
// claim the DRA plugin made for pod, matched as the plugin's PreFilter matches
// it: by annotation and a controller owner reference with the pod's name and
// UID.
func isExtendedResourceClaimOf(claim *resourceapi.ResourceClaim, pod *v1.Pod) bool {
	if claim.Annotations[resourceapi.ExtendedResourceClaimAnnotation] != "true" {
		return false
	}
	for _, owner := range claim.OwnerReferences {
		if owner.Name == pod.Name && owner.UID == pod.UID && owner.Controller != nil && *owner.Controller {
			return true
		}
	}
	return false
}
