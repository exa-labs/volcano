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
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/dynamicresources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/tainttoleration"

	"volcano.sh/volcano/pkg/scheduler/api"
	"volcano.sh/volcano/pkg/scheduler/util"
)

func TestIsDRAExtendedResourceShortage(t *testing.T) {
	task := api.NewTaskInfo(util.BuildPod("c1", "p1", "", v1.PodPending, nil, "pg1", nil, nil))
	node := api.NewNodeInfo(util.BuildNode("n1", nil, nil))
	shortage := &api.Status{Code: api.Unschedulable, Plugin: dynamicresources.Name, Reason: "cannot allocate all claims: insufficient DRA devices for [nvidia.com/gpu]", InsufficientResources: []string{"nvidia.com/gpu"}}
	unresolvable := &api.Status{Code: api.UnschedulableAndUnresolvable, Plugin: dynamicresources.Name, Reason: "cannot allocate all claims"}
	taint := &api.Status{Code: api.UnschedulableAndUnresolvable, Plugin: tainttoleration.Name, Reason: "untolerated taint"}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", fmt.Errorf("boom"), false},
		{"fit error without statuses", api.NewFitErrWithStatus(task, node), false},
		{"device shortage only", api.NewFitErrWithStatus(task, node, shortage), true},
		{"wrapped device shortage", fmt.Errorf("predicates: %w", api.NewFitErrWithStatus(task, node, shortage)), true},
		{"unresolvable DRA failure", api.NewFitErrWithStatus(task, node, unresolvable), false},
		{"device shortage and a taint", api.NewFitErrWithStatus(task, node, shortage, taint), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsDRAExtendedResourceShortage(tc.err); got != tc.want {
				t.Fatalf("IsDRAExtendedResourceShortage(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
