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
	"testing"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/kubernetes/pkg/features"

	"volcano.sh/volcano/pkg/scheduler/framework"
)

func TestDynamicResourceAllocationEnableArgument(t *testing.T) {
	gate := utilfeature.DefaultFeatureGate.Enabled(features.DynamicResourceAllocation)
	tests := []struct {
		name string
		args framework.Arguments
		want bool
	}{
		{name: "unset follows the feature gate", args: framework.Arguments{}, want: gate},
		{name: "false turns DRA off", args: framework.Arguments{DynamicResourceAllocationEnable: false}, want: false},
		{name: "true keeps the feature gate", args: framework.Arguments{DynamicResourceAllocationEnable: true}, want: gate},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pp := New(tt.args).(*PredicatesPlugin)
			if got := pp.enabledPredicates.dynamicResourceAllocationEnable; got != tt.want {
				t.Fatalf("dynamicResourceAllocationEnable = %v, want %v", got, tt.want)
			}
		})
	}
}
