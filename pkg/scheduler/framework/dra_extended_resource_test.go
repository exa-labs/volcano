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

package framework

import (
	"testing"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"

	"volcano.sh/volcano/pkg/scheduler/conf"
)

func TestDRAExtendedResourceEnabled(t *testing.T) {
	predicatesWith := func(args map[string]interface{}) []conf.Tier {
		return []conf.Tier{
			{Plugins: []conf.PluginOption{{Name: "gang"}}},
			{Plugins: []conf.PluginOption{{Name: "predicates", Arguments: args}}},
		}
	}
	disabled := false
	tests := []struct {
		name  string
		tiers []conf.Tier
		gate  bool
		want  bool
	}{
		{name: "no predicates plugin", tiers: []conf.Tier{{Plugins: []conf.PluginOption{{Name: "gang"}}}}, gate: true},
		{name: "argument absent: off by default", tiers: predicatesWith(nil), gate: true},
		{name: "argument on", tiers: predicatesWith(map[string]interface{}{DRAExtendedResourceEnableArg: true}), gate: true, want: true},
		{name: "argument on as a string", tiers: predicatesWith(map[string]interface{}{DRAExtendedResourceEnableArg: "true"}), gate: true, want: true},
		{name: "argument off", tiers: predicatesWith(map[string]interface{}{DRAExtendedResourceEnableArg: false}), gate: true},
		{name: "DRA predicates off", tiers: predicatesWith(map[string]interface{}{
			DRAExtendedResourceEnableArg:       true,
			DynamicResourceAllocationEnableArg: false,
		}), gate: true},
		{name: "predicates turned off", tiers: []conf.Tier{{Plugins: []conf.PluginOption{{
			Name:             "predicates",
			EnabledPredicate: &disabled,
			Arguments:        map[string]interface{}{DRAExtendedResourceEnableArg: true},
		}}}}, gate: true},
		{name: "DRAExtendedResource gate off", tiers: predicatesWith(map[string]interface{}{DRAExtendedResourceEnableArg: true}), gate: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.DRAExtendedResource, test.gate)
			if got := DRAExtendedResourceEnabled(test.tiers); got != test.want {
				t.Errorf("want %v, got %v", test.want, got)
			}
		})
	}
}
