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
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/kubernetes/pkg/features"

	"volcano.sh/volcano/pkg/scheduler/conf"
)

const (
	// DynamicResourceAllocationEnableArg is the predicates plugin argument that
	// turns the Dynamic Resource Allocation predicates on or off.
	DynamicResourceAllocationEnableArg = "predicate.DynamicResourceAllocationEnable"
	// DRAExtendedResourceEnableArg is the predicates plugin argument that lets
	// pods requesting extended resources run on nodes serving them through DRA.
	DRAExtendedResourceEnableArg = "predicate.DRAExtendedResourceEnable"

	predicatesPluginName = "predicates"
)

// DRAExtendedResourceEnabled reports whether the tiers turn on scheduling of
// extended resources served through DRA (KEP-5004). It needs the predicates
// plugin with its predicates and DRA predicates on and
// DRAExtendedResourceEnableArg true, and
// the DynamicResourceAllocation and DRAExtendedResource feature gates.
//
// The session reads it before any plugin opens, because the node snapshot the
// plugins see, and the cluster total the queue plugins share out, must already
// hold the DRA devices.
func DRAExtendedResourceEnabled(tiers []conf.Tier) bool {
	if !utilfeature.DefaultFeatureGate.Enabled(features.DynamicResourceAllocation) ||
		!utilfeature.DefaultFeatureGate.Enabled(features.DRAExtendedResource) {
		return false
	}
	for _, tier := range tiers {
		for _, plugin := range tier.Plugins {
			if plugin.Name != predicatesPluginName {
				continue
			}
			if plugin.EnabledPredicate != nil && !*plugin.EnabledPredicate {
				// Without the predicates, no DRA filter checks the devices.
				// (nil is the configuration default, which is on.)
				return false
			}
			args := Arguments(plugin.Arguments)
			enabled, draEnabled := false, true
			args.GetBool(&enabled, DRAExtendedResourceEnableArg)
			args.GetBool(&draEnabled, DynamicResourceAllocationEnableArg)
			return enabled && draEnabled
		}
	}
	return false
}
