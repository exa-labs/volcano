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
	"testing"

	agentapi "volcano.sh/volcano/pkg/agentscheduler/api"
)

type countingPreBinder struct {
	err                 error
	preBinds, rollBacks int
}

func (b *countingPreBinder) PreBind(context.Context, *agentapi.BindContext) error {
	b.preBinds++
	return b.err
}

func (b *countingPreBinder) PreBindRollBack(context.Context, *agentapi.BindContext) {
	b.rollBacks++
}

// TestExecutePreBindRollsBackThePreBinderThatFailed checks that a failed
// PreBind rolls back every pre-binder whose PreBind ran, the failing one
// included: a pre-binder can fail after reserving or writing part of what
// it binds (the DRA plugin's claims), and its rollback is the only way that
// is released.
func TestExecutePreBindRollsBackThePreBinderThatFailed(t *testing.T) {
	for _, binders := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("%d pre-binders", binders), func(t *testing.T) {
			failed := &countingPreBinder{err: fmt.Errorf("prebind failed")}
			preBinders := map[string]PreBinder{"failed": failed}
			var succeeded []*countingPreBinder
			for i := 1; i < binders; i++ {
				binder := &countingPreBinder{}
				succeeded = append(succeeded, binder)
				preBinders[fmt.Sprintf("succeeded-%d", i)] = binder
			}

			sc := &SchedulerCache{}
			if err := sc.executePreBind(context.Background(), &agentapi.BindContext{SchedCtx: &agentapi.SchedulingContext{}}, preBinders); err == nil {
				t.Fatal("executePreBind: want the failed pre-binder's error, got nil")
			}
			if failed.preBinds != 1 || failed.rollBacks != 1 {
				t.Errorf("failed pre-binder: want 1 PreBind and 1 rollback, got %d and %d", failed.preBinds, failed.rollBacks)
			}
			// The pre-binders run in map order: those after the failed one never ran.
			for i, binder := range succeeded {
				if binder.rollBacks != binder.preBinds {
					t.Errorf("succeeded pre-binder %d: ran PreBind %d times, rolled back %d", i+1, binder.preBinds, binder.rollBacks)
				}
			}
		})
	}
}
