// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// stubPipelineRegistry answers m's registry reads with the given scopes and
// returns the count of reads made
func stubPipelineRegistry(env *testsuite.TestWorkflowEnvironment, m *Module, registered ...pipeline.PipelineScope) *int {
	reads := new(int)
	list := func(context.Context, pipeline.ListPipelinesArgs) (*pipeline.ListPipelinesResult, error) {
		*reads++
		result := &pipeline.ListPipelinesResult{}
		for _, scope := range registered {
			result.Pipelines = append(result.Pipelines, pipeline.PipelineRegistration{Name: scope.EntrypointName, Scope: scope})
		}
		return result, nil
	}
	m.listPipelinesFn = temporalutil.NewExecuteActivityFunc("screentest", "list_pipelines", list, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(list, activity.RegisterOptions{Name: "screentest/list_pipelines"})
	return reads
}

type e2eScopeRun struct {
	scopes        []pipeline.PipelineScope
	registryReads int
	err           error
}

// runE2EFilterRead reads the e2e eligible-node filter of entrypoint through
// the real binding, for a tenant that registered the given scopes
func runE2EFilterRead(t *testing.T, entrypoint string, preGate bool, registered ...pipeline.PipelineScope) e2eScopeRun {
	t.Helper()
	var run e2eScopeRun
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	if preGate {
		env.OnGetVersion(e2eEntrypointRegistryReadChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	get := func(_ context.Context, args pipeline.GetPipelineEligibleNodesFilterArgs) (*pipeline.GetPipelineEligibleNodesFilterResult, error) {
		run.scopes = append(run.scopes, args.Scope)
		return &pipeline.GetPipelineEligibleNodesFilterResult{}, nil
	}
	m := &Module{config: &ModuleConfig{}}
	m.getPipelineEligibleNodesFilterFn = temporalutil.NewExecuteActivityFunc("screentest", "get_pipeline_eligible_nodes_filter", get, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(get, activity.RegisterOptions{Name: "screentest/get_pipeline_eligible_nodes_filter"})
	reads := stubPipelineRegistry(env, m, registered...)

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(m.Doc(), func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
			return m.ToStarDict(s, logger)
		}, m.StarTypes()...)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: fmt.Sprintf(
		"def main():\n    screentest.get_e2e_eligible_nodes_filter(pipeline_entrypoint_name = %q)\n", entrypoint)})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, mainFn, nil)
		return executeErr
	})
	run.err = env.GetWorkflowError()
	run.registryReads = *reads
	return run
}

// an e2e binding accepts an entrypoint the tenant registered under the
// touchless script and refuses one it did not, naming the
// registered ones. The production entrypoint is never looked up
func TestE2ETouchlessBindingsAskTheRegistryForTheEntrypoint(t *testing.T) {
	t.Parallel()
	live := pipeline.TouchlessPipelineScope()
	canary := pipeline.PipelineScope{ScriptName: pipeline.TouchlessPipelineScriptName, EntrypointName: "pipeline_canary"}
	elsewhere := pipeline.PipelineScope{ScriptName: "other.star", EntrypointName: "pipeline_elsewhere"}
	cases := []struct {
		name       string
		entrypoint string
		preGate    bool
		want       pipeline.PipelineScope
		wantErr    string
		wantReads  int
	}{
		{"registered", canary.EntrypointName, false, canary, "", 1},
		{
			"unregistered", pipeline.TouchlessPipelineSpecEntrypointName, false,
			pipeline.PipelineScope{},
			`unknown pipeline entrypoint "pipeline_spec_main"; registered entrypoints: pipeline_main_live, pipeline_canary`, 1,
		},
		{
			"unregistered before the gate", pipeline.TouchlessPipelineSpecEntrypointName, true,
			pipeline.PipelineScope{ScriptName: pipeline.TouchlessPipelineScriptName, EntrypointName: pipeline.TouchlessPipelineSpecEntrypointName},
			"", 0,
		},
		{"production", "", false, live, "", 0},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := runE2EFilterRead(t, tc.entrypoint, tc.preGate, live, elsewhere, canary)
			if run.registryReads != tc.wantReads {
				t.Errorf("registry reads = %d, want %d", run.registryReads, tc.wantReads)
			}
			if tc.wantErr != "" {
				if run.err == nil || !strings.Contains(run.err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to say %q", run.err, tc.wantErr)
				}
				if len(run.scopes) != 0 {
					t.Errorf("filter reads = %v, want none for a refused entrypoint", run.scopes)
				}
				return
			}
			if run.err != nil {
				t.Fatalf("workflow failed: %v", run.err)
			}
			if len(run.scopes) != 1 || run.scopes[0] != tc.want {
				t.Errorf("filter reads = %v, want one for %v", run.scopes, tc.want)
			}
		})
	}
}
