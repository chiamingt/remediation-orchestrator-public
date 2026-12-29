// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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

type resetBindingRun struct {
	domainReads []getHostnamesInDomainArgs
	// registryReads counts the reset's reads of the pipeline registry
	registryReads int
	domainReset   []pipeline.ResetPipelineDomainArgs
	testsReset    []pipeline.ResetPipelineTestsArgs
	err           error
}

// runResetStarlark drives the real reset bindings against stubbed activities
// over a domain d1 whose only rack is r1, for a tenant that registered the
// live touchless pipeline. Like the real read, the stub names racks only
// when asked
func runResetStarlark(t *testing.T, starBody string) resetBindingRun {
	t.Helper()
	return runResetStarlarkAt(t, starBody, pipeline.TouchlessPipelineScope())
}

// runResetStarlarkAt is runResetStarlark for a tenant that registered the
// given scopes
func runResetStarlarkAt(t *testing.T, starBody string, registered ...pipeline.PipelineScope) resetBindingRun {
	t.Helper()
	var run resetBindingRun

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	readFn := func(_ context.Context, args getHostnamesInDomainArgs) (*getHostnamesInDomainResult, error) {
		run.domainReads = append(run.domainReads, args)
		result := &getHostnamesInDomainResult{Hostnames: []string{"h1", "h2"}, DomainName: "d1"}
		if args.ResolveRacks {
			result.RackNames = []string{"r1"}
		}
		return result, nil
	}
	resetDomainFn := func(_ context.Context, args pipeline.ResetPipelineDomainArgs) (*pipeline.ResetPipelineDomainResult, error) {
		run.domainReset = append(run.domainReset, args)
		return &pipeline.ResetPipelineDomainResult{}, nil
	}
	resetTestsFn := func(_ context.Context, args pipeline.ResetPipelineTestsArgs) (*pipeline.ResetPipelineTestsResult, error) {
		run.testsReset = append(run.testsReset, args)
		return &pipeline.ResetPipelineTestsResult{}, nil
	}

	registry := newMockNodeRegistryProvider().AddNode("", "h1", "dcn-1").AddNode("", "h2", "dcn-2")
	m := &Module{config: &ModuleConfig{}, nodeRegistryProvider: registry}
	m.getHostnamesInDomainFn = temporalutil.NewExecuteActivityFunc("screentest", "get_hostnames_in_domain", readFn, temporalutil.DefaultFastTimeout)
	m.resetPipelineDomainFn = temporalutil.NewExecuteActivityFunc("screentest", "reset_pipeline_domain", resetDomainFn, temporalutil.DefaultFastTimeout)
	m.resetPipelineTestsFn = temporalutil.NewExecuteActivityFunc("screentest", "reset_pipeline_domain_test", resetTestsFn, temporalutil.DefaultFastTimeout)
	env.RegisterActivityWithOptions(readFn, activity.RegisterOptions{Name: "screentest/get_hostnames_in_domain"})
	env.RegisterActivityWithOptions(resetDomainFn, activity.RegisterOptions{Name: "screentest/reset_pipeline_domain"})
	env.RegisterActivityWithOptions(resetTestsFn, activity.RegisterOptions{Name: "screentest/reset_pipeline_domain_test"})
	registryReads := stubPipelineRegistry(env, m, registered...)

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			m.Doc(),
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return m.ToStarDict(s, logger)
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: starBody})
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
	run.registryReads = *registryReads
	return run
}

func resetBody(scope pipeline.PipelineScope, call string) string {
	return fmt.Sprintf("def main():\n    screentest.%s\n", fmt.Sprintf(call, scope.ScriptName, scope.EntrypointName))
}

func TestPipelineResetDomainBindingWiresTheRack(t *testing.T) {
	registered := pipeline.TouchlessPipelineScope()
	unregistered := pipeline.PipelineScope{ScriptName: "adhoc.star", EntrypointName: "main"}
	call := `pipeline_reset_domain("%s", "%s", "h1", rack_name = "r1")`

	run := runResetStarlark(t, resetBody(registered, call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].RackName != "r1" || !run.domainReads[0].ResolveRacks || !run.domainReads[0].RequireDomainName {
		t.Fatalf("topology reads = %+v, want one read for rack r1 resolving racks under a registered scope", run.domainReads)
	}
	if len(run.domainReset) != 1 || run.domainReset[0].RackName != "r1" || run.domainReset[0].DomainName != "d1" ||
		!slices.Equal(run.domainReset[0].OverrideRacks, []string{"r1"}) {
		t.Errorf("reset = %+v, want rack r1 of d1 with the resolved racks carried as override racks", run.domainReset)
	}

	run = runResetStarlark(t, resetBody(unregistered, call))
	if run.err != nil {
		t.Fatalf("unregistered workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].ResolveRacks || run.domainReads[0].RequireDomainName {
		t.Errorf("topology reads = %+v, want no rack resolution for an unregistered scope", run.domainReads)
	}
	if len(run.domainReset) != 1 || run.domainReset[0].RackName != "r1" || len(run.domainReset[0].OverrideRacks) != 0 {
		t.Errorf("reset = %+v, want the rack named and no override racks", run.domainReset)
	}
}

func TestPipelineResetDomainTestBindingWiresTheRack(t *testing.T) {
	registered := pipeline.TouchlessPipelineScope()
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", rack_name = "r1")`

	run := runResetStarlark(t, resetBody(registered, call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.domainReads) != 1 || run.domainReads[0].RackName != "r1" || run.domainReads[0].ResolveRacks {
		t.Fatalf("topology reads = %+v, want one read for rack r1 resolving no racks", run.domainReads)
	}
	if len(run.testsReset) != 1 || run.testsReset[0].RackName != "r1" || run.testsReset[0].DomainName != "d1" || run.testsReset[0].Phase != pipeline.PhaseSNST {
		t.Errorf("reset = %+v, want rack r1 of d1 at SNST", run.testsReset)
	}
}

func TestPipelineResetDomainTestBindingNamesTheRackInASubsetRefusal(t *testing.T) {
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", node_subset = ["elsewhere"], rack_name = "r1")`
	run := runResetStarlark(t, resetBody(pipeline.TouchlessPipelineScope(), call))
	if run.err == nil || !strings.Contains(run.err.Error(), `not in rack "r1" of the domain of "h1"`) {
		t.Errorf("err = %v, want the refusal to name the rack", run.err)
	}
	if len(run.testsReset) != 0 {
		t.Errorf("reset = %+v, want nothing reset", run.testsReset)
	}
}

func TestPipelineResetDomainTestBindingScopesTheResetToTheSuite(t *testing.T) {
	call := `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1", suite_name = "gpu_burn")`
	run := runResetStarlark(t, resetBody(pipeline.TouchlessPipelineScope(), call))
	if run.err != nil {
		t.Fatalf("workflow failed: %v", run.err)
	}
	if len(run.testsReset) != 1 || len(run.testsReset[0].Tests) != 1 || run.testsReset[0].Tests[0].PhaseName != "gpu_burn" {
		t.Errorf("reset = %+v, want one test scoped to suite gpu_burn", run.testsReset)
	}
}

// the reset bindings ask the registry whether their pipeline is registered:
// a pipeline the tenant registered names its domains and racks, and one it
// never registered does not
func TestPipelineResetBindingsAskTheRegistryWhetherThePipelineIsRegistered(t *testing.T) {
	t.Parallel()
	registered := pipeline.PipelineScope{ScriptName: pipeline.TouchlessPipelineScriptName, EntrypointName: "pipeline_canary"}
	unregistered := pipeline.TouchlessPipelineSpecScope()
	calls := map[string]string{
		"domain": `pipeline_reset_domain("%s", "%s", "h1")`,
		"test":   `pipeline_reset_domain_test("%s", "%s", "example_screen_test.star", "screen_test_ran", "SNST", "h1")`,
	}
	cases := []struct {
		name      string
		scope     pipeline.PipelineScope
		want      bool
		wantReads int
	}{
		{"registered", registered, true, 1},
		{"unregistered", unregistered, false, 1},
	}
	for binding, call := range calls {
		for _, tc := range cases {
			binding, call, tc := binding, call, tc
			t.Run(binding+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				run := runResetStarlarkAt(t, resetBody(tc.scope, call), registered)
				if run.err != nil {
					t.Fatalf("workflow failed: %v", run.err)
				}
				if run.registryReads != tc.wantReads {
					t.Errorf("registry reads = %d, want %d", run.registryReads, tc.wantReads)
				}
				if len(run.domainReads) != 1 || run.domainReads[0].RequireDomainName != tc.want {
					t.Fatalf("topology reads = %+v, want one with RequireDomainName %v", run.domainReads, tc.want)
				}
				if binding == "domain" && run.domainReads[0].ResolveRacks != tc.want {
					t.Errorf("topology reads = %+v, want ResolveRacks %v", run.domainReads, tc.want)
				}
			})
		}
	}
}
