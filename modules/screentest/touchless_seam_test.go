// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestDispatchWorkflowNamingIncludesValidatorEntrypoint(t *testing.T) {
	naming := screenTestWorkflowNaming{PipelineName: "example_pipeline", PhaseName: "smoke"}
	timestamp := func() int64 { return 1234567890 }
	seen := map[string]bool{}
	for _, entrypoint := range []string{"screen_test_dispatch", "screen_test_alternative"} {
		got := generateScreenTestWorkflowIDWithTimestamp(naming, "example.star", entrypoint, timestamp)
		want := "screen-test-example_pipeline-example.star-" + entrypoint + "-smoke-1234567890"
		if got != want || seen[got] {
			t.Fatalf("workflow ID = %q, want distinct ID %q", got, want)
		}
		seen[got] = true
	}
	for _, prefix := range []string{"", "custom"} {
		got := generateScreenTestWorkflowIDWithTimestamp(screenTestWorkflowNaming{Prefix: prefix}, "example.star", "screen_test_dispatch", timestamp)
		if prefix == "" {
			prefix = "example.star"
		}
		if want := "screen-test-" + prefix + "-screen_test_dispatch-1234567890"; got != want {
			t.Errorf("ordinary workflow ID = %q, want unchanged %q", got, want)
		}
	}
}

func TestTouchlessSeamValidatesDispatchPresetDuringResolution(t *testing.T) {
	tests := []struct {
		name            string
		acceptsDispatch bool
		contract        ValidatorContract
		phases          []*FixedPhaseConfig
		recorded        bool
		wantError       string
	}{
		{name: "single dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}},
		{name: "missing dispatch phase", acceptsDispatch: true, contract: ContractDispatch, wantError: "requires one single-group phase"},
		{name: "nil dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{nil}, wantError: "requires one single-group phase"},
		{name: "grouped dispatch phase", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeIndividual}}, wantError: "requires one single-group phase"},
		{name: "multiple dispatch phases", acceptsDispatch: true, contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}, {PhaseType: fixedPhaseTypeSingle}}, wantError: "requires one single-group phase"},
		{name: "argument without protocol declaration", acceptsDispatch: true, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, wantError: `requires contract="dispatch"`},
		{name: "protocol without argument declaration", contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, wantError: `must declare launch argument "dispatch_contract"`},
		{name: "recorded argument without protocol declaration", acceptsDispatch: true, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, recorded: true},
		{name: "recorded protocol without argument declaration", contract: ContractDispatch, phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}}, recorded: true},
		{name: "non-dispatch grouping unchanged", phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeIndividual}}},
		{name: "non-dispatch phases unchanged", phases: []*FixedPhaseConfig{{PhaseType: fixedPhaseTypeSingle}, {PhaseType: fixedPhaseTypeSingle}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			if tt.recorded {
				env.OnGetVersion(sharedStoreExecutionChangeID, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion).Once()
			}
			launchArgs := map[string]any{}
			if tt.acceptsDispatch {
				launchArgs[sharedresultstore.DispatchContractLaunchArg] = "template"
			}
			m := &Module{
				resolveScreenTestOptionsFn: temporalutil.NewExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions](
					"screentest", "resolve_screen_test_options", nil, temporalutil.DefaultFastTimeout),
			}
			env.RegisterActivityWithOptions(
				func(context.Context, resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
					return &screenTestOptions{Contract: tt.contract, LaunchArgs: launchArgs, PhaseConfigs: tt.phases}, nil
				},
				activity.RegisterOptions{Name: "screentest/resolve_screen_test_options"},
			)
			var resolved touchless.ResolvedScreenTest
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				resolved, err = (TouchlessSeam{Module: m}).ResolveScreenTest(ctx, "dispatch.star", "dispatch")
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || !strings.Contains(err.Error(), "dispatch.star/dispatch") {
					t.Fatalf("resolution error = %v, want incompatible dispatch preset rejected before launch", err)
				}
				if resolved.Handle() != nil {
					t.Error("invalid dispatch preset returned a launchable validator")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve validator: %v", err)
			}
			validator, ok := resolved.Handle().(*Validator)
			if !ok || !reflect.DeepEqual(validator.phaseConfigs, tt.phases) {
				t.Errorf("resolved validator = %#v, want the original phases", resolved.Handle())
			}
			env.AssertExpectations(t)
		})
	}
}
