// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline/pipelinetest"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestPipelineEligibleNodesFilterStarlarkHelpers(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	now := time.Date(2026, 7, 12, 10, 30, 0, 0, time.UTC)
	var appendCalls int
	var gotAppendArgs []pipeline.AppendPipelineEligibleNodesFilterArgs
	appendActivity := func(_ context.Context, args pipeline.AppendPipelineEligibleNodesFilterArgs) (*pipeline.AppendPipelineEligibleNodesFilterResult, error) {
		appendCalls++
		gotAppendArgs = append(gotAppendArgs, args)
		return &pipeline.AppendPipelineEligibleNodesFilterResult{
			PreviousNodeIDFilter: "gpu-rack-b005-T[01-18]",
			CurrentNodeIDFilter:  "gpu-rack-b005-T[01-18],gpu-rack-b114-T[01-18]",
			Warnings:             []string{"pipeline is currently running; this update will take effect on the next run"},
			CreatedBy:            "user@fixture.example.com",
			CreatedAt:            now,
			Reason:               args.Reason,
		}, nil
	}

	var setCalls int
	var gotSetArgs []pipeline.SetPipelineEligibleNodesFilterArgs
	setActivity := func(_ context.Context, args pipeline.SetPipelineEligibleNodesFilterArgs) (*pipeline.SetPipelineEligibleNodesFilterResult, error) {
		setCalls++
		gotSetArgs = append(gotSetArgs, args)
		currentNodeIDFilter := args.NodeIDFilter
		if currentNodeIDFilter == "" {
			currentNodeIDFilter = pipeline.PipelineEligibleNodesFilterNoMatch
		}
		return &pipeline.SetPipelineEligibleNodesFilterResult{
			PreviousNodeIDFilter: "gpu-rack-b005-T[01-18],gpu-rack-b114-T[01-18]",
			CurrentNodeIDFilter:  currentNodeIDFilter,
			CreatedBy:            "user@fixture.example.com",
			CreatedAt:            now,
			Reason:               args.Reason,
		}, nil
	}

	var getCalls int
	var gotGetArgs []pipeline.GetPipelineEligibleNodesFilterArgs
	getActivity := func(_ context.Context, args pipeline.GetPipelineEligibleNodesFilterArgs) (*pipeline.GetPipelineEligibleNodesFilterResult, error) {
		getCalls++
		gotGetArgs = append(gotGetArgs, args)
		return &pipeline.GetPipelineEligibleNodesFilterResult{
			NodeIDFilter: "gpu-rack-b140-T[01-18]",
		}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	stubPipelineRegistry(env, m, pipeline.TouchlessPipelineScope(), pipeline.TouchlessPipelineSpecScope())
	m.appendPipelineEligibleNodesFilterFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"append_pipeline_eligible_nodes_filter",
		appendActivity,
		temporalutil.DefaultFastTimeout,
	)
	m.setPipelineEligibleNodesFilterFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"set_pipeline_eligible_nodes_filter",
		setActivity,
		temporalutil.DefaultFastTimeout,
	)
	m.getPipelineEligibleNodesFilterFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"get_pipeline_eligible_nodes_filter",
		getActivity,
		temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(appendActivity, activity.RegisterOptions{Name: "screentest/append_pipeline_eligible_nodes_filter"})
	env.RegisterActivityWithOptions(setActivity, activity.RegisterOptions{Name: "screentest/set_pipeline_eligible_nodes_filter"})
	env.RegisterActivityWithOptions(getActivity, activity.RegisterOptions{Name: "screentest/get_pipeline_eligible_nodes_filter"})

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
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    appended = screentest.append_e2e_eligible_nodes_filter(
        "gpu-rack-b114-T[01-18]",
        reason = "add racks",
    )
    if appended.previous_node_id_filter != "gpu-rack-b005-T[01-18]":
        fail("unexpected previous filter: {}".format(appended.previous_node_id_filter))
    if appended.current_node_id_filter != "gpu-rack-b005-T[01-18],gpu-rack-b114-T[01-18]":
        fail("unexpected current filter: {}".format(appended.current_node_id_filter))
    if appended.created_by != "user@fixture.example.com":
        fail("unexpected created_by: {}".format(appended.created_by))
    if appended.created_at != "2026-07-12T10:30:00Z":
        fail("unexpected created_at: {}".format(appended.created_at))
    if appended.reason != "add racks":
        fail("unexpected reason: {}".format(appended.reason))
    if len(appended.warnings) != 1:
        fail("unexpected warning count: {}".format(len(appended.warnings)))

    replaced = screentest.set_e2e_eligible_nodes_filter(
        "gpu-rack-b140-T[01-18]",
        reason = "replace racks",
    )
    if replaced.previous_node_id_filter != "gpu-rack-b005-T[01-18],gpu-rack-b114-T[01-18]":
        fail("unexpected set previous filter: {}".format(replaced.previous_node_id_filter))
    if replaced.current_node_id_filter != "gpu-rack-b140-T[01-18]":
        fail("unexpected set current filter: {}".format(replaced.current_node_id_filter))
    if replaced.reason != "replace racks":
        fail("unexpected set reason: {}".format(replaced.reason))

    cleared = screentest.set_e2e_eligible_nodes_filter(
        "",
        reason = "clear racks",
    )
    if cleared.current_node_id_filter != "__no_e2e_eligible_nodes__":
        fail("unexpected clear current filter: {}".format(cleared.current_node_id_filter))

    all_observed = screentest.set_e2e_eligible_nodes_filter(
        "*",
        reason = "screen all observed",
    )
    if all_observed.current_node_id_filter != "*":
        fail("unexpected all observed current filter: {}".format(all_observed.current_node_id_filter))

    current = screentest.get_e2e_eligible_nodes_filter()
    if current.node_id_filter != "gpu-rack-b140-T[01-18]":
        fail("unexpected active filter: {}".format(current.node_id_filter))

    spec_appended = screentest.append_e2e_eligible_nodes_filter(
        "gpu-rack-b200-T[01-18]",
        reason = "add spec racks",
        pipeline_entrypoint_name = "pipeline_spec_main",
    )
    if spec_appended.reason != "add spec racks":
        fail("unexpected spec append reason: {}".format(spec_appended.reason))

    spec_replaced = screentest.set_e2e_eligible_nodes_filter(
        "gpu-rack-b201-T[01-18]",
        reason = "replace spec racks",
        pipeline_entrypoint_name = "pipeline_spec_main",
    )
    if spec_replaced.current_node_id_filter != "gpu-rack-b201-T[01-18]":
        fail("unexpected spec set current filter: {}".format(spec_replaced.current_node_id_filter))

    spec_current = screentest.get_e2e_eligible_nodes_filter(pipeline_entrypoint_name = "pipeline_spec_main")
    if spec_current.node_id_filter != "gpu-rack-b140-T[01-18]":
        fail("unexpected spec active filter: {}".format(spec_current.node_id_filter))
	`})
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

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if appendCalls != 2 {
		t.Fatalf("append activity calls = %d, want 2", appendCalls)
	}
	if gotAppendArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("append scope = %#v, want %#v", gotAppendArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if gotAppendArgs[0].NodeIDFilter != "gpu-rack-b114-T[01-18]" {
		t.Fatalf("append node_id_filter = %q, want gpu-rack-b114-T[01-18]", gotAppendArgs[0].NodeIDFilter)
	}
	if gotAppendArgs[0].Reason != "add racks" {
		t.Fatalf("append reason = %q, want add racks", gotAppendArgs[0].Reason)
	}
	if gotAppendArgs[1].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec append scope = %#v, want %#v", gotAppendArgs[1].Scope, pipeline.TouchlessPipelineSpecScope())
	}
	if setCalls != 4 {
		t.Fatalf("set activity calls = %d, want 4", setCalls)
	}
	if gotSetArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("set scope = %#v, want %#v", gotSetArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if gotSetArgs[0].NodeIDFilter != "gpu-rack-b140-T[01-18]" {
		t.Fatalf("set node_id_filter = %q, want gpu-rack-b140-T[01-18]", gotSetArgs[0].NodeIDFilter)
	}
	if gotSetArgs[0].Reason != "replace racks" {
		t.Fatalf("set reason = %q, want replace racks", gotSetArgs[0].Reason)
	}
	if gotSetArgs[1].NodeIDFilter != "" {
		t.Fatalf("clear node_id_filter = %q, want empty", gotSetArgs[1].NodeIDFilter)
	}
	if gotSetArgs[2].NodeIDFilter != pipeline.PipelineEligibleNodesFilterAllObserved {
		t.Fatalf("all observed node_id_filter = %q, want %q", gotSetArgs[2].NodeIDFilter, pipeline.PipelineEligibleNodesFilterAllObserved)
	}
	if gotSetArgs[3].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec set scope = %#v, want %#v", gotSetArgs[3].Scope, pipeline.TouchlessPipelineSpecScope())
	}
	if getCalls != 2 {
		t.Fatalf("get activity calls = %d, want 2", getCalls)
	}
	if gotGetArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("get scope = %#v, want %#v", gotGetArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if gotGetArgs[1].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec get scope = %#v, want %#v", gotGetArgs[1].Scope, pipeline.TouchlessPipelineSpecScope())
	}
}

func TestPipelineDomainThresholdOverrideStarlarkHelpers(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	now := time.Date(2026, 7, 14, 11, 45, 0, 0, time.UTC)
	env.SetStartTime(now)

	var createCalls int
	var gotCreateArgs []pipeline.CreatePipelineDomainThresholdOverrideArgs
	createActivity := func(_ context.Context, args pipeline.CreatePipelineDomainThresholdOverrideArgs) (*pipeline.CreatePipelineDomainThresholdOverrideResult, error) {
		createCalls++
		gotCreateArgs = append(gotCreateArgs, args)
		if !args.CreatedAt.Equal(now) {
			return nil, fmt.Errorf("created_at = %v, want %v", args.CreatedAt, now)
		}
		return &pipeline.CreatePipelineDomainThresholdOverrideResult{
			Overrides: []pipeline.PipelineDomainThresholdOverride{
				{
					ID:             101,
					ScriptName:     args.Scope.ScriptName,
					EntrypointName: args.Scope.EntrypointName,
					DomainName:     args.DomainName,
					Phase:          args.Phases[0],
					MinNodes:       args.MinNodes,
					OverrideReason: args.OverrideReason,
					CreatedBy:      "user@fixture.example.com",
					CreatedAt:      args.CreatedAt,
					UpdatedAt:      args.CreatedAt,
				},
				{
					ID:             102,
					ScriptName:     args.Scope.ScriptName,
					EntrypointName: args.Scope.EntrypointName,
					DomainName:     args.DomainName,
					Phase:          args.Phases[1],
					MinNodes:       args.MinNodes,
					OverrideReason: args.OverrideReason,
					CreatedBy:      "user@fixture.example.com",
					CreatedAt:      args.CreatedAt,
					UpdatedAt:      args.CreatedAt,
				},
			},
		}, nil
	}

	var getCalls int
	var gotGetArgs []pipeline.GetActivePipelineDomainThresholdOverridesArgs
	getActivity := func(_ context.Context, args pipeline.GetActivePipelineDomainThresholdOverridesArgs) (*pipeline.GetActivePipelineDomainThresholdOverridesResult, error) {
		getCalls++
		gotGetArgs = append(gotGetArgs, args)
		overrideID := int64(101)
		if args.Scope == pipeline.TouchlessPipelineSpecScope() {
			overrideID = 201
		}
		return &pipeline.GetActivePipelineDomainThresholdOverridesResult{
			Overrides: []pipeline.PipelineDomainThresholdOverride{
				{
					ID:             overrideID,
					ScriptName:     args.Scope.ScriptName,
					EntrypointName: args.Scope.EntrypointName,
					DomainName:     "gpu-rack-b086",
					Phase:          pipeline.PhaseMNST,
					MinNodes:       15,
					OverrideReason: "known bad nodes excluded",
					CreatedBy:      "user@fixture.example.com",
					CreatedAt:      now,
					UpdatedAt:      now,
				},
			},
		}, nil
	}

	var markCalls int
	var gotMarkArgs []pipeline.MarkPipelineDomainThresholdOverridesUsedArgs
	markActivity := func(_ context.Context, args pipeline.MarkPipelineDomainThresholdOverridesUsedArgs) (*pipeline.MarkPipelineDomainThresholdOverridesUsedResult, error) {
		markCalls++
		gotMarkArgs = append(gotMarkArgs, args)
		if !args.UsedAt.Equal(now) {
			return nil, fmt.Errorf("used_at = %v, want %v", args.UsedAt, now)
		}
		usedAt := args.UsedAt
		return &pipeline.MarkPipelineDomainThresholdOverridesUsedResult{
			Overrides: []pipeline.PipelineDomainThresholdOverride{
				{
					ID:             args.OverrideIDs[0],
					ScriptName:     args.Scope.ScriptName,
					EntrypointName: args.Scope.EntrypointName,
					DomainName:     "gpu-rack-b086",
					Phase:          pipeline.PhaseMNST,
					MinNodes:       15,
					OverrideReason: "known bad nodes excluded",
					CreatedBy:      "user@fixture.example.com",
					CreatedAt:      now,
					UsedAt:         &usedAt,
					UpdatedAt:      usedAt,
				},
			},
		}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	stubPipelineRegistry(env, m, pipeline.TouchlessPipelineScope(), pipeline.TouchlessPipelineSpecScope())
	m.createPipelineDomainThresholdOverrideFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"create_pipeline_domain_threshold_override",
		createActivity,
		temporalutil.DefaultFastTimeout,
	)
	m.getActivePipelineDomainThresholdOverridesFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"get_active_pipeline_domain_threshold_overrides",
		getActivity,
		temporalutil.DefaultFastTimeout,
	)
	m.markPipelineDomainThresholdOverridesUsedFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"mark_pipeline_domain_threshold_overrides_used",
		markActivity,
		temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(createActivity, activity.RegisterOptions{Name: "screentest/create_pipeline_domain_threshold_override"})
	env.RegisterActivityWithOptions(getActivity, activity.RegisterOptions{Name: "screentest/get_active_pipeline_domain_threshold_overrides"})
	env.RegisterActivityWithOptions(markActivity, activity.RegisterOptions{Name: "screentest/mark_pipeline_domain_threshold_overrides_used"})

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
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    created = screentest.create_e2e_domain_threshold_override(
        "gpu-rack-b086",
        ["MNST", "MRST"],
        15,
        override_reason = "known bad nodes excluded",
    )
    if len(created.overrides) != 2:
        fail("unexpected created override count: {}".format(len(created.overrides)))
    if created.overrides[0].phase != "MNST":
        fail("unexpected first phase: {}".format(created.overrides[0].phase))
    if created.overrides[0].created_at != "2026-07-14T11:45:00Z":
        fail("unexpected created_at: {}".format(created.overrides[0].created_at))
    if created.overrides[0].used_at != "":
        fail("created override should not be used yet: {}".format(created.overrides[0].used_at))

    active = screentest.get_active_e2e_domain_threshold_overrides()
    if len(active.overrides) != 1:
        fail("unexpected active override count: {}".format(len(active.overrides)))
    if active.overrides[0].id != 101:
        fail("unexpected active override id: {}".format(active.overrides[0].id))

    used = screentest.mark_e2e_domain_threshold_overrides_used([active.overrides[0].id])
    if len(used.overrides) != 1:
        fail("unexpected used override count: {}".format(len(used.overrides)))
    if used.overrides[0].used_at != "2026-07-14T11:45:00Z":
        fail("unexpected used_at: {}".format(used.overrides[0].used_at))

    spec_created = screentest.create_e2e_domain_threshold_override(
        "gpu-rack-b200",
        ["MNST", "MRST"],
        12,
        override_reason = "spec threshold",
        pipeline_entrypoint_name = "pipeline_spec_main",
    )
    if len(spec_created.overrides) != 2:
        fail("unexpected spec created override count: {}".format(len(spec_created.overrides)))

    spec_active = screentest.get_active_e2e_domain_threshold_overrides(pipeline_entrypoint_name = "pipeline_spec_main")
    if len(spec_active.overrides) != 1:
        fail("unexpected spec active override count: {}".format(len(spec_active.overrides)))

    spec_used = screentest.mark_e2e_domain_threshold_overrides_used([spec_active.overrides[0].id], pipeline_entrypoint_name = "pipeline_spec_main")
    if len(spec_used.overrides) != 1:
        fail("unexpected spec used override count: {}".format(len(spec_used.overrides)))
`})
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

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if createCalls != 2 {
		t.Fatalf("create activity calls = %d, want 2", createCalls)
	}
	if gotCreateArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("create scope = %#v, want %#v", gotCreateArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if gotCreateArgs[0].DomainName != "gpu-rack-b086" {
		t.Fatalf("create domain_name = %q, want gpu-rack-b086", gotCreateArgs[0].DomainName)
	}
	if !slices.Equal(gotCreateArgs[0].Phases, []pipeline.PhaseType{pipeline.PhaseMNST, pipeline.PhaseMRST}) {
		t.Fatalf("create phases = %#v, want MNST/MRST", gotCreateArgs[0].Phases)
	}
	if gotCreateArgs[0].MinNodes != 15 {
		t.Fatalf("create min_nodes = %d, want 15", gotCreateArgs[0].MinNodes)
	}
	if gotCreateArgs[1].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec create scope = %#v, want %#v", gotCreateArgs[1].Scope, pipeline.TouchlessPipelineSpecScope())
	}
	if getCalls != 2 {
		t.Fatalf("get activity calls = %d, want 2", getCalls)
	}
	if gotGetArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("get scope = %#v, want %#v", gotGetArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if gotGetArgs[1].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec get scope = %#v, want %#v", gotGetArgs[1].Scope, pipeline.TouchlessPipelineSpecScope())
	}
	if markCalls != 2 {
		t.Fatalf("mark-used activity calls = %d, want 2", markCalls)
	}
	if gotMarkArgs[0].Scope != pipeline.TouchlessPipelineScope() {
		t.Fatalf("mark-used scope = %#v, want %#v", gotMarkArgs[0].Scope, pipeline.TouchlessPipelineScope())
	}
	if !slices.Equal(gotMarkArgs[0].OverrideIDs, []int64{101}) {
		t.Fatalf("mark-used override_ids = %#v, want [101]", gotMarkArgs[0].OverrideIDs)
	}
	if gotMarkArgs[1].Scope != pipeline.TouchlessPipelineSpecScope() {
		t.Fatalf("spec mark-used scope = %#v, want %#v", gotMarkArgs[1].Scope, pipeline.TouchlessPipelineSpecScope())
	}
	if !slices.Equal(gotMarkArgs[1].OverrideIDs, []int64{201}) {
		t.Fatalf("spec mark-used override_ids = %#v, want [201]", gotMarkArgs[1].OverrideIDs)
	}
}

func TestPipelineActivityValidationErrorsAreNonRetryable(t *testing.T) {
	sta := &screentestActivities{}

	_, err := sta.appendPipelineEligibleNodesFilter(context.Background(), pipeline.AppendPipelineEligibleNodesFilterArgs{
		Scope:        pipeline.TouchlessPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18]",
	})
	assertNonRetryableApplicationError(t, err)

	ctx := identity.WithIdentity(context.Background(), identity.ForUser("user@fixture.example.com", ""))
	_, err = sta.appendPipelineEligibleNodesFilter(ctx, pipeline.AppendPipelineEligibleNodesFilterArgs{
		Scope:        pipeline.TouchlessPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18",
	})
	assertNonRetryableApplicationError(t, err)

	_, err = sta.setPipelineEligibleNodesFilter(ctx, pipeline.SetPipelineEligibleNodesFilterArgs{
		Scope:        pipeline.TouchlessPipelineScope(),
		NodeIDFilter: "gpu-rack-b114-T[01-18",
	})
	assertNonRetryableApplicationError(t, err)

	_, err = sta.createPipelineDomainThresholdOverride(context.Background(), pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:      pipeline.TouchlessPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []pipeline.PhaseType{pipeline.PhaseMNST},
		MinNodes:   15,
		CreatedAt:  time.Date(2026, 7, 14, 11, 45, 0, 0, time.UTC),
	})
	assertNonRetryableApplicationError(t, err)

	pool := dbtest.NewMaestroTestDB(t)
	sta = &screentestActivities{module: &Module{pool: pool}}
	_, err = sta.createPipelineDomainThresholdOverride(ctx, pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:      pipeline.TouchlessPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []pipeline.PhaseType{pipeline.PhaseMRST},
		CreatedAt:  time.Date(2026, 7, 14, 11, 45, 0, 0, time.UTC),
	})
	assertNonRetryableApplicationError(t, err)

	// a phase outside the registered spec is the caller's mistake
	tenantCtx := tenant.NewContext(ctx, &tenant.TenantContext{SelectedTenants: []uuid.UUID{tenant.DefaultTenantUUID}})
	pipelinetest.SeedRegisteredPipeline(t, tenantCtx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, []pipeline.SpecPhase{
		{Name: pipeline.PhaseMRST, ScopeLevel: pipeline.ScopeLevelDomain},
	})
	_, err = sta.createPipelineDomainThresholdOverride(tenantCtx, pipeline.CreatePipelineDomainThresholdOverrideArgs{
		Scope:      pipeline.TouchlessPipelineScope(),
		DomainName: "gpu-rack-b086",
		Phases:     []pipeline.PhaseType{pipeline.PhaseFastInDomain},
		MinNodes:   1,
		CreatedAt:  time.Date(2026, 7, 14, 11, 45, 0, 0, time.UTC),
	})
	assertNonRetryableApplicationError(t, err)
	if !strings.Contains(err.Error(), `phase "FAST_IN_DOMAIN" is not in pipeline`) {
		t.Fatalf("error = %q, want the phase outside the spec refused", err)
	}
}

func TestSetPipelineEligibleNodesFilterWithoutSlurm(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	sta := &screentestActivities{module: &Module{pool: pool}}
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenant.DefaultTenantUUID.String())
	ctx = identity.WithIdentity(ctx, identity.ForUser("user@fixture.example.com", ""))
	// a filter is pipeline state, which only a registered pipeline holds
	pipelinetest.SeedRegisteredPipeline(t, ctx, pool, pipeline.TouchlessPipelineScope(), pipeline.E2ETouchlessPipelineTag, nil)

	result, err := sta.setPipelineEligibleNodesFilter(ctx, pipeline.SetPipelineEligibleNodesFilterArgs{
		Scope:        pipeline.TouchlessPipelineScope(),
		NodeIDFilter: "gpu-node-a1",
	})
	if err != nil {
		t.Fatalf("set filter without a Slurm provider: %v", err)
	}
	if result.CurrentNodeIDFilter != "gpu-node-a1" {
		t.Fatalf("current filter = %q, want gpu-node-a1", result.CurrentNodeIDFilter)
	}
	if len(result.Warnings) != 0 {
		t.Fatalf("warnings = %v, want none without a Slurm provider", result.Warnings)
	}
}

func assertNonRetryableApplicationError(t *testing.T, err error) {
	t.Helper()
	var applicationErr *temporal.ApplicationError
	if !errors.As(err, &applicationErr) {
		t.Fatalf("error = %T, want ApplicationError", err)
	}
	if !applicationErr.NonRetryable() {
		t.Fatal("application error is retryable, want non-retryable")
	}
}

func TestE2EDynamicThresholdTagsActivityRoundTrip(t *testing.T) {
	t.Parallel()
	pool := dbtest.NewMaestroTestDB(t)
	sta := &screentestActivities{module: &Module{
		pool:   pool,
		logger: slogt.New(t),
		config: &ModuleConfig{},
	}}
	ctx := identity.WithIdentity(context.Background(), identity.ForUser("op@example.com", ""))

	// Unset tenant returns empty hw/sw.
	got, err := sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		t.Fatalf("get (unset): %v", err)
	}
	if got.Hw != "" || got.Sw != "" {
		t.Fatalf("get (unset) = %+v, want empty hw/sw", got)
	}

	// Set then read back; set_by is captured from the caller identity for traceability.
	if _, err = sta.setE2EDynamicThresholdTags(ctx, setE2EDynamicThresholdTagsArgs{Hw: "gb200", Sw: "fw-580.126.20", Reason: "initial"}); err != nil {
		t.Fatalf("set: %v", err)
	}
	got, err = sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Hw != "gb200" || got.Sw != "fw-580.126.20" || got.Reason != "initial" {
		t.Fatalf("get = %+v, want gb200/fw-580.126.20/initial", got)
	}
	if got.SetBy != "op@example.com" {
		t.Fatalf("get.SetBy = %q, want op@example.com", got.SetBy)
	}

	// Upsert overwrites in place (single row per tenant).
	if _, err = sta.setE2EDynamicThresholdTags(ctx, setE2EDynamicThresholdTagsArgs{Hw: "gb200", Sw: "fw-590.00.00", Reason: "bump"}); err != nil {
		t.Fatalf("set (upsert): %v", err)
	}
	got, err = sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		t.Fatalf("get (after upsert): %v", err)
	}
	if got.Sw != "fw-590.00.00" {
		t.Fatalf("get (after upsert).Sw = %q, want fw-590.00.00", got.Sw)
	}

	// A value that would form a tag the screentest_tags CHECK rejects is refused at set-time,
	// and the rejected set must not mutate the stored value.
	if _, err = sta.setE2EDynamicThresholdTags(ctx, setE2EDynamicThresholdTagsArgs{Hw: "bad config", Sw: "ok"}); err == nil {
		t.Fatal("set with invalid hw succeeded, want rejection")
	}
	got, err = sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		t.Fatalf("get (after rejected set): %v", err)
	}
	if got.Sw != "fw-590.00.00" {
		t.Fatalf("rejected set mutated store: Sw = %q, want fw-590.00.00", got.Sw)
	}

	// Clearing with empty values is allowed and reads back empty.
	if _, err = sta.setE2EDynamicThresholdTags(ctx, setE2EDynamicThresholdTagsArgs{Reason: "clear"}); err != nil {
		t.Fatalf("clear: %v", err)
	}
	got, err = sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		t.Fatalf("get (after clear): %v", err)
	}
	if got.Hw != "" || got.Sw != "" {
		t.Fatalf("get (after clear) = %+v, want empty hw/sw", got)
	}
}

func TestE2EDynamicThresholdTagsFormedTags(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   e2eDynamicThresholdTags
		want []string
	}{
		{"both", e2eDynamicThresholdTags{Hw: "gb200", Sw: "fw-580.126.20"}, []string{"hw_config:gb200", "sw_config:fw-580.126.20"}},
		{"hw_only", e2eDynamicThresholdTags{Hw: "gb200"}, []string{"hw_config:gb200"}},
		{"sw_only", e2eDynamicThresholdTags{Sw: "cuda-12.4"}, []string{"sw_config:cuda-12.4"}},
		{"both_empty", e2eDynamicThresholdTags{}, []string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.in.tags()
			if len(got) != len(tc.want) {
				t.Fatalf("tags() = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("tags() = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

func TestE2EDynamicThresholdTagsStarlarkHelpers(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	var setCalls int
	var gotSetArgs setE2EDynamicThresholdTagsArgs
	setActivity := func(_ context.Context, args setE2EDynamicThresholdTagsArgs) (*e2eDynamicThresholdTags, error) {
		setCalls++
		gotSetArgs = args
		// echo back the stored values, as the real activity does
		return &e2eDynamicThresholdTags{Hw: args.Hw, Sw: args.Sw, Reason: args.Reason}, nil
	}

	var getCalls int
	getActivity := func(_ context.Context, _ getE2EDynamicThresholdTagsArgs) (*e2eDynamicThresholdTags, error) {
		getCalls++
		return &e2eDynamicThresholdTags{Hw: "gb200", Sw: "fw-580.126.20", Reason: "initial"}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	m.setE2EDynamicThresholdTagsFn = temporalutil.NewExecuteActivityFunc(
		"screentest", "set_e2e_dynamic_threshold_tags", setActivity, temporalutil.DefaultFastTimeout,
	)
	m.getE2EDynamicThresholdTagsFn = temporalutil.NewExecuteActivityFunc(
		"screentest", "get_e2e_dynamic_threshold_tags", getActivity, temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(setActivity, activity.RegisterOptions{Name: "screentest/set_e2e_dynamic_threshold_tags"})
	env.RegisterActivityWithOptions(getActivity, activity.RegisterOptions{Name: "screentest/get_e2e_dynamic_threshold_tags"})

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
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    stored = screentest.set_e2e_dynamic_threshold_tags("gb200", "fw-580.126.20", reason = "initial")
    if stored.hw != "gb200":
        fail("unexpected set hw: {}".format(stored.hw))
    if stored.sw != "fw-580.126.20":
        fail("unexpected set sw: {}".format(stored.sw))
    if stored.reason != "initial":
        fail("unexpected set reason: {}".format(stored.reason))

    current = screentest.get_e2e_dynamic_threshold_tags()
    if current.hw != "gb200":
        fail("unexpected get hw: {}".format(current.hw))
    if current.sw != "fw-580.126.20":
        fail("unexpected get sw: {}".format(current.sw))
    if current.tags != ["hw_config:gb200", "sw_config:fw-580.126.20"]:
        fail("unexpected get tags: {}".format(current.tags))
	`})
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

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if setCalls != 1 {
		t.Fatalf("set activity calls = %d, want 1", setCalls)
	}
	if gotSetArgs.Hw != "gb200" || gotSetArgs.Sw != "fw-580.126.20" || gotSetArgs.Reason != "initial" {
		t.Fatalf("set args = %+v, want gb200/fw-580.126.20/initial", gotSetArgs)
	}
	if getCalls != 1 {
		t.Fatalf("get activity calls = %d, want 1", getCalls)
	}
}

// TestNewPipelineResetResult covers what the reset bindings hand back to the operator: the
// hostnames actually reset, and every skipped hostname carrying the reason it was skipped rather
// than leaving the caller to infer it.
func TestNewPipelineResetResult(t *testing.T) {
	t.Parallel()

	// Node IDs arrive sorted from the binding; hostnames must not inherit that order blindly.
	datacenterNodeIDs := []string{"dcn-a", "dcn-b", "dcn-c"}
	datacenterNodeHostnames := map[string]string{
		"dcn-a": "topo72001-T03",
		"dcn-b": "topo72001-T01",
		"dcn-c": "topo72001-T02",
	}
	resetAt := time.Date(2026, 7, 23, 12, 0, 0, 0, time.UTC)

	result := newPipelineResetResult(pipelineResetResultArgs{
		DomainName:              "topo72001",
		DatacenterNodeIDs:       datacenterNodeIDs,
		DatacenterNodeHostnames: datacenterNodeHostnames,
		Outcomes: map[string]string{
			"dcn-a": outcomeFlipped,
			"dcn-b": outcomeFlipped,
			"dcn-c": outcomeAlreadyInProgress,
		},
		Skipped: []string{"topo72001-T04"},
		ResetAt: resetAt,
	})

	if result.DomainName != "topo72001" {
		t.Errorf("DomainName = %q, want topo72001", result.DomainName)
	}
	wantHostnames := []string{"topo72001-T01", "topo72001-T02", "topo72001-T03"}
	if !slices.Equal(result.ResetHostnames, wantHostnames) {
		t.Errorf("ResetHostnames = %v, want %v", result.ResetHostnames, wantHostnames)
	}
	if !result.ResetAt.Equal(resetAt) {
		t.Errorf("ResetAt = %v, want %v", result.ResetAt, resetAt)
	}
	if len(result.SkippedNodes) != 1 {
		t.Fatalf("SkippedNodes = %v, want one entry", result.SkippedNodes)
	}
	if got := result.SkippedNodes[0]["hostname"]; got != "topo72001-T04" {
		t.Errorf("skipped hostname = %v, want topo72001-T04", got)
	}
	if got := result.SkippedNodes[0]["reason"]; got != skipReasonNoRegistryEntry {
		t.Errorf("skipped reason = %v, want %q", got, skipReasonNoRegistryEntry)
	}

	// reset_hostnames_details describes the same set as reset_hostnames, carrying each node's outcome. The
	// already-running node is reported, not dropped: it was reset like the rest.
	wantNodes := []map[string]any{
		{"hostname": "topo72001-T01", "outcome": outcomeFlipped},
		{"hostname": "topo72001-T02", "outcome": outcomeAlreadyInProgress},
		{"hostname": "topo72001-T03", "outcome": outcomeFlipped},
	}
	if !reflect.DeepEqual(result.ResetHostnamesDetails, wantNodes) {
		t.Errorf("ResetHostnamesDetails = %v, want %v", result.ResetHostnamesDetails, wantNodes)
	}

	// A node the registry resolved but that carries no hostname must not become an empty entry.
	sparse := newPipelineResetResult(pipelineResetResultArgs{
		DomainName:              "topo72001",
		DatacenterNodeIDs:       []string{"dcn-a", "dcn-missing"},
		DatacenterNodeHostnames: map[string]string{"dcn-a": "topo72001-T03"},
		Outcomes:                map[string]string{"dcn-a": outcomeCleared},
		ResetAt:                 resetAt,
	})
	if !slices.Equal(sparse.ResetHostnames, []string{"topo72001-T03"}) {
		t.Errorf("ResetHostnames = %v, want only topo72001-T03", sparse.ResetHostnames)
	}
	if len(sparse.SkippedNodes) != 0 {
		t.Errorf("SkippedNodes = %v, want empty", sparse.SkippedNodes)
	}
	if len(sparse.ResetHostnamesDetails) != 1 || sparse.ResetHostnamesDetails[0]["outcome"] != outcomeCleared {
		t.Errorf("ResetHostnamesDetails = %v, want a single cleared entry", sparse.ResetHostnamesDetails)
	}
}

func TestSharedPipelineApplyTransitionBatchLeavesUnresolvableDomainBlank(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	var gotHostnames []string
	var gotDomainNames []string

	modules := scriptrt.NewModules(
		scriptrt.WithModule("slurm", scriptrt.ModuleFunc(
			"fake slurm module",
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return scriptrt.StarDict{
					"get_domain_name": scriptrt.MakeStarFn(
						"Resolve a fake domain name for tests.",
						[]scriptrt.Param{{Name: "hostname", Doc: "Hostname to resolve."}},
						[]scriptrt.Return{{Name: "domain_name", Doc: "Resolved domain name."}},
						func(ctx workflow.Context, hostname string) (string, error) {
							switch hostname {
							case "gpu-rack-B001-T01":
								return "gpu-rack-B001", nil
							case "gpu-rack-b007-T01":
								return "gpu-rack-b007", nil
							case "template10":
								return "", fmt.Errorf("hostname does not resolve to any domain")
							default:
								return "", fmt.Errorf("unexpected hostname %q", hostname)
							}
						},
					),
				}
			},
		)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			"fake screentest module",
			func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
				return scriptrt.StarDict{
					"batch_apply_node_transition": scriptrt.MakeStarFn(
						"Capture batch transition inputs for tests.",
						[]scriptrt.Param{
							{Name: "transition_args", Doc: "Ignored test input."},
							{Name: "state_args", Doc: "Ignored test input."},
							{Name: "hostnames", Doc: "Hostnames in the batch."},
							{Name: "domain_names", Doc: "Domain names in the batch.", Optional: true, Default: []string{}},
						},
						[]scriptrt.Return{
							{Name: "skipped_hostnames", Doc: "Skipped hostnames."},
							{Name: "failed_hostnames", Doc: "Failed hostnames."},
						},
						func(ctx workflow.Context, transitionArgs, stateArgs string, hostnames, domainNames []string) ([]string, []string, error) {
							gotHostnames = append([]string(nil), hostnames...)
							gotDomainNames = append([]string(nil), domainNames...)
							return nil, nil, nil
						},
					),
				}
			},
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def _apply_transition_batch(transition_args, state_args, hostnames):
    """Dispatch a test transition batch.

    Args:
        transition_args: string, ignored test input.
        state_args: string, ignored test input.
        hostnames: list[string], hostnames to dispatch.
    """
    if not hostnames:
        return

    hostnames = {hostname: None for hostname in hostnames}.keys()

    domain_names = []
    for hostname in hostnames:
        domain_name_result = slurm.get_domain_name(hostname, maestro = {"use_result": True})
        if domain_name_result.is_err():
            domain_names.append("")
            continue
        domain_names.append(domain_name_result.value)

    screentest.batch_apply_node_transition(
        transition_args,
        state_args,
        hostnames,
        domain_names = domain_names,
    )
`})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		applyTransitionBatch, getErr := session.GetGlobal("_apply_transition_batch")
		if getErr != nil {
			return getErr
		}
		applyTransitionBatchFn, ok := applyTransitionBatch.(*starlark.Function)
		if !ok {
			return errors.New("_apply_transition_batch is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, applyTransitionBatchFn, map[string]any{
			"transition_args": "transition",
			"state_args":      "state",
			"hostnames":       []string{"gpu-rack-B001-T01", "gpu-rack-b007-T01", "template10", "gpu-rack-B001-T01"},
		})
		return executeErr
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if !reflect.DeepEqual(gotHostnames, []string{"gpu-rack-B001-T01", "gpu-rack-b007-T01", "template10"}) {
		t.Fatalf("hostnames = %v, want %v", gotHostnames, []string{"gpu-rack-B001-T01", "gpu-rack-b007-T01", "template10"})
	}
	if !reflect.DeepEqual(gotDomainNames, []string{"gpu-rack-B001", "gpu-rack-b007", ""}) {
		t.Fatalf("domain_names = %v, want %v", gotDomainNames, []string{"gpu-rack-B001", "gpu-rack-b007", ""})
	}
}

// a new resolution reads the options through the worker-side activity and
// never the entrypoint lookup, which records the whole script in history.
// wfOps stays nil, so a fall-through to that lookup fails the workflow
func TestResolveScreenTestReadsOptionsThroughActivity(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{
		resolveScreenTestOptionsFn: temporalutil.NewExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions](
			"screentest", "resolve_screen_test_options", nil, temporalutil.DefaultFastTimeout),
	}
	scriptID := uuid.New()
	var gotArgs resolveScreenTestOptionsArgs
	env.RegisterActivityWithOptions(
		func(_ context.Context, args resolveScreenTestOptionsArgs) (*screenTestOptions, error) {
			gotArgs = args
			return &screenTestOptions{
				ScriptID:     scriptID,
				LaunchArgs:   map[string]any{"mode": "full", "dispatch_contract": ""},
				PhaseConfigs: []*FixedPhaseConfig{{PhaseName: "p1", PhaseType: "validation"}},
				NodeLockMode: NodeLockBestEffort,
			}, nil
		},
		activity.RegisterOptions{Name: "screentest/resolve_screen_test_options"},
	)
	var validator *Validator
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		validator, err = m.ResolveScreenTest(ctx, "st", "snst")
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("ResolveScreenTest: %v", err)
	}
	if gotArgs.ScriptName != "st" || gotArgs.EntrypointName != createEntrypointName("snst") {
		t.Errorf("activity args = %+v, want st and the snst entrypoint", gotArgs)
	}
	if validator.scriptName != "st" || validator.workflowName != "snst" || validator.scriptID != scriptID ||
		validator.launchArgs["mode"] != "full" || len(validator.phaseConfigs) != 1 || validator.nodeLockMode != NodeLockBestEffort {
		t.Errorf("validator = %+v, want the activity's options", validator)
	}
	if got, want := validator.DeclaredLaunchArgNames(), []string{"dispatch_contract", "mode"}; !slices.Equal(got, want) {
		t.Errorf("declared launch args = %v, want %v", got, want)
	}
}

func TestLaunchScreenTestGateVerdicts(t *testing.T) {
	setup := func(t *testing.T, launchable []string, gateErr error) (*testsuite.TestWorkflowEnvironment, *Module) {
		t.Helper()
		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		m := &Module{
			executeScreenTestCanLaunchFn: temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult](
				"screentest", "execute_screen_test_can_launch_fn", nil, temporalutil.DefaultFastTimeout),
		}
		env.RegisterActivityWithOptions(
			func(_ context.Context, args executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
				if gateErr != nil {
					return nil, gateErr
				}
				return &executeScreenTestCanLaunchFnResult{Hostnames: launchable}, nil
			},
			activity.RegisterOptions{Name: "screentest/execute_screen_test_can_launch_fn"},
		)
		return env, m
	}
	launch := func(env *testsuite.TestWorkflowEnvironment, m *Module, minLaunchable int) (bool, []string, error) {
		var launched bool
		var launchable []string
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			var err error
			launched, _, launchable, err = m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				Validator: &Validator{scriptName: "st", workflowName: "snst"},
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"n1", "n2"}, Tags: []string{"t"}, MinLaunchable: minLaunchable,
				},
				RunAsync: true,
			})
			return err
		})
		return launched, launchable, env.GetWorkflowError()
	}

	t.Run("undeclared built arguments fail before child launch", func(t *testing.T) {
		env, m := setup(t, []string{"n1"}, nil)
		built := false
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			_, _, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				Validator: &Validator{scriptName: "st", workflowName: "snst", launchArgs: map[string]any{"mode": "safe"}},
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"n1"}, Tags: []string{"t"}, MinLaunchable: 1,
					LaunchArgsFor: func([]string) (map[string]any, error) {
						built = true
						return map[string]any{"unknown": "value"}, nil
					},
				},
				RunAsync: true,
			})
			return err
		})
		err := env.GetWorkflowError()
		if err == nil || !strings.Contains(err.Error(), `launch argument "unknown" is not declared`) {
			t.Fatalf("LaunchScreenTest error = %v, want undeclared argument", err)
		}
		if !built {
			t.Error("launch arguments were not built after the gate accepted the nodes")
		}
	})

	t.Run("a floor outside the request fails closed", func(t *testing.T) {
		env, m := setup(t, []string{"n1", "n2"}, nil)
		if _, _, err := launch(env, m, 0); err == nil {
			t.Error("a zero launch floor was accepted; it would launch on nothing")
		}
		env, m = setup(t, []string{"n1", "n2"}, nil)
		if _, _, err := launch(env, m, 3); err == nil {
			t.Error("a floor above the request was accepted; it can never be met")
		}
	})

	t.Run("a verdict below the floor refuses, naming the acceptance", func(t *testing.T) {
		env, m := setup(t, []string{"n1"}, nil)
		launched, launchable, err := launch(env, m, 2)
		if err != nil {
			t.Fatalf("refusal must be a verdict, not an error: %v", err)
		}
		if launched || len(launchable) != 1 || launchable[0] != "n1" {
			t.Errorf("verdict = (%v, %v), want refused with the gate's acceptance named", launched, launchable)
		}
	})

	t.Run("empty verdict refuses under any floor", func(t *testing.T) {
		env, m := setup(t, []string{}, nil)
		launched, _, err := launch(env, m, 1)
		if err != nil || launched {
			t.Errorf("empty gate verdict = (%v, %v), want a quiet refusal", launched, err)
		}
	})

	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "gate errors propagate before building arguments", err: errors.New("lock table unreachable")},
		{name: "gate cancellation propagates before building arguments", err: temporal.NewCanceledError()},
	} {
		t.Run(test.name, func(t *testing.T) {
			env, m := setup(t, nil, test.err)
			called := false
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, _, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
					Validator: &Validator{scriptName: "st", workflowName: "snst"},
					ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
						Hostnames: []string{"n1", "n2"}, Tags: []string{"t"}, MinLaunchable: 2,
						LaunchArgsFor: func([]string) (map[string]any, error) {
							called = true
							return nil, nil
						},
					},
					RunAsync: true,
				})
				return err
			})
			err := env.GetWorkflowError()
			if err == nil || !strings.Contains(err.Error(), "execute can-launch gate for st/snst") {
				t.Fatalf("LaunchScreenTest error = %v, want the wrapped gate error", err)
			}
			if temporal.IsCanceledError(err) != temporal.IsCanceledError(test.err) {
				t.Errorf("cancellation changed while wrapping gate error: %v", err)
			}
			if called {
				t.Error("launch arguments were built after the gate failed")
			}
		})
	}

	t.Run("launch arguments see only the accepted subset", func(t *testing.T) {
		env, m := setup(t, []string{"n1"}, nil)
		var got []string
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			_, _, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				Validator: &Validator{scriptName: "st", workflowName: "snst"},
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"n1", "n2"}, Tags: []string{"t"}, MinLaunchable: 1,
					LaunchArgsFor: func(launchable []string) (map[string]any, error) {
						got = slices.Clone(launchable)
						return nil, errors.New("stop before child launch")
					},
				},
				RunAsync: true,
			})
			return err
		})
		if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "stop before child launch") {
			t.Fatalf("LaunchScreenTest error = %v, want the launch-argument error", err)
		}
		if !slices.Equal(got, []string{"n1"}) {
			t.Errorf("launch-argument hostnames = %v, want the gate's accepted subset", got)
		}
	})

	t.Run("a refused gate never builds launch arguments", func(t *testing.T) {
		env, m := setup(t, []string{"n1"}, nil)
		called := false
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			launched, _, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				Validator: &Validator{scriptName: "st", workflowName: "snst"},
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"n1", "n2"}, Tags: []string{"t"}, MinLaunchable: 2,
					LaunchArgsFor: func([]string) (map[string]any, error) {
						called = true
						return nil, nil
					},
				},
				RunAsync: true,
			})
			if launched {
				return errors.New("refused gate reported a launch")
			}
			return err
		})
		if err := env.GetWorkflowError(); err != nil {
			t.Fatalf("LaunchScreenTest refusal: %v", err)
		}
		if called {
			t.Error("launch arguments were built for a refused launch")
		}
	})
}

func TestLaunchScreenTestPassesMergedArgsToChild(t *testing.T) {
	defaults := map[string]any{"mode": "safe", "dry_run": false, "dispatch_contract": "template"}
	validator := &Validator{
		scriptName:   "test.star",
		workflowName: "dispatch",
		launchArgs:   maps.Clone(defaults),
	}
	tests := []struct {
		name      string
		accepted  string
		buildArgs bool
		overrides map[string]any
		wantArgs  map[string]any
	}{
		{
			name:      "builder overrides registered defaults",
			accepted:  "node-a",
			buildArgs: true,
			overrides: map[string]any{"mode": "custom", "dispatch_contract": "contract-for-node-a"},
			wantArgs:  map[string]any{"mode": "custom", "dry_run": false, "dispatch_contract": "contract-for-node-a"},
		},
		{
			name:      "reused validator keeps registered defaults",
			accepted:  "node-b",
			buildArgs: true,
			overrides: map[string]any{"dispatch_contract": "contract-for-node-b"},
			wantArgs:  map[string]any{"mode": "safe", "dry_run": false, "dispatch_contract": "contract-for-node-b"},
		},
		{
			name:     "nil builder relays registered defaults",
			accepted: "node-a",
			wantArgs: defaults,
		},
		{
			name:      "nil builder result relays registered defaults",
			accepted:  "node-a",
			buildArgs: true,
			wantArgs:  defaults,
		},
		{
			name:      "empty builder result relays registered defaults",
			accepted:  "node-a",
			buildArgs: true,
			overrides: map[string]any{},
			wantArgs:  defaults,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			m := &Module{
				tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
				Worker:                 worker.NewMockWorker(),
				wfOps: WorkflowOps{HasEntrypointFn: func(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error) {
					return true, nil
				}},
				executeScreenTestCanLaunchFn: temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult](
					"screentest", "execute_screen_test_can_launch_fn", nil, temporalutil.DefaultFastTimeout),
			}
			env.RegisterActivityWithOptions(
				func(context.Context, executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
					return &executeScreenTestCanLaunchFnResult{Hostnames: []string{tt.accepted}}, nil
				},
				activity.RegisterOptions{Name: "screentest/execute_screen_test_can_launch_fn"},
			)
			var childOptions []ScreenTestOptions
			env.RegisterWorkflowWithOptions(
				func(_ workflow.Context, options ScreenTestOptions) error {
					childOptions = append(childOptions, options)
					return nil
				},
				workflow.RegisterOptions{Name: ScreenTestOrchestrationWorkflowName},
			)
			var launched bool
			var workflowID string
			var launchable, deferredHostnames []string
			builderCalls := 0
			// The module transports an opaque contract; schema contents are tested
			// by the dispatch builder, while this test checks the actual child input.
			var launchArgsFor pipeline.LaunchArgsFor
			if tt.buildArgs {
				launchArgsFor = func(hostnames []string) (map[string]any, error) {
					builderCalls++
					deferredHostnames = slices.Clone(hostnames)
					return tt.overrides, nil
				}
			}
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				var err error
				launched, workflowID, launchable, err = m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
					Validator: validator,
					ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
						Hostnames: []string{"node-a", "node-b"}, Tags: []string{"pipeline-test"},
						MaxParallelTests: 2, LaunchArgsFor: launchArgsFor, MinLaunchable: 1,
					},
				})
				return err
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("LaunchScreenTest: %v", err)
			}
			if !launched || workflowID == "" {
				t.Fatalf("launch = (%t, %q), want a started child workflow", launched, workflowID)
			}
			if len(childOptions) != 1 {
				t.Fatalf("child starts = %d, want 1", len(childOptions))
			}
			wantHostnames := []string{tt.accepted}
			if !slices.Equal(launchable, wantHostnames) || (tt.buildArgs && !slices.Equal(deferredHostnames, wantHostnames)) {
				t.Errorf("launchable = %v, deferred hostnames = %v, want %v", launchable, deferredHostnames, wantHostnames)
			}
			wantBuilderCalls := 0
			if tt.buildArgs {
				wantBuilderCalls = 1
			}
			if builderCalls != wantBuilderCalls {
				t.Errorf("builder calls = %d, want %d", builderCalls, wantBuilderCalls)
			}
			got := childOptions[0]
			if got.NodeSelection == nil || !slices.Equal(got.NodeSelection.ExplicitNodes, wantHostnames) {
				t.Errorf("child node selection = %+v, want accepted subset %v", got.NodeSelection, wantHostnames)
			}
			if !reflect.DeepEqual(got.LaunchArgs, tt.wantArgs) {
				t.Errorf("child launch args = %v, want %v", got.LaunchArgs, tt.wantArgs)
			}
			if !reflect.DeepEqual(validator.launchArgs, defaults) {
				t.Errorf("validator defaults = %v, want unchanged %v", validator.launchArgs, defaults)
			}
		})
	}
}

func TestLaunchScreenTestRefusesDispatchGroupingBeforeChildStarts(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := &Module{
		tenantWorkflowExecutor: singleTenantWorkflowExecutor(),
		Worker:                 worker.NewMockWorker(),
		wfOps: WorkflowOps{HasEntrypointFn: func(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error) {
			return true, nil
		}},
		executeScreenTestCanLaunchFn: temporalutil.NewExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult](
			"screentest", "execute_screen_test_can_launch_fn", nil, temporalutil.DefaultFastTimeout),
	}
	gateCalls := 0
	env.RegisterActivityWithOptions(
		func(context.Context, executeScreenTestCanLaunchFnArgs) (*executeScreenTestCanLaunchFnResult, error) {
			gateCalls++
			return &executeScreenTestCanLaunchFnResult{Hostnames: []string{"node-a", "node-b"}}, nil
		},
		activity.RegisterOptions{Name: "screentest/execute_screen_test_can_launch_fn"},
	)
	childStarts := 0
	env.RegisterWorkflowWithOptions(
		func(workflow.Context, ScreenTestOptions) error {
			childStarts++
			return nil
		},
		workflow.RegisterOptions{Name: ScreenTestOrchestrationWorkflowName},
	)
	validator := &Validator{
		scriptName:   "test.star",
		workflowName: "dispatch",
		launchArgs:   map[string]any{sharedresultstore.DispatchContractLaunchArg: "template"},
		phaseConfigs: []*FixedPhaseConfig{{PhaseName: "per-node", PhaseType: fixedPhaseTypeIndividual}},
	}
	var launched bool
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		var err error
		launched, _, _, err = m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
			Validator: validator,
			ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
				Hostnames: []string{"node-a", "node-b"}, Tags: []string{"pipeline-test"},
				MaxParallelTests: 1, MinLaunchable: 1,
				LaunchArgsFor: func([]string) (map[string]any, error) {
					return map[string]any{sharedresultstore.DispatchContractLaunchArg: "contract"}, nil
				},
			},
		})
		return err
	})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "dispatch_contract requires exactly one fixed phase") {
		t.Fatalf("LaunchScreenTest error = %v, want unsupported dispatch grouping refused", err)
	}
	if gateCalls != 1 {
		t.Errorf("can_launch calls = %d, want 1", gateCalls)
	}
	if launched || childStarts != 0 {
		t.Errorf("launch = %t, child starts = %d, want no orchestration started", launched, childStarts)
	}
}

func TestMergeLaunchArgs(t *testing.T) {
	tests := []struct {
		name      string
		defaults  map[string]any
		overrides map[string]any
		want      map[string]any
		wantErr   string
	}{
		{
			name: "nil overrides preserve legacy nil arguments",
		},
		{
			name:      "empty overrides preserve nil arguments",
			overrides: map[string]any{},
		},
		{
			name:      "empty defaults and overrides stay empty",
			defaults:  map[string]any{},
			overrides: map[string]any{},
			want:      map[string]any{},
		},
		{
			name:     "no overrides preserve registered defaults",
			defaults: map[string]any{"mode": "safe"},
			want:     map[string]any{"mode": "safe"},
		},
		{
			name:      "empty overrides preserve registered defaults",
			defaults:  map[string]any{"mode": "safe"},
			overrides: map[string]any{},
			want:      map[string]any{"mode": "safe"},
		},
		{
			name:      "declared overrides replace defaults",
			defaults:  map[string]any{"dispatch_contract": "template", "mode": "safe"},
			overrides: map[string]any{"dispatch_contract": "message"},
			want:      map[string]any{"dispatch_contract": "message", "mode": "safe"},
		},
		{
			name:      "nil defaults reject overrides",
			overrides: map[string]any{"mode": "custom"},
			wantErr:   `launch argument "mode" is not declared by the validator`,
		},
		{
			name:      "empty defaults reject overrides",
			defaults:  map[string]any{},
			overrides: map[string]any{"mode": "custom"},
			wantErr:   `launch argument "mode" is not declared by the validator`,
		},
		{
			name:      "nil default still declares an argument",
			defaults:  map[string]any{"criteria": nil},
			overrides: map[string]any{"criteria": "custom"},
			want:      map[string]any{"criteria": "custom"},
		},
		{
			name:      "explicit zero and nil values replace defaults",
			defaults:  map[string]any{"dry_run": true, "attempts": 3, "mode": "safe", "criteria": "default"},
			overrides: map[string]any{"dry_run": false, "attempts": 0, "mode": "", "criteria": nil},
			want:      map[string]any{"dry_run": false, "attempts": 0, "mode": "", "criteria": nil},
		},
		{
			name:      "undeclared override is rejected",
			defaults:  map[string]any{"mode": "safe"},
			overrides: map[string]any{"dispatch_contract": "message"},
			wantErr:   `launch argument "dispatch_contract" is not declared by the validator`,
		},
		{
			name:      "mixed overrides reject the first undeclared key in sorted order",
			defaults:  map[string]any{"a_declared": "default"},
			overrides: map[string]any{"z_unknown": "last", "b_unknown": "first", "a_declared": "custom"},
			wantErr:   `launch argument "b_unknown" is not declared by the validator`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			defaultsBefore := maps.Clone(test.defaults)
			overridesBefore := maps.Clone(test.overrides)
			got, err := mergeLaunchArgs(test.defaults, test.overrides)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("mergeLaunchArgs() error = %v, want %q", err, test.wantErr)
				}
				if got != nil {
					t.Errorf("mergeLaunchArgs() returned partial arguments %v on error", got)
				}
			} else if err != nil {
				t.Fatalf("mergeLaunchArgs(): %v", err)
			} else if !reflect.DeepEqual(got, test.want) {
				t.Errorf("mergeLaunchArgs() = %v, want %v", got, test.want)
			}
			if !reflect.DeepEqual(test.defaults, defaultsBefore) {
				t.Errorf("mergeLaunchArgs() mutated defaults to %v", test.defaults)
			}
			if !reflect.DeepEqual(test.overrides, overridesBefore) {
				t.Errorf("mergeLaunchArgs() mutated overrides to %v", test.overrides)
			}
			if err == nil && len(test.overrides) > 0 {
				for name := range test.overrides {
					got[name] = "changed-by-caller"
					break
				}
				if !reflect.DeepEqual(test.defaults, defaultsBefore) || !reflect.DeepEqual(test.overrides, overridesBefore) {
					t.Error("merged arguments alias an input map")
				}
			}
		})
	}
}

func TestLaunchScreenTestRefusesUnusableTags(t *testing.T) {
	launch := func(tags []string) error {
		testSuite := &testsuite.WorkflowTestSuite{}
		env := testSuite.NewTestWorkflowEnvironment()
		m := &Module{}
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			_, _, _, err := m.LaunchScreenTest(ctx, LaunchScreenTestArgs{
				Validator: &Validator{scriptName: "st", workflowName: "snst"},
				ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
					Hostnames: []string{"n1"}, Tags: tags, MinLaunchable: 1,
				},
				RunAsync: true,
			})
			return err
		})
		return env.GetWorkflowError()
	}

	tooMany := make([]string, MaxTagsPerRun+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("tag%02d", i)
	}
	if err := launch(tooMany); err == nil || !strings.Contains(err.Error(), "at most") {
		t.Errorf("err = %v, want the oversized tag set refused before the gate", err)
	}
	if err := launch([]string{"bad tag"}); err == nil || !strings.Contains(err.Error(), "bad tag") {
		t.Errorf("err = %v, want the malformed tag named before the gate", err)
	}
}

func TestListAndGetPipelineStarlarkHelpers(t *testing.T) {
	t.Parallel()
	burnIn := pipeline.PipelineRegistration{Name: "burn_in", Scope: pipeline.PipelineScope{ScriptName: "burn_in.star", EntrypointName: "main"}}
	soak := pipeline.PipelineRegistration{Name: "soak", Scope: pipeline.PipelineScope{ScriptName: "soak.star", EntrypointName: "main"}}
	unknown := errors.New(`unknown pipeline "nightly"; registered pipelines: [burn_in, soak]`)
	tests := []struct {
		name      string
		getName   string
		getResult *pipeline.GetPipelineResult
		getErr    error
		script    string
		wantErr   string
	}{
		{
			name:    "lists pipelines and reads one with its phases",
			getName: "burn_in",
			getResult: &pipeline.GetPipelineResult{Pipeline: burnIn, Phases: []pipeline.SpecPhase{
				{Name: pipeline.PhaseFastInRack, ScopeLevel: pipeline.ScopeLevelRack},
				{Name: pipeline.PhaseWLST, ScopeLevel: pipeline.ScopeLevelDomain},
			}},
			script: `
def main():
    listed = [(p.name, p.script_name, p.entrypoint_name) for p in screentest.list_pipelines()]
    if listed != [("burn_in", "burn_in.star", "main"), ("soak", "soak.star", "main")]:
        fail("unexpected list: {}".format(listed))
    p = screentest.get_pipeline("burn_in")
    if (p.name, p.script_name, p.entrypoint_name) != ("burn_in", "burn_in.star", "main"):
        fail("unexpected pipeline: {} {} {}".format(p.name, p.script_name, p.entrypoint_name))
    phases = [(phase.name, phase.scope_level) for phase in p.phases]
    if phases != [("FAST_IN_RACK", "rack"), ("WLST", "domain")]:
        fail("unexpected phases: {}".format(phases))
`,
		},
		{
			name:    "unknown name fails with the registered names",
			getName: "nightly",
			getErr:  temporal.NewNonRetryableApplicationError(unknown.Error(), "InvalidArgument", unknown),
			script: `
def main():
    screentest.get_pipeline("nightly")
`,
			wantErr: unknown.Error(),
		},
		{
			name:      "no recorded spec reads as an empty phase list",
			getName:   "burn_in",
			getResult: &pipeline.GetPipelineResult{Pipeline: burnIn},
			script: `
def main():
    p = screentest.get_pipeline("burn_in")
    if p.phases != []:
        fail("unexpected phases: {}".format(p.phases))
`,
		},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testSuite := &testsuite.WorkflowTestSuite{}
			env := testSuite.NewTestWorkflowEnvironment()

			listActivity := func(_ context.Context, _ pipeline.ListPipelinesArgs) (*pipeline.ListPipelinesResult, error) {
				return &pipeline.ListPipelinesResult{Pipelines: []pipeline.PipelineRegistration{burnIn, soak}}, nil
			}
			var gotGetArgs pipeline.GetPipelineArgs
			getActivity := func(_ context.Context, args pipeline.GetPipelineArgs) (*pipeline.GetPipelineResult, error) {
				gotGetArgs = args
				return tt.getResult, tt.getErr
			}
			m := &Module{config: &ModuleConfig{}}
			m.listPipelinesFn = temporalutil.NewExecuteActivityFunc("screentest", "list_pipelines", listActivity, temporalutil.DefaultFastTimeout)
			m.getPipelineFn = temporalutil.NewExecuteActivityFunc("screentest", "get_pipeline", getActivity, temporalutil.DefaultFastTimeout)
			env.RegisterActivityWithOptions(listActivity, activity.RegisterOptions{Name: "screentest/list_pipelines"})
			env.RegisterActivityWithOptions(getActivity, activity.RegisterOptions{Name: "screentest/get_pipeline"})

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
			session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: tt.script})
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

			err = env.GetWorkflowError()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("workflow error = %v, want %q", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("workflow failed: %v", err)
			}
			if gotGetArgs.Name != tt.getName {
				t.Errorf("get_pipeline activity name = %q, want %q", gotGetArgs.Name, tt.getName)
			}
		})
	}
}
