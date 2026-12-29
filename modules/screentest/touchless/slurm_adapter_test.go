// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/builtins"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// a config selecting any platform but slurm must be refused here: Validate
// only checks the platform has a registry entry, not that this assembly wires it
func TestAssembleSlurmWrappedPipelineRefusesWrongPlatform(t *testing.T) {
	cfg := ModuleConfig{Platform: "k8s"}
	_, err := assembleSlurmWrappedPipeline(cfg, &fakeSlurm{}, &fakeScreentest{}, &noderegistry.MockNodeRegistry{},
		newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
		func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err == nil || !strings.Contains(err.Error(), "wrapper set") {
		t.Errorf("error = %v, want the platform mismatch refused by name", err)
	}
}

// a harness that forgets either dependency must fail at assembly, not as a
// nil dereference mid-tick
func TestNewSimPipelineRefusesMissingDependencies(t *testing.T) {
	cases := []struct {
		name      string
		sim       SlurmAPI
		bcmHealth BCMCapability
		want      string
	}{
		{"nil simulator", nil, AllClearBCM(), "platform simulator"},
		{"nil BCM capability", &fakeSlurm{}, nil, "BCM capability"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewSimPipeline(ModuleConfig{Platform: PlatformSlurm}, tc.sim, &fakeScreentest{},
				&noderegistry.MockNodeRegistry{}, newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{}, tc.bcmHealth)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want one naming the %s", err, tc.want)
			}
		})
	}
}

// check_bcm is the spec's own fact; a cluster naming no bcm_module can still
// honor every spec that leaves it at its default off, and must refuse only
// the specs that turn it on
func TestAssemblyWithoutBCMModuleHonorsCheckBCM(t *testing.T) {
	resolve := NewBCMResolver(nil)

	off := validBindings()
	health, err := resolve(off)
	if err != nil {
		t.Fatalf("resolve with check_bcm off: %v", err)
	}
	if _, ok := health.(allClearBCM); !ok {
		t.Errorf("health = %T, want the all-clear capability", health)
	}

	on := validBindings()
	on.checkBCM = true
	if _, err := resolve(on); err == nil || !strings.Contains(err.Error(), "check_bcm") {
		t.Errorf("resolve with check_bcm on and no bcm_module = %v, want a refusal naming check_bcm", err)
	}
}

// runAssembledPipeline runs run_pipeline inside a real workflow context: the
// assembled Slurm wrapper set reads launch parallelism through a SideEffect,
// which panics outside one
func runAssembledPipeline(t *testing.T, module *Module, raw map[string]any) (*PipelineRunResult, error) {
	t.Helper()
	var result *PipelineRunResult
	var runErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	// the assembled module prints through the real print activity
	if _, err := builtins.NewModule(builtins.BuiltinModuleConfig{}, testsuiteWorker{env: env}); err != nil {
		t.Fatalf("builtins.NewModule: %v", err)
	}
	testWf := func(ctx workflow.Context) error {
		result, runErr = runPipelineDict(module, ctx, raw, liveScope(t), false)
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("test workflow: %v", err)
	}
	return result, runErr
}

// assembleSlurmWrappedPipeline is the one assembly production goes through,
// here over a fake per wired Go module: it guards bindings reaching the
// per-tick wrappers, which driving primitives through New(deps) never does
func TestAssembleSlurmWrappedPipelineWiresSpecBindings(t *testing.T) {
	slurmFake := &fakeSlurm{
		reservations: []string{"res_screening"},
		nodesByResv:  map[string][]string{"res_screening": {"n1", "n2"}},
		statesByHost: map[string][]string{"n1": {slurmStateIdle}, "n2": {slurmStateIdle}},
		domainByHost: map[string]string{"n1": "dom1", "n2": "dom1"},
	}
	screentestFake := &fakeScreentest{
		pipelineRunID:  1,
		eligibleFilter: "*",
	}
	registryFake := &noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{
		registryNode("n1", "d-n1"), registryNode("n2", "d-n2"),
	}}
	cfg := ModuleConfig{Platform: PlatformSlurm}
	module, err := assembleSlurmWrappedPipeline(cfg, slurmFake, screentestFake, registryFake,
		newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
		func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err != nil {
		t.Fatalf("assembleSlurmWrappedPipeline: %v", err)
	}

	raw := map[string]any{
		"name": pipeline.E2ETouchlessPipelineTag,
		"bindings": map[string]any{
			"role_bindings":        map[string]any{"screening": "res_screening"},
			"notification_channel": "#pipeline-alerts",
		},
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suite": "snst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2,
				"on_pass": map[string]any{"to_role": "screening"},
			},
		},
	}

	result, err := runAssembledPipeline(t, module, raw)
	if err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	if len(result.PhaseErrors) > 0 {
		t.Fatalf("PhaseErrors = %v, want none against a healthy world", result.PhaseErrors)
	}
	if len(screentestFake.batchCalls) != 1 || len(screentestFake.batchCalls[0].Requests) != 1 {
		t.Fatalf("batch calls = %+v, want one launch", screentestFake.batchCalls)
	}
	started := screentestFake.batchCalls[0].Requests[0]
	if tag := liveScope(t).RunSelectionTag(); !slices.Contains(started.Tags, tag) {
		t.Errorf("launch tags = %v, want the live pipeline's tag %q", started.Tags, tag)
	}
	gotHosts := append([]string(nil), started.Hostnames...)
	slices.Sort(gotHosts)
	if !slices.Equal(gotHosts, []string{"n1", "n2"}) {
		t.Errorf("launched hosts = %v, want the cohort role_bindings resolved to reservation res_screening", gotHosts)
	}
}

// the assembly hands the tick's scope read and the placement read one
// eligibility instance, so a tick reads the operator's filter once
func TestAssembledEligibilityIsReadOnceAcrossTickAndPlacement(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{"n1": nil}}
	screentestFake := &fakeScreentest{eligibleFilter: "n[1-2]"}
	module, err := assembleSlurmWrappedPipeline(ModuleConfig{Platform: PlatformSlurm}, slurmFake, screentestFake,
		&noderegistry.MockNodeRegistry{}, newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
		func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err != nil {
		t.Fatalf("assembleSlurmWrappedPipeline: %v", err)
	}
	spec, err := module.resolveSpec(releaseSpec())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	deps, err := module.build(spec, liveScope(t))
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if _, err = deps.Eligibility.EligibleNodes(nil); err != nil {
		t.Fatalf("EligibleNodes: %v", err)
	}
	roles := slices.Sorted(maps.Keys(spec.bindings.roleBindings))
	if _, err = deps.Placement.NodesInRoles(nil, roles, nil, placementFresh); err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if screentestFake.eligibleReads != 1 {
		t.Errorf("eligible filter reads = %d, want 1 shared across the tick's scope read and the placement read", screentestFake.eligibleReads)
	}
}
