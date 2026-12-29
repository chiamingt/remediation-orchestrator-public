// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The Starlark-surface smoke: the real module driven through scriptrt and a
// Temporal test workflow, the way the engine script will drive it. Two ticks
// over the stateful fakes prove the whole composed path
package touchless

import (
	"slices"
	"strings"
	"testing"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

const smokeScript = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "healthy": "r-healthy"},
        "role_intake_policy": {"healthy": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "suites": {"snst": {"script_name": "st", "workflow_name": "snst"}},
    "phases": [{
        "name": "SNST",
        "role": "screening",
        "suite": "snst",
        "grouping": {"unit": "domain"},
        "launch": {"unit": "domain"},
        "min_nodes": 2,
        "max_test_runs": 3,
        "on_pass": {"to_role": "healthy"},
    }],
}

def tick():
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    conditions = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
        # effect failures come back as outcome data, never a raised error;
        # this smoke's world is healthy, so it tolerates none
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    # send failures come back in the result; continuing past them (or not)
    # is this script's choice — the smoke tolerates none
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_one():
    tick()

def tick_two():
    tick()
`

// runSmokeEntrypoint runs entry as the live pipeline's registered workflow
func runSmokeEntrypoint(t *testing.T, rt *scriptrt.Runtime, script, entry string) {
	t.Helper()
	runSmokeEntrypointUnder(t, rt, script, entry, pipeline.TouchlessPipelineScope())
}

// runSmokeEntrypointUnder runs entry as the given registered pipeline
func runSmokeEntrypointUnder(t *testing.T, rt *scriptrt.Runtime, script, entry string, scope pipeline.PipelineScope) {
	t.Helper()
	asScope := func(ctx workflow.Context) workflow.Context {
		return runningWorkflowCtx(ctx, scope.ScriptName, scope.EntrypointName)
	}
	if err := runScriptEntrypoint(rt, script, entry, asScope); err != nil {
		t.Fatalf("%s: %v", entry, err)
	}
}

// runScriptEntrypoint runs entry in a test workflow whose context run
// prepares, standing in for what the script workflow records about the run
func runScriptEntrypoint(rt *scriptrt.Runtime, script, entry string, run func(workflow.Context) workflow.Context) error {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		session, err := rt.LoadScript(&scriptrt.Script{Name: "engine_smoke.star", Contents: script})
		if err != nil {
			return err
		}
		fn, err := session.GetGlobal(entry)
		if err != nil {
			return err
		}
		_, err = session.Execute(fn, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(run(ctx)))
		return err
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	return env.GetWorkflowError()
}

// scopeScript reaches the scope resolution through both primitives that
// open a tick; neither takes a pipeline name from the script
const scopeScript = smokeScript + `
def open_tick():
    touchless.begin_tick(touchless.resolve_spec(SPEC), dry_run = True)

def run_dry():
    touchless.run_pipeline(SPEC, dry_run = True)

def run_live():
    touchless.run_pipeline(SPEC)
`

// a tick's scope is whichever registered pipeline workflow the run executes,
// so the same script mints its run under each pipeline it runs as
func TestBeginTickResolvesItsScopeFromTheRunningWorkflow(t *testing.T) {
	for _, want := range []pipeline.PipelineScope{pipeline.TouchlessPipelineScope(), pipeline.TouchlessPipelineSpecScope()} {
		cluster := newFakeCluster().withRole("screening", "n1", "n2")
		rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
		err := runScriptEntrypoint(rt, scopeScript, "tick_one", func(ctx workflow.Context) workflow.Context {
			return runningWorkflowCtx(ctx, want.ScriptName, want.EntrypointName)
		})
		if err != nil {
			t.Fatalf("tick as %s/%s: %v", want.ScriptName, want.EntrypointName, err)
		}
		if len(cluster.runScopes) != 1 || cluster.runScopes[0] != want {
			t.Errorf("run minted under %v, want %v", cluster.runScopes, want)
		}
	}
}

// a context running no script workflow at all (the REPL's) is refused
// before any capability is reached
func TestTickPrimitivesRefuseAnUnresolvableRunningWorkflow(t *testing.T) {
	contexts := map[string]struct {
		run  func(workflow.Context) workflow.Context
		want string
	}{
		"no running workflow": {
			run: func(ctx workflow.Context) workflow.Context {
				return scriptrt.WithThreadLocalStorageInContext(ctx, scriptrt.NewThreadLocalStorage("", ""))
			},
			want: pipeline.ErrNoRunningWorkflow.Error(),
		},
	}
	for name, tc := range contexts {
		for _, entry := range []string{"open_tick", "run_dry"} {
			t.Run(name+"/"+entry, func(t *testing.T) {
				cluster := newFakeCluster().withRole("screening", "n1", "n2")
				rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", New(cluster.deps()))))
				err := runScriptEntrypoint(rt, scopeScript, entry, tc.run)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want it naming %q", err, tc.want)
				}
				if len(cluster.calls) != 0 {
					t.Errorf("calls = %v, want no capability reached", cluster.calls)
				}
			})
		}
	}
}

func TestEngineScriptSmoke(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2"}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1"}
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))

	// tick one: no evidence exists, so the whole domain launches SNST and
	// earns its started receipt
	runSmokeEntrypoint(t, rt, smokeScript, "tick_one")
	launched := false
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "launch:n1,n2:st/snst") {
			launched = true
		}
	}
	if !launched {
		t.Fatalf("calls = %v, want the domain launched on tick one", cluster.calls)
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseStarted); record == nil {
		t.Fatalf("recorded = %+v, want a PHASE_STARTED receipt", cluster.recorded)
	}

	// the runs complete between ticks; tick two reads the passes, records
	// them, and graduates the domain to the terminal role
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	runSmokeEntrypoint(t, rt, smokeScript, "tick_two")
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhasePassed); record == nil {
		t.Fatalf("recorded = %+v, want the passes recorded on tick two", cluster.recorded)
	}
	if len(cluster.moved) == 0 || cluster.moved[len(cluster.moved)-1].Role != "healthy" {
		t.Fatalf("moves = %+v, want the graduates moved to healthy", cluster.moved)
	}
}

// nvl72Script is the production process minus pair composition and
// reconciliation; nvl72FullScript covers those
const nvl72Script = `
SPEC = {
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "r-screening", "breakfix": "r-breakfix", "multirack": "r-multirack", "healthy": "r-healthy"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#pipeline-alerts",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3600}},
    "suites": {
        "snst": {"script_name": "st", "workflow_name": "snst"},
        "mnst": {"script_name": "st", "workflow_name": "mnst"},
        "wlst": {"script_name": "st", "workflow_name": "wlst"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 2,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_pass": {"to": "WLST", "via": "move"},
        },
        {
            "name": "WLST",
            "role": "multirack",
            "suite": "wlst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain"},
            "min_nodes": 2,
            "max_test_runs": 3,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}

def tick(dry):
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec, dry_run = dry)
    conditions = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
        # effect failures come back as outcome data, never a raised error;
        # these smokes' worlds are healthy, so they tolerate none
        if len(reconciled.errors) > 0 or len(outcome.errors) > 0:
            fail("phase %s reported effect failures: %s %s" % (phase, reconciled.errors, outcome.errors))
    # a dry tick flushes too; the module no-ops the sends, so the script
    # flushes unconditionally like a real script would
    flushed = touchless.flush_notifications(tick, conditions)
    if len(flushed.errors) > 0:
        fail("notification sends failed: %s" % flushed.errors)

def tick_dry():
    tick(True)

def tick_one():
    tick(False)

def tick_two():
    tick(False)

def tick_three():
    tick(False)

def tick_four():
    tick(False)

def tick_five():
    tick(False)

def tick_six():
    tick(False)
`

func countRecords(recorded []PlannedAction, transition pipeline.NodeTransitionType, datacenterNodeID string) int {
	count := 0
	for _, action := range recorded {
		if action.Kind != ActionRecord || action.TransitionType != transition {
			continue
		}
		for _, node := range action.Nodes {
			if node.DatacenterNodeID == datacenterNodeID {
				count++
			}
		}
	}
	return count
}

func hasCall(calls []string, want string) bool {
	return slices.Contains(calls, want)
}

// the NVL72 shape end to end: two domains, a cap failure routed to breakfix,
// a below-quorum wait that records once and only once, a canceled park that
// holds its whole group
// until review resolves, a coalesced move graduation, and a terminal exit —
// seven ticks over stateful fakes
func TestEngineScriptNVL72Smoke(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n5", "n3", "n4")
	for _, hostname := range []string{"n1", "n2", "n3", "n4", "n5"} {
		cluster.nodeIDs[hostname] = "d-" + hostname
	}
	cluster.groups = map[string]string{"n1": "dom1", "n2": "dom1", "n5": "dom1", "n3": "dom2", "n4": "dom2"}
	module := New(cluster.deps())
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("touchless", module)))

	// tick dry: the whole tick plans and nothing touches the world
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_dry")
	if len(cluster.calls) != 0 || len(cluster.recorded) != 0 || len(cluster.moved) != 0 {
		t.Fatalf("dry run mutated the world: calls=%v recorded=%d moved=%v", cluster.calls, len(cluster.recorded), cluster.moved)
	}

	// tick one: both domains launch SNST; MNST and WLST have nothing to do
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_one")
	if !hasCall(cluster.calls, "launch:n1,n2,n5:st/snst") || !hasCall(cluster.calls, "launch:n3,n4:st/snst") {
		t.Fatalf("calls = %v, want both domains launched on SNST", cluster.calls)
	}
	if recordWith(cluster.recorded, pipeline.NodeTransitionPhaseStarted) == nil {
		t.Fatalf("recorded = %+v, want PHASE_STARTED receipts", cluster.recorded)
	}

	// results land: dom1 passes whole; n3 fails at its cap; n4 never ran
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n5", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})

	// tick two: SNST settles — dom1's passes recorded, n3 routed and moved to
	// breakfix; MNST opens on dom1 in the same tick (history graduation),
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_two")
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseFailed, "d-n3") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionRoutedToBreakfix, "d-n3") != 1 {
		t.Fatalf("recorded = %+v, want n3's failure and its routing recorded once each", cluster.recorded)
	}
	if !hasCall(cluster.calls, "move:n3>breakfix") {
		t.Fatalf("calls = %v, want n3 moved to breakfix", cluster.calls)
	}
	if !hasCall(cluster.calls, "launch:n1,n2,n5:st/mnst") {
		t.Fatalf("calls = %v, want MNST launched on dom1 the same tick the passes settled", cluster.calls)
	}
	snstPasses := countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n1") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n2") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n5")

	// MNST results: n1 and n2 pass, n5's run is canceled
	cluster.withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n5", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})

	// tick three: dom2 (n4 alone under quorum 2) records its wait; n5's park
	// holds dom1 whole — n1's and n2's passes defer rather than graduate past
	// the parked member, so nothing moves and WLST stays empty
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_three")
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseSkipped, "d-n4") != 1 {
		t.Fatalf("recorded = %+v, want exactly one wait record for n4", cluster.recorded)
	}
	if hasCall(cluster.calls, "move:n1,n2>multirack") {
		t.Fatalf("calls = %v, want no graduation move while n5's park awaits review", cluster.calls)
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseCanceled, "d-n5") != 1 {
		t.Fatalf("recorded = %+v, want n5's park recorded", cluster.recorded)
	}
	if hasCall(cluster.calls, "launch:n1,n2:st/wlst") {
		t.Fatalf("calls = %v, want no WLST launch while the cohort defers", cluster.calls)
	}
	// verdicts write when they settle; only movement defers: n1's and n2's
	// MNST passes are on the record this tick even though the group's park
	// defers their graduation — and the settled SNST passes must not
	// re-record (the late-verdict rule refuses restatements whatever story
	// MNST's receipts have written since)
	if got := countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n1") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n2") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n5"); got != snstPasses+2 {
		t.Fatalf("pass records = %d, want the deferred MNST passes recorded once at settlement and the SNST passes not restated", got)
	}

	// tick four: the park stands — neither n4's wait nor n5's park
	// re-records (the delta rule holds), and the cohort still waits intact
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_four")
	if hasCall(cluster.calls, "move:n1,n2>multirack") {
		t.Fatalf("calls = %v, want the cohort still parked on tick four", cluster.calls)
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseSkipped, "d-n4") != 1 {
		t.Fatalf("recorded = %+v, want n4's wait not re-recorded on tick four", cluster.recorded)
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionPhaseCanceled, "d-n5") != 1 {
		t.Fatalf("recorded = %+v, want n5's park not re-recorded on tick four", cluster.recorded)
	}

	// the review resolves: n5's rerun passes, so dom1's campaign closes
	cluster.withTestStatus("st/mnst", "d-n5", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 2})

	// tick five: the intact cohort graduates together through one coalesced
	// move; WLST discovers the movers and launches, all in the same tick
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_five")
	if !hasCall(cluster.calls, "move:n1,n2,n5>multirack") {
		t.Fatalf("calls = %v, want the whole cohort's graduation coalesced into one move", cluster.calls)
	}
	if !hasCall(cluster.calls, "launch:n1,n2,n5:st/wlst") {
		t.Fatalf("calls = %v, want WLST launched on the movers in the same tick", cluster.calls)
	}
	if got := countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n1") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n2") +
		countRecords(cluster.recorded, pipeline.NodeTransitionPhasePassed, "d-n5"); got != snstPasses+3 {
		t.Fatalf("pass records = %d, want n5's pass joining at resolution and the settle-time rows not restated by graduation", got)
	}
	if !hasCall(cluster.calls, "metric:touchless_node_transitions") {
		t.Errorf("calls = %v, want the node-transition counter observed at the graduation boundary", cluster.calls)
	}

	// WLST results land
	cluster.withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n5", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})

	// tick six: terminal graduation to healthy
	runSmokeEntrypoint(t, rt, nvl72Script, "tick_six")
	if !hasCall(cluster.calls, "move:n1,n2,n5>healthy") {
		t.Fatalf("calls = %v, want the terminal move to healthy coalesced", cluster.calls)
	}
	if countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, "d-n1") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, "d-n2") != 1 ||
		countRecords(cluster.recorded, pipeline.NodeTransitionMovedToHealthy, "d-n5") != 1 {
		t.Fatalf("recorded = %+v, want the completion recorded for every graduate", cluster.recorded)
	}
}
