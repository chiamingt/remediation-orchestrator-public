// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the mechanics layer: plan validation, executor dispatch and
// fail-closed refusals, and the cohort fetch
package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// runActions adapts run for tests that assert on the performed list alone
func (e *executor) runActions(ctx workflow.Context, pipelineRunID int64, actions []PlannedAction) ([]PlannedAction, error) {
	report, err := e.run(ctx, pipeline.ResolvedScope{}, pipelineRunID, actions)
	return report.Performed, err
}

var errBoom = errors.New("boom")

func scriptFailure(step string) error {
	return &moveScriptError{label: "move 1 nodes to reservation resv_screening", step: step, output: "scontrol: invalid node", shared: "scontrol: invalid node"}
}

// an empty role must never reach the placement capability: what an empty
// scope means is whichever the platform API decides
func TestMoveRejectsEmptyRole(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	_, err := e.runActions(nil, 1, []PlannedAction{newMoveAction(pipeline.PhaseSNST,
		[]NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}, "", "routing to repair")})
	if err == nil || !strings.Contains(err.Error(), "role") {
		t.Errorf("role-less move = %v, want an error naming the missing role", err)
	}
	if len(cluster.calls) != 0 {
		t.Errorf("the world was touched despite the role-less move: %v", cluster.calls)
	}
}

func TestExecutorFlushesRecordsBeforeEachEffect(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	evidence := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}},
		pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "phase SNST failed")
	move := newMoveAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}},
		"breakfix", "routing to repair")
	receipt := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}},
		pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "routed to repair")

	performed, err := e.runActions(nil, 1, []PlannedAction{evidence, move, receipt})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(performed) != 3 {
		t.Errorf("performed %d actions, want 3", len(performed))
	}

	// the evidence row must reach the recorder before the move, and the
	// receipt only after the move succeeded
	want := []string{
		"record:1",
		"move:n1>breakfix",
		"record:1",
	}
	if !reflect.DeepEqual(cluster.calls, want) {
		t.Errorf("call order = %v, want %v", cluster.calls, want)
	}
}

// the planner's reason crosses the capability boundary intact: arrival
// behavior is the destination role's per-cluster contract, so the wrapper
// needs the reason exactly as planned
func TestExecutorMoveCarriesReason(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}, {DatacenterNodeID: "d-n2", Hostname: "n2"}}
	_, err := e.runActions(nil, 1, []PlannedAction{
		newMoveAction(pipeline.PhaseMNST, nodes, "multi_rack", "graduated MNST"),
		newMoveAction(pipeline.PhaseSNST, nodes[:1], "breakfix", "failed SNST"),
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if len(cluster.moved) != 2 {
		t.Fatalf("moves = %+v, want 2", cluster.moved)
	}
	if cluster.moved[0].Reason != "graduated MNST" || cluster.moved[1].Reason != "failed SNST" {
		t.Errorf("reasons = %+v, want the planned reasons verbatim", cluster.moved)
	}
}

func TestExecutorFailsClosedOnEmptyNodes(t *testing.T) {
	kinds := []ActionKind{ActionQuiesce, ActionResume, ActionMove, ActionLaunch, ActionRecord, ActionResetPhaseTest}
	for _, kind := range kinds {
		t.Run(string(kind), func(t *testing.T) {
			cluster := newFakeCluster()
			e := newExecutor(cluster.deps())

			_, err := e.runActions(nil, 1, []PlannedAction{{Kind: kind, ToRole: "breakfix", Phase: pipeline.PhaseSNST}})
			if err == nil {
				t.Fatalf("a %s action naming no nodes executed", kind)
			}
			if len(cluster.calls) != 0 {
				t.Errorf("the world was touched despite the empty action: %v", cluster.calls)
			}
		})
	}
}

// run tags carry the lowercase phase and each distinct location label, so an
// operator filters runs by the names they know; a blank label states nothing
func TestLaunchActionStatesTags(t *testing.T) {
	action := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, []NodeRef{
		{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "d001", Rack: "d001-r1"},
		{DatacenterNodeID: "d-n2", Hostname: "n2", Domain: "d001", Rack: "d001-r2"},
		{DatacenterNodeID: "d-n3", Hostname: "n3"},
	}, "st", "snst", "d001", 2, 30, nil, nil, nil)
	want := []string{"snst", "d001", "d001-r1", "d001-r2"}
	if !reflect.DeepEqual(action.RunTags, want) {
		t.Errorf("run tags = %v, want %v", action.RunTags, want)
	}
	if action.MinLaunchable != 2 {
		t.Errorf("launch floor = %d, want the caller's floor stated on the plan", action.MinLaunchable)
	}
	if err := validatePlan([]PlannedAction{action}); err != nil {
		t.Errorf("constructed launch rejected: %v", err)
	}
}

// a suite test's own tags ride last, after the plan's phase and location
// tags; a test with none keeps the untagged shape
func TestLaunchActionAppendsTestTags(t *testing.T) {
	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "d001"}}
	tagged := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, nodes, "st", "wlst", "d001", 1, 0, nil, []string{"custom-workload"}, nil)
	want := []string{"snst", "d001", "custom-workload"}
	if !reflect.DeepEqual(tagged.RunTags, want) {
		t.Errorf("run tags = %v, want %v", tagged.RunTags, want)
	}
	untagged := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, nodes, "st", "wlst", "d001", 1, 0, nil, nil, nil)
	if !reflect.DeepEqual(untagged.RunTags, []string{"snst", "d001"}) {
		t.Errorf("run tags = %v, want a test without tags unchanged", untagged.RunTags)
	}
}

// every kind's machine-matched key validates at plan time: a blank one either
// hands the platform an undefined request (suite) or breaks the matching the
// key exists for (counter names, condition raise/clear pairing), and a record
// with out-of-vocabulary fields must fail before effects run, not at the
// first flush after them
func TestValidatePlanChecksKindRequiredFields(t *testing.T) {
	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	cases := []struct {
		name   string
		action PlannedAction
		want   string
	}{
		{"launch without test identity", PlannedAction{Kind: ActionLaunch, Nodes: nodes, Phase: pipeline.PhaseSNST}, "the test to dispatch"},
		{"launch without phase", PlannedAction{Kind: ActionLaunch, Nodes: nodes, TestScriptName: "s", TestWorkflowName: "w"}, "names no phase"},
		{"launch without a floor", PlannedAction{Kind: ActionLaunch, Nodes: nodes, Phase: pipeline.PhaseSNST, TestScriptName: "s", TestWorkflowName: "w", RunTags: []string{"SNST"}}, "launch floor"},
		{"launch floor above the cohort", PlannedAction{Kind: ActionLaunch, Nodes: nodes, Phase: pipeline.PhaseSNST, TestScriptName: "s", TestWorkflowName: "w", RunTags: []string{"SNST"}, MinLaunchable: 2}, "launch floor"},
		{"launch without tags", PlannedAction{Kind: ActionLaunch, Nodes: nodes, Phase: pipeline.PhaseSNST, TestScriptName: "s", TestWorkflowName: "w"}, "run tags"},
		{"dispatch launch without a node id", PlannedAction{Kind: ActionLaunch, Nodes: []NodeRef{{Hostname: "n1"}}, Phase: pipeline.PhaseSNST, TestScriptName: "s", TestWorkflowName: "w", RunTags: []string{"SNST"}, MinLaunchable: 1, Invocations: []specInvocation{{}}}, "datacenter node id"},
		{"record without transition", newRecordAction(pipeline.PhaseSNST, nodes, "", pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "x"), "transition"},
		{"record without status", newRecordAction(pipeline.PhaseSNST, nodes, pipeline.NodeTransitionPhaseFailed, "", pipeline.ReasonCodeNone, "x"), "phase status"},
		{"record without reason code", newRecordAction(pipeline.PhaseSNST, nodes, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, "", "x"), "reason code"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validatePlan([]PlannedAction{tc.action})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("validatePlan = %v, want an error naming the %s", err, tc.want)
			}
		})
	}
}

func TestValidatePlanKeepsLegacyHostnameOnlyLaunches(t *testing.T) {
	action := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, []NodeRef{{Hostname: "n1"}}, "st", "snst", "n1", 1, 0, nil, nil, nil)
	if err := validatePlan([]PlannedAction{action}); err != nil {
		t.Errorf("legacy launch = %v, want hostname-only behavior unchanged", err)
	}
}

// a malformed action anywhere rejects the whole plan before any effect: the
// planner that produced it is suspect, and executing the well-formed prefix
// would run a plan nobody made
func TestExecutorRejectsWholePlanOnMalformedAction(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	performed, err := e.runActions(nil, 1, []PlannedAction{
		newMoveAction(pipeline.PhaseSNST, nodes, "breakfix", "routing to repair"),
		{Kind: ActionLaunch, Phase: pipeline.PhaseSNST},
	})
	if err == nil {
		t.Fatal("a plan carrying a malformed action executed")
	}
	if len(performed) != 0 {
		t.Errorf("performed = %+v, want none", performed)
	}
	if len(cluster.calls) != 0 {
		t.Errorf("the world was touched despite the corrupt plan: %v", cluster.calls)
	}
}

func TestExecutorFailsClosedOnUnknownKind(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	_, err := e.runActions(nil, 1, []PlannedAction{{Kind: "REBOOT", Nodes: []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}}})
	if err == nil || !strings.Contains(err.Error(), "REBOOT") {
		t.Errorf("an unknown action kind did not fail closed: %v", err)
	}
}

func TestExecutorEffectFailureKeepsEarnedRecords(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveErr = errBoom
	e := newExecutor(cluster.deps())

	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	evidence := newRecordAction(pipeline.PhaseSNST, nodes, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "phase SNST failed")
	move := newMoveAction(pipeline.PhaseSNST, nodes, "breakfix", "routing to repair")

	performed, err := e.runActions(nil, 1, []PlannedAction{evidence, move})
	if !errors.Is(err, errBoom) {
		t.Fatalf("move failure was not propagated: %v", err)
	}
	// the observation planned before the move already happened; failing the
	// move must not lose it
	if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionPhaseFailed {
		t.Errorf("evidence record was lost: %+v", cluster.recorded)
	}
	if len(performed) != 1 || performed[0].Kind != ActionRecord {
		t.Errorf("performed = %+v, want just the flushed record", performed)
	}
}

func TestExecutorBatchesRecordRows(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())

	_, err := e.runActions(nil, 1, []PlannedAction{
		newRecordAction(pipeline.PhaseSNST,
			[]NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}, {DatacenterNodeID: "d-n2", Hostname: "n2"}},
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "phase SNST passed"),
		newRecordAction(pipeline.PhaseSNST,
			[]NodeRef{{DatacenterNodeID: "d-n3", Hostname: "n3"}},
			pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "phase SNST failed"),
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	// one recorder call per flush: one call per record would multiply
	// round-trips by the cohort size on every tick
	if !reflect.DeepEqual(cluster.calls, []string{"record:2"}) {
		t.Errorf("calls = %v, want one batched record write", cluster.calls)
	}
	record := cluster.recorded[0]
	if len(record.Nodes) != 2 || record.Nodes[0].DatacenterNodeID != "d-n1" || record.Nodes[0].Hostname != "n1" {
		t.Errorf("record nodes = %+v; records key on the durable id, hostname is display", record.Nodes)
	}
}

func discoveryPhase() phaseSpec {
	return phaseSpec{Name: pipeline.PhaseSNST, Role: "screening", GroupingUnit: groupingUnitNode}
}

// discoveryTick is a bare tick carrying just the "screening" role discovery
// needs to compute its one placement read; these tests exercise discovery in
// isolation, not the full begin_tick preamble
func discoveryTick(m *Module) *TickContext {
	tick := bareTick(m)
	walked := discoveryPhase()
	walked.Suite, walked.MaxTestRuns, walked.OnPassToGraduationRole = suite{ScriptName: "st", WorkflowName: "snst"}, 1, "healthy"
	tick.spec = &pipelineSpec{
		roles:  map[string]role{"screening": {name: "screening", class: roleClassTesting}},
		Phases: []phaseSpec{walked},
	}
	tick.memo = tickMemo{
		testStatuses:     map[string]*testStatusMemo{},
		owedByHostname:   map[string]owedWork{},
		remediation:      readMemo[string, remediationEvents]{},
		placementByPhase: map[pipeline.PhaseType]placementRead{},
		platformHolds:    readMemo[bcmLockKey, platformHold]{},
		nodeIDs:          readMemo[string, string]{},
	}
	return tick
}

func TestDiscoverAndClassifyFillsIdentityAndRole(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n2", "n1", "n3")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2"}
	cluster.launchabilityByHost["n2"] = Resolving
	m := New(cluster.deps())

	result, conditions, err := m.discoverAndClassify(nil, discoveryTick(m), discoveryPhase())
	if err != nil {
		t.Fatalf("discoverAndClassify: %v", err)
	}

	if len(result.Nodes) != 2 {
		t.Fatalf("discovered %d nodes, want the 2 registered ones", len(result.Nodes))
	}
	first := result.Nodes[0]
	if first.Hostname != "n1" || first.DatacenterNodeID != "d-n1" || first.Role != "screening" {
		t.Errorf("node = %+v", first)
	}
	if !reflect.DeepEqual(result.Launchable(), []string{"n1"}) || !reflect.DeepEqual(result.Resolving(), []string{"n2"}) {
		t.Errorf("derived lists = %v / %v", result.Launchable(), result.Resolving())
	}

	// the unregistered node is excluded, but visibly: it can never have a
	// transition recorded, so unregistered_nodes raises alone
	if len(conditions) != 1 || conditions[0].Kind != conditionUnregisteredNodes {
		t.Fatalf("conditions = %+v", conditions)
	}
	if !reflect.DeepEqual(conditions[0].Hostnames, []string{"n3"}) {
		t.Errorf("condition names %v, want the unregistered node", conditions[0].Hostnames)
	}
}

func TestDiscoverAndClassifyEmptyReservation(t *testing.T) {
	cluster := newFakeCluster().withRole("screening")
	m := New(cluster.deps())

	result, conditions, err := m.discoverAndClassify(nil, discoveryTick(m), discoveryPhase())
	if err != nil || len(result.Nodes) != 0 || len(conditions) != 0 {
		t.Errorf("empty role: result=%+v conditions=%v err=%v", result, conditions, err)
	}
}

func TestDiscoverAndClassifyRegistryErrorFailsTick(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.registryErr = errBoom
	m := New(cluster.deps())

	// a registry outage must stop the pipeline, never shrink a cohort
	if _, _, err := m.discoverAndClassify(nil, discoveryTick(m), discoveryPhase()); !errors.Is(err, errBoom) {
		t.Errorf("registry error did not fail the tick: %v", err)
	}
}

// a thin slice of the production NVL72 flow, no engine: discover over the
// fake, decide per node, route, and execute — the layers compose end to end
func TestNvl72SliceFromDiscoveryToRouting(t *testing.T) {
	phases, err := resolveNextPhaseRoles(nvl72Phases(t))
	if err != nil {
		t.Fatalf("resolveNextPhaseRoles: %v", err)
	}
	if err = validateDeclaredPassMechanisms(phases); err != nil {
		t.Fatalf("validateDeclaredPassMechanisms: %v", err)
	}
	snst := phaseByName(t, phases, "SNST")

	cluster := newFakeCluster().withRole("screening", "n2", "n1")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2"}
	m := New(cluster.deps())

	discovered, conditions, err := m.discoverAndClassify(nil, discoveryTick(m), snst)
	if err != nil || len(conditions) != 0 {
		t.Fatalf("discoverAndClassify: %v %v (want nothing raised for a fully accounted cohort)", err, conditions)
	}
	if got := discovered.Launchable(); !reflect.DeepEqual(got, []string{"n1", "n2"}) {
		t.Fatalf("launchable = %v", got)
	}

	// n1 exhausted its single SNST attempt, n2 passed; both results are
	// settled, so both route
	verdicts := map[string]history.EventType{"n1": EventFailed, "n2": EventPassed}
	actions := make([]PlannedAction, 0)
	for _, node := range discovered.Nodes {
		snapshot := nodePhaseSnapshot{
			NodeRef:     node.NodeRef,
			LatestEvent: verdicts[node.Hostname], NumberOfRuns: 1,
		}
		got, err := decideDisposition(snapshot, snst.MaxTestRuns)
		if err != nil {
			t.Fatalf("decideDisposition(%s): %v", node.Hostname, err)
		}
		want := dispositionSettledExhausted
		if verdicts[node.Hostname] == EventPassed {
			want = dispositionSettledPass
		}
		if got != want {
			t.Fatalf("disposition(%s) = %v, want %v", node.Hostname, got, want)
		}
		routed, routeErr := routeResult(snst, snapshot, "", testFailureRole(), false)
		if routeErr != nil {
			t.Fatalf("routeResult(%s): %v", node.Hostname, routeErr)
		}
		actions = append(actions, routed.actions...)
	}

	if _, err := newExecutor(cluster.deps()).run(nil, liveScope(t), 1, actions); err != nil {
		t.Fatalf("run: %v", err)
	}

	// n1's failure evidence lands before its breakfix move, its routing
	// receipt and n2's pass record flush at the end
	wantCalls := []string{"record:1", "move:n1>breakfix", "record:2"}
	if !reflect.DeepEqual(cluster.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", cluster.calls, wantCalls)
	}
	passRecord := cluster.recorded[len(cluster.recorded)-1]
	if passRecord.TransitionType != pipeline.NodeTransitionPhasePassed || passRecord.NextPhase != "MNST" {
		t.Errorf("pass record = %+v, want PHASE_PASSED with next MNST", passRecord)
	}
}

func TestExecutorRejectsMalformedNodes(t *testing.T) {
	tests := []struct {
		name   string
		action PlannedAction
	}{
		{"node with no hostname", newRecordAction(pipeline.PhaseSNST,
			[]NodeRef{{DatacenterNodeID: "d-n1"}}, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "r")},
		{"node named twice", newMoveAction(pipeline.PhaseSNST,
			[]NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}, {DatacenterNodeID: "d-n1", Hostname: "n1"}}, "breakfix", "r")},
		{"record without durable id", newRecordAction(pipeline.PhaseSNST,
			[]NodeRef{{Hostname: "n1"}}, pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "r")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := newFakeCluster()
			e := newExecutor(cluster.deps())
			if _, err := e.runActions(nil, 1, []PlannedAction{tt.action}); err == nil {
				t.Error("a malformed node executed instead of failing closed")
			}
			if len(cluster.calls) != 0 {
				t.Errorf("the world was touched despite the malformed node: %v", cluster.calls)
			}
		})
	}
}

func TestDiscoverAndClassifyRejectsProducerBugs(t *testing.T) {
	t.Run("phase without a role", func(t *testing.T) {
		m := New(newFakeCluster().deps())
		if _, _, err := m.discoverAndClassify(nil, bareTick(m), phaseSpec{Name: "SNST", GroupingUnit: groupingUnitNode}); err == nil {
			t.Error("a role-less phase discovered instead of failing closed")
		}
	})
	t.Run("phase without a grouping unit", func(t *testing.T) {
		m := New(newFakeCluster().deps())
		if _, _, err := m.discoverAndClassify(nil, bareTick(m), phaseSpec{Name: "SNST", Role: "screening"}); err == nil {
			t.Error("a unit-less phase discovered instead of failing closed")
		}
	})
	t.Run("no tick context", func(t *testing.T) {
		m := New(newFakeCluster().deps())
		if _, _, err := m.discoverAndClassify(nil, nil, discoveryPhase()); err == nil {
			t.Error("a tick-less discovery ran instead of failing closed")
		}
	})
	// the remaining producer contracts are pure and pinned as table rows on
	// planDiscoveryCohort
}

// an effect failure carries its action as structure, so the tick engine can
// record it durably without parsing error prose
func TestExecutorEffectFailureCarriesAction(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveErr = errors.New("scontrol unreachable")
	e := newExecutor(cluster.deps())

	_, err := e.runActions(nil, 1, []PlannedAction{newMoveAction(pipeline.PhaseSNST,
		[]NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}, "breakfix", "failed SNST")})
	if err == nil {
		t.Fatal("run succeeded past a failed move")
	}
	var failure *actionFailure
	if !errors.As(err, &failure) {
		t.Fatalf("error %v does not carry its action", err)
	}
	if failure.action.Kind != ActionMove || failure.action.ToRole != "breakfix" {
		t.Errorf("carried action = %+v, want the failed move", failure.action)
	}
	if !errors.Is(err, cluster.moveErr) {
		t.Error("the platform cause must stay reachable through the wrapper")
	}
}

// Every LaunchRequest field must trace to a plan field or be declared
// wrapper-owned; a field silently missing from the executor's relay would
// dispatch launches that ignore plan content
func TestLaunchRequestFieldDecisionIsExplicit(t *testing.T) {
	decided := map[string]string{
		"Nodes":            "relayed from PlannedAction.Nodes",
		"TestScriptName":   "relayed from PlannedAction.TestScriptName",
		"TestWorkflowName": "relayed from PlannedAction.TestWorkflowName",
		"Invocations":      "relayed from PlannedAction.Invocations",
		"FrameworkConfig":  "relayed from PlannedAction.FrameworkConfig",
		"FrameworkName":    "relayed from PlannedAction.FrameworkName",
		"Phase":            "relayed from PlannedAction.Phase",
		"Group":            "relayed from PlannedAction.Group",
		"RunTags":          "relayed from PlannedAction.RunTags",
		"MinLaunchable":    "relayed from PlannedAction.MinLaunchable",
	}
	fields := reflect.TypeOf(LaunchRequest{})
	for i := 0; i < fields.NumField(); i++ {
		if _, ok := decided[fields.Field(i).Name]; !ok {
			t.Errorf("LaunchRequest.%s has no relay decision; add it to the executor's launch mapping or record why the wrapper owns it here", fields.Field(i).Name)
		}
	}
	if fields.NumField() != len(decided) {
		t.Errorf("decision list has %d entries for %d fields; remove stale entries", len(decided), fields.NumField())
	}
}

// a failure's receipt must say what never ran, not just what stopped: the
// engine's roll-up and next tick's replan both read it
func TestExecutorReportsSkippedActions(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveErr = errBoom
	node := NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}
	observed := newRecordAction("SNST", []NodeRef{node}, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed SNST")
	move := newMoveAction("SNST", []NodeRef{node}, "breakfix", "failed SNST")
	resume := PlannedAction{Kind: ActionResume, Phase: "SNST", Nodes: []NodeRef{node}, Reason: "stale quiesce"}
	report, err := newExecutor(cluster.deps()).run(nil, liveScope(t), 1, []PlannedAction{observed, move, resume})
	var failed *actionFailure
	if !errors.As(err, &failed) || failed.action.Kind != ActionMove {
		t.Fatalf("err = %v, want the move named as the failed action", err)
	}
	if len(report.Performed) != 1 || report.Performed[0].Kind != ActionRecord {
		t.Errorf("performed = %+v, want only the pre-failure observation", report.Performed)
	}
	if len(report.Failed) != 1 || report.Failed[0].action.Kind != ActionMove {
		t.Errorf("failed = %+v, want only the attempted-and-failed move", report.Failed)
	}
	if len(report.Skipped) != 1 || report.Skipped[0].Kind != ActionResume {
		t.Errorf("skipped = %+v, want only the action the failure kept from running", report.Skipped)
	}
}

// a failed flush may have partially landed its rows, so its records report
// failed — never skipped — while the actions behind the flush stay skipped
func TestExecutorFlushFailurePartitionsFailedFromSkipped(t *testing.T) {
	cluster := newFakeCluster()
	cluster.recordErr = errBoom
	node := NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}
	record := newRecordAction("SNST", []NodeRef{node}, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed SNST")
	move := newMoveAction("SNST", []NodeRef{node}, "breakfix", "failed SNST")
	resume := newResumeAction("SNST", []NodeRef{node}, "stale quiesce")

	report, err := newExecutor(cluster.deps()).run(nil, liveScope(t), 1, []PlannedAction{record, move, resume})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want the flush failure propagated", err)
	}
	if len(report.Performed) != 0 {
		t.Errorf("performed = %+v, want nothing claimed performed", report.Performed)
	}
	if len(report.Failed) != 1 || report.Failed[0].action.Kind != ActionRecord {
		t.Errorf("failed = %+v, want the flushed record attempted-and-failed", report.Failed)
	}
	if len(report.Skipped) != 2 || report.Skipped[0].Kind != ActionMove || report.Skipped[1].Kind != ActionResume {
		t.Errorf("skipped = %+v, want exactly the never-attempted effects", report.Skipped)
	}

	// the final flush has nothing after it: its records fail, nothing skips
	report, err = newExecutor(cluster.deps()).run(nil, liveScope(t), 1, []PlannedAction{record})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want the final flush failure propagated", err)
	}
	if len(report.Failed) != 1 || len(report.Skipped) != 0 || len(report.Performed) != 0 {
		t.Errorf("report = %+v, want the record failed and nothing skipped or performed", report)
	}
}

// a plan rejected before any effect skips whole: nothing was attempted, so
// nothing may read as failed or performed
func TestExecutorPreflightRejectionSkipsWholePlan(t *testing.T) {
	cluster := newFakeCluster()
	node := NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}
	malformed := []PlannedAction{
		newMoveAction("SNST", []NodeRef{node}, "breakfix", "failed SNST"),
		{Kind: "REBOOT", Nodes: []NodeRef{node}},
	}
	report, err := newExecutor(cluster.deps()).run(nil, liveScope(t), 1, malformed)
	if err == nil {
		t.Fatal("a malformed plan ran")
	}
	if len(report.Skipped) != 2 || len(report.Failed) != 0 || len(report.Performed) != 0 {
		t.Errorf("report = %+v, want the whole plan skipped and nothing else claimed", report)
	}
}

// a batch whose report failed more than one action must blame every failed
// action's nodes, not just the first's, or the raise reads as a clear for
// the rest
func TestFailedActionFromUnionsEveryFailedActionsNodes(t *testing.T) {
	first := newMoveAction("SNST", []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}, "breakfix", "failed SNST")
	second := newMoveAction("SNST", []NodeRef{{Hostname: "n2", DatacenterNodeID: "d2"}}, "breakfix", "failed SNST")
	report := &runReport{Failed: []actionFailure{
		{action: first, cause: errBoom},
		{action: second, cause: errBoom},
	}}
	failed := failedActionFrom(nil, report, errBoom)
	if failed == nil {
		t.Fatal("failedActionFrom returned nil for a non-nil error")
	}
	var hostnames []string
	for _, node := range failed.Action.Nodes {
		hostnames = append(hostnames, node.Hostname)
	}
	if !reflect.DeepEqual(hostnames, []string{"n1", "n2"}) {
		t.Errorf("blamed hostnames = %v, want both failed actions' nodes named", hostnames)
	}
}

// a batch whose failed actions carry different kinds has no single cause to
// name: reason() must not blame one kind's failure on another kind's nodes
func TestFailedActionFromMixedKindsLeavesKindBlank(t *testing.T) {
	move := newMoveAction("SNST", []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}}, "breakfix", "failed SNST")
	record := newRecordAction("SNST", []NodeRef{{Hostname: "n2", DatacenterNodeID: "d2"}},
		pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed SNST")
	report := &runReport{Failed: []actionFailure{
		{action: move, cause: errBoom},
		{action: record, cause: errBoom},
	}}
	failed := failedActionFrom(nil, report, errBoom)
	if failed == nil {
		t.Fatal("failedActionFrom returned nil for a non-nil error")
	}
	if failed.Action.Kind != "" {
		t.Errorf("kind = %q, want blank: a mixed batch has no single kind to blame", failed.Action.Kind)
	}
	if reason := failed.reason(); !strings.HasPrefix(reason, "plan could not be performed") {
		t.Errorf("reason = %q, want the plan fallback, not one kind's cause attributed to both", reason)
	}
}

// a manager-health outage must stop the pipeline, never shrink a cohort
func TestDiscoverAndClassifyManagerHealthErrorFailsTick(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.nodeIDs["n1"] = "d-n1"
	cluster.bcmErr = errBoom
	m := New(cluster.deps())

	if _, _, err := m.discoverAndClassify(nil, discoveryTick(m), discoveryPhase()); !errors.Is(err, errBoom) {
		t.Errorf("manager-health error did not fail the tick: %v", err)
	}
}

// a lock-read outage names the lock read, apart from the BCM read it shares a memo with
func TestDiscoverAndClassifyLockReadErrorNamesTheLockRead(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	cluster.nodeIDs["n1"] = "d-n1"
	cluster.lockErr = errBoom
	m := New(cluster.deps())

	_, _, err := m.discoverAndClassify(nil, discoveryTick(m), discoveryPhase())
	if !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "read lock holders") {
		t.Errorf("lock-read error = %v, want it naming the lock read", err)
	}
}

// a mass refusal names a few hosts in the action_failed reason while the
// attribution still blames every refused host
func TestRejectionReasonBoundedForMassRefusal(t *testing.T) {
	const refused = 10000
	outcome := placementOutcome{Reasons: map[string]string{}}
	for i := range refused {
		hostname := fmt.Sprintf("node-%05d", i)
		outcome.Rejected = append(outcome.Rejected, hostname)
		outcome.Reasons[hostname] = strings.Repeat("r", 250)
	}
	cause := rejectionFor("move", outcome)
	action := PlannedAction{Kind: ActionMove, Nodes: []NodeRef{{Hostname: "node-00000"}}}
	failed := failedActionFrom([]PlannedAction{action}, nil, &actionFailure{action: action, cause: cause})
	condition := failed.condition("SNST", "g1")
	if len(condition.Reason) > 2048 {
		t.Errorf("reason is %d bytes for %d refused hosts, want it bounded", len(condition.Reason), refused)
	}
	if !strings.Contains(condition.Reason, "rejected for 10000 node(s)") || !strings.Contains(condition.Reason, "(+9995 more)") {
		t.Errorf("reason = %q, want the count and the first few hosts", condition.Reason)
	}
	if len(condition.Hostnames) != refused {
		t.Errorf("condition names %d hosts, want all %d refused", len(condition.Hostnames), refused)
	}
}

// the executor performs a reset action through the seam under the tick's own
// scope
func TestExecutorPerformsResetPhaseTest(t *testing.T) {
	cluster := newFakeCluster()
	e := newExecutor(cluster.deps())
	nodes := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}, {DatacenterNodeID: "d-n2", Hostname: "n2"}}
	action := newResetPhaseTestAction(pipeline.PhaseSNST, groupingUnitDomain, nodes, suite{ScriptName: "st", WorkflowName: "snst"})
	if _, err := e.run(nil, liveScope(t), 1, []PlannedAction{action}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(cluster.resetCalls) != 1 || len(cluster.resetScopes) != 1 {
		t.Fatalf("resets = %+v, want exactly one", cluster.resetCalls)
	}
	got := cluster.resetCalls[0]
	if got.Phase != pipeline.PhaseSNST || got.Test.name(got.Phase) != "st/snst" || len(got.Nodes) != 2 ||
		cluster.resetScopes[0] != liveScope(t).Scope() {
		t.Errorf("reset = %+v, want the plan's phase, test and nodes under the tick's scope", got)
	}
}

// a reset that fails the seam stops the batch as a failed effect
func TestExecutorReportsAFailedReset(t *testing.T) {
	cluster := newFakeCluster()
	cluster.resetErr = errBoom
	e := newExecutor(cluster.deps())
	node := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	_, err := e.runActions(nil, 1, []PlannedAction{newResetPhaseTestAction(pipeline.PhaseSNST, groupingUnitDomain, node, suite{ScriptName: "st", WorkflowName: "snst"})})
	var failed *actionFailure
	if !errors.As(err, &failed) || failed.action.Kind != ActionResetPhaseTest {
		t.Errorf("err = %v, want the reset named as the failed action", err)
	}
}

// the plan check refuses a reset the store could not key or name
func TestValidatePlanChecksResetFields(t *testing.T) {
	named := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	cases := map[string]PlannedAction{
		"without a test":        {Kind: ActionResetPhaseTest, Nodes: named, Phase: pipeline.PhaseSNST},
		"without test identity": {Kind: ActionResetPhaseTest, Nodes: named, Phase: pipeline.PhaseSNST, ResetTest: suite{ScriptName: "st"}},
		"without a node id":     newResetPhaseTestAction(pipeline.PhaseSNST, groupingUnitDomain, []NodeRef{{Hostname: "n1"}}, suite{ScriptName: "st", WorkflowName: "snst"}),
	}
	for name, action := range cases {
		t.Run(name, func(t *testing.T) {
			if err := validatePlan([]PlannedAction{action}); err == nil {
				t.Error("a malformed reset passed validation")
			}
		})
	}
}

func moveConditionOver(t *testing.T, slurmFake *fakeSlurm) NotificationCondition {
	t.Helper()
	deps := newFakeCluster().deps()
	deps.Placement = testPlacement(t, slurmFake, scopedToAll())
	node := NodeRef{DatacenterNodeID: "d-n1", Hostname: "n1"}
	move := newMoveAction(pipeline.PhaseSNST, []NodeRef{node}, "screening", "advancing")
	_, err := newExecutor(deps).runActions(nil, 1, []PlannedAction{move})
	if err == nil {
		t.Fatal("run succeeded past a failed move")
	}
	return failedActionFrom([]PlannedAction{move}, nil, err).condition(pipeline.PhaseSNST, "dom-a")
}

func TestFailedMoveRaisesMoveFailedOnlyWhenTheScriptRan(t *testing.T) {
	t.Parallel()
	noGroupLine, unknownExit := "partial output\n", "group n1 exit=124\n"
	for _, tt := range []struct {
		name  string
		slurm *fakeSlurm
	}{
		{name: "failed step", slurm: &fakeSlurm{failUpdate: "reservation='resv_screening' nodes+="}},
		{name: "no group result", slurm: &fakeSlurm{scriptStdout: &noGroupLine}},
		{name: "unknown exit", slurm: &fakeSlurm{scriptStdout: &unknownExit}},
		{name: "transport failure", slurm: &fakeSlurm{scriptErr: errors.New("connection lost")}},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if condition := moveConditionOver(t, tt.slurm); condition.Kind != conditionMoveFailed {
				t.Errorf("kind = %s, want move_failed: the script ran and can strand a node", condition.Kind)
			}
		})
	}
}

// activityFailure is one SSH activity failure as Temporal delivers it: the same
// application error under per-attempt metadata (event ids, worker identity)
func activityFailure(scheduledID, startedID int, identity string) error {
	return fmt.Errorf("activity error (scheduledEventID: %d, startedEventID: %d, identity: %s): %w",
		scheduledID, startedID, identity, temporal.NewApplicationError("ssh: connection refused", "SSHError"))
}

func TestMoveFailedReasonIgnoresActivityMetadata(t *testing.T) {
	t.Parallel()
	first := moveConditionOver(t, &fakeSlurm{scriptErr: activityFailure(5, 6, "worker-1@host-a")})
	second := moveConditionOver(t, &fakeSlurm{scriptErr: activityFailure(11, 12, "worker-2@host-b")})
	if first.Reason != second.Reason {
		t.Errorf("reasons differ across activity metadata:\n%q\n%q", first.Reason, second.Reason)
	}
	if !strings.Contains(first.Reason, "ssh: connection refused") || strings.Contains(first.Reason, "worker-1") {
		t.Errorf("reason = %q, want the application message without activity metadata", first.Reason)
	}
	// one notice: the two raises merge to one key and one reason, so the payload hash is unchanged
	merged := mergeConditionsByKey([]NotificationCondition{first, second})
	if len(merged) != 1 || merged[0].Reason != first.Reason {
		t.Errorf("merged = %+v, want one notice carrying the one reason", merged)
	}
}

func TestMoveScriptErrorKeepsTheFullCauseForDiagnostics(t *testing.T) {
	t.Parallel()
	cause := activityFailure(5, 6, "worker-1@host-a")
	err := &moveScriptError{label: "move 1 nodes to reservation r", step: stableMessage(cause), cause: cause}
	var application *temporal.ApplicationError
	if !errors.As(err, &application) || !errors.Is(err, cause) {
		t.Errorf("Unwrap lost the cause: %v", err)
	}
}

func TestForeignDrainRejectionStaysActionFailed(t *testing.T) {
	t.Parallel()
	slurmFake := &fakeSlurm{
		statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"n1": "GPU under investigation - jdoe"},
	}
	condition := moveConditionOver(t, slurmFake)
	if condition.Kind != conditionActionFailed {
		t.Errorf("kind = %s, want action_failed: a veto never ran the script", condition.Kind)
	}
	if !strings.Contains(condition.Reason, "GPU under investigation") {
		t.Errorf("reason = %q, want the foreign drain named", condition.Reason)
	}
}

func TestFailureBeforeTheScriptStaysActionFailed(t *testing.T) {
	t.Parallel()
	condition := moveConditionOver(t, &fakeSlurm{invocationErr: errors.New("no scontrol on path")})
	if condition.Kind != conditionActionFailed {
		t.Errorf("kind = %s, want action_failed: no script ever ran, so nothing is stranded", condition.Kind)
	}
}
