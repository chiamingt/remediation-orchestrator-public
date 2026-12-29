// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Call-count pins: exact per-tick read counts the touchless engine promises
// its platform wrappers, so a future change that quietly reintroduces a
// per-role or per-group read regresses a named test, not a vague slowdown
package touchless

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// multiPhaseRootDict declares three phases: two (SNST, MNST) sharing the
// "screening" role, and a third (MRST) in "multirack" — plus a failure
// destination (breakfix) and a graduation target (healthy), so every
// phase's census has roles to scan beyond its own
func multiPhaseRootDict() map[string]any {
	return map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}},
		"bindings":    testBindings([]string{"screening", "multirack"}, []string{"breakfix", "healthy"}),
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"mrst": map[string]any{"script_name": "st", "workflow_name": "mrst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suite": "snst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suite": "mnst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MRST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MRST", "role": "multirack",
				"suite": "mrst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 1, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
			},
		},
	}
}

// one placement read per phase, not one for the phase's own cohort plus one
// per census role — across a 3-phase tick with two phases sharing a role
// and both a failure destination and a graduation target present, that is
// exactly 3 reads, never the per-role fan-out
func TestMultiPhaseTickOnePlacementReadPerPhase(t *testing.T) {
	cluster := newFakeCluster().
		withRole("screening", "n1").
		withRole("multirack", "n2").
		withRole("breakfix", "n3").
		withRole("healthy", "n4")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2", "n3": "d-n3", "n4": "d-n4"}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(multiPhaseRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	tick := mustTick(t, module, spec)

	for _, name := range []pipeline.PhaseType{"SNST", "MNST", "MRST"} {
		phase, err := spec.phaseByName(name)
		if err != nil {
			t.Fatalf("phaseByName(%s): %v", name, err)
		}
		discovered, _, err := module.discoverAndClassify(nil, tick, phase)
		if err != nil {
			t.Fatalf("discoverAndClassify(%s): %v", name, err)
		}
		if _, _, err := module.reconcilePlacement(nil, tick, phase, discovered); err != nil {
			t.Fatalf("reconcilePlacement(%s): %v", name, err)
		}
		if _, _, err := module.selectReady(nil, tick, phase, discovered); err != nil {
			t.Fatalf("selectReady(%s): %v", name, err)
		}
	}

	if cluster.placementCalls != 3 {
		t.Errorf("placement calls = %d, want exactly 1 per phase (3 phases)", cluster.placementCalls)
	}
	// slurm_placement_test.go's TestNodesInRolesOneEligibleFilterReadPerCall
	// pins that each of those 3 calls reads the eligible-node filter exactly
	// once, composing to the phase's one eligible-filter read
}

// the registry is asked once per hostname per tick, however many phases and
// censuses name it: an unregistered hostname's absence is remembered too
func TestMultiPhaseTickAsksTheRegistryOncePerHostname(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().
		withRole("screening", "n1", "n5").
		withRole("multirack", "n2").
		withRole("breakfix", "n3").
		withRole("healthy", "n4")
	// n5 is unregistered
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2", "n3": "d-n3", "n4": "d-n4"}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(multiPhaseRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	tick := mustTick(t, module, spec)

	for _, name := range []pipeline.PhaseType{"SNST", "MNST", "MRST"} {
		phase, err := spec.phaseByName(name)
		if err != nil {
			t.Fatalf("phaseByName(%s): %v", name, err)
		}
		discovered, _, err := module.discoverAndClassify(nil, tick, phase)
		if err != nil {
			t.Fatalf("discoverAndClassify(%s): %v", name, err)
		}
		if _, _, err := module.reconcilePlacement(nil, tick, phase, discovered); err != nil {
			t.Fatalf("reconcilePlacement(%s): %v", name, err)
		}
	}

	asked := map[string]int{}
	for _, call := range cluster.lookupCalls {
		for _, hostname := range call {
			asked[hostname]++
		}
	}
	if len(asked) == 0 {
		t.Fatal("the tick never asked the registry")
	}
	for hostname, count := range asked {
		if count != 1 {
			t.Errorf("registry asked about %s %d times, want once per tick", hostname, count)
		}
	}
}

// the memo hands back what the registry said, and a registry error or an
// ambiguous identity still fails the lookup rather than reading as absence
func TestLookupNodeIDsMemoAnswersFromTheRegistry(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.nodeIDs = map[string]string{"n1": "d-n1"}
	tick := &TickContext{deps: cluster.deps(), memo: tickMemo{nodeIDs: readMemo[string, string]{}}}

	got, err := lookupNodeIDs(nil, tick, []string{"n1", "n2"})
	if err != nil || fmt.Sprint(got) != "map[n1:d-n1]" {
		t.Fatalf("first lookup = %v, %v, want n1 resolved and n2 absent", got, err)
	}
	got, err = lookupNodeIDs(nil, tick, []string{"n2", "n1", "n3"})
	if err != nil || fmt.Sprint(got) != "map[n1:d-n1]" {
		t.Fatalf("second lookup = %v, %v, want the memoized answers", got, err)
	}
	if fmt.Sprint(cluster.lookupCalls) != "[[n1 n2] [n3]]" {
		t.Errorf("registry calls = %v, want the second to ask only n3", cluster.lookupCalls)
	}

	cluster.registryErr = errBoom
	if _, err := lookupNodeIDs(nil, tick, []string{"n4"}); err == nil {
		t.Error("a registry error was swallowed")
	}
	if _, err := lookupNodeIDs(nil, tick, []string{"n4"}); err == nil {
		t.Error("a failed lookup was memoized as absence")
	}
}

func TestLookupNodeIDsMemoKeepsTheAmbiguityError(t *testing.T) {
	t.Parallel()
	registry := newRegistryLookup(&noderegistry.MockNodeRegistry{Nodes: []*noderegistry.DatacenterNode{
		registryNode("n1", "d-a"),
		registryNode("n1", "d-b"),
	}})
	tick := &TickContext{deps: Deps{Registry: registry}, memo: tickMemo{nodeIDs: readMemo[string, string]{}}}
	if _, err := lookupNodeIDs(nil, tick, []string{"n1"}); err == nil || !strings.Contains(err.Error(), "n1") {
		t.Errorf("ambiguous identity = %v, want a refusal naming the hostname", err)
	}
}

// begin_tick reads every phase's active threshold overrides in one
// scope-wide call, never one per phase: the wrapper buckets the single read
// by phase, so a 3-phase spec still costs exactly one read
func TestBeginTickOneThresholdOverrideReadPerTick(t *testing.T) {
	cluster := newFakeCluster().
		withRole("screening", "n1").
		withRole("multirack", "n2").
		withRole("breakfix", "n3").
		withRole("healthy", "n4")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2", "n3": "d-n3", "n4": "d-n4"}
	deps := cluster.deps()
	screentestFake := &fakeScreentest{}
	deps.OperatorInputs = newPipelineOperatorInputs(screentestFake)
	module := New(deps)
	spec, err := module.resolveSpec(multiPhaseRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mustTick(t, module, spec)

	if len(screentestFake.thresholdOverrideReadScopes) != 1 {
		t.Errorf("threshold-override reads = %d, want exactly 1 per tick (3 phases notwithstanding)", len(screentestFake.thresholdOverrideReadScopes))
	}
}

// judging several groups in one phase reads each of the phase's tests
// once, never once per group — the entry phase included, since it has no
// prerequisite read to hide behind
func TestPhaseWithSeveralGroupsEvidenceReadsEqualTestCount(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3", "n4", "n5", "n6")
	cluster.nodeIDs = map[string]string{
		"n1": "d-n1", "n2": "d-n2", "n3": "d-n3", "n4": "d-n4", "n5": "d-n5", "n6": "d-n6",
	}
	cluster.groups = map[string]string{
		"n1": "g1", "n2": "g1", "n3": "g2", "n4": "g2", "n5": "g3", "n6": "g3",
	}
	module, tick, phase := engineFixture(t, cluster)

	inWorkflow(t, func(ctx workflow.Context) error {
		discovered, _, err := module.discoverAndClassify(ctx, tick, phase)
		if err != nil {
			return fmt.Errorf("discoverAndClassify: %w", err)
		}
		selected, _, err := module.selectReady(ctx, tick, phase, discovered)
		if err != nil {
			return fmt.Errorf("selectReady: %w", err)
		}
		if _, _, execErr := module.executeTestRounds(ctx, tick, phase, discovered, selected); execErr != nil {
			return fmt.Errorf("executeTestRounds: %w", execErr)
		}
		return nil
	})

	if len(cluster.statusReads) != 1 {
		t.Errorf("evidence reads = %d, want exactly 1 (one per phase, three groups notwithstanding)", len(cluster.statusReads))
	}
}

// several launching groups in one tick share one fresh stories read for
// their receipts, taken once after every batch's own effects ran, never
// once per batch
func TestPerformBatchesOneRecordedStoriesReadForReceipts(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST"}
	for hostname, group := range map[string]string{"n1": "dom-a", "n2": "dom-b", "n3": "dom-c"} {
		discovered.Nodes = append(discovered.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: group},
			Group:         group,
			Launchability: Launchable,
		})
	}
	selected := &SelectResult{Phase: "SNST", Ready: []GroupReadiness{
		{Group: "dom-a", Ready: true, EffectiveQuorum: 1, Members: []string{"n1"}},
		{Group: "dom-b", Ready: true, EffectiveQuorum: 1, Members: []string{"n2"}},
		{Group: "dom-c", Ready: true, EffectiveQuorum: 1, Members: []string{"n3"}},
	}}

	var outcome *PhaseOutcome
	tick := retick(t, module, spec)
	inWorkflow(t, func(ctx workflow.Context) error {
		var err error
		outcome, _, err = module.executeTestRounds(ctx, tick, phase, discovered, selected)
		return err
	})
	if len(outcome.Launched) != 3 {
		t.Fatalf("launched = %v, want all 3 groups dispatched", outcome.Launched)
	}
	// finalizeBatches' own plan carries no record actions to thin here, so
	// this tick's only stories read is the one shared receipts read — never
	// one per launching group
	if cluster.recordedStoriesCalls != 1 {
		t.Errorf("RecordedStories calls = %d, want exactly 1 shared receipts read, never one per group", cluster.recordedStoriesCalls)
	}
}

// a multi-node group graduating together at a finish-in-place terminal
// phase writes one record per distinct record shape, both in one activity
// call: here 2 records, since the pass record and the completion record differ
// in TransitionType and so never merge with each other, only with themselves
func TestGroupGraduationOneRecordPerShapeInOneCall(t *testing.T) {
	const groupSize = 5
	cluster := newFakeCluster()
	hostnames := make([]string, groupSize)
	for i := 1; i <= groupSize; i++ {
		hostname := fmt.Sprintf("n%d", i)
		hostnames[i-1] = hostname
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}
	recorderFake := &fakeScreentest{}
	// the recorder resolves the completion's destination from the spec's
	// bindings, wired the way the platform assembly wires it
	module := &Module{platform: PlatformSlurm, build: func(spec *pipelineSpec, _ pipeline.ResolvedScope) (Deps, error) {
		deps := cluster.deps()
		deps.Recorder = newPipelineRecorder(recorderFake, spec.bindings)
		return deps, nil
	}}
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)

	if _, _, err := module.executeTestRounds(nil, tick, phase, engineDiscovery(hostnames...), engineSelect(groupSize, hostnames...)); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}

	if len(recorderFake.calls) != 2 || recorderFake.writes != 1 {
		t.Fatalf("records = %d in %d calls, want exactly 2 records (pass, completion) in 1 call", len(recorderFake.calls), recorderFake.writes)
	}
	for _, call := range recorderFake.calls {
		if len(call.Nodes) != groupSize {
			t.Errorf("call %+v carries %d nodes, want all %d merged into one write", call, len(call.Nodes), groupSize)
		}
	}
}

func TestBeginTickResolvesEveryPhaseTests(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		cluster := newFakeCluster()
		module := New(cluster.deps())
		spec, err := module.resolveSpec(multiPhaseRootDict())
		if err != nil {
			t.Fatalf("resolveSpec: %v", err)
		}
		if _, err := module.beginTick(nil, spec, liveScope(t), dryRun); err != nil {
			t.Fatalf("beginTick(dry=%v): %v", dryRun, err)
		}
		for phase, want := range map[pipeline.PhaseType]string{"SNST": "st/snst", "MNST": "st/mnst", "MRST": "st/mrst"} {
			if got := cluster.resolvedTests[phase]; len(got) != 1 || got[0] != want {
				t.Errorf("dry=%v phase %s resolved %v, want [%s]", dryRun, phase, got, want)
			}
		}
	}
}

func TestBeginTickRefusesUnresolvableTest(t *testing.T) {
	cluster := newFakeCluster()
	cluster.resolveErr = errBoom
	module := New(cluster.deps())
	spec, err := module.resolveSpec(multiPhaseRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	if _, err := module.beginTick(nil, spec, liveScope(t), false); err == nil || !strings.Contains(err.Error(), "resolve tests") {
		t.Errorf("beginTick error = %v, want the resolve refusal", err)
	}
}

// freshnessAcrossPhases runs the actions between the first and second of three phase reads
func freshnessAcrossPhases(t *testing.T, cluster *fakeCluster, between []PlannedAction) []placementFreshness {
	t.Helper()
	got, err := freshnessAround(nil, liveScope(t), cluster, func(_ *Module, tick *TickContext) {
		// a failed effect is the case under test, so the error is expected
		_, _ = tick.exec.run(nil, tick.scope, tick.pipelineRunID, between)
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// freshnessAround returns errors instead of failing t, which a workflow test cannot from its goroutine
func freshnessAround(ctx workflow.Context, scope pipeline.ResolvedScope, cluster *fakeCluster, between func(*Module, *TickContext)) ([]placementFreshness, error) {
	module := New(cluster.deps())
	spec, err := module.resolveSpec(multiPhaseRootDict())
	if err != nil {
		return nil, fmt.Errorf("resolveSpec: %w", err)
	}
	tick, err := module.beginTick(ctx, spec, scope, false)
	if err != nil {
		return nil, fmt.Errorf("beginTick: %w", err)
	}
	for i, name := range []pipeline.PhaseType{"SNST", "MNST", "MRST"} {
		if i == 1 {
			between(module, tick)
		}
		phase, err := spec.phaseByName(name)
		if err != nil {
			return nil, fmt.Errorf("phaseByName(%s): %w", name, err)
		}
		if _, err := module.placementForPhase(ctx, tick, phase); err != nil {
			return nil, fmt.Errorf("placementForPhase(%s): %w", name, err)
		}
	}
	return cluster.placementFreshness, nil
}

func freshnessCluster() *fakeCluster {
	cluster := newFakeCluster().
		withRole("screening", "n1").
		withRole("multirack", "n2").
		withRole("breakfix", "n3").
		withRole("healthy", "n4")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2", "n3": "d-n3", "n4": "d-n4"}
	return cluster
}

func wantFreshness(t *testing.T, got []placementFreshness, want ...placementFreshness) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("placement freshness per phase = %v, want %v", got, want)
	}
}

func TestQuietTickWaitsForOneFreshReadAcrossPhases(t *testing.T) {
	t.Parallel()
	node := []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}}
	record := newRecordAction("SNST", node, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed")
	wantFreshness(t, freshnessAcrossPhases(t, freshnessCluster(), nil), placementFresh, placementRecent, placementRecent)
	wantFreshness(t, freshnessAcrossPhases(t, freshnessCluster(), []PlannedAction{record}), placementFresh, placementRecent, placementRecent)
}

func TestEffectMakesTheNextPhaseReadFresh(t *testing.T) {
	t.Parallel()
	node := []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}}
	for name, action := range map[string]PlannedAction{
		"move":   newMoveAction("SNST", node, "breakfix", "failed SNST"),
		"resume": newResumeAction("SNST", node, "resumed"),
	} {
		action := action
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wantFreshness(t, freshnessAcrossPhases(t, freshnessCluster(), []PlannedAction{action}), placementFresh, placementFresh, placementRecent)
		})
	}
	// exec.run refuses a launch, so a launch reaches the world only through the batch pass
	t.Run("launch", func(t *testing.T) {
		t.Parallel()
		cluster := freshnessCluster()
		launch := newLaunchAction("SNST", groupingUnitNode, node, "st", "snst", "g", 1, 0, nil, nil, nil)
		got, err := freshnessAround(nil, liveScope(t), cluster, func(module *Module, tick *TickContext) {
			run := &tickRun{m: module, tick: tick, batches: []groupBatch{{label: "g", actions: []PlannedAction{launch}, groups: []string{"g"}}}}
			run.runBatchActions(nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(cluster.launchCalls) != 1 {
			t.Fatalf("launch calls = %d, want the launch sent through the batch pass", len(cluster.launchCalls))
		}
		wantFreshness(t, got, placementFresh, placementFresh, placementRecent)
	})
}

func TestFailedEffectStillMakesTheNextPhaseReadFresh(t *testing.T) {
	t.Parallel()
	cluster := freshnessCluster()
	cluster.resumeErr = errors.New("scontrol unreachable")
	node := []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}}
	wantFreshness(t, freshnessAcrossPhases(t, cluster, []PlannedAction{newResumeAction("SNST", node, "resumed")}),
		placementFresh, placementFresh, placementRecent)
}

func TestUnknownActionKindCountsAsAnEffect(t *testing.T) {
	t.Parallel()
	for _, kind := range allActionKinds {
		want := kind != ActionRecord && kind != ActionResetPhaseTest
		if got := isEffect(kind); got != want {
			t.Errorf("isEffect(%s) = %v, want %v", kind, got, want)
		}
	}
	if !isEffect(ActionKind("FUTURE_KIND")) {
		t.Error("isEffect of an unknown kind = false, want true so a new kind is never read stale")
	}
}

// moves sent together by the batch pass must still make the next read fresh
func TestBatchedMoveMakesTheNextPhaseReadFresh(t *testing.T) {
	t.Parallel()
	cluster := freshnessCluster()
	got, err := freshnessAround(nil, liveScope(t), cluster, func(module *Module, tick *TickContext) {
		run := &tickRun{m: module, tick: tick, batches: []groupBatch{{label: "b1", actions: moveBatch("n1", "breakfix"), groups: []string{"b1"}}}}
		run.runBatchActions(nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.moveGroupCalls) != 1 {
		t.Fatalf("move group calls = %d, want the move sent through the batch pass", len(cluster.moveGroupCalls))
	}
	wantFreshness(t, got, placementFresh, placementFresh, placementRecent)
}

// the executor's move method marks the effect once and takeEffected clears it
func TestExecutorMoveGroupsMarksTheEffectOnce(t *testing.T) {
	t.Parallel()
	exec := &executor{deps: Deps{Placement: newFakeCluster()}}
	if exec.takeEffected() {
		t.Fatal("fresh executor reports an effect")
	}
	exec.moveGroups(nil, moveRequests("n1"))
	if !exec.takeEffected() {
		t.Fatal("a move did not mark the effect")
	}
	if exec.takeEffected() {
		t.Fatal("takeEffected did not clear the mark")
	}
}
