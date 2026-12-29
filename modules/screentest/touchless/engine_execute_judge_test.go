// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the per-member and per-group judging: disposition routing, launch holds, and the withheld/unlaunchable/ready planning stages
package touchless

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestExecuteTestRoundsLaunchesDueNodes(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Launched, []string{"n1", "n2"}) {
		t.Errorf("launched = %v, want both due nodes", outcome.Launched)
	}
	if len(cluster.statusReads) != 1 || cluster.statusReads[0] != "st/snst" {
		t.Errorf("reads = %+v, want one read for the phase's test", cluster.statusReads)
	}
	if started := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseStarted); started == nil {
		t.Errorf("recorded = %+v, want a PHASE_STARTED receipt on the launched nodes", cluster.recorded)
	}
	if len(outcome.Passed)+len(outcome.Failed)+len(outcome.Canceled)+len(outcome.Running) != 0 {
		t.Errorf("outcome = %+v, want no terminal or running summary for first launches", outcome)
	}
}

func TestExecuteTestRoundsRoutesSettledPasses(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Passed, []string{"n1", "n2"}) || !reflect.DeepEqual(outcome.Graduated, []string{"n1", "n2"}) {
		t.Errorf("passed = %v graduated = %v, want both settled passes advanced", outcome.Passed, outcome.Graduated)
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhasePassed); record == nil {
		t.Errorf("recorded = %+v, want the pass recorded", cluster.recorded)
	}
	// a terminal to_role naming the phase's own role finishes in place
	if len(cluster.moved) != 0 {
		t.Errorf("moves = %+v, want none: the spec finishes in place", cluster.moved)
	}
	if len(outcome.Launched) != 0 {
		t.Errorf("launched = %v, want nothing: the group's work here is finished", outcome.Launched)
	}
}

func TestExecuteTestRoundsRoutesExhaustedFailures(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Failed, []string{"n1"}) || !reflect.DeepEqual(outcome.Passed, []string{"n2"}) {
		t.Errorf("failed = %v passed = %v, want the split summarized", outcome.Failed, outcome.Passed)
	}
	if outcome.RoutedOut["n1"] != "breakfix" {
		t.Errorf("routed out = %v, want n1 handed to breakfix", outcome.RoutedOut)
	}
	if len(cluster.moved) != 1 || cluster.moved[0].Role != "breakfix" || !reflect.DeepEqual(cluster.moved[0].Hostnames, []string{"n1"}) {
		t.Errorf("moves = %+v, want exactly the failed node moved to breakfix", cluster.moved)
	}
}

// repairGroup seeds dom1 = n1..n3 in screening with n1 under repair in its own
// role: n1 has spent n1Runs of its two attempts, the peers failed once and are
// due, and breakfix entered n1 at entered after its last run at lastRun
func repairGroup(cluster *fakeCluster, n1Runs int, entered, lastRun time.Time) {
	cluster.withRole("screening", "n1", "n2", "n3")
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.groups[hostname] = "dom1"
	}
	for id, runs := range map[string]int{"d-n1": n1Runs, "d-n2": 1, "d-n3": 1} {
		cluster.withTestStatus("st/snst", id, nodeTestStatus{LatestEvent: EventFailed, LastEventAt: lastRun, NumberOfRuns: runs, RunsByEvent: map[history.EventType]int{EventFailed: runs}})
	}
	cluster.seedParticipant("n1", "dom1", lastRun)
	cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: entered}}
}

// a member under repair holds its group wherever it sits and is never routed:
// exhausted or not, moved back before its exit or repaired in place, the due
// peers wait with it
func TestExecuteTestRoundsHoldsTheGroupOnAMemberUnderRepairInItsRole(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		dict  func() map[string]any
		runs  int
		moved bool
	}{
		{"credit, exhausted, moved back before the exit", engineCreditDict, 2, true},
		{"retest_phase, exhausted, moved back before the exit", engineRetestDict, 2, true},
		{"credit, exhausted, repaired in place", engineCreditDict, 2, false},
		{"retest_phase, exhausted, repaired in place", engineRetestDict, 2, false},
		{"credit, attempts left, repaired in place", engineCreditDict, 1, false},
		{"retest_phase, attempts left, repaired in place", engineRetestDict, 1, false},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster()
			round := runRetestRound(t, cluster, tt.dict(), func(now time.Time) {
				repairGroup(cluster, tt.runs, now.Add(-2*time.Minute), now.Add(-5*time.Minute))
				if tt.moved {
					cluster.handoffs = map[string]pipeline.NodeTransitionType{"d-n1": pipeline.NodeTransitionRoutedToBreakfix}
				}
			})
			if launched := cluster.launched(); len(launched) != 0 {
				t.Errorf("launched = %v, want the group held while n1 is under repair", launched)
			}
			if round.outcome.RoutedOut["n1"] != "" || len(cluster.moved) != 0 {
				t.Errorf("routed out = %v moves = %+v, want n1 left under repair", round.outcome.RoutedOut, cluster.moved)
			}
			if len(cluster.resetCalls) != 0 || recordWith(cluster.recorded, pipeline.NodeTransitionRoutedToBreakfix) != nil {
				t.Errorf("resets = %+v recorded = %+v, want no reset and no routing receipt", cluster.resetCalls, cluster.recorded)
			}
		})
	}
}

// an exhausted member under repair in its own role is settled out of the cohort
// when it is drained or down; that path must not park it or route it either
func TestExecuteTestRoundsWritesNothingForAnUnlaunchableMemberUnderRepair(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name          string
		dict          func() map[string]any
		launchability Launchability
	}{
		{"credit, drained", engineCreditDict, Resolving},
		{"credit, down", engineCreditDict, NonLaunchable},
		{"retest_phase, drained", engineRetestDict, Resolving},
		{"retest_phase, down", engineRetestDict, NonLaunchable},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster()
			round := runRetestRound(t, cluster, tt.dict(), func(now time.Time) {
				repairGroup(cluster, 2, now.Add(-2*time.Minute), now.Add(-5*time.Minute))
				cluster.launchabilityByHost["n1"] = tt.launchability
			})
			if len(cluster.moved) != 0 || round.outcome.RoutedOut["n1"] != "" {
				t.Errorf("moves = %+v routed out = %v, want n1 left under repair", cluster.moved, round.outcome.RoutedOut)
			}
			for _, record := range cluster.recorded {
				if slices.ContainsFunc(record.Nodes, func(node NodeRef) bool { return node.Hostname == "n1" }) &&
					(record.TransitionType == pipeline.NodeTransitionPhaseFailed || record.TransitionType == pipeline.NodeTransitionRoutedToBreakfix) {
					t.Errorf("recorded %+v, want no failure park and no routing receipt over a repair", record)
				}
			}
		})
	}
}

// once its wait runs out the member is overdue and no longer holds the group
func TestExecuteTestRoundsLaunchesAroundAMemberWhoseRepairRanOut(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	runRetestRound(t, cluster, engineCreditDict(), func(now time.Time) {
		repairGroup(cluster, 1, now.Add(-100*time.Hour), now.Add(-200*time.Hour))
	})
	if launched := cluster.launched(); !slices.Equal(launched, []string{"n2", "n3"}) {
		t.Errorf("launched = %v, want the peers launched without the overdue member", launched)
	}
}

func TestExecuteTestRoundsDefersPassGraduationWhileGroupOwesRuns(t *testing.T) {
	// n1 failed with attempts left, n2 passed: the whole cohort relaunches —
	// a multi-node test certifies the set — so n2's pass must not graduate
	// this tick (the group-settlement contract: without the gate, passed
	// peers would be moved to the next reservation and relaunched in the
	// same tick)
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Launched, []string{"n1", "n2"}) {
		t.Errorf("launched = %v, want the whole cohort relaunched with the passed peer aboard", outcome.Launched)
	}
	// verdicts write when they settle; only movement defers: the pass is
	// summarized and on the record this tick, and graduation alone waits
	if len(outcome.Graduated) != 0 || !reflect.DeepEqual(outcome.Passed, []string{"n2"}) {
		t.Errorf("graduated = %v passed = %v, want the settled pass summarized with graduation deferred", outcome.Graduated, outcome.Passed)
	}
	record := recordWith(cluster.recorded, pipeline.NodeTransitionPhasePassed)
	if record == nil || record.Nodes[0].Hostname != "n2" {
		t.Errorf("recorded = %+v, want n2's pass verdict recorded the tick it settled", cluster.recorded)
	}
	if len(cluster.moved) != 0 {
		t.Errorf("moves = %+v, want none while the group's campaign is open", cluster.moved)
	}
}

func TestExecuteTestRoundsSummarizesRunningAndCanceled(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Running, []string{"n1"}) || !reflect.DeepEqual(outcome.Canceled, []string{"n2"}) {
		t.Errorf("running = %v canceled = %v, want both summarized", outcome.Running, outcome.Canceled)
	}
	if park := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseCanceled); park == nil {
		t.Errorf("recorded = %+v, want the cancel parked for review", cluster.recorded)
	}
	if len(outcome.Launched) != 0 {
		t.Errorf("launched = %v, want nothing: a group mid-test only waits", outcome.Launched)
	}
}

// the gate excludes an unlaunchable node from its group, but a running test
// still only waits: it must land in Running exactly once, the same as a
// counted member's own running test

func TestExecuteTestRoundsUnlaunchableRunningNodeSummarizedOnce(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	selected := &SelectResult{Phase: "SNST"}

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Running, []string{"n1"}) {
		t.Errorf("running = %v, want the unlaunchable node's running test summarized once", outcome.Running)
	}
	if len(outcome.Passed) != 0 || len(outcome.Failed) != 0 || len(outcome.Canceled) != 0 {
		t.Errorf("outcome = %+v, want the running test summarized nowhere else", outcome)
	}
}

// a hold gates work, not observation: a withheld group's under-cap failure
// records this tick, its exhausted member emits nothing, and nothing launches

func TestExecuteTestRoundsRecordsWithheldGroupObservations(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n5", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n6", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: phase.Name}
	for _, hostname := range []string{"n5", "n6"} {
		discovered.Nodes = append(discovered.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: "dom-w"},
			Group:         "dom-w",
			Launchability: Launchable,
		})
	}
	// quorum 1 makes the launch planner actually emit a launch for the held
	// group, so this test proves the strip, not just an under-quorum no-op
	selected := &SelectResult{Phase: phase.Name, Withheld: []GroupReadiness{
		{Group: "dom-w", EffectiveQuorum: 1, Members: []string{"n5", "n6"}},
	}}
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	failedNodes := make([]string, 0)
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionPhaseFailed {
			for _, node := range record.Nodes {
				failedNodes = append(failedNodes, node.Hostname)
			}
		}
	}
	slices.Sort(failedNodes)
	if len(failedNodes) != 2 || failedNodes[0] != "n5" || failedNodes[1] != "n6" {
		t.Errorf("failure records = %v, want the under-cap n5 observed and the settled n6 routed: a hold gates launches, never consequence", failedNodes)
	}
	if outcome.RoutedOut["n6"] != "breakfix" {
		t.Errorf("routed = %v, want n6 handed to breakfix despite the hold: settled evidence acts per node", outcome.RoutedOut)
	}
	moved := false
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			moved = true
		}
	}
	if !moved {
		t.Error("no move performed; the settled n6 must route while its group holds")
	}
	if len(cluster.launched()) != 0 || len(outcome.Launched) != 0 {
		t.Errorf("launches = %v, want none for a withheld group: the hold gates exactly the launches", cluster.launched())
	}
}

// evidence says pass, live state says broken: the move waits for a human —
// and exhausted evidence still routes, because routing is evidence-driven

func TestExecuteTestRoundsHoldsUnlaunchablePassedGraduates(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
		{NodeRef: NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	selected := &SelectResult{Phase: "SNST"}
	outcome, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Passed) != 1 || len(outcome.Graduated) != 0 {
		t.Errorf("outcome = passed %v graduated %v, want the pass counted and the graduation held", outcome.Passed, outcome.Graduated)
	}
	// graduation_held is data-only: only the held pass raises it, and the
	// blank entry (nothing held there) raises nothing at all
	held := conditionsByKind(conditions, conditionGraduationHeld)
	if len(held) != 1 || held[0].Group != "dom1" || held[0].Clearing() || len(held[0].Hostnames) != 1 {
		t.Errorf("conditions = %+v, want exactly one raise naming the held pass", held)
	}
	if outcome.RoutedOut["n3"] != "breakfix" || len(outcome.Failed) != 1 {
		t.Errorf("outcome = %+v, want the exhausted unlaunchable node still routed to breakfix", outcome)
	}
	for _, record := range cluster.recorded {
		if record.Reason != "" && strings.Contains(record.Reason, "graduation held") && record.PhaseStatus != pipeline.PhaseStatusPassed {
			t.Errorf("hold record = %+v, want the pass recorded truthfully with the hold in its reason", record)
		}
	}

	// a Resolving pass raises nothing: waiting resolves it without a human
	resolving := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Resolving},
	}}
	_, conditions, err = module.executeTestRounds(nil, retick(t, module, spec), phase, resolving, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if held = conditionsByKind(conditions, conditionGraduationHeld); len(held) != 0 {
		t.Errorf("conditions = %+v, want no graduation_held condition: nothing is held this tick", held)
	}
}

// an unrouted exhausted member holds its whole group, which the gate
// withholds: its own failure records in place, the gate's wait lands on the
// waiting members, the review raises, and nothing launches

func TestExecuteTestRoundsHoldsGroupOnUnroutedExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Phase = "MNST"
	// quorum 1 is met beside the park; the gate withholds the group anyway
	selected := parkWithheld(mnst, discovered, "n1", 1)
	outcome, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Launched) != 0 || len(cluster.launched()) != 0 {
		t.Errorf("launched = %v, want none beside an unrouted exhausted member", outcome.Launched)
	}
	// the exhausted member's story is the settlement, recorded in place
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseFailed); record == nil || record.Nodes[0].Hostname != "n1" {
		t.Errorf("recorded = %+v, want n1's exhausted failure in place", cluster.recorded)
	}
	if len(outcome.RoutedOut) != 0 {
		t.Errorf("routed = %v, want nobody moved", outcome.RoutedOut)
	}
	// the unrouted hold already raises the review; failure_cap_exceeded is
	// routed exhaustion's condition alone
	if capped := conditionsByKind(conditions, conditionFailureCapExceeded); len(capped) != 0 {
		t.Errorf("conditions = %+v, want no cap condition for unrouted exhaustion", capped)
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseSkipped); record == nil ||
		record.Nodes[0].Hostname != "n2" || !strings.Contains(record.Reason, "n1") {
		t.Errorf("recorded = %+v, want n2's wait naming n1", cluster.recorded)
	}
	gate := gateConditionsAt(t, module, spec, mnst, discovered)
	if review := reviewConditionFor(gate, "dom1"); review == nil || review.Clearing() || !slices.Equal(review.Hostnames, []string{"n1"}) {
		t.Errorf("gate conditions = %+v, want the review raised naming the exhausted member", gate)
	}
}

// a passed member of a group that can never clear the gate still graduates
// — a verdict is per-node evidence, and quorum gates launches, not
// consequence

func TestExecuteTestRoundsGraduatesWithheldSettledPasses(t *testing.T) {
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["on_pass"] = map[string]any{"to_role": "healthy"}
	root["bindings"] = testBindings([]string{"screening"}, []string{"breakfix", "healthy"})
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9", Domain: "dom-s"}, Group: "dom-s", Launchability: Launchable},
	}}
	selected := &SelectResult{Phase: "SNST", Withheld: []GroupReadiness{
		{Group: "dom-s", EffectiveQuorum: 2, Members: []string{"n9"}},
	}}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Graduated) != 1 || outcome.Graduated[0] != "n9" {
		t.Fatalf("graduated = %v, want the below-quorum pass graduated", outcome.Graduated)
	}
	moved := false
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			moved = true
		}
	}
	if !moved {
		t.Error("no move performed; a terminal pass graduates by moving, quorum or not")
	}
	if len(cluster.launched()) != 0 {
		t.Errorf("launches = %v, want none: the hold still gates launches", cluster.launched())
	}
}

// a withheld group's present pass goes along with its unit's relaunch: the
// gate is holding the group for an absent peer, so the "does the group
// still owe a run" answer must include that peer, not just who showed up
func TestExecuteTestRoundsDefersPassWhileGateHoldsAnAbsentPeer(t *testing.T) {
	// gone failed SNST and sits in breakfix inside its wait, so the gate holds dom-s for it
	cluster := newFakeCluster().withRole("breakfix", "gone").
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineCreditDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9", Domain: "dom-s"}, Group: "dom-s", Launchability: Launchable},
	}}
	selected := &SelectResult{Phase: "SNST", Withheld: []GroupReadiness{
		{
			Group: "dom-s", EffectiveQuorum: 2, Members: []string{"n9"},
			Blockers: []string{"gone"}, HoldReasons: map[string]string{"gone": "away from the phase's role"},
		},
	}}
	var outcome *PhaseOutcome
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		cluster.seedParticipant("gone", "dom-s", workflow.Now(ctx).Add(-time.Minute))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		var runErr error
		outcome, _, runErr = module.executeTestRounds(ctx, tick, phase, discovered, selected)
		return runErr
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if outcome == nil || len(outcome.Graduated) != 0 || !reflect.DeepEqual(outcome.Passed, []string{"n9"}) {
		t.Fatalf("outcome = %+v, want n9's pass summarized with graduation deferred while the gate holds dom-s for gone", outcome)
	}
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			t.Errorf("calls = %v, want no move: a present pass must not graduate ahead of an absent peer the gate is holding the group for", cluster.calls)
		}
	}
}

// a below-quorum withheld group carries its shortfall summary as a synthetic
// Blockers entry with no HoldReasons — that must not be mistaken for a real
// absent peer: the settled pass still graduates
func TestExecuteTestRoundsBelowQuorumSyntheticBlockerStillGraduates(t *testing.T) {
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["on_pass"] = map[string]any{"to_role": "healthy"}
	root["bindings"] = testBindings([]string{"screening"}, []string{"breakfix", "healthy"})
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n9", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n9", DatacenterNodeID: "d-n9", Domain: "dom-s"}, Group: "dom-s", Launchability: Launchable},
	}}
	selected := &SelectResult{Phase: "SNST", Withheld: []GroupReadiness{
		{Group: "dom-s", EffectiveQuorum: 2, Members: []string{"n9"}, Blockers: []string{"1 launchable member(s) of quorum 2"}},
	}}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Graduated) != 1 || outcome.Graduated[0] != "n9" {
		t.Fatalf("graduated = %v, want the below-quorum pass graduated: its Blockers entry is a summary, not a peer", outcome.Graduated)
	}
}

// the unlaunchable pass's disposition switch is total and fails closed: every
// vocabulary class must pass through it deliberately, and only the settled
// ones act
func TestExecuteTestRoundsUnlaunchablePassIsTotalOverDispositions(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n4", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n5", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	cluster.nodeIDs["n6"] = "d-n6"
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST"}
	for _, hostname := range []string{"n1", "n2", "n3", "n4", "n5", "n6"} {
		discovered.Nodes = append(discovered.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: "dom1"},
			Group:         "dom1",
			Launchability: NonLaunchable,
		})
	}
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Passed) != 1 || outcome.Passed[0] != "n1" {
		t.Errorf("passed = %v, want the settled pass held for review", outcome.Passed)
	}
	if len(outcome.Failed) != 1 || outcome.RoutedOut["n2"] != "breakfix" {
		t.Errorf("failed = %v routed = %v, want the exhausted member still routed", outcome.Failed, outcome.RoutedOut)
	}
	if len(outcome.Errors) != 0 {
		t.Errorf("errors = %v, want the unsettled classes to wait silently", outcome.Errors)
	}
}

// planUnlaunchablePass's supersession arm: an unlaunchable node's own-phase
// exhaustion is superseded by a later phase's pass, so it neither routes nor
// records — the same silence a launchable superseded exhaustion gets
func TestExecuteTestRoundsUnlaunchablePassSkipsSupersededExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.moved) != 0 || len(outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the superseded exhaustion left alone", cluster.moved, outcome.RoutedOut)
	}
	if len(outcome.Failed) != 0 {
		t.Errorf("failed = %v, want no exhausted summary for a superseded verdict", outcome.Failed)
	}
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == "n1" {
				t.Errorf("recorded %+v for the superseded unlaunchable member, want its story untouched", record)
			}
		}
	}
}

// planUnlaunchablePass's supersession arm applies to a canceled park too: an
// unlaunchable node's own-phase cancel is superseded by a later phase's
// pass, so it raises no review and records nothing, the same silence a
// superseded exhaustion gets
func TestExecuteTestRoundsUnlaunchablePassSkipsSupersededCanceled(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	outcome, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Canceled) != 0 {
		t.Errorf("canceled = %v, want no canceled summary for a superseded verdict", outcome.Canceled)
	}
	if raised := conditionsByKind(conditions, conditionGroupNeedsReview); len(raised) != 0 {
		t.Errorf("conditions = %+v, want no review raised for a superseded park", raised)
	}
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == "n1" {
				t.Errorf("recorded %+v for the superseded unlaunchable member, want its story untouched", record)
			}
		}
	}
}

// a superseded pass still graduates from the phase it passed, so an
// unlaunchable one is held there too, not only at the later phase
func TestExecuteTestRoundsUnlaunchablePassHoldsSupersededPass(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	_, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	held := conditionsByKind(conditions, conditionGraduationHeld)
	if len(held) != 1 || held[0].Group != "dom1" || held[0].Clearing() || len(held[0].Hostnames) != 1 {
		t.Errorf("conditions = %+v, want the superseded pass's graduation held at SNST", held)
	}
}

// planUnlaunchablePass's credit arm: an unlaunchable node whose failure was
// credited by a remediation return neither routes nor records — routing's
// own record already told the story
func TestExecuteTestRoundsUnlaunchablePassSkipsCreditedMember(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2})
	cluster.remediationByHostname = map[string]remediationEvents{"n1": {ExitedAt: failedAt.Add(time.Hour)}}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineCreditDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
	}}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.moved) != 0 || len(outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the credited member left in place", cluster.moved, outcome.RoutedOut)
	}
	if len(outcome.Failed) != 0 {
		t.Errorf("failed = %v, want no exhausted summary for a credited settlement", outcome.Failed)
	}
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == "n1" {
				t.Errorf("recorded %+v for the credited unlaunchable member, want its story untouched", record)
			}
		}
	}
}

// a blank-group node can carry a held pass: its record lands and its raise
// keys on the blank entry. graduation_held is data-only, so once the node
// leaves the tick simply stops raising it
func TestExecuteTestRoundsRaisesHeldPassForBlankGroup(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-nx", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "nx", DatacenterNodeID: "d-nx"}, Group: "", Launchability: NonLaunchable},
	}}
	_, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	held := conditionsByKind(conditions, conditionGraduationHeld)
	if len(held) != 1 || held[0].Group != "" || held[0].Clearing() || len(held[0].Hostnames) != 1 || held[0].Hostnames[0] != "nx" {
		t.Fatalf("conditions = %+v, want the blank entry raised naming the held pass", held)
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhasePassed); record == nil || !strings.Contains(record.Reason, "graduation held") {
		t.Errorf("recorded = %+v, want the held pass on the record", cluster.recorded)
	}

	// the node gone, nothing is held, so the tick raises nothing
	_, conditions, err = module.executeTestRounds(nil, retick(t, module, spec), phase, &DiscoverResult{Phase: "SNST"}, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("second executeTestRounds: %v", err)
	}
	if held = conditionsByKind(conditions, conditionGraduationHeld); len(held) != 0 {
		t.Errorf("conditions = %+v, want no graduation_held condition once nothing is held", held)
	}
}

// the gate's wait row lands on a member whose recorded story is a same-phase
// under-cap failure: the hold is newer info about a node still owed work.
// Across ticks the pair cannot flap — the wait thins as a restatement and
// the failure's re-observation yields to the newer wait
func TestExecuteTestRoundsHoldLandsOnUnsettledFailedMember(t *testing.T) {
	waiting := NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}
	hold := newRecordAction("SNST", []NodeRef{waiting},
		pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNone, "waiting on 1 member(s)")
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)
	cluster.stories["d-n1"] = RecordedStory{
		Transition: pipeline.NodeTransitionPhaseFailed, Phase: "SNST",
		Status: pipeline.PhaseStatusFailed, ReasonCode: pipeline.ReasonCodeNone, Reason: "failed SNST",
	}
	selected := &SelectResult{
		Phase:       "SNST",
		Withheld:    []GroupReadiness{{Group: "dom1", EffectiveQuorum: 2, Members: []string{"n1"}}},
		HoldRecords: []PlannedAction{hold},
	}

	for tickRound := int64(1); tickRound <= 2; tickRound++ {
		if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1"), selected); err != nil {
			t.Fatalf("executeTestRounds tick %d: %v", tickRound, err)
		}
		if len(cluster.recorded) != 1 || cluster.recorded[0].TransitionType != pipeline.NodeTransitionPhaseSkipped {
			t.Fatalf("records after tick %d = %+v, want exactly the wait row over the unsettled failure", tickRound, cluster.recorded)
		}
	}
	if story := cluster.stories["d-n1"]; story.Transition != pipeline.NodeTransitionPhaseSkipped {
		t.Errorf("story = %+v, want the wait as the node's current word", story)
	}
}

// a parked member — exhaustion the spec routes nowhere — holds the whole
// group's graduation; the sibling passes defer, and the review raise is the
// group's one exit
func TestExecuteTestRoundsDefersPassBesideParkedExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Phase = "MNST"
	tick := mustTick(t, module, spec)
	selected, _, err := module.selectReady(nil, tick, mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	outcome, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	// verdicts write when they settle; only movement defers: n2's pass is
	// summarized and recorded beside the parked member, and graduation waits
	if len(outcome.Graduated) != 0 || !reflect.DeepEqual(outcome.Passed, []string{"n2"}) {
		t.Errorf("graduated = %v passed = %v, want n2's settled pass summarized with graduation deferred", outcome.Graduated, outcome.Passed)
	}
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			t.Errorf("calls = %v, want nobody moved while the group awaits review", cluster.calls)
		}
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhasePassed); record == nil ||
		record.Nodes[0].Hostname != "n2" {
		t.Errorf("recorded = %+v, want n2's pass verdict on the record", cluster.recorded)
	}
	// the pass row is the deferred pass's last word: a withheld group's wait
	// never restates over a settlement
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseSkipped); record != nil {
		t.Errorf("recorded = %+v, want no wait over n2's pass", cluster.recorded)
	}
	raised := conditionsByKind(gateConditionsAt(t, module, spec, mnst, discovered), conditionGroupNeedsReview)
	if len(raised) != 1 || raised[0].Clearing() || !slices.Contains(raised[0].Hostnames, "n1") {
		t.Errorf("gate conditions = %+v, want the review raised naming the parked member", raised)
	}
}

// parkWithheld is the gate's answer for a group with a counted park: withheld
// on the park, its wait over every other member
func parkWithheld(phase phaseSpec, discovered *DiscoverResult, parked string, quorum int) *SelectResult {
	members := make([]string, 0, len(discovered.Nodes))
	waiting := make([]NodeRef, 0, len(discovered.Nodes))
	for _, node := range discovered.Nodes {
		members = append(members, node.Hostname)
		if node.Hostname != parked {
			waiting = append(waiting, node.NodeRef)
		}
	}
	return &SelectResult{
		Phase:       phase.Name,
		Withheld:    []GroupReadiness{{Group: "dom1", EffectiveQuorum: quorum, Members: members, Blockers: []string{parked}}},
		HoldRecords: waitRecords(phase, waiting, pipeline.ReasonCodeNone, "waiting on review of "+parked),
	}
}

func TestExecuteDispositionSwitchesAreTotal(t *testing.T) {
	phase := phaseByName(t, resolvedTestPhases(t), "SNST")
	for _, class := range allDispositions {
		snapshot := snapshotFor(class)
		for _, superseded := range []bool{false, true} {
			supersededSet := map[string]bool{snapshot.Hostname: superseded}
			if _, err := groupOwesResolution([]nodePhaseSnapshot{snapshot}, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, testFailureRole(), []nodePhaseSnapshot{snapshot}, supersededSet)); err != nil {
				t.Errorf("groupOwesResolution(superseded=%t) refused known disposition %s: %v", superseded, class, err)
			}
			for _, owes := range []bool{false, true} {
				run := &tickRun{
					tick: &TickContext{}, phase: phase, failureRoute: testFailureRole(), outcome: newPhaseOutcome(),
					classificationByHostname: map[string]NodeClassification{snapshot.Hostname: {NodeRef: snapshot.NodeRef}},
				}
				verdict, verdictErr := evidenceVerdict(phase, snapshot.Hostname, snapshot.Disposition, superseded, testFailureRole())
				if verdictErr != nil {
					t.Fatalf("evidenceVerdict refused known disposition %s: %v", class, verdictErr)
				}
				if _, err := run.judgeMember(snapshot, testRead{}, owes, verdict); err != nil {
					t.Errorf("judgeMember(owes=%t, superseded=%t) refused known disposition %s: %v", owes, superseded, class, err)
				}
			}
		}
		if _, err := planExcludedSettlement(phase, snapshot, "", testFailureRole()); err != nil {
			t.Errorf("planExcludedSettlement refused known disposition %s: %v", class, err)
		}
	}
}

// routed exhaustion is the cap's visibility record, raised where the route
// was planned; it never clears, because the routed nodes leave discovery
// and nothing could re-derive one for them
func TestExecuteTestRoundsRaisesFailureCapOnRoutedExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	_, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	capped := conditionsByKind(conditions, conditionFailureCapExceeded)
	if len(capped) != 1 || capped[0].Clearing() || capped[0].Group != "dom1" ||
		!reflect.DeepEqual(capped[0].Hostnames, []string{"n1 (st/snst)"}) {
		t.Errorf("conditions = %+v, want one cap raise naming the routed node and its exhausted test", capped)
	}
}

// the judge stage decides the cap before anything executes, so a dry tick
// previews the same raise a live tick would make
func TestExecuteTestRoundsDryRunRaisesFailureCap(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)

	_, conditions, err := module.executeTestRounds(nil, dryTick(t, module, spec.spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	capped := conditionsByKind(conditions, conditionFailureCapExceeded)
	if len(capped) != 1 || capped[0].Group != "dom1" || !reflect.DeepEqual(capped[0].Hostnames, []string{"n1 (st/snst)"}) {
		t.Errorf("conditions = %+v, want the dry tick to preview the cap raise", capped)
	}
}

// a canceled park raises the review at the phase itself — at the terminal
// phase no successor gate even exists to re-raise it, and a park nobody is
// told about is a silent stall. The sibling passes defer with the park
func TestExecuteTestRoundsRaisesReviewForTerminalCancelPark(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Phase = "MNST"
	selected := engineSelect(1, "n1", "n2")
	selected.Phase = "MNST"
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Canceled, []string{"n1"}) {
		t.Errorf("canceled = %v, want n1's park summarized", outcome.Canceled)
	}
	// verdicts write when they settle; only movement defers — the pass is
	// summarized even beside the park
	if len(outcome.Graduated) != 0 || !reflect.DeepEqual(outcome.Passed, []string{"n2"}) {
		t.Errorf("graduated = %v passed = %v, want n2's settled pass summarized with graduation deferred", outcome.Graduated, outcome.Passed)
	}
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			t.Errorf("calls = %v, want nobody moved while the park awaits review", cluster.calls)
		}
	}
	raised := conditionsByKind(gateConditionsAt(t, module, spec, mnst, discovered), conditionGroupNeedsReview)
	if len(raised) != 1 || raised[0].Clearing() ||
		!reflect.DeepEqual(raised[0].Hostnames, []string{"n1"}) || !strings.Contains(raised[0].Reason, "canceled") {
		t.Errorf("gate conditions = %+v, want the terminal park's review raised naming n1", raised)
	}
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseCanceled); record == nil || record.Nodes[0].Hostname != "n1" {
		t.Errorf("recorded = %+v, want n1's park recorded", cluster.recorded)
	}
}

// the raise is not the terminal phase's privilege: a mid-pipeline park waits
// on the same operator, and the successor gate re-raises only when it
// discovers the node in its own role
func TestExecuteTestRoundsRaisesReviewForMidPipelineCancelPark(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2"), engineSelect(1, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Canceled, []string{"n1"}) {
		t.Errorf("canceled = %v, want n1's park summarized", outcome.Canceled)
	}
	raised := conditionsByKind(gateConditionsAt(t, module, spec, snst, engineDiscovery("n1", "n2")), conditionGroupNeedsReview)
	if len(raised) != 1 || raised[0].Clearing() ||
		!reflect.DeepEqual(raised[0].Hostnames, []string{"n1"}) || !strings.Contains(raised[0].Reason, "canceled") {
		t.Errorf("conditions = %+v, want the mid-pipeline park's review raised naming n1", raised)
	}
}

// a canceled park on an excluded member writes the same PHASE_CANCELED record
// a counted member's park gets: exclusion changes who plans the record, never
// whether the terminal cancel lands — and the projection stops telling an
// in-progress story
func TestExecuteRecordsCanceledParkOnExcludedMember(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module, tick, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{{
		NodeRef:       NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"},
		Group:         "dom1",
		Launchability: NonLaunchable,
		Reason:        "platform reports the node down",
	}}}
	outcome, conditions, err := module.executeTestRounds(nil, tick, phase, discovered, &SelectResult{Phase: "SNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseCanceled)
	if record == nil || record.Nodes[0].Hostname != "n1" {
		t.Fatalf("recorded = %+v, want the excluded member's park on the record", cluster.recorded)
	}
	if len(outcome.Canceled) != 1 || outcome.Canceled[0] != "n1" {
		t.Errorf("outcome = %+v, want the park in the tick summary", outcome)
	}
	if review := reviewConditionFor(gateConditionsAt(t, module, tick.spec, phase, discovered), "dom1"); review == nil || review.Clearing() {
		t.Errorf("conditions = %+v, want the gate's review raise beside the record", conditions)
	}
	// the delta rule holds: a second tick restates nothing
	if _, _, err := module.executeTestRounds(nil, retick(t, module, tick), phase, discovered, &SelectResult{Phase: "SNST"}); err != nil {
		t.Fatalf("second executeTestRounds: %v", err)
	}
	count := 0
	for _, action := range cluster.recorded {
		if action.TransitionType == pipeline.NodeTransitionPhaseCanceled {
			count++
		}
	}
	if count != 1 {
		t.Errorf("park records = %d, want one across both ticks", count)
	}
}

// blockingTestName names a node under every event class that blocks the
// phase, not only a failure: an unknown or skipped run spent the node's
// attempts exactly as a failure does
func TestBlockingTestNameCoversEveryBlockingEvent(t *testing.T) {
	tests := []struct {
		event history.EventType
	}{
		{EventFailed},
		{EventUnknown},
		{EventSkipped},
	}
	for _, test := range tests {
		t.Run(string(test.event), func(t *testing.T) {
			read := testRead{
				Phase:    pipeline.PhaseMNST,
				Test:     suite{ScriptName: "st", WorkflowName: "mnst"},
				Statuses: map[string]nodeTestStatus{"d-n1": {LatestEvent: test.event, NumberOfRuns: 1}},
			}
			if name := blockingTestName(read, "d-n1"); name != "st/mnst" {
				t.Errorf("name = %q, want the test named under event %s", name, test.event)
			}
		})
	}
}

// hostnameWithDetail renders the bare hostname when there is no detail to
// parenthesize, rather than an empty trailing "()"
func TestHostnameWithDetailEmptyDetailIsBareHostname(t *testing.T) {
	if got := hostnameWithDetail("n1", ""); got != "n1" {
		t.Errorf("hostnameWithDetail = %q, want the bare hostname", got)
	}
}

// allParked gates the insufficient_nodes clear a withheld group's park
// otherwise leaves standing: a group with even one unsettled, unparked
// member must not clear insufficient_nodes — nothing has actually resolved
func TestJudgeWithheldGroupsMixedParkKeepsScarcityRaise(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("MNST", "n1", "n2")
	selected := &SelectResult{Phase: "MNST", Withheld: []GroupReadiness{
		{Group: "dom1", EffectiveQuorum: 2, Members: []string{"n1", "n2"}},
	}}
	_, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	for _, condition := range conditionsByKind(conditions, conditionInsufficientNodes) {
		if condition.Group == "dom1" && condition.Clearing() {
			t.Errorf("conditions = %+v, want no insufficient_nodes clear: n2 is still running, not parked", conditions)
		}
	}
}

// routing never routes a superseded exhaustion: the SNST failure is at cap
// and the spec routes SNST failures, but the MNST pass outranks it — no move,
// no cap condition, no failed summary
func TestExecuteTestRoundsNeverRoutesSupersededExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.moved) != 0 || len(outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the superseded exhaustion left alone", cluster.moved, outcome.RoutedOut)
	}
	if len(outcome.Failed) != 0 {
		t.Errorf("failed = %v, want no exhausted summary for a superseded verdict", outcome.Failed)
	}
	if capped := conditionsByKind(conditions, conditionFailureCapExceeded); len(capped) != 0 {
		t.Errorf("conditions = %+v, want no cap condition for a superseded exhaustion", capped)
	}
}

// a superseded exhaustion is no longer a park: the group's campaign closes
// around it, so the passed peer graduates instead of deferring behind a park
// and the review clears rather than raises
func TestExecuteTestRoundsSupersededExhaustionDissolvesPark(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Phase = "MNST"
	selected := engineSelect(2, "n1", "n2")
	selected.Phase = "MNST"
	outcome, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !reflect.DeepEqual(outcome.Passed, []string{"n2"}) || !reflect.DeepEqual(outcome.Graduated, []string{"n2"}) {
		t.Errorf("passed = %v graduated = %v, want the peer's pass graduating past the dissolved park", outcome.Passed, outcome.Graduated)
	}
	for _, condition := range conditions {
		if condition.Kind == conditionGroupNeedsReview && !condition.Clearing() {
			t.Errorf("conditions raised %+v, want the review clear once the park dissolves", condition)
		}
	}
	// no wait record either: nothing in the group still owes this phase a run
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseSkipped); record != nil {
		t.Errorf("recorded = %+v, want no hold record beside a dissolved park", record)
	}
}

// the credit tick: a credited member neither routes, nor records, nor holds
// its group — the failure story stays as routing wrote it, the peer's pass
// graduates, and no cap condition raises for a settlement that already repaired
func TestExecuteTestRoundsCreditedMemberSettlesInPlace(t *testing.T) {
	failedAt := time.Unix(1000, 0)
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.remediationByHostname = map[string]remediationEvents{"n1": {ExitedAt: failedAt.Add(time.Hour)}}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineCreditDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.moved) != 0 || len(outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the credited member left in place", cluster.moved, outcome.RoutedOut)
	}
	if len(outcome.Failed) != 0 {
		t.Errorf("failed = %v, want no exhausted summary for a credited settlement", outcome.Failed)
	}
	if capped := conditionsByKind(conditions, conditionFailureCapExceeded); len(capped) != 0 {
		t.Errorf("conditions = %+v, want no cap condition for a credited settlement", capped)
	}
	// the peer's pass graduates: the credit closes the campaign like a pass
	if !reflect.DeepEqual(outcome.Passed, []string{"n2"}) {
		t.Errorf("passed = %v, want the peer graduating beside the credit", outcome.Passed)
	}
	// no record is written for the credited member: its story is routing's,
	// and the successor phase's own records say what happens next
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == "n1" {
				t.Errorf("recorded %+v for the credited member, want its story untouched", record)
			}
		}
	}
	// no SNST relaunch either: the credit settles the very test a rerun would repeat
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want no relaunch over a credited settlement", launched)
	}
}

// a present-but-held peer — discovered in the phase's own shared role, held
// for a live-state reason (a lock, a drain) while its own evidence at THIS
// phase still shows an under-cap failure with a retry due — still owes the
// campaign; the group-owes check must ask the walk instead of guessing
// from whether discovery saw it, or settled passes graduate out from under
// their own unit
func TestJudgeGroupDefersGraduationForPeerHeldAtThisPhase(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "a", "b", "c")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-c", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		// c failed MNST under cap in the same run: a due retry, not an unrun
		// prerequisite
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "a", DatacenterNodeID: "d-a"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "b", DatacenterNodeID: "d-b"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "c", DatacenterNodeID: "d-c"}, Group: "dom1", Launchability: Resolving},
	}}
	selected := &SelectResult{
		Phase: "MNST",
		Withheld: []GroupReadiness{{
			Group: "dom1", Members: []string{"a", "b"}, EffectiveQuorum: 3,
			HoldReasons: map[string]string{"c": "temporarily unavailable"},
		}},
	}
	outcome, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if slices.Contains(outcome.Graduated, "a") || slices.Contains(outcome.Graduated, "b") {
		t.Errorf("graduated = %v, want a and b deferred: c (present, held) still owes MNST a due retry, per the walk", outcome.Graduated)
	}
}

// companion: an absent peer no role holds has vanished, as the gate reads
// it, even with a retry due at MNST: the run row alone never holds the
// group's graduation
func TestJudgeGroupVanishedPeerDoesNotDeferGraduation(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "a", "b")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-c", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		// c failed MNST under cap, then moved out of the role entirely —
		// absent from discovery, visible only through run history
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	cluster.seedParticipant("c", "dom1", time.Unix(10_000, 0))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "a", DatacenterNodeID: "d-a"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "b", DatacenterNodeID: "d-b"}, Group: "dom1", Launchability: Launchable},
	}}
	selected := &SelectResult{
		Phase: "MNST",
		Withheld: []GroupReadiness{{
			Group: "dom1", Members: []string{"a", "b"}, EffectiveQuorum: 3,
			HoldReasons: map[string]string{"c": "away from the phase's role"},
		}},
	}
	outcome, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !slices.Contains(outcome.Graduated, "a") || !slices.Contains(outcome.Graduated, "b") {
		t.Errorf("graduated = %v, want a and b graduating: c has vanished", outcome.Graduated)
	}
}

// old judgeGroup treated any held peer whose owed phase reached here as
// still owing, never asking whether the evidence there actually keeps a
// campaign open the way groupOwesPrerequisite already did: the two answers
// disagreed on a peer routed away with a settled, not due, verdict
func TestJudgeGroupHeldPeerRoutedExhaustionDoesNotDeferGraduation(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "a", "b")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		// c exhausted SNST's cap and routed to breakfix: settled, not due
		withTestStatus("st/snst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.seedParticipant("c", "dom1", time.Unix(10_000, 0))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "a", DatacenterNodeID: "d-a"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "b", DatacenterNodeID: "d-b"}, Group: "dom1", Launchability: Launchable},
	}}
	selected := &SelectResult{
		Phase: "SNST",
		Withheld: []GroupReadiness{{
			Group: "dom1", Members: []string{"a", "b"}, EffectiveQuorum: 3,
			HoldReasons: map[string]string{"c": "routed to breakfix"},
		}},
	}
	outcome, _, err := module.executeTestRounds(nil, tick, snst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !slices.Contains(outcome.Graduated, "a") || !slices.Contains(outcome.Graduated, "b") {
		t.Errorf("graduated = %v, want a and b graduating: c's routed exhaustion at SNST no longer keeps the campaign open", outcome.Graduated)
	}
}

// a held peer whose own walk has already carried it past this phase (and
// its prerequisite) does not defer graduation: its hold is none of this
// phase's business, whatever is holding it elsewhere
func TestJudgeGroupHeldPeerPastThisPhaseDoesNotDeferGraduation(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1")
	for _, host := range []string{"n1", "n2"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		// n2's own evidence already passed both SNST and MNST: the walk
		// owes it WLST, past MNST and its prerequisite SNST
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.seedParticipant("n2", "dom1", time.Unix(10_000, 0))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := &DiscoverResult{Phase: "MNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"}, Group: "dom1", Launchability: Launchable},
	}}
	selected := &SelectResult{
		Phase: "MNST",
		Withheld: []GroupReadiness{{
			Group: "dom1", Members: []string{"n1"}, EffectiveQuorum: 1,
			HoldReasons: map[string]string{"n2": "temporarily unavailable"},
		}},
	}
	outcome, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !slices.Contains(outcome.Graduated, "n1") {
		t.Errorf("graduated = %v, want n1's pass to graduate: n2's hold is not this phase's or its prerequisite's business, per the walk", outcome.Graduated)
	}
}

// owner rule: overdue is ignored, the group moves on. dom1={a,b,c} ran
// MNST: a and b passed, c failed under cap and is now overdue in breakfix.
// judgeGroup's held-peer check must not treat c as a hold either — an
// overdue participant never becomes a hold in the first place (accounting
// drops it), so a and b graduate without waiting on it
func TestJudgeGroupIgnoresOverdueParticipant(t *testing.T) {
	cluster := newFakeCluster().withRole("multinode", "a", "b").withRole("breakfix", "c")
	for _, host := range []string{"a", "b", "c"} {
		cluster.nodeIDs[host] = "d-" + host
		cluster.groups[host] = "dom1"
	}
	cluster.withTestStatus("st/mnst", "d-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-b", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-c", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(overdueGroupDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()
	testWf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.seedParticipant("a", "dom1", now.Add(-time.Minute))
		cluster.seedParticipant("b", "dom1", now.Add(-time.Minute))
		cluster.seedParticipant("c", "dom1", now.Add(-2*time.Hour))
		tick, tickErr := module.beginTick(ctx, spec, liveScope(t), false)
		if tickErr != nil {
			return tickErr
		}
		discovered, _, discErr := module.discoverAndClassify(ctx, tick, mnst)
		if discErr != nil {
			return discErr
		}
		selected, _, selErr := module.selectReady(ctx, tick, mnst, discovered)
		if selErr != nil {
			return selErr
		}
		for _, group := range selected.Withheld {
			if _, held := group.HoldReasons["c"]; held {
				t.Errorf("withheld = %+v, want c never held: overdue is ignored, not parked", selected.Withheld)
			}
		}
		outcome, _, execErr := module.executeTestRounds(ctx, tick, mnst, discovered, selected)
		if execErr != nil {
			return execErr
		}
		if !slices.Contains(outcome.Graduated, "a") || !slices.Contains(outcome.Graduated, "b") {
			t.Errorf("graduated = %v, want a and b graduating: c is overdue and ignored", outcome.Graduated)
		}
		return nil
	}
	env.RegisterWorkflow(testWf)
	env.ExecuteWorkflow(testWf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
}

// an unlaunchable member parked at the prerequisite is that phase's to
// review: this phase raises nothing for it
func TestJudgeUnlaunchablePassLeavesAnUpstreamParkToItsPhase(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1")
	discovered.Phase = "MNST"
	discovered.Nodes[0].Launchability = NonLaunchable
	_, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, &SelectResult{Phase: "MNST"})
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	for _, c := range conditionsByKind(conditions, conditionGroupNeedsReview) {
		if !c.Clearing() && slices.Contains(c.Hostnames, "n1") {
			t.Errorf("review = %+v, want MNST silent over n1's park at SNST", c)
		}
	}
}

// settlement and launch planning judge the state the gate judged: a member
// another phase dispatched this tick is coming, so this phase never launches
// on it
func TestExecuteTestRoundsNeverLaunchesOnAMemberDispatchedThisTick(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineTwoPhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Phase = "MNST"
	selected := engineSelect(1, "n1", "n2")
	selected.Phase = "MNST"
	tick := mustTick(t, module, spec)
	tick.noteLaunches([]string{"n2"})
	if _, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	launched := cluster.launched()
	if slices.Contains(launched, "n2") || !slices.Contains(launched, "n1") {
		t.Errorf("launched %v, want n1 alone: n2 already has its dispatch", launched)
	}
}

// a routed exhaustion is coming, so its group waits that tick: n2 and n3 do
// not launch around n1 while it leaves through the failure route
func TestExecuteTestRoundsRoutedExhaustionHoldsItsPeersLaunch(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineCreditDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2", "n3"), engineSelect(2, "n1", "n2", "n3"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if outcome.RoutedOut["n1"] != "breakfix" {
		t.Fatalf("routed = %v, want n1 routed to breakfix", outcome.RoutedOut)
	}
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want the group waiting on its routed member", launched)
	}
}

// a coming member holds its group's review: n1's unrouted exhaustion sends no
// review while n2's run here is in flight, and the standing one stays
func TestExecuteTestRoundsComingMemberHoldsTheParkReview(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1}).
		seedStanding(raiseCondition(conditionGroupNeedsReview, "MNST", "dom1", []string{"n1"}, "parked"))
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	selected := engineSelect(1, "n1", "n2")
	selected.Phase = "MNST"
	tick := mustTick(t, module, spec)
	discovered := engineDiscoveryFor("MNST", "n1", "n2")
	_, gate, err := module.selectReady(nil, tick, mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if review := conditionOf(gate, conditionGroupNeedsReview, "dom1"); review == nil || review.action != actionKeep {
		t.Fatalf("gate conditions = %+v, want n1's park review kept while n2 runs", gate)
	}
	_, conditions, err := module.executeTestRounds(nil, tick, mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	flushed, err := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: gate}, {Conditions: conditions}})
	if err != nil {
		t.Fatalf("flushNotifications: %v", err)
	}
	review := reviewCondition(mnst, "dom1", nil, "").key()
	if slices.Contains(flushed.Raised, review) || slices.Contains(flushed.Cleared, review) {
		t.Errorf("flushed = %+v, want the review held while n2 is coming: neither re-sent nor cleared", flushed)
	}
}

// gateConditionsAt is the readiness gate's word on a fresh tick over the same
// fakes, since the gate is where every group review is decided
func gateConditionsAt(t *testing.T, module *Module, spec *pipelineSpec, phase phaseSpec, discovered *DiscoverResult) []NotificationCondition {
	t.Helper()
	_, conditions, err := module.selectReady(nil, mustTick(t, module, spec), phase, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	return conditions
}

// recordedFor scopes the run's records to one node, so a peer's row can
// never satisfy the node's assertion
func recordedFor(cluster *fakeCluster, hostname string) []PlannedAction {
	out := make([]PlannedAction, 0)
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == hostname {
				out = append(out, record)
			}
		}
	}
	return out
}

// a drained member is settled by its evidence like any other: n1 passed
// SNST while another owner drains it, and its pass is recorded
func TestExecuteTestRoundsRecordsADrainedMembersPass(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscovery("n1", "n2")
	discovered.Nodes[0].Launchability = Resolving
	selected := &SelectResult{Phase: "SNST", Withheld: []GroupReadiness{
		{Group: "dom1", EffectiveQuorum: 2, Members: []string{"n2"}, Blockers: []string{"n1"}, HoldReasons: map[string]string{"n1": "drained"}},
	}}
	if _, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), snst, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if recordWith(recordedFor(cluster, "n1"), pipeline.NodeTransitionPhasePassed) == nil {
		t.Errorf("recorded = %+v, want n1's pass recorded while it is drained", recordedFor(cluster, "n1"))
	}
}

// a drained member exhausted with no failure route is parked like any
// other: its failure is recorded with the phase as its next step
func TestExecuteTestRoundsParksADrainedUnroutedExhaustion(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := engineDiscoveryFor("MNST", "n1", "n2")
	discovered.Nodes[0].Launchability = Resolving
	selected := &SelectResult{Phase: "MNST", Withheld: []GroupReadiness{
		{Group: "dom1", EffectiveQuorum: 2, Members: []string{"n2"}, Blockers: []string{"n1"}, HoldReasons: map[string]string{"n1": "drained"}},
	}}
	if _, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	park := recordWith(recordedFor(cluster, "n1"), pipeline.NodeTransitionPhaseFailed)
	if park == nil || park.NextPhase != "MNST" {
		t.Errorf("recorded = %+v, want n1's failure parked with MNST as its next step", recordedFor(cluster, "n1"))
	}
}

// peers passed on past a phase never rejoin its launch: in a shared role, n2
// and n3 passed MNST and run WLST, so n1's MNST retry launches neither
func TestExecuteTestRoundsPassedOnPeersNeverRejoinTheLaunch(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3").
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		cluster.groups[hostname] = "dom1"
	}
	for _, hostname := range []string{"n2", "n3"} {
		cluster.withTestStatus("st/mnst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withTestStatus("st/wlst", "d-"+hostname, nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	tick := mustTick(t, module, spec)
	discovered := engineDiscoveryFor("MNST", "n1", "n2", "n3")
	selected, _, err := module.selectReady(nil, tick, mnst, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if _, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	for _, call := range cluster.calls {
		launched, isLaunch := strings.CutPrefix(call, "launch:")
		nodes, _, _ := strings.Cut(launched, ":")
		if isLaunch && (slices.Contains(strings.Split(nodes, ","), "n2") || slices.Contains(strings.Split(nodes, ","), "n3")) {
			t.Errorf("calls = %v, want no MNST launch carrying n2 or n3 back", cluster.calls)
		}
	}
}

// a live tick over 555 ready domains of 18 nodes judges every group once, linear in members
func TestExecuteTestRoundsJudgesManyReadyGroups(t *testing.T) {
	const domains, perDomain = 555, 18
	cluster := newFakeCluster()
	want := make([]string, 0, domains*perDomain)
	for i := range domains * perDomain {
		host := fmt.Sprintf("node-%05d", i)
		cluster.withRole("screening", host)
		cluster.groups[host] = fmt.Sprintf("dom%03d", i/perDomain)
		cluster.nodeIDs[host] = "d-" + host
		want = append(want, host)
	}
	var result *PipelineRunResult
	inWorkflow(t, func(ctx workflow.Context) error {
		var err error
		result, err = runPipelineDict(New(cluster.deps()), ctx, engineRootDict(), liveScope(t), false)
		return err
	})
	if got := slices.Sorted(slices.Values(cluster.launched())); !slices.Equal(got, want) {
		t.Errorf("launched %d nodes, want all %d due nodes dispatched", len(got), len(want))
	}
	if len(result.Flush.Errors) != 0 {
		t.Errorf("flush errors = %v, want none", result.Flush.Errors)
	}
}
