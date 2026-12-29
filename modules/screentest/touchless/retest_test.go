// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// retestRound is one SNST tick's gate conditions; the effects it performed
// are the cluster fake's to answer
type retestRound struct {
	outcome *PhaseOutcome
	gate    []NotificationCondition
}

// runRetestRound seeds the cluster at the tick's own clock, then runs one
// SNST discover, gate and judge over it
func runRetestRound(t *testing.T, cluster *fakeCluster, dict map[string]any, seed func(now time.Time)) retestRound {
	t.Helper()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	snst, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	var round retestRound
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		seed(workflow.Now(ctx))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		discovered, _, err := module.discoverAndClassify(ctx, tick, snst)
		if err != nil {
			return err
		}
		selected, gate, err := module.selectReady(ctx, tick, snst, discovered)
		if err != nil {
			return err
		}
		outcome, _, err := module.executeTestRounds(ctx, tick, snst, discovered, selected)
		round = retestRound{outcome: outcome, gate: gate}
		return err
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	return round
}

// retestUnit seeds dom1 = n1..n4 in screening, all owing SNST; n1 and n4
// failed it and came back inside their wait
func retestUnit(cluster *fakeCluster, now time.Time) {
	cluster.withRole("screening", "n1", "n2", "n3", "n4")
	for _, hostname := range []string{"n1", "n2", "n3", "n4"} {
		cluster.groups[hostname] = "dom1"
	}
	failedAt := now.Add(-40 * time.Minute)
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n4", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: failedAt, NumberOfRuns: 2})
	cluster.seedParticipant("n4", "dom1", failedAt)
	cluster.remediationByHostname = map[string]remediationEvents{
		"n1": {EnteredAt: failedAt.Add(time.Minute), ExitedAt: now.Add(-10 * time.Minute)},
		"n4": {EnteredAt: failedAt.Add(time.Minute), ExitedAt: now.Add(-8 * time.Minute)},
	}
}

// retestUnitWithPeerInRepair is retestUnit with n4 still in breakfix inside its wait
func retestUnitWithPeerInRepair(cluster *fakeCluster, now time.Time) {
	retestUnit(cluster, now)
	cluster.roleMembers["screening"] = []string{"n1", "n2", "n3"}
	cluster.withRole("breakfix", "n4")
	cluster.remediationByHostname["n4"] = remediationEvents{EnteredAt: now.Add(-20 * time.Minute)}
}

// a returnee inside its wait reruns the whole unit's SNST: one reset over every
// member the unit still counts, both returnees included, and nothing routes,
// launches or graduates on the stale verdicts
func TestRetestReturneeResetsTheWholeUnit(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) { retestUnit(cluster, now) })
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1", "n2", "n3", "n4"}) {
		t.Fatalf("resets = %+v, want one SNST test reset over n1..n4", cluster.resetCalls)
	}
	if got := cluster.resetCalls[0]; got.Phase != pipeline.PhaseSNST || got.Test.name(got.Phase) != "st/snst" {
		t.Errorf("reset = %+v, want the SNST test named", got)
	}
	if len(cluster.moved) != 0 || len(round.outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the returnee left for the unit's rerun", cluster.moved, round.outcome.RoutedOut)
	}
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want the unit waiting on its reset", launched)
	}
	if len(round.outcome.Graduated) != 0 {
		t.Errorf("graduated = %v, want the peers' passes held for the rerun", round.outcome.Graduated)
	}
}

// whatever the reset does, the group's records already landed: a failing
// reset cannot drop the peers' records beside it
func TestRetestResetFailureLeavesTheGroupsRecords(t *testing.T) {
	cluster := newFakeCluster()
	cluster.resetErr = errBoom
	runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) { retestUnit(cluster, now) })
	passes := 0
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionPhasePassed {
			passes++
		}
	}
	if passes == 0 || len(cluster.resetCalls) != 1 {
		t.Errorf("passes recorded = %d resets attempted = %d, want the peers' passes landed and the reset tried once", passes, len(cluster.resetCalls))
	}
}

// a peer routed in the same tick defers the unit's reset to the next one, and
// its failure and routing records survive
func TestRetestResetWaitsForAPeerRoutedThisTick(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestUnit(cluster, now)
		cluster.withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: now.Add(-time.Minute), NumberOfRuns: 2, RunsByEvent: map[history.EventType]int{EventFailed: 2}})
	})
	if len(cluster.resetCalls) != 0 {
		t.Errorf("resets = %+v, want the reset deferred while n3 is routed", cluster.resetCalls)
	}
	if round.outcome.RoutedOut["n3"] != "breakfix" {
		t.Errorf("routed = %v, want n3 routed", round.outcome.RoutedOut)
	}
	var failed, routed bool
	for _, record := range cluster.recorded {
		failed = failed || (record.TransitionType == pipeline.NodeTransitionPhaseFailed && record.Nodes[0].Hostname == "n3")
		routed = routed || (record.TransitionType == pipeline.NodeTransitionRoutedToBreakfix && record.Nodes[0].Hostname == "n3")
	}
	if !failed || !routed {
		t.Errorf("recorded = %+v, want n3's FAILED and ROUTED records", cluster.recorded)
	}
}

// the returnee's pending state is owed at SNST alone: the same tick's MNST
// judgment, where the returnee is still a member, plans no reset of its own
func TestRetestResetsOnlyAtThePhaseTheReturneeOwes(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRetestDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		retestUnit(cluster, workflow.Now(ctx))
		for _, hostname := range []string{"n2", "n3"} {
			cluster.withTestStatus("st/mnst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		}
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		for _, name := range []pipeline.PhaseType{"SNST", "MNST"} {
			phase, err := spec.phaseByName(name)
			if err != nil {
				return err
			}
			discovered, _, err := module.discoverAndClassify(ctx, tick, phase)
			if err != nil {
				return err
			}
			selected, _, err := module.selectReady(ctx, tick, phase, discovered)
			if err != nil {
				return err
			}
			if _, _, err := module.executeTestRounds(ctx, tick, phase, discovered, selected); err != nil {
				return err
			}
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if len(cluster.resetCalls) != 1 || cluster.resetCalls[0].Phase != pipeline.PhaseSNST {
		t.Errorf("resets = %+v, want exactly one, for SNST", cluster.resetCalls)
	}
}

// a peer still in breakfix inside its wait holds the unit's reset, since the
// group is waiting on it
func TestRetestResetWaitsForAPeerInRepair(t *testing.T) {
	waiting := newFakeCluster()
	runRetestRound(t, waiting, engineRetestDict(), func(now time.Time) { retestUnitWithPeerInRepair(waiting, now) })
	if len(waiting.resetCalls) != 0 {
		t.Errorf("resets = %+v, want none while n4 is in repair inside its wait", waiting.resetCalls)
	}
}

// a mate that left the unit (here: written off as overdue) is no member of
// the reset, and no longer holds it
func TestRetestResetLeavesIgnoredMembersOut(t *testing.T) {
	cluster := newFakeCluster()
	runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestUnit(cluster, now)
		// n4 is back in breakfix and its repair outlived its wait
		cluster.roleMembers["screening"] = []string{"n1", "n2", "n3"}
		cluster.withRole("breakfix", "n4")
		cluster.remediationByHostname["n4"] = remediationEvents{EnteredAt: now.Add(-3 * time.Hour)}
		cluster.participation = nil
		cluster.seedParticipant("n4", "dom1", now.Add(-3*time.Hour))
	})
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1", "n2", "n3"}) {
		t.Errorf("resets = %+v, want one reset over the members the unit still counts", cluster.resetCalls)
	}
}

// the reset waits for a unit member running this phase, and the returnee is
// never routed on its stale exhaustion meanwhile; a peer already moved on and
// running a later phase is no part of the unit, so it never delays the reset
func TestRetestDefersWhileTheUnitRunsAndNeverReroutesTheReturnee(t *testing.T) {
	cases := map[string]struct {
		run        func(cluster *fakeCluster)
		wantResets int
	}{
		"a peer running this phase": {func(cluster *fakeCluster) {
			cluster.withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
		}, 0},
		"a moved-on peer running a later phase": {func(cluster *fakeCluster) {
			cluster.withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
		}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cluster := newFakeCluster()
			round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
				retestUnit(cluster, now)
				tc.run(cluster)
			})
			if len(cluster.resetCalls) != tc.wantResets {
				t.Errorf("resets = %+v, want %d", cluster.resetCalls, tc.wantResets)
			}
			if len(cluster.moved) != 0 || len(round.outcome.RoutedOut) != 0 {
				t.Errorf("moved = %+v routed = %v, want the returnee not rerouted on its stale exhaustion", cluster.moved, round.outcome.RoutedOut)
			}
		})
	}
}

// a unit with no returnee plans no reset, and a peer's own ordinary
// exhaustion still routes
func TestRetestWithoutAReturneeRoutesAsUsual(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestUnit(cluster, now)
		delete(cluster.remediationByHostname, "n1")
		delete(cluster.remediationByHostname, "n4")
	})
	if len(cluster.resetCalls) != 0 {
		t.Errorf("resets = %+v, want none without a returnee", cluster.resetCalls)
	}
	if round.outcome.RoutedOut["n1"] != "breakfix" {
		t.Errorf("routed = %v, want n1's plain exhaustion routed", round.outcome.RoutedOut)
	}
}

// a rack-grouped phase resets the rack alone: the other rack's members are
// not the returnee's unit
func TestRetestRackUnitResetsOnlyTheRack(t *testing.T) {
	cluster := newFakeCluster()
	dict := engineRetestDict()
	snst := dict["phases"].([]any)[0].(map[string]any)
	snst["grouping"] = map[string]any{"unit": "rack"}
	snst["launch"] = map[string]any{"unit": "rack"}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		now := workflow.Now(ctx)
		cluster.withRole("screening", "n1", "n2", "n5")
		for hostname, rack := range map[string]string{"n1": "r1", "n2": "r1", "n5": "r2"} {
			cluster.groups[hostname], cluster.racks[hostname] = "dom1", rack
		}
		cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: now.Add(-40 * time.Minute), NumberOfRuns: 2}).
			withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withTestStatus("st/snst", "d-n5", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: now.Add(-39 * time.Minute), ExitedAt: now.Add(-10 * time.Minute)}}
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		discovered, _, err := module.discoverAndClassify(ctx, tick, phase)
		if err != nil {
			return err
		}
		selected, _, err := module.selectReady(ctx, tick, phase, discovered)
		if err != nil {
			return err
		}
		_, _, err = module.executeTestRounds(ctx, tick, phase, discovered, selected)
		return err
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1", "n2"}) {
		t.Errorf("resets = %+v, want one reset over rack r1 alone", cluster.resetCalls)
	}
}

// a late return stays ignored as overdue under retest too: nothing resets or
// routes, and the return records once
func TestRetestLateReturnStaysOverdue(t *testing.T) {
	const late = "excluded: returned late, not taken back"
	cluster := newFakeCluster().withRole("screening", "n2").withRole("breakfix", "n1").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.groups["n1"], cluster.groups["n2"], cluster.nodeIDs["n2"] = "dom1", "dom1", "d-n2"
	runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		cluster.seedParticipant("n1", "dom1", now.Add(-3*time.Hour))
		cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: now.Add(-3*time.Hour + time.Minute), ExitedAt: now.Add(-time.Minute)}}
		cluster.roleMembers["breakfix"] = nil
		cluster.withRole("screening", "n1")
	})
	if len(cluster.resetCalls) != 0 || len(cluster.moved) != 0 {
		t.Errorf("resets = %+v moved = %+v, want a late return neither reset nor routed", cluster.resetCalls, cluster.moved)
	}
	returned := slices.DeleteFunc(slices.Clone(cluster.recorded), func(record PlannedAction) bool {
		return !slices.ContainsFunc(record.Nodes, func(node NodeRef) bool { return node.Hostname == "n1" })
	})
	if len(returned) != 1 || returned[0].Reason != late {
		t.Errorf("recorded %+v for n1, want one %q row", returned, late)
	}
}

// retestFailedUnit seeds n1 failing SNST again after its retest: it left
// breakfix at exit, the engine's reset followed, and the rerun failed
func retestFailedUnit(cluster *fakeCluster, now time.Time) {
	cluster.withRole("screening", "n1", "n2", "n3")
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.groups[hostname] = "dom1"
	}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: now.Add(-5 * time.Minute), NumberOfRuns: 2, RunsByEvent: map[history.EventType]int{EventFailed: 2}}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.remediationByHostname = map[string]remediationEvents{
		"n1": {EnteredAt: now.Add(-50 * time.Minute), ExitedAt: now.Add(-30 * time.Minute)},
	}
	cluster.retestMarks = map[string]time.Time{"d-n1": now.Add(-20 * time.Minute)}
	cluster.routedMarks = map[string]time.Time{"d-n1": now.Add(-55 * time.Minute)}
	cluster.seedParticipant("n1", "dom1", now.Add(-5*time.Minute))
}

// a node that fails its rerun after the engine's reset parks
// instead of going back to breakfix, its unit's launches wait, and the review
// says remediation did not fix it
func TestRetestFailedAgainParksTheMemberAndHoldsItsUnit(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) { retestFailedUnit(cluster, now) })
	if len(cluster.moved) != 0 || len(round.outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want the failed retest parked, not rerouted", cluster.moved, round.outcome.RoutedOut)
	}
	if len(cluster.resetCalls) != 0 {
		t.Errorf("resets = %+v, want no second reset for the same return", cluster.resetCalls)
	}
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want the unit's launches held", launched)
	}
	if !slices.Equal(round.outcome.Failed, []string{"n1"}) {
		t.Errorf("failed = %v, want n1's exhaustion recorded in place", round.outcome.Failed)
	}
	for _, record := range cluster.recorded {
		if record.TransitionType == pipeline.NodeTransitionRoutedToBreakfix {
			t.Errorf("recorded %+v, want no routing receipt for a parked member", record)
		}
	}
	review := reviewConditionFor(round.gate, "dom1")
	if review == nil || review.Clearing() || !slices.Equal(review.Hostnames, []string{"n1"}) ||
		!strings.Contains(review.Reason, "n1 failed its rerun at SNST after the reset at") {
		t.Errorf("gate conditions = %+v, want the review naming n1 and the failed remediation", round.gate)
	}
}

// a retest counts as failed only after a reset written after this return with no
// required pass since; a pass then a new failure in a relaunch routes as usual
func TestRetestFailedNeedsAResetAfterTheReturnAndNoPass(t *testing.T) {
	cases := map[string]func(cluster *fakeCluster, now time.Time){
		"no reset on record": func(cluster *fakeCluster, _ time.Time) {
			cluster.retestMarks = nil
		},
		"a reset from an earlier stint": func(cluster *fakeCluster, now time.Time) {
			cluster.retestMarks = map[string]time.Time{"d-n1": now.Add(-45 * time.Minute)}
		},
		"a required pass followed the reset": func(cluster *fakeCluster, now time.Time) {
			cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{
				LatestEvent: EventFailed, LastEventAt: now.Add(-5 * time.Minute), NumberOfRuns: 2,
				RunsByEvent: map[history.EventType]int{EventFailed: 1, EventPassed: 1},
			})
		},
		"its only trip came from another phase": func(cluster *fakeCluster, _ time.Time) {
			cluster.routedMarks = nil
		},
		"a routing newer than the exit": func(cluster *fakeCluster, now time.Time) {
			cluster.routedMarks = map[string]time.Time{"d-n1": now.Add(-10 * time.Minute)}
		},
		"the node never returned": func(cluster *fakeCluster, _ time.Time) {
			delete(cluster.remediationByHostname, "n1")
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cluster := newFakeCluster()
			round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
				retestFailedUnit(cluster, now)
				mutate(cluster, now)
			})
			if round.outcome.RoutedOut["n1"] != "breakfix" {
				t.Errorf("routed = %v, want n1 routed: this is no failed retest", round.outcome.RoutedOut)
			}
		})
	}
}

// the park's return time is the fold's own comparison, not a participation
// row: a member with no row still renders the real time
func TestRetestFailedSentenceNamesTheReturnWithoutAParticipationRow(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestFailedUnit(cluster, now)
		cluster.participation = nil
	})
	review := reviewConditionFor(round.gate, "dom1")
	if review == nil || strings.Contains(review.Reason, "0001-01-01") || !strings.Contains(review.Reason, "following its return at 20") {
		t.Errorf("gate conditions = %+v, want the review to name the real return time", round.gate)
	}
}

// n3 parked on a failed retest while n4 was in repair: n4 returns, the reset runs without n3, and once nothing is coming n3's review raises
func TestRetestResetLeavesAParkedPeerAndItsReviewThenRaises(t *testing.T) {
	failN3 := func(cluster *fakeCluster, now time.Time) {
		cluster.withTestStatus("st/snst", "d-n3", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: now.Add(-5 * time.Minute), NumberOfRuns: 2, RunsByEvent: map[history.EventType]int{EventFailed: 2}})
		cluster.remediationByHostname["n3"] = remediationEvents{EnteredAt: now.Add(-50 * time.Minute), ExitedAt: now.Add(-30 * time.Minute)}
		cluster.retestMarks = map[string]time.Time{"d-n3": now.Add(-20 * time.Minute)}
		cluster.routedMarks = map[string]time.Time{"d-n3": now.Add(-55 * time.Minute)}
	}
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestUnit(cluster, now)
		failN3(cluster, now)
	})
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1", "n2", "n4"}) {
		t.Fatalf("resets = %+v, want one reset over n1, n2 and n4 without the parked n3", cluster.resetCalls)
	}
	if len(cluster.moved) != 0 || len(round.outcome.RoutedOut) != 0 {
		t.Errorf("moved = %+v routed = %v, want n3's park untouched", cluster.moved, round.outcome.RoutedOut)
	}

	// the following tick: the reset unit passed and n4 is gone, so nothing is
	// coming and n3's review raises
	next := newFakeCluster()
	round = runRetestRound(t, next, engineRetestDict(), func(now time.Time) {
		next.withRole("screening", "n1", "n2", "n3")
		for _, hostname := range []string{"n1", "n2", "n3"} {
			next.groups[hostname] = "dom1"
		}
		next.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
		next.remediationByHostname = map[string]remediationEvents{}
		failN3(next, now)
	})
	review := reviewConditionFor(round.gate, "dom1")
	if review == nil || review.Clearing() || review.action == actionKeep || !slices.Equal(review.Hostnames, []string{"n3"}) {
		t.Errorf("gate conditions = %+v, want n3's park review raised once nothing is coming", round.gate)
	}
}

// a node-unit returnee that comes back unlaunchable still brings its unit
// back: the gate names its group though no member counts, and the one planner
// resets it
func TestRetestResetFollowsAReturneeThatComesBackUnlaunchable(t *testing.T) {
	for name, launchability := range map[string]Launchability{"non-launchable": NonLaunchable, "resolving": Resolving} {
		t.Run(name, func(t *testing.T) {
			cluster := newFakeCluster()
			dict := engineRetestDict()
			snst := dict["phases"].([]any)[0].(map[string]any)
			snst["grouping"] = map[string]any{"unit": "node"}
			snst["launch"] = map[string]any{"unit": "node"}
			snst["min_nodes"] = 1
			runRetestRound(t, cluster, dict, func(now time.Time) {
				retestUnit(cluster, now)
				delete(cluster.remediationByHostname, "n4")
				cluster.launchabilityByHost["n1"] = launchability
			})
			if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1"}) {
				t.Errorf("resets = %+v, want one node-unit reset over n1", cluster.resetCalls)
			}
		})
	}
}

// a group whose discovered members are all held by others still gets its
// reset, once
func TestRetestResetRunsOnceForAGroupHeldByOthers(t *testing.T) {
	cluster := newFakeCluster()
	runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestUnit(cluster, now)
		for _, hostname := range []string{"n1", "n2", "n3"} {
			cluster.launchabilityByHost[hostname] = Resolving
		}
	})
	if len(cluster.resetCalls) != 1 {
		t.Errorf("resets = %+v, want exactly one for the group", cluster.resetCalls)
	}
}

// a member parks when its trip out of this phase precedes its return and the
// newest reset follows it, however old the trip: only the newest reset is read
func TestRetestFailedParksOnAnOlderTripBehindTheNewestReset(t *testing.T) {
	cluster := newFakeCluster()
	round := runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) {
		retestFailedUnit(cluster, now)
		cluster.routedMarks = map[string]time.Time{"d-n1": now.Add(-2 * time.Hour)}
		cluster.remediationByHostname["n1"] = remediationEvents{EnteredAt: now.Add(-115 * time.Minute), ExitedAt: now.Add(-90 * time.Minute)}
	})
	if len(round.outcome.RoutedOut) != 0 || len(cluster.moved) != 0 {
		t.Errorf("routed = %v moved = %+v, want n1 parked", round.outcome.RoutedOut, cluster.moved)
	}
}

// a node-grouped phase may retest: the reset unit is the returnee alone, and
// its peers in the later domain-grouped phase hold for it rather than launch
func TestRetestNodeUnitResetsTheReturneeAlone(t *testing.T) {
	cluster := newFakeCluster()
	dict := engineRetestDict()
	snst := dict["phases"].([]any)[0].(map[string]any)
	snst["grouping"] = map[string]any{"unit": "node"}
	snst["launch"] = map[string]any{"unit": "node"}
	snst["min_nodes"] = 1
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		retestUnit(cluster, workflow.Now(ctx))
		delete(cluster.remediationByHostname, "n4")
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		for _, name := range []pipeline.PhaseType{"SNST", "MNST"} {
			phase, err := spec.phaseByName(name)
			if err != nil {
				return err
			}
			discovered, _, err := module.discoverAndClassify(ctx, tick, phase)
			if err != nil {
				return err
			}
			selected, _, err := module.selectReady(ctx, tick, phase, discovered)
			if err != nil {
				return err
			}
			if _, _, err := module.executeTestRounds(ctx, tick, phase, discovered, selected); err != nil {
				return err
			}
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if len(cluster.resetCalls) != 1 || !slices.Equal(hostnamesOf(cluster.resetCalls[0].Nodes), []string{"n1"}) || cluster.resetCalls[0].DomainName != "dom1" {
		t.Errorf("resets = %+v, want one node-unit reset over n1 alone", cluster.resetCalls)
	}
	if launched := cluster.launched(); len(launched) != 0 {
		t.Errorf("launched = %v, want the peers held at MNST for the returnee", launched)
	}
}

// a member parked as retest_failed at SNST reads parked, not coming, from the
// domain-grouped MNST judged after it: the walk path feeds the same facts
func TestRetestFailedParkShowsUpstreamAtALaterPhase(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRetestDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mnst, err := spec.phaseByName("MNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	var verdict memberVerdict
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		retestFailedUnit(cluster, workflow.Now(ctx))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		discovered, _, err := module.discoverAndClassify(ctx, tick, mnst)
		if err != nil {
			return err
		}
		members, err := module.members(ctx, tick, mnst, discovered)
		if err != nil {
			return err
		}
		verdict, err = members.verdict(spec, "n1")
		return err
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if verdict.State != stateParked || verdict.Parked != parkedRetestFailed || verdict.Owed != pipeline.PhaseSNST {
		t.Errorf("verdict at MNST = %+v, want parked retest_failed owing SNST", verdict)
	}
	if verdict.parkedHere(mnst) {
		t.Errorf("verdict = %+v, want the park raised at SNST alone", verdict)
	}
}

// the retest marks read is memoized per phase and node: one activity read serves
// every judgment of the tick
func TestRetestMarksReadOncePerTick(t *testing.T) {
	cluster := newFakeCluster()
	runRetestRound(t, cluster, engineRetestDict(), func(now time.Time) { retestFailedUnit(cluster, now) })
	reads := 0
	for _, read := range cluster.retestMarkReads {
		if read.Phase == pipeline.PhaseSNST {
			reads++
		}
	}
	if reads != 1 {
		t.Errorf("retest marks reads = %+v, want one SNST read for the tick", cluster.retestMarkReads)
	}
}

// a failed retest-marks read fails the tick rather than judging without them
func TestRetestMarksReadErrorFailsTheTick(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	var tickErr error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		retestUnit(cluster, workflow.Now(ctx))
		cluster.retestMarksErr = errBoom
		_, tickErr = runPipelineDict(module, ctx, engineRetestDict(), liveScope(t), false)
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow: %v", err)
	}
	if !errors.Is(tickErr, errBoom) || len(cluster.resetCalls) != 0 {
		t.Errorf("error = %v resets = %+v, want the tick failed on the retest marks read with nothing reset", tickErr, cluster.resetCalls)
	}
}

// a node routed under credit is not a retest candidate and its retest marks are never
// read
func TestRetestFactsStayOutOfCreditPipelines(t *testing.T) {
	cluster := newFakeCluster()
	runRetestRound(t, cluster, engineCreditDict(), func(now time.Time) { retestFailedUnit(cluster, now) })
	if len(cluster.retestMarkReads) != 0 || len(cluster.resetCalls) != 0 {
		t.Errorf("retest marks reads = %+v resets = %+v, want credit untouched by the retest facts", cluster.retestMarkReads, cluster.resetCalls)
	}
}
