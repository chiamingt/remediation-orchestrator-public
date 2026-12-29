// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the launch planner: cohort formation, per-test targeting,
// floors, parks, and receipts
package touchless

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

func launchPhase() phaseSpec {
	return phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, MinNodes: 2, MaxTestRuns: 3, LaunchMode: pipeline.LaunchModeAllOrNothing}
}

func launchMembers() []NodeRef {
	return []NodeRef{
		{Hostname: "n1", DatacenterNodeID: "d1", Domain: "dom1"},
		{Hostname: "n2", DatacenterNodeID: "d2", Domain: "dom1"},
	}
}

// a read of the phase's required test; per-node statuses supplied by the caller
func launchRead(statuses map[string]nodeTestStatus) testRead {
	return testRead{Test: suite{ScriptName: "st", WorkflowName: "mnst"}, Statuses: statuses}
}

// a read of an advisory test; per-node statuses supplied by the caller
func advisoryLaunchRead(statuses map[string]nodeTestStatus) testRead {
	return testRead{Test: suite{ScriptName: "st", WorkflowName: "mnst_advisory", AdvisoryOnFailure: true}, Statuses: statuses}
}

// mustSnapshots folds a read into the snapshots planPhaseLaunches takes,
// the same fold production runs before every call to it
func mustSnapshots(t *testing.T, phase phaseSpec, members []NodeRef, read testRead) []nodePhaseSnapshot {
	t.Helper()
	snapshots, err := planPhaseEvidence(phase, members, read, nil, failureRoute{}, nil)
	if err != nil {
		t.Fatalf("planPhaseEvidence: %v", err)
	}
	return snapshots
}

func launchesIn(actions []PlannedAction) []PlannedAction {
	launches := make([]PlannedAction, 0, len(actions))
	for _, action := range actions {
		if action.Kind == ActionLaunch {
			launches = append(launches, action)
		}
	}
	return launches
}

// composedLaunchPlan recombines the planner's split return for assertions
// that read one whole plan
func composedLaunchPlan(t *testing.T, phase phaseSpec, group string, members []NodeRef, read testRead, quorum int) []PlannedAction {
	t.Helper()
	_, routed := phase.OnFailEdges[string(groupingUnitNode)]
	observations, launches, err := planPhaseLaunches(phase, group, mustSnapshots(t, phase, members, read), read, quorum, evidenceVerdicts(t, phase, failureRoute{routed: routed}, mustSnapshots(t, phase, members, read), nil))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	return append(observations, launches...)
}

func TestPlanPhaseLaunchesRelaunchesTheWholeCohort(t *testing.T) {
	wantInvocations := []specInvocation{
		{
			TestEntryPoint: v3.TestEntryPoint{Reference: "bandwidth:smoke", TestType: "PERFORMANCE"},
			Criteria: []v3.Criterion{{
				CriterionID: "bandwidth-floor",
				MetricName:  "bandwidth",
				Operation:   v3.OperationGE,
				Limit:       600.0,
				Level:       v3.LevelBlocking,
				Source:      "pipeline-policy",
				Version:     "1",
			}},
		},
		{
			TestEntryPoint: v3.TestEntryPoint{Reference: "latency:full", TestType: "PERFORMANCE"},
			Criteria: []v3.Criterion{{
				CriterionID: "latency-ceiling",
				MetricName:  "latency",
				Operation:   v3.OperationLE,
				Limit:       20.0,
				Level:       v3.LevelWarning,
				Source:      "pipeline-policy",
				Version:     "2",
			}},
		},
	}
	// n1 failed with attempts left; n2 already passed — the passed peer
	// rejoins, because a multi-node test certifies the set
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 1},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	read.Test.Invocations = wantInvocations
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	launches := launchesIn(actions)
	if len(launches) != 1 {
		t.Fatalf("launches = %+v, want one launch of the phase's test", launches)
	}
	launch := launches[0]
	if len(launch.Nodes) != 2 || launch.TestWorkflowName != "mnst" {
		t.Errorf("launch = %+v, want both members on the required test", launch)
	}
	if launch.MinLaunchable != 2 {
		t.Errorf("floor = %d, want the whole cohort under all_or_nothing", launch.MinLaunchable)
	}
	if !reflect.DeepEqual(launch.Invocations, wantInvocations) {
		t.Errorf("invocations = %+v, want %+v", launch.Invocations, wantInvocations)
	}
}

func TestDispatchSuiteIdentitySurvivesBothLaunchPlanners(t *testing.T) {
	for _, dispatch := range []bool{false, true} {
		t.Run(fmt.Sprintf("dispatch=%t", dispatch), func(t *testing.T) {
			test := suite{ScriptName: "dispatch.star", WorkflowName: "dispatch", Tags: []string{"diagnostic"}}
			if dispatch {
				test.Invocations = []specInvocation{{}}
			}
			phase := launchPhase()
			phase.Suite = test
			launches := launchesIn(composedLaunchPlan(t, phase, "dom1", launchMembers(), testRead{Test: test}, 2))
			batch, err := planDispatch(phase, []string{"dom1"}, []string{"dom1"}, map[string]*dueLaunches{
				"dom1": {cohort: launchMembers()},
			}, 0)
			if err != nil {
				t.Fatalf("planDispatch: %v", err)
			}
			for name, planned := range map[string][]PlannedAction{"phase": launches, "group": batch.actions} {
				if len(planned) != 1 {
					t.Fatalf("%s actions = %+v, want one launch", name, planned)
				}
				action := planned[0]
				if !slices.Equal(action.RunTags, []string{"mnst", "dom1", "diagnostic"}) || action.Phase != phase.Name || !reflect.DeepEqual(action.Invocations, test.Invocations) {
					t.Errorf("%s action = %+v, want phase and invocations preserved without extra tags", name, action)
				}
			}
			if !slices.Equal(test.Tags, []string{"diagnostic"}) {
				t.Errorf("planning mutated spec tags: %v", test.Tags)
			}
		})
	}
}

func TestPlanPhaseLaunchesAdvisoryOnlyPhaseRunsItsAdvisoryTest(t *testing.T) {
	phase := launchPhase()
	read := testRead{Test: suite{ScriptName: "st", WorkflowName: "beta_advisory", AdvisoryOnFailure: true}}
	actions := composedLaunchPlan(t, phase, "dom1", launchMembers(), read, 2)
	launches := launchesIn(actions)
	if len(launches) != 1 || launches[0].TestWorkflowName != "beta_advisory" {
		t.Errorf("launches = %+v, want the unrun advisory test: an advisory-only phase advances on completion, never vacuously", launches)
	}
}

func TestPlanPhaseLaunchesAdvisoryTestNeverRelaunches(t *testing.T) {
	// an advisory test with any recorded outcome is settled — advisory tests run once
	read := advisoryLaunchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	if launches := launchesIn(actions); len(launches) != 0 {
		t.Errorf("the failed advisory test relaunched: %+v", launches)
	}
}

func TestPlanPhaseLaunchesParksCanceledAndThinsTheCohort(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventCanceled, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	park := recordWith(actions, pipeline.NodeTransitionPhaseCanceled)
	if park == nil || len(park.Nodes) != 1 || park.Nodes[0].Hostname != "n1" {
		t.Fatalf("actions = %+v, want n1's park recorded", actions)
	}
	// next step stays the phase, as an unrouted exhaustion's does, so the
	// parked node stays visible there
	if park.PhaseStatus != pipeline.PhaseStatusCanceled || park.NextPhase != "MNST" {
		t.Errorf("park = %+v, want CANCELED with the phase as next step", park)
	}
	// the park thinned the cohort below quorum: nothing launches
	if launches := launchesIn(actions); len(launches) != 0 {
		t.Errorf("launches = %+v, want none below quorum", launches)
	}
}

func TestPlanPhaseLaunchesWaitsOnRunningMembers(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventRunning, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	if launches := launchesIn(actions); len(launches) != 0 {
		t.Errorf("launches = %+v, want none: the group is mid-test", launches)
	}
	// the observation still lands: n2's failure is written as it happened,
	// whatever its group mate is doing
	if record := recordWith(actions, pipeline.NodeTransitionPhaseFailed); record == nil || record.Nodes[0].Hostname != "n2" {
		t.Errorf("actions = %+v, want n2's under-cap failure recorded", actions)
	}
}

func TestPlanPhaseLaunchesFloorUnderAvailableMode(t *testing.T) {
	phase := launchPhase()
	phase.LaunchMode = pipeline.LaunchModeAvailable
	read := launchRead(nil)
	actions := composedLaunchPlan(t, phase, "dom1", launchMembers(), read, 2)
	launches := launchesIn(actions)
	if len(launches) != 1 {
		t.Fatalf("launches = %+v, want the never-run test dispatched", launches)
	}
	for _, launch := range launches {
		if launch.MinLaunchable != 1 {
			t.Errorf("floor = %d, want one under available: quorum is judged at the gate", launch.MinLaunchable)
		}
	}
}

func TestPlanLaunchReceipts(t *testing.T) {
	action := newLaunchAction("MNST", groupingUnitNode, launchMembers(), "st", "mnst", "dom1", 2, 0, nil, nil, nil)

	started, err := planLaunchReceipts([]launchReport{{
		Action:  action,
		Outcome: LaunchOutcome{WorkflowID: "wf-1", Launched: []string{"n1", "n2"}},
	}})
	if err != nil {
		t.Fatalf("planLaunchReceipts: %v", err)
	}
	if len(started) != 1 || started[0].TransitionType != pipeline.NodeTransitionPhaseStarted {
		t.Fatalf("receipts = %+v, want one PHASE_STARTED", started)
	}
	if started[0].PhaseStatus != pipeline.PhaseStatusInProgress || started[0].NextPhase != "MNST" || len(started[0].Nodes) != 2 {
		t.Errorf("receipt = %+v, want the launched subset in progress at the phase", started[0])
	}

	// a partial gate acceptance launched one node: only it gets the receipt
	partial, err := planLaunchReceipts([]launchReport{{
		Action:  action,
		Outcome: LaunchOutcome{WorkflowID: "wf-2", Launched: []string{"n2"}},
	}})
	if err != nil {
		t.Fatalf("planLaunchReceipts: %v", err)
	}
	if len(partial) != 1 || len(partial[0].Nodes) != 1 || partial[0].Nodes[0].Hostname != "n2" {
		t.Errorf("receipts = %+v, want only the launched node marked started", partial)
	}

	refused, err := planLaunchReceipts([]launchReport{{
		Action:  action,
		Outcome: LaunchOutcome{IsRefused: true, Blocked: []string{"n2"}, Reason: "1 of 2 nodes are not launchable (n2)"},
	}})
	if err != nil {
		t.Fatalf("planLaunchReceipts: %v", err)
	}
	if len(refused) != 1 || refused[0].TransitionType != pipeline.NodeTransitionPhaseSkipped {
		t.Fatalf("receipts = %+v, want one PHASE_SKIPPED", refused)
	}
	// only the blocked node: n1's standing story is untouched by a refusal
	// that was not about it
	if len(refused[0].Nodes) != 1 || refused[0].Nodes[0].Hostname != "n2" || !strings.Contains(refused[0].Reason, "n2") {
		t.Errorf("receipt = %+v, want only the blocked node marked skipped", refused[0])
	}

	if _, blockedErr := planLaunchReceipts([]launchReport{{
		Action:  action,
		Outcome: LaunchOutcome{IsRefused: true, Reason: "no blocked list"},
	}}); blockedErr == nil {
		t.Error("a refusal naming no blocked nodes was receipted")
	}

	failed, err := planLaunchReceipts([]launchReport{{Action: action, Failure: errBoom}})
	if err != nil {
		t.Fatalf("planLaunchReceipts: %v", err)
	}
	if len(failed) != 1 || failed[0].TransitionType != pipeline.NodeTransitionPhaseErrored || failed[0].PhaseStatus != pipeline.PhaseStatusErrored {
		t.Errorf("failure receipt = %+v, want PHASE_ERRORED", failed)
	}
}

// a retry states its budget position, an accompanying pass names whose rerun it rides, a first launch stays plain
func TestPlanPhaseLaunchesStatesLaunchReasons(t *testing.T) {
	members := []NodeRef{
		{Hostname: "n1", DatacenterNodeID: "d1", Domain: "dom1"},
		{Hostname: "n2", DatacenterNodeID: "d2", Domain: "dom1"},
		{Hostname: "n3", DatacenterNodeID: "d3", Domain: "dom1"},
	}
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 1, RunsByEvent: map[history.EventType]int{EventFailed: 1}},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", members, read, 2)
	launches := launchesIn(actions)
	if len(launches) == 0 {
		t.Fatal("no launches planned for a cohort with due work")
	}
	want := map[string]string{
		"n1": "attempt 2 of 3",
		"n2": "accompanying the group's rerun for n1, n3",
	}
	if !reflect.DeepEqual(launches[0].LaunchReasons, want) {
		t.Errorf("LaunchReasons = %+v, want %+v with the first launch unannotated", launches[0].LaunchReasons, want)
	}
}

// a large due set summarizes: the receipt is a log line, never a host dump
func TestPlanPhaseLaunchesSummarizesLargeDueSets(t *testing.T) {
	members := make([]NodeRef, 0, 5)
	required := map[string]nodeTestStatus{}
	for _, hostname := range []string{"n1", "n2", "n3", "n4"} {
		members = append(members, NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: "dom1"})
		required["d-"+hostname] = nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1, RunsByEvent: map[history.EventType]int{EventFailed: 1}}
	}
	members = append(members, NodeRef{Hostname: "n5", DatacenterNodeID: "d-n5", Domain: "dom1"})
	required["d-n5"] = nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}
	actions := composedLaunchPlan(t, launchPhase(), "dom1", members, launchRead(required), 2)
	launches := launchesIn(actions)
	if len(launches) == 0 {
		t.Fatal("no launches planned for a cohort with due work")
	}
	if got := launches[0].LaunchReasons["n5"]; got != "accompanying the group's rerun for 4 retrying members" {
		t.Errorf("accompanying reason = %q, want the summarized due set", got)
	}
}

// one receipt per stated reason: the launched subset splits by annotation so
// each PHASE_STARTED row tells one member class's story
func TestPlanLaunchReceiptsSplitByLaunchReason(t *testing.T) {
	members := []NodeRef{
		{Hostname: "n1", DatacenterNodeID: "d1", Domain: "dom1"},
		{Hostname: "n2", DatacenterNodeID: "d2", Domain: "dom1"},
		{Hostname: "n3", DatacenterNodeID: "d3", Domain: "dom1"},
	}
	action := newLaunchAction("MNST", groupingUnitNode, members, "st", "mnst", "dom1", 2, 0, map[string]string{
		"n1": "attempt 2 of 3",
		"n2": "accompanying the group's rerun for n1, n3",
	}, nil, nil)
	receipts, err := planLaunchReceipts([]launchReport{{
		Action:  action,
		Outcome: LaunchOutcome{WorkflowID: "wf-1", Launched: []string{"n1", "n2", "n3"}},
	}})
	if err != nil {
		t.Fatalf("planLaunchReceipts: %v", err)
	}
	got := map[string][]string{}
	for _, receipt := range receipts {
		if receipt.TransitionType != pipeline.NodeTransitionPhaseStarted || receipt.NextPhase != "MNST" {
			t.Fatalf("receipt = %+v, want PHASE_STARTED with next step at the phase", receipt)
		}
		for _, node := range receipt.Nodes {
			got[receipt.Reason] = append(got[receipt.Reason], node.Hostname)
		}
	}
	want := map[string][]string{
		"started MNST":                 {"n3"},
		"started MNST; attempt 2 of 3": {"n1"},
		"started MNST; accompanying the group's rerun for n1, n3": {"n2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("receipts by reason = %+v, want %+v", got, want)
	}
}

// planPhaseLaunches maps decideDisposition's verdicts, and nothing but this
// test ties the mapping's totality to the disposition vocabulary
func TestLaunchAndDispositionSwitchesAgree(t *testing.T) {
	for _, event := range allKnownEvents {
		for _, runs := range []int{0, 1, 3} {
			if event == EventNone && runs > 0 {
				continue
			}
			verdictAtZero := runs == 0 && (event == EventPassed || event == EventFailed || event == EventCanceled)
			if verdictAtZero {
				continue
			}
			read := launchRead(map[string]nodeTestStatus{
				"d1": {LatestEvent: event, NumberOfRuns: runs},
				"d2": {LatestEvent: event, NumberOfRuns: runs},
			})
			if event == EventNone {
				read = launchRead(nil)
			}
			if _, _, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 2, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), nil)); err != nil {
				t.Errorf("event %q (runs=%d): the launch planner refused a legal snapshot: %v", event, runs, err)
			}
		}
	}
}

func TestPlanLaunchReceiptsRefusesUnreadableOutcomes(t *testing.T) {
	action := newLaunchAction("MNST", groupingUnitNode, launchMembers(), "st", "mnst", "dom1", 2, 0, nil, nil, nil)
	if _, err := planLaunchReceipts([]launchReport{{Action: action, Outcome: LaunchOutcome{}}}); err == nil {
		t.Error("an outcome with neither refusal nor launches was receipted")
	}
	if _, err := planLaunchReceipts([]launchReport{{Action: action, Outcome: LaunchOutcome{Launched: []string{"stranger"}}}}); err == nil {
		t.Error("a launch naming hostnames outside its action was receipted")
	}
}

// the other cancellation shape: a hard-killed run recorded nothing, reads
// back as UNKNOWN with counted runs, and retries like any blocking evidence
// — no park, no condition
func TestPlanPhaseLaunchesHardCanceledRunTravelsTheBlockingPath(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventUnknown, NumberOfRuns: 1},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	if park := recordWith(actions, pipeline.NodeTransitionPhaseCanceled); park != nil {
		t.Errorf("park = %+v, want none: UNKNOWN is retryable evidence, not a recorded cancel", park)
	}
	launches := launchesIn(actions)
	if len(launches) != 1 || len(launches[0].Nodes) != 2 {
		t.Errorf("launches = %+v, want the whole cohort retrying the vanished run", launches)
	}
}

func TestPlanPhaseLaunchesWritesUnderCapFailures(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 1},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	record := recordWith(actions, pipeline.NodeTransitionPhaseFailed)
	if record == nil || len(record.Nodes) != 1 || record.Nodes[0].Hostname != "n1" {
		t.Fatalf("actions = %+v, want n1's under-cap failure written as observed", actions)
	}
	// byte-stable with the at-cap record, so the store and delta rule collapse
	if record.Reason != "failed MNST" {
		t.Errorf("reason = %q, want the single-sourced failure reason", record.Reason)
	}
	// an UNKNOWN under cap writes nothing: incomplete evidence is not a failure
	read = launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventUnknown, NumberOfRuns: 1},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	actions = composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 2)
	if record := recordWith(actions, pipeline.NodeTransitionPhaseFailed); record != nil {
		t.Errorf("record = %+v, want none for incomplete evidence", record)
	}
}

func TestPlanLaunchSets(t *testing.T) {
	candidates := []string{"dom3", "dom1", "dom2", "dom4"}

	pairs, waiting, err := planLaunchSets(candidates, 2, 1)
	if err != nil || len(pairs) != 2 || len(waiting) != 0 {
		t.Fatalf("round 1 = (%v, %v, %v), want two pairs, nobody waiting", pairs, waiting, err)
	}
	// determinism per round: replay reproduces the schedule
	again, _, _ := planLaunchSets(candidates, 2, 1)
	if !reflect.DeepEqual(pairs, again) {
		t.Errorf("round 1 twice = %v then %v, want identical", pairs, again)
	}
	// rotation across rounds: at least one partnering changes
	next, _, _ := planLaunchSets(candidates, 2, 2)
	if reflect.DeepEqual(pairs, next) {
		t.Errorf("rounds 1 and 2 both paired %v; partners must rotate", pairs)
	}

	// odd count: someone waits every round, and the wait rotates through
	// every group — the blank pad is the fixed entry, so not even the group
	// that sorts first is exempt
	waiters := map[string]bool{}
	for round := int64(1); round <= 3; round++ {
		p, w, roundErr := planLaunchSets([]string{"dom1", "dom2", "dom3"}, 2, round)
		if roundErr != nil || len(p) != 1 || len(w) != 1 {
			t.Fatalf("round %d = (%v, %v, %v), want one pair and one waiter", round, p, w, roundErr)
		}
		waiters[w[0]] = true
	}
	if len(waiters) != 3 {
		t.Errorf("waiters over rounds 1-3 = %v, want every group to take a wait", waiters)
	}

	pairs, waiting, err = planLaunchSets([]string{"dom1"}, 2, 7)
	if err != nil || len(pairs) != 0 || len(waiting) != 1 {
		t.Errorf("lone candidate = (%v, %v, %v), want it waiting, never launching alone", pairs, waiting, err)
	}

	if _, _, err := planLaunchSets([]string{"dom1", "dom1"}, 2, 1); err == nil {
		t.Error("a duplicate candidate was paired")
	}
	if _, _, err := planLaunchSets([]string{""}, 2, 1); err == nil {
		t.Error("an empty group label was paired")
	}
	if _, _, err := planLaunchSets([]string{"dom1", "dom2"}, 2, -1); err == nil {
		t.Error("a negative round was accepted")
	}
}

// pins the uniform schedule: round zero is the same circle as every other
// round, at shift zero — no adjacent-pairing special case
func TestPlanLaunchSetsRoundZeroIsShiftZero(t *testing.T) {
	pairs, waiting, err := planLaunchSets([]string{"d3", "d1", "d4", "d2", "d5"}, 2, 0)
	if err != nil {
		t.Fatalf("planLaunchSets: %v", err)
	}
	want := [][]string{{"d1", "d4"}, {"d2", "d3"}}
	if !reflect.DeepEqual(pairs, want) || !reflect.DeepEqual(waiting, []string{"d5"}) {
		t.Errorf("round 0 = %v waiting %v, want %v waiting [d5]", pairs, waiting, want)
	}
}

func TestPlanLaunchSetsNoCandidates(t *testing.T) {
	// round > 0 exercises the rotation path, which must not slice empty seats
	pairs, waiting, err := planLaunchSets(nil, 2, 7)
	if err != nil || len(pairs) != 0 || len(waiting) != 0 {
		t.Errorf("no candidates = (%v, %v, %v), want empty and error-free", pairs, waiting, err)
	}
}

// beyond pairs: sets of N form, partners rotate across rounds, and a leftover
// that cannot fill a set waits, rotating through every group
func TestPlanLaunchSetsCombinesMoreThanTwo(t *testing.T) {
	var candidates []string
	for i := 1; i <= 11; i++ {
		candidates = append(candidates, fmt.Sprintf("d%02d", i))
	}
	waiters := map[string]bool{}
	partnerings := map[string]bool{}
	for round := int64(0); round < 11; round++ {
		sets, waiting, err := planLaunchSets(candidates, 4, round)
		if err != nil || len(sets) != 2 || len(waiting) != 3 {
			t.Fatalf("round %d = (%v, %v, %v), want two sets of four and three waiting", round, sets, waiting, err)
		}
		seen := map[string]bool{}
		placed := slices.Clone(waiting)
		for _, set := range sets {
			if len(set) != 4 {
				t.Fatalf("round %d set = %v, want four groups", round, set)
			}
			placed = append(placed, set...)
			partnerings[strings.Join(set, ",")] = true
		}
		for _, group := range placed {
			if seen[group] {
				t.Fatalf("round %d placed %s twice in %v waiting %v", round, group, sets, waiting)
			}
			seen[group] = true
		}
		if len(seen) != len(candidates) {
			t.Fatalf("round %d placed %d of %d groups", round, len(seen), len(candidates))
		}
		for _, group := range waiting {
			waiters[group] = true
		}
	}
	if len(waiters) != len(candidates) {
		t.Errorf("waiters over a full cycle = %v, want every group to take a wait", waiters)
	}
	if len(partnerings) < 4 {
		t.Errorf("distinct sets over a full cycle = %d, want partners to rotate", len(partnerings))
	}

	sets, waiting, err := planLaunchSets([]string{"d1", "d2", "d3"}, 4, 5)
	if err != nil || len(sets) != 0 || !slices.Equal(waiting, []string{"d1", "d2", "d3"}) {
		t.Errorf("fewer than one set = (%v, %v, %v), want all waiting, never launching short", sets, waiting, err)
	}
}

// an unrouted exhausted member holds its whole group: the spec's missing
// on_fail entry is a choice to hold, so a quorum-meeting remainder must not
// relaunch around it
func TestPlanPhaseLaunchesUnroutedExhaustionHoldsTheGroup(t *testing.T) {
	// quorum 1 would let n2's due retry launch; the hold is what stops it
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 3},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 1)
	if launches := launchesIn(actions); len(launches) != 0 {
		t.Errorf("launches = %+v, want none while the group holds", launches)
	}
	// a hold gates launches, never observation: n2's under-cap failure is
	// still written as it happened
	if record := recordWith(actions, pipeline.NodeTransitionPhaseFailed); record == nil || record.Nodes[0].Hostname != "n2" {
		t.Errorf("actions = %+v, want n2's under-cap failure recorded despite the hold", actions)
	}
}

// settled passes beside the parked member do not lift its hold: a pass
// defers rather than graduate past unreviewed evidence
func TestPlanPhaseLaunchesUnroutedExhaustionHoldsSettledPeers(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 3},
		"d2": {LatestEvent: EventPassed, NumberOfRuns: 1},
	})
	if launches := launchesIn(composedLaunchPlan(t, launchPhase(), "dom1", launchMembers(), read, 1)); len(launches) != 0 {
		t.Fatalf("launches = %+v, want the cohort still held for review", launches)
	}
}

// a routed exhaustion is coming: the member leaves for the spec's on_fail
// role and the remainder waits that tick instead of launching around it
func TestPlanPhaseLaunchesRoutedExhaustionHoldsTheRemainder(t *testing.T) {
	phase := launchPhase()
	phase.OnFailEdges = map[string]onFailEdge{string(groupingUnitNode): {ToRole: "breakfix", OnReturn: returnCredit}}
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 3},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	actions := composedLaunchPlan(t, phase, "dom1", launchMembers(), read, 1)
	if launches := launchesIn(actions); len(launches) != 0 {
		t.Errorf("launches = %+v, want the remainder waiting on the routed member", launches)
	}
}

// vocabulary tripwire: a new disposition class must be met here deliberately,
// never by falling into the switch's refusal
func TestPlanPhaseLaunchesMeetsEveryDisposition(t *testing.T) {
	for _, class := range allDispositions {
		snapshot := snapshotFor(class)
		read := launchRead(map[string]nodeTestStatus{
			snapshot.DatacenterNodeID: {LatestEvent: snapshot.LatestEvent, NumberOfRuns: snapshot.NumberOfRuns},
		})
		if _, _, err := planPhaseLaunches(launchPhase(), "dom1", []nodePhaseSnapshot{snapshot}, read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, []nodePhaseSnapshot{snapshot}, nil)); err != nil {
			t.Errorf("class %s: the launch planner refused it: %v", class, err)
		}
	}
}

// vocabulary tripwire, campaign side: every disposition class must decide
// deliberately whether it keeps the group's campaign open, never fall into
// the switch's refusal

func TestGroupOwesResolutionMeetsEveryDisposition(t *testing.T) {
	for _, class := range allDispositions {
		if _, err := groupOwesResolution([]nodePhaseSnapshot{snapshotFor(class)}, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, failureRoute{}, []nodePhaseSnapshot{snapshotFor(class)}, nil)); err != nil {
			t.Errorf("class %s: groupOwesResolution refused it: %v", class, err)
		}
	}
}

// a superseded exhaustion neither holds the group nor rejoins the cohort: the
// due member still launches (alone), and no unrouted-exhaustion hold stands
func TestPlanPhaseLaunchesSkipsSupersededExhaustion(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 3},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	superseded := map[string]bool{"n1": true}
	_, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), superseded))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	dispatched := launchesIn(launches)
	if len(dispatched) == 0 {
		t.Fatalf("launches = none, want the due member relaunched")
	}
	for _, launch := range dispatched {
		if len(launch.Nodes) != 1 || launch.Nodes[0].Hostname != "n2" {
			t.Errorf("launch = %+v, want the due member relaunched without the superseded one", launch)
		}
	}
}

// a superseded canceled member gets no park record and no review: the walk
// already carried it past this phase, same as a superseded exhaustion
func TestPlanPhaseLaunchesSkipsSupersededCanceled(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventCanceled, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	superseded := map[string]bool{"n1": true}
	observations, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), superseded))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	if park := recordWith(observations, pipeline.NodeTransitionPhaseCanceled); park != nil {
		t.Errorf("park = %+v, want none: the walk already carried n1 past this phase", park)
	}
	dispatched := launchesIn(launches)
	if len(dispatched) == 0 {
		t.Fatalf("launches = none, want n2's retry launched without the superseded canceled member")
	}
	for _, launch := range dispatched {
		if len(launch.Nodes) != 1 || launch.Nodes[0].Hostname != "n2" {
			t.Errorf("launch = %+v, want only n2", launch)
		}
	}
}

// a superseded pass does not accompany a due peer's relaunch: its pass
// record was already written when it settled, so a later phase's evidence
// gives this phase nothing new to record
func TestPlanPhaseLaunchesSkipsASupersededPass(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventPassed, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	superseded := map[string]bool{"n1": true}
	_, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), superseded))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	dispatched := launchesIn(launches)
	if len(dispatched) == 0 {
		t.Fatalf("launches = none, want n2's retry launched without the superseded pass accompanying it")
	}
	for _, launch := range dispatched {
		if len(launch.Nodes) != 1 || launch.Nodes[0].Hostname != "n2" {
			t.Errorf("launch = %+v, want only n2: a superseded pass must not accompany the relaunch", launch)
		}
	}
}

// without supersession the same shape holds the whole group — the contrast
// that pins the map as the only thing that changed the verdict
func TestPlanPhaseLaunchesUnsupersededExhaustionStillHolds(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 3},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	_, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), nil))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	if len(launchesIn(launches)) != 0 {
		t.Errorf("launches = %+v, want none while the group holds", launches)
	}
}

// the walk's supersession answer applies to first-launch and relaunch
// evidence too, not just exhaustion: a later phase's pass the walk already
// found makes this phase's own due-here reading stale, and dispatching over
// it would double-launch the member this same tick
func TestPlanPhaseLaunchesSkipsMembersTheWalkSaysAreSuperseded(t *testing.T) {
	t.Run("first launch", func(t *testing.T) {
		read := launchRead(map[string]nodeTestStatus{
			"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
		}) // n1 carries no evidence at all: FIRST_LAUNCH
		superseded := map[string]bool{"n1": true}
		_, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), superseded))
		if err != nil {
			t.Fatalf("planPhaseLaunches: %v", err)
		}
		dispatched := launchesIn(launches)
		if len(dispatched) == 0 {
			t.Fatalf("launches = none, want the due member (n2) relaunched")
		}
		for _, launch := range dispatched {
			if len(launch.Nodes) != 1 || launch.Nodes[0].Hostname != "n2" {
				t.Errorf("launch = %+v, want n2 dispatched without the superseded first-launch member n1", launch)
			}
		}
	})
	t.Run("relaunch", func(t *testing.T) {
		read := launchRead(map[string]nodeTestStatus{
			"d1": {LatestEvent: EventFailed, NumberOfRuns: 1},
			"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
		})
		superseded := map[string]bool{"n1": true}
		_, launches, err := planPhaseLaunches(launchPhase(), "dom1", mustSnapshots(t, launchPhase(), launchMembers(), read), read, 1, evidenceVerdicts(t, launchPhase(), failureRoute{}, mustSnapshots(t, launchPhase(), launchMembers(), read), superseded))
		if err != nil {
			t.Fatalf("planPhaseLaunches: %v", err)
		}
		dispatched := launchesIn(launches)
		if len(dispatched) == 0 {
			t.Fatalf("launches = none, want the due member (n2) relaunched")
		}
		for _, launch := range dispatched {
			if len(launch.Nodes) != 1 || launch.Nodes[0].Hostname != "n2" {
				t.Errorf("launch = %+v, want n2 dispatched without the superseded relaunch member n1", launch)
			}
		}
	})
}

// a credited member is settled, not departed: it accompanies a due mate's
// retry the same way a settled pass does. Dropping it from the cohort left
// the gate's and the planner's counts disagreeing, starving the launch below
// quorum and silently withholding the retry the group still owes
func TestPlanPhaseLaunchesCreditedMemberAccompaniesTheRetry(t *testing.T) {
	read := launchRead(map[string]nodeTestStatus{
		"d1": {LatestEvent: EventFailed, NumberOfRuns: 1},
		"d2": {LatestEvent: EventFailed, NumberOfRuns: 1},
	})
	remediation := map[string]remediationEvents{"n1": {ExitedAt: time.Unix(1, 0)}}
	snapshots, err := planPhaseEvidence(launchPhase(), launchMembers(), read, remediation, creditRoute(), nil)
	if err != nil {
		t.Fatalf("planPhaseEvidence: %v", err)
	}
	_, launches, err := planPhaseLaunches(launchPhase(), "dom1", snapshots, read, 2, evidenceVerdicts(t, launchPhase(), failureRoute{}, snapshots, nil))
	if err != nil {
		t.Fatalf("planPhaseLaunches: %v", err)
	}
	dispatched := launchesIn(launches)
	if len(dispatched) == 0 {
		t.Fatalf("launches = none, want n2's retry launched with n1 (credited) accompanying it to meet quorum 2")
	}
	for _, launch := range dispatched {
		hostnames := make([]string, 0, len(launch.Nodes))
		for _, node := range launch.Nodes {
			hostnames = append(hostnames, node.Hostname)
		}
		if !slices.Contains(hostnames, "n1") || !slices.Contains(hostnames, "n2") {
			t.Errorf("launch nodes = %v, want both n1 (accompanying) and n2 (due)", hostnames)
		}
	}
}

// a superseded running member no longer keeps the campaign open: the walk
// decides for every disposition, this one included — a later phase's pass
// already claims the node, so this group must not wait on its run
func TestGroupOwesResolutionSupersededRunningDoesNotKeepTheCampaignOpen(t *testing.T) {
	snapshot := snapshotFor(dispositionWaitRunning)
	superseded := map[string]bool{snapshot.Hostname: true}
	owes, err := groupOwesResolution([]nodePhaseSnapshot{snapshot}, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, failureRoute{}, []nodePhaseSnapshot{snapshot}, superseded))
	if err != nil {
		t.Fatalf("groupOwesResolution: %v", err)
	}
	if owes {
		t.Errorf("owes = %v, want false: the walk already carried this member past the phase", owes)
	}
}

// the same holds for a canceled member: superseded moves it on, so its park
// keeps the campaign open no longer than a superseded run would
func TestGroupOwesResolutionSupersededCanceledDoesNotKeepTheCampaignOpen(t *testing.T) {
	snapshot := snapshotFor(dispositionSkipCanceled)
	superseded := map[string]bool{snapshot.Hostname: true}
	owes, err := groupOwesResolution([]nodePhaseSnapshot{snapshot}, evidenceVerdicts(t, phaseSpec{Name: "SNST"}, failureRoute{}, []nodePhaseSnapshot{snapshot}, superseded))
	if err != nil {
		t.Fatalf("groupOwesResolution: %v", err)
	}
	if owes {
		t.Errorf("owes = %v, want false: the walk already carried this member past the phase", owes)
	}
}

// evidenceVerdicts is each snapshot's state from its evidence alone, the
// verdict map the planners take
// evidenceVerdict judges a member standing in the phase's role by its own
// fold there, with no live facts
func evidenceVerdict(phase phaseSpec, hostname string, d disposition, superseded bool, route failureRoute) (memberVerdict, error) {
	testing := role{name: phase.Role, class: roleClassTesting}
	return judgeWork(memberFacts{Hostname: hostname, Discovered: true, Located: &testing},
		workAt{phase: phase.Name, here: true, evidence: d, superseded: superseded, route: route, inRole: true}, time.Time{})
}

func evidenceVerdicts(t *testing.T, phase phaseSpec, route failureRoute, snapshots []nodePhaseSnapshot, superseded map[string]bool) map[string]memberVerdict {
	t.Helper()
	verdicts := make(map[string]memberVerdict, len(snapshots))
	for _, snapshot := range snapshots {
		verdict, err := evidenceVerdict(phase, snapshot.Hostname, snapshot.Disposition, superseded[snapshot.Hostname], route)
		if err != nil {
			t.Fatalf("evidenceVerdict(%s): %v", snapshot.Hostname, err)
		}
		verdicts[snapshot.Hostname] = verdict
	}
	return verdicts
}

// a domain-wide launch spans every rack of the domain; tagging each rack
// would overrun the run's tag cap, so only the domain is tagged there
func TestNewLaunchActionTagsRacksOnlyBelowTheDomain(t *testing.T) {
	nodes := make([]NodeRef, 0, 16)
	for rack := 1; rack <= 16; rack++ {
		nodes = append(nodes, NodeRef{Hostname: fmt.Sprintf("n%02d", rack), DatacenterNodeID: fmt.Sprintf("d%02d", rack), Domain: "dom1", Rack: fmt.Sprintf("dom1-R%02d", rack)})
	}
	domainWide := newLaunchAction("FAST_IN_DOMAIN", groupingUnitDomain, nodes, "st", "fid", "dom1", 1, 0, nil, nil, nil)
	if !slices.Equal(domainWide.RunTags, []string{"fast_in_domain", "dom1"}) {
		t.Errorf("domain launch tags = %v, want the phase and the domain only", domainWide.RunTags)
	}
	perRack := newLaunchAction("FAST_IN_RACK", groupingUnitRack, nodes[:1], "st", "fir", "dom1-R01", 1, 0, nil, nil, nil)
	if !slices.Equal(perRack.RunTags, []string{"fast_in_rack", "dom1", "dom1-R01"}) {
		t.Errorf("rack launch tags = %v, want the phase, the domain and the rack", perRack.RunTags)
	}
}

// the launch planner holds a cohort at the phase while a returnee waits for
// its unit's rerun, and a parked failed retest withholds it like any park
func TestPlanPhaseLaunchesHoldsOnRetestMembers(t *testing.T) {
	phase := launchPhase()
	due := nodePhaseSnapshot{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d2"}, LatestEvent: EventNone, Disposition: dispositionFirstLaunch}
	held := nodePhaseSnapshot{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 2, Disposition: dispositionSettledExhausted}
	cases := map[string]memberVerdict{
		"returnee pending": {State: stateComing, Coming: comingRetest, Owed: phase.Name},
		"routed member":    {State: stateComing, Coming: comingRouted, Owed: phase.Name},
		"failed retest":    {State: stateParked, Parked: parkedRetestFailed, Owed: phase.Name},
	}
	for name, verdict := range cases {
		t.Run(name, func(t *testing.T) {
			snapshots := []nodePhaseSnapshot{held, due}
			read := launchRead(map[string]nodeTestStatus{"d1": {LatestEvent: EventFailed, NumberOfRuns: 2}})
			verdicts := map[string]memberVerdict{
				"n1": verdict,
				"n2": {State: stateDue, Owed: phase.Name},
			}
			_, launches, err := planPhaseLaunches(phase, "dom1", snapshots, read, 1, verdicts)
			if err != nil || len(launches) != 0 {
				t.Errorf("launches = %+v, %v, want the cohort held", launches, err)
			}
		})
	}
}

// retestUnitFixture is a unit of memberStateSpec's SNST: a returnee pending
// its unit's rerun, wherever it stands, and a peer settled at SNST
func retestUnitFixture(t *testing.T, returnee memberFacts) (*pipelineSpec, phaseSpec, []retestCandidate) {
	t.Helper()
	spec := memberStateSpec(t)
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	owing := owedWork{Phase: phase, Snapshot: nodePhaseSnapshot{Disposition: dispositionRetestPending}}
	returnee.Hostname, returnee.Group, returnee.Walk = "n1", "dom1", owing
	peer := memberFacts{
		Hostname: "n2", Group: "dom1", Discovered: true, Live: &NodeClassification{Launchability: Launchable},
		Walk: owedWork{Phase: phase, Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledPass}}, Evidence: dispositionSettledPass,
	}
	var members []retestCandidate
	for _, facts := range []memberFacts{returnee, peer} {
		verdict, err := classifyMember(spec, phase, facts, time.Time{})
		if err != nil {
			t.Fatalf("classifyMember %s: %v", facts.Hostname, err)
		}
		members = append(members, retestCandidate{ref: NodeRef{Hostname: facts.Hostname, DatacenterNodeID: "d-" + facts.Hostname}, verdict: verdict})
	}
	return spec, phase, members
}

// the unit's reset is one action carrying the phase's test
func TestPlanRetestResetEmitsOneActionPerUnit(t *testing.T) {
	inRole := memberFacts{
		Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Evidence: dispositionRetestPending,
	}
	_, phase, members := retestUnitFixture(t, inRole)
	phase.Suite = suite{ScriptName: "st", WorkflowName: "a"}
	actions, err := planRetestReset(phase, members, 0)
	if err != nil {
		t.Fatalf("planRetestReset: %v", err)
	}
	if len(actions) != 1 || actions[0].ResetTest.WorkflowName != "a" || len(actions[0].Nodes) != 2 || actions[0].Unit != phase.GroupingUnit {
		t.Errorf("actions = %+v, want one reset over both members carrying the phase's test", actions)
	}
}

// a parked peer stays out of the unit's reset: its evidence and park are left
// as they are, and the rest of the unit still reruns
func TestPlanRetestResetLeavesAParkedPeerOut(t *testing.T) {
	inRole := memberFacts{Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Evidence: dispositionRetestPending}
	_, phase, members := retestUnitFixture(t, inRole)
	for _, parked := range []parkedReason{parkedRetestFailed, parkedUnrouted, parkedCanceled} {
		unit := append([]retestCandidate{}, members...)
		unit[1].verdict = memberVerdict{State: stateParked, Parked: parked, Owed: phase.Name}
		actions, err := planRetestReset(phase, unit, 0)
		if err != nil {
			t.Fatalf("planRetestReset: %v", err)
		}
		if len(actions) != 1 || !slices.Equal(hostnamesOf(actions[0].Nodes), []string{"n1"}) {
			t.Errorf("peer parked %s: actions = %+v, want the reset over the returnee alone", parked, actions)
		}
	}
}

// a moved-on peer stays out of the unit's reset like a parked one: its
// evidence belongs to the phase its group passed it on to
func TestPlanRetestResetLeavesAMovedOnPeerOut(t *testing.T) {
	inRole := memberFacts{Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Evidence: dispositionRetestPending}
	_, phase, members := retestUnitFixture(t, inRole)
	members[1].verdict = memberVerdict{State: stateMovedOn, Owed: phase.Name}
	actions, err := planRetestReset(phase, members, 0)
	if err != nil {
		t.Fatalf("planRetestReset: %v", err)
	}
	if len(actions) != 1 || !slices.Equal(hostnamesOf(actions[0].Nodes), []string{"n1"}) {
		t.Errorf("actions = %+v, want the reset over the returnee alone", actions)
	}
}

// a returnee sitting in another testing role still brings its unit back: the
// ladder calls it coming for a retest whichever role it sits in
func TestPlanRetestResetFollowsAReturneeInAnotherTestingRole(t *testing.T) {
	spec := memberStateSpec(t)
	elsewhere, err := spec.roleFor("r2")
	if err != nil {
		t.Fatalf("roleFor: %v", err)
	}
	_, phase, members := retestUnitFixture(t, memberFacts{Located: &elsewhere})
	if !members[0].verdict.retestsHere(phase) {
		t.Fatalf("fixture returnee = %+v, want one judged from its walk as coming for a retest", members[0])
	}
	actions, err := planRetestReset(phase, members, 0)
	if err != nil {
		t.Fatalf("planRetestReset: %v", err)
	}
	if len(actions) != 1 || len(actions[0].Nodes) != 2 {
		t.Errorf("actions = %+v, want the unit reset for a returnee in another testing role", actions)
	}
}

// the unit acts together: while the gate says the group waits on a member the
// reset waits, and it runs once nothing is waited on
func TestPlanRetestResetWaitsWhileTheGroupWaits(t *testing.T) {
	inRole := memberFacts{Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Evidence: dispositionRetestPending}
	_, phase, members := retestUnitFixture(t, inRole)
	if actions, err := planRetestReset(phase, members, 1); err != nil || len(actions) != 0 {
		t.Errorf("actions = %+v, %v, want the reset to wait while the group waits", actions, err)
	}
	if actions, err := planRetestReset(phase, members, 0); err != nil || len(actions) != 1 {
		t.Errorf("actions = %+v, %v, want the reset once the group waits on nothing", actions, err)
	}
}

// every member state answers whether it brings a partner to the pairing
// table; the waiting unit's own members never do
func TestPartnerExpected(t *testing.T) {
	t.Parallel()
	waiting := []string{"rack1"}
	tests := []struct {
		name   string
		member unitMember
		want   bool
	}{
		{"coming elsewhere", unitMember{label: "rack2", verdict: memberVerdict{State: stateComing, Coming: comingUpstream}}, true},
		{"coming inside the waiting unit", unitMember{label: "rack1", verdict: memberVerdict{State: stateComing, Coming: comingRunning}}, false},
		{"coming with a blank label", unitMember{verdict: memberVerdict{State: stateComing, Coming: comingRepairing}}, true},
		{"due under another unit", unitMember{label: "rack2", verdict: memberVerdict{State: stateDue}}, true},
		{"due inside the waiting unit", unitMember{label: "rack1", verdict: memberVerdict{State: stateDue}}, false},
		{"held by others", unitMember{label: "rack2", verdict: memberVerdict{State: stateHeldByOthers}}, true},
		{"parked", unitMember{label: "rack2", verdict: memberVerdict{State: stateParked, Parked: parkedCanceled}}, true},
		{"parked inside the waiting unit", unitMember{label: "rack1", verdict: memberVerdict{State: stateParked, Parked: parkedCanceled}}, false},
		{"stranded", unitMember{label: "rack2", verdict: memberVerdict{State: stateStranded}}, false},
		{"settled", unitMember{label: "rack2", verdict: memberVerdict{State: stateSettled}}, false},
		{"moved on", unitMember{label: "rack2", verdict: memberVerdict{State: stateMovedOn}}, false},
		{"ignored", unitMember{label: "rack2", verdict: memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff}}, false},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.member.hostname = "n1"
			got, err := partnerExpected(waiting, []unitMember{tt.member})
			if err != nil || got != tt.want {
				t.Errorf("partnerExpected = (%v, %v), want %v", got, err, tt.want)
			}
		})
	}
}

// a new member state must be placed in the partner check, never defaulted
func TestPartnerExpectedIsTotal(t *testing.T) {
	t.Parallel()
	for _, state := range allMemberStates {
		if _, err := partnerExpected([]string{"rack1"}, []unitMember{{hostname: "n1", label: "rack2", verdict: memberVerdict{State: state}}}); err != nil {
			t.Errorf("state %s: %v, want an arm", state, err)
		}
	}
	_, err := partnerExpected([]string{"rack1"}, []unitMember{{hostname: "n1", label: "rack2", verdict: memberVerdict{State: "invented"}}})
	if err == nil || !strings.Contains(err.Error(), "the launch partner check") {
		t.Errorf("unknown state error = %v, want the partner check's refusal", err)
	}
}

// the reason names only facts that hold across ticks, its labels sorted
func TestNoLaunchPartnerReason(t *testing.T) {
	t.Parallel()
	phase := phaseSpec{Name: "MRST", LaunchUnit: groupingUnitDomain, LaunchCombine: 3}
	got := noLaunchPartnerReason(phase, []string{"rack2", "rack1"})
	want := "MRST launches 3 domains at a time; 2 ready (rack1, rack2), 1 more needed and none is on its way"
	if got != want {
		t.Errorf("reason = %q, want %q", got, want)
	}
}
