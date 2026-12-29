// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for finalizing and performing the tick's batches: execution, receipts, threshold overrides, conditions, and pacing
package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestExecuteTestRoundsDryRunPlansWithoutActing(t *testing.T) {
	cluster := newFakeCluster()
	module, spec, phase := engineFixture(t, cluster)
	tick := dryTick(t, module, spec.spec)
	// begin_tick's own mint already logged; only the primitive's effects matter here
	cluster.calls = nil

	outcome, _, err := module.executeTestRounds(nil, tick, phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !hasAction(outcome.Actions, ActionLaunch) {
		t.Errorf("actions = %+v, want the launch planned", outcome.Actions)
	}
	if len(cluster.calls) != 0 {
		t.Errorf("world mutations = %v, want none on a dry run", cluster.calls)
	}
	if len(outcome.Launched) != 0 {
		t.Errorf("launched = %v, want empty: nothing was dispatched", outcome.Launched)
	}
}

func TestExecuteTestRoundsThinsRestatedHoldRecords(t *testing.T) {
	waiting := NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"}
	hold := newRecordAction("SNST", []NodeRef{waiting},
		pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNone, "waiting on a peer")

	cluster := newFakeCluster()
	cluster.stories["d-n1"] = storyOf(hold)
	module, spec, phase := engineFixture(t, cluster)

	selected := &SelectResult{Phase: "SNST", HoldRecords: []PlannedAction{hold}}
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1"), selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.recorded) != 0 {
		t.Errorf("recorded = %+v, want nothing: the hold restates the node's current story", cluster.recorded)
	}

	fresh := newFakeCluster()
	module, spec, phase = engineFixture(t, fresh)
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1"), selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(fresh.recorded) != 1 || fresh.recorded[0].TransitionType != pipeline.NodeTransitionPhaseSkipped {
		t.Errorf("recorded = %+v, want exactly the fresh hold", fresh.recorded)
	}
}

func TestExecuteTestRoundsRecordsFailedLaunchReceipts(t *testing.T) {
	cluster := newFakeCluster()
	cluster.launchErr = errBoom
	module, spec, phase := engineFixture(t, cluster)

	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) == 0 {
		t.Fatal("a failed dispatch left no failure in the outcome")
	}
	// the failure still earned its receipt: the errored record lands even
	// though the batch stopped
	errored := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseErrored)
	if errored == nil || errored.PhaseStatus != pipeline.PhaseStatusErrored {
		t.Errorf("recorded = %+v, want the failed dispatch receipted as errored", cluster.recorded)
	}
	if len(outcome.Launched) != 0 {
		t.Errorf("launched = %v, want empty: nothing started", outcome.Launched)
	}
}

// the batch boundary is the isolation boundary: one group's platform failure
// quarantines that group for the tick and every other group still runs

func TestExecuteTestRoundsQuarantinesFailedGroups(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.moveErr = scriptFailure("add to resv_screening failed")
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST"}
	for hostname, group := range map[string]string{"n1": "dom-a", "n3": "dom-b", "n4": "dom-b"} {
		discovered.Nodes = append(discovered.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: group},
			Group:         group,
			Launchability: Launchable,
		})
	}
	selected := &SelectResult{Phase: "SNST", Ready: []GroupReadiness{
		{Group: "dom-a", Ready: true, EffectiveQuorum: 1, Members: []string{"n1"}},
		{Group: "dom-b", Ready: true, EffectiveQuorum: 2, Members: []string{"n3", "n4"}},
	}}
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) != 1 || !strings.Contains(outcome.Errors[0], "group dom-a") {
		t.Fatalf("outcome errors = %v, want dom-a's move failure named as outcome data", outcome.Errors)
	}
	if len(outcome.Launched) != 2 {
		t.Errorf("launched = %v, want dom-b launched despite dom-a's failure", outcome.Launched)
	}

	// the typed roll-up: the failed batch names its action with the full node
	// set, and the clean batch reports no failure
	var failed, clean *GroupExecution
	for i := range outcome.Executions {
		switch outcome.Executions[i].Batch {
		case "dom-a":
			failed = &outcome.Executions[i]
		case "dom-b":
			clean = &outcome.Executions[i]
		}
	}
	if failed == nil || failed.Failed == nil || failed.Failed.Action.Kind != ActionMove || len(failed.Failed.Action.Nodes) != 1 {
		t.Fatalf("dom-a execution = %+v, want the move failure with its node set", failed)
	}
	if clean == nil || clean.Failed != nil {
		t.Errorf("dom-b execution = %+v, want no failure", clean)
	}
	if got := outcome.failedGroups(); got["dom-a"] == "" || got["dom-b"] != "" {
		t.Errorf("failed_groups = %v, want exactly dom-a with its cause", got)
	}

	// the visible half is a condition, never a story record: a row per retry
	// would alternate with the evidence record it interrupts. A failed move
	// raises the notified move_failed, never action_failed: one phase-level
	// raise names dom-a's node, and dom-b (which never failed) is not in it
	second, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, selected)
	if err != nil {
		t.Fatalf("second executeTestRounds: %v", err)
	}
	if len(second.Errors) == 0 {
		t.Fatal("second tick should still report the failed move in its outcome")
	}
	var raised bool
	for _, condition := range conditions {
		if condition.Kind == conditionActionFailed {
			t.Errorf("conditions = %+v, want the failed move raised as move_failed, not action_failed", conditions)
		}
		if condition.Kind != conditionMoveFailed {
			continue
		}
		if slices.Contains(condition.Hostnames, "n3") || slices.Contains(condition.Hostnames, "n4") {
			t.Errorf("conditions = %+v, want no move_failed naming dom-b's nodes, which never failed", conditions)
		}
		if condition.Group == moveBatchLabel && slices.Equal(condition.Hostnames, []string{"n1"}) {
			raised = true
		}
	}
	if !raised {
		t.Errorf("conditions = %+v, want dom-a's failure raised on n1 under the phase label", conditions)
	}
	for _, record := range cluster.recorded {
		if strings.Contains(record.Reason, "could not be performed") {
			t.Errorf("effect failure wrote a story record: %+v", record)
		}
	}
}

// pair mode lifts due launches into one batch per pair: the isolation
// boundary is the pair batch, so a failed pair quarantines both its member
// groups while a separately paired group still launches

func TestExecuteTestRoundsQuarantinesFailedPairBatch(t *testing.T) {
	groups := map[string][]string{
		"dom-a": {"n1"}, "dom-b": {"n2"}, "dom-c": {"n3"}, "dom-d": {"n4"},
	}
	// pairing is deterministic over (labels, round); compute it directly
	// rather than assume an ordering, so the test does not silently start
	// asserting the wrong pair if the rotation ever changes
	pairs, waiting, err := planLaunchSets([]string{"dom-a", "dom-b", "dom-c", "dom-d"}, 2, 7)
	if err != nil || len(waiting) != 0 || len(pairs) != 2 {
		t.Fatalf("planLaunchSets setup = pairs=%v waiting=%v err=%v, want two full pairs", pairs, waiting, err)
	}
	failingPair, okPair := pairs[0], pairs[1]
	failingHosts := []string{groups[failingPair[0]][0], groups[failingPair[1]][0]}
	okHosts := []string{groups[okPair[0]][0], groups[okPair[1]][0]}

	cluster := newFakeCluster()
	cluster.launchErr = errBoom
	cluster.launchFailNodes = map[string]bool{failingHosts[0]: true, failingHosts[1]: true}
	module, tick, phase, discovered, selected := pairFixture(t, cluster, groups)

	outcome, conditions, err := module.executeTestRounds(nil, tick, phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}

	failedLabel := failingPair[0] + engineLabelMarker + failingPair[1]
	okLabel := okPair[0] + engineLabelMarker + okPair[1]
	var failed, clean *GroupExecution
	for i := range outcome.Executions {
		switch outcome.Executions[i].Batch {
		case failedLabel:
			failed = &outcome.Executions[i]
		case okLabel:
			clean = &outcome.Executions[i]
		}
	}
	if failed == nil || failed.Failed == nil {
		t.Fatalf("executions = %+v, want batch %s to carry the launch failure", outcome.Executions, failedLabel)
	}
	if clean == nil || clean.Failed != nil {
		t.Fatalf("executions = %+v, want batch %s clean despite the sibling pair's failure", outcome.Executions, okLabel)
	}
	for _, hostname := range okHosts {
		if !slices.Contains(outcome.Launched, hostname) {
			t.Errorf("launched = %v, want %s launched from the unaffected pair", outcome.Launched, hostname)
		}
	}
	for _, hostname := range failingHosts {
		if slices.Contains(outcome.Launched, hostname) {
			t.Errorf("launched = %v, want %s held back: its pair's batch failed", outcome.Launched, hostname)
		}
	}

	// every member of the failing pair is quarantined with a condition
	// naming the batch's failure; action_failed is data-only, so the clean
	// pair — never failed — raises nothing at all
	raised := map[string]bool{}
	for _, condition := range conditions {
		if condition.Kind != conditionActionFailed {
			continue
		}
		if condition.Group == okPair[0] || condition.Group == okPair[1] {
			t.Errorf("conditions = %+v, want no action_failed condition for %s, which never failed", conditions, condition.Group)
		}
		if (condition.Group == failingPair[0] || condition.Group == failingPair[1]) &&
			strings.Contains(condition.Reason, "could not be performed") {
			raised[condition.Group] = true
		}
	}
	for _, group := range failingPair {
		if !raised[group] {
			t.Errorf("conditions = %+v, want %s quarantined by the pair batch's failure", conditions, group)
		}
	}
}

// a permanent platform refusal must reach a human: receipts alone would
// leave it a silent stall
func TestExecuteTestRoundsRaisesLaunchRefusal(t *testing.T) {
	cluster := newFakeCluster()
	cluster.refuseLaunches = true
	module, spec, phase := engineFixture(t, cluster)
	_, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	refused := conditionsByKind(conditions, conditionLaunchRefused)
	if len(refused) != 1 || refused[0].Clearing() || len(refused[0].Hostnames) == 0 {
		t.Fatalf("conditions = %+v, want one refusal raise naming the blocked nodes", refused)
	}
	// launch_refused is data-only in the operator channel, so the counter is
	// its standing signal
	if got := strings.Count(strings.Join(cluster.calls, ","), "metric:touchless_launches_refused"); got != 1 {
		t.Errorf("refusal increments = %d, want 1", got)
	}

	// launch_refused has no clear: once the group launches, the tick simply
	// stops raising it
	cluster.refuseLaunches = false
	_, conditions, err = module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if refused = conditionsByKind(conditions, conditionLaunchRefused); len(refused) != 0 {
		t.Errorf("conditions = %+v, want no launch_refused condition once the group launches", refused)
	}
	if got := strings.Count(strings.Join(cluster.calls, ","), "metric:touchless_launches_refused"); got != 1 {
		t.Errorf("refusal increments after the accepted tick = %d, want the counter untouched", got)
	}
}

// a threshold override is consumed exactly once: when its group fully
// passes, after the batches performed, never on a dry tick or a failed batch

func TestExecuteTestRoundsConsumesThresholdOverridesOnFullPass(t *testing.T) {
	passed := func() *fakeCluster {
		return newFakeCluster().
			withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	}

	cluster := passed()
	module, spec, phase := engineFixture(t, cluster)
	selected := engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(cluster.consumed) != 1 || len(cluster.consumed[0]) != 1 || cluster.consumed[0][0] != 7 {
		t.Fatalf("consumed = %v, want threshold override 7 consumed once on full pass", cluster.consumed)
	}

	cluster = passed()
	module, spec, phase = engineFixture(t, cluster)
	selected = engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	if _, _, err := module.executeTestRounds(nil, dryTick(t, module, spec.spec), phase, engineDiscovery("n1", "n2"), selected); err != nil {
		t.Fatalf("dry executeTestRounds: %v", err)
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("dry consumed = %v, want nothing", cluster.consumed)
	}

	// a member still due keeps the threshold override active
	cluster = passed().withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1})
	module, spec, phase = engineFixture(t, cluster)
	selected = engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), selected); err != nil {
		t.Fatalf("partial executeTestRounds: %v", err)
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("partial consumed = %v, want the threshold override kept", cluster.consumed)
	}

	// cap exhaustion is not a threshold-override exit: the routed member's
	// campaign ended without the full pass the threshold override paid for,
	// so it stays active
	cluster = passed().withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	module, spec, phase = engineFixture(t, cluster)
	selected = engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), selected); err != nil {
		t.Fatalf("exhausted executeTestRounds: %v", err)
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("exhausted consumed = %v, want the threshold override kept", cluster.consumed)
	}

	// a failed batch keeps the threshold override: its pass records never performed
	cluster = passed()
	cluster.recordErr = errBoom
	module, spec, phase = engineFixture(t, cluster)
	selected = engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	failedBatch, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), selected)
	if err != nil {
		t.Fatalf("failed-batch executeTestRounds: %v", err)
	}
	if len(failedBatch.Errors) == 0 {
		t.Fatal("want the failed batch surfaced in the outcome")
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("failed-batch consumed = %v, want the threshold override kept", cluster.consumed)
	}
}

// every launch carries the tick's operator-set config stamps, visible in a
// dry run's plan exactly as a live tick would send them

func TestExecuteTestRoundsStampsDynamicLaunchTags(t *testing.T) {
	cluster := newFakeCluster()
	cluster.tickTags = []string{"hw_config:x", "sw_config:y"}
	module, spec, phase := engineFixture(t, cluster)
	outcome, _, err := module.executeTestRounds(nil, dryTick(t, module, spec.spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	launches := 0
	for _, action := range outcome.Actions {
		if action.Kind != ActionLaunch {
			continue
		}
		launches++
		if !slices.Contains(action.RunTags, "hw_config:x") || !slices.Contains(action.RunTags, "sw_config:y") {
			t.Errorf("launch tags = %v, want the tick stamps appended", action.RunTags)
		}
	}
	if launches == 0 {
		t.Error("no launch planned; the stamp assertion never ran")
	}
}

// a receipts flush that never landed leaves the batch dirty, and the raise
// must say so with nodes: an unattributed failure would derive an empty
// action_failed — a clear — over a dirty batch

func TestExecuteTestRoundsReceiptFailureRaisesActionFailed(t *testing.T) {
	cluster := newFakeCluster()
	// the main batch is one launch (a first launch plans no records), so
	// only the receipts flush trips the record failure
	cluster.recordErr = errBoom
	module, spec, phase := engineFixture(t, cluster)
	outcome, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) == 0 {
		t.Fatal("want the receipts failure surfaced in the outcome")
	}
	raised := make([]NotificationCondition, 0)
	for _, condition := range conditionsByKind(conditions, conditionActionFailed) {
		if !condition.Clearing() {
			raised = append(raised, condition)
		}
	}
	if len(raised) != 1 || raised[0].Group != "dom1" {
		t.Fatalf("action_failed raises = %+v, want the dirty batch raised on dom1", raised)
	}
	if len(raised[0].Hostnames) == 0 || raised[0].Reason == "" {
		t.Errorf("raise = %+v, want the receipt nodes and cause named, never an empty clear", raised[0])
	}
}

// the shared receipts-thinning error must land only on a batch that fed the
// read: a running-only batch plans no receipts, so a launching sibling's
// failed read must not mark it too — nor derive an empty raise the flush refuses

func TestExecuteTestRoundsReceiptThinningFailureOnlyMarksFeedingBatch(t *testing.T) {
	cluster := newFakeCluster().withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventRunning, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)
	discovered := &DiscoverResult{Phase: "SNST"}
	for hostname, group := range map[string]string{"n1": "dom-a", "n2": "dom-b"} {
		discovered.Nodes = append(discovered.Nodes, NodeClassification{
			NodeRef:       NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: group},
			Group:         group,
			Launchability: Launchable,
		})
	}
	selected := &SelectResult{Phase: "SNST", Ready: []GroupReadiness{
		{Group: "dom-a", Ready: true, EffectiveQuorum: 1, Members: []string{"n1"}},
		{Group: "dom-b", Ready: true, EffectiveQuorum: 1, Members: []string{"n2"}},
	}}
	tick := retick(t, module, spec)
	// only dom-a's launch feeds the shared stories read; dom-b's running
	// member plans no receipts and never touches it
	cluster.storiesErr = errBoom

	outcome, conditions, err := module.executeTestRounds(nil, tick, phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) != 1 || !strings.Contains(outcome.Errors[0], "dom-a") {
		t.Fatalf("outcome errors = %v, want only dom-a's receipts failure surfaced", outcome.Errors)
	}
	var domA, domB *GroupExecution
	for i := range outcome.Executions {
		switch outcome.Executions[i].Batch {
		case "dom-a":
			domA = &outcome.Executions[i]
		case "dom-b":
			domB = &outcome.Executions[i]
		}
	}
	if domA == nil || domA.Failed == nil {
		t.Fatalf("dom-a execution = %+v, want the feeding batch marked failed", domA)
	}
	if domB == nil || domB.Failed != nil {
		t.Fatalf("dom-b execution = %+v, want the running-only batch left clean", domB)
	}

	if _, flushErr := module.flushNotifications(nil, tick, []*ConditionSet{{Conditions: conditions}}); flushErr != nil {
		t.Fatalf("flushNotifications: %v, want the tick's conditions to carry no empty raise", flushErr)
	}
}

// a fully settled group leaves the phase; participant_overdue stays standing
// through settlement rather than clearing — a repaired node still coming
// back through testing has not yet met the condition that resolves it
func TestExecuteTestRoundsLeavesParticipantOverdueStandingOnSettlement(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module, spec, phase := engineFixture(t, cluster)
	_, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	// the reserved batches were absent this tick and action_failed is
	// data-only: no failure, no condition, for either reserved label
	for _, condition := range conditionsByKind(conditions, conditionActionFailed) {
		if condition.Group == batchWithheld || condition.Group == batchUnlaunchable {
			t.Errorf("conditions = %+v, want no action_failed condition for an absent reserved batch", conditions)
		}
	}
}

// a reserved batch's own record failure must quarantine only the reserved
// label: it must never reach a real group's clears or threshold-override consumption,
// and its raise must carry the reserved label, not a borrowed group name

func TestExecuteTestRoundsReservedBatchFailureStaysOnItsLabel(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.recordErr = errBoom
	cluster.recordErrForHosts = map[string]bool{"n3": true}
	module, spec, phase := engineFixture(t, cluster)

	selected := engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	// n3 is a still-waiting member the gate withheld under the same group
	// label dom1 graduates through this tick: the reserved batch's write
	// must never borrow dom1's name for its own failure
	selected.Withheld = []GroupReadiness{{Group: "dom1", EffectiveQuorum: 1, Members: []string{"n3"}}}
	hold := newRecordAction("SNST", []NodeRef{{Hostname: "n3", DatacenterNodeID: "d-n3"}},
		pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNone, "waiting on a peer")
	selected.HoldRecords = []PlannedAction{hold}

	outcome, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscoveryFor("SNST", "n1", "n2", "n3"), selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) == 0 {
		t.Fatal("want the withheld batch's record failure surfaced in the outcome")
	}

	// the raise names the reserved label, never a real group
	var reservedRaise *NotificationCondition
	for i, condition := range conditions {
		if condition.Kind == conditionActionFailed && condition.Group == batchWithheld && !condition.Clearing() {
			reservedRaise = &conditions[i]
		}
	}
	if reservedRaise == nil || len(reservedRaise.Hostnames) == 0 || reservedRaise.Reason == "" {
		t.Fatalf("conditions = %+v, want an action_failed raise on %s naming the failed hold", conditions, batchWithheld)
	}

	// dom1's own batch never failed, and action_failed is data-only: the
	// reserved batch's failure must not leak a condition onto dom1's name
	for _, condition := range conditions {
		if condition.Kind == conditionActionFailed && condition.Group == "dom1" {
			t.Errorf("conditions = %+v, want no action_failed condition for dom1, which never failed", conditions)
		}
	}

	// dom1's threshold override is still consumed: the reserved batch's
	// failure must not suppress it
	if len(cluster.consumed) != 1 || len(cluster.consumed[0]) != 1 || cluster.consumed[0][0] != 7 {
		t.Errorf("consumed = %v, want threshold override 7 consumed despite the reserved batch's failure", cluster.consumed)
	}
}

// a typed per-node rejection narrows blame to the refused subset: the
// condition names only the rejected node, never the batch mates the partial
// call succeeded on, while the roll-up keeps the whole action as identity

func TestExecuteTestRoundsAttributesRejectedSubset(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2})
	cluster.moveErr = &rejectedNodes{op: "resume", rejected: []string{"n2"}, reasons: map[string]string{"n2": "state unchanged (IDLE+DRAIN)"}}
	module, spec, phase := engineFixture(t, cluster)
	discovered := engineDiscovery("n1", "n2")

	outcome, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, discovered, engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Errors) == 0 {
		t.Fatal("a rejected move must surface in the outcome")
	}
	var failed *GroupExecution
	for i := range outcome.Executions {
		if outcome.Executions[i].Failed != nil {
			failed = &outcome.Executions[i]
		}
	}
	if failed == nil || failed.Failed.Rejected["n2"] == "" {
		t.Fatalf("executions = %+v, want the rejection subset on the failed action", outcome.Executions)
	}
	if len(failed.Failed.Action.Nodes) != 2 {
		t.Errorf("failed action nodes = %v, want the whole action kept as identity", failed.Failed.Action.Nodes)
	}
	for _, condition := range conditions {
		if condition.Kind != conditionActionFailed || condition.Clearing() {
			continue
		}
		if len(condition.Hostnames) != 1 || condition.Hostnames[0] != "n2" {
			t.Errorf("condition hostnames = %v, want only the rejected n2 blamed", condition.Hostnames)
		}
	}
}

// a refused relaunch routes nothing: routing acts on settled evidence only,
// and an under-cap failure whose retry the platform refused is still mid-
// campaign — the refusal replans next tick, the node stays put

func TestExecuteTestRoundsRefusedRelaunchDoesNotRoute(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.refuseLaunches = true
	module, spec, phase := engineFixture(t, cluster)
	outcome, conditions, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(1, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.RoutedOut) != 0 {
		t.Errorf("routed = %v, want nobody: the failure is under cap", outcome.RoutedOut)
	}
	for _, call := range cluster.calls {
		if strings.HasPrefix(call, "move:") {
			t.Errorf("calls = %v, want no move for a refused under-cap retry", cluster.calls)
		}
	}
	if capped := conditionsByKind(conditions, conditionFailureCapExceeded); len(capped) != 0 {
		t.Errorf("conditions = %+v, want no failure_cap_exceeded condition for an under-cap refusal", capped)
	}
	if refused := conditionsByKind(conditions, conditionLaunchRefused); len(refused) != 1 || refused[0].Clearing() {
		t.Errorf("conditions = %+v, want the refusal raised as tick data", refused)
	}
}

// a batch whose receipts never landed is dirty: the failure is collected and
// the batch marked, so threshold-override consumption and settlement clears
// cannot treat it as clean
func TestPerformBatchesReceiptFailureDirtiesTheBatch(t *testing.T) {
	cluster := newFakeCluster()
	cluster.receiptErr = errBoom
	module, tick, phase := engineFixture(t, cluster)
	run := &tickRun{
		m: module, tick: tick, phase: phase,
		outcome: newPhaseOutcome(),
		groups:  map[string]*groupTick{},
	}
	for _, stage := range tickStageOrder {
		if stage == stagePerformBatches {
			break
		}
		if err := run.enterStage(stage); err != nil {
			t.Fatalf("enterStage(%s): %v", stage, err)
		}
	}
	launch := newLaunchAction(phase.Name, groupingUnitNode, []NodeRef{
		{Hostname: "n1", DatacenterNodeID: "d-n1"},
		{Hostname: "n2", DatacenterNodeID: "d-n2"},
	}, "st", "snst", "dom1", 2, 0, nil, nil, nil)
	run.batches = []groupBatch{{label: "dom1", actions: []PlannedAction{launch}, groups: []string{"dom1"}}}
	if err := run.performBatches(nil); err != nil {
		t.Fatalf("performBatches: %v", err)
	}
	if !run.group("dom1").failed {
		t.Error("a receipt-flush failure left the batch marked clean")
	}
	if len(run.failures) != 1 || !strings.Contains(run.failures[0].Error(), "receipts") {
		t.Errorf("failures = %v, want the receipt failure collected", run.failures)
	}
}

// the gate's partial acceptance: blocked nodes leave the accepted set, the
// launch proceeds at or above its floor, and the started receipt covers only
// what actually launched
func TestExecuteTestRoundsPartialAcceptanceReceiptsAcceptedSubset(t *testing.T) {
	cluster := newFakeCluster()
	cluster.nodeIDs["n1"] = "d-n1"
	cluster.nodeIDs["n2"] = "d-n2"
	cluster.blockedHosts = map[string]bool{"n2": true}
	module, spec, phase := engineFixture(t, cluster)
	phase.LaunchMode = pipeline.LaunchModeAvailable
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(1, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if len(outcome.Launched) != 1 || outcome.Launched[0] != "n1" {
		t.Fatalf("launched = %v, want only the accepted subset", outcome.Launched)
	}
	started := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseStarted)
	if started == nil || len(started.Nodes) != 1 || started.Nodes[0].Hostname != "n1" {
		t.Errorf("started receipt = %+v, want it covering only the launched node", started)
	}
}

// a settled exhausted member gets no wait row from any engine producer: the
// FAILED verdict is its single narrative across ticks — the gate's planned
// hold drops its name, the launch hold carries no settled member, and the
// restated verdict thins instead of alternating
func TestExecuteTestRoundsSettledExhaustionSuppressesHoldSeats(t *testing.T) {
	// both passed SNST, so each owes MNST and the gate counts both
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
	for tickRound := int64(1); tickRound <= 2; tickRound++ {
		tick := mustTick(t, module, spec)
		selected, _, err := module.selectReady(nil, tick, mnst, discovered)
		if err != nil {
			t.Fatalf("selectReady tick %d: %v", tickRound, err)
		}
		if _, _, err := module.executeTestRounds(nil, tick, mnst, discovered, selected); err != nil {
			t.Fatalf("executeTestRounds tick %d: %v", tickRound, err)
		}
		var n1Rows []PlannedAction
		for _, record := range cluster.recorded {
			for _, node := range record.Nodes {
				if node.Hostname == "n1" {
					n1Rows = append(n1Rows, record)
				}
			}
		}
		if len(n1Rows) != 1 || n1Rows[0].TransitionType != pipeline.NodeTransitionPhaseFailed {
			t.Fatalf("n1 rows after tick %d = %+v, want exactly the FAILED story and never a wait", tickRound, n1Rows)
		}
	}
	// the wait stays truthful for the member actually waiting
	if record := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseSkipped); record == nil ||
		len(record.Nodes) != 1 || record.Nodes[0].Hostname != "n2" {
		t.Errorf("recorded = %+v, want n2's wait row alone", cluster.recorded)
	}
}

// a record-flush failure stops its batch without a stopping action in the
// error chain; the report's accounting must still blame the flushed records'
// nodes, or the batch's action_failed raise carries no hostnames and reads
// as a clear
func TestExecuteTestRoundsFlushFailureBlamesRecordedNodes(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2")
	cluster.nodeIDs = map[string]string{"n1": "d-n1", "n2": "d-n2"}
	cluster.recordErr = errBoom
	module, tick, phase := engineFixture(t, cluster)

	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Resolving},
	}}
	selected := &SelectResult{
		Phase: "SNST",
		Withheld: []GroupReadiness{{
			Group: "dom1", Blockers: []string{"n2"},
			HoldReasons: map[string]string{"n2": "temporarily unavailable"},
			Summary:     "waiting on 1 member(s)", Members: []string{"n1"}, EffectiveQuorum: 2,
		}},
		HoldRecords: waitRecords(phase, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}}, pipeline.ReasonCodeNone, "waiting on 1 member(s)"),
	}
	_, conditions, err := module.executeTestRounds(nil, tick, phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	blamed := false
	for _, condition := range conditions {
		if condition.Kind != conditionActionFailed || condition.Clearing() {
			continue
		}
		if slices.Contains(condition.Hostnames, "n1") {
			blamed = true
		}
	}
	if !blamed {
		t.Errorf("conditions = %+v, want the flush failure's raise naming the record's nodes", conditions)
	}
}

// an exclusion in the shortfall keeps the scarcity raise standing even
// beside parked members: a repair or an override can still answer it, so the
// all-parked clear must not speak for a group the gate thinned
func TestExecuteTestRoundsExclusionThinnedParkKeepsScarcityRaise(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withTestStatus("st/mnst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.nodeIDs["n3"] = "d-n3"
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
	discovered.Nodes = append(discovered.Nodes, NodeClassification{
		NodeRef:       NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3", Domain: "dom1"},
		Group:         "dom1",
		Launchability: NonLaunchable,
	})
	// a hand-built readiness isolates executeTestRounds' own all-parked
	// judgment from the gate
	selected := &SelectResult{Phase: "MNST", Withheld: []GroupReadiness{
		{Group: "dom1", EffectiveQuorum: 3, Members: []string{"n1", "n2"}},
	}}
	_, conditions, err := module.executeTestRounds(nil, mustTick(t, module, spec), mnst, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if scarcity := conditionsByKind(conditions, conditionInsufficientNodes); len(scarcity) != 0 {
		t.Errorf("scarcity = %+v, want the tick silent so the gate's raise stands over the exclusion", scarcity)
	}
	reviews := conditionsByKind(gateConditionsAt(t, module, spec, mnst, discovered), conditionGroupNeedsReview)
	if len(reviews) != 1 || reviews[0].Clearing() {
		t.Errorf("gate reviews = %+v, want the park's raise standing beside the scarcity raise", reviews)
	}
}

// the destination label on a graduating pass names the vocabulary every
// other touchless_node_transitions label uses: a role, never a phase name
func TestObserveTickMetricsNonTerminalDestinationNamesTheRole(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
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
	_, _, err = module.executeTestRounds(nil, mustTick(t, module, spec), snst, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	for _, m := range cluster.metrics {
		if m.Name != "touchless_node_transitions" || m.Labels["result"] != "passed" {
			continue
		}
		// SNST's on_pass moves to MNST, whose role is "screening" — the same
		// vocabulary a failure's destination role already uses, never MNST
		// the phase name
		if m.Labels["destination"] != "screening" {
			t.Errorf("destination = %q, want the role \"screening\", not the phase name", m.Labels["destination"])
		}
	}
}

// an excluded member's review is the gate's, beside a settlement only one
// counted peer reached: n3 stays due, so the group's shortfall is still owed
// and the gate still withholds it
func TestExecuteTestRoundsExcludedCanceledMemberSurvivesCountedDeparture(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1})
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["min_nodes"] = 3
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
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: NonLaunchable},
		{NodeRef: NodeRef{Hostname: "n3", DatacenterNodeID: "d-n3", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
	}}
	tick := mustTick(t, module, spec)
	selected, gate, err := module.selectReady(nil, tick, phase, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("selected = %+v, want dom1 withheld: n2's exclusion owes nothing, n3 is the only reason the group stays withheld", selected.Withheld)
	}
	if _, _, err := module.executeTestRounds(nil, tick, phase, discovered, selected); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if review := reviewConditionFor(gate, "dom1"); review == nil || review.Clearing() || !slices.Equal(review.Hostnames, []string{"n2"}) {
		t.Errorf("gate conditions = %+v, want n2's cancel review raised", gate)
	}
}

// a counted member still owing an upstream phase's work is coming, and a
// coming member can still fill its group: insufficient_nodes raises nothing,
// so the flush clears a standing raise. selected comes from the real
// select→execute plumbing
func TestExecuteTestRoundsUpstreamComingMemberRaisesNoInsufficientNodes(t *testing.T) {
	dict := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix", "healthy", "rma"}),
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}, "rma": "never"},
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suite": "snst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suite": "mnst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "history"},
			},
			map[string]any{
				"name": "WLST", "role": "screening",
				"suite": "wlst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "rma"}},
			},
		},
	}
	// floater is located, in repair within its window — a vanished
	// participant (no role) is ignored everywhere, including here
	cluster := newFakeCluster().
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		withRole("breakfix", "floater")
	cluster.groups["floater"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("floater", "dom1", workflow.Now(ctx))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		discovered := engineDiscoveryFor("WLST", "n1")
		selected, _, err := module.selectReady(ctx, tick, wlst, discovered)
		if err != nil {
			return err
		}
		if len(selected.Withheld) != 1 {
			return fmt.Errorf("selected = %+v, want dom1 withheld over the coming floater", selected.Withheld)
		}
		_, conditions, err := module.executeTestRounds(ctx, tick, wlst, discovered, selected)
		if err != nil {
			return err
		}
		if scarcity := conditionsByKind(conditions, conditionInsufficientNodes); len(scarcity) != 0 {
			return fmt.Errorf("scarcity = %+v, want silence while an upstream member is still coming", scarcity)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// a consume failure leaves the tick standing and the approval active: the
// failure rides the outcome like every effect failure, nothing is marked
// used, and the next tick's snapshot still carries the approval
func TestExecuteTestRoundsCollectsConsumeFailure(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	cluster.consumeErr = errBoom
	cluster.thresholdOverridesByPhase = map[pipeline.PhaseType]map[string]thresholdOverride{
		"SNST": {"dom1": {ID: 7, MinNodes: 2}},
	}
	module, spec, phase := engineFixture(t, cluster)
	selected := engineSelect(2, "n1", "n2")
	selected.thresholdOverridesByGroup = map[string]thresholdOverride{"dom1": {ID: 7, MinNodes: 2}}
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	found := false
	for _, message := range outcome.Errors {
		if strings.Contains(message, "boom") {
			found = true
		}
	}
	if !found {
		t.Errorf("outcome.Errors = %v, want the consume failure collected as tick data", outcome.Errors)
	}
	if len(cluster.consumed) != 0 {
		t.Errorf("consumed = %v, want nothing marked used past a failed consume", cluster.consumed)
	}
	if _, active := cluster.thresholdOverridesByPhase["SNST"]["dom1"]; !active {
		t.Error("approval left the active snapshot despite the failed consume")
	}
}

// the up-front evidence read every phase takes before planning fails the
// tick outright: a phase must never plan or act on a partial read
func TestExecuteTestRoundsFailsOnEvidenceReadError(t *testing.T) {
	cluster := newFakeCluster()
	cluster.evidenceErr = errBoom
	module, spec, phase := engineFixture(t, cluster)
	if _, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2")); !errors.Is(err, errBoom) {
		t.Errorf("executeTestRounds = %v, want the evidence read failure surfaced", err)
	}
}

// a failed metric increment is an observation, not an effect: it joins the
// collected failures but never stops the batch it is counting
func TestExecuteTestRoundsCollectsMetricFailureWithoutBlockingTheLaunch(t *testing.T) {
	cluster := newFakeCluster()
	cluster.metricErr = errBoom
	module, spec, phase := engineFixture(t, cluster)
	outcome, _, err := module.executeTestRounds(nil, retick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	found := false
	for _, message := range outcome.Errors {
		if strings.Contains(message, "boom") {
			found = true
		}
	}
	if !found {
		t.Errorf("outcome.Errors = %v, want the metric failure collected as tick data", outcome.Errors)
	}
	if len(outcome.Launched) == 0 {
		t.Errorf("launched = %v, want the batch dispatched despite the failed counter", outcome.Launched)
	}
}

// a group a blocking hold still keeps must never have its standing
// insufficient_nodes raise cleared, whatever else settles this tick; due n2
// is what makes the shortfall news
func TestExecuteTestRoundsBlockingHoldSuppressesDepartureClearDespiteSettledPeer(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	module := New(cluster.deps())
	root := engineRootDict()
	root["phases"].([]any)[0].(map[string]any)["min_nodes"] = 3
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	discovered := &DiscoverResult{Phase: "SNST", Nodes: []NodeClassification{
		{NodeRef: NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "n2", DatacenterNodeID: "d-n2", Domain: "dom1"}, Group: "dom1", Launchability: Launchable},
		{NodeRef: NodeRef{Hostname: "stuck", DatacenterNodeID: "d-stuck", Domain: "dom1"}, Group: "dom1", Launchability: Resolving, Reason: "temporarily unavailable"},
	}}
	tick := mustTick(t, module, spec)
	selected, sconds, err := module.selectReady(nil, tick, phase, discovered)
	if err != nil {
		t.Fatalf("selectReady: %v", err)
	}
	if len(selected.Withheld) != 1 {
		t.Fatalf("selected = %+v, want dom1 withheld over the blocking hold", selected.Withheld)
	}
	_, oconds, err := module.executeTestRounds(nil, tick, phase, discovered, selected)
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	// a real script accumulates every primitive's conditions before flushing;
	// the gate's own raise must survive execute's departure judgment untouched
	conditions := append(append([]NotificationCondition{}, sconds...), oconds...)
	var raised, cleared bool
	for _, condition := range conditionsByKind(conditions, conditionInsufficientNodes) {
		if condition.Group != "dom1" {
			continue
		}
		if condition.Clearing() {
			cleared = true
		} else {
			raised = true
		}
	}
	if !raised || cleared {
		t.Errorf("conditions = %+v, want insufficient_nodes standing raised (from the gate) and no departure clear over it", conditions)
	}
}

// an all-parked withheld group with an upstream-coming member must not
// raise insufficient_nodes at all: a genuinely coming member's group stays
// silent, never scarce
func TestExecuteTestRoundsAllParkedWithUpstreamComingMemberRaisesNoInsufficientNodes(t *testing.T) {
	dict := map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"bindings":    testBindings([]string{"screening"}, []string{"breakfix", "healthy", "rma"}),
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}, "rma": "never"},
		"suites": map[string]any{
			"snst": map[string]any{"script_name": "st", "workflow_name": "snst"},
			"mnst": map[string]any{"script_name": "st", "workflow_name": "mnst"},
			"wlst": map[string]any{"script_name": "st", "workflow_name": "wlst"},
		},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "screening",
				"suite": "snst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "history"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "credit"}},
			},
			map[string]any{
				"name": "MNST", "role": "screening",
				"suite": "mnst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "history"},
			},
			map[string]any{
				"name": "WLST", "role": "screening",
				"suite": "wlst", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "rma"}},
			},
		},
	}
	// floater is located, in repair within its window — a vanished
	// participant (no role) is ignored everywhere, including here
	cluster := newFakeCluster().
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/wlst", "d-n1", nodeTestStatus{LatestEvent: EventCanceled, NumberOfRuns: 1}).
		withRole("breakfix", "floater")
	cluster.groups["floater"] = "dom1"
	module := New(cluster.deps())
	spec, err := module.resolveSpec(dict)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	wlst, err := spec.phaseByName("WLST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	wf := func(ctx workflow.Context) error {
		cluster.participation = nil
		cluster.seedParticipant("floater", "dom1", workflow.Now(ctx))
		tick, err := module.beginTick(ctx, spec, liveScope(t), false)
		if err != nil {
			return err
		}
		discovered := engineDiscoveryFor("WLST", "n1")
		selected, _, err := module.selectReady(ctx, tick, wlst, discovered)
		if err != nil {
			return err
		}
		if len(selected.Withheld) != 1 {
			return fmt.Errorf("selected = %+v, want dom1 withheld over the coming floater", selected.Withheld)
		}
		_, conditions, err := module.executeTestRounds(ctx, tick, wlst, discovered, selected)
		if err != nil {
			return err
		}
		if scarcity := conditionsByKind(conditions, conditionInsufficientNodes); len(scarcity) != 0 {
			return fmt.Errorf("conditions = %+v, want no insufficient_nodes condition: n1 is all-parked (canceled) but the floater is still coming", scarcity)
		}
		return nil
	}
	env.RegisterWorkflow(wf)
	env.ExecuteWorkflow(wf)
	if err := env.GetWorkflowError(); err != nil {
		t.Error(err)
	}
}

// performLockstep runs the batches through a tick's perform stage, the way a
// phase pass delivers them
func performLockstep(t *testing.T, cluster *fakeCluster, batches ...[]PlannedAction) *tickRun {
	t.Helper()
	run := lockstepRun(t, cluster, batches...)
	if err := run.performBatches(nil); err != nil {
		t.Fatalf("performBatches: %v", err)
	}
	return run
}

// lockstepRun builds a tick positioned at the perform stage over the batches
func lockstepRun(t *testing.T, cluster *fakeCluster, batches ...[]PlannedAction) *tickRun {
	t.Helper()
	module, tick, phase := engineFixture(t, cluster)
	run := &tickRun{
		m: module, tick: tick, phase: phase,
		outcome: newPhaseOutcome(),
		groups:  map[string]*groupTick{},
	}
	for _, stage := range tickStageOrder {
		if stage == stagePerformBatches {
			break
		}
		if err := run.enterStage(stage); err != nil {
			t.Fatalf("enterStage(%s): %v", stage, err)
		}
	}
	for i, actions := range batches {
		label := fmt.Sprintf("b%d", i+1)
		run.batches = append(run.batches, groupBatch{label: label, actions: actions, groups: []string{label}})
	}
	return run
}

func moveBatch(host, role string) []PlannedAction {
	node := []NodeRef{{DatacenterNodeID: "d-" + host, Hostname: host}}
	return []PlannedAction{
		newRecordAction(pipeline.PhaseSNST, node, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "phase SNST failed"),
		newMoveAction(pipeline.PhaseSNST, node, role, "routing to repair"),
		newRecordAction(pipeline.PhaseSNST, node, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "routed to repair"),
	}
}

func TestPerformBatchesSendsAllMovesInOneMoveGroupsCall(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		perform func(*testing.T, *fakeCluster, ...[]PlannedAction) *tickRun
		// every batch's observation lands before the shared call and each receipt after it
		want []string
	}{
		{"phase-wide records", performLockstep, []string{"record:2", "move:n1>breakfix", "move:n2>breakfix", "record:1", "record:1"}},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster()
			run := tc.perform(t, cluster, moveBatch("n1", "breakfix"), moveBatch("n2", "breakfix"))

			if len(cluster.moveGroupCalls) != 1 || len(cluster.moveGroupCalls[0]) != 2 {
				t.Fatalf("MoveGroups calls = %+v, want one call carrying both groups' moves", cluster.moveGroupCalls)
			}
			if got := cluster.calls[len(cluster.calls)-len(tc.want):]; !reflect.DeepEqual(got, tc.want) {
				t.Errorf("call order = %v, want %v", got, tc.want)
			}
			for i, execution := range run.outcome.Executions {
				if execution.Failed != nil || len(execution.Performed) != 3 {
					t.Errorf("batch %d: failed = %+v performed = %d, want a clean run of all three actions", i, execution.Failed, len(execution.Performed))
				}
			}
		})
	}
}

func TestPerformBatchesFailedMoveStopsOnlyItsBatch(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveFailures = map[string]error{"n2": errBoom}
	run := performLockstep(t, cluster, moveBatch("n1", "breakfix"), moveBatch("n2", "breakfix"))

	if len(cluster.moveGroupCalls) != 1 {
		t.Fatalf("MoveGroups calls = %d, want one", len(cluster.moveGroupCalls))
	}
	healthy, failed := run.outcome.Executions[0], run.outcome.Executions[1]
	if healthy.Failed != nil || len(healthy.Performed) != 3 {
		t.Errorf("healthy batch: failed = %+v performed = %d, want it to continue past its sibling's failure", healthy.Failed, len(healthy.Performed))
	}
	if failed.Failed == nil || failed.Failed.Action.Kind != ActionMove || !strings.Contains(failed.Failed.Cause, errBoom.Error()) {
		t.Fatalf("failed batch = %+v, want the move failed with its cause", failed.Failed)
	}
	if len(failed.Skipped) != 1 || failed.Skipped[0].Kind != ActionRecord {
		t.Errorf("failed batch skipped = %+v, want the receipt skipped", failed.Skipped)
	}
	if run.group("b1").failed || !run.group("b2").failed {
		t.Errorf("batch marks = %v / %v, want only the failed batch marked", run.group("b1").failed, run.group("b2").failed)
	}
	// n1's receipt landed, n2's did not: two observations and one receipt
	if len(cluster.recorded) != 3 {
		t.Errorf("recorded %d rows, want 3: both observations and only the succeeded group's receipt", len(cluster.recorded))
	}
}

func TestPerformBatchesRejectedMoveAttributesRejectedNodes(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveRejections = map[string]string{"n2": "GPU under investigation"}
	run := performLockstep(t, cluster, moveBatch("n1", "breakfix"), moveBatch("n2", "breakfix"))

	if run.outcome.Executions[0].Failed != nil {
		t.Errorf("healthy batch failed = %+v, want none", run.outcome.Executions[0].Failed)
	}
	failed := run.outcome.Executions[1].Failed
	if failed == nil || failed.Rejected["n2"] != "GPU under investigation" || failed.Action.Kind != ActionMove {
		t.Fatalf("failed = %+v, want the move attributed with n2's rejection reason", failed)
	}
}

// conditionsAfterPerform runs the tick's remaining stages over a performed run
// and answers the conditions its failures raised
func conditionsAfterPerform(t *testing.T, run *tickRun) []NotificationCondition {
	t.Helper()
	if err := run.enterStage(stageConsumeThresholdOverrides); err != nil {
		t.Fatalf("enterStage: %v", err)
	}
	if err := run.deriveTickConditions(&SelectResult{}); err != nil {
		t.Fatalf("deriveTickConditions: %v", err)
	}
	return run.conditions
}

func TestPerformBatchesRaisesOneMoveFailedPerPhase(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.moveFailures = map[string]error{
		"n1": scriptFailure("add to resv_screening failed"),
		"n2": scriptFailure("add to resv_screening failed"),
		"n3": scriptFailure("drain failed"),
	}
	run := performLockstep(t, cluster, moveBatch("n1", "screening"), moveBatch("n2", "screening"), moveBatch("n3", "screening"), moveBatch("n4", "screening"))
	conditions := conditionsAfterPerform(t, run)

	moveFailed := conditionsByKind(conditions, conditionMoveFailed)
	if len(moveFailed) != 1 || len(conditions) != 1 {
		t.Fatalf("conditions = %+v, want exactly one move_failed for the phase", conditions)
	}
	raised := moveFailed[0]
	if raised.Group != moveBatchLabel {
		t.Errorf("group = %q, want the phase-level label %q", raised.Group, moveBatchLabel)
	}
	if want := []string{"n1", "n2", "n3"}; !slices.Equal(raised.Hostnames, want) {
		t.Errorf("hostnames = %v, want the union of the failed groups' nodes %v", raised.Hostnames, want)
	}
	for _, want := range []string{"add to resv_screening failed: b1, b2 (2 nodes)", "drain failed: b3 (1 node)"} {
		if !strings.Contains(raised.Reason, want) {
			t.Errorf("reason = %q, want it to name %q", raised.Reason, want)
		}
	}
	if got := strings.Count(raised.Reason, "scontrol: invalid node"); got != 1 {
		t.Errorf("reason = %q, quotes the shared output %d times, want once", raised.Reason, got)
	}
	// isolation is untouched: each failed group is still quarantined alone
	for _, label := range []string{"b1", "b2", "b3"} {
		if !run.group(label).failed {
			t.Errorf("group %s not marked failed", label)
		}
	}
	if run.group("b4").failed {
		t.Error("group b4 marked failed, want it to run clean")
	}
}

func TestPerformBatchesMoveFailedKeepsEarlierTicksNodes(t *testing.T) {
	t.Parallel()
	failTick := func(cluster *fakeCluster, host string) []NotificationCondition {
		cluster.moveFailures = map[string]error{host: scriptFailure("add to resv_screening failed")}
		return conditionsAfterPerform(t, performLockstep(t, cluster, moveBatch(host, "screening")))
	}
	first := conditionsByKind(failTick(newFakeCluster(), "n1"), conditionMoveFailed)
	if len(first) != 1 {
		t.Fatalf("first tick conditions = %+v, want one move_failed", first)
	}
	// the open notice from the first tick stands when the second tick's group fails
	second := conditionsByKind(failTick(newFakeCluster().seedStanding(first[0]), "n2"), conditionMoveFailed)
	if len(second) != 1 || !slices.Equal(second[0].Hostnames, []string{"n1", "n2"}) {
		t.Errorf("second tick conditions = %+v, want the one open notice to list both ticks' nodes", second)
	}
}

func TestMoveFailedConditionUnionsLargeSetsOnce(t *testing.T) {
	t.Parallel()
	const standingCount, newCount, overlap = 10000, 1000, 400
	hostname := func(i int) string { return fmt.Sprintf("n%05d", i) }
	var standingHosts []string
	for i := range standingCount {
		standingHosts = append(standingHosts, hostname(i))
	}
	standing := raiseCondition(conditionMoveFailed, pipeline.PhaseSNST, moveBatchLabel, standingHosts, "earlier")
	// the new failures reach back into the standing set by overlap nodes
	var nodes []NodeRef
	for i := standingCount - overlap; i < standingCount-overlap+newCount; i++ {
		nodes = append(nodes, NodeRef{Hostname: hostname(i)})
	}
	failed := &FailedAction{Action: PlannedAction{Kind: ActionMove, Nodes: nodes}, script: &moveScriptError{step: "drain failed"}}
	got := moveFailedCondition(pipeline.PhaseSNST, []strandedMove{{groups: []string{"g"}, failed: failed}}, []NotificationCondition{standing})

	if want := standingCount - overlap + newCount; len(got.Hostnames) != want {
		t.Fatalf("hostnames = %d, want %d distinct nodes", len(got.Hostnames), want)
	}
	if !slices.IsSorted(got.Hostnames) || got.Hostnames[0] != hostname(0) || got.Hostnames[len(got.Hostnames)-1] != hostname(standingCount-overlap+newCount-1) {
		t.Errorf("hostnames = %v ... %v, want the sorted union", got.Hostnames[0], got.Hostnames[len(got.Hostnames)-1])
	}
}

func TestPerformBatchesChunkTransportFailureRaisesOnce(t *testing.T) {
	t.Parallel()
	hosts := []string{"n1", "n2", "n3", "n4"}
	slurmFake := &fakeSlurm{scriptErr: errors.New("connection lost")}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests(hosts...))
	cluster := newFakeCluster()
	cluster.moveFailures = map[string]error{}
	var batches [][]PlannedAction
	for i, host := range hosts {
		cluster.moveFailures[host] = results[i].Err
		batches = append(batches, moveBatch(host, "screening"))
	}
	run := performLockstep(t, cluster, batches...)
	conditions := conditionsAfterPerform(t, run)

	moveFailed := conditionsByKind(conditions, conditionMoveFailed)
	if len(moveFailed) != 1 || len(conditions) != 1 {
		t.Fatalf("conditions = %+v, want one move_failed for the chunk's %d groups", conditions, len(hosts))
	}
	if !slices.Equal(moveFailed[0].Hostnames, hosts) {
		t.Errorf("hostnames = %v, want every group's node %v", moveFailed[0].Hostnames, hosts)
	}
	if got := strings.Count(moveFailed[0].Reason, "connection lost"); got != 1 {
		t.Errorf("reason = %q, names the shared cause %d times, want once", moveFailed[0].Reason, got)
	}
}

func TestPerformBatchesLandedMoveClearsStandingMovesBlocked(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster().seedStanding(raiseCondition(conditionMovesBlocked, pipeline.PhaseSNST, movesBlockedLabel, []string{"n9"}, movesBlockedReason))
	run := performLockstep(t, cluster, moveBatch("n1", "breakfix"))
	conditions := conditionsAfterPerform(t, run)

	cleared := conditionsByKind(conditions, conditionMovesBlocked)
	if len(cleared) != 1 || !cleared[0].Clearing() {
		t.Errorf("conditions = %+v, want one moves_blocked clear: a batched move got past the host lookup", conditions)
	}
}

// shortPlacement answers fewer results than it got requests
type shortPlacement struct{ PlacementCapability }

func (shortPlacement) MoveGroups(workflow.Context, []moveRequest) []moveResult {
	return make([]moveResult, 1)
}

func TestMoveGroupsReportsTheRealResultCount(t *testing.T) {
	t.Parallel()
	results := moveGroups(nil, shortPlacement{newFakeCluster()}, moveRequests("n1", "n2", "n3"))
	if len(results) != 3 {
		t.Fatalf("results = %d, want one failure per request", len(results))
	}
	for i, result := range results {
		if result.Err == nil || !strings.Contains(result.Err.Error(), "placement answered 1 results for 3 move requests") {
			t.Errorf("result %d error = %v, want the count the placement really answered", i, result.Err)
		}
	}
}

func TestPerformBatchesRejectedMoveStaysActionFailedPerGroup(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.moveRejections = map[string]string{"n1": "GPU under investigation", "n2": "GPU under investigation"}
	run := performLockstep(t, cluster, moveBatch("n1", "breakfix"), moveBatch("n2", "breakfix"), moveBatch("n3", "breakfix"))
	conditions := conditionsAfterPerform(t, run)

	if moved := conditionsByKind(conditions, conditionMoveFailed); len(moved) != 0 {
		t.Errorf("conditions = %+v, want no move_failed: a veto never ran the move", moved)
	}
	var groups []string
	for _, condition := range conditionsByKind(conditions, conditionActionFailed) {
		groups = append(groups, condition.Group)
	}
	slices.Sort(groups)
	if want := []string{"b1", "b2"}; !slices.Equal(groups, want) {
		t.Errorf("action_failed groups = %v, want one per rejected group %v", groups, want)
	}
}

func TestPerformBatchesFailureBeforeTheScriptStaysActionFailed(t *testing.T) {
	t.Parallel()
	hosts := []string{"n1", "n2"}
	slurmFake := &fakeSlurm{invocationErr: errors.New("no scontrol on path")}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests(hosts...))
	cluster := newFakeCluster()
	cluster.moveFailures = map[string]error{}
	var batches [][]PlannedAction
	for i, host := range hosts {
		if results[i].Err == nil {
			t.Fatalf("result %d = %+v, want the invocation failure", i, results[i])
		}
		cluster.moveFailures[host] = results[i].Err
		batches = append(batches, moveBatch(host, "screening"))
	}
	run := performLockstep(t, cluster, batches...)
	conditions := conditionsAfterPerform(t, run)

	if moved := conditionsByKind(conditions, conditionMoveFailed); len(moved) != 0 {
		t.Errorf("conditions = %+v, want no move_failed: no script ever ran, so nothing is stranded", moved)
	}
	var groups []string
	for _, condition := range conditionsByKind(conditions, conditionActionFailed) {
		groups = append(groups, condition.Group)
	}
	slices.Sort(groups)
	if want := []string{"b1", "b2"}; !slices.Equal(groups, want) {
		t.Errorf("action_failed groups = %v, want one per failed group %v", groups, want)
	}
}

// Standing re-reads a raised key through parseConditionKey, and a clear only
// finds its raise when the engine-minted label survives that round trip
func TestMoveBatchLabelRoundTripsThroughTheConditionKey(t *testing.T) {
	t.Parallel()
	raised := raiseCondition(conditionMoveFailed, pipeline.PhaseSNST, moveBatchLabel, []string{"n1"}, "reason")
	kind, group, err := parseConditionKey(raised.key(), pipeline.PhaseSNST)
	if err != nil || kind != conditionMoveFailed || group != moveBatchLabel {
		t.Errorf("parseConditionKey(%q) = %s, %q, %v; want the kind and label back", raised.key(), kind, group, err)
	}
}

func TestPerformBatchesBatchWithTwoMovesTakesTwoRoundsInOrder(t *testing.T) {
	cluster := newFakeCluster()
	node := func(host string) []NodeRef { return []NodeRef{{DatacenterNodeID: "d-" + host, Hostname: host}} }
	run := performLockstep(t, cluster,
		[]PlannedAction{
			newMoveAction(pipeline.PhaseMNST, node("n1"), "multi_rack", "graduated MNST"),
			newMoveAction(pipeline.PhaseMNST, node("n2"), "breakfix", "failed MNST"),
		},
		moveBatch("n3", "breakfix"),
	)

	if len(cluster.moveGroupCalls) != 2 {
		t.Fatalf("MoveGroups calls = %+v, want two rounds", cluster.moveGroupCalls)
	}
	first, second := cluster.moveGroupCalls[0], cluster.moveGroupCalls[1]
	if len(first) != 2 || first[0].Role != "multi_rack" || first[1].Hostnames[0] != "n3" {
		t.Errorf("first round = %+v, want the first batch's pass-forward move and n3's move", first)
	}
	if len(second) != 1 || second[0].Role != "breakfix" || second[0].Hostnames[0] != "n2" {
		t.Errorf("second round = %+v, want the first batch's second move alone", second)
	}
	for i, execution := range run.outcome.Executions {
		if execution.Failed != nil {
			t.Errorf("batch %d failed = %+v", i, execution.Failed)
		}
	}
}

func TestPerformBatchesBatchWithoutMovesRunsUnchanged(t *testing.T) {
	cluster := newFakeCluster()
	node := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	records := []PlannedAction{
		newRecordAction(pipeline.PhaseSNST, node, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "phase SNST failed"),
	}
	run := performLockstep(t, cluster, records, moveBatch("n2", "breakfix"))

	if first := run.outcome.Executions[0]; first.Failed != nil || len(first.Performed) != 1 {
		t.Errorf("move-free batch: failed = %+v performed = %d, want its record written", first.Failed, len(first.Performed))
	}
	if len(cluster.moveGroupCalls) != 1 || len(cluster.moveGroupCalls[0]) != 1 {
		t.Errorf("MoveGroups calls = %+v, want one call for the other batch's move alone", cluster.moveGroupCalls)
	}
}

func TestPerformBatchesCorruptPlanPerformsNothing(t *testing.T) {
	cluster := newFakeCluster()
	good := moveBatch("n1", "breakfix")
	corrupt := append(moveBatch("n2", "breakfix"), PlannedAction{Kind: ActionRecord, Phase: pipeline.PhaseSNST})
	run := performLockstep(t, cluster, good, corrupt)

	if run.outcome.Executions[0].Failed != nil {
		t.Errorf("good batch failed = %+v, want it to run past its sibling's corrupt plan", run.outcome.Executions[0].Failed)
	}
	bad := run.outcome.Executions[1]
	if bad.Failed == nil || len(bad.Performed) != 0 || len(bad.Skipped) != len(corrupt) {
		t.Errorf("corrupt batch = %+v, want every action skipped and none performed", bad)
	}
}

func dispatchLaunch(workflowName, label string, stagger int, hosts ...string) PlannedAction {
	nodes := make([]NodeRef, len(hosts))
	for i, host := range hosts {
		nodes[i] = NodeRef{DatacenterNodeID: "d-" + host, Hostname: host}
	}
	return newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, nodes, "st", workflowName, label, 1, stagger, nil, nil, nil)
}

// every dispatch batch's launches ride one call, in batch then suite order,
// after the records and before the moves
func TestPerformBatchesSendsOneLaunchCallPerPhase(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	performLockstep(t, cluster,
		moveBatch("n9", "breakfix"),
		[]PlannedAction{dispatchLaunch("smoke", "b2", 30, "n1"), dispatchLaunch("full", "b2", 30, "n1")},
		[]PlannedAction{dispatchLaunch("smoke", "b3", 30, "n2")},
	)

	if len(cluster.launchCalls) != 1 {
		t.Fatalf("launch calls = %d, want one for the phase", len(cluster.launchCalls))
	}
	call := cluster.launchCalls[0]
	var got []string
	for _, req := range call.requests {
		got = append(got, req.Group+"/"+req.TestWorkflowName)
	}
	if want := []string{"b2/smoke", "b2/full", "b3/smoke"}; !slices.Equal(got, want) {
		t.Errorf("requests = %v, want %v", got, want)
	}
	if call.staggerSeconds != 30 {
		t.Errorf("stagger = %d, want the phase's 30s", call.staggerSeconds)
	}
	want := []string{"record:1", "launch:n1:st/smoke", "launch:n1:st/full", "launch:n2:st/smoke", "move:n9>breakfix"}
	at := slices.Index(cluster.calls, want[0])
	if at < 0 || at+len(want) > len(cluster.calls) || !reflect.DeepEqual(cluster.calls[at:at+len(want)], want) {
		t.Errorf("call order = %v, want %v in sequence", cluster.calls, want)
	}
}

// each result kind books to its own batch, and a start that may have
// happened fails its batch and records the uncertainty
func TestPerformBatchesBooksEachLaunchResult(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                       string
		arrange                    func(*fakeCluster)
		performed, skipped, failed int
		receipt                    pipeline.NodeTransitionType
		reason                     string
		launched                   []string
	}{
		{"launched", func(*fakeCluster) {}, 1, 0, 0, pipeline.NodeTransitionPhaseStarted, "started SNST", []string{"n1", "n2"}},
		{"partial", func(f *fakeCluster) { f.blockedHosts = map[string]bool{"n2": true} }, 1, 0, 0, pipeline.NodeTransitionPhaseStarted, "started SNST", []string{"n1"}},
		{"refused", func(f *fakeCluster) { f.refuseLaunches = true }, 0, 1, 0, pipeline.NodeTransitionPhaseSkipped, "launch refused: gate refused", nil},
		{"errored", func(f *fakeCluster) { f.launchErr = errBoom }, 0, 0, 1, pipeline.NodeTransitionPhaseErrored, "launch failed: launch SNST (st/snst) for group b1: boom", nil},
		{"unknown", func(f *fakeCluster) { f.unknownHosts = map[string]bool{"n1": true} }, 0, 0, 1, pipeline.NodeTransitionPhaseErrored, "launch call failed, outcome unknown; the test may have started: start timed out", []string{"n1", "n2"}},
		{"count mismatch", func(f *fakeCluster) { f.shortLaunchAnswer = true }, 0, 0, 1, pipeline.NodeTransitionPhaseErrored, "launch call failed, outcome unknown; the test may have started: launch call answered 0 results for 1 requests", []string{"n1", "n2"}},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cluster := newFakeCluster()
			tc.arrange(cluster)
			run := performLockstep(t, cluster, []PlannedAction{dispatchLaunch("snst", "b1", 1, "n1", "n2")})

			execution := run.outcome.Executions[0]
			if len(execution.Performed) != tc.performed || len(execution.Skipped) != tc.skipped || (execution.Failed != nil) != (tc.failed > 0) {
				t.Errorf("performed = %d skipped = %d failed = %+v, want %d/%d/%d", len(execution.Performed), len(execution.Skipped), execution.Failed, tc.performed, tc.skipped, tc.failed)
			}
			receipt := recordWith(cluster.recorded, tc.receipt)
			if receipt == nil || receipt.Reason != tc.reason || receipt.NextPhase != pipeline.PhaseSNST {
				t.Fatalf("recorded = %+v, want a %s receipt %q", cluster.recorded, tc.receipt, tc.reason)
			}
			if !slices.Equal(run.outcome.Launched, tc.launched) {
				t.Errorf("launched = %v, want %v", run.outcome.Launched, tc.launched)
			}
		})
	}
}

// a suite's error no longer skips the suites after it, since they rode the same call
func TestPerformBatchesFailedLaunchLeavesLaterSuitesLaunched(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.launchErr = errBoom
	cluster.launchFailNodes = map[string]bool{"n1": true}
	run := performLockstep(t, cluster, []PlannedAction{dispatchLaunch("smoke", "b1", 1, "n1"), dispatchLaunch("full", "b1", 1, "n2")})

	execution := run.outcome.Executions[0]
	if len(execution.Performed) != 1 || execution.Performed[0].TestWorkflowName != "full" {
		t.Errorf("performed = %+v, want the later suite launched", execution.Performed)
	}
	if execution.Failed == nil || !slices.Equal(execution.Failed.failedHostnames(), []string{"n1"}) {
		t.Errorf("failed = %+v, want the batch failed on the errored launch's node", execution.Failed)
	}
	if !run.group("b1").failed {
		t.Error("batch not marked failed, want threshold-override consumption withheld")
	}
}

// every failed launch's nodes are named, which a joined *actionFailure would lose
func TestPerformBatchesFailureNamesEveryFailedLaunch(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.launchErr = errBoom
	cluster.unknownHosts = map[string]bool{"n2": true}
	run := performLockstep(t, cluster, []PlannedAction{dispatchLaunch("smoke", "b1", 1, "n1"), dispatchLaunch("full", "b1", 1, "n2")})

	failed := run.outcome.Executions[0].Failed
	if failed == nil || !slices.Equal(failed.failedHostnames(), []string{"n1", "n2"}) {
		t.Errorf("failed = %+v, want both the errored and the unknown launch's nodes", failed)
	}
}

func TestPerformBatchesBatchLaunchMarksTheEffect(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	run := performLockstep(t, cluster, []PlannedAction{dispatchLaunch("snst", "b1", 1, "n1")})
	if !run.tick.exec.takeEffected() {
		t.Error("effected = false, want the next population read fresh after a launch call")
	}
}

func TestPerformBatchesRefusesALaunchBatchCarryingOtherActions(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	mixed := append(moveBatch("n2", "breakfix"), dispatchLaunch("snst", "b2", 1, "n3"))
	run := performLockstep(t, cluster, []PlannedAction{dispatchLaunch("snst", "b1", 1, "n1")}, mixed)

	if len(cluster.launchCalls) != 1 || len(cluster.launchCalls[0].requests) != 1 || cluster.launchCalls[0].requests[0].Group != "b1" {
		t.Errorf("launch calls = %+v, want only the clean batch's launch sent", cluster.launchCalls)
	}
	// the leading observation still lands ahead of every effect
	refused := run.outcome.Executions[1]
	if refused.Failed == nil || len(refused.Performed) != 1 || len(refused.Skipped) != len(mixed)-1 {
		t.Errorf("mixed batch = %+v, want every action after its observation skipped and the batch failed", refused)
	}
}

func TestPerformBatchesRefusesLaunchesWithDifferingStaggers(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	run := performLockstep(t, cluster,
		[]PlannedAction{dispatchLaunch("snst", "b1", 1, "n1")},
		[]PlannedAction{dispatchLaunch("snst", "b2", 2, "n2")},
	)

	if len(cluster.launchCalls) != 0 {
		t.Errorf("launch calls = %+v, want none sent", cluster.launchCalls)
	}
	for i, execution := range run.outcome.Executions {
		if execution.Failed == nil || len(execution.Skipped) != 1 {
			t.Errorf("batch %d = %+v, want its launch skipped and the batch failed", i, execution)
		}
	}
}

// a start that may have happened holds its nodes as launched for the rest of
// the tick, so later phases judge them in flight
func TestExecuteTestRoundsUnknownLaunchCountsAsLaunchedThisTick(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.unknownHosts = map[string]bool{"n1": true}
	module, spec, phase := engineFixture(t, cluster)
	tick := retick(t, module, spec)

	if _, _, err := module.executeTestRounds(nil, tick, phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2")); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !tick.launchedAnywhere("n1") || !tick.launchedAnywhere("n2") {
		t.Error("launchedAnywhere = false, want every requested node of the unknown launch")
	}
	unknown := 0
	for _, metric := range cluster.metrics {
		if metric.Name == "touchless_launches_unknown" {
			unknown++
		}
	}
	if unknown != 1 {
		t.Errorf("touchless_launches_unknown = %d, want one per unknown launch", unknown)
	}
}
