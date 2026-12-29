// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// launchBatch is a group's observation followed by its launch; the receipt is
// planned from the launch's outcome
func launchBatch(group string, hostnames ...string) []PlannedAction {
	nodes := make([]NodeRef, 0, len(hostnames))
	for _, hostname := range hostnames {
		nodes = append(nodes, NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: group})
	}
	observation := newRecordAction(pipeline.PhaseSNST, nodes,
		pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseStatusSkipped, pipeline.ReasonCodeNone, "waiting")
	launch := newLaunchAction(pipeline.PhaseSNST, groupingUnitNode, nodes, "screen.star", "screen_wf", group, 1, 0, nil, nil, nil)
	return []PlannedAction{observation, launch}
}

// callKinds reduces the fake's call log to record and launch calls
func callKinds(calls []string) []string {
	var out []string
	for _, call := range calls {
		if strings.HasPrefix(call, "record:") || strings.HasPrefix(call, "launch:") {
			out = append(out, strings.Split(call, ":")[0]+":"+strings.Split(call, ":")[1])
		}
	}
	return out
}

func recordedTransitionsFor(cluster *fakeCluster, hostname string) []pipeline.NodeTransitionType {
	var out []pipeline.NodeTransitionType
	for _, record := range cluster.recorded {
		for _, node := range record.Nodes {
			if node.Hostname == hostname {
				out = append(out, record.TransitionType)
			}
		}
	}
	return out
}

func threeLaunchBatches() [][]PlannedAction {
	return [][]PlannedAction{launchBatch("g1", "n1"), launchBatch("g2", "n2"), launchBatch("g3", "n3")}
}

// every group's observation rides one write ahead of the first launch, and
// every receipt rides one write after the last
func TestPerformBatchesWritesObservationsAndReceiptsOncePerPhase(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	run := performLockstep(t, cluster, threeLaunchBatches()...)

	want := []string{"record:3", "launch:n1", "launch:n2", "launch:n3", "record:3"}
	if got := callKinds(cluster.calls); !reflect.DeepEqual(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	for i, execution := range run.outcome.Executions {
		if execution.Failed != nil {
			t.Errorf("batch %d failed: %+v", i, execution.Failed)
		}
	}
}

// a launch that failed gets the errored receipt, never the started one, while
// the other groups' started receipts land in the same write
func TestPerformBatchesFailedLaunchGetsNoStartedReceipt(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.launchErr = errBoom
	cluster.launchFailNodes = map[string]bool{"n2": true}
	run := performLockstep(t, cluster, threeLaunchBatches()...)

	for host, want := range map[string]pipeline.NodeTransitionType{
		"n1": pipeline.NodeTransitionPhaseStarted, "n2": pipeline.NodeTransitionPhaseErrored, "n3": pipeline.NodeTransitionPhaseStarted,
	} {
		got := recordedTransitionsFor(cluster, host)
		if len(got) != 2 || got[1] != want {
			t.Errorf("%s transitions = %v, want its receipt to be %s", host, got, want)
		}
	}
	if run.outcome.Executions[1].Failed == nil || run.outcome.Executions[0].Failed != nil || run.outcome.Executions[2].Failed != nil {
		t.Errorf("executions = %+v, want only the failed launch's group failed", run.outcome.Executions)
	}
}

// a failed observation write fails only its own group: that group's launch is
// skipped and every other group's observation and launch proceed
func TestPerformBatchesFailedObservationMarksOnlyItsBatch(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.recordErr = errBoom
	cluster.recordErrForHosts = map[string]bool{"n2": true}
	run := performLockstep(t, cluster, threeLaunchBatches()...)

	if got := cluster.launched(); !reflect.DeepEqual(got, []string{"n1", "n3"}) {
		t.Errorf("launched = %v, want every group but the one whose observation failed", got)
	}
	for i, wantFailed := range []bool{false, true, false} {
		if failed := run.outcome.Executions[i].Failed != nil; failed != wantFailed {
			t.Errorf("batch %d failed = %v, want %v", i, failed, wantFailed)
		}
		if marked := run.group(fmt.Sprintf("b%d", i+1)).failed; marked != wantFailed {
			t.Errorf("batch %d marked dirty = %v, want %v", i, marked, wantFailed)
		}
	}
}

// a failed receipt write marks only the group whose receipt it was
func TestPerformBatchesFailedReceiptMarksOnlyItsBatch(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	cluster.recordErr = errBoom
	cluster.recordErrForHosts = map[string]bool{"n2": true}
	// the middle group has no observation, so only its receipt meets the error
	batches := [][]PlannedAction{launchBatch("g1", "n1"), launchBatch("g2", "n2")[1:], launchBatch("g3", "n3")}
	run := performLockstep(t, cluster, batches...)

	for i, wantFailed := range []bool{false, true, false} {
		if failed := run.outcome.Executions[i].Failed != nil; failed != wantFailed {
			t.Errorf("batch %d failed = %v, want %v", i, failed, wantFailed)
		}
	}
	for _, host := range []string{"n1", "n3"} {
		if got := recordedTransitionsFor(cluster, host); len(got) != 2 || got[1] != pipeline.NodeTransitionPhaseStarted {
			t.Errorf("%s transitions = %v, want its started receipt landed", host, got)
		}
	}
}

// the next phase reads what this phase's receipts wrote, because the writes
// finish before the phase's perform stage returns
func TestPerformBatchesReceiptsVisibleToTheNextPhase(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	performLockstep(t, cluster, threeLaunchBatches()...)

	for _, host := range []string{"n1", "n2", "n3"} {
		if story := cluster.stories["d-"+host]; story.Transition != pipeline.NodeTransitionPhaseStarted {
			t.Errorf("%s story = %+v, want PHASE_STARTED written before the phase returned", host, story)
		}
	}
}

// a failed chunk call fails exactly the records with parts in it; the records
// whose chunks went out still land
func TestRecordTransitionsEachFailedChunkFailsOnlyItsRecords(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{err: errBoom, errOnWrite: 1}
	nodes := func(prefix string, n int) []NodeRef {
		out := make([]NodeRef, n)
		for i := range out {
			out[i] = NodeRef{DatacenterNodeID: fmt.Sprintf("d-%s%d", prefix, i), Hostname: fmt.Sprintf("%s%d", prefix, i)}
		}
		return out
	}
	record := func(prefix string, n int) PlannedAction {
		return newRecordAction(pipeline.PhaseSNST, nodes(prefix, n),
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")
	}
	// the first chunk holds a and the first 400 nodes of b; b's tail and c fill the second
	errs := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitionsEach(nil, 1, []PlannedAction{record("a", 600), record("b", 600), record("c", 300)})

	if len(fake.batches) != 2 {
		t.Fatalf("writes = %d, want 2 chunks sent even though the first failed", len(fake.batches))
	}
	if errs[0] == nil || errs[1] == nil || errs[2] != nil {
		t.Errorf("errs = %v, want a and b failed (in the failed chunk) and c landed", errs)
	}
}

// a flush keeps sending records on other nodes past a failed write
func TestRecordTransitionsKeepsSendingPastAFailure(t *testing.T) {
	t.Parallel()
	var records []PlannedAction
	for _, group := range []struct {
		prefix string
		size   int
	}{{"a", 600}, {"b", 600}, {"c", 300}} {
		prefix := group.prefix
		nodes := make([]NodeRef, group.size)
		for i := range nodes {
			nodes[i] = NodeRef{DatacenterNodeID: fmt.Sprintf("d-%s%d", prefix, i), Hostname: fmt.Sprintf("%s%d", prefix, i)}
		}
		records = append(records, newRecordAction(pipeline.PhaseSNST, nodes,
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed"))
	}
	// the records span two chunks, and the first write fails
	fake := &fakeScreentest{err: errBoom, errOnWrite: 1}
	err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, records)
	if err == nil || fake.writes != 2 {
		t.Errorf("err = %v, writes = %d, want the failure returned and the disjoint records still sent", err, fake.writes)
	}
}

// chainedRecords is a PHASE_PASSED over a full chunk of nodes, then a
// MOVED_TO_HEALTHY for its first node and a PHASE_PASSED for an unrelated
// node, both in the second chunk
func chainedRecords() []PlannedAction {
	nodes := make([]NodeRef, recordChunkSize)
	for i := range nodes {
		nodes[i] = NodeRef{DatacenterNodeID: fmt.Sprintf("d-a%d", i), Hostname: fmt.Sprintf("a%d", i)}
	}
	return []PlannedAction{
		newRecordAction(pipeline.PhaseSNST, nodes,
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed"),
		newRecordAction(pipeline.PhaseSNST, nodes[:1],
			pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "moved"),
		newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d-u0", Hostname: "u0"}},
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed"),
	}
}

// a record whose node failed in an earlier chunk is withheld, while the
// unrelated record sharing its chunk still writes
func TestRecordTransitionsEachWithholdsALaterRecordOnAFailedNode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fake *fakeScreentest
	}{
		{"call error", &fakeScreentest{err: errBoom, errOnWrite: 1}},
		{"failed node", &fakeScreentest{
			result:        pipeline.BatchApplyNodeTransitionResult{UnwrittenNodes: pipeline.UnwrittenNodes{FailedNodes: []string{"a0"}}},
			resultOnWrite: 1,
		}},
		{"skipped node", &fakeScreentest{
			result:        pipeline.BatchApplyNodeTransitionResult{UnwrittenNodes: pipeline.UnwrittenNodes{SkippedHostnames: []string{"a0"}}},
			resultOnWrite: 1,
		}},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			errs := newPipelineRecorder(tc.fake, pipelineBindings{}).RecordTransitionsEach(nil, 1, chainedRecords())

			if len(tc.fake.batches) != 2 {
				t.Fatalf("writes = %d, want the second chunk sent after the first failed", len(tc.fake.batches))
			}
			if second := tc.fake.batches[1]; len(second) != 1 || second[0].Nodes[0].Hostname != "u0" {
				t.Errorf("second write = %+v, want only the unrelated record", second)
			}
			if errs[0] == nil || errs[2] != nil {
				t.Errorf("errs = %v, want the first record failed and the unrelated one landed", errs)
			}
			if errs[1] == nil || !strings.Contains(errs[1].Error(), "not sent") || !strings.Contains(errs[1].Error(), string(pipeline.NodeTransitionPhasePassed)) {
				t.Errorf("move record err = %v, want it withheld naming the PHASE_PASSED record", errs[1])
			}
		})
	}
}

// a later record that fails to build never holds back an earlier record on
// its node; only the records after it on that node are withheld, naming it
func TestRecordTransitionsEachLaterBuildFailureSparesEarlierRecords(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	node := []NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1"}}
	passed := newRecordAction(pipeline.PhaseSNST, node,
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")
	unbound := newRecordAction(pipeline.PhaseSNST, node,
		pipeline.NodeTransitionRoutedToUnhealthy, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "routed to rma")
	unbound.ToRole = "rma"
	moved := newRecordAction(pipeline.PhaseSNST, node,
		pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "moved")
	unrelated := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d-u1", Hostname: "u1"}},
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")

	errs := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitionsEach(nil, 1, []PlannedAction{passed, unbound, moved, unrelated})

	if errs[0] != nil || errs[3] != nil {
		t.Errorf("errs = %v, want the earlier record and the unrelated one landed", errs)
	}
	if errs[1] == nil || !strings.Contains(errs[1].Error(), "unbound role") {
		t.Errorf("unbound record err = %v, want its own cause", errs[1])
	}
	if errs[2] == nil || !errors.Is(errs[2], errs[1]) || !strings.Contains(errs[2].Error(), string(pipeline.NodeTransitionRoutedToUnhealthy)) {
		t.Errorf("move record err = %v, want it withheld naming the unbound record and wrapping its cause", errs[2])
	}
	var written []pipeline.NodeTransitionType
	for _, call := range fake.calls {
		written = append(written, call.Transition.TransitionType)
	}
	if want := []pipeline.NodeTransitionType{pipeline.NodeTransitionPhasePassed, pipeline.NodeTransitionPhasePassed}; !reflect.DeepEqual(written, want) {
		t.Errorf("written = %v, want %v", written, want)
	}
}

// shortRecorder answers one error too few, the producer bug recordPerBatch refuses
type shortRecorder struct{ RecorderCapability }

func (r shortRecorder) RecordTransitionsEach(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) []error {
	return r.RecorderCapability.RecordTransitionsEach(ctx, pipelineRunID, records)[1:]
}

// an answer count that does not match the records fails every batch that sent
// a record, since no answer can be attributed to its batch
func TestRecordPerBatchRefusesAMismatchedAnswerCount(t *testing.T) {
	t.Parallel()
	cluster := newFakeCluster()
	run := lockstepRun(t, cluster)
	run.tick.deps.Recorder = shortRecorder{run.tick.deps.Recorder}
	records := launchBatch("g1", "n1")[:1]
	failures := run.recordPerBatch(nil, [][]PlannedAction{records, nil, launchBatch("g3", "n3")[:1]})

	for i, wantFailed := range []bool{true, false, true} {
		failed := failures[i] != nil && strings.Contains(failures[i].Error(), "refusing a producer bug")
		if failed != wantFailed {
			t.Errorf("batch %d failure = %v, want failed %v", i, failures[i], wantFailed)
		}
	}
}
