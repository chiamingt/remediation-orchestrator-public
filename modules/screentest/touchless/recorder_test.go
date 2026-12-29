// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the recorder wrapper: header construction, chunking, and the
// reliability contract
package touchless

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestRecordTransitionsHeader(t *testing.T) {
	fake := &fakeScreentest{}
	record := newRecordAction(pipeline.PhaseSNST,
		[]NodeRef{{DatacenterNodeID: "d-n1", Hostname: "n1", Domain: "domain-a", Rack: "rack-a1"}, {DatacenterNodeID: "d-n2", Hostname: "n2"}},
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST")
	record.NextPhase = pipeline.PhaseMNST

	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 42, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("calls = %d, want one batch per record action", len(fake.calls))
	}
	args := fake.calls[0]
	if args.Transition.PipelineRunID != 42 || args.Transition.TransitionType != pipeline.NodeTransitionPhasePassed {
		t.Errorf("transition header = %+v, want run 42 PHASE_PASSED", args.Transition)
	}
	if args.State.CurrentPhaseStatus != pipeline.PhaseStatusPassed || args.State.NextStep != pipeline.PhaseMNST {
		t.Errorf("state header = %+v, want PASSED with next MNST", args.State)
	}
	if args.Nodes[0].DomainName == nil || *args.Nodes[0].DomainName != "domain-a" {
		t.Errorf("node 0 domain = %v, want domain-a", args.Nodes[0].DomainName)
	}
	if args.Nodes[0].RackName == nil || *args.Nodes[0].RackName != "rack-a1" {
		t.Errorf("node 0 rack = %v, want rack-a1", args.Nodes[0].RackName)
	}
	if args.Nodes[1].DomainName != nil || args.Nodes[1].RackName != nil {
		t.Errorf("node 1 location = (%v, %v), want nil when unknown", args.Nodes[1].DomainName, args.Nodes[1].RackName)
	}
}

// a handoff record's destination role lands as its bound reservation; an
// unbound one is refused before anything is written
func TestRecordTransitionsResolvesDestinationReservation(t *testing.T) {
	fake := &fakeScreentest{}
	record := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
		pipeline.NodeTransitionRoutedToUnhealthy, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "routed to rma")
	record.ToRole = "rma"
	bindings := pipelineBindings{roleBindings: map[string]string{"rma": "res-rma"}}
	if err := newPipelineRecorder(fake, bindings).RecordTransitions(nil, 1, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if got := fake.calls[0].Transition.ToReservation; got == nil || *got != "res-rma" {
		t.Errorf("to_reservation = %v, want res-rma", got)
	}

	unbound := &fakeScreentest{}
	if err := newPipelineRecorder(unbound, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err == nil || len(unbound.calls) != 0 {
		t.Errorf("err = %v with %d writes, want the unbound role refused before any write", err, len(unbound.calls))
	}
}

// a record to a release role names no reservation, and is not refused as unbound
func TestRecordTransitionsToAReleaseRoleCarriesNoReservation(t *testing.T) {
	fake := &fakeScreentest{}
	record := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
		pipeline.NodeTransitionRoutedToUnhealthy, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "routed to rma")
	record.ToRole = "rma"
	bindings := pipelineBindings{releaseRoles: map[string]bool{"rma": true}}
	if err := newPipelineRecorder(fake, bindings).RecordTransitions(nil, 1, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if got := fake.calls[0].Transition.ToReservation; got != nil {
		t.Errorf("to_reservation = %v, want nil", *got)
	}
}

// a record with no declared successor writes NONE, never the empty string —
// the store validates next_step against the phase registry
func TestRecordTransitionsNextStepDefaultsToNone(t *testing.T) {
	fake := &fakeScreentest{}
	record := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
		pipeline.NodeTransitionPhaseFailed, pipeline.PhaseStatusFailed, pipeline.ReasonCodeNone, "failed SNST")
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if fake.calls[0].State.NextStep != pipeline.PhaseNone {
		t.Errorf("next step = %q, want NONE", fake.calls[0].State.NextStep)
	}
}

func TestRecordTransitionsChunks(t *testing.T) {
	fake := &fakeScreentest{}
	nodes := make([]NodeRef, recordChunkSize*2+1)
	for i := range nodes {
		nodes[i] = NodeRef{DatacenterNodeID: fmt.Sprintf("d%d", i), Hostname: fmt.Sprintf("n%05d", i)}
	}
	record := newRecordAction(pipeline.PhaseSNST, nodes,
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if len(fake.calls) != 3 {
		t.Fatalf("calls = %d, want 3 chunks", len(fake.calls))
	}
	total := 0
	for _, call := range fake.calls {
		total += len(call.Nodes)
	}
	if total != len(nodes) {
		t.Errorf("nodes written = %d, want %d", total, len(nodes))
	}
}

// the recorder is reliable, never best-effort: a row that did not land is an
// error, not a log line
func TestRecordTransitionsReliability(t *testing.T) {
	record := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")

	skipped := &fakeScreentest{result: pipeline.BatchApplyNodeTransitionResult{UnwrittenNodes: pipeline.UnwrittenNodes{SkippedHostnames: []string{"n1"}}}}
	if err := newPipelineRecorder(skipped, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err == nil {
		t.Error("a skipped row recorded as success")
	}
	failed := &fakeScreentest{result: pipeline.BatchApplyNodeTransitionResult{UnwrittenNodes: pipeline.UnwrittenNodes{FailedNodes: []string{"n1"}}}}
	if err := newPipelineRecorder(failed, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err == nil {
		t.Error("a failed row recorded as success")
	}
	down := &fakeScreentest{err: errors.New("store unreachable")}
	if err := newPipelineRecorder(down, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err == nil {
		t.Error("a write error recorded as success")
	}
}

func TestRecordTransitionsRefusesNilResult(t *testing.T) {
	fake := &fakeScreentest{nilResults: true}
	record := newRecordAction("SNST", []NodeRef{{Hostname: "n1", DatacenterNodeID: "d1"}},
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed SNST")
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err == nil {
		t.Error("a nil batch-apply result was accepted; dereferencing it would kill the workflow")
	}
}

// many small records ride together: 56 domains of 18 nodes is 1008 nodes, so
// two calls at the chunk size, with record and node order intact across the split
func TestRecordTransitionsPacksSmallRecordsIntoOneCallPerChunk(t *testing.T) {
	const domains, perDomain = 56, 18
	fake := &fakeScreentest{}
	var records []PlannedAction
	for d := range domains {
		nodes := make([]NodeRef, perDomain)
		for n := range nodes {
			nodes[n] = NodeRef{DatacenterNodeID: "d", Hostname: fmt.Sprintf("d%02d-n%02d", d, n)}
		}
		records = append(records, newRecordAction(pipeline.PhaseSNST, nodes,
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed"))
	}
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, records); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if fake.writes != 2 {
		t.Fatalf("activity calls = %d, want 2 for %d nodes at chunk %d", fake.writes, domains*perDomain, recordChunkSize)
	}
	// the record straddling the chunk boundary is split, so parts outnumber records
	if len(fake.calls) != domains+1 {
		t.Fatalf("record parts = %d, want %d (one record split in two)", len(fake.calls), domains+1)
	}
	var got, want []string
	for _, call := range fake.calls {
		for _, node := range call.Nodes {
			got = append(got, node.Hostname)
		}
	}
	for d := range domains {
		for n := range perDomain {
			want = append(want, fmt.Sprintf("d%02d-n%02d", d, n))
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("node order across calls changed: got %v, want %v", got, want)
	}
}

// every record repeats its header, so many one-node records with long reasons
// must split on encoded size well before the node count does
func TestRecordTransitionsSplitsChunksOnEncodedSize(t *testing.T) {
	t.Parallel()
	const count = 600
	fake := &fakeScreentest{}
	var records []PlannedAction
	var want []string
	for i := range count {
		host := fmt.Sprintf("n%03d", i)
		want = append(want, host)
		records = append(records, newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: host}},
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, strings.Repeat("r", 1000)))
	}
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, records); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if fake.writes < 3 {
		t.Fatalf("activity calls = %d, want several for %d records of over 1 KiB each", fake.writes, count)
	}
	var got []string
	for i, batch := range fake.batches {
		total := 0
		for _, part := range batch {
			encoded, err := json.Marshal(part)
			if err != nil {
				t.Fatal(err)
			}
			total += len(encoded)
			got = append(got, part.Nodes[0].Hostname)
		}
		if total > recordChunkBytes {
			t.Errorf("call %d encodes %d bytes, want at most %d", i, total, recordChunkBytes)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("record order across calls changed: got %d hosts, want %d in order", len(got), len(want))
	}
}

// one record whose node list alone outgrows the byte budget is split across
// calls, each within the budget, rather than sent whole after a flush
func TestRecordTransitionsSplitsOneOversizedRecord(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	nodes := make([]NodeRef, recordChunkSize)
	want := make([]string, 0, len(nodes))
	for i := range nodes {
		host := fmt.Sprintf("n%04d-%s", i, strings.Repeat("h", 400))
		nodes[i] = NodeRef{DatacenterNodeID: "d", Hostname: host}
		want = append(want, host)
	}
	record := newRecordAction(pipeline.PhaseSNST, nodes,
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")
	if err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record}); err != nil {
		t.Fatalf("RecordTransitions: %v", err)
	}
	if fake.writes < 2 {
		t.Fatalf("activity calls = %d, want the record split for %d long-named nodes", fake.writes, len(nodes))
	}
	var got []string
	for i, batch := range fake.batches {
		total := 0
		for _, part := range batch {
			encoded, err := json.Marshal(part)
			if err != nil {
				t.Fatal(err)
			}
			total += len(encoded)
			for _, node := range part.Nodes {
				got = append(got, node.Hostname)
			}
		}
		if total > recordChunkBytes {
			t.Errorf("call %d encodes %d bytes, want at most %d", i, total, recordChunkBytes)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("nodes across calls changed: got %d, want %d in order", len(got), len(want))
	}
}

// a header that cannot fit one call even with a single node is refused before
// any write, so no call ever carries an oversized payload
func TestRecordTransitionsRefusesAnOversizedHeader(t *testing.T) {
	t.Parallel()
	fake := &fakeScreentest{}
	record := newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, strings.Repeat("r", recordChunkBytes))
	err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record})
	if err == nil || !strings.Contains(err.Error(), "does not fit one write call") {
		t.Fatalf("error = %v, want the oversized record refused", err)
	}
	if fake.writes != 0 {
		t.Errorf("activity calls = %d, want none", fake.writes)
	}
}

// a failing call stops the later calls, and the error names the record it started at
func TestRecordTransitionsStopsAtTheFirstFailingCall(t *testing.T) {
	fake := &fakeScreentest{err: errors.New("store unreachable"), errOnWrite: 1}
	nodes := make([]NodeRef, recordChunkSize+1)
	for i := range nodes {
		nodes[i] = NodeRef{DatacenterNodeID: "d", Hostname: fmt.Sprintf("n%04d", i)}
	}
	record := newRecordAction(pipeline.PhaseSNST, nodes,
		pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed")
	err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, []PlannedAction{record})
	if err == nil {
		t.Fatal("a failing call recorded as success")
	}
	if fake.writes != 1 {
		t.Errorf("activity calls = %d, want the second chunk never attempted", fake.writes)
	}
	for _, want := range []string{string(pipeline.NodeTransitionPhasePassed), string(pipeline.PhaseSNST), fmt.Sprint(recordChunkSize)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

// a record that did not land is named even when it shares a call with others
func TestRecordTransitionsNamesTheRecordThatDidNotLand(t *testing.T) {
	fake := &fakeScreentest{result: pipeline.BatchApplyNodeTransitionResult{UnwrittenNodes: pipeline.UnwrittenNodes{FailedNodes: []string{"n1"}}}}
	records := []PlannedAction{
		newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
			pipeline.NodeTransitionPhasePassed, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "passed"),
		newRecordAction(pipeline.PhaseSNST, []NodeRef{{DatacenterNodeID: "d", Hostname: "n1"}},
			pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "moved"),
	}
	err := newPipelineRecorder(fake, pipelineBindings{}).RecordTransitions(nil, 1, records)
	if err == nil || !strings.Contains(err.Error(), string(pipeline.NodeTransitionPhasePassed)) {
		t.Errorf("err = %v, want it to name the PHASE_PASSED record", err)
	}
}
