// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the per-node evidence decisions
package touchless

import (
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestDecideDisposition(t *testing.T) {
	tests := []struct {
		name    string
		tick    nodePhaseSnapshot
		max     int
		want    disposition
		wantErr bool
	}{
		{name: "running holds", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventRunning, NumberOfRuns: 1}, max: 3, want: dispositionWaitRunning},
		{name: "running holds even at cap", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventRunning, NumberOfRuns: 3}, max: 3, want: dispositionWaitRunning},
		{name: "canceled never relaunches", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventCanceled, NumberOfRuns: 1}, max: 5, want: dispositionSkipCanceled},
		{name: "passed routes", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventPassed, NumberOfRuns: 1}, max: 3, want: dispositionSettledPass},
		{name: "failed under cap relaunches, not routes", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 1}, max: 3, want: dispositionRelaunch},
		{name: "failed at cap routes", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 3}, max: 3, want: dispositionSettledExhausted},
		{name: "no history launches first", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventNone, NumberOfRuns: 0}, max: 3, want: dispositionFirstLaunch},
		{name: "vanished run under cap relaunches", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventUnknown, NumberOfRuns: 1}, max: 3, want: dispositionRelaunch},
		{name: "vanished run at cap routes as failure evidence", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventUnknown, NumberOfRuns: 3}, max: 3, want: dispositionSettledExhausted},
		{name: "unknown without attempts launches first", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventUnknown, NumberOfRuns: 0}, max: 3, want: dispositionFirstLaunch},
		{name: "skipped under cap relaunches", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventSkipped, NumberOfRuns: 1}, max: 3, want: dispositionRelaunch},
		{name: "skipped at cap routes as failure evidence", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventSkipped, NumberOfRuns: 3}, max: 3, want: dispositionSettledExhausted},
		{name: "invented event class fails closed", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: "INCOMPLETE", NumberOfRuns: 0}, max: 3, wantErr: true},
		{name: "zero-value event type is a producer bug and fails closed", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: "", NumberOfRuns: 0}, max: 3, wantErr: true},
		{name: "negative run count is a producer bug and fails closed", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: -1}, max: 3, wantErr: true},
		{name: "missing datacenter node id is a producer bug and fails closed", tick: nodePhaseSnapshot{NodeRef: NodeRef{Hostname: "n1"}, LatestEvent: EventFailed, NumberOfRuns: 1}, max: 3, wantErr: true},
		{name: "history-less node with counted runs is a producer bug", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventNone, NumberOfRuns: 1}, max: 3, wantErr: true},
		{name: "non-positive cap is a caller bug and fails closed", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 1}, max: 0, wantErr: true},
		{name: "credited failure settles at cap", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 3, ReturnPolicy: returnCredit}, max: 3, want: dispositionSettledCredited},
		{name: "credited failure settles under the cap too", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventFailed, NumberOfRuns: 1, ReturnPolicy: returnCredit}, max: 3, want: dispositionSettledCredited},
		{name: "credited vanished run settles: the credit is status-blind over blocking classes", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventUnknown, NumberOfRuns: 3, ReturnPolicy: returnCredit}, max: 3, want: dispositionSettledCredited},
		{name: "a credit with no counted runs is a producer bug", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventUnknown, NumberOfRuns: 0, ReturnPolicy: returnCredit}, max: 3, wantErr: true},
		{name: "a credit beside a pass changes nothing", tick: nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1"}, LatestEvent: EventPassed, NumberOfRuns: 1, ReturnPolicy: returnCredit}, max: 3, want: dispositionSettledPass},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decideDisposition(tt.tick, tt.max)
			if (err != nil) != tt.wantErr {
				t.Fatalf("decideDisposition(%+v) error = %v, wantErr %v", tt.tick, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("decideDisposition(%+v) = %v, want %v", tt.tick, got, tt.want)
			}
		})
	}
}

// Every known event class must produce a disposition, and no disposition may
// ever be a launch for a class the function did not explicitly reason about —
// the fail-open fall-through this test exists to prevent
func TestDecideDispositionIsTotalOverKnownEvents(t *testing.T) {
	for _, event := range allKnownEvents {
		for _, runs := range []int{0, 1, 3} {
			if event == EventNone && runs > 0 {
				// defined contradiction: no history yet counted runs
				continue
			}
			if runs == 0 && (event == EventPassed || event == EventFailed || event == EventCanceled) {
				// the dual contradiction: a verdict with no counted runs
				if _, err := decideDisposition(nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1", Hostname: "n1"}, LatestEvent: event, NumberOfRuns: runs}, 3); err == nil {
					t.Errorf("decideDisposition(%q, runs=0) accepted a verdict with no counted runs", event)
				}
				continue
			}
			if _, err := decideDisposition(nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1", Hostname: "n1"}, LatestEvent: event, NumberOfRuns: runs}, 3); err != nil {
				t.Errorf("decideDisposition(%q, runs=%d) errored on a known event class: %v", event, runs, err)
			}
		}
	}
	if _, err := decideDisposition(nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1", Hostname: "n1"}, LatestEvent: "SOMETHING_NEW"}, 3); err == nil {
		t.Error("decideDisposition accepted an unknown event class instead of failing closed")
	}
}

func TestFoldPhaseEvidence(t *testing.T) {
	tests := []struct {
		name            string
		evidence        testEvidence
		want            history.EventType
		wantRuns        int
		wantFailedCount int
		wantCredited    bool
		wantErr         string
	}{
		{
			name:     "single required test passed",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventPassed, NumberOfRuns: 2},
			want:     EventPassed, wantRuns: 2,
		},
		{
			name:     "required failure blocks",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventFailed, NumberOfRuns: 1},
			want:     EventFailed, wantRuns: 1,
		},
		{
			// the run count and its per-event breakdown are the test's own
			name:     "run count and its breakdown come from the test",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventFailed, NumberOfRuns: 3, RunsByEvent: map[history.EventType]int{EventFailed: 1}},
			want:     EventFailed, wantRuns: 3, wantFailedCount: 1,
		},
		{
			name:     "a vanished run blocks",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventUnknown, NumberOfRuns: 2},
			want:     EventUnknown, wantRuns: 2,
		},
		{
			// a node mid-test must not be moved
			name:     "a running test holds the fold",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventRunning, NumberOfRuns: 1},
			want:     EventRunning, wantRuns: 1,
		},
		{
			name:     "required cancellation surfaces",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventCanceled, NumberOfRuns: 1},
			want:     EventCanceled, wantRuns: 1,
		},
		{
			name:     "never-started required test blocks as none",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventNone, NumberOfRuns: 0},
			want:     EventNone, wantRuns: 0,
		},
		{
			name:     "zero-value event type inside evidence fails closed",
			evidence: testEvidence{TestName: "nccl", LatestEvent: "", NumberOfRuns: 0},
			wantErr:  "unrecognized event",
		},
		{
			// the advisory failure is recorded elsewhere; it never blocks
			name:     "advisory failure does not block the pass",
			evidence: testEvidence{TestName: "probe", LatestEvent: EventFailed, NumberOfRuns: 1, AdvisoryOnFailure: true},
			want:     EventPassed, wantRuns: 1,
		},
		{
			// someone canceled the advisory test; a canceled advisory test is settled
			name:     "canceled advisory test counts as settled in an advisory-only phase",
			evidence: testEvidence{TestName: "probe", LatestEvent: EventCanceled, NumberOfRuns: 1, AdvisoryOnFailure: true},
			want:     EventPassed, wantRuns: 1,
		},
		{
			name:     "running advisory test holds an advisory-only phase",
			evidence: testEvidence{TestName: "probe", LatestEvent: EventRunning, NumberOfRuns: 1, AdvisoryOnFailure: true},
			want:     EventRunning, wantRuns: 1,
		},
		{
			// the fold fronts the fail-closed disposition switch and must be
			// equally closed
			name:     "unrecognized event class in evidence fails closed",
			evidence: testEvidence{TestName: "nccl", LatestEvent: "INCOMPLETE", NumberOfRuns: 1},
			wantErr:  "unrecognized event",
		},
		{
			// an unsettled advisory test keeps the phase going so it actually
			// runs — a vacuous immediate pass would defeat it
			name:     "advisory-only phase with an unsettled advisory test launches it",
			evidence: testEvidence{TestName: "probe", LatestEvent: EventNone, NumberOfRuns: 0, AdvisoryOnFailure: true},
			want:     EventNone, wantRuns: 0,
		},
		{
			// one observation settles an advisory test; a vanished run is
			// debugged, never retried
			name:     "advisory-only phase settles on a single run whatever its outcome",
			evidence: testEvidence{TestName: "probe", LatestEvent: EventUnknown, NumberOfRuns: 1, AdvisoryOnFailure: true},
			want:     EventPassed, wantRuns: 1,
		},
		{
			// the credit two-record read settles blocking evidence the newer
			// attestation postdates
			name:     "credited blocking evidence folds credited",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventFailed, NumberOfRuns: 3, ReturnPolicy: returnCredit},
			want:     EventFailed, wantRuns: 3, wantCredited: true,
		},
		{
			// a credit stamp on a non-blocking event is inert: the pass wins
			// on its own and nothing is settled by attestation
			name:     "credit on a passed event is inert",
			evidence: testEvidence{TestName: "nccl", LatestEvent: EventPassed, NumberOfRuns: 1, ReturnPolicy: returnCredit},
			want:     EventPassed, wantRuns: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, runs, runsByEvent, policy, err := foldPhaseEvidence(tt.evidence)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("foldPhaseEvidence: %v", err)
			}
			failedRuns := runsByEvent[EventFailed]
			credited := policy == returnCredit
			if got != tt.want || runs != tt.wantRuns || failedRuns != tt.wantFailedCount || credited != tt.wantCredited {
				t.Errorf("foldPhaseEvidence = (%v, %d, %d, %v), want (%v, %d, %d, %v)", got, runs, failedRuns, credited, tt.want, tt.wantRuns, tt.wantFailedCount, tt.wantCredited)
			}
		})
	}
}

func TestFoldPhaseEvidenceRejectsProducerBugs(t *testing.T) {
	if _, _, _, _, err := foldPhaseEvidence(testEvidence{TestName: "nccl", LatestEvent: EventFailed, NumberOfRuns: -1}); err == nil {
		t.Error("negative run count accepted instead of failing closed")
	}
	if _, _, _, _, err := foldPhaseEvidence(testEvidence{
		TestName: "nccl", LatestEvent: EventFailed, NumberOfRuns: 1, RunsByEvent: map[history.EventType]int{EventFailed: 2},
	}); err == nil {
		t.Error("failed runs exceeding counted runs accepted instead of failing closed")
	}
	if _, _, _, _, err := foldPhaseEvidence(testEvidence{TestName: "nccl", LatestEvent: EventNone, NumberOfRuns: 0, ReturnPolicy: returnCredit}); err == nil {
		t.Error("a credit verdict on unrecorded evidence accepted instead of failing closed")
	}
	// a blocking event with no counted runs is self-contradictory the same
	// way EventNone-with-runs is
	if _, _, _, _, err := foldPhaseEvidence(testEvidence{TestName: "gpu-burn", LatestEvent: EventFailed, NumberOfRuns: 0}); err == nil {
		t.Error("a blocking event with no counted runs accepted instead of failing closed")
	}
}

// a pass is a pass at any run count: the cap bounds retries for evidence that
// needs another chance, never the graduation of a result that succeeded
func TestDecideDispositionPassedPastCapStillRoutes(t *testing.T) {
	got, err := decideDisposition(nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1", Hostname: "n1"}, LatestEvent: EventPassed, NumberOfRuns: 5}, 3)
	if err != nil || got != dispositionSettledPass {
		t.Errorf("passed past cap = (%v, %v), want SETTLED_PASS", got, err)
	}
}

// exhaustion must not turn a cancel into failure routing: sending a canceled
// node to repair would act on evidence nobody produced
func TestDecideDispositionCanceledAtCapStillParks(t *testing.T) {
	got, err := decideDisposition(nodePhaseSnapshot{NodeRef: NodeRef{DatacenterNodeID: "d1", Hostname: "n1"}, LatestEvent: EventCanceled, NumberOfRuns: 3}, 3)
	if err != nil || got != dispositionSkipCanceled {
		t.Errorf("canceled at cap = (%v, %v), want SKIP_CANCELED", got, err)
	}
}

// snapshotFor builds evidence that decideDisposition maps to the given class,
// carrying the stamp the fold would write; the tripwire below proves the
// mapping stays faithful, and consumer tests borrow it to drive their
// switches over the whole vocabulary
func snapshotFor(class disposition) nodePhaseSnapshot {
	ref := NodeRef{Hostname: "n1", DatacenterNodeID: "d1"}
	switch class {
	case dispositionFirstLaunch:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventNone, NumberOfRuns: 0, Disposition: class}
	case dispositionRelaunch:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventFailed, NumberOfRuns: 1, Disposition: class}
	case dispositionWaitRunning:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventRunning, NumberOfRuns: 1, Disposition: class}
	case dispositionSettledPass:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventPassed, NumberOfRuns: 1, Disposition: class}
	case dispositionSettledExhausted:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventFailed, NumberOfRuns: 3, Disposition: class}
	case dispositionSettledCredited:
		// under the cap on purpose: the credit settles whatever the cap says
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventFailed, NumberOfRuns: 1, ReturnPolicy: returnCredit, Disposition: class}
	case dispositionRetestPending:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventFailed, NumberOfRuns: 3, ReturnPolicy: returnRetestPhase, Disposition: class}
	case dispositionRetestFailed:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventFailed, NumberOfRuns: 3, RetestResetAt: time.Unix(3, 0), Disposition: class}
	case dispositionSkipCanceled:
		return nodePhaseSnapshot{NodeRef: ref, LatestEvent: EventCanceled, NumberOfRuns: 1, Disposition: class}
	}
	return nodePhaseSnapshot{}
}

// every listed class is reachable and every reachable class is listed: the
// canonical list cannot go stale in either direction
func TestDispositionVocabularyIsCanonical(t *testing.T) {
	for _, class := range allDispositions {
		got, err := decideDisposition(snapshotFor(class), 3)
		if err != nil || got != class {
			t.Errorf("snapshotFor(%s) decided (%s, %v), want the class itself", class, got, err)
		}
	}
}

// memberStateSpec is a three-phase chain: SNST routes failures to an awaited
// repair role that returns its nodes for a retest, MNST routes none, WLST writes
// failures off to an unhealthy role. The repair owner also holds nodes in
// triage, a role no route targets
func memberStateSpec(t *testing.T) *pipelineSpec {
	t.Helper()
	suiteDict := func(name string) map[string]any {
		return map[string]any{"script_name": "st", "workflow_name": name}
	}
	spec, err := New(newFakeCluster().deps()).resolveSpec(map[string]any{
		"name":        pipeline.E2ETouchlessPipelineTag,
		"hold_policy": map[string]any{"breakfix": map[string]any{"wait_seconds": 3600}, "triage": map[string]any{"wait_seconds": 3600}, "quarantine": "never"},
		"bindings":    testBindings([]string{"r1", "r2", "r3"}, []string{"breakfix", "triage", "quarantine", "healthy"}),
		"suites":      map[string]any{"a": suiteDict("a"), "b": suiteDict("b"), "c": suiteDict("c")},
		"phases": []any{
			map[string]any{
				"name": "SNST", "role": "r1", "suite": "a", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "MNST", "via": "move"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "breakfix", "on_return": "retest_phase"}},
			},
			map[string]any{
				"name": "MNST", "role": "r2", "suite": "b", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to": "WLST", "via": "move"},
			},
			map[string]any{
				"name": "WLST", "role": "r3", "suite": "c", "launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
				"on_pass": map[string]any{"to_role": "healthy"},
				"on_fail": map[string]any{"node": map[string]any{"to_role": "quarantine"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	return spec
}

// every state at the entry, a middle and the terminal phase, from every
// place a member can sit
func TestClassifyMemberStates(t *testing.T) {
	spec := memberStateSpec(t)
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	phase := func(name string) phaseSpec {
		found, err := spec.phaseByName(pipeline.PhaseType(name))
		if err != nil {
			t.Fatalf("phaseByName: %v", err)
		}
		return found
	}
	owing := func(name string, d disposition) owedWork {
		return owedWork{Phase: phase(name), Snapshot: nodePhaseSnapshot{Disposition: d}}
	}
	role := func(name string) *role {
		record, err := spec.roleFor(name)
		if err != nil {
			t.Fatalf("roleFor: %v", err)
		}
		return &record
	}
	present := func(walk owedWork, evidence disposition) memberFacts {
		return memberFacts{Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Walk: walk, Evidence: evidence}
	}
	at := func(located string, walk owedWork) memberFacts {
		return memberFacts{Located: role(located), Walk: walk, RepairWindowStart: now.Add(-30 * time.Minute)}
	}
	with := func(f memberFacts, mutate func(*memberFacts)) memberFacts {
		mutate(&f)
		return f
	}
	// listed by the eligible list while no role holds it
	unplaced := func(walk owedWork) memberFacts {
		return memberFacts{Unplaced: true, Live: &NodeClassification{Launchability: Launchable}, Walk: walk, RepairWindowStart: now.Add(-30 * time.Minute)}
	}
	away := func(walk owedWork) memberFacts {
		return with(unplaced(walk), func(f *memberFacts) { f.Participated, f.Live = true, &NodeClassification{Launchability: Resolving} })
	}
	tests := []struct {
		name  string
		phase string
		facts memberFacts
		want  memberVerdict
	}{
		// the entry phase
		{"due here", "SNST", present(owing("SNST", dispositionFirstLaunch), dispositionFirstLaunch), memberVerdict{State: stateDue, Owed: "SNST"}},
		{"retry due here", "SNST", present(owing("SNST", dispositionRelaunch), dispositionRelaunch), memberVerdict{State: stateDue, Owed: "SNST"}},
		{"passed here", "SNST", present(owing("MNST", dispositionFirstLaunch), dispositionSettledPass), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"credited here", "SNST", present(owing("MNST", dispositionFirstLaunch), dispositionSettledCredited), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"returned for a retest here", "SNST", present(owing("SNST", dispositionRetestPending), dispositionRetestPending), memberVerdict{State: stateComing, Coming: comingRetest, Owed: "SNST"}},
		// precedence: a pending retest outranks our work in flight
		{"returned for a retest with our run in flight", "SNST", with(present(owing("SNST", dispositionRetestPending), dispositionRetestPending), func(f *memberFacts) { f.Launched = true }), memberVerdict{State: stateComing, Coming: comingRetest, Owed: "SNST"}},
		{"failed retest here", "SNST", present(owing("SNST", dispositionRetestFailed), dispositionRetestFailed), memberVerdict{State: stateParked, Parked: parkedRetestFailed, Owed: "SNST"}},
		{"running here", "SNST", present(owing("SNST", dispositionWaitRunning), dispositionWaitRunning), memberVerdict{State: stateComing, Coming: comingRunning, Owed: "SNST"}},
		{"routed exhaustion here", "SNST", present(owing("SNST", dispositionSettledExhausted), dispositionSettledExhausted), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"canceled here", "SNST", present(owing("SNST", dispositionSkipCanceled), dispositionSkipCanceled), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		{"superseded here", "SNST", present(owing("WLST", dispositionFirstLaunch), dispositionSettledExhausted), memberVerdict{State: stateMovedOn, Owed: "WLST"}},
		{"our lock custody", "SNST", with(present(owing("SNST", dispositionFirstLaunch), dispositionFirstLaunch), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving, LockCustody: true} }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "SNST"}},
		{"resolving with our run in flight", "SNST", with(present(owedWork{Phase: phase("SNST"), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}, RunningAnywhere: true}, dispositionFirstLaunch), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "SNST"}},
		// a pass here with our run past it has moved on from here, never coming
		{"drained pass with our run elsewhere", "SNST", with(present(owedWork{Phase: phase("MNST"), Snapshot: nodePhaseSnapshot{Disposition: dispositionFirstLaunch}, RunningAnywhere: true}, dispositionSettledPass), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateMovedOn, Owed: "MNST"}},
		{"resolving dispatched this tick", "SNST", with(present(owing("SNST", dispositionFirstLaunch), dispositionFirstLaunch), func(f *memberFacts) { f.Live, f.Launched = &NodeClassification{Launchability: Resolving}, true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "SNST"}},
		{"drained after passing here", "SNST", with(present(owing("MNST", dispositionFirstLaunch), dispositionSettledPass), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"drained after canceling here", "SNST", with(present(owing("SNST", dispositionSkipCanceled), dispositionSkipCanceled), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		{"someone else's drain", "SNST", with(present(owing("SNST", dispositionFirstLaunch), dispositionFirstLaunch), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateHeldByOthers, Owed: "SNST"}},
		{"excluded while due", "SNST", with(present(owing("SNST", dispositionFirstLaunch), dispositionFirstLaunch), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateIgnored, Ignored: ignoredExcluded, Owed: "SNST"}},
		// precedence: our work in flight outranks the live state
		{"unlaunchable with our run in flight", "SNST", with(present(owing("SNST", dispositionWaitRunning), dispositionWaitRunning), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateComing, Coming: comingRunning, Owed: "SNST"}},
		{"drained routed exhaustion here", "SNST", with(present(owing("SNST", dispositionSettledExhausted), dispositionSettledExhausted), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"unlaunchable owing the prerequisite with our run in flight", "MNST", with(present(owing("SNST", dispositionWaitRunning), dispositionFirstLaunch), func(f *memberFacts) {
			f.Live, f.Walk.RunningAnywhere = &NodeClassification{Launchability: NonLaunchable}, true
		}), memberVerdict{State: stateComing, Coming: comingRunning, Owed: "SNST"}},
		// precedence: a park outranks the live state
		{"drained cancel at the prerequisite", "MNST", with(present(owing("SNST", dispositionSkipCanceled), dispositionFirstLaunch), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		// settled evidence owes nothing here, so its facts key at the phase it owes
		{"unlaunchable pass stays settled", "SNST", with(present(owing("MNST", dispositionFirstLaunch), dispositionSettledPass), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"unlaunchable credit stays settled", "SNST", with(present(owing("MNST", dispositionFirstLaunch), dispositionSettledCredited), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"unlaunchable cancel stays parked", "SNST", with(present(owing("SNST", dispositionSkipCanceled), dispositionSkipCanceled), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		{"vanished", "SNST", memberFacts{Walk: owing("SNST", dispositionRelaunch)}, memberVerdict{State: stateIgnored, Ignored: ignoredVanished, Owed: "SNST"}},
		// precedence: vanishing outranks a walk past the phase
		{"vanished past this phase", "SNST", memberFacts{Walk: owing("MNST", dispositionFirstLaunch)}, memberVerdict{State: stateIgnored, Ignored: ignoredVanished, Owed: "MNST"}},
		{"repair inside its wait", "SNST", at("breakfix", owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"repair with work still owed", "SNST", at("breakfix", owing("SNST", dispositionRelaunch)), memberVerdict{State: stateComing, Coming: comingRepairing, Owed: "SNST"}},
		{"repair with our run in flight", "SNST", with(at("breakfix", owing("SNST", dispositionRelaunch)), func(f *memberFacts) { f.Launched = true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "SNST"}},
		// precedence: a routed exhaustion outranks our work in flight
		{"repair after routing with our run in flight", "SNST", with(at("breakfix", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.Launched = true }), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"repair past its wait", "SNST", with(at("breakfix", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.RepairWindowStart = now.Add(-2 * time.Hour) }), memberVerdict{State: stateIgnored, Ignored: ignoredOverdue, Owed: "SNST"}},
		// the repair owner moved the node to the role it holds nodes in: still in repair, never vanished
		{"repair held in the owner's role", "SNST", at("triage", owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"repair held in the owner's role past its wait", "SNST", with(at("triage", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.RepairWindowStart = now.Add(-2 * time.Hour) }), memberVerdict{State: stateIgnored, Ignored: ignoredOverdue, Owed: "SNST"}},
		{"written off", "SNST", at("quarantine", owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "SNST"}},
		{"handed off to the graduation target", "SNST", at("healthy", owing("SNST", dispositionRelaunch)), memberVerdict{State: stateIgnored, Ignored: ignoredHandedOff, Owed: "SNST"}},
		// location is orthogonal: due in the wrong role stays due
		{"due in another role", "SNST", at("r2", owing("SNST", dispositionFirstLaunch)), memberVerdict{State: stateDue, Owed: "SNST"}},
		{"absent past this phase", "SNST", at("r2", owing("MNST", dispositionFirstLaunch)), memberVerdict{State: stateMovedOn, Owed: "MNST"}},

		// a listed node no role holds is judged by the same ladder
		{"unplaced free node never run is due", "SNST", unplaced(owing("SNST", dispositionFirstLaunch)), memberVerdict{State: stateDue, Owed: "SNST"}},
		{"unplaced free node owing a later phase is due there", "MNST", with(unplaced(owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Participated = true }), memberVerdict{State: stateDue, Owed: "MNST"}},
		{"unplaced node under another job is held", "SNST", with(unplaced(owing("SNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateHeldByOthers, Owed: "SNST"}},
		{"unplaced unhealthy node is excluded", "SNST", with(unplaced(owing("SNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateIgnored, Ignored: ignoredExcluded, Owed: "SNST"}},
		// an entry newer than the last exit keeps even an undrained node from being pulled in
		{"unplaced node entered into breakfix is repairing", "SNST", with(unplaced(owing("SNST", dispositionFirstLaunch)), func(f *memberFacts) { f.OpenRemediationEntry = true }), memberVerdict{State: stateComing, Coming: comingRepairing, Owed: "SNST"}},
		{"unplaced node entered into breakfix past its wait is overdue", "SNST", with(unplaced(owing("SNST", dispositionFirstLaunch)), func(f *memberFacts) {
			f.OpenRemediationEntry, f.RepairWindowStart = true, now.Add(-2*time.Hour)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredOverdue, Owed: "SNST"}},
		{"unplaced node entered with no awaited route stays free", "WLST", with(unplaced(owing("WLST", dispositionFirstLaunch)), func(f *memberFacts) { f.OpenRemediationEntry = true }), memberVerdict{State: stateDue, Owed: "WLST"}},
		{"unplaced graduate is moved on", "SNST", unplaced(owedWork{Graduated: true, Phase: phase("WLST")}), memberVerdict{State: stateMovedOn, Owed: "WLST"}},
		// routed out and not back: a repair inside its wait, never a review
		{"unplaced routed exhaustion inside its wait", "SNST", away(owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"unplaced routed exhaustion past its wait", "SNST", with(away(owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.RepairWindowStart = now.Add(-2 * time.Hour) }), memberVerdict{State: stateIgnored, Ignored: ignoredOverdue, Owed: "SNST"}},
		{"unplaced routed exhaustion written off", "WLST", away(owing("WLST", dispositionSettledExhausted)), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "WLST"}},
		// it never returns from there, so no later exit reopens it
		{"unplaced write-off survives a later exit", "WLST", with(away(owing("WLST", dispositionSettledExhausted)), func(f *memberFacts) {
			f.RepairWindowStart, f.ReturnedAt = now.Add(-3*time.Hour), now.Add(-time.Hour)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "WLST"}},
		// exhausted evidence with an exit past the wait came back too late to count
		{"unplaced routed exhaustion back after its wait is returned late", "SNST", with(away(owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) {
			f.RepairWindowStart, f.ReturnedAt = now.Add(-3*time.Hour), now.Add(-time.Minute)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredReturnedLate, Owed: "SNST"}},
		{"unplaced return after the wait is never taken back", "SNST", with(away(owing("SNST", dispositionRelaunch)), func(f *memberFacts) {
			f.RepairWindowStart, f.ReturnedAt = now.Add(-4*time.Hour), now.Add(-time.Hour)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredReturnedLate, Owed: "SNST"}},
		{"unplaced return in time is due", "SNST", with(unplaced(owing("SNST", dispositionRelaunch)), func(f *memberFacts) { f.Participated, f.ReturnedAt = true, now.Add(-5*time.Minute) }), memberVerdict{State: stateDue, Owed: "SNST"}},
		// the fold credits an in-time return, so evidence still exhausted after one
		// means the exit was not for this failure: the member is still away
		{"unplaced return in time that evidence still reads exhausted is still away", "SNST", with(away(owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) {
			f.RepairWindowStart, f.ReturnedAt = now.Add(-30*time.Minute), now.Add(-5*time.Minute)
		}), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		// an exit older than the failing run belongs to an earlier trip
		// the repair owner has the node in its own role, moved back before its exit
		// or repairing in place: it is under repair, never routed
		{"exhausted in its own role under repair", "SNST", with(at("r1", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.OpenRemediationEntry = true }), memberVerdict{State: stateComing, Coming: comingRepairing, Owed: "SNST"}},
		{"exhausted in its own role under repair past its wait", "SNST", with(at("r1", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) {
			f.OpenRemediationEntry, f.RepairWindowStart = true, now.Add(-2*time.Hour)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredOverdue, Owed: "SNST"}},
		{"exhausted in its own role with no entry routes", "SNST", at("r1", owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"exit past the wait is returned late, not repairing", "SNST", with(at("r1", owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) {
			f.RepairWindowStart, f.ReturnedAt = now.Add(-3*time.Hour), now.Add(-time.Minute)
		}), memberVerdict{State: stateIgnored, Ignored: ignoredReturnedLate, Owed: "SNST"}},
		{"credit after the exit settles", "SNST", present(owing("MNST", dispositionFirstLaunch), dispositionSettledCredited), memberVerdict{State: stateSettled, Owed: "MNST"}},
		{"failed retest still parks", "SNST", at("r1", owing("SNST", dispositionRetestFailed)), memberVerdict{State: stateParked, Parked: parkedRetestFailed, Owed: "SNST"}},
		{"a later phase still routes", "WLST", at("r3", owing("WLST", dispositionSettledExhausted)), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "WLST"}},
		{"unplaced node with a stale exit is still away", "SNST", with(away(owing("SNST", dispositionSettledExhausted)), func(f *memberFacts) { f.ReturnedAt = now.Add(-3 * time.Hour) }), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},

		// a middle phase
		{"due at the prerequisite", "MNST", present(owing("SNST", dispositionRelaunch), dispositionFirstLaunch), memberVerdict{State: stateComing, Coming: comingUpstream, Owed: "SNST"}},
		// precedence: our run elsewhere outranks a cancel
		{"our run in flight anywhere", "MNST", with(present(owing("SNST", dispositionSkipCanceled), dispositionFirstLaunch), func(f *memberFacts) { f.Walk.RunningAnywhere = true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "SNST"}},
		{"canceled at the prerequisite", "MNST", present(owing("SNST", dispositionSkipCanceled), dispositionFirstLaunch), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		// routing acts only in the owed phase's own role
		{"routed exhaustion away from its role", "MNST", present(owing("SNST", dispositionSettledExhausted), dispositionFirstLaunch), memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "SNST"}},
		{"routed exhaustion in its own role", "MNST", at("r1", owing("SNST", dispositionSettledExhausted)), memberVerdict{State: stateComing, Coming: comingRouted, Owed: "SNST"}},
		{"stranded behind its group", "MNST", with(at("r1", owing("SNST", dispositionRelaunch)), func(f *memberFacts) { f.PeerPassedOn = true }), memberVerdict{State: stateStranded, Owed: "SNST"}},
		{"running while its group moved on is coming", "MNST", with(at("r1", owing("SNST", dispositionWaitRunning)), func(f *memberFacts) { f.PeerPassedOn, f.Walk.RunningAnywhere = true, true }), memberVerdict{State: stateComing, Coming: comingRunning, Owed: "SNST"}},
		{"excluded while its group moved on is ignored", "MNST", with(present(owing("SNST", dispositionRelaunch), dispositionFirstLaunch), func(f *memberFacts) {
			f.PeerPassedOn, f.Live = true, &NodeClassification{Launchability: NonLaunchable}
		}), memberVerdict{State: stateIgnored, Ignored: ignoredExcluded, Owed: "SNST"}},
		{"drained while its group moved on is held", "MNST", with(at("r1", owing("SNST", dispositionRelaunch)), func(f *memberFacts) {
			f.PeerPassedOn, f.Live = true, &NodeClassification{Launchability: Resolving}
		}), memberVerdict{State: stateHeldByOthers, Owed: "SNST"}},
		{"a cancel parks before it strands", "MNST", with(at("r1", owing("SNST", dispositionSkipCanceled)), func(f *memberFacts) { f.PeerPassedOn = true }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "SNST"}},
		{"in its own role strands like away from it", "MNST", with(present(owing("SNST", dispositionRelaunch), dispositionFirstLaunch), func(f *memberFacts) { f.PeerPassedOn = true }), memberVerdict{State: stateStranded, Owed: "SNST"}},
		// precedence: our run elsewhere outranks an unrouted exhaustion
		{"unrouted exhaustion with our run elsewhere", "MNST", with(at("r2", owing("MNST", dispositionSettledExhausted)), func(f *memberFacts) { f.Walk.RunningAnywhere = true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "MNST"}},
		{"unrouted exhaustion here", "MNST", present(owing("MNST", dispositionSettledExhausted), dispositionSettledExhausted), memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}},
		{"stray excluded", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateIgnored, Ignored: ignoredExcluded, Owed: "MNST"}},
		{"stray locked while its platform also holds it", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateHeldByOthers, Owed: "MNST"}},
		{"stray under our lock", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving, LockCustody: true} }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "MNST"}},
		{"stray resolving", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateHeldByOthers, Owed: "MNST"}},
		{"stray dispatched this tick", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live, f.Launched = &NodeClassification{Launchability: Launchable}, true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "MNST"}},
		// precedence: our work in flight outranks the live state, a park
		// outranks the live state
		{"drained stray with our run in flight", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) {
			f.Live, f.Walk.RunningAnywhere = &NodeClassification{Launchability: Resolving}, true
		}), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "MNST"}},
		{"locked stray dispatched this tick", "MNST", with(at("r1", owing("MNST", dispositionFirstLaunch)), func(f *memberFacts) { f.Live, f.Launched = &NodeClassification{Launchability: Resolving}, true }), memberVerdict{State: stateComing, Coming: comingInFlight, Owed: "MNST"}},
		{"canceled unlaunchable stray", "MNST", with(at("r1", owing("MNST", dispositionSkipCanceled)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "MNST"}},
		{"canceled drained stray", "MNST", with(at("r1", owing("MNST", dispositionSkipCanceled)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Resolving} }), memberVerdict{State: stateParked, Parked: parkedCanceled, Owed: "MNST"}},
		{"stray due", "MNST", with(at("r1", owing("MNST", dispositionRelaunch)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: Launchable} }), memberVerdict{State: stateDue, Owed: "MNST"}},
		{"stray exhausted outside its role parks", "MNST", with(at("r1", owing("MNST", dispositionSettledExhausted)), func(f *memberFacts) { f.Live = &NodeClassification{Launchability: NonLaunchable} }), memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}},

		// the terminal phase
		{"passed at the terminal phase", "WLST", present(owedWork{Graduated: true, Phase: phase("WLST")}, dispositionSettledPass), memberVerdict{State: stateSettled, Owed: "WLST"}},
		// precedence: a write-off outranks our run in flight and the live state
		{"drained write-off at the terminal phase", "WLST", with(present(owing("WLST", dispositionSettledExhausted), dispositionSettledExhausted), func(f *memberFacts) {
			f.Live, f.Walk.RunningAnywhere = &NodeClassification{Launchability: Resolving}, true
		}), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "WLST"}},
		{"written off by its route at the terminal phase", "WLST", present(owing("WLST", dispositionSettledExhausted), dispositionSettledExhausted), memberVerdict{State: stateIgnored, Ignored: ignoredWrittenOff, Owed: "WLST"}},
		{"graduated and gone", "WLST", memberFacts{Walk: owedWork{Graduated: true}}, memberVerdict{State: stateIgnored, Ignored: ignoredVanished}},
		{"due upstream", "WLST", at("r1", owing("SNST", dispositionFirstLaunch)), memberVerdict{State: stateComing, Coming: comingUpstream, Owed: "SNST"}},
		{"parked upstream", "WLST", at("r1", owing("MNST", dispositionSettledExhausted)), memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "MNST"}},
		// its route acts only in the owed role, so an exhaustion found in
		// another testing role parks for review instead of reading as written off
		{"exhausted in another testing role parks", "WLST", at("r2", owing("WLST", dispositionSettledExhausted)), memberVerdict{State: stateParked, Parked: parkedUnrouted, Owed: "WLST"}},
	}
	seen := map[memberState]bool{}
	seenComing := map[comingReason]bool{}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.facts.Hostname = "n1"
			// discovery places a present member in the phase's own role
			if test.facts.Discovered {
				test.facts.Located = role(phase(test.phase).Role)
			}
			got, err := classifyMember(spec, phase(test.phase), test.facts, now)
			if err != nil {
				t.Fatalf("classifyMember: %v", err)
			}
			// the repair place facts ride the verdict for the accounting; the
			// table judges the state alone
			got.Repairing, got.Wait, got.SentTo = false, 0, ""
			if got != test.want {
				t.Errorf("classifyMember = %+v, want %+v", got, test.want)
			}
		})
		seen[test.want.State] = true
		seenComing[test.want.Coming] = true
	}
	for _, state := range allMemberStates {
		if !seen[state] {
			t.Errorf("state %s has no row; a new state needs its cases here", state)
		}
	}
	for _, reason := range []comingReason{comingRunning, comingInFlight, comingRouted, comingRetest, comingRepairing, comingUpstream} {
		if !seenComing[reason] {
			t.Errorf("coming reason %s has no row", reason)
		}
	}
}

func TestClassifyMemberRefusesProducerBugs(t *testing.T) {
	spec := memberStateSpec(t)
	a, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	walk := owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionRelaunch}}
	tests := map[string]memberFacts{
		"no walk":               {Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Evidence: dispositionFirstLaunch},
		"unknown launchability": {Discovered: true, Live: &NodeClassification{Launchability: "HMM"}, Walk: walk, Evidence: dispositionFirstLaunch},
		"no live state":         {Discovered: true, Walk: walk, Evidence: dispositionFirstLaunch},
		"unknown evidence":      {Discovered: true, Live: &NodeClassification{Launchability: Launchable}, Walk: walk, Evidence: "WEIRD"},
		"unknown owed evidence": {Located: &role{name: "r2", class: roleClassTesting}, Walk: owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: "WEIRD"}}},
		"owes a pass":           {Located: &role{name: "r2", class: roleClassTesting}, Walk: owedWork{Phase: a, Snapshot: nodePhaseSnapshot{Disposition: dispositionSettledPass}}},
		"unfilled role":         {Located: &role{}, Walk: walk},
		"unmapped role class":   {Located: &role{name: "mystery", class: "SOMETHING_NEW"}, Walk: walk},
		"waitless repair":       {Located: &role{name: "breakfix", class: roleClassAwaitedFailure}, Walk: walk, RepairWindowStart: time.Now()},
		"anchorless repair":     {Located: &role{name: "breakfix", class: roleClassAwaitedFailure, wait: time.Hour}, Walk: walk},
	}
	for name, facts := range tests {
		facts.Hostname = "n1"
		if _, err := classifyMember(spec, a, facts, time.Now()); err == nil || !strings.Contains(err.Error(), "refusing") {
			t.Errorf("%s: err = %v, want a refused producer bug", name, err)
		}
	}
}

// a state the readers never met refuses instead of defaulting into a treatment
func TestMemberStateReadersRefuseUnknownState(t *testing.T) {
	martian := memberVerdict{State: "martian", Owed: "MNST"}
	in := selectReadyNodesInput{
		phase:        gatePhase(),
		discovered:   &DiscoverResult{},
		participants: map[string]string{"n1": "dom1"},
		absentHolds:  map[string]memberHold{"n1": {Hostname: "n1", Verdict: martian}},
	}
	if _, _, err := selectReadyNodes(in); err == nil || !strings.Contains(err.Error(), "refusing a producer bug") {
		t.Errorf("err = %v, want the gate to refuse an unknown absent state", err)
	}
	in.discovered = &DiscoverResult{Nodes: []NodeClassification{classified("n2", "dom1", Launchable)}}
	in.participants, in.absentHolds = nil, nil
	in.verdicts = map[string]memberVerdict{"n2": martian}
	if _, _, err := selectReadyNodes(in); err == nil || !strings.Contains(err.Error(), "refusing a producer bug") {
		t.Errorf("err = %v, want the gate to refuse an unknown present state", err)
	}
}

func TestMemberStateVocabularyIsComplete(t *testing.T) {
	assertVocabularyComplete(t, "memberState", "allMemberStates")
}

// a member in the testing role it owes, judged at a later phase, whose attempts
// are spent and whose route took it to an unhealthy destination is written off
func TestPlaceOfWritesOffAMemberInItsOwedRoleJudgedAtALaterPhase(t *testing.T) {
	route := failureRoute{toRole: "rma", routed: true, destination: role{name: "rma", class: roleClassUnhealthyFailure}}
	f := memberFacts{Located: &role{name: "snst_role", class: roleClassTesting}}
	got, err := placeOf(f, workAt{evidence: dispositionSettledExhausted, route: route, inRole: true}, time.Now())
	if err != nil || got.ignored != ignoredWrittenOff || got.sentTo != "rma" {
		t.Errorf("placeOf = %+v, %v, want written off to rma", got, err)
	}
}
