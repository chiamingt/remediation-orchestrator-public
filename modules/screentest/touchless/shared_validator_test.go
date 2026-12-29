// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

func sharedValidatorTest() suite {
	return suite{
		ScriptName: "example.star", WorkflowName: "dispatch",
		Invocations: []specInvocation{
			{TestEntryPoint: v3.TestEntryPoint{Reference: "snst-nvssvt:smoke", TestType: "SNST"}},
			{
				TestEntryPoint: v3.TestEntryPoint{Reference: "fast-nccl:single_node", TestType: "SNST"},
				Criteria: []v3.Criterion{{
					CriterionID: "busbw-floor",
					MetricName:  "busbw",
					Operation:   v3.OperationGE,
					Limit:       600.0,
				}},
			},
		},
	}
}

func TestDispatchSuiteIdentityPreservesLegacyNames(t *testing.T) {
	legacy := suite{ScriptName: "example.star", WorkflowName: "dispatch"}
	if got := legacy.name(pipeline.PhaseSNST); got != "example.star/dispatch" {
		t.Fatalf("legacy identity = %q, want the original script/workflow identity", got)
	}
	seen := map[string]bool{legacy.name(pipeline.PhaseSNST): true}
	test := sharedValidatorTest()
	for _, phase := range []pipeline.PhaseType{"smoke", "SMOKE", "full", `a[phase="b"]`, "two words"} {
		if seen[test.name(phase)] {
			t.Fatalf("phase %q reused identity %q", phase, test.name(phase))
		}
		seen[test.name(phase)] = true
		if test.validatorName() != legacy.validatorName() {
			t.Errorf("phase %q changed validator identity", phase)
		}
		// Changing catalog content must not create a second suite budget.
		changed := test
		changed.Invocations = test.Invocations[:1]
		if changed.name(phase) != test.name(phase) {
			t.Errorf("phase %q identity changed with its invocation count", phase)
		}
	}
}

func TestDispatchSuitesKeepIndependentTickSnapshots(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	// two phases' dispatch suites on one validator, read in one tick
	test := sharedValidatorTest()
	nodes := []NodeRef{{Hostname: "node-a", DatacenterNodeID: "registry-a"}}
	cluster.withTestStatus(test.name(pipeline.PhaseSNST), "registry-a", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	tick := &TickContext{
		scope: liveScope(t),
		deps:  cluster.deps(),
		memo:  tickMemo{testStatuses: map[string]*testStatusMemo{}},
	}
	read := func(tick *TickContext, phase pipeline.PhaseType) testRead {
		t.Helper()
		read, err := module.phaseEvidenceRaw(nil, tick, phase, test, nodes)
		if err != nil {
			t.Fatalf("read %s = %+v, error = %v", phase, read, err)
		}
		return read
	}
	snstRead, mnstRead := read(tick, pipeline.PhaseSNST), read(tick, pipeline.PhaseMNST)
	if snstRead.Statuses["registry-a"].LatestEvent != EventPassed || len(mnstRead.Statuses) != 0 {
		t.Fatalf("reads = %+v, %+v; want SNST passed and MNST unrun", snstRead, mnstRead)
	}
	if len(cluster.statusReads) != 2 || len(tick.memo.testStatuses) != 2 {
		t.Fatalf("reads = %v, memo entries = %d; want an independent snapshot per suite", cluster.statusReads, len(tick.memo.testStatuses))
	}
	if testNeedsRun(test, snstRead.Statuses, nodes, 3) || !testNeedsRun(test, mnstRead.Statuses, nodes, 3) {
		t.Fatal("want only the unrun MNST suite to need a launch")
	}
	cluster.withTestStatus(test.name(pipeline.PhaseMNST), "registry-a", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 3})
	if within := read(tick, pipeline.PhaseMNST); len(within.Statuses) != 0 || len(cluster.statusReads) != 2 {
		t.Fatalf("same-tick read = %+v; want the original unrun snapshot without another read", within)
	}
	nextTick := &TickContext{scope: liveScope(t), deps: cluster.deps(), memo: tickMemo{testStatuses: map[string]*testStatusMemo{}}}
	if next := read(nextTick, pipeline.PhaseMNST); next.Statuses["registry-a"].NumberOfRuns != 3 {
		t.Fatalf("next-tick MNST read = %+v; want its refreshed attempt count", next)
	}
	if next := read(nextTick, pipeline.PhaseSNST); next.Statuses["registry-a"].NumberOfRuns != 1 {
		t.Fatalf("next-tick SNST read = %+v; want its own attempt count", next)
	}
}

// suites sharing a validator are unique by (script, workflow, phase) under
// dispatch, which records the phase as the run's phase name, and by
// (script, workflow) otherwise, whose runs record no phase to read apart by;
// one validator never serves both kinds
func TestSharedValidatorUniquenessFollowsEvidenceIdentity(t *testing.T) {
	plain := suite{ScriptName: "example.star", WorkflowName: "dispatch"}
	for _, layout := range []struct {
		phases          []phaseSpec
		phaseSuiteNames []string
	}{
		{[]phaseSpec{{Name: pipeline.PhaseSNST}, {Name: pipeline.PhaseMNST}}, []string{"SNST", "MNST"}},
	} {
		dispatch := map[string]suite{"SNST": sharedValidatorTest(), "MNST": sharedValidatorTest()}
		if err := validateSuiteCoverage("example", layout.phases, layout.phaseSuiteNames, dispatch); err != nil {
			t.Errorf("dispatch suites = %v: %v; want suites sharing a dispatch validator accepted", layout.phaseSuiteNames, err)
		}
		shared := map[string]suite{"SNST": plain, "MNST": plain}
		if err := validateSuiteCoverage("example", layout.phases, layout.phaseSuiteNames, shared); err == nil {
			t.Errorf("plain suites = %v: want a shared non-dispatch validator refused", layout.phaseSuiteNames)
		}
		// a non-dispatch read has no phase filter, so it would count the
		// dispatch suite's runs; refused whichever suite comes first
		for _, mixed := range []map[string]suite{
			{"SNST": sharedValidatorTest(), "MNST": plain},
			{"SNST": plain, "MNST": sharedValidatorTest()},
		} {
			err := validateSuiteCoverage("example", layout.phases, layout.phaseSuiteNames, mixed)
			if err == nil || !strings.Contains(err.Error(), "needs its validator to itself") {
				t.Errorf("mixed suites = %v: error = %v; want a validator shared across dispatch and non-dispatch refused", layout.phaseSuiteNames, err)
			}
		}
	}
}

// a dispatch launch's scope is its phase, so a phaseless one is refused
func TestDispatchLaunchRequiresAPhase(t *testing.T) {
	req := launchRequest()
	req.Phase, req.Invocations = "", sharedValidatorTest().Invocations
	if err := validateLaunchRequest(req); err == nil || !strings.Contains(err.Error(), "belongs to no phase") {
		t.Errorf("error = %v, want an unscoped dispatch refused", err)
	}
}

// a planned launch's identity is its suite's evidence identity at its phase,
// or planning would dispatch a different suite from the one whose evidence is due
func TestPlannedLaunchIdentityMatchesItsSuite(t *testing.T) {
	t.Parallel()
	for _, test := range []suite{sharedValidatorTest(), {ScriptName: "st", WorkflowName: "snst"}} {
		action := newLaunchAction(pipeline.PhaseSNST, groupingUnitDomain, []NodeRef{{Hostname: "n1", DatacenterNodeID: "d-n1"}},
			test.ScriptName, test.WorkflowName, "dom1", 1, 0, nil, nil, test.Invocations)
		launched := suite{ScriptName: action.TestScriptName, WorkflowName: action.TestWorkflowName, Invocations: action.Invocations}
		if got, want := launched.name(action.Phase), test.name(pipeline.PhaseSNST); got != want {
			t.Errorf("action identity = %q, want its suite's %q", got, want)
		}
	}
}
