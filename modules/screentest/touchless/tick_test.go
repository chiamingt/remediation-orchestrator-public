// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the tick preamble and its one snapshot
package touchless

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// begin_tick is the preamble: a half-wired assembly or a cluster that cannot
// honor the spec's role contract stops the tick before any snapshot is taken

func TestBeginTickVerifiesAssemblyThenRoleContract(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	if _, err := New(Deps{}).beginTick(nil, spec, liveScope(t), false); err == nil || !strings.Contains(err.Error(), "capabilities") {
		t.Errorf("half-wired preamble = %v, want the assembly named before any capability is touched", err)
	}

	cluster.verifyErr = errBoom
	if _, err := module.beginTick(nil, spec, liveScope(t), false); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Errorf("contract failure = %v, want it propagated", err)
	}
	cluster.verifyErr = nil
	if _, err := module.beginTick(nil, spec, liveScope(t), false); err != nil {
		t.Errorf("preamble = %v, want nil", err)
	}
	// every role the pipeline may touch; coverage and intake declaration are
	// spec facts, refused at load, not part of this tick-time contract
	if fmt.Sprint(cluster.contractRoles) != "[breakfix screening]" {
		t.Errorf("contract roles = %v, want every role", cluster.contractRoles)
	}
}

// a release role holds no placement, and the pipeline's own routing record
// finds its node again, so every filter shape loads and ticks
func TestBeginTickAcceptsReleaseRolesUnderEveryFilter(t *testing.T) {
	cluster := newFakeCluster()
	module := New(cluster.deps())
	spec, err := module.resolveSpec(releaseSpec())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	for name, eligible := range map[string]eligibleNodes{
		"all nodes": {kind: eligibleAll},
		"listed":    {kind: eligibleNamed, names: []string{"n1", "n2"}, exactNames: true},
		"lone name": {kind: eligibleNamed, names: []string{"n1"}},
		"unscoped":  {},
	} {
		cluster.eligible = eligible
		if _, err = module.beginTick(nil, spec, liveScope(t), false); err != nil {
			t.Errorf("beginTick under %s: %v, want it accepted", name, err)
		}
	}
}

// classifyMemo is scoped per phase: the same hostname asked at two phases in
// one tick issues two ClassifyNodes calls, but asked twice at one phase
// issues one
func TestClassifyMemoScopedPerPhase(t *testing.T) {
	cluster := newFakeCluster()
	cluster.groups["node-a"] = "dom1"
	module := New(cluster.deps())
	tick := &TickContext{deps: cluster.deps(), memo: tickMemo{classifications: map[classifyKey]NodeClassification{}}}

	if _, err := module.classifyMemo(nil, tick, []string{"node-a"}, pipeline.PhaseSNST, groupingUnitDomain); err != nil {
		t.Fatalf("classifyMemo: %v", err)
	}
	if _, err := module.classifyMemo(nil, tick, []string{"node-a"}, pipeline.PhaseSNST, groupingUnitDomain); err != nil {
		t.Fatalf("classifyMemo: %v", err)
	}
	if cluster.classifyCalls != 1 {
		t.Errorf("asked twice at one phase = %d calls, want 1", cluster.classifyCalls)
	}

	if _, err := module.classifyMemo(nil, tick, []string{"node-a"}, pipeline.PhaseMNST, groupingUnitDomain); err != nil {
		t.Fatalf("classifyMemo: %v", err)
	}
	if cluster.classifyCalls != 2 {
		t.Errorf("asked at a second phase = %d calls, want 2", cluster.classifyCalls)
	}
}

// stampRepairWindowStart runs inside beginTick itself: an ENTERED newer than
// the participant's last run moves the repair anchor onto the tick's own
// participation snapshot; an entry no newer than the run leaves the anchor
// on the run itself, never zero
func TestBeginTickStampsRepairWindowStartFromNewerEntry(t *testing.T) {
	lastActiveAt := time.Unix(100, 0)
	run := func(t *testing.T, enteredAt time.Time, wantStamped bool) {
		t.Helper()
		cluster := newFakeCluster().seedParticipant("n1", "dom1", lastActiveAt)
		cluster.remediationByHostname = map[string]remediationEvents{"n1": {EnteredAt: enteredAt}}
		module := New(cluster.deps())
		spec, err := module.resolveSpec(engineRootDict())
		if err != nil {
			t.Fatalf("resolveSpec: %v", err)
		}
		tick := mustTick(t, module, spec)
		got := tick.participation["n1"].RepairWindowStart
		if wantStamped != got.Equal(enteredAt) {
			t.Errorf("RepairWindowStart = %v, want stamped=%v (entered %v vs last active %v)", got, wantStamped, enteredAt, lastActiveAt)
		}
		if !wantStamped && !got.Equal(lastActiveAt) {
			t.Errorf("RepairWindowStart = %v, want the run's own clock %v, never zero", got, lastActiveAt)
		}
		// an open entry older than the last run is an earlier trip, not a repair
		if open := tick.participation["n1"].OpenRemediationEntry; open != wantStamped {
			t.Errorf("OpenRemediationEntry = %v, want %v", open, wantStamped)
		}
	}
	t.Run("entered after the last run", func(t *testing.T) {
		run(t, lastActiveAt.Add(time.Minute), true)
	})
	t.Run("entered before the last run", func(t *testing.T) {
		run(t, lastActiveAt.Add(-time.Minute), false)
	})
}

// stampRepairWindowStart's RemediationEvents input is a replay-safe
// activity argument: order must not depend on map iteration, so it goes out
// sorted regardless of how many hostnames the tick carries
func TestStampRepairWindowStartSortsHostnames(t *testing.T) {
	cluster := newFakeCluster()
	hostnames := []string{"n9", "n2", "n7", "n1", "n5", "n8", "n3", "n6", "n4", "n10", "n12", "n11"}
	for _, hostname := range hostnames {
		cluster.seedParticipant(hostname, "dom1", time.Unix(50, 0))
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	mustTick(t, module, spec)
	if len(cluster.remediationCalls) != 1 {
		t.Fatalf("remediationCalls = %+v, want exactly one read", cluster.remediationCalls)
	}
	got := cluster.remediationCalls[0]
	if !sort.StringsAreSorted(got) {
		t.Errorf("remediationCalls[0] = %v, want hostnames sorted for a replay-safe activity input", got)
	}
}

// the remediation memo folds every consumer's ask into one production read
// per tick: beginTick's own repair-acceptance stamp and a later walk asking
// about the same hostname must not double the read
func TestRemediationEventsFetchedOncePerTickAcrossConsumers(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, LastEventAt: time.Unix(100, 0), NumberOfRuns: 1}).
		withTestStatus("st/mnst", "d-n1", nodeTestStatus{LatestEvent: EventFailed, LastEventAt: time.Unix(200, 0), NumberOfRuns: 2}).
		seedParticipant("n1", "dom1", time.Unix(50, 0))
	cluster.remediationByHostname = map[string]remediationEvents{
		"n1": {ExitedAt: time.Unix(300, 0)},
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(engineThreePhaseDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	tick := mustTick(t, module, spec)
	node := NodeRef{Hostname: "n1", DatacenterNodeID: "d-n1"}

	walkedOne(t, module, tick, node)
	if _, err := module.remediationEventsFor(nil, tick, []string{"n1"}); err != nil {
		t.Fatalf("remediationEventsFor: %v", err)
	}
	if len(cluster.remediationCalls) != 1 {
		t.Errorf("remediationCalls = %+v, want every consumer this tick folded into one production read", cluster.remediationCalls)
	}
}

// the tick's first read is the tick's truth: mutations after it are invisible
// until the next tick's snapshot

func TestTickSnapshotHoldsWithinATick(t *testing.T) {
	cluster := newFakeCluster()
	module, tick, phase := engineFixture(t, cluster)
	discovered := engineDiscovery("n1", "n2")
	if _, _, err := module.executeTestRounds(nil, tick, phase, discovered, engineSelect(2, "n1", "n2")); err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	cluster.withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	within, _, err := module.executeTestRounds(nil, tick, phase, discovered, engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds within the tick: %v", err)
	}
	if len(within.Passed) != 0 {
		t.Errorf("passed = %v, want none: the tick's snapshot predates the flip", within.Passed)
	}
	next, _, err := module.executeTestRounds(nil, retick(t, module, tick), phase, discovered, engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds next tick: %v", err)
	}
	if len(next.Passed) != 2 {
		t.Errorf("passed = %v, want both: the next tick snapshots fresh", next.Passed)
	}
}

// each preamble read fails the tick at its own seam: launch tags, active
// approvals, run participation, and standing conditions are the tick's
// inputs, and a tick built over a partial read would judge groups on facts
// it never had
func TestBeginTickFailsOnPreambleReadErrors(t *testing.T) {
	knobs := []struct {
		name string
		set  func(*fakeCluster)
	}{
		{"launch tags", func(f *fakeCluster) { f.tickTagsErr = errBoom }},
		{"active overrides", func(f *fakeCluster) { f.thresholdOverridesErr = errBoom }},
		{"run participation", func(f *fakeCluster) { f.participationErr = errBoom }},
		{"standing conditions", func(f *fakeCluster) { f.standingErr = errBoom }},
	}
	for _, knob := range knobs {
		t.Run(knob.name, func(t *testing.T) {
			cluster := newFakeCluster()
			knob.set(cluster)
			module := New(cluster.deps())
			spec, err := module.resolveSpec(engineRootDict())
			if err != nil {
				t.Fatalf("resolveSpec: %v", err)
			}
			if _, err := module.beginTick(nil, spec, liveScope(t), false); !errors.Is(err, errBoom) {
				t.Errorf("beginTick = %v, want the %s read failure to fail the tick", err, knob.name)
			}
		})
	}
}

// discovery walks its cohort before it labels the nodes, so the phase's first
// fold carries no labels and the launch reuses it with discovery's labels;
// the launch record must carry the labels the launch asked with
func TestReusedFoldCarriesTheCallersLabels(t *testing.T) {
	t.Parallel()
	module, cluster := runPipelineFixture()
	cluster.racks["n1"], cluster.racks["n2"] = "r1", "r1"
	if _, err := runPipelineDict(module, nil, engineRootDict(), liveScope(t), false); err != nil {
		t.Fatalf("runPipeline: %v", err)
	}
	started := recordWith(cluster.recorded, pipeline.NodeTransitionPhaseStarted)
	if started == nil || len(started.Nodes) != 2 {
		t.Fatalf("recorded = %+v, want one PHASE_STARTED row for n1 and n2", cluster.recorded)
	}
	for _, node := range started.Nodes {
		if node.Domain != "dom1" || node.Rack != "r1" {
			t.Errorf("started node %s labeled (%q, %q), want (dom1, r1)", node.Hostname, node.Domain, node.Rack)
		}
	}
}
