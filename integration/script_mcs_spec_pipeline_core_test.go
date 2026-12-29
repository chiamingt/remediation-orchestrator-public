// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package integration

// SNST/MNST core scenarios over the shared harness in spec_pipeline_sim.go;
// real launches cover "this tick launches X", seeded history rows cover
// prior-evidence shapes a run cannot produce deterministically (RUNNING holds,
// UNKNOWN with attempts, at-cap failures)

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest"
	screentesthistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
)

const (
	specCoreEngineScript = "e2e_spec_pipeline_core_engine.star"
	specCoreSnstWorkflow = "snst_phase"
	specCoreMnstWorkflow = "mnst_phase"
	specCoreMrstWorkflow = "multi_rack_screen_test"
	specCoreWlstWorkflow = "workload_screen_test_nemo_only"
)

// specCoreEngineStarlark is the spec-driven engine tick for an NVL72-shaped
// process; min_nodes carries the suite's lowered domain minimum and
// stagger_seconds is an argument so real-time runs avoid a literal sleep
const specCoreEngineStarlark = `
def build_spec(stagger_seconds):
    """
    Build the NVL72-shaped pipeline spec for one tick.

    Args:
        stagger_seconds: int, launch pacing within a batch; scenarios default it to the one-second minimum.

    Returns:
        dict: the pipeline spec.
    """
    return {
        "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "multirack": "multirack_reservation", "breakfix": "breakfix_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
        "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
        "suites": {
            "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
            "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
            "mrst": {"script_name": "group_suite.star", "workflow_name": "multi_rack_screen_test"},
            "wlst": {"script_name": "group_suite.star", "workflow_name": "workload_screen_test_nemo_only"},
        },
        "phases": [
            {
                "name": "SNST",
                "role": "screening",
                "suite": "snst",
                "grouping": {"unit": "node"},
                "launch": {"unit": "domain", "mode": "available"},
                "min_nodes": 1,
                "max_test_runs": 1,
                "stagger_seconds": stagger_seconds,
                "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
                "on_pass": {"to": "MNST", "via": "history"},
            },
            {
                "name": "MNST",
                "role": "screening",
                "suite": "mnst",
                "grouping": {"unit": "domain"},
                "launch": {"unit": "domain", "mode": "all_or_nothing"},
                "min_nodes": 4,
                "max_test_runs": 3,
                "stagger_seconds": stagger_seconds,
                "on_pass": {"to": "MRST", "via": "move"},
            },
            {
                "name": "MRST",
                "role": "multirack",
                "suite": "mrst",
                "grouping": {"unit": "domain"},
                "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
                "min_nodes": 4,
                "max_test_runs": 3,
                "stagger_seconds": stagger_seconds,
                "on_pass": {"to": "WLST", "via": "history"},
            },
            {
                "name": "WLST",
                "role": "multirack",
                "suite": "wlst",
                "grouping": {"unit": "domain"},
                "launch": {"unit": "domain", "mode": "all_or_nothing", "combine": 2},
                "min_nodes": 4,
                "max_test_runs": 1,
                "stagger_seconds": stagger_seconds,
                "on_pass": {"to_role": "healthy"},
            },
        ],
    }

def run_tick(stagger_seconds):
    """
    Run one spec-driven engine tick over every phase.

    Args:
        stagger_seconds: int, launch pacing within a batch.

    Returns:
        dict: launched hostnames and raised condition keys for the harness to assert on.
    """
    spec = touchless.resolve_spec(build_spec(stagger_seconds))
    tick = touchless.begin_tick(spec)
    conditions = []
    launched = []
    errors = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        conditions.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)
        errors.extend(outcome.errors)
    # raised keys are netted from the primitives' condition sets, since the
    # flush skips data-only kinds that the scenarios still assert on
    last_word = {}
    for conds in conditions:
        for key in conds.raised:
            last_word[key] = True
        for key in conds.clearing:
            last_word[key] = False
    touchless.flush_notifications(tick, conditions)
    return {
        "launched": launched,
        "raised": [key for key in last_word if last_word[key]],
        "errors": errors,
    }

def tick_entry(expected_launched, expected_raised, stagger_seconds):
    """
    Run one live tick under a fresh pipeline run and assert its launches.

    Asserted in-script because a script workflow's return value never reaches
    the test; durable effects are asserted Go-side against the store.

    Checks the exact raised set (not presence), so an unexpected extra raise
    fails instead of passing silently.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_raised: list[string], the exact condition keys the tick's flush must have raised.
        stagger_seconds: int, launch pacing within a batch.
    """
    summary = run_tick(stagger_seconds)
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert(sorted(expected_raised), sorted(summary["raised"]))
    testing.assert([], summary["errors"])

register_workflow(tick_entry)
`

// specCoreSuiteStarlark registers always-passing SNST/MNST validators under
// the node suite script; failure evidence is seeded, never produced by a
// validator, so every launched run resolves deterministically
const specCoreSuiteStarlark = `
def snst_phase(node_group):
    """
    Validate a group of nodes for the SNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

def mnst_phase(node_group):
    """
    Validate a group of nodes for the MNST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

screentest.validator(register_workflow(snst_phase))
screentest.validator(register_workflow(mnst_phase))
`

// specCoreGroupSuiteStarlark registers the MRST/WLST validators under the group
// suite script
const specCoreGroupSuiteStarlark = `
def multi_rack_screen_test(node_group):
    """
    Validate a group of nodes for the MRST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

def workload_screen_test_nemo_only(node_group):
    """
    Validate a group of nodes for the WLST phase.

    Args:
        node_group: screentest.NodeGroup, the group of nodes to validate.

    Returns:
        dict: containing the result of the validation
    """
    return {
        "result": True,
        "failure_reason": "",
        "failed_test": "",
        "repro_cmd": "",
        "log_path": "",
        "known_bad_nodes": {},
    }

screentest.validator(register_workflow(multi_rack_screen_test))
screentest.validator(register_workflow(workload_screen_test_nemo_only))
`

// specCoreFailingRegistry stands in for the node registry so a read outage
// can be shown to fail the whole tick instead of thinning a cohort
type specCoreFailingRegistry struct{}

func (specCoreFailingRegistry) ListNodeIDs(workflow.Context, noderegistry.ListNodeIDsArgs) ([]noderegistry.HostnameNodeID, error) {
	return nil, fmt.Errorf("registry unavailable")
}

// newSpecCoreSim declares this family's role reservations; the unhealthy
// reservation stays undeclared and unbound so a fixture there is a foreign
// reservation the pipeline must not strip
func newSpecCoreSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResMultirack, specSimResBreakfix, specSimResHealthy)
}

// specCoreBCMDown answers DOWN for chosen hostnames, enough to exercise the
// manager-health gate without a real manager
type specCoreBCMDown struct {
	down map[string]string
}

var _ touchless.BCMCapability = (*specCoreBCMDown)(nil)

func (b *specCoreBCMDown) UnavailableNodes(_ workflow.Context, hostnames []string) (map[string]string, error) {
	out := map[string]string{}
	for _, hostname := range hostnames {
		if reason, down := b.down[hostname]; down {
			out[hostname] = reason
		}
	}
	return out, nil
}

// setupSpecCoreEnv assembles the shared spec harness with this family's
// parameterization. useFailingRegistry swaps the registry capability for one
// whose reads error, for the row-11a scenario
func setupSpecCoreEnv(t *testing.T, sim *specSimCluster, useFailingRegistry bool) *TestEnvironment {
	t.Helper()
	return setupSpecCoreEnvWith(t, sim, useFailingRegistry, nil, nil)
}

// setupSpecCoreEnvWith is setupSpecCoreEnv with the manager-health
// capability substituted (nil keeps the harness's managerless
// all-clear) and an optional notification recorder
func setupSpecCoreEnvWith(t *testing.T, sim *specSimCluster, useFailingRegistry bool, bcm touchless.BCMCapability, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	harness := specSimHarness{
		config: specSimPipelineConfig(t, "screening", "multirack", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: specCoreEngineScript, source: specCoreEngineStarlark},
			{name: specSimNodeSuiteScript, source: specCoreSuiteStarlark},
			{name: specSimGroupSuiteScript, source: specCoreGroupSuiteStarlark},
		},
		bcm:           bcm,
		notifications: recorder,
	}
	if useFailingRegistry {
		harness.registry = specCoreFailingRegistry{}
	}
	return setupSpecSimEnv(t, sim, harness)
}

// runSpecCoreTick runs one engine tick as a registered workflow (minting a
// pipeline run requires the recorded script workflow run row only real
// workflow dispatch creates) and returns its error
func runSpecCoreTick(t *testing.T, env *TestEnvironment, expectedLaunched, expectedRaised []string, staggerSeconds int) error {
	t.Helper()
	if expectedLaunched == nil {
		expectedLaunched = []string{}
	}
	if expectedRaised == nil {
		expectedRaised = []string{}
	}
	run := runSpecSimEntry(env, "tick_entry", map[string]any{
		"expected_launched": expectedLaunched,
		"expected_raised":   expectedRaised,
		"stagger_seconds":   staggerSeconds,
	})
	if run == nil {
		t.Fatal("tick_entry run was nil")
	}
	return run.Get(env.Context(), nil)
}

func mustRunSpecCoreTick(t *testing.T, env *TestEnvironment, expectedLaunched, expectedRaised []string) {
	t.Helper()
	if err := runSpecCoreTick(t, env, expectedLaunched, expectedRaised, 1); err != nil {
		t.Fatalf("tick_entry: %v", err)
	}
}

// TestMCSSpecPipelineCoreSnstMnstPrerequisiteGating proves MNST never launches
// for a domain while its SNST evidence is unresolved: tick 1 launches SNST
// only, and once the real SNST runs pass, tick 2 launches MNST for both domains
func TestMCSSpecPipelineCoreSnstMnstPrerequisiteGating(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	all := append(append([]string{}, domain1...), domain2...)
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	domains := map[string][]string{"nvl72rack1": domain1, "nvl72rack2": domain2}

	mustRunSpecCoreTick(t, env, all, nil)
	for _, node := range all {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}
	requireSpecCoreDomainDispatches(t, env, specSimSNST, "snst", domains)

	awaitSpecSimVerdicts(t, env, specSimSNST, all, screentesthistory.EventTypePassed)

	mustRunSpecCoreTick(t, env, all, nil)
	for _, node := range all {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	requireSpecCoreDomainDispatches(t, env, specSimMNST, "mnst", domains)
}

// requireSpecCoreDomainDispatches pins one dispatch per domain carrying
// exactly that domain's nodes, tagged with the pipeline tag and the domain; the
// lowercase phase tag is its own subtest so a case question cannot mask the rest
func requireSpecCoreDomainDispatches(t *testing.T, env *TestEnvironment, test specSimTest, lowercasePhaseTag string, domains map[string][]string) {
	t.Helper()
	dispatches := specSimNewDispatches(t, env, test, specSeedRunPrefix, map[string]bool{})
	if len(dispatches) != len(domains) {
		t.Fatalf("%s dispatches = %+v, want one per domain (%d)", test.workflow, dispatches, len(domains))
	}
	byDomain := map[string]specSimDispatch{}
	for _, dispatch := range dispatches {
		for domain, nodes := range domains {
			want := slices.Sorted(slices.Values(nodes))
			if slices.Equal(dispatch.Nodes, want) {
				byDomain[domain] = dispatch
			}
		}
	}
	for domain := range domains {
		dispatch, ok := byDomain[domain]
		if !ok {
			t.Errorf("%s: no dispatch carries exactly domain %s's nodes; dispatches = %+v", test.workflow, domain, dispatches)
			continue
		}
		for _, tag := range []string{screentest.E2ETouchlessPipelineTag, domain} {
			if !slices.Contains(dispatch.Tags, tag) {
				t.Errorf("%s dispatch for %s tags = %v, missing %q", test.workflow, domain, dispatch.Tags, tag)
			}
		}
	}
	// run filters match tags exactly, so launches carry the lowercase phase
	// name ("snst"/"mnst") as well as the pipeline tag
	t.Run(test.workflow+" carries the lowercase phase tag", func(t *testing.T) {
		for domain, dispatch := range byDomain {
			if !slices.Contains(dispatch.Tags, lowercasePhaseTag) {
				t.Errorf("%s dispatch for %s tags = %v, missing the lowercase phase tag %q", test.workflow, domain, dispatch.Tags, lowercasePhaseTag)
			}
		}
	})
}

// TestMCSSpecPipelineCoreMnstRunningPeersWithholdLateCatchup pins that with
// three of four domain members mid-MNST the late catch-up member does not
// launch, because a group mid-test only waits
func TestMCSSpecPipelineCoreMnstRunningPeersWithholdLateCatchup(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	lateCatchupNode := nodes[len(nodes)-1]
	runningNodes := nodes[:len(nodes)-1]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, runningNodes, "nvl72rack1", screentesthistory.EventTypeRunning, base, 1)

	// the exact launched=nil is the no-launch pin; the late member's wait is
	// recorded once
	mustRunSpecCoreTick(t, env, nil, nil)
	expectSpecSimSkippedOnce(t, env, lateCatchupNode, pipeline.PhaseMNST)
}

// TestMCSSpecPipelineCoreMnstLateCatchupRelaunchesWithPassedPeers pins that the
// whole grouping-unit cohort relaunches when a member is late, because a
// multi-node test certifies the set, and no passed peer graduates meanwhile
func TestMCSSpecPipelineCoreMnstLateCatchupRelaunchesWithPassedPeers(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	passedPeers := nodes[:specSimMinNodes]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, passedPeers, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)

	mustRunSpecCoreTick(t, env, nodes, nil)

	// the relaunch is MNST, and it is one dispatch for the whole domain
	for _, node := range nodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	if dispatches := specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{}); len(dispatches) != 1 ||
		!slices.Equal(dispatches[0].Nodes, slices.Sorted(slices.Values(nodes))) {
		t.Errorf("MNST dispatches = %+v, want one carrying the whole domain %v", dispatches, nodes)
	}
	for _, node := range passedPeers {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionMovedToNextPhaseReservation, pipeline.PhaseMNST); got != 0 {
			t.Errorf("passed peer %s graduated mid-campaign: %d MOVED_TO_NEXT_PHASE_RESERVATION rows, want 0", node, got)
		}
	}
}

// TestMCSSpecPipelineCoreMnstUnderCapFailureRelaunchesWholeDomain pins that an
// under-cap FAILED and an UNKNOWN with attempts both retry the whole domain,
// passed peers included, with one PHASE_FAILED row and no graduation; each
// event is its own subtest because either alone triggers the relaunch
func TestMCSSpecPipelineCoreMnstUnderCapFailureRelaunchesWholeDomain(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name  string
		event screentesthistory.EventType
	}{
		{name: "UNKNOWN", event: screentesthistory.EventTypeUnknown},
		{name: "FAILED", event: screentesthistory.EventTypeFailed},
		// a skipped MNST attempt reruns the whole domain
		{name: "SKIPPED", event: screentesthistory.EventTypeSkipped},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sim := newSpecCoreSim(t)
			nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
			passedNodes := nodes[:len(nodes)-1]
			target := nodes[len(nodes)-1]
			env := setupSpecCoreEnv(t, sim, false)
			SeedRegistryNodes(t, env, nodes...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			base := specSimEvidenceBase()
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, passedNodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", testCase.event, base, 1)

			mustRunSpecCoreTick(t, env, nodes, nil)

			for _, node := range nodes {
				sim.requireOnlyReservation(t, node, specSimResScreening)
			}
			if testCase.event == screentesthistory.EventTypeFailed {
				if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
					t.Errorf("failed node PHASE_FAILED rows = %d, want exactly 1", got)
				}
			}
		})
	}
}

// TestMCSSpecPipelineCoreMnstExhaustedFailure covers MNST failure at the
// attempt cap: with no on_fail route the exhausted node is recorded
// PHASE_FAILED in place and its whole domain holds for an operator
func TestMCSSpecPipelineCoreMnstExhaustedFailure(t *testing.T) {
	t.Parallel()

	t.Run("remainder below quorum withholds and records the failure once", func(t *testing.T) {
		// two ticks over unchanged evidence keep exactly one PHASE_FAILED row
		sim := newSpecCoreSim(t)
		nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		target := nodes[0]
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, nodes...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 3)

		// the below-quorum remainder gets the same one review as the at-quorum
		// companion subtest below: MNST's park. MRST, blocked by the member
		// still owing MNST, stays silent while that review stands
		belowQuorumRaised := []string{"group_needs_review/MNST/nvl72rack1"}
		mustRunSpecCoreTick(t, env, nil, belowQuorumRaised)
		mustRunSpecCoreTick(t, env, nil, belowQuorumRaised)

		sim.requireOnlyReservation(t, target, specSimResScreening)
		if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
			t.Errorf("exhausted node PHASE_FAILED rows = %d, want exactly 1", got)
		}
		for _, node := range nodes[1:] {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("sibling %s launched MNST beside an exhausted peer below quorum: %d rows", node, got)
			}
		}
	})

	// an exhausted member holds the whole domain even when the remainder meets
	// quorum; the needs-review condition raises at MNST only, naming that member,
	// so the successor MRST gate stays silent, and two ticks keep one row each
	for _, event := range []screentesthistory.EventType{
		screentesthistory.EventTypeFailed, screentesthistory.EventTypeUnknown, screentesthistory.EventTypeSkipped,
	} {
		t.Run("remainder at quorum holds with the exhausted "+string(event)+" member", func(t *testing.T) {
			sim := newSpecCoreSim(t)
			nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
			target := nodes[0]
			peers := nodes[1:]
			recorder := &specSimNotificationRecorder{}
			env := setupSpecCoreEnvWith(t, sim, false, nil, recorder)
			SeedRegistryNodes(t, env, nodes...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			base := specSimEvidenceBase()
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, []string{target}, "nvl72rack1", event, base, 3)

			reviewKey := "group_needs_review/MNST/nvl72rack1"
			mustRunSpecCoreTick(t, env, nil, []string{reviewKey})
			mustRunSpecCoreTick(t, env, nil, []string{reviewKey})

			sim.requireOnlyReservation(t, target, specSimResScreening)
			if raises := recorder.raisesFor(reviewKey); len(raises) != 1 || !slices.Equal(raises[0].Hostnames, []string{target}) {
				t.Errorf("%s posts = %+v, want exactly one naming only [%s]", reviewKey, raises, target)
			}
			state := specSimNodeState(t, env, target)
			if state.CurrentPhase != pipeline.PhaseMNST || state.CurrentPhaseStatus != pipeline.PhaseStatusFailed || state.NextStep != pipeline.PhaseMNST {
				t.Errorf("exhausted node node_state = {phase=%s status=%s next=%s}, want MNST/FAILED/MNST",
					state.CurrentPhase, state.CurrentPhaseStatus, state.NextStep)
			}
			// the exhausted member keeps its recorded-in-place failure story,
			// exactly once — the hold never overwrites a settlement
			if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseFailed, pipeline.PhaseMNST); got != 1 {
				t.Errorf("exhausted node PHASE_FAILED rows = %d, want exactly 1", got)
			}
			if got := specSimTransitionCount(t, env, target, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
				t.Errorf("exhausted node relaunched MNST: %d PHASE_STARTED rows, want 0", got)
			}
			for _, node := range peers {
				if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
					t.Errorf("peer %s launched MNST beside an unrouted exhausted member at quorum: %d rows", node, got)
				}
				expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, target)
			}
		})
	}
}

// TestMCSSpecPipelineCoreSnstFailureRoutesToBreakfix pins the SNST failure
// route through the real move choreography: the failed node is quiesced under
// the [M] transient prefix, moved, resumed, then drained with the handoff's
// final reason; survivors wait within the grace, one PHASE_SKIPPED row each
func TestMCSSpecPipelineCoreSnstFailureRoutesToBreakfix(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	badNode := nodes[0]
	goodNodes := nodes[1:]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, goodNodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{badNode}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	// SNST judges each node alone but launches per domain, so the cap
	// condition keys on the domain
	mustRunSpecCoreTick(t, env, nil, []string{"failure_cap_exceeded/SNST/nvl72rack1"})

	sim.requireOnlyReservation(t, badNode, specSimResBreakfix)
	if !sim.isDrained(t, badNode) {
		t.Errorf("bad node: expected to be drained after the breakfix handoff")
	}
	if reason := sim.drainReason(t, badNode); strings.HasPrefix(reason, "[M]") || !strings.Contains(reason, "failed SNST") {
		t.Errorf("bad node drain reason = %q, want the route's final reason without the [M] transient prefix", reason)
	}
	requireSpecSimLastTransition(t, env, badNode, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
	for _, node := range goodNodes {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		if sim.isDrained(t, node) {
			t.Errorf("good node %s: should not be drained beside a failed peer", node)
		}
		skipped := requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST)
		if skipped.Reason == nil || !strings.Contains(*skipped.Reason, badNode) || !strings.Contains(*skipped.Reason, "breakfix") {
			t.Errorf("good node %s PHASE_SKIPPED reason = %v, want it to name breakfix peer %s", node, skipped.Reason, badNode)
		}
	}

	// tick 2 re-derives the same world: the route and the waits must not
	// re-record
	mustRunSpecCoreTick(t, env, nil, nil)
	if got := specSimTransitionCount(t, env, badNode, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST); got != 1 {
		t.Errorf("bad node ROUTED_TO_BREAKFIX rows = %d, want exactly 1", got)
	}
	for _, node := range goodNodes {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST); got != 1 {
			t.Errorf("good node %s PHASE_SKIPPED rows = %d, want exactly 1", node, got)
		}
	}
}

// TestMCSSpecPipelineCoreSnstFailureBelowQuorumBesideRoutedPeerWaitsSilently
// pins a minimum-size domain whose failed node routes out below quorum: the
// routed node is under repair, so the group waits silently and only the
// failure-cap condition raises; the at-quorum twin is SnstFailureRoutesToBreakfix
func TestMCSSpecPipelineCoreSnstFailureBelowQuorumBesideRoutedPeerWaitsSilently(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	badNode := nodes[0]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes[1:], "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{badNode}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

	mustRunSpecCoreTick(t, env, nil, []string{"failure_cap_exceeded/SNST/nvl72rack1"})

	sim.requireOnlyReservation(t, badNode, specSimResBreakfix)
	if !sim.isDrained(t, badNode) {
		t.Errorf("bad node: expected to be drained after the breakfix handoff")
	}
	for _, node := range nodes[1:] {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("good node %s launched MNST beside a coming routed peer: %d PHASE_STARTED rows", node, got)
		}
	}
}

// TestMCSSpecPipelineCoreSnstPriorUnknownRoutesToBreakfix pins that an SNST
// attempt left UNKNOWN at the phase cap settles exhausted and routes to
// breakfix, with a record that names the missing verdict
func TestMCSSpecPipelineCoreSnstPriorUnknownRoutesToBreakfix(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	unknownNode := nodes[0]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes[1:], "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{unknownNode}, "nvl72rack1", screentesthistory.EventTypeUnknown, base, 1)

	mustRunSpecCoreTick(t, env, nil, []string{"failure_cap_exceeded/SNST/nvl72rack1"})

	sim.requireOnlyReservation(t, unknownNode, specSimResBreakfix)
	if !sim.isDrained(t, unknownNode) {
		t.Errorf("prior unknown node: expected to be drained after the breakfix handoff")
	}
	routed := requireSpecSimLastTransition(t, env, unknownNode, pipeline.NodeTransitionRoutedToBreakfix, pipeline.PhaseSNST)
	if routed.CurrentPhaseStatus != pipeline.PhaseStatusFailed {
		t.Errorf("prior unknown node routed with status %s, want FAILED (exhausted without a verdict)", routed.CurrentPhaseStatus)
	}
	for _, node := range nodes[1:] {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("sibling %s advanced to MNST while the prior-unknown peer routed: %d rows", node, got)
		}
	}
}

// TestMCSSpecPipelineCoreEligibleNodesFilter pins that the operator filter
// narrows which nodes any phase may observe; no-match and never-scoped
// pipelines read an empty population and the tick does nothing
func TestMCSSpecPipelineCoreEligibleNodesFilter(t *testing.T) {
	t.Parallel()

	t.Run("explicit node list restricts the pipeline", func(t *testing.T) {
		sim := newSpecCoreSim(t)
		included := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		excluded := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, append(append([]string{}, included...), excluded...)...)
		scopeSpecSimPipeline(t, env, strings.Join(included, ","))

		mustRunSpecCoreTick(t, env, included, nil)

		for _, node := range included {
			requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
		}
		if transitions := specSimLastTransitions(t, env, excluded); len(transitions) != 0 {
			t.Errorf("excluded nodes recorded pipeline state: %+v", transitions)
		}
		for _, node := range excluded {
			sim.requireOnlyReservation(t, node, specSimResScreening)
		}
	})

	t.Run("no match launches no nodes", func(t *testing.T) {
		sim := newSpecCoreSim(t)
		nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, nodes...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterNoMatch)

		mustRunSpecCoreTick(t, env, nil, nil)

		if transitions := specSimLastTransitions(t, env, nodes); len(transitions) != 0 {
			t.Errorf("no-match nodes recorded pipeline state: %+v", transitions)
		}
		for _, node := range nodes {
			sim.requireOnlyReservation(t, node, specSimResScreening)
		}
	})

	t.Run("unscoped pipeline reads an empty population", func(t *testing.T) {
		// a pipeline nobody scoped must not touch the whole cluster
		sim := newSpecCoreSim(t)
		nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, nodes...)

		mustRunSpecCoreTick(t, env, nil, nil)

		if transitions := specSimLastTransitions(t, env, nodes); len(transitions) != 0 {
			t.Errorf("unscoped-pipeline nodes recorded pipeline state: %+v", transitions)
		}
		for _, node := range nodes {
			sim.requireOnlyReservation(t, node, specSimResScreening)
		}
	})
}

// TestMCSSpecPipelineCoreEligibleNodesFilterUpdateAppliesNextTick pins that
// each tick reads the filter fresh: a newly included domain starts SNST and a
// newly excluded domain gets nothing more, even after its SNST passed
func TestMCSSpecPipelineCoreEligibleNodesFilterUpdateAppliesNextTick(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	firstDomain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	secondDomain := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, append(append([]string{}, firstDomain...), secondDomain...)...)
	scopeSpecSimPipeline(t, env, strings.Join(firstDomain, ","))

	mustRunSpecCoreTick(t, env, firstDomain, nil)
	awaitSpecSimVerdicts(t, env, specSimSNST, firstDomain, screentesthistory.EventTypePassed)

	scopeSpecSimPipeline(t, env, strings.Join(secondDomain, ","))
	mustRunSpecCoreTick(t, env, secondDomain, nil)

	for _, node := range firstDomain {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("filtered-out node %s advanced to MNST: %d PHASE_STARTED rows", node, got)
		}
	}
	for _, node := range secondDomain {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST)
	}

	// the newly included domain advances to MNST once its SNST passes, and
	// the filtered-out domain still gets nothing
	awaitSpecSimVerdicts(t, env, specSimSNST, secondDomain, screentesthistory.EventTypePassed)
	mustRunSpecCoreTick(t, env, secondDomain, nil)
	for _, node := range secondDomain {
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
	for _, node := range firstDomain {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("filtered-out node %s advanced to MNST: %d PHASE_STARTED rows", node, got)
		}
	}
}

// TestMCSSpecPipelineCoreUnhealthyReservationPeer ports the unhealthy-peer
// cohort gating. The unhealthy reservation is not a role this spec declares,
// so its occupants are outside every discovery
func TestMCSSpecPipelineCoreUnhealthyReservationPeer(t *testing.T) {
	t.Parallel()

	t.Run("peer without run history owes the domain nothing", func(t *testing.T) {
		// a node with no pipeline evidence in an unknown reservation is simply
		// absent, so the remaining cohort meets quorum and launches
		sim := newSpecCoreSim(t)
		healthy := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		unhealthyPeer := "nvl72rack1-unhealthy"
		sim.addNode(t, unhealthyPeer, "nvl72rack1", specSimResUnhealthy)
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, append(append([]string{}, healthy...), unhealthyPeer)...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, healthy, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

		mustRunSpecCoreTick(t, env, healthy, nil)

		sim.requireOnlyReservation(t, unhealthyPeer, specSimResUnhealthy)
		for _, node := range healthy {
			requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
		}
	})

	t.Run("participant peer vanished from every role proceeds at quorum", func(t *testing.T) {
		// the engine writes nothing for a node in no known role: the operator UI
		// derives its MISSING lane from the untouched projection, and a record
		// here would advance it and erase that visibility
		sim := newSpecCoreSim(t)
		healthy := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
		unhealthyPeer := "nvl72rack1-unhealthy"
		sim.addNode(t, unhealthyPeer, "nvl72rack1", specSimResUnhealthy)
		env := setupSpecCoreEnv(t, sim, false)
		SeedRegistryNodes(t, env, append(append([]string{}, healthy...), unhealthyPeer)...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
		base := specSimEvidenceBase()
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, healthy, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
		seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{unhealthyPeer}, "nvl72rack1", screentesthistory.EventTypeFailed, base, 1)

		mustRunSpecCoreTick(t, env, healthy, nil)

		sim.requireOnlyReservation(t, unhealthyPeer, specSimResUnhealthy)
		if got := len(specSimLastTransitions(t, env, []string{unhealthyPeer})); got != 0 {
			t.Errorf("vanished peer %s recorded pipeline state: %d rows, want 0 (its stale projection is the missing-lane signal)", unhealthyPeer, got)
		}
		for _, node := range healthy {
			requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
		}
	})
}

// TestMCSSpecPipelineCoreResolvingPeerHoldsDomain pins that a temporarily
// unavailable peer (ALLOCATED, will come back) holds the group, and the waiting
// members' records name the node and cause; launching around it would strand it
func TestMCSSpecPipelineCoreResolvingPeerHoldsDomain(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	allocatedPeer := "nvl72rack1-allocated"
	sim.addNode(t, allocatedPeer, "nvl72rack1", specSimResScreening)
	sim.setSlurmState(t, allocatedPeer, "ALLOCATED")
	env := setupSpecCoreEnv(t, sim, false)
	all := append(append([]string{}, viable...), allocatedPeer)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, all, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

	mustRunSpecCoreTick(t, env, nil, nil)

	sim.requireOnlyReservation(t, allocatedPeer, specSimResScreening)
	for _, node := range viable {
		skipped := requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseSkipped, pipeline.PhaseMNST)
		if skipped.Reason == nil || !strings.Contains(*skipped.Reason, allocatedPeer) || !strings.Contains(*skipped.Reason, "ALLOCATED") {
			t.Errorf("node %s PHASE_SKIPPED reason = %v, want it to name %s and its ALLOCATED state", node, skipped.Reason, allocatedPeer)
		}
	}
}

// TestMCSSpecPipelineCoreNonLaunchablePeerCohortGating ports the
// non-launchable peer family with a genuinely broken peer (DOWN promises
// nothing about coming back): the peer is excluded and the domain is judged
// on what remains: quorum met launches, below quorum withholds
func TestMCSSpecPipelineCoreNonLaunchablePeerCohortGating(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		phase       pipeline.PhaseType
		viableNodes int
		wantLaunch  bool
		// wantRaised is the exact raised set for this case: the subject
		// phase's own cohort_thinned/insufficient_nodes, the unhealthy_nodes
		// key at the phase the down peer owes (rule 6), plus graduation_held
		// from SNST, keyed on the held node SNST judges alone
		wantRaised []string
	}{
		{name: "MNST: remaining cohort meets minimum", phase: pipeline.PhaseMNST, viableNodes: specSimMinNodes, wantLaunch: true, wantRaised: []string{
			"cohort_thinned/MNST/nvl72rack1", "graduation_held/SNST/nvl72rack1", "unhealthy_nodes/MNST/",
		}},
		{name: "MNST: remaining cohort is below minimum", phase: pipeline.PhaseMNST, viableNodes: specSimMinNodes - 1, wantLaunch: false, wantRaised: []string{
			"graduation_held/SNST/nvl72rack1", "insufficient_nodes/MNST/nvl72rack1", "unhealthy_nodes/MNST/",
		}},
		// MRST and WLST variants of the same shape
		{name: "WLST: remaining cohort meets minimum", phase: pipeline.PhaseWLST, viableNodes: specSimMinNodes, wantLaunch: true, wantRaised: []string{
			"cohort_thinned/WLST/nvl72rack1", "graduation_held/MRST/nvl72rack1", "unhealthy_nodes/WLST/",
		}},
		{name: "WLST: remaining cohort is below minimum", phase: pipeline.PhaseWLST, viableNodes: specSimMinNodes - 1, wantLaunch: false, wantRaised: []string{
			"graduation_held/MRST/nvl72rack1", "insufficient_nodes/WLST/nvl72rack1", "unhealthy_nodes/WLST/",
		}},
		{name: "MRST: remaining cohort meets minimum (pairs with a ready partner domain)", phase: pipeline.PhaseMRST, viableNodes: specSimMinNodes, wantLaunch: true, wantRaised: []string{
			"cohort_thinned/MRST/nvl72rack1", "unhealthy_nodes/MRST/",
		}},
		{name: "MRST: remaining cohort is below minimum (beside a ready partner domain)", phase: pipeline.PhaseMRST, viableNodes: specSimMinNodes - 1, wantLaunch: false, wantRaised: []string{
			"insufficient_nodes/MRST/nvl72rack1", "unhealthy_nodes/MRST/",
		}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sim := newSpecCoreSim(t)
			viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, testCase.viableNodes)
			downPeer := "nvl72rack1-down"
			sim.addNode(t, downPeer, "nvl72rack1", specSimResScreening)
			sim.setSlurmState(t, downPeer, "DOWN")
			env := setupSpecCoreEnv(t, sim, false)
			all := append(append([]string{}, viable...), downPeer)
			allNodes := slices.Clone(all)

			// the partner domain is what lets the viable cohort pair at all; the
			// below-minimum cases get it too, so their no-launch is attributable
			// to the shortfall (a counted member due, short, nothing coming
			// raises insufficient_nodes even with a ready partner)
			var partner []string
			needsPartner := testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST
			if needsPartner {
				partner = addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
				allNodes = append(allNodes, partner...)
			}
			SeedRegistryNodes(t, env, allNodes...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			base := specSimEvidenceBase()

			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, all, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			if testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST {
				// the DOWN peer's break is new at the subject phase, not a
				// standing graduation mismatch: it passed every prior phase
				// same as its peers (including the MNST->multirack move) and
				// only goes non-launchable at the phase under test
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, all, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
				for _, node := range all {
					sim.moveNode(t, node, specSimResMultirack)
				}
				sim.setSlurmState(t, downPeer, "DOWN")
			}
			if testCase.phase == pipeline.PhaseWLST {
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, all, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			}
			if testCase.phase == pipeline.PhaseMRST {
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				for _, node := range partner {
					sim.moveNode(t, node, specSimResMultirack)
				}
			}
			if testCase.phase == pipeline.PhaseWLST && needsPartner {
				// the partner must reach WLST too: pass it through SNST, MNST
				// and MRST so it is a ready pair candidate
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				for _, node := range partner {
					sim.moveNode(t, node, specSimResMultirack)
				}
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
			}

			expectedLaunched := []string{}
			if testCase.wantLaunch {
				expectedLaunched = slices.Clone(viable)
				if needsPartner {
					expectedLaunched = append(expectedLaunched, partner...)
				}
			}
			mustRunSpecCoreTick(t, env, expectedLaunched, testCase.wantRaised)

			downPeerReservation := specSimResScreening
			if testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST {
				downPeerReservation = specSimResMultirack
			}
			sim.requireOnlyReservation(t, downPeer, downPeerReservation)
			// the non-launchable member gets one EXCLUDED row at the phase it
			// owes, coded SLURM_UNHEALTHY with the state named; WLST shares the
			// reservation but only the owed phase records the exclusion
			requireSpecSimTransitionOnce(t, env, downPeer, pipeline.NodeTransitionExcluded, testCase.phase,
				pipeline.ReasonCodeSlurmUnhealthy, "DOWN")
			requireSpecSimExcludedProjection(t, env, downPeer, testCase.phase)
		})
	}
}

// TestMCSSpecPipelineCoreBCMDownPeerCohortGating pins that a peer's cohort is
// gated on the cluster manager's health read, not Slurm's: the BCM-down member
// is excluded at discovery and never launched, and the rest launch if quorum
// allows, as in NonLaunchablePeerCohortGating's Slurm-DOWN shape
func TestMCSSpecPipelineCoreBCMDownPeerCohortGating(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		viableNodes int
		wantMnst    bool
		wantRaised  []string
	}{
		{name: "remaining cohort meets minimum", viableNodes: specSimMinNodes, wantMnst: true, wantRaised: []string{
			"cohort_thinned/MNST/nvl72rack1", "graduation_held/SNST/nvl72rack1", "nodes_ineligible/MNST/",
		}},
		{name: "remaining cohort is below minimum", viableNodes: specSimMinNodes - 1, wantMnst: false, wantRaised: []string{
			"graduation_held/SNST/nvl72rack1", "insufficient_nodes/MNST/nvl72rack1", "nodes_ineligible/MNST/",
		}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sim := newSpecCoreSim(t)
			viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, testCase.viableNodes)
			bcmDownPeer := "nvl72rack1-bcmdown"
			sim.addNode(t, bcmDownPeer, "nvl72rack1", specSimResScreening)
			bcm := &specCoreBCMDown{down: map[string]string{bcmDownPeer: "BCM status is DOWN"}}
			env := setupSpecCoreEnvWith(t, sim, false, bcm, nil)
			all := append(append([]string{}, viable...), bcmDownPeer)
			SeedRegistryNodes(t, env, all...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, all, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

			expectedLaunched := []string{}
			if testCase.wantMnst {
				expectedLaunched = viable
			}
			mustRunSpecCoreTick(t, env, expectedLaunched, testCase.wantRaised)

			sim.requireOnlyReservation(t, bcmDownPeer, specSimResScreening)
			// one EXCLUDED at MNST, NODE_NOT_ELIGIBLE, naming the manager's verdict
			requireSpecSimTransitionOnce(t, env, bcmDownPeer, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST,
				pipeline.ReasonCodeNodeNotEligible, "BCM status is DOWN")
			requireSpecSimExcludedProjection(t, env, bcmDownPeer, pipeline.PhaseMNST)
		})
	}
}

// TestMCSSpecPipelineCoreNonLaunchablePassedNodeDoesNotGraduate pins that a node
// with pass evidence but a broken live state is not moved: the viable peers
// graduate, and the broken node stays put under the graduation_held condition
func TestMCSSpecPipelineCoreNonLaunchablePassedNodeDoesNotGraduate(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	viable := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	downPeer := "nvl72rack1-down"
	sim.addNode(t, downPeer, "nvl72rack1", specSimResScreening)
	sim.setSlurmState(t, downPeer, "DOWN")
	env := setupSpecCoreEnv(t, sim, false)
	all := append(append([]string{}, viable...), downPeer)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, all, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, all, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)

	// the down peer owes MRST, but MRST discovery never sees it — it still
	// sits in the screening role, so no unhealthy_nodes key names it (rule 6).
	// The graduates reach MRST as its only domain, so they wait partnerless
	mustRunSpecCoreTick(t, env, nil, []string{
		"graduation_held/MNST/nvl72rack1",
		"graduation_held/SNST/nvl72rack1",
		"no_launch_partner/MRST/nvl72rack1",
	})

	for _, node := range viable {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
		if sim.isDrained(t, node) {
			t.Errorf("graduated node %s left drained after the move choreography", node)
		}
	}
	sim.requireOnlyReservation(t, downPeer, specSimResScreening)
}

// TestMCSSpecPipelineCoreForeignMembershipSurvivesGraduationMove pins that the
// removable set of a move derives from the bound roles' reservations, so a
// membership the pipeline neither owns nor declared follows the node untouched
func TestMCSSpecPipelineCoreForeignMembershipSurvivesGraduationMove(t *testing.T) {
	t.Parallel()

	const foreignReservation = "operator_burnin_reservation"
	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	carrier := nodes[0]
	sim.joinReservation(t, carrier, foreignReservation)
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)

	// the graduated domain reaches MRST alone, so it waits partnerless
	mustRunSpecCoreTick(t, env, nil, []string{"no_launch_partner/MRST/nvl72rack1"})

	for _, node := range nodes[1:] {
		sim.requireOnlyReservation(t, node, specSimResMultirack)
	}
	want := []string{specSimResMultirack, foreignReservation}
	if got := sim.reservationsOf(t, carrier); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("carrier reservations = %v, want %v — the graduation move must not strip a foreign membership", got, want)
	}
}

// TestMCSSpecPipelineCoreUnregisteredPeerExcluded pins that a node without a
// durable identity cannot take a transition, so it surfaces as the
// unregistered_nodes condition and the registered cohort proceeds at quorum
func TestMCSSpecPipelineCoreUnregisteredPeerExcluded(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name  string
		phase pipeline.PhaseType
		// wantRaised is the exact engine-produced raised set. MRST and WLST
		// share the multirack role, so both phases' discovery sees the
		// unregistered occupant and each raises its own group-less key
		wantRaised []string
	}{
		{name: "MNST", phase: pipeline.PhaseMNST, wantRaised: []string{
			"unregistered_nodes/MNST/", "unregistered_nodes/SNST/",
		}},
		// MRST and WLST variants of the same shape
		{name: "WLST", phase: pipeline.PhaseWLST, wantRaised: []string{
			"unregistered_nodes/MRST/", "unregistered_nodes/WLST/",
		}},
		{name: "MRST", phase: pipeline.PhaseMRST, wantRaised: []string{
			"unregistered_nodes/MRST/", "unregistered_nodes/WLST/",
		}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sim := newSpecCoreSim(t)
			registered := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
			unregisteredPeer := "nvl72rack1-node5"
			sim.addNode(t, unregisteredPeer, "nvl72rack1", specSimResScreening)
			env := setupSpecCoreEnv(t, sim, false)
			allKnown := slices.Clone(registered)

			var partner []string
			needsPartner := testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST
			if needsPartner {
				partner = addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
				allKnown = append(allKnown, partner...)
			}
			SeedRegistryNodes(t, env, allKnown...)
			scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
			base := specSimEvidenceBase()

			seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, registered, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			if testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST {
				// a real MNST pass relocates the cohort before MRST/WLST read it; the
				// unregistered peer rides along so the condition surfaces wherever
				// the occupant scan finds it
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, registered, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
				for _, node := range registered {
					sim.moveNode(t, node, specSimResMultirack)
				}
				sim.moveNode(t, unregisteredPeer, specSimResMultirack)
			}
			if testCase.phase == pipeline.PhaseWLST {
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, registered, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
			}
			if testCase.phase == pipeline.PhaseMRST {
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				for _, node := range partner {
					sim.moveNode(t, node, specSimResMultirack)
				}
			}
			if testCase.phase == pipeline.PhaseWLST {
				// WLST pairs by domain: the partner must be a ready pair
				// candidate so the registered cohort can launch at all
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMNST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
				for _, node := range partner {
					sim.moveNode(t, node, specSimResMultirack)
				}
				seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimMRST, partner, "nvl72rack2", screentesthistory.EventTypePassed, base, 1)
			}

			expectedLaunched := slices.Clone(registered)
			if needsPartner {
				expectedLaunched = append(expectedLaunched, partner...)
			}
			mustRunSpecCoreTick(t, env, expectedLaunched, testCase.wantRaised)

			for _, node := range registered {
				requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, testCase.phase)
			}
			unregisteredPeerReservation := specSimResScreening
			if testCase.phase == pipeline.PhaseMRST || testCase.phase == pipeline.PhaseWLST {
				unregisteredPeerReservation = specSimResMultirack
			}
			sim.requireOnlyReservation(t, unregisteredPeer, unregisteredPeerReservation)
		})
	}
}

// TestMCSSpecPipelineCoreRegistryReadErrorFailsTick pins that a registry read
// failure fails the whole tick, so an outage stops the pipeline instead of
// thinning cohorts into different quorum math; nothing launches or records
func TestMCSSpecPipelineCoreRegistryReadErrorFailsTick(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecCoreEnv(t, sim, true)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	err := runSpecCoreTick(t, env, nil, nil, 1)
	if err == nil {
		t.Fatal("tick succeeded despite a registry read error: a registry outage must fail the tick")
	}
	if !strings.Contains(err.Error(), "registry") {
		t.Errorf("tick error = %v, want it to name the registry read", err)
	}
	if transitions := specSimLastTransitions(t, env, nodes); len(transitions) != 0 {
		t.Errorf("nodes recorded pipeline state despite the failed tick: %+v", transitions)
	}
}

// TestMCSSpecPipelineCoreSnstLaunchStaggerAcrossDomains pins launch pacing: one
// pacing state spans the tick's per-group batches, so the second domain's
// dispatch waits the full stagger behind the first. Temporal records a start
// time before the start call returns, and the launcher sleeps the stagger
// before its next start call, so the two start times are at least a stagger
// apart. A run row's created_at is written later, by an activity of the
// started workflow, so its scheduling delay can shrink the gap below the stagger
func TestMCSSpecPipelineCoreSnstLaunchStaggerAcrossDomains(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	domain1 := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	domain2 := addSpecSimDomain(t, sim, "nvl72rack2", specSimResScreening, specSimMinNodes)
	all := append(append([]string{}, domain1...), domain2...)
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, all...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

	if err := runSpecCoreTick(t, env, all, nil, 1); err != nil {
		t.Fatalf("tick_entry: %v", err)
	}

	starts := specCoreWorkflowStartTimes(t, env, specCoreSnstWorkflow)
	if len(starts) != 2 {
		t.Fatalf("SNST dispatches = %d, want one per domain", len(starts))
	}
	slices.SortFunc(starts, func(a, b time.Time) int { return a.Compare(b) })
	if gap := starts[1].Sub(starts[0]); gap < time.Second {
		t.Errorf("SNST workflows started %s apart, want at least the 1s stagger between domains", gap)
	}
}

// specCoreWorkflowStartTimes returns the Temporal start time of each run
// recorded for the workflow
func specCoreWorkflowStartTimes(t *testing.T, env *TestEnvironment, workflowName string) []time.Time {
	t.Helper()
	rows, err := env.Pool.Query(specSimTenantContext(t),
		"SELECT workflow_id, run_id FROM screentest_runs WHERE tenant_uuid = $1 AND entrypoint_name = $2",
		tenant.DefaultTenantUUID, testnames.NormalizeTestWorkflowName(workflowName))
	if err != nil {
		t.Fatalf("read %s runs: %v", workflowName, err)
	}
	defer rows.Close()
	type runKey struct{ workflowID, runID string }
	var runs []runKey
	for rows.Next() {
		var run runKey
		if err := rows.Scan(&run.workflowID, &run.runID); err != nil {
			t.Fatalf("scan %s run: %v", workflowName, err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read %s runs: %v", workflowName, err)
	}
	starts := make([]time.Time, 0, len(runs))
	for _, run := range runs {
		info := describeWorkflowRun(t, env, run.workflowID, run.runID).GetWorkflowExecutionInfo()
		starts = append(starts, info.GetStartTime().AsTime())
	}
	return starts
}

// TestMCSSpecPipelineCoreGraduationLaunchesNextPhaseSameTick pins that with
// SNST evidence already PASSED, one tick both records the graduation and
// launches MNST; it does not tell a store read from the prior loop iteration
func TestMCSSpecPipelineCoreGraduationLaunchesNextPhaseSameTick(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	domain := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, domain...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, domain, "nvl72rack1", screentesthistory.EventTypePassed, specSimEvidenceBase(), 1)

	// one tick: SNST has nothing left to launch (already passed) and records
	// the graduation; MNST's own iteration, later in the same loop, finds the
	// domain ready and launches it
	mustRunSpecCoreTick(t, env, domain, nil)

	for _, node := range domain {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
			t.Errorf("node %s: SNST PHASE_PASSED rows = %d, want exactly 1 recorded this tick", node, got)
		}
		requireSpecSimLastTransition(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST)
	}
}

// TestMCSSpecPipelineCoreAllocatedSnstRunningPeerHoldsMnstAtQuorum pins that a
// member whose SNST rerun is RUNNING on an ALLOCATED node is work in flight, so
// MNST holds the domain even at quorum and the running node is never written over
func TestMCSSpecPipelineCoreAllocatedSnstRunningPeerHoldsMnstAtQuorum(t *testing.T) {
	t.Parallel()

	sim := newSpecCoreSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes+1)
	running := nodes[0]
	env := setupSpecCoreEnv(t, sim, false)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	base := specSimEvidenceBase()
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, nodes, "nvl72rack1", screentesthistory.EventTypePassed, base, 1)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{running}, "nvl72rack1", screentesthistory.EventTypeRunning, base.Add(time.Minute), 1)
	sim.setSlurmState(t, running, "ALLOCATED")

	mustRunSpecCoreTick(t, env, nil, nil)

	if got := specSimAllTransitionCount(t, env, running); got != 0 {
		t.Errorf("running node %s: %d transition rows, want 0", running, got)
	}
	sim.requireOnlyReservation(t, running, specSimResScreening)
	for _, node := range nodes[1:] {
		sim.requireOnlyReservation(t, node, specSimResScreening)
		expectSpecSimSkippedOnce(t, env, node, pipeline.PhaseMNST, running)
	}
}

const (
	specLateAEngineScript   = "e2e_spec_pipeline_latea_engine.star"
	specLateBEngineScript   = "e2e_spec_pipeline_lateb_engine.star"
	specLateA2bEngineScript = "e2e_spec_pipeline_latea2b_engine.star"
	specLateCEngineScript   = "e2e_spec_pipeline_latec_engine.star"
)

// specLateDomainSpec gives SNST an attempt budget above one so a late member
// can fail under the cap and still be coming rather than exhausted on
// return. mnstMinNodes is the only axis A1/A2a (4, the domain's full size)
// and A2b (3, met without the overdue member) need to differ on
func specLateDomainSpec(mnstMinNodes int) string {
	return fmt.Sprintf(`{
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 2,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": %d,
            "max_test_runs": 3,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}`, mnstMinNodes)
}

// specLateBSpec authors MNST's quorum at three so a three-node cohort alone
// is a legitimate domain; the fourth member joins later and the test proves
// it strands rather than reopening the already-graduated group
const specLateBSpec = `{
    "name": "e2e_touchless_pipeline",
    "bindings": {
        "role_bindings": {"screening": "screening_reservation", "breakfix": "breakfix_reservation", "healthy": "healthy_reservation"},
        "role_intake_policy": {"breakfix": "quiesced", "healthy": "none"},
        "notification_channel": "#screentest-spec-harness",
    },
    "hold_policy": {"breakfix": {"wait_seconds": 3 * 60 * 60}},
    "suites": {
        "snst": {"script_name": "node_suite.star", "workflow_name": "snst_phase"},
        "mnst": {"script_name": "node_suite.star", "workflow_name": "mnst_phase"},
    },
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "on_fail": {"node": {"to_role": "breakfix", "on_return": "credit"}},
            "on_pass": {"to": "MNST", "via": "history"},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 3,
            "max_test_runs": 1,
            "on_pass": {"to_role": "healthy"},
        },
    ],
}`

// newSpecLateSim declares this test's reservations: screening, its repair
// reservation, and the terminal healthy reservation MNST graduates into
func newSpecLateSim(t *testing.T) *specSimCluster {
	return newSpecSimCluster(t, specSimResScreening, specSimResBreakfix, specSimResHealthy)
}

// specLateEngineTemplate is this test's own SPEC-injected tick harness. Each
// scenario file is its own bazel go_test target embedding only the shared
// integration library, so it cannot reach a sibling file's template and
// keeps this boilerplate locally like every other family does
const specLateEngineTemplate = `
SPEC = %s

def run_tick():
    """
    Run one spec-driven engine tick over every phase.

    Returns:
        dict: launched hostnames and the tick's netted raised condition keys
        for the harness to assert on.
    """
    spec = touchless.resolve_spec(SPEC)
    tick = touchless.begin_tick(spec)
    condition_sets = []
    launched = []
    errors = []
    for phase in spec.phases:
        discovered, dconds = touchless.discover_and_classify(tick, phase)
        selected, sconds = touchless.select_ready_nodes(tick, phase, discovered)
        reconciled, rconds = touchless.reconcile_placement(tick, phase, discovered)
        outcome, oconds = touchless.execute_test_rounds(tick, phase, discovered, selected)
        condition_sets.extend([dconds, sconds, rconds, oconds])
        launched.extend(outcome.launched)
        errors.extend(outcome.errors)
    last_word = {}
    for conds in condition_sets:
        for key in conds.raised:
            last_word[key] = True
        for key in conds.clearing:
            last_word[key] = False
    raised = []
    for key in last_word:
        if last_word[key]:
            raised.append(key)
    touchless.flush_notifications(tick, condition_sets)
    return {"launched": launched, "raised": raised, "errors": errors}

def tick_expect(expected_launched, expected_raised):
    """
    Run one live tick under a fresh pipeline run and assert its summary.

    Args:
        expected_launched: list[string], hostnames the tick must have launched a test for.
        expected_raised: list[string], the exact condition keys the tick must have raised.
    """
    summary = run_tick()
    testing.assert(sorted(expected_launched), sorted(summary["launched"]))
    testing.assert(sorted(expected_raised), sorted(summary["raised"]))
    testing.assert([], summary["errors"])

register_workflow(tick_expect)
`

// setupSpecLateEnv wires one of this test's two local specs under its own
// script name, reusing this file's own always-passing SNST/MNST validators
// (specCoreSuiteStarlark) rather than redefining them
func setupSpecLateEnv(t *testing.T, sim *specSimCluster, script, spec string, recorder *specSimNotificationRecorder) *TestEnvironment {
	t.Helper()
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: script, source: fmt.Sprintf(specLateEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specCoreSuiteStarlark},
		},
		notifications: recorder,
	})
}

// setupSpecLateHeldEnv is setupSpecLateEnv with SNST runs held open by hold
func setupSpecLateHeldEnv(t *testing.T, sim *specSimCluster, script, spec string, hold *specLateRunHold) *TestEnvironment {
	t.Helper()
	if !strings.Contains(specLateHeldSuiteStarlark, "spec_late_hold.wait_released") {
		t.Fatal("held suite never waits: specCoreSuiteStarlark's snst_phase changed shape")
	}
	return setupSpecSimEnv(t, sim, specSimHarness{
		config: specSimPipelineConfig(t, "screening", "breakfix", "healthy"),
		scripts: []specSimScript{
			{name: script, source: fmt.Sprintf(specLateEngineTemplate, spec)},
			{name: specSimNodeSuiteScript, source: specLateHeldSuiteStarlark},
		},
		extra: []TestOption{hold.module()},
	})
}

// runSpecLateTick is mustRunSpecCoreTick parameterized by script name, since
// this test runs two different local specs under their own scripts
func runSpecLateTick(t *testing.T, env *TestEnvironment, script string, launched, raised []string) {
	t.Helper()
	if launched == nil {
		launched = []string{}
	}
	if raised == nil {
		raised = []string{}
	}
	run := runSpecSimEntry(env, "tick_expect", map[string]any{
		"expected_launched": launched,
		"expected_raised":   raised,
	})
	if run == nil {
		t.Fatal("tick_expect run was nil")
	}
	if err := run.Get(env.Context(), nil); err != nil {
		t.Fatalf("tick_expect: %v", err)
	}
}

// specLateRunHold keeps chosen nodes' SNST runs open until the test lets
// them finish: the always-passing suite settles a run within moments of its
// dispatch, so a scenario that needs a run still open when a later tick reads
// it holds the run here instead of racing it
type specLateRunHold struct {
	mu   sync.Mutex
	held map[string]bool
}

func newSpecLateRunHold(hostnames ...string) *specLateRunHold {
	hold := &specLateRunHold{held: map[string]bool{}}
	for _, hostname := range hostnames {
		hold.held[hostname] = true
	}
	return hold
}

func (h *specLateRunHold) release(hostnames ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, hostname := range hostnames {
		delete(h.held, hostname)
	}
}

func (h *specLateRunHold) holds(hostnames []string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.ContainsFunc(hostnames, func(hostname string) bool { return h.held[hostname] })
}

// module is the spec_late_hold Starlark module the held suite waits on; each
// poll is a side effect so a replayed run reads the answer it already got
func (h *specLateRunHold) module() TestOption {
	return WithModule("spec_late_hold", scriptrt.ModuleFunc("Holds scenario runs open", func(*scriptrt.Session, *slog.Logger) scriptrt.StarDict {
		return scriptrt.StarDict{
			"wait_released": scriptrt.MakeStarFn(
				"Wait until the test releases every named node's run.",
				[]scriptrt.Param{{Name: "hostnames", Doc: "The run's nodes."}},
				[]scriptrt.Return{},
				func(ctx workflow.Context, hostnames []string) error {
					for {
						var held bool
						if err := workflow.SideEffect(ctx, func(workflow.Context) any { return h.holds(hostnames) }).Get(&held); err != nil {
							return err
						}
						if !held {
							return nil
						}
						if err := workflow.Sleep(ctx, 200*time.Millisecond); err != nil {
							return err
						}
					}
				},
			),
		}
	}))
}

// specLateHeldSuiteStarlark is specCoreSuiteStarlark with SNST waiting on
// spec_late_hold before it passes
var specLateHeldSuiteStarlark = strings.Replace(specCoreSuiteStarlark, `        dict: containing the result of the validation
    """
    return {`, `        dict: containing the result of the validation
    """
    spec_late_hold.wait_released(node_group.nodes)
    return {`, 1)

// specLateBreakfixGrace mirrors this file's late specs' hold_policy breakfix
// wait_seconds (3h): the holds family's overdue fixtures seed run activity
// older than their own grace the same way
// (TestMCSSpecPipelineHoldsOverdueExclusionDoesNotBypassRunningMnstGate)
const specLateBreakfixGrace = 3 * time.Hour

// specLateOverdueAt is d's SNST last-run timestamp for A2a/A2b: older than
// the grace, so the repair window is already closed when the opening tick
// runs and d classifies ignored(overdue) instead of coming
func specLateOverdueAt() time.Time {
	return time.Now().Add(-specLateBreakfixGrace - time.Hour)
}

// specLateNodeD is the late member specLateOpenDomain names d
const specLateNodeD = "nvl72rack1-node4"

// specLateOpenDomain is the setup A1, A2a, and A2b share: a four-node domain
// where d fails SNST once and moves to breakfix, and a, b, c are due and
// launch without it. lastAt sets whether d is coming (recent) or
// ignored(overdue) (specLateOverdueAt())
func specLateOpenDomain(t *testing.T, script, spec string, lastAt time.Time, openRaised []string,
	seen map[string]bool, recorder *specSimNotificationRecorder,
) (sim *specSimCluster, env *TestEnvironment, a, b, c, d string) {
	t.Helper()
	sim = newSpecLateSim(t)
	nodes := addSpecSimDomain(t, sim, "nvl72rack1", specSimResScreening, specSimMinNodes)
	a, b, c, d = nodes[0], nodes[1], nodes[2], nodes[3]
	env = setupSpecLateEnv(t, sim, script, spec, recorder)
	SeedRegistryNodes(t, env, nodes...)
	scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)
	seedSpecEvidence(t, env, screentest.E2ETouchlessPipelineTag, specSimSNST, []string{d}, "nvl72rack1",
		screentesthistory.EventTypeFailed, lastAt, 1)
	sim.moveNode(t, d, specSimResBreakfix)

	runSpecLateTick(t, env, script, []string{a, b, c}, openRaised)
	want := slices.Sorted(slices.Values([]string{a, b, c}))
	if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], want) {
		t.Fatalf("SNST dispatch sets = %v, want exactly one carrying %v", sets, want)
	}
	// a coming or ignored member never starts a run of its own
	if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 0 {
		t.Errorf("d started %d SNST runs on the entry wave, want 0", got)
	}
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{a, b, c}, screentesthistory.EventTypePassed)
	return sim, env, a, b, c, d
}

// specLateReturnAndFinish is A1's arc: MNST waits once, d returns within its
// wait and relaunches SNST alone, and once d passes MNST dispatches the whole
// domain
func specLateReturnAndFinish(t *testing.T, sim *specSimCluster, env *TestEnvironment, script string,
	a, b, c, d string, seen map[string]bool,
) {
	t.Helper()
	runSpecLateTick(t, env, script, nil, nil)
	if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 0 {
		t.Errorf("MNST dispatch sets = %v, want none while d is unresolved", sets)
	}
	for _, node := range []string{a, b, c} {
		if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseSNST); got != 1 {
			t.Errorf("settled peer %s SNST PHASE_STARTED rows = %d, want still 1 (no rerun)", node, got)
		}
	}

	// the earlier failure never exhausted, so on_return: credit never
	// applies, and d still owes SNST its retry on return
	sim.resumeNode(t, d)
	sim.moveNode(t, d, specSimResScreening)

	runSpecLateTick(t, env, script, []string{d}, nil)
	if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], []string{d}) {
		t.Fatalf("SNST dispatch sets = %v, want exactly one carrying only %s", sets, d)
	}
	awaitSpecSimVerdicts(t, env, specSimSNST, []string{d}, screentesthistory.EventTypePassed)

	// node grouping never reruns d's settled peers; the domain-grouped
	// MNST launches the whole domain now that every member has joined
	nodes := []string{a, b, c, d}
	runSpecLateTick(t, env, script, nodes, nil)
	wantAll := slices.Sorted(slices.Values(nodes))
	if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 1 || !slices.Equal(sets[0], wantAll) {
		t.Fatalf("MNST dispatch sets = %v, want exactly one carrying the whole domain %v", sets, wantAll)
	}
}

// TestMCSSpecPipelineSnstLateNodeLaunchesAloneThenDomainProceeds pins launch
// batching by domain against grouping by node: a late member never delays
// its due peers, and the domain waits on it at the next grouped phase only
// while the member counts as coming, never stranded
func TestMCSSpecPipelineSnstLateNodeLaunchesAloneThenDomainProceeds(t *testing.T) {
	t.Parallel()

	t.Run("A1: repair reservation member returns and the domain proceeds", func(t *testing.T) {
		t.Parallel()

		seen := map[string]bool{}
		sim, env, a, b, c, d := specLateOpenDomain(t, specLateAEngineScript, specLateDomainSpec(4),
			specSimEvidenceBase(), nil, seen, nil)

		// MNST is domain-grouped, so it reads d's own coming state and waits
		// silently rather than raising a shortfall over its settled peers
		specLateReturnAndFinish(t, sim, env, specLateAEngineScript, a, b, c, d, seen)
	})

	t.Run("A2a: overdue d returns late, is not taken back, and a, b, c stay short of MNST", func(t *testing.T) {
		t.Parallel()

		// SNST groups by node, so d's overdue notice is keyed on d itself
		overdueKey := "participant_overdue/SNST/nvl72rack1"
		shortfallKey := "insufficient_nodes/MNST/nvl72rack1"
		recorder := &specSimNotificationRecorder{}
		seen := map[string]bool{}
		sim, env, _, _, _, d := specLateOpenDomain(t, specLateAEngineScript, specLateDomainSpec(4),
			specLateOverdueAt(), []string{overdueKey}, seen, recorder)
		if d != specLateNodeD {
			t.Fatalf("late member = %s, want %s", d, specLateNodeD)
		}

		// d is ignored, so a, b, c alone are short of MNST's quorum of four
		// with nothing coming
		standing := []string{overdueKey, shortfallKey}
		runSpecLateTick(t, env, specLateAEngineScript, nil, standing)

		// d comes back after its wait ran out: a late return is no return
		sim.resumeNode(t, d)
		sim.moveNode(t, d, specSimResScreening)
		specSimSeedRemediationEvent(t, env, d, history.EXITED_BREAKFIX, time.Now())
		for range 2 {
			runSpecLateTick(t, env, specLateAEngineScript, nil, standing)
			requireSpecSimTransitionOnce(t, env, d, pipeline.NodeTransitionExcluded, pipeline.PhaseSNST,
				pipeline.ReasonCodeNone, "returned late, not taken back")
		}
		if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionExcluded, pipeline.PhaseMNST); got != 0 {
			t.Errorf("late member %s EXCLUDED rows at MNST = %d, want 0: only the owed phase records it", d, got)
		}
		for _, phase := range []pipeline.PhaseType{pipeline.PhaseSNST, pipeline.PhaseMNST} {
			if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionPhaseStarted, phase); got != 0 {
				t.Errorf("late member %s %s PHASE_STARTED rows = %d, want 0", d, phase, got)
			}
		}
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 0 {
			t.Errorf("MNST dispatch sets = %v, want none while a, b, c are short", sets)
		}
		if posts := recorder.raisesFor(overdueKey); len(posts) != 1 || !slices.Equal(posts[0].Hostnames, []string{d}) {
			t.Errorf("%s posts = %+v, want exactly one naming only [%s]", overdueKey, posts, d)
		}
		if posts := recorder.raisesFor(shortfallKey); len(posts) != 1 {
			t.Errorf("%s posts = %+v, want exactly one", shortfallKey, posts)
		}
		for _, key := range standing {
			if cleared, _ := specSimNotificationState(t, env, key); cleared {
				t.Errorf("notification %s: cleared after a late return, want still standing", key)
			}
		}
	})

	t.Run("A2b: overdue d ignored at MNST quorum — a, b, c proceed without it", func(t *testing.T) {
		t.Parallel()

		overdueKey := "participant_overdue/SNST/nvl72rack1"
		recorder := &specSimNotificationRecorder{}
		seen := map[string]bool{}
		sim, env, a, b, c, d := specLateOpenDomain(t, specLateA2bEngineScript, specLateDomainSpec(3),
			specLateOverdueAt(), []string{overdueKey}, seen, recorder)
		if posts := recorder.raisesFor(overdueKey); len(posts) != 1 || !slices.Equal(posts[0].Hostnames, []string{d}) {
			t.Errorf("%s posts = %+v, want exactly one naming only [%s]", overdueKey, posts, d)
		}

		// a, b, c alone meet MNST's lowered quorum of three, so d neither
		// blocks nor counts; the overdue notice stands, unresolved
		abc := []string{a, b, c}
		runSpecLateTick(t, env, specLateA2bEngineScript, abc, []string{overdueKey})
		wantABC := slices.Sorted(slices.Values(abc))
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 1 || !slices.Equal(sets[0], wantABC) {
			t.Fatalf("MNST dispatch sets = %v, want exactly one carrying %v", sets, wantABC)
		}
		if cleared, _ := specSimNotificationState(t, env, overdueKey); cleared {
			t.Errorf("notification %s: cleared with d never returned, want still standing", overdueKey)
		}

		// a, b, c graduate past MNST on their own; d's own overdue notice
		// keeps raising every tick since nothing here resolves it
		awaitSpecSimVerdicts(t, env, specSimMNST, abc, screentesthistory.EventTypePassed)
		runSpecLateTick(t, env, specLateA2bEngineScript, nil, []string{overdueKey})
		for _, node := range abc {
			sim.requireOnlyReservation(t, node, specSimResHealthy)
		}
		if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("ignored member %s MNST PHASE_STARTED rows = %d, want 0 (never counted)", d, got)
		}
	})

	t.Run("B: never-admitted member strands at MNST", func(t *testing.T) {
		t.Parallel()

		sim := newSpecLateSim(t)
		domain := "nvl72rack1"
		abc := addSpecSimDomain(t, sim, domain, specSimResScreening, 3)
		d := fmt.Sprintf("%s-node4", domain)
		recorder := &specSimNotificationRecorder{}
		env := setupSpecLateEnv(t, sim, specLateBEngineScript, specLateBSpec, recorder)
		SeedRegistryNodes(t, env, abc...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

		seen := map[string]bool{}
		runSpecLateTick(t, env, specLateBEngineScript, abc, nil)
		wantABC := slices.Sorted(slices.Values(abc))
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], wantABC) {
			t.Fatalf("SNST dispatch sets = %v, want exactly one carrying %v", sets, wantABC)
		}
		awaitSpecSimVerdicts(t, env, specSimSNST, abc, screentesthistory.EventTypePassed)

		// d is unknown to the pipeline, so abc alone is the whole domain
		// MNST judges; its authored quorum of three is met without d
		runSpecLateTick(t, env, specLateBEngineScript, abc, nil)
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 1 || !slices.Equal(sets[0], wantABC) {
			t.Fatalf("MNST dispatch sets = %v, want exactly one carrying %v", sets, wantABC)
		}
		awaitSpecSimVerdicts(t, env, specSimMNST, abc, screentesthistory.EventTypePassed)
		runSpecLateTick(t, env, specLateBEngineScript, nil, nil)
		for _, node := range abc {
			sim.requireOnlyReservation(t, node, specSimResHealthy)
		}

		// d is admitted now and owes SNST a first run alone
		sim.addNode(t, d, domain, specSimResScreening)
		SeedRegistryNodes(t, env, d)

		runSpecLateTick(t, env, specLateBEngineScript, []string{d}, nil)
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], []string{d}) {
			t.Fatalf("SNST dispatch sets = %v, want exactly one carrying only %s", sets, d)
		}
		awaitSpecSimVerdicts(t, env, specSimSNST, []string{d}, screentesthistory.EventTypePassed)

		// d's domain already graduated past MNST without it
		// one review names only d, abc stay untouched, and MNST never launches for d
		reviewKey := "group_needs_review/MNST/" + domain
		for range 2 {
			runSpecLateTick(t, env, specLateBEngineScript, nil, []string{reviewKey})
		}
		if raises := recorder.raisesFor(reviewKey); len(raises) != 1 || !slices.Equal(raises[0].Hostnames, []string{d}) {
			t.Errorf("%s posts = %+v, want exactly one naming only [%s]", reviewKey, raises, d)
		}
		if raises := recorder.raisesFor("insufficient_nodes/MNST/" + domain); len(raises) != 0 {
			t.Errorf("insufficient_nodes posts = %+v, want none for a stranded member", raises)
		}
		for _, node := range abc {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 1 {
				t.Errorf("graduated peer %s MNST PHASE_STARTED rows = %d, want still 1 (no rerun)", node, got)
			}
		}
		if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionPhaseStarted, pipeline.PhaseMNST); got != 0 {
			t.Errorf("stranded member %s MNST PHASE_STARTED rows = %d, want 0 (no launch)", d, got)
		}
	})

	t.Run("C: late admission during a running SNST wave joins before MNST", func(t *testing.T) {
		t.Parallel()

		sim := newSpecLateSim(t)
		domain := "nvl72rack1"
		abc := addSpecSimDomain(t, sim, domain, specSimResScreening, 3)
		d := fmt.Sprintf("%s-node4", domain)
		// every SNST run stays open until released below, so each tick reads
		// the wave exactly where this scenario puts it
		hold := newSpecLateRunHold(append(slices.Clone(abc), d)...)
		env := setupSpecLateHeldEnv(t, sim, specLateCEngineScript, specLateDomainSpec(4), hold)
		SeedRegistryNodes(t, env, abc...)
		scopeSpecSimPipeline(t, env, pipeline.PipelineEligibleNodesFilterAllObserved)

		seen := map[string]bool{}
		runSpecLateTick(t, env, specLateCEngineScript, abc, nil)
		wantABC := slices.Sorted(slices.Values(abc))
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], wantABC) {
			t.Fatalf("SNST dispatch sets = %v, want exactly one carrying %v", sets, wantABC)
		}

		// d is admitted while abc's run is held open
		sim.addNode(t, d, domain, specSimResScreening)
		SeedRegistryNodes(t, env, d)
		runSpecLateTick(t, env, specLateCEngineScript, []string{d}, nil)
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimSNST, specSeedRunPrefix, seen)); len(sets) != 1 || !slices.Equal(sets[0], []string{d}) {
			t.Fatalf("SNST dispatch sets = %v, want exactly one carrying only %s", sets, d)
		}
		for _, node := range abc {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 0 {
				t.Fatalf("%s settled before d's admission tick ran; this scenario needs their run still open", node)
			}
		}

		// settle abc only now that d's admission and dispatch are confirmed;
		// d's run stays held, so the MNST-wait tick's read is real
		hold.release(abc...)
		awaitSpecSimVerdicts(t, env, specSimSNST, abc, screentesthistory.EventTypePassed)

		// MNST is domain-grouped and waits silently on d's own in-flight run
		runSpecLateTick(t, env, specLateCEngineScript, nil, nil)
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 0 {
			t.Errorf("MNST dispatch sets = %v, want none while d is still running", sets)
		}
		for _, node := range abc {
			if got := specSimTransitionCount(t, env, node, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 1 {
				t.Fatalf("%s not observed settled by the MNST-wait tick, got %d PHASE_PASSED rows", node, got)
			}
		}
		if got := specSimTransitionCount(t, env, d, pipeline.NodeTransitionPhasePassed, pipeline.PhaseSNST); got != 0 {
			t.Fatalf("d settled before the MNST-wait tick ran; this scenario needs its run still open")
		}

		hold.release(d)
		awaitSpecSimVerdicts(t, env, specSimSNST, []string{d}, screentesthistory.EventTypePassed)

		all := append(slices.Clone(abc), d)
		runSpecLateTick(t, env, specLateCEngineScript, all, nil)
		wantAll := slices.Sorted(slices.Values(all))
		if sets := specSimDispatchSets(specSimNewDispatches(t, env, specSimMNST, specSeedRunPrefix, map[string]bool{})); len(sets) != 1 || !slices.Equal(sets[0], wantAll) {
			t.Fatalf("MNST dispatch sets = %v, want exactly one carrying the whole domain %v", sets, wantAll)
		}
	})
}
