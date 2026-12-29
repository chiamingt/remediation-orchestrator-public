// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

var testFitnessPolicy = map[string]any{"policy_id": "domain.screen", "policy_version": "v1"}

func fitnessRootDict() map[string]any {
	root := engineRootDict()
	root["bindings"] = testBindings([]string{"screening"}, []string{"breakfix", "healthy"})
	root["phases"].([]any)[0].(map[string]any)["on_pass"] = map[string]any{"to_role": "healthy", "fitness_policy": testFitnessPolicy}
	return root
}

func testMemberTarget(registryID string) v3.Target {
	return v3.Target{
		TargetIdentifiers: []v3.TargetIdentifier{{TargetID: registryID, TargetIDType: v3.TargetIDTypeRegistryID}},
		TargetType:        v3.TargetTypeNode,
	}
}

// the fakes register each node under "d-" plus its hostname, so tests name
// members by those ids
func testDomainSubject(domain string, registryIDs ...string) fitnessSubject {
	members := make([]v3.Target, 0, len(registryIDs))
	for _, registryID := range registryIDs {
		members = append(members, testMemberTarget(registryID))
	}
	return fitnessSubject{
		Target: v3.Target{
			TargetIdentifiers: []v3.TargetIdentifier{{TargetID: domain, TargetIDType: v3.TargetIDTypeName}},
			TargetType:        v3.TargetTypeDomain,
		},
		Members: members,
	}
}

func testRef(hostname, domain string) NodeRef {
	return NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: domain}
}

// only a landed move out through this phase's terminal role names a domain:
// failure routes, other phases' moves and the completion records do not
func TestMovedDomainsReadsOnlyLandedGraduations(t *testing.T) {
	phase := phaseSpec{Name: "MNST", Role: "screening", GroupingUnit: groupingUnitDomain, OnPassToGraduationRole: "healthy"}
	performed := []PlannedAction{
		newMoveAction("MNST", []NodeRef{testRef("n1", "dom1"), testRef("n2", "dom1")}, "healthy", "completed the pipeline at MNST"),
		newMoveAction("MNST", []NodeRef{testRef("n3", "dom2")}, "breakfix", "failed MNST"),
		newMoveAction("SNST", []NodeRef{testRef("n4", "dom3")}, "healthy", "completed the pipeline at SNST"),
		newRecordAction("MNST", []NodeRef{testRef("n5", "dom4")}, pipeline.NodeTransitionMovedToHealthy, pipeline.PhaseStatusPassed, pipeline.ReasonCodeNone, "completed the pipeline at MNST"),
		newMoveAction("MNST", []NodeRef{testRef("n6", "dom0")}, "healthy", "completed the pipeline at MNST"),
	}
	domains, err := movedDomains(phase, performed)
	if err != nil {
		t.Fatalf("movedDomains: %v", err)
	}
	if want := []string{"dom0", "dom1"}; !slices.Equal(domains, want) {
		t.Errorf("domains = %v, want %v", domains, want)
	}

	unlabeled := []PlannedAction{newMoveAction("MNST", []NodeRef{{Hostname: "n7", DatacenterNodeID: "d-n7"}}, "healthy", "completed the pipeline at MNST")}
	if _, err := movedDomains(phase, unlabeled); err == nil || !strings.Contains(err.Error(), "n7") {
		t.Errorf("movedDomains over an unlabeled node = %v, want a refusal naming it", err)
	}
}

// the subject is the domain named by its label, with every member, sorted, by
// its durable id alone; the dispatch names the node by that id too, so the
// store maps a dispatched run's results to the member
func TestDomainFitnessSubjectNamesTheDomainAndEveryMember(t *testing.T) {
	subject, err := domainFitnessSubject("dom1", []NodeRef{testRef("n2", "dom1"), testRef("gone", "dom1"), testRef("n1", "dom1")})
	if err != nil {
		t.Fatalf("domainFitnessSubject: %v", err)
	}
	if want := testDomainSubject("dom1", "d-gone", "d-n1", "d-n2"); !reflect.DeepEqual(subject, want) {
		t.Errorf("subject = %+v, want %+v", subject, want)
	}
	ref := testRef("n1", "dom1")
	if dispatched := sharedresultstore.DispatchTargets([]sharedresultstore.DispatchNode{{Hostname: ref.Hostname, DatacenterNodeID: idsOf([]NodeRef{ref})[0]}}); !slices.Contains(dispatched[0].TargetIdentifiers, subject.Members[1].TargetIdentifiers[0]) {
		t.Errorf("member %+v is named by an id its dispatch target %+v does not carry", subject.Members[1], dispatched[0])
	}
}

// each guard refuses its own producer bug, and the error says which
func TestDomainFitnessSubjectRefusesAProducerBug(t *testing.T) {
	for _, test := range []struct {
		name    string
		domain  string
		members []NodeRef
		want    string
	}{
		{"no domain label", "", []NodeRef{testRef("n1", "")}, "needs a domain label"},
		{"blank domain label", "  ", []NodeRef{testRef("n1", "")}, "needs a domain label"},
		{"no members", "dom1", nil, "domain dom1 has no members"},
		{"member with no durable id", "dom1", []NodeRef{{Hostname: "n1", Domain: "dom1"}}, `member "n1" carries no durable node id`},
		{"member with a blank durable id", "dom1", []NodeRef{testRef("n1", "dom1"), {Hostname: "n2", DatacenterNodeID: "  ", Domain: "dom1"}}, `member "n2" carries no durable node id`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := domainFitnessSubject(test.domain, test.members); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("domainFitnessSubject = %v, want an error containing %q", err, test.want)
			}
		})
	}
}

func TestParsePipelineSpecReadsTheFitnessPolicy(t *testing.T) {
	root := fitnessRootDict()
	root["phases"].([]any)[0].(map[string]any)["on_pass"].(map[string]any)["fitness_policy"] = map[string]any{
		"policy_id": " domain.screen ", "policy_version": "v1",
	}
	spec, err := parsePipelineSpec(root, PlatformSlurm)
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	if phase.OnPassFitnessPolicy == nil || *phase.OnPassFitnessPolicy != (fitnessPolicyRef{PolicyID: "domain.screen", PolicyVersion: "v1"}) {
		t.Errorf("fitness policy = %+v, want domain.screen v1", phase.OnPassFitnessPolicy)
	}
}

func TestParsePhaseSpecRefusesAMisplacedFitnessPolicy(t *testing.T) {
	terminal := func(edit func(phase, onPass map[string]any)) map[string]any {
		onPass := map[string]any{"to_role": "healthy", "fitness_policy": map[string]any{"policy_id": "domain.screen", "policy_version": "v1"}}
		phase := map[string]any{
			"name": "MNST", "role": "screening", "suite": "mnst",
			"launch": map[string]any{"unit": "domain"}, "min_nodes": 2, "max_test_runs": 2,
			"on_pass": onPass,
		}
		edit(phase, onPass)
		return phase
	}
	for _, test := range []struct {
		name string
		edit func(phase, onPass map[string]any)
		want string
	}{
		{"on a passing edge", func(_, onPass map[string]any) {
			delete(onPass, "to_role")
			onPass["to"], onPass["via"] = "WLST", "history"
		}, "goes with a terminal to_role"},
		{"no version", func(_, onPass map[string]any) {
			delete(onPass["fitness_policy"].(map[string]any), "policy_version")
		}, "needs a policy_id and a policy_version"},
		{"mistyped id", func(_, onPass map[string]any) {
			onPass["fitness_policy"].(map[string]any)["policy_id"] = 7
		}, "policy_id must be a string"},
		{"node grouping", func(phase, _ map[string]any) {
			phase["grouping"], phase["min_nodes"] = map[string]any{"unit": "node"}, 1
		}, "needs grouping unit domain"},
		{"finish in place", func(_, onPass map[string]any) { onPass["to_role"] = "screening" }, "nothing moves"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := parsePhaseSpec(terminal(test.edit))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("parsePhaseSpec = %v, want an error containing %q", err, test.want)
			}
		})
	}
}

// fitnessTick runs SNST's execute stage over n1 and n2, both passed, in a
// domain whose third node failed earlier and sits in the failure role
func fitnessTick(t *testing.T, cluster *fakeCluster) *PhaseOutcome {
	t.Helper()
	cluster.withRole("breakfix", "gone").
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-gone", nodeTestStatus{LatestEvent: EventFailed, NumberOfRuns: 2}).
		seedParticipant("gone", "dom1", testDetachedInstant)
	module := New(cluster.deps())
	spec, err := module.resolveSpec(fitnessRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	return outcome
}

// moving a domain's passes to healthy asks for one decision on the whole
// domain, the failed node included, and only after the move landed
func TestExecuteTestRoundsDecidesFitnessForTheWholeDomainItMoves(t *testing.T) {
	cluster := newFakeCluster()
	outcome := fitnessTick(t, cluster)

	if len(outcome.Errors) != 0 {
		t.Fatalf("errors = %v, want none", outcome.Errors)
	}
	if len(cluster.fitnessCalls) != 1 {
		t.Fatalf("fitness decisions asked = %d (%+v), want one for dom1", len(cluster.fitnessCalls), cluster.fitnessCalls)
	}
	call := cluster.fitnessCalls[0]
	if call.policy != (fitnessPolicyRef{PolicyID: "domain.screen", PolicyVersion: "v1"}) {
		t.Errorf("policy = %+v, want domain.screen v1", call.policy)
	}
	if want := testDomainSubject("dom1", "d-gone", "d-n1", "d-n2"); !reflect.DeepEqual(call.subject, want) {
		t.Errorf("subject = %+v, want dom1 with every node it holds, the failed one included: %+v", call.subject, want)
	}
	if want := []DomainFitness{{Domain: "dom1", RecordID: "fdr-1", Verdict: v3.FitnessVerdictFit}}; !reflect.DeepEqual(outcome.FitnessDecisions, want) {
		t.Errorf("outcome decisions = %+v, want %+v", outcome.FitnessDecisions, want)
	}
	moved := slices.Index(cluster.calls, "move:n1,n2>healthy")
	decided := slices.Index(cluster.calls, "decide_fitness:dom1")
	if moved < 0 || decided < moved {
		t.Errorf("calls = %v, want the decision after the move to healthy", cluster.calls)
	}
}

// a domain whose nodes leave over two ticks gets a decision on each, and each
// judges the whole domain: the busy node held back in the first, the nodes
// already in healthy in the second
func TestExecuteTestRoundsDecidesAgainOnEachMoveOfTheDomain(t *testing.T) {
	cluster := newFakeCluster().withRole("screening", "n1", "n2", "n3")
	for _, hostname := range []string{"n1", "n2", "n3"} {
		cluster.withTestStatus("st/snst", "d-"+hostname, nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
			seedParticipant(hostname, "dom1", testDetachedInstant)
	}
	module := New(cluster.deps())
	spec, err := module.resolveSpec(fitnessRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}

	// n3 is busy, so its move waits while n1 and n2 leave
	busy := engineDiscovery("n1", "n2", "n3")
	busy.Nodes[2].Launchability = Resolving
	first, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, busy, engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("first executeTestRounds: %v", err)
	}
	// free on the next tick, n3 follows them
	second, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, engineDiscovery("n3"), engineSelect(1, "n3"))
	if err != nil {
		t.Fatalf("second executeTestRounds: %v", err)
	}

	if !slices.Contains(cluster.calls, "move:n1,n2>healthy") || !slices.Contains(cluster.calls, "move:n3>healthy") {
		t.Fatalf("calls = %v, want n1 and n2 moved, then n3", cluster.calls)
	}
	if len(cluster.fitnessCalls) != 2 {
		t.Fatalf("fitness decisions asked = %d, want one per tick that moved nodes of dom1", len(cluster.fitnessCalls))
	}
	want := testDomainSubject("dom1", "d-n1", "d-n2", "d-n3")
	for i, call := range cluster.fitnessCalls {
		if !reflect.DeepEqual(call.subject, want) {
			t.Errorf("decision %d subject = %+v, want the whole domain %+v", i+1, call.subject, want)
		}
	}
	if len(first.FitnessDecisions) != 1 || first.FitnessDecisions[0].RecordID != "fdr-1" ||
		len(second.FitnessDecisions) != 1 || second.FitnessDecisions[0].RecordID != "fdr-2" {
		t.Errorf("outcome decisions = %+v then %+v, want one kept decision on each tick", first.FitnessDecisions, second.FitnessDecisions)
	}
}

// a move that did not land moved nothing out, so nothing is decided; the
// next tick replans the move and decides then
func TestExecuteTestRoundsAsksNoDecisionWhenTheMoveFails(t *testing.T) {
	cluster := newFakeCluster()
	cluster.moveFailures = map[string]error{"n1": errBoom}
	outcome := fitnessTick(t, cluster)

	if len(cluster.fitnessCalls) != 0 || len(outcome.FitnessDecisions) != 0 {
		t.Errorf("decisions = %+v asked, %+v kept; want none for a move that failed", cluster.fitnessCalls, outcome.FitnessDecisions)
	}
}

// a decision the store could not make is collected with the tick's errors:
// the move already landed, so the tick goes on
func TestExecuteTestRoundsCollectsAFailedDecision(t *testing.T) {
	cluster := newFakeCluster()
	cluster.fitnessErr = errBoom
	outcome := fitnessTick(t, cluster)

	if !slices.Contains(cluster.calls, "move:n1,n2>healthy") {
		t.Errorf("calls = %v, want the move landed regardless", cluster.calls)
	}
	if len(outcome.FitnessDecisions) != 0 || len(outcome.Errors) != 1 || !strings.Contains(outcome.Errors[0], "fitness decision for domain dom1 is lost") {
		t.Errorf("decisions = %+v, errors = %v; want the lost decision among the tick's errors", outcome.FitnessDecisions, outcome.Errors)
	}
}

func TestExecuteTestRoundsWithoutAPolicyAsksNothing(t *testing.T) {
	cluster := newFakeCluster().
		withTestStatus("st/snst", "d-n1", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1}).
		withTestStatus("st/snst", "d-n2", nodeTestStatus{LatestEvent: EventPassed, NumberOfRuns: 1})
	root := fitnessRootDict()
	delete(root["phases"].([]any)[0].(map[string]any)["on_pass"].(map[string]any), "fitness_policy")
	// a spec naming no policy runs without a store
	cluster.fitnessStoreMissing = true
	module := New(cluster.deps())
	spec, err := module.resolveSpec(root)
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	phase, err := spec.phaseByName("SNST")
	if err != nil {
		t.Fatalf("phaseByName: %v", err)
	}
	outcome, _, err := module.executeTestRounds(nil, mustTick(t, module, spec), phase, engineDiscovery("n1", "n2"), engineSelect(2, "n1", "n2"))
	if err != nil {
		t.Fatalf("executeTestRounds: %v", err)
	}
	if !slices.Contains(cluster.calls, "move:n1,n2>healthy") || len(cluster.fitnessCalls) != 0 || len(outcome.Errors) != 0 {
		t.Errorf("calls = %v, decisions = %+v, errors = %v; want the move alone", cluster.calls, cluster.fitnessCalls, outcome.Errors)
	}
}

// a spec asking for decisions with no store to ask refuses before any effect
func TestBeginTickRefusesAFitnessPolicyWithoutAStore(t *testing.T) {
	cluster := newFakeCluster()
	cluster.fitnessStoreMissing = true
	module := New(cluster.deps())
	spec, err := module.resolveSpec(fitnessRootDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	for _, dryRun := range []bool{false, true} {
		_, err := module.beginTick(nil, spec, liveScope(t), dryRun)
		if err == nil || !strings.Contains(err.Error(), "no shared result store is configured") {
			t.Errorf("beginTick(dry=%v) = %v, want a refusal naming the missing store", dryRun, err)
		}
	}
	if slices.Contains(cluster.calls, "get_or_create_pipeline_run") {
		t.Errorf("calls = %v, want the refusal before the run is minted", cluster.calls)
	}
}

// the wrapper hands the screentest module the subject in the store's shape
func TestSharedStoreFitnessSendsTheSubjectInTheStoresShape(t *testing.T) {
	screentest := &fakeScreentest{sharedStoreConfigured: true}
	fitness := newSharedStoreFitness(screentest)
	if configured, err := fitness.FitnessStoreConfigured(nil); err != nil || !configured {
		t.Errorf("FitnessStoreConfigured = %t, %v; want the module's answer", configured, err)
	}
	recordID, verdict, err := fitness.DecideFitness(nil, fitnessPolicyRef{PolicyID: "domain.screen", PolicyVersion: "v1"}, testDomainSubject("dom1", "d-n1", "d-n2"))
	if err != nil || recordID != "fdr-1" || verdict != v3.FitnessVerdictFit {
		t.Fatalf("DecideFitness = %q, %q, %v; want the module's kept decision", recordID, verdict, err)
	}
	want := fitnessRequest{policyID: "domain.screen", policyVersion: "v1", subject: sharedresultstore.FitnessSubject{
		Target: testDomainSubject("dom1").Target,
		Members: []sharedresultstore.FitnessSubject{
			{Target: testMemberTarget("d-n1")},
			{Target: testMemberTarget("d-n2")},
		},
	}}
	if len(screentest.fitnessRequests) != 1 || !reflect.DeepEqual(screentest.fitnessRequests[0], want) {
		t.Errorf("requests = %+v, want %+v", screentest.fitnessRequests, want)
	}
}
