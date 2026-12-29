// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the Slurm placement wrapper: the choreography orders, the
// reason contracts, and the eligibility semantics are all operator-visible
// promises, so each is pinned against an ordered-log fake
package touchless

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/command"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
)

type scontrolRun struct {
	nodeIDs []string
	script  string
	timeout time.Duration
}

type fakeSlurm struct {
	calls []string
	// freshnesses records the hint each population read carried
	freshnesses  []placementFreshness
	nodesByResv  map[string][]string
	reservations []string
	statesByHost map[string][]string
	reasonByHost map[string]string
	domainByHost map[string]string
	rackByHost   map[string]string
	// namingUnconfigured models a cluster with no rack-naming pattern
	namingUnconfigured bool
	// listed answers a read with no reservation filter: every node the eligible
	// list could name, with the reservations it holds
	listed map[string][]string
	// listedInactive holds the future-start reservations a listed node belongs to
	listedInactive map[string][]string

	resumeErr error
	nodesErr  error
	// invocationErr fails the move before any script is built
	invocationErr error

	// membership is each node's reservations as the node table reports them
	membership map[string][]string
	// failUpdate makes the script's group exit with the code of the first step
	// whose scontrol line contains this text, the way scontrol refuses one command
	failUpdate string
	// scriptStdout replaces the script's output, and scriptErr fails the run before
	// anything ran, or with scriptStdout fails the move after the script ran
	scriptStdout *string
	scriptErr    error
	// controllersDown makes the script's ping gate end it with exit 99 before any group
	controllersDown bool
	// runs is every RunScontrolUpdates call, in order
	runs []scontrolRun
	// readFilters is the filters of every GetAllNodes call, in order
	readFilters []slurm.NodeFilters

	resumeRejects  []string // the rejection shape: RESUME readback shows no state change at all
	resumeOmits    []string // the no-verdict shape: the hostname's row is missing from the readback entirely
	freshOmits     []string // the hostname is missing from the cohort-exact state read, the same way
	resumeSucceeds []string // the platform's own success flag, state otherwise unchanged
}

// matchesNodeFilters models the platform's node-id filters: an exact list
// matches names whole, a node-list filter by substring
func matchesNodeFilters(filters slurm.NodeFilters, hostname string) bool {
	if len(filters.ExactNodeIDsFilter) > 0 && !slices.Contains(filters.ExactNodeIDsFilter, hostname) {
		return false
	}
	return filters.NodeIDFilter == nil || filters.NodeIDFilter.Matches(hostname)
}

// unplacedOf reads the unplaced half of the one placement read, over the
// testing role the fixtures bind
func unplacedOf(p *slurmPlacement, routed ...string) (unplacedNodes, error) {
	read, err := p.NodesInRoles(nil, []string{"screening"}, routed, placementFresh)
	return read.unplaced, err
}

// byRoleOf reads the role buckets half of the one placement read
func byRoleOf(p *slurmPlacement, roles []string) (map[string][]string, error) {
	read, err := p.NodesInRoles(nil, roles, nil, placementFresh)
	return read.byRole, err
}

func (f *fakeSlurm) log(entry string) { f.calls = append(f.calls, entry) }

// effects is the call log without its reads: the drains, swaps, strips and
// resumes the platform was told to make
func (f *fakeSlurm) effects() []string {
	var out []string
	for _, call := range f.calls {
		if !strings.HasPrefix(call, "get") {
			out = append(out, call)
		}
	}
	return out
}

// GetAllNodes models the real active_node_reservations join: a node active
// in more than one requested reservation carries all of them, so a caller
// bucketing on ActiveReservations sees it under every one, never just the
// first match
func (f *fakeSlurm) GetAllNodes(_ workflow.Context, filters slurm.NodeFilters, freshness placementFreshness) ([]*slurm.Node, error) {
	f.freshnesses = append(f.freshnesses, freshness)
	f.readFilters = append(f.readFilters, filters)
	if f.nodesErr != nil {
		return nil, f.nodesErr
	}
	if len(filters.ExactReservationsFilter) == 0 {
		if len(filters.ExactNodeIDsFilter) == 0 && filters.NodeIDFilter == nil {
			return nil, errors.New("fake expects a reservation or node-id filter")
		}
		f.log("get:all")
		held := f.listed
		if held == nil {
			held = map[string][]string{}
			for _, reservation := range slices.Sorted(maps.Keys(f.nodesByResv)) {
				for _, hostname := range f.nodesByResv[reservation] {
					held[hostname] = append(held[hostname], reservation)
				}
			}
		}
		var all []*slurm.Node
		for _, hostname := range slices.Sorted(maps.Keys(held)) {
			if matchesNodeFilters(filters, hostname) {
				all = append(all, &slurm.Node{NodeID: hostname, ActiveReservations: held[hostname], InactiveReservations: f.listedInactive[hostname]})
			}
		}
		return all, nil
	}
	f.log("get:" + strings.Join(filters.ExactReservationsFilter, ","))
	activeByHost := map[string][]string{}
	// preserves the reservation/slice insertion order instead of sorting, so
	// a caller that forgets to sort the result is exercised by this fake
	var hostnames []string
	for _, reservation := range filters.ExactReservationsFilter {
		for _, hostname := range f.nodesByResv[reservation] {
			if _, seen := activeByHost[hostname]; !seen {
				hostnames = append(hostnames, hostname)
			}
			activeByHost[hostname] = append(activeByHost[hostname], reservation)
		}
	}
	var matching []*slurm.Node
	for _, hostname := range hostnames {
		if !matchesNodeFilters(filters, hostname) {
			continue
		}
		matching = append(matching, &slurm.Node{NodeID: hostname, ActiveReservations: activeByHost[hostname]})
	}
	return matching, nil
}

func (f *fakeSlurm) GetNodesByIDs(_ workflow.Context, nodeIDs []string) ([]*slurm.Node, error) {
	if f.nodesErr != nil {
		return nil, f.nodesErr
	}
	f.log(fmt.Sprintf("getbyids:%d", len(nodeIDs)))
	var out []*slurm.Node
	for _, id := range nodeIDs {
		if slices.Contains(f.freshOmits, id) {
			continue
		}
		out = append(out, &slurm.Node{NodeID: id, ScontrolState: f.statesByHost[id], Reason: f.reasonByHost[id], ActiveReservations: f.membership[id]})
	}
	return out, nil
}

// the fake's naming model: a nil map names every hostname by prefix; a
// missing entry under a set map = hostname the pattern does not cover
func (f *fakeSlurm) GetDomainName(hostname string) (string, error) {
	return f.nameOf(f.domainByHost, "dom-", hostname)
}

func (f *fakeSlurm) GetRackName(hostname string) (string, error) {
	return f.nameOf(f.rackByHost, "rack-", hostname)
}

func (f *fakeSlurm) nameOf(names map[string]string, prefix, hostname string) (string, error) {
	if f.namingUnconfigured {
		return "", fmt.Errorf("rack naming pattern is not configured")
	}
	if names == nil {
		return prefix + hostname, nil
	}
	name, known := names[hostname]
	if !known {
		return "", fmt.Errorf("hostname %s does not match the naming pattern", hostname)
	}
	return name, nil
}

func (f *fakeSlurm) MatchesRackNaming(hostname string) (bool, bool) {
	if f.namingUnconfigured {
		return false, false
	}
	_, err := f.GetDomainName(hostname)
	return err == nil, true
}

func (f *fakeSlurm) BulkDrain(_ workflow.Context, nodeIDs []string, reason string) error {
	f.log("drain:" + strings.Join(nodeIDs, ",") + ":" + reason)
	return nil
}

func (f *fakeSlurm) BulkSetSlurmState(_ workflow.Context, nodeIDs []string, state string) (*slurm.BulkSetSlurmStateResult, error) {
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	f.log(state + ":" + strings.Join(nodeIDs, ","))
	// one row per requested node, like the real module
	rows := make([]*slurm.BulkSetSlurmStateNodeResult, 0, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		if slices.Contains(f.resumeOmits, nodeID) {
			continue
		}
		if slices.Contains(f.resumeRejects, nodeID) {
			rows = append(rows, &slurm.BulkSetSlurmStateNodeResult{NodeID: nodeID, Success: false, PreviousState: "IDLE+DRAIN", CurrentState: "IDLE+DRAIN", Reason: "held by operator"})
			continue
		}
		if slices.Contains(f.resumeSucceeds, nodeID) {
			rows = append(rows, &slurm.BulkSetSlurmStateNodeResult{NodeID: nodeID, Success: true, PreviousState: "IDLE+DRAIN", CurrentState: "IDLE+DRAIN"})
			continue
		}
		// a moved-but-missed readback is the cluster re-judging an accepted
		// resume, deliberately not an error to the wrapper
		rows = append(rows, &slurm.BulkSetSlurmStateNodeResult{NodeID: nodeID, Success: false, PreviousState: "IDLE+DRAIN", CurrentState: "IDLE+DRAIN+NOT_RESPONDING", Reason: "health check re-drained"})
	}
	return &slurm.BulkSetSlurmStateResult{Results: rows}, nil
}

func (f *fakeSlurm) ScontrolInvocation(workflow.Context) (string, error) {
	if f.invocationErr != nil {
		return "", f.invocationErr
	}
	return "sudo $(which scontrol)", nil
}

func stepLines(script string) []string {
	var steps []string
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "  timeout ") {
			steps = append(steps, line)
		}
	}
	return steps
}

// RunScontrolUpdates logs the run and answers the way the script would: each group's
// exit is the code of the step failUpdate names within that group, or zero
func (f *fakeSlurm) RunScontrolUpdates(_ workflow.Context, nodeIDs []string, script string, timeout time.Duration) (*command.ExecuteCommandResult, error) {
	f.runs = append(f.runs, scontrolRun{nodeIDs: nodeIDs, script: script, timeout: timeout})
	f.log("scontrol:" + strings.Join(nodeIDs, ",") + ":" + script)
	if f.scriptStdout != nil {
		return &command.ExecuteCommandResult{Stdout: *f.scriptStdout}, f.scriptErr
	}
	if f.scriptErr != nil {
		return nil, f.scriptErr
	}
	if f.controllersDown && strings.Contains(script, " ping >/dev/null || ") {
		return &command.ExecuteCommandResult{Stdout: "no slurm controller responding\n", ExitCode: 99}, nil
	}
	result := &command.ExecuteCommandResult{}
	var steps []string
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "  timeout ") {
			steps = append(steps, line)
			continue
		}
		list, ok := strings.CutSuffix(strings.TrimPrefix(line, `echo "group `), ` exit=$?"`)
		if !ok {
			continue
		}
		code := 0
		if f.failUpdate != "" {
			if i := slices.IndexFunc(steps, func(step string) bool { return strings.Contains(step, f.failUpdate) }); i >= 0 {
				code = i + 1
			}
		}
		result.Stdout += fmt.Sprintf("group %s exit=%d\n", list, code)
		if code != 0 {
			result.Stderr = "refused"
		}
		steps = nil
	}
	return result, nil
}

func (f *fakeSlurm) GetActiveReservations(_ workflow.Context) ([]*slurm.Reservation, error) {
	out := make([]*slurm.Reservation, 0, len(f.reservations))
	for _, name := range f.reservations {
		out = append(out, &slurm.Reservation{Name: name})
	}
	return out, nil
}

type fakeEligibility struct {
	filter string
	scoped bool
	err    error
}

func (f *fakeEligibility) EligibleNodes(_ workflow.Context) (eligibleNodes, error) {
	if f.err != nil {
		return eligibleNodes{}, f.err
	}
	kind := eligibleNone
	switch {
	case f.scoped && f.filter == "":
		kind = eligibleAll
	case f.scoped:
		kind = eligibleNamed
	}
	return resolveEligibleNodes(f.filter, kind)
}

// parsedPlacement builds the wrapper the way the adapter does: the slurm
// block goes through parseSlurmBindings, so the removable set is derived from
// the bindings under test rather than restated by the fixture; the fixture's
// removableReservations are the authored extras the derivation unites with
func parsedPlacement(t testing.TB, api SlurmAPI, eligibleNodes EligibleNodesCapability, bindings pipelineBindings, slurmBound slurmBindings) *slurmPlacement {
	t.Helper()
	raw := map[string]any{}
	if slurmBound.transientDrainReasonPrefix != "" {
		raw["transient_drain_reason_prefix"] = slurmBound.transientDrainReasonPrefix
	}
	if len(slurmBound.removableReservations) > 0 {
		raw["additional_safe_reservations_to_remove"] = anySlice(slurmBound.removableReservations)
	}
	parsed, err := parseSlurmBindings(raw, "test-spec", bindings)
	if err != nil {
		t.Fatal(err)
	}
	return newSlurmPlacement(api, eligibleNodes, bindings, parsed)
}

func anySlice(values []string) []any {
	out := make([]any, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

func testPlacement(t testing.TB, slurmFake *fakeSlurm, eligibility *fakeEligibility) *slurmPlacement {
	return parsedPlacement(t, slurmFake, eligibility, pipelineBindings{
		roleBindings:     map[string]string{"screening": "resv_screening", "breakfix": "resv_breakfix"},
		roleIntakePolicy: map[string]IntakeState{"breakfix": IntakeQuiesced},
	}, slurmBindings{
		removableReservations:      []string{"maint_ok"},
		transientDrainReasonPrefix: "[M]",
	})
}

func scopedToAll() *fakeEligibility { return &fakeEligibility{scoped: true} }

// the removable set is derived, not authored: every bound role's reservation
// plus the declared cutover extras, sorted and deduped — an incomplete list
// cannot be written into config
func TestRemovableReservationsDerivation(t *testing.T) {
	parsed, err := parseSlurmBindings(
		map[string]any{"additional_safe_reservations_to_remove": []any{"resv_legacy", "resv_screening"}},
		"test-spec",
		pipelineBindings{roleBindings: map[string]string{"screening": "resv_screening", "breakfix": "resv_breakfix", "debug": "resv_breakfix"}},
	)
	if err != nil {
		t.Fatalf("parseSlurmBindings: %v", err)
	}
	if fmt.Sprint(parsed.removableReservations) != "[resv_breakfix resv_legacy resv_screening]" {
		t.Errorf("removableReservations = %v, want the bindings and extras united, sorted, deduped", parsed.removableReservations)
	}
}

func TestNodesInRolesEligibilitySemantics(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n2", "n1", "n3"}}}

	tests := []struct {
		name        string
		eligibility *fakeEligibility
		want        int
	}{
		{name: "no eligibility scope fails closed to an empty population", eligibility: &fakeEligibility{scoped: false}, want: 0},
		{name: "scoped without narrowing sees the whole reservation", eligibility: scopedToAll(), want: 3},
		{name: "a nodelist narrows the reservation", eligibility: &fakeEligibility{scoped: true, filter: "n1,n2"}, want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			byRole, err := byRoleOf(testPlacement(t, slurmFake, tt.eligibility), []string{"screening"})
			if err != nil {
				t.Fatalf("NodesInRoles: %v", err)
			}
			hostnames := byRole["screening"]
			if len(hostnames) != tt.want {
				t.Errorf("got %d hostnames %v, want %d", len(hostnames), hostnames, tt.want)
			}
		})
	}
}

func TestNodesInRolesUnknownRoleFailsClosed(t *testing.T) {
	_, err := byRoleOf(testPlacement(t, &fakeSlurm{}, scopedToAll()), []string{"unbound"})
	if err == nil || !strings.Contains(err.Error(), "unbound") {
		t.Fatalf("error = %v, want it to name the unbound role", err)
	}
}

// an empty roles slice must refuse, not fall through to an empty reservation
// filter, which reads unfiltered — the whole cluster
func TestNodesInRolesEmptyRolesFailsClosed(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	_, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), nil)
	if err == nil {
		t.Fatal("an empty roles slice was accepted instead of failing closed")
	}
	if len(slurmFake.calls) != 0 {
		t.Errorf("calls = %v, want no read attempted for an empty scope", slurmFake.calls)
	}
}

func TestIntakeReasonContract(t *testing.T) {
	tests := []struct {
		name   string
		reason string
	}{
		{name: "empty intake reason rejected", reason: ""},
		{name: "transient prefix rejected as an intake reason", reason: "[M] screen test pipeline: moving to breakfix"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slurmFake := &fakeSlurm{}
			if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "breakfix", tt.reason); err == nil {
				t.Fatal("MoveGroups accepted an intake reason the receiving side would refuse")
			}
			if len(slurmFake.calls) != 0 {
				t.Errorf("calls = %v, want none — the guard must fire before any effect", slurmFake.calls)
			}
		})
	}
}

// a pre-existing drain this pipeline does not own vetoes the move: the
// protection drain would overwrite the reason — another owner's context —
// while the pipeline's own transient drain is its to replace
func TestForeignDrainVetoesMove(t *testing.T) {
	slurmFake := &fakeSlurm{statesByHost: map[string][]string{
		"n1": {"IDLE", "DRAIN"},
		"n2": {"IDLE"},
	}}
	slurmFake.reasonByHost = map[string]string{"n1": "GPU under investigation - jdoe"}
	outcome, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1", "n2"}, "screening", "advancing")
	if err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	if len(outcome.Succeeded) != 0 {
		t.Fatalf("outcome = %+v, want nothing succeeded: the whole move is vetoed", outcome)
	}
	if len(outcome.Rejected) != 1 || outcome.Rejected[0] != "n1" || !strings.Contains(outcome.Reasons["n1"], "GPU under investigation") {
		t.Fatalf("outcome = %+v, want n1 rejected naming the foreign drain reason", outcome)
	}
	for _, call := range slurmFake.calls {
		if strings.HasPrefix(call, "scontrol:") {
			t.Fatalf("effect ran past the foreign drain: %v", slurmFake.calls)
		}
	}

	// the pipeline's own transient drain is its to replace: the move proceeds
	slurmFake = &fakeSlurm{statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}}}
	slurmFake.reasonByHost = map[string]string{"n1": "[M] screen test pipeline: moving to breakfix"}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "screening", "advancing"); err != nil {
		t.Fatalf("MoveGroups refused over the pipeline's own transient drain: %v", err)
	}
}

// A readback that MOVED but missed the request is the cluster re-judging an
// accepted resume — tolerated, next tick's classification reports it. A
// readback that did not move at all is a refusal, and it now surfaces as a
// typed per-node rejection so the failure lands on exactly the refused
// subset instead of hiding in the tolerance
func TestResumeReadbackSplitsVerdictsFromRejections(t *testing.T) {
	slurmFake := &fakeSlurm{}
	outcome, err := testPlacement(t, slurmFake, scopedToAll()).ResumeNodes(nil, []string{"n1"})
	if err != nil {
		t.Fatalf("a moved-but-missed readback must stay tolerated: %v", err)
	}
	if len(outcome.Succeeded) != 1 || outcome.Succeeded[0] != "n1" || len(outcome.Rejected) != 0 {
		t.Errorf("outcome = %+v, want n1 succeeded", outcome)
	}

	slurmFake.resumeRejects = []string{"n1"}
	outcome, err = testPlacement(t, slurmFake, scopedToAll()).ResumeNodes(nil, []string{"n1"})
	if err != nil {
		t.Fatalf("ResumeNodes: %v", err)
	}
	if len(outcome.Succeeded) != 0 || len(outcome.Rejected) != 1 || outcome.Rejected[0] != "n1" {
		t.Fatalf("outcome = %+v, want n1 rejected and nothing succeeded", outcome)
	}
	if !strings.Contains(outcome.Reasons["n1"], "state unchanged") {
		t.Errorf("reasons = %v, want n1 named with the unchanged-state cause", outcome.Reasons)
	}

	slurmFake.resumeRejects = nil
	slurmFake.resumeErr = errors.New("submission failed")
	if _, err := testPlacement(t, slurmFake, scopedToAll()).ResumeNodes(nil, []string{"n1"}); err == nil {
		t.Fatal("a failed RESUME submission must error")
	}
}

// the platform's own success flag is a verdict on its own, independent of
// whether the readback state happens to differ from before the call
func TestResumeReadbackSuccessFlagReportsSucceeded(t *testing.T) {
	slurmFake := &fakeSlurm{resumeSucceeds: []string{"n1"}}
	outcome, err := testPlacement(t, slurmFake, scopedToAll()).ResumeNodes(nil, []string{"n1"})
	if err != nil {
		t.Fatalf("ResumeNodes: %v", err)
	}
	if len(outcome.Succeeded) != 1 || outcome.Succeeded[0] != "n1" || len(outcome.Rejected) != 0 {
		t.Errorf("outcome = %+v, want n1 succeeded on the platform's own flag", outcome)
	}
}

// the preamble's live-cluster contract: a role's bound placement must exist
// on the cluster right now — the one fact spec load cannot see. Coverage and
// intake declaration are spec facts, refused at spec load; see
// TestValidateRoleContract* in bindings_test.go
func TestVerifyRoleContract(t *testing.T) {
	roles := []string{"breakfix", "screening"}

	slurmFake := &fakeSlurm{reservations: []string{"resv_screening", "resv_breakfix"}}
	if err := testPlacement(t, slurmFake, scopedToAll()).VerifyRoleContract(nil, roles); err != nil {
		t.Fatalf("VerifyRoleContract on a honored contract: %v", err)
	}

	slurmFake.reservations = []string{"resv_screening"}
	err := testPlacement(t, slurmFake, scopedToAll()).VerifyRoleContract(nil, roles)
	if err == nil || !strings.Contains(err.Error(), "breakfix") || !strings.Contains(err.Error(), "resv_breakfix") {
		t.Fatalf("error = %v, want it to name both the role and the missing reservation", err)
	}
}

// "none" is a considered intake state, not an absence: the contract accepts it and
// the move performs nothing beyond its own protection cycle
func TestIntakeNoneMovesWithoutExtraProtection(t *testing.T) {
	slurmFake := &fakeSlurm{reservations: []string{"resv_screening", "resv_breakfix"}}
	placement := parsedPlacement(t, slurmFake, scopedToAll(), pipelineBindings{
		roleBindings:     map[string]string{"screening": "resv_screening", "breakfix": "resv_breakfix"},
		roleIntakePolicy: map[string]IntakeState{"breakfix": IntakeNone},
	}, slurmBindings{transientDrainReasonPrefix: "[M]"})
	if err := placement.VerifyRoleContract(nil, []string{"breakfix"}); err != nil {
		t.Fatalf("a declared none intake must satisfy the contract: %v", err)
	}
	if _, err := moveOf(placement, []string{"n1"}, "breakfix", "SNST test failed"); err != nil {
		t.Fatalf("MoveGroups under a none handoff: %v", err)
	}
	steps := stepLines(slurmFake.runs[0].script)
	if last := steps[len(steps)-1]; !strings.Contains(last, " update state='RESUME' nodename='n1' ||") {
		t.Errorf("last step = %q, want the move's own resume — none must not quiesce after it", last)
	}
}

// a provider error must propagate, never read as an empty population — the
// silent-empty pipeline is the failure the scoped bool exists to prevent
func TestNodesInRolesProviderErrorPropagates(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	eligibility := &fakeEligibility{err: errors.New("filter store unreachable")}
	if _, err := byRoleOf(testPlacement(t, slurmFake, eligibility), []string{"screening"}); err == nil {
		t.Fatal("a provider error read as an empty population")
	}
}

func TestNodesInRolesReadErrorPropagates(t *testing.T) {
	slurmFake := &fakeSlurm{nodesErr: errors.New("table unreachable")}
	if _, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), []string{"screening"}); err == nil {
		t.Fatal("a node-read error read as an empty population")
	}
}

// sorted output is what keeps every downstream plan replay-deterministic
// membership derives from the cluster's naming pattern — the same source
// get_domain_name resolves against — so auxiliary nodes (cpu-*) are outside
// the population by definition, and a cluster with no pattern is refused
// rather than admitting nodes it cannot tell apart from cpu nodes
func TestNodesInRolesMembershipFollowsNamingCoverage(t *testing.T) {
	slurmFake := &fakeSlurm{
		nodesByResv:  map[string][]string{"resv_screening": {"gpu-rack-b1-t1", "cpu-0001", "gpu-rack-b1-t2"}},
		domainByHost: map[string]string{"gpu-rack-b1-t1": "d1", "gpu-rack-b1-t2": "d1"},
	}
	byRole, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), []string{"screening"})
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	hostnames := byRole["screening"]
	if fmt.Sprint(hostnames) != "[gpu-rack-b1-t1 gpu-rack-b1-t2]" {
		t.Errorf("hostnames = %v, want the uncovered cpu node definitionally absent", hostnames)
	}

	slurmFake.namingUnconfigured = true
	if _, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), []string{"screening"}); err == nil || !strings.Contains(err.Error(), "rack naming is not configured") {
		t.Errorf("err = %v, want the tick refused when no naming pattern is configured", err)
	}
}

// cpu nodes sometimes sit IDLE in a testing role's reservation; the naming
// pattern alone keeps them out of every role, so nothing is ever planned for them
func TestNodesInRolesNeverAdmitsACpuNodeInATestingRole(t *testing.T) {
	slurmFake := &fakeSlurm{
		nodesByResv:  map[string][]string{"resv_screening": {"cpu-1000", "nvl72d1-t1"}},
		statesByHost: map[string][]string{"cpu-1000": {"IDLE"}, "nvl72d1-t1": {"IDLE"}},
		domainByHost: map[string]string{"nvl72d1-t1": "d1"},
	}
	byRole, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), []string{"screening"})
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(byRole["screening"]) != "[nvl72d1-t1]" {
		t.Errorf("screening = %v, want the cpu node never admitted", byRole["screening"])
	}
}

func TestNodesInRolesReturnsSorted(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n3", "n1", "n2"}}}
	byRole, err := byRoleOf(testPlacement(t, slurmFake, scopedToAll()), []string{"screening"})
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(byRole["screening"]) != "[n1 n2 n3]" {
		t.Errorf("hostnames = %v, want sorted", byRole["screening"])
	}
}

// one call covers every requested role, and a node active in two requested
// roles' reservations appears under both — the same as two separate reads
// would produce, since this read must not dedupe or apply a claim rule
func TestNodesInRolesCoversEveryRequestedRoleInOneCall(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{
		"resv_screening": {"n1", "n2"},
		"resv_breakfix":  {"n2", "n3"},
	}}
	byRole, err := byRoleOf(parsedPlacement(t, slurmFake, scopedToAll(), pipelineBindings{
		roleBindings: map[string]string{"screening": "resv_screening", "breakfix": "resv_breakfix"},
	}, slurmBindings{}), []string{"screening", "breakfix"})
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(byRole["screening"]) != "[n1 n2]" {
		t.Errorf("screening = %v, want n1 and n2", byRole["screening"])
	}
	if fmt.Sprint(byRole["breakfix"]) != "[n2 n3]" {
		t.Errorf("breakfix = %v, want n2 and n3 (n2 appears under both roles)", byRole["breakfix"])
	}
	if len(slurmFake.calls) != 1 {
		t.Errorf("calls = %v, want exactly one GetAllNodes covering both roles", slurmFake.calls)
	}
}

func TestMoveGroupsUnknownRoleVetoesBeforeEffects(t *testing.T) {
	slurmFake := &fakeSlurm{}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "unbound", "advancing"); err == nil {
		t.Fatal("MoveGroups accepted an unbound destination role")
	}
	if len(slurmFake.calls) != 0 {
		t.Errorf("calls = %v, want none before the veto", slurmFake.calls)
	}
}

func TestVerifyRoleContractReadErrorPropagates(t *testing.T) {
	slurmFake := &fakeSlurm{}
	placement := parsedPlacement(t, slurmFake, scopedToAll(), pipelineBindings{
		roleBindings: map[string]string{"screening": "resv_missing"},
	}, slurmBindings{transientDrainReasonPrefix: "[M]"})
	if err := placement.VerifyRoleContract(nil, []string{"screening"}); err == nil {
		t.Fatal("an unverifiable binding verified")
	}
}

// only the pipeline's own transient marker is lifted, and only when the lift
// is safe now: a foreign drain reason or an undrained node never reads as an
// owned quiesce, a DOWN node keeps its drain (the drain context outlives the
// outage), and a node whose job is still finishing defers the lift until the
// job clears
func TestEngineQuiescedNodes(t *testing.T) {
	fake := &fakeSlurm{
		statesByHost: map[string][]string{
			"n1": {"IDLE", "DRAIN"},
			"n2": {"IDLE", "DRAIN"},
			"n3": {"IDLE"},
			"n4": {"ALLOCATED", "DRAINING"},
			"n5": {"DOWN", "DRAIN"},
			"n6": {"COMPLETING", "DRAIN"},
			"n7": {"NOT_RESPONDING", "DRAIN"},
			"n8": {"FAIL", "DRAIN"},
		},
		reasonByHost: map[string]string{
			"n1": "[T] screen test pipeline: moving to r",
			"n2": "operator: broken fabric",
			"n3": "[T] screen test pipeline: moving to r",
			"n4": "[T] screen test pipeline: moving to r",
			"n5": "[T] screen test pipeline: moving to r",
			"n6": "[T] screen test pipeline: moving to r",
			"n7": "[T] screen test pipeline: moving to r",
			"n8": "[T] screen test pipeline: moving to r",
		},
	}
	cfg := validBindings()
	slurmCfg := validSlurmBindings()
	slurmCfg.transientDrainReasonPrefix = "[T]"
	placement := parsedPlacement(t, fake, scopedToAll(), cfg, slurmCfg)
	owned, err := engineQuiescedHosts(placement, []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"})
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	// a busy or hard-unhealthy token falls outside the allowlist, so
	// NOT_RESPONDING and FAIL keep their drains exactly like DOWN
	if !reflect.DeepEqual(owned, []string{"n1"}) {
		t.Errorf("owned = %v, want only the idle drained node carrying the pipeline's marker", owned)
	}
}

// the lift is an allowlist, so a state the pipeline did not set keeps the
// move's drain: maintenance, a reboot or a power transition is someone
// else's work in progress, while the reservation flag rides every member
func TestEngineQuiescedNodesLiftsOnlyAllowlistedStates(t *testing.T) {
	states := map[string][]string{
		"idle":     {"IDLE", "DRAIN"},
		"reserved": {"IDLE", "DRAIN", "RESERVED"},
		"dynamic":  {"IDLE", "DRAIN", "DYNAMIC_NORM"},
		"maint":    {"IDLE", "DRAIN", "MAINT"},
		"dynmaint": {"IDLE", "DRAIN", "DYNAMIC_NORM", "MAINT"},
		"reboot":   {"IDLE", "DRAIN", "REBOOT_REQUESTED"},
		"powering": {"IDLE", "DRAIN", "POWERING_DOWN"},
		"down":     {"DOWN", "DRAIN"},
	}
	reasons := map[string]string{}
	for host := range states {
		reasons[host] = "[T] screen test pipeline: moving to r"
	}
	slurmCfg := validSlurmBindings()
	slurmCfg.transientDrainReasonPrefix = "[T]"
	placement := parsedPlacement(t, &fakeSlurm{statesByHost: states, reasonByHost: reasons}, scopedToAll(), validBindings(), slurmCfg)
	owned, err := engineQuiescedHosts(placement, []string{"down", "dynamic", "dynmaint", "idle", "maint", "powering", "reboot", "reserved"})
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	if want := []string{"dynamic", "idle", "reserved"}; !reflect.DeepEqual(owned, want) {
		t.Errorf("owned = %v, want only %v: every other state keeps the move's drain", owned, want)
	}
}

// a bare transient-prefix match would lift an operator's manual hold too —
// "[M]" marks both the pipeline's own move drain and the manual-hold
// convention every breakfix.star excludes on. Only the full move-drain
// reason, or another listed screentest reason, may be lifted
func TestEngineQuiescedNodesLeavesManualHold(t *testing.T) {
	fake := &fakeSlurm{
		statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"n1": "[M] operator hold"},
	}
	placement := parsedPlacement(t, fake, scopedToAll(), validBindings(), validSlurmBindings())
	owned, err := engineQuiescedHosts(placement, []string{"n1"})
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	if len(owned) != 0 {
		t.Errorf("owned = %v, want the manual hold left alone", owned)
	}
}

// an in-progress SNST drain is a live actor's, not this pipeline's; lifting
// it mid-flight would fight the actor still clearing it
func TestEngineQuiescedNodesLeavesScreenTestInProgressDrain(t *testing.T) {
	fake := &fakeSlurm{
		statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"n1": "[M] screen testing in progress (SNST)"},
	}
	placement := parsedPlacement(t, fake, scopedToAll(), validBindings(), validSlurmBindings())
	owned, err := engineQuiescedHosts(placement, []string{"n1"})
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	if len(owned) != 0 {
		t.Errorf("owned = %v, want the in-progress screentest drain left alone", owned)
	}
}

// the old Starlark pipeline's own move-drain text is not this engine's
// stem; lifting it would be the same prefix-matching bug in a new shape
func TestEngineQuiescedNodesLeavesLegacyMoveDrain(t *testing.T) {
	fake := &fakeSlurm{
		statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"n1": "[M] e2e touchless pipeline: moving to breakfix"},
	}
	placement := parsedPlacement(t, fake, scopedToAll(), validBindings(), validSlurmBindings())
	owned, err := engineQuiescedHosts(placement, []string{"n1"})
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	if len(owned) != 0 {
		t.Errorf("owned = %v, want the old pipeline's move drain left alone", owned)
	}
}

// a node the readback never mentions has no verdict at all; passing it
// silently would call an unknown outcome a success — it surfaces as Missing,
// never folded into Succeeded
func TestResumeReadbackMissingRowRefused(t *testing.T) {
	slurmFake := &fakeSlurm{resumeOmits: []string{"n2"}}
	outcome, err := testPlacement(t, slurmFake, scopedToAll()).ResumeNodes(nil, []string{"n1", "n2"})
	if err != nil {
		t.Fatalf("ResumeNodes: %v", err)
	}
	if len(outcome.Missing) != 1 || outcome.Missing[0] != "n2" {
		t.Fatalf("outcome = %+v, want n2 named missing", outcome)
	}
	if len(outcome.Succeeded) != 1 || outcome.Succeeded[0] != "n1" {
		t.Errorf("outcome = %+v, want n1 succeeded", outcome)
	}
}

// an interrupted delivery completes by replanning the same move: the first
// attempt fails after the reservation swap, leaving the node placed but the
// intake never applied. The replanned move's idempotent steps finish the
// job — the destination's intake handoff
func TestMoveGroupsReplanCompletesInterruptedDelivery(t *testing.T) {
	slurmFake := &fakeSlurm{failUpdate: "reason='SNST test failed'"}
	placement := testPlacement(t, slurmFake, scopedToAll())
	if _, err := moveOf(placement, []string{"n1"}, "breakfix", "SNST test failed"); err == nil {
		t.Fatal("MoveGroups: want the injected handoff failure surfaced")
	}
	// the world the failure left: n1 swapped into the destination, still
	// carrying the pipeline's transient protection
	slurmFake.failUpdate = ""
	slurmFake.statesByHost = map[string][]string{"n1": {"IDLE", "DRAIN"}}
	slurmFake.reasonByHost = map[string]string{"n1": "[M] screen test pipeline: moving to breakfix"}

	if _, err := moveOf(placement, []string{"n1"}, "breakfix", "completing an interrupted delivery to breakfix"); err != nil {
		t.Fatalf("replanned MoveGroups: %v", err)
	}
	steps := stepLines(slurmFake.runs[len(slurmFake.runs)-1].script)
	if last := steps[len(steps)-1]; !strings.Contains(last, " update state='DRAIN' nodename='n1' reason='completing an interrupted delivery to breakfix' ||") {
		t.Errorf("last step = %q, want the replan ending with the intake handoff", last)
	}
}

// a cohort-exact read that answers for fewer nodes than asked leaves the
// missing ones with no drain verdict; the veto fails closed on them like its
// resume sibling, naming exactly who the read could not see — as Missing on
// the outcome, with nothing performed
func TestMoveGroupsRefusesShortDrainStateRead(t *testing.T) {
	slurmFake := &fakeSlurm{freshOmits: []string{"n2"}}
	outcome, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1", "n2"}, "screening", "advancing")
	if err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	if len(outcome.Succeeded) != 0 || len(outcome.Missing) != 1 || outcome.Missing[0] != "n2" {
		t.Fatalf("outcome = %+v, want exactly n2 named missing and nothing succeeded", outcome)
	}
	// nothing was drained or moved on a refused veto
	for _, call := range slurmFake.calls {
		if strings.HasPrefix(call, "scontrol:") {
			t.Fatalf("calls = %v, want no effect after the refusal", slurmFake.calls)
		}
	}
}

// every read of named nodes stays within the chunk and merges to what one
// read answers: the quiesce readback and the pre-move drain check alike
func TestPlacementNodeReadsChunk(t *testing.T) {
	count := slurmReadPageSize*2 + 1
	hostnames := make([]string, 0, count)
	states := map[string][]string{}
	reasons := map[string]string{}
	for i := range count {
		hostname := fmt.Sprintf("n%05d", i)
		hostnames = append(hostnames, hostname)
		states[hostname] = []string{"IDLE", "DRAIN"}
		reasons[hostname] = "[M] screen test pipeline: moving to screening"
	}
	last := hostnames[count-1]
	reasons[last] = "operator hold"
	slurmFake := &fakeSlurm{statesByHost: states, reasonByHost: reasons}
	placement := testPlacement(t, slurmFake, scopedToAll())

	owned, err := engineQuiescedHosts(placement, hostnames)
	if err != nil {
		t.Fatalf("EngineQuiescedNodes: %v", err)
	}
	if len(owned) != count-1 || slices.Contains(owned, last) {
		t.Errorf("owned = %d nodes, want every node but the operator's hold", len(owned))
	}
	nodes, err := readNodesByIDs(nil, slurmFake, hostnames)
	if err != nil {
		t.Fatalf("readNodesByIDs: %v", err)
	}
	foreign, missing, _, err := placement.refuseForeignDrains(nodes, hostnames)
	if err != nil {
		t.Fatalf("refuseForeignDrains: %v", err)
	}
	if !reflect.DeepEqual(foreign, []string{last}) || len(missing) != 0 {
		t.Errorf("foreign = %v, missing = %v, want the operator's hold alone", foreign, missing)
	}

	reads := 0
	for _, call := range slurmFake.calls {
		size, found := strings.CutPrefix(call, "getbyids:")
		if !found {
			continue
		}
		reads++
		if n, _ := strconv.Atoi(size); n > slurmReadPageSize {
			t.Errorf("a node read carried %d hosts, over the chunk of %d", n, slurmReadPageSize)
		}
	}
	if reads != 6 {
		t.Errorf("node reads = %d, want 3 chunks per read", reads)
	}
}

var unboundReleaseBindings = pipelineBindings{
	roleBindings:     map[string]string{"screening": "resv_screening"},
	releaseRoles:     map[string]bool{"healthy": true},
	roleIntakePolicy: map[string]IntakeState{"healthy": IntakeNone},
}

func listedN1N2() *fakeEligibility { return &fakeEligibility{scoped: true, filter: "n1,n2"} }

// a release is only the strips: no protection drain before them and no resume
// after, over one script
func TestReleaseMoveRunsOnlyTheStrips(t *testing.T) {
	slurmFake := &fakeSlurm{membership: map[string][]string{"n1": {"maint_ok", "resv_screening"}}}
	outcome, err := moveOf(parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings()), []string{"n1"}, "healthy", "graduating")
	if err != nil || fmt.Sprint(outcome.Succeeded) != "[n1]" {
		t.Fatalf("outcome = %+v, %v, want n1 released", outcome, err)
	}
	want := strings.Join([]string{
		pingGate,
		"(",
		"  " + scontrolUpdate + "reservation='maint_ok' nodes-='n1' || { echo 'remove from maint_ok failed'; exit 1; }",
		"  " + scontrolUpdate + "reservation='resv_screening' nodes-='n1' || { echo 'remove from resv_screening failed'; exit 2; }",
		")",
		`echo "group n1 exit=$?"`,
		"",
	}, "\n")
	if len(slurmFake.runs) != 1 || slurmFake.runs[0].script != want {
		t.Fatalf("runs = %+v, want one run of\n%s", slurmFake.runs, want)
	}
}

// the strips never touch a drain, so another owner's reason stays and the
// release is not refused for it
func TestReleaseMoveLeavesAForeignDrainAlone(t *testing.T) {
	slurmFake := &fakeSlurm{
		statesByHost: map[string][]string{"n1": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"n1": "operator hold"},
		membership:   map[string][]string{"n1": {"resv_screening"}},
	}
	outcome, err := moveOf(parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings()), []string{"n1"}, "healthy", "graduating")
	if err != nil || fmt.Sprint(outcome.Succeeded) != "[n1]" {
		t.Fatalf("outcome = %+v, %v, want n1 released", outcome, err)
	}
	if len(slurmFake.runs) != 1 || strings.Contains(slurmFake.runs[0].script, "state=") {
		t.Errorf("runs = %+v, want one run of strips only", slurmFake.runs)
	}
}

// a node holding no removable reservation has nothing to strip, so the release
// runs no script
func TestReleaseMoveWithNothingToStripRunsNoScript(t *testing.T) {
	slurmFake := &fakeSlurm{membership: map[string][]string{"n1": {"unsafe"}}}
	outcome, err := moveOf(parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings()), []string{"n1"}, "healthy", "graduating")
	if err != nil || fmt.Sprint(outcome.Succeeded) != "[n1]" || len(slurmFake.runs) != 0 {
		t.Errorf("outcome = %+v, %v with %d runs, want n1 released with no script", outcome, err, len(slurmFake.runs))
	}
}

// a node the read cannot see has no membership verdict, so the release fails
// before any effect
func TestReleaseMoveRefusesANodeTheReadCannotSee(t *testing.T) {
	slurmFake := &fakeSlurm{freshOmits: []string{"n2"}, membership: map[string][]string{"n1": {"resv_screening"}}}
	_, err := moveOf(parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings()), []string{"n1", "n2"}, "healthy", "graduating")
	if err == nil || !strings.Contains(err.Error(), "n2") || len(slurmFake.runs) != 0 {
		t.Errorf("error = %v with %d runs, want n2 named and no script", err, len(slurmFake.runs))
	}
}

// an unbound release role leaves the occupant read and the live-contract check nothing to look up
func TestReleaseRolesNameNoReservationToRead(t *testing.T) {
	slurmFake := &fakeSlurm{
		nodesByResv:  map[string][]string{"resv_screening": {"n1"}},
		reservations: []string{"resv_screening"},
	}
	placement := parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings())
	byRole, err := byRoleOf(placement, []string{"screening", "healthy"})
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(byRole) != "map[screening:[n1]]" {
		t.Errorf("byRole = %v, want only the bound role", byRole)
	}
	if _, err := byRoleOf(placement, []string{"healthy"}); err != nil {
		t.Errorf("NodesInRoles of release roles only: %v, want an empty read", err)
	}
	if err := placement.VerifyRoleContract(nil, []string{"screening", "healthy"}); err != nil {
		t.Errorf("VerifyRoleContract: %v, want release roles skipped", err)
	}
}

// the unplaced nodes are the routed ones in no reservation at all
func TestUnplacedNodesKeepsRoutedNodesNoRoleHolds(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{
		"n1": nil, "n2": {"customer_job"}, "n3": {"resv_screening"}, "n4": {"resv_breakfix", "customer_job"}, "cpu-1": nil,
	}, domainByHost: map[string]string{"n1": "d", "n2": "d", "n3": "d", "n4": "d"}}
	got, err := unplacedOf(testPlacement(t, slurmFake, scopedToAll()), "n1", "n2", "n3", "n4", "cpu-1", "n9")
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(got.nodes) != "map[n1:true]" {
		t.Errorf("Nodes = %v, want only the node in no reservation, none outside the naming", got.nodes)
	}
}

// a node whose only reservation has not started yet still belongs to it, so
// it is not free to place
func TestUnplacedNodesCountsAnInactiveForeignReservation(t *testing.T) {
	slurmFake := &fakeSlurm{
		listed:         map[string][]string{"n1": nil, "n2": nil},
		listedInactive: map[string][]string{"n2": {"customer_future"}},
		domainByHost:   map[string]string{"n1": "d", "n2": "d"},
	}
	got, err := unplacedOf(testPlacement(t, slurmFake, scopedToAll()), "n1", "n2")
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(got.nodes) != "map[n1:true]" {
		t.Errorf("nodes = %v, want the node with only an inactive reservation not unplaced", got.nodes)
	}
}

// a cpu node is usually in no reservation, the exact shape the unplaced read
// looks for, and sometimes sits in a testing role's; the naming pattern alone
// keeps it out of both halves of the one read even when routed
func TestUnplacedNodesNeverAdmitsAnIdleCpuNode(t *testing.T) {
	slurmFake := &fakeSlurm{
		listed:       map[string][]string{"cpu-1000": nil, "cpu-1001": {"resv_screening"}, "n1": nil, "n2": {"resv_screening"}},
		nodesByResv:  map[string][]string{"resv_screening": {"cpu-1001", "n2"}},
		domainByHost: map[string]string{"n1": "d", "n2": "d"},
	}
	read, err := testPlacement(t, slurmFake, scopedToAll()).NodesInRoles(nil, []string{"screening"}, []string{"cpu-1000", "n1"}, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(read.unplaced.nodes) != "map[n1:true]" {
		t.Errorf("unplaced = %v, want the cpu node never admitted", read.unplaced.nodes)
	}
	if fmt.Sprint(read.byRole["screening"]) != "[n2]" {
		t.Errorf("screening = %v, want the cpu node never admitted", read.byRole["screening"])
	}
}

// the routed read takes the census's naming rule: no pattern refuses rather
// than admitting a node it cannot tell apart from a cpu node
func TestUnplacedNodesRefusesWithoutRackNaming(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{"cpu-1": nil}, namingUnconfigured: true}
	if _, err := unplacedOf(testPlacement(t, slurmFake, scopedToAll()), "cpu-1"); err == nil || !strings.Contains(err.Error(), "rack naming is not configured") {
		t.Errorf("err = %v, want the read refused when no naming pattern is configured", err)
	}
}

// an unscoped pipeline reads nothing and lists nothing unplaced
func TestUnplacedNodesListsNothingForAnUnscopedPipeline(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{"n1": nil}, nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	got, err := unplacedOf(testPlacement(t, slurmFake, &fakeEligibility{scoped: false}), "n1")
	if err != nil || len(got.nodes) != 0 || len(slurmFake.calls) != 0 {
		t.Errorf("NodesInRoles = %+v, %v with calls %v, want no read and nothing listed", got, err, slurmFake.calls)
	}
}

// an eligibility refusal fails the read before any platform call
func TestNodesInRolesMakesNoPlatformCallWhenEligibilityRefuses(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{"n1": nil}}
	if _, err := unplacedOf(testPlacement(t, slurmFake, &fakeEligibility{err: errBoom})); !errors.Is(err, errBoom) {
		t.Errorf("NodesInRoles error = %v, want the eligibility refusal", err)
	}
	if len(slurmFake.calls) != 0 {
		t.Errorf("calls = %v, want no read after a refused scope", slurmFake.calls)
	}
}

// one census read answers both halves for every filter shape: the filter
// narrows the role members and the routed nodes alike
func TestNodesInRolesReadsRolesAndUnplacedNodesPerFilterShape(t *testing.T) {
	tests := []struct {
		name         string
		filter       string
		wantByRole   string
		wantUnplaced string
	}{
		{"every node", "", "[n1]", "map[n2:true]"},
		{"node list", "n[1-2]", "[n1]", "map[n2:true]"},
		{"node list excluding the routed node", "n1", "[n1]", "map[]"},
		{"lone name", "n2", "[]", "map[n2:true]"},
		{"lone name matching nothing", "node9", "[]", "map[]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slurmFake := &fakeSlurm{
				nodesByResv: map[string][]string{"resv_screening": {"n1"}},
				listed: map[string][]string{
					"n1": {"resv_screening"},
					"n2": nil,
					"n3": {"customer_job"},
					"n4": {"resv_unbound"},
				},
			}
			read, err := testPlacement(t, slurmFake, &fakeEligibility{scoped: true, filter: tt.filter}).NodesInRoles(nil, []string{"screening"}, []string{"n1", "n2", "n3", "n4"}, placementFresh)
			if err != nil {
				t.Fatalf("NodesInRoles: %v", err)
			}
			if got := fmt.Sprint(read.byRole["screening"]); got != tt.wantByRole {
				t.Errorf("byRole = %s, want %s", got, tt.wantByRole)
			}
			if got := fmt.Sprint(read.unplaced.nodes); got != tt.wantUnplaced {
				t.Errorf("unplaced nodes = %s, want %s", got, tt.wantUnplaced)
			}
		})
	}
}

// a routed node whose only reservation is one of our bound roles' but not yet
// active is treated as vanished: it fills no role and is not pulled in as unplaced
func TestListedNodeInAnInactiveBoundReservationIsInNeitherHalf(t *testing.T) {
	slurmFake := &fakeSlurm{
		listed:         map[string][]string{"n5": nil, "n6": {"resv_screening"}},
		listedInactive: map[string][]string{"n5": {"resv_screening"}},
		nodesByResv:    map[string][]string{"resv_screening": {"n6"}},
	}
	read, err := testPlacement(t, slurmFake, scopedToAll()).NodesInRoles(nil, []string{"screening"}, []string{"n5", "n6"}, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if got := fmt.Sprint(read.byRole["screening"]); got != "[n6]" {
		t.Errorf("byRole = %s, want only the node active in the reservation", got)
	}
	if len(read.unplaced.nodes) != 0 {
		t.Errorf("unplaced = %+v, want the inactive-reservation node in neither half", read.unplaced)
	}
}

// a filter n[01-02] names those two hostnames, so n010 is neither unplaced nor
// in a role through it
func TestEligibleListNeverAdmitsAHostnameItDoesNotName(t *testing.T) {
	slurmFake := &fakeSlurm{
		listed:      map[string][]string{"n01": {"resv_screening"}, "n02": nil, "n010": nil},
		nodesByResv: map[string][]string{"resv_screening": {"n01", "n010"}},
	}
	placement := testPlacement(t, slurmFake, &fakeEligibility{scoped: true, filter: "n[01-02]"})
	got, err := unplacedOf(placement, "n01", "n02", "n010")
	if err != nil || fmt.Sprint(got.nodes) != "map[n02:true]" {
		t.Errorf("NodesInRoles = %+v, %v, want only n02, never n010", got, err)
	}
	byRole, err := byRoleOf(placement, []string{"screening"})
	if err != nil || fmt.Sprint(byRole["screening"]) != "[n01]" {
		t.Errorf("NodesInRoles = %v, %v, want only n01", byRole, err)
	}
}

// engineQuiescedHosts is the marked nodes alone, sorted
func engineQuiescedHosts(placement *slurmPlacement, hostnames []string) ([]string, error) {
	owned, err := placement.EngineQuiescedNodes(nil, hostnames)
	return slices.Sorted(maps.Keys(owned)), err
}

// a refused strip stops the script and surfaces, and the next call completes the
// release
func TestReleaseMoveStripFailureSurfacesAndRetries(t *testing.T) {
	slurmFake := &fakeSlurm{
		membership: map[string][]string{"n1": {"resv_screening"}, "n2": {"resv_screening"}},
		failUpdate: "reservation='resv_screening' nodes-=",
	}
	placement := parsedPlacement(t, slurmFake, listedN1N2(), unboundReleaseBindings, validSlurmBindings())
	outcome, err := moveOf(placement, []string{"n1", "n2"}, "healthy", "graduating")
	if err == nil || !strings.Contains(err.Error(), "remove from resv_screening failed") || len(outcome.Succeeded) != 0 {
		t.Fatalf("outcome = %+v, %v, want the strip failure surfaced", outcome, err)
	}
	slurmFake.failUpdate = ""
	outcome, err = moveOf(placement, []string{"n1", "n2"}, "healthy", "graduating")
	if err != nil || fmt.Sprint(outcome.Succeeded) != "[n1 n2]" {
		t.Errorf("second call = %+v, %v, want both released", outcome, err)
	}
}

// a role with an intake state this wrapper does not implement vetoes the move
// before any effect
func TestUnimplementedIntakeStateVetoesBeforeEffects(t *testing.T) {
	slurmFake := &fakeSlurm{}
	placement := parsedPlacement(t, slurmFake, scopedToAll(), pipelineBindings{
		roleBindings:     map[string]string{"breakfix": "resv_breakfix"},
		roleIntakePolicy: map[string]IntakeState{"breakfix": "held"},
	}, slurmBindings{transientDrainReasonPrefix: "[M]"})
	if _, err := moveOf(placement, []string{"n1"}, "breakfix", "SNST test failed"); err == nil {
		t.Fatal("MoveGroups proceeded under an intake state the wrapper does not implement")
	}
	if len(slurmFake.calls) != 0 {
		t.Errorf("calls = %v, want none", slurmFake.calls)
	}
}

// a stem names a declared role; one naming anything else, a reservation
// included, resolves to no role
func TestEngineQuiescedNodesResolvesTheStemDestination(t *testing.T) {
	stem := "[M] screen test pipeline: moving to"
	slurmFake := &fakeSlurm{
		statesByHost: map[string][]string{"a": {"IDLE", "DRAIN"}, "b": {"IDLE", "DRAIN"}, "c": {"IDLE", "DRAIN"}},
		reasonByHost: map[string]string{"a": stem + " breakfix", "b": stem + " resv_breakfix", "c": stem + " nowhere"},
	}
	got, err := testPlacement(t, slurmFake, scopedToAll()).EngineQuiescedNodes(nil, []string{"a", "b", "c"})
	if err != nil || fmt.Sprint(got) != "map[a:breakfix b: c:]" {
		t.Errorf("EngineQuiescedNodes = %v, %v, want the role by name and none otherwise", got, err)
	}
}

type fixedEligibility struct{ scope eligibleNodes }

func (f fixedEligibility) EligibleNodes(_ workflow.Context) (eligibleNodes, error) {
	return f.scope, nil
}

// a named scope that carries no names would build an empty query; the read
// must refuse rather than list the whole cluster
func TestNodesInRolesRefusesAFilterlessRead(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	_, err := parsedPlacement(t, slurmFake, fixedEligibility{eligibleNodes{kind: eligibleNamed}}, validBindings(), validSlurmBindings()).NodesInRoles(nil, []string{"screening"}, nil, placementFresh)
	if err == nil || !strings.Contains(err.Error(), "refusing a whole-cluster read") {
		t.Fatalf("error = %v, want the filterless read refused", err)
	}
	if len(slurmFake.calls) != 0 {
		t.Errorf("platform calls = %v, want none", slurmFake.calls)
	}
}

// eligibleNone never reads, and eligibleAll always reads through the bound
// reservations
func TestNodesInRolesScopeKindsReadShape(t *testing.T) {
	none := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	if _, err := testPlacement(t, none, &fakeEligibility{}).NodesInRoles(nil, []string{"screening"}, nil, placementFresh); err != nil || len(none.calls) != 0 {
		t.Errorf("eligibleNone: err %v calls %v, want no read", err, none.calls)
	}
	all := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}}
	if _, err := testPlacement(t, all, scopedToAll()).NodesInRoles(nil, []string{"screening"}, nil, placementFresh); err != nil || fmt.Sprint(all.calls) != "[get:resv_screening]" {
		t.Errorf("eligibleAll: err %v calls %v, want a reservation-filtered read", err, all.calls)
	}
}

// under a filter admitting every node, a routed node in no reservation is read
// by name and listed unplaced; one in any other reservation stays unlisted, and
// one in a bound role is counted once, from the reservation read
func TestNodesInRolesFindsRoutedNodesInNoReservationUnderAllNodes(t *testing.T) {
	slurmFake := &fakeSlurm{
		nodesByResv: map[string][]string{"resv_screening": {"n3"}},
		listed:      map[string][]string{"n1": nil, "n2": {"resv_other"}, "n3": {"resv_screening"}, "n4": nil},
	}
	read, err := testPlacement(t, slurmFake, scopedToAll()).NodesInRoles(nil, []string{"screening"}, []string{"n1", "n2", "n3"}, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(read.unplaced.nodes) != "map[n1:true]" {
		t.Errorf("unplaced = %v, want only the routed node in no reservation", read.unplaced.nodes)
	}
	if fmt.Sprint(read.byRole["screening"]) != "[n3]" {
		t.Errorf("screening = %v, want the bound role counted once", read.byRole["screening"])
	}
}

// with nothing routed the read is the bound reservations alone, as before
func TestNodesInRolesReadsOnlyReservationsUnderAllNodesWhenNothingIsRouted(t *testing.T) {
	slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}, listed: map[string][]string{"n1": {"resv_screening"}, "n2": nil}}
	read, err := testPlacement(t, slurmFake, scopedToAll()).NodesInRoles(nil, []string{"screening"}, nil, placementFresh)
	if err != nil || fmt.Sprint(slurmFake.calls) != "[get:resv_screening]" || len(read.unplaced.nodes) != 0 {
		t.Errorf("read = %+v, %v with calls %v, want one reservation read and nothing unplaced", read, err, slurmFake.calls)
	}
}

// release roles bind no reservation, so a routed node is the only thing a
// release-only tick can look for under a filter admitting every node
func TestNodesInRolesFindsRoutedNodesWhenNoRoleBindsAReservation(t *testing.T) {
	slurmFake := &fakeSlurm{listed: map[string][]string{"n1": nil}}
	placement := parsedPlacement(t, slurmFake, scopedToAll(), pipelineBindings{
		releaseRoles: map[string]bool{"healthy": true},
	}, slurmBindings{transientDrainReasonPrefix: "[M]"})
	read, err := placement.NodesInRoles(nil, []string{"healthy"}, []string{"n1"}, placementFresh)
	if err != nil || fmt.Sprint(read.unplaced.nodes) != "map[n1:true]" {
		t.Errorf("read = %+v, %v, want the routed node listed", read, err)
	}
}

// a routed node outside the eligible filter is not found, by list or by
// substring
func TestNodesInRolesDoesNotFindARoutedNodeOutsideTheEligibleFilter(t *testing.T) {
	for _, filter := range []string{"n[1-2]", "n1"} {
		slurmFake := &fakeSlurm{listed: map[string][]string{"n1": nil, "n9": nil}}
		read, err := testPlacement(t, slurmFake, &fakeEligibility{scoped: true, filter: filter}).NodesInRoles(nil, []string{"screening"}, []string{"n1", "n9"}, placementFresh)
		if err != nil || fmt.Sprint(read.unplaced.nodes) != "map[n1:true]" {
			t.Errorf("filter %q: read = %+v, %v, want only the routed node the filter admits", filter, read, err)
		}
	}
}

// the platform re-sends a read's filters with every page, so a listed scope
// must not ride in them: the reservation read carries no name filter and the
// rows are narrowed to the list afterwards, selecting what the list filter did
func TestNodesInRolesNarrowsAListedScopeWithoutSendingTheList(t *testing.T) {
	t.Parallel()
	slurmFake := &fakeSlurm{
		nodesByResv: map[string][]string{"resv_screening": {"n1", "n2", "n9"}},
		listed:      map[string][]string{"n3": nil, "n8": nil, "n9": {"resv_screening"}},
	}
	read, err := testPlacement(t, slurmFake, &fakeEligibility{scoped: true, filter: "n[1-3]"}).NodesInRoles(nil, []string{"screening"}, []string{"n3", "n8"}, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if fmt.Sprint(read.byRole["screening"]) != "[n1 n2]" {
		t.Errorf("screening = %v, want the members the list names and not n9", read.byRole["screening"])
	}
	if fmt.Sprint(read.unplaced.nodes) != "map[n3:true]" {
		t.Errorf("unplaced = %v, want the routed node the list names and not n8", read.unplaced.nodes)
	}
	if len(slurmFake.readFilters) != 2 {
		t.Fatalf("reads = %d, want the reservation read and the routed read", len(slurmFake.readFilters))
	}
	if filters := slurmFake.readFilters[0]; filters.ExactNodeIDsFilter != nil || filters.NodeIDFilter != nil {
		t.Errorf("reservation read filters = %+v, want no name filter", filters)
	}
	if filters := slurmFake.readFilters[1]; fmt.Sprint(filters.ExactNodeIDsFilter) != "[n3]" || filters.NodeIDFilter != nil {
		t.Errorf("routed read filters = %+v, want only the routed names the list admits", filters)
	}
}

// a move is one script run whichever way it ends, with one group of the move's nodes:
// the protection, a strip per reservation the nodes hold from the safe set, the add and
// the intake's ending, the resume or the handoff drain. The move leaves the cohort
// briefly reservation-less, where queued jobs wedge it, so the protection leads. A
// failing step stops the script with its index and puts nothing back
const scontrolUpdate = "timeout 180 sudo $(which scontrol) update "

const pingGate = "timeout 180 sudo $(which scontrol) ping >/dev/null || { echo 'no slurm controller responding'; exit 99; }"

func TestMoveScriptForOneSourceReservation(t *testing.T) {
	slurmFake := &fakeSlurm{membership: map[string][]string{"n1": {"maint_ok", "unsafe"}}}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "screening", "SNST test failed"); err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	want := strings.Join([]string{
		pingGate,
		"(",
		"  " + scontrolUpdate + "state='DRAIN' nodename='n1' reason='[M] screen test pipeline: moving to screening' || { echo 'drain failed'; exit 1; }",
		"  " + scontrolUpdate + "reservation='maint_ok' nodes-='n1' || { echo 'remove from maint_ok failed'; exit 2; }",
		"  " + scontrolUpdate + "reservation='resv_screening' nodes+='n1' || { echo 'add to resv_screening failed'; exit 3; }",
		"  " + scontrolUpdate + "state='RESUME' nodename='n1' || { echo 'final state failed after the move landed'; exit 4; }",
		")",
		`echo "group n1 exit=$?"`,
		"",
	}, "\n")
	if len(slurmFake.runs) != 1 || slurmFake.runs[0].script != want {
		t.Fatalf("script =\n%s\nwant\n%s", slurmFake.runs[0].script, want)
	}
	// the gate and four steps, each allowed its own timeout, plus the margin
	if got := slurmFake.runs[0].timeout; got != 5*180*time.Second+time.Minute {
		t.Errorf("timeout = %v, want the gate and four scontrol lines at 180s and a minute of margin", got)
	}
}

func TestMoveScriptForTwoSourceReservations(t *testing.T) {
	// the strips run in name order: maint_ok on n1 and n2, then resv_breakfix on n1
	slurmFake := &fakeSlurm{membership: map[string][]string{"n1": {"maint_ok", "resv_breakfix", "unsafe"}, "n2": {"maint_ok"}}}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n2", "n1"}, "screening", "SNST test failed"); err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	want := strings.Join([]string{
		pingGate,
		"(",
		"  " + scontrolUpdate + "state='DRAIN' nodename='n[1-2]' reason='[M] screen test pipeline: moving to screening' || { echo 'drain failed'; exit 1; }",
		"  " + scontrolUpdate + "reservation='maint_ok' nodes-='n[1-2]' || { echo 'remove from maint_ok failed'; exit 2; }",
		"  " + scontrolUpdate + "reservation='resv_breakfix' nodes-='n1' || { echo 'remove from resv_breakfix failed'; exit 3; }",
		"  " + scontrolUpdate + "reservation='resv_screening' nodes+='n[1-2]' || { echo 'add to resv_screening failed'; exit 4; }",
		"  " + scontrolUpdate + "state='RESUME' nodename='n[1-2]' || { echo 'final state failed after the move landed'; exit 5; }",
		")",
		`echo "group n[1-2] exit=$?"`,
		"",
	}, "\n")
	got := slurmFake.runs[0]
	if got.script != want || !slices.Equal(got.nodeIDs, []string{"n1", "n2"}) {
		t.Fatalf("run = %+v\nwant script\n%s", got, want)
	}
	// the gate and five steps
	if got.timeout != 6*180*time.Second+time.Minute {
		t.Errorf("timeout = %v, want the gate and five scontrol lines at 180s and a minute of margin", got.timeout)
	}
}

// a failing step stops the group at its index and puts nothing back: the only
// reservation add in the script is the destination's own
func TestMoveScriptFailureRunsNoRestore(t *testing.T) {
	slurmFake := &fakeSlurm{membership: map[string][]string{"n1": {"maint_ok", "resv_breakfix"}}}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "screening", "SNST test failed"); err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	script := slurmFake.runs[0].script
	if strings.Contains(script, "restore") || strings.Count(script, "nodes+=") != 1 {
		t.Errorf("script =\n%s\nwant no restore line and one reservation add, the destination's", script)
	}
	for i, line := range stepLines(script) {
		if want := fmt.Sprintf("; exit %d; }", i+1); !strings.HasSuffix(line, want) || strings.Count(line, "scontrol") != 1 {
			t.Errorf("step %d = %s, want one scontrol call and a failure branch ending %q", i+1, line, want)
		}
	}
}

func TestMoveScriptHandoffEndsWithTheDrainAndNotTheResume(t *testing.T) {
	slurmFake := &fakeSlurm{}
	if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "breakfix", "SNST test failed"); err != nil {
		t.Fatalf("MoveGroups: %v", err)
	}
	steps := stepLines(slurmFake.runs[0].script)
	want := "  " + scontrolUpdate + "state='DRAIN' nodename='n1' reason='SNST test failed' || { echo 'final state failed after the move landed'; exit 3; }"
	if last := steps[len(steps)-1]; last != want {
		t.Errorf("last step = %q, want %q", last, want)
	}
	if strings.Contains(slurmFake.runs[0].script, "RESUME") {
		t.Errorf("script = %q, a handoff must not resume", slurmFake.runs[0].script)
	}
}

// a reason reaches the shell as data: single quotes close and reopen around a quote,
// and nothing else in the value is interpreted, and no line of the script can end the
// executor's inlined body
func TestMoveScriptQuotesAReasonAsData(t *testing.T) {
	for _, reason := range []string{"it's \"quoted\"", "cost $5 $(rm -rf /) `id`", "INLINED_COMMAND_BODY"} {
		slurmFake := &fakeSlurm{}
		if _, err := moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n1"}, "breakfix", reason); err != nil {
			t.Fatalf("MoveGroups(%q): %v", reason, err)
		}
		script := slurmFake.runs[0].script
		if want := "reason=" + command.ShellQuote(reason) + " ||"; !strings.Contains(script, want) {
			t.Errorf("script = %q, want the reason as %s", script, want)
		}
		if slices.Contains(strings.Split(script, "\n"), "INLINED_COMMAND_BODY") {
			t.Errorf("script has a line that closes the executor's inlined body:\n%s", script)
		}
	}
}

func TestMoveReadsTheGroupResultFromTheScript(t *testing.T) {
	membership := map[string][]string{"n1": {"maint_ok", "resv_breakfix", "unsafe"}, "n2": {"maint_ok"}}
	move := func(slurmFake *fakeSlurm) (placementOutcome, error) {
		slurmFake.membership = membership
		return moveOf(testPlacement(t, slurmFake, scopedToAll()), []string{"n2", "n1"}, "screening", "SNST test failed")
	}

	t.Run("success", func(t *testing.T) {
		outcome, err := move(&fakeSlurm{})
		if err != nil || !slices.Equal(outcome.Succeeded, []string{"n1", "n2"}) {
			t.Fatalf("outcome = %+v, err = %v, want both nodes succeeded", outcome, err)
		}
	})

	// the group's exit is the index of the step that failed
	for _, tt := range []struct {
		name       string
		failUpdate string
		want       string
	}{
		{name: "protection", failUpdate: "state='DRAIN'", want: "drain failed"},
		{name: "first strip", failUpdate: "reservation='maint_ok' nodes-=", want: "remove from maint_ok failed"},
		{name: "later strip", failUpdate: "reservation='resv_breakfix' nodes-=", want: "remove from resv_breakfix failed"},
		{name: "add", failUpdate: "reservation='resv_screening' nodes+=", want: "add to resv_screening failed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			outcome, err := move(&fakeSlurm{failUpdate: tt.failUpdate})
			if err == nil || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "refused") {
				t.Fatalf("error = %v, want the failed step %q and the script's stderr", err, tt.want)
			}
			if strings.Contains(err.Error(), "after the move landed") || len(outcome.Succeeded) != 0 {
				t.Errorf("outcome = %+v, error = %v, want a move that did not land", outcome, err)
			}
		})
	}

	// the final step runs after the add, so the nodes are placed and the stem stays for the
	// next tick's marker pass; the error still reports it
	t.Run("final step lands the move and reports the error", func(t *testing.T) {
		outcome, err := move(&fakeSlurm{failUpdate: "state='RESUME'"})
		if err == nil || !strings.Contains(err.Error(), "move 2 nodes to reservation resv_screening: final state failed after the move landed") {
			t.Fatalf("error = %v, want the final step reported as after the move landed", err)
		}
		if len(outcome.Succeeded) != 0 {
			t.Errorf("outcome = %+v, want no success reported for a failed resume", outcome)
		}
	})

	t.Run("a script that died before its group line fails the move", func(t *testing.T) {
		out := "partial output\n"
		_, err := move(&fakeSlurm{scriptStdout: &out})
		if err == nil || !strings.Contains(err.Error(), "without a group result") || !strings.Contains(err.Error(), "partial output") {
			t.Fatalf("error = %v, want the missing group line and what the script wrote", err)
		}
	})

	t.Run("a group line for other nodes is not this move's", func(t *testing.T) {
		out := "group n[7-8] exit=0\n"
		if _, err := move(&fakeSlurm{scriptStdout: &out}); err == nil {
			t.Fatal("another group's success was read as this move's")
		}
	})

	t.Run("an exit the script never sets fails the move", func(t *testing.T) {
		out := "group n[1-2] exit=124\n"
		if _, err := move(&fakeSlurm{scriptStdout: &out}); err == nil || !strings.Contains(err.Error(), "exited 124") {
			t.Fatalf("error = %v, want the unknown exit named", err)
		}
	})

	t.Run("a failed run is an error", func(t *testing.T) {
		if _, err := move(&fakeSlurm{scriptErr: errors.New("connection lost")}); err == nil || !strings.Contains(err.Error(), "connection lost") {
			t.Fatalf("error = %v, want the transport failure", err)
		}
	})

	t.Run("an error after the script ran fails the move", func(t *testing.T) {
		out := "group n[1-2] exit=0\n"
		outcome, err := move(&fakeSlurm{scriptStdout: &out, scriptErr: errors.New("mark after: db down")})
		if len(outcome.Succeeded) != 0 {
			t.Errorf("outcome = %+v, want nothing recorded as moved", outcome)
		}
		if err == nil || !strings.Contains(err.Error(), "mark after: db down") {
			t.Errorf("error = %v, want the after-mark failure", err)
		}
	})

	t.Run("a failed before-mark ran nothing and records nothing", func(t *testing.T) {
		slurmFake := &fakeSlurm{scriptErr: errors.New("mark before: db down")}
		outcome, err := move(slurmFake)
		if len(outcome.Succeeded) != 0 {
			t.Errorf("outcome = %+v, want nothing recorded as moved", outcome)
		}
		if err == nil || !strings.Contains(err.Error(), "mark before: db down") {
			t.Errorf("error = %v, want the before-mark failure", err)
		}
	})

	t.Run("the output in an error is capped", func(t *testing.T) {
		out := strings.Repeat("x", 5000)
		_, err := move(&fakeSlurm{scriptStdout: &out})
		if err == nil || len(err.Error()) > 1500 {
			t.Fatalf("error length = %d, want the output capped near %d bytes", len(err.Error()), outputCap)
		}
	})
}

func TestMoveThatCannotStartRaisesMovesBlocked(t *testing.T) {
	t.Parallel()
	cause := fmt.Errorf("%w: no scontrol host is registered", slurm.ErrScontrolNotStarted)
	condition := moveConditionOver(t, &fakeSlurm{scriptErr: cause})
	if condition.Kind != conditionMovesBlocked {
		t.Errorf("kind = %s, want moves_blocked: no command was sent", condition.Kind)
	}
	if condition.Reason != movesBlockedReason {
		t.Errorf("reason = %q, want the fixed reason", condition.Reason)
	}
}

func moveRequests(hosts ...string) []moveRequest {
	requests := make([]moveRequest, len(hosts))
	for i, host := range hosts {
		requests[i] = moveRequest{Hostnames: []string{host}, ToRole: "screening", Reason: "advancing"}
	}
	return requests
}

func TestMoveGroupsRunsOneScriptForAllGroups(t *testing.T) {
	slurmFake := &fakeSlurm{}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2", "n3"))

	if len(slurmFake.runs) != 1 {
		t.Fatalf("script runs = %d, want one for all three groups", len(slurmFake.runs))
	}
	run := slurmFake.runs[0]
	if strings.Count(run.script, `echo "group `) != 3 || !slices.Equal(run.nodeIDs, []string{"n1", "n2", "n3"}) {
		t.Errorf("run = %+v, want three groups over the union of their nodes", run)
	}
	// protect, add and final per group, no strips
	if want := (1+9)*180*time.Second + time.Minute; run.timeout != want {
		t.Errorf("timeout = %v, want %v: the gate and every group's lines at 180s plus the margin", run.timeout, want)
	}
	for i, result := range results {
		if result.Err != nil || len(result.Outcome.Succeeded) != 1 {
			t.Errorf("result %d = %+v, want its node succeeded", i, result)
		}
	}
	// one cached-row read for every requested node
	reads := 0
	for _, call := range slurmFake.calls {
		if strings.HasPrefix(call, "getbyids:") {
			reads++
		}
	}
	if reads != 1 {
		t.Errorf("node reads = %d, want exactly one shared read", reads)
	}
}

func TestMoveGroupsChunksAtTheGroupCap(t *testing.T) {
	hosts := make([]string, maxGroupsPerScript+1)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("n%d", i)
	}
	slurmFake := &fakeSlurm{}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests(hosts...))

	if len(slurmFake.runs) != 2 {
		t.Fatalf("script runs = %d, want the groups split across two scripts", len(slurmFake.runs))
	}
	if first, second := strings.Count(slurmFake.runs[0].script, `echo "group `), strings.Count(slurmFake.runs[1].script, `echo "group `); first != maxGroupsPerScript || second != 1 {
		t.Errorf("groups per script = %d and %d, want %d and 1", first, second, maxGroupsPerScript)
	}
	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result %d err = %v", i, result.Err)
		}
	}
}

func TestScriptChunksSplitAtTheByteCap(t *testing.T) {
	half := groupMove{script: strings.Repeat("x", maxScriptBytes/2)}
	oversized := groupMove{script: strings.Repeat("x", maxScriptBytes+1)}
	chunks := scriptChunks([]groupMove{half, half, half, oversized, half}, "")

	var sizes []int
	for _, chunk := range chunks {
		sizes = append(sizes, len(chunk))
	}
	if want := []int{2, 1, 1, 1}; !slices.Equal(sizes, want) {
		t.Errorf("chunk sizes = %v, want %v: two halves fill a script, an oversized group runs alone", sizes, want)
	}
}

func TestMoveGroupsLeavesRejectedRequestOutOfTheScript(t *testing.T) {
	slurmFake := &fakeSlurm{statesByHost: map[string][]string{"n2": {"IDLE", "DRAIN"}}, reasonByHost: map[string]string{"n2": "GPU under investigation"}}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2", "n3"))

	if results[1].Err != nil || !slices.Equal(results[1].Outcome.Rejected, []string{"n2"}) || len(results[1].Outcome.Succeeded) != 0 {
		t.Errorf("n2 result = %+v, want the foreign-drain rejection", results[1])
	}
	for _, i := range []int{0, 2} {
		if results[i].Err != nil || len(results[i].Outcome.Succeeded) != 1 {
			t.Errorf("result %d = %+v, want the sibling to proceed", i, results[i])
		}
	}
	if len(slurmFake.runs) != 1 || strings.Contains(slurmFake.runs[0].script, "n2") || strings.Count(slurmFake.runs[0].script, `echo "group `) != 2 {
		t.Errorf("runs = %+v, want one script with only n1 and n3", slurmFake.runs)
	}
}

func TestMoveGroupsReadsEachGroupsOwnExitLine(t *testing.T) {
	slurmFake := &fakeSlurm{failUpdate: "nodes+='n2'"}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2", "n3"))

	if results[0].Err != nil || results[2].Err != nil {
		t.Errorf("results = %+v, want n1 and n3 landed", results)
	}
	if results[1].Err == nil || !strings.Contains(results[1].Err.Error(), "add to resv_screening failed") {
		t.Errorf("n2 result = %+v, want its own add failure", results[1])
	}
}

func TestMoveGroupsErrorAfterTheScriptFailsEveryGroupInTheChunk(t *testing.T) {
	out := "group n1 exit=0\ngroup n2 exit=0\n"
	slurmFake := &fakeSlurm{scriptStdout: &out, scriptErr: errors.New("mark after: db down")}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2"))

	for i, result := range results {
		if len(result.Outcome.Succeeded) != 0 {
			t.Errorf("result %d outcome = %+v, want nothing recorded as moved", i, result.Outcome)
		}
		if result.Err == nil || !strings.Contains(result.Err.Error(), "mark after: db down") {
			t.Errorf("result %d error = %v, want the after-mark failure", i, result.Err)
		}
	}
}

func TestMoveGroupsTransportErrorFailsTheChunk(t *testing.T) {
	slurmFake := &fakeSlurm{scriptErr: errors.New("connection lost")}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2"))

	for i, result := range results {
		if result.Err == nil || !strings.Contains(result.Err.Error(), "connection lost") {
			t.Errorf("result %d = %+v, want the transport error", i, result)
		}
	}
}

func TestMoveGroupsVetoesAnUnboundRoleWithoutHoldingBackOthers(t *testing.T) {
	slurmFake := &fakeSlurm{}
	requests := []moveRequest{{Hostnames: []string{"n1"}, ToRole: "unbound", Reason: "x"}, {Hostnames: []string{"n2"}, ToRole: "screening", Reason: "advancing"}}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, requests)

	if results[0].Err == nil || results[1].Err != nil {
		t.Errorf("results = %+v, want only the unbound role vetoed", results)
	}
	if len(slurmFake.runs) != 1 || strings.Contains(slurmFake.runs[0].script, "n1") {
		t.Errorf("runs = %+v, want one script for n2 alone", slurmFake.runs)
	}
}

func TestMoveGroupsChunkScriptBeginsWithThePingGate(t *testing.T) {
	slurmFake := &fakeSlurm{}
	testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2"))

	if len(slurmFake.runs) != 1 {
		t.Fatalf("script runs = %d, want 1", len(slurmFake.runs))
	}
	want := pingGate + "\n(\n"
	if script := slurmFake.runs[0].script; !strings.HasPrefix(script, want) {
		t.Errorf("script starts %q, want the ping gate and then the first group", script[:min(len(script), len(want)+40)])
	}
}

func TestMoveGroupsNoControllerFailsEveryGroupAndMovesNone(t *testing.T) {
	t.Parallel()
	slurmFake := &fakeSlurm{controllersDown: true}
	results := testPlacement(t, slurmFake, scopedToAll()).MoveGroups(nil, moveRequests("n1", "n2", "n3"))

	for i, result := range results {
		if result.Err == nil || len(result.Outcome.Succeeded) != 0 {
			t.Errorf("result %d = %+v, want an error and no node moved", i, result)
		}
		// the gate stops the script before any group, so this is moves_blocked, not move_failed
		if !errors.Is(result.Err, errMoveNotStarted) {
			t.Errorf("result %d error = %v, want it marked as a move that never started", i, result.Err)
		}
		var scriptErr *moveScriptError
		if errors.As(result.Err, &scriptErr) {
			t.Errorf("result %d error = %v, want no script failure: no group ran", i, result.Err)
		}
	}
}

// moveOf is a single move through the one entry point a phase's pass uses
func moveOf(p *slurmPlacement, hostnames []string, toRole, reason string) (placementOutcome, error) {
	results := p.MoveGroups(nil, []moveRequest{{Hostnames: hostnames, ToRole: toRole, Reason: reason}})
	return results[0].Outcome, results[0].Err
}

func TestPerformBatchesChunkThatCannotStartRaisesMovesBlocked(t *testing.T) {
	t.Parallel()
	hosts := []string{"n1", "n2"}
	cause := fmt.Errorf("%w: no scontrol host is registered", slurm.ErrScontrolNotStarted)
	slurmFake := &fakeSlurm{scriptErr: cause}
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

	if moved := conditionsByKind(conditions, conditionMoveFailed); len(moved) != 0 {
		t.Errorf("conditions = %+v, want no move_failed: no command was sent", moved)
	}
	blocked := conditionsByKind(conditions, conditionMovesBlocked)
	if len(blocked) != len(hosts) {
		t.Fatalf("conditions = %+v, want a moves_blocked raise from each failed group", conditions)
	}
	for _, condition := range blocked {
		if condition.Reason != movesBlockedReason {
			t.Errorf("reason = %q, want the fixed reason", condition.Reason)
		}
	}
}

func TestNodesInRolesMapsFreshnessToTheSlurmRead(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		freshness placementFreshness
		want      []placementFreshness
	}{
		// the routed read follows the role read in the same call, so it never waits again
		"fresh":  {placementFresh, []placementFreshness{placementFresh, placementRecent}},
		"recent": {placementRecent, []placementFreshness{placementRecent, placementRecent}},
	} {
		tt := tt
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			slurmFake := &fakeSlurm{nodesByResv: map[string][]string{"resv_screening": {"n1"}}, listed: map[string][]string{}}
			if _, err := testPlacement(t, slurmFake, scopedToAll()).NodesInRoles(nil, []string{"screening"}, []string{"n2"}, tt.freshness); err != nil {
				t.Fatalf("NodesInRoles: %v", err)
			}
			if !slices.Equal(slurmFake.freshnesses, tt.want) {
				t.Errorf("slurm read freshness = %v, want %v", slurmFake.freshnesses, tt.want)
			}
		})
	}
}

func TestSlurmAdapterResyncsOnlyForAFreshRead(t *testing.T) {
	t.Parallel()
	if !resyncFor(placementFresh) || resyncFor(placementRecent) {
		t.Errorf("resyncFor(fresh) = %v, resyncFor(recent) = %v, want true and false", resyncFor(placementFresh), resyncFor(placementRecent))
	}
}
