// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The mechanics layer: capability interfaces and the executor that performs
// planned actions through them. Planners stay pure and this is the only place
// that touches the world, which is what lets every decision be table-tested
// without standing up a scheduler, the DB, or Temporal.
//
// Everything here speaks spec vocabulary — roles, never the platform's
// placement names. Each cluster's wrapper owns the role binding and whatever
// platform mechanics honoring it takes; swapping the platform swaps wrappers,
// never this file
package touchless

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// Deps carries the capability interfaces the executor performs against. Each is
// defined here at its point of use; the module wiring binds them per cluster,
// and tests bind fakes
type Deps struct {
	Placement      PlacementCapability
	Eligibility    EligibleNodesCapability
	Classifier     NodeClassifierCapability
	Registry       NodeRegistryCapability
	ScreenTest     ScreenTestCapability
	Recorder       RecorderCapability
	Notifier       NotifierCapability
	Metrics        MetricsCapability
	Evidence       EvidenceCapability
	Locks          NodeLockCapability
	BCM            BCMCapability
	Fitness        FitnessCapability
	OperatorInputs OperatorInputsCapability
	Printer        PrinterCapability
	Clock          ClockCapability
}

// eligibleScope says how much of the cluster an operator's eligibility
// setting admits
type eligibleScope int

const (
	// eligibleNone is an unscoped or cleared pipeline: an empty population
	eligibleNone eligibleScope = iota
	// eligibleAll admits every node in the bound roles
	eligibleAll
	// eligibleNamed narrows to the filter's names
	eligibleNamed
)

// eligibleNodes is the operator-set eligibility scope. names holds the
// filter's expansion, set only for eligibleNamed; exactNames says it was
// written in node-list syntax, so its names match exactly, where a lone name
// matches as a substring
type eligibleNodes struct {
	kind       eligibleScope
	names      []string
	exactNames bool
}

// EligibleNodesCapability reads the operator's eligibility scope, once per tick
type EligibleNodesCapability interface {
	EligibleNodes(ctx workflow.Context) (eligibleNodes, error)
}

// unplacedNodes is the routed nodes found in no placement at all
type unplacedNodes struct {
	nodes map[string]bool
}

// placementFreshness says how current a population read must be; a recent
// view skips the platform's wait for a new snapshot
type placementFreshness int

const (
	placementRecent placementFreshness = iota
	placementFresh
)

// placementRead is one synced read of where nodes live: each requested role's
// population, and the routed nodes in no placement at all
type placementRead struct {
	byRole   map[string][]string
	unplaced unplacedNodes
}

// placementOutcome reports what a bulk placement call did to each requested
// node: a bulk op answers per node so the caller judges the subset, rather
// than a single verdict standing in for a cohort. Reasons is keyed by
// hostname for entries in Missing or Rejected
type placementOutcome struct {
	Succeeded []string
	Missing   []string
	Rejected  []string
	Reasons   map[string]string
}

// PlacementCapability reads and edits where nodes live, addressed by role.
// An unknown role, or an unbound one that is not a release role, must be an
// error, never an empty scope passed through. error is for transport or
// producer failures only; per-node refusals travel in the returned outcome
type PlacementCapability interface {
	// routed nodes are read by name because a node breakfix returned to no
	// placement is in no reservation read; scoped-out nodes are absent, not held
	NodesInRoles(ctx workflow.Context, roles []string, routed []string, freshness placementFreshness) (placementRead, error)

	// MoveGroups delivers each request's nodes to its role: into its placement,
	// or for a release role by clearing theirs. What a node arrives as is the
	// destination role's per-cluster contract, not the caller's choice. It
	// answers index-aligned, one result per request, so a phase's pass can
	// deliver every group over one connection
	MoveGroups(ctx workflow.Context, requests []moveRequest) []moveResult

	QuiesceNodes(ctx workflow.Context, hostnames []string, reason string) (placementOutcome, error)
	ResumeNodes(ctx workflow.Context, hostnames []string) (placementOutcome, error)

	// VerifyRoleContract checks the live facts spec load cannot see: each bound
	// role's placement exists
	VerifyRoleContract(ctx workflow.Context, roles []string) error

	// EngineQuiescedNodes returns which of the given nodes are drained under
	// the engine's own transient marker and safe to lift now, each with the
	// destination role the marker names — the wrapper withholds a node whose
	// live state says the lift would lie
	EngineQuiescedNodes(ctx workflow.Context, hostnames []string) (map[string]string, error)
}

// NodeClassifierCapability classifies nodes' launchability from live platform
// state: one classification per requested hostname, request order, and a node
// the implementation cannot account for comes back non-launchable with a
// blank Group, never dropped. Reading and mapping are fused so no caller can
// classify from a partial read and bypass the platform's mapper
type NodeClassifierCapability interface {
	ClassifyNodes(ctx workflow.Context, hostnames []string, unit groupingUnit) ([]NodeClassification, error)
}

// NodeRegistryCapability resolves hostnames to durable node identities.
// A hostname absent from the result (or mapped to the empty string) is not
// registered
type NodeRegistryCapability interface {
	LookupNodeIDs(ctx workflow.Context, hostnames []string) (map[string]string, error)
}

// LaunchRequest is one test dispatch — the atomic unit the platform starts
type LaunchRequest struct {
	Nodes            []NodeRef
	TestScriptName   string
	TestWorkflowName string
	Invocations      []specInvocation
	FrameworkConfig  json.RawMessage
	FrameworkName    string `json:",omitempty"`
	Phase            pipeline.PhaseType
	Group            string
	// RunTags are the plan-stated tags plus whatever the tick composed above;
	// the wrapper adds only the pipeline's identity tag
	RunTags []string
	// MinLaunchable is the plan's launch floor, relayed verbatim
	MinLaunchable int
}

// suite is the declared suite the request launches
func (r LaunchRequest) suite() suite {
	return suite{ScriptName: r.TestScriptName, WorkflowName: r.TestWorkflowName, Invocations: r.Invocations}
}

// LaunchOutcome reports what one dispatch did: the started run and the
// subset that launched, or the gate's refusal naming who blocked it. Blocked
// is structured so receipts land only on the nodes that were actually
// refused — a peer whose pass still stands keeps its pass. A refusal is a
// verdict, not an error: it resolves on a later tick
type LaunchOutcome struct {
	WorkflowID string
	Launched   []string
	IsRefused  bool
	Blocked    []string
	Reason     string
	// Unknown is a start that may have happened. Launched names every
	// requested node, so the rest of the tick reads them as in flight
	Unknown bool
}

// LaunchAnswer is one request's fate in a batch launch: an outcome, or the
// error that kept its start from being sent
type LaunchAnswer struct {
	Outcome LaunchOutcome
	Err     error
}

// ScreenTestCapability dispatches and resets planned tests
type ScreenTestCapability interface {
	// ResolveTest resolves a phase's test before any node work, so a test
	// the spec names but no script registers refuses the tick up front.
	// LaunchAll dispatches only tests resolved this way
	ResolveTest(ctx workflow.Context, phase pipeline.PhaseType, test suite) error

	// LaunchAll sends a phase's launches as one call, answering one LaunchAnswer
	// per request in request order
	LaunchAll(ctx workflow.Context, scope pipeline.ResolvedScope, reqs []LaunchRequest, staggerSeconds int) []LaunchAnswer

	// RegisterPipeline records the tick's pipeline and the spec it ticks with,
	// so readers without the spec in hand learn them
	RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error

	// GetOrCreatePipelineRun mints or resolves the run id a tick's primitives
	// record and notify under
	GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.ResolvedScope) (int64, error)

	// ResetPhaseTest clears a phase's test for a grouping unit; the wrapper owns attribution and the clock
	ResetPhaseTest(ctx workflow.Context, scope pipeline.ResolvedScope, req ResetPhaseTestRequest) error
}

// ResetPhaseTestRequest is one unit-wide test reset
type ResetPhaseTestRequest struct {
	Phase      pipeline.PhaseType
	Test       suite
	Nodes      []NodeRef
	DomainName string
	RackName   string
}

// launchReport pairs a dispatched launch with what became of it — an
// outcome, or the failure that broke the attempt — so the receipt planner
// sees every dispatch in one shape
type launchReport struct {
	Action  PlannedAction
	Outcome LaunchOutcome
	Failure error
}

// runReport is what one executor pass did. Performed, Failed, and Skipped
// partition the batch on every exit, so failure recording can trust each list
type runReport struct {
	Performed []PlannedAction
	Launches  []launchReport
	// Failed is the accounting view (Launches keeps the receipts); a failed
	// record flush may have partially landed its rows, so its actions are
	// never safe to call skipped
	Failed []actionFailure
	// Skipped lists actions never attempted — nothing happened to their
	// nodes, so nothing is recorded for them and the next tick replans them
	// from scratch
	Skipped []PlannedAction
}

// RecorderCapability writes node transitions and the node-state projection,
// derived from each record action's fields
type RecorderCapability interface {
	// RecordTransitions writes the record actions' transitions and projection
	// rows under the run they belong to; identical re-emission within a run
	// is safe (the store dedups it)
	RecordTransitions(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) error
	// RecordTransitionsEach writes the same records but answers one error per
	// record, nil for a landed one, and keeps writing past a failed record so
	// one group's failure leaves the other groups' records written
	RecordTransitionsEach(ctx workflow.Context, pipelineRunID int64, records []PlannedAction) []error
}

// NotifierCapability sends pipeline notifications. A clearing condition
// (empty Hostnames) travels the same path as a raise
type NotifierCapability interface {
	Send(ctx workflow.Context, scope pipeline.ResolvedScope, pipelineRunID int64, conditions []NotificationCondition) error
	// Standing returns the scope's currently raised conditions — the durable
	// dedup's own view, in stable key order — so a tick can clear a condition
	// whose (phase, group) key no longer names anything alive
	Standing(ctx workflow.Context, scope pipeline.ResolvedScope) ([]NotificationCondition, error)
}

// MetricsCapability increments pipeline counters
type MetricsCapability interface {
	Increment(ctx workflow.Context, name string, labels map[string]string) error
}

// PrinterCapability writes one operator-facing message to the run's
// workflow log, where a script's print lands. A failed print is the
// caller's to note, never to stop on
type PrinterCapability interface {
	Print(ctx workflow.Context, message string) error
}

// ClockCapability reads the time, so tests can bind their own clock
type ClockCapability interface {
	Now(ctx workflow.Context) time.Time
}

// workflowClock is the workflow's deterministic clock
type workflowClock struct{}

var _ ClockCapability = workflowClock{}

func (workflowClock) Now(ctx workflow.Context) time.Time { return workflow.Now(ctx) }

// EvidenceCapability reads recorded state: per-test statuses already mapped
// into the package's event vocabulary, and the projection's current story
// per node for the delta rule. scope arrives per call — the engine owns
// identity and everything below it only carries it
type EvidenceCapability interface {
	// ReadTestStatuses takes node identities, never bare hostnames: the
	// engine already resolved each one's datacenter_node_id, and a status
	// read must not make its own registry call to re-resolve it
	ReadTestStatuses(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, test suite, nodes []NodeRef) (map[string]nodeTestStatus, error)
	RecordedStories(ctx workflow.Context, scope pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]RecordedStory, error)
	// RoutedNodes returns which of the nodes our own record last handed to
	// breakfix, ignoring the holds written since; no story payload crosses
	RoutedNodes(ctx workflow.Context, scope pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]bool, error)
	// RunParticipants reads every hostname one test's runs have touched —
	// fleet-shaped evidence that can nominate a node no placement still
	// holds, e.g. one that ran last week and left the cluster since.
	// Reset epochs apply: a reset node's old runs never nominate it
	RunParticipants(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, test suite) ([]runParticipant, error)
	// RemediationEvents reads the newest breakfix-entry and breakfix-exit
	// attestation per hostname: the one history read the on_return fold takes
	// per tick
	RemediationEvents(ctx workflow.Context, hostnames []string) (map[string]remediationEvents, error)
	// RetestMarks reads each node's newest reset at phase and its newest routing
	// out of it, since the node's last pipeline-wide cutoff
	RetestMarks(ctx workflow.Context, scope pipeline.ResolvedScope, phase pipeline.PhaseType, datacenterNodeIDs []string) (map[string]retestMarks, error)
}

// lockHolder names the run holding a node's screen-test lock
type lockHolder struct {
	WorkflowID string
	RunID      string
}

// NodeLockCapability reports which nodes a screen test holds locked, and by
// whom; an unlocked node is absent. The capability's contract: a lock is
// bounded self-releasing custody — the owning run releases it, and a stale
// lock is reaped by the implementation's own cleanup
type NodeLockCapability interface {
	ReadLockHolders(ctx workflow.Context, hostnames []string) (map[string]lockHolder, error)
}

// thresholdOverride is one operator threshold override to launch a group
// below the phase's configured minimum — deliberately just the two fields
// consumption acts on, not a mirror of pipeline.PipelineDomainThresholdOverride's row
type thresholdOverride struct {
	ID       int64
	MinNodes int
}

// OperatorInputsCapability reads and settles the operator-authored runtime
// inputs a tick acts on: threshold overrides and the dynamic-threshold
// launch stamps
type OperatorInputsCapability interface {
	// ActiveThresholdOverrides returns every phase's active threshold
	// overrides in one scope-wide read, each phase's set keyed by group
	// label; the label is opaque here, so any grouping unit's overrides work
	ActiveThresholdOverrides(ctx workflow.Context, scope pipeline.ResolvedScope) (map[pipeline.PhaseType]map[string]thresholdOverride, error)

	// ConsumeThresholdOverrides marks threshold overrides used — exactly
	// once, when the group an override admitted fully passes the phase
	ConsumeThresholdOverrides(ctx workflow.Context, scope pipeline.ResolvedScope, thresholdOverrideIDs []int64) error

	// DynamicLaunchTags returns the operator-set config stamps every launch
	// this tick carries; empty when unset
	DynamicLaunchTags(ctx workflow.Context) ([]string, error)
}

// BCMCapability reports nodes the cluster manager cannot vouch for; a
// cluster without a manager wires the all-clear implementation. Judgment
// lives in the wrapper so no caller can soften what "unavailable" means
type BCMCapability interface {
	// UnavailableNodes returns hostname to reason for nodes the manager
	// reports not up or cannot account for; absence means available
	UnavailableNodes(ctx workflow.Context, hostnames []string) (map[string]string, error)
}

// FitnessCapability asks the shared result store to decide and keep a fitness
// decision. The store decides from the runs it holds, so only the policy and
// the subject cross; the pipeline keeps the kept record's id and verdict
type FitnessCapability interface {
	// FitnessStoreConfigured reports whether a store is configured to decide,
	// so a spec asking for decisions refuses the tick before any effect
	// without one
	FitnessStoreConfigured(ctx workflow.Context) (bool, error)
	DecideFitness(ctx workflow.Context, policy fitnessPolicyRef, subject fitnessSubject) (recordID, verdict string, err error)
}

// rejectedNodes reports the subset of a bulk platform call the platform
// refused (rejected) or never answered for (missing), hostname to cause; it
// travels in the error chain so failure attribution can blame exactly the
// affected subset
type rejectedNodes struct {
	op       string
	rejected []string
	missing  []string
	reasons  map[string]string
}

func (r *rejectedNodes) Error() string {
	parts := make([]string, 0, len(r.rejected)+len(r.missing))
	for _, hostname := range r.rejected {
		parts = append(parts, fmt.Sprintf("%s (%s)", hostname, r.reasons[hostname]))
	}
	for _, hostname := range r.missing {
		parts = append(parts, fmt.Sprintf("%s (no verdict)", hostname))
	}
	// the message rides into the action_failed notice, so a mass refusal names
	// a few hosts; the typed fields keep every host for attribution
	return fmt.Sprintf("%s rejected for %d node(s): %s", r.op, len(parts), names(parts))
}

// rejectionFor turns a placement outcome carrying any rejected or missing
// node into the typed error the downstream attribution branch reads; a
// clean outcome (all Succeeded) yields nil
func rejectionFor(op string, outcome placementOutcome) error {
	if len(outcome.Rejected)+len(outcome.Missing) == 0 {
		return nil
	}
	return &rejectedNodes{op: op, rejected: outcome.Rejected, missing: outcome.Missing, reasons: outcome.Reasons}
}

// actionFailure carries the action an effect failure belongs to; what a
// failure means and where it lands durably is the tick engine's decision
type actionFailure struct {
	action PlannedAction
	cause  error
}

func (a *actionFailure) Error() string { return a.cause.Error() }
func (a *actionFailure) Unwrap() error { return a.cause }

// unionActionNodes dedups and sorts every node any of the given actions
// covers, so an attribution over more than one action names each host once
func unionActionNodes(actions []PlannedAction) []NodeRef {
	seen := map[string]bool{}
	var nodes []NodeRef
	for _, action := range actions {
		for _, node := range action.Nodes {
			if !seen[node.Hostname] {
				seen[node.Hostname] = true
				nodes = append(nodes, node)
			}
		}
	}
	slices.SortFunc(nodes, func(a, b NodeRef) int { return strings.Compare(a.Hostname, b.Hostname) })
	return nodes
}

// failedActionFrom attributes an executor failure to nodes for the raise;
// falling back to the whole plan's nodes, since the flush refuses a raise
// naming no hostnames
func failedActionFrom(actions []PlannedAction, report *runReport, runErr error) *FailedAction {
	if runErr == nil {
		return nil
	}
	failed := &FailedAction{Cause: runErr.Error()}
	var stopped *actionFailure
	if errors.As(runErr, &stopped) {
		failed.Action = stopped.action
		failed.Cause = stopped.cause.Error()
		errors.As(stopped.cause, &failed.script)
		failed.blocked = errors.Is(stopped.cause, errMoveNotStarted)
		var refused *rejectedNodes
		if errors.As(stopped.cause, &refused) {
			failed.Rejected = make(map[string]string, len(refused.rejected)+len(refused.missing))
			for _, hostname := range refused.rejected {
				failed.Rejected[hostname] = refused.reasons[hostname]
			}
			for _, hostname := range refused.missing {
				failed.Rejected[hostname] = "no verdict"
			}
		}
	} else if report != nil && len(report.Failed) > 0 {
		failed.Action = report.Failed[0].action
		failed.Cause = report.Failed[0].cause.Error()
		// a batch can fail more than one action; the raise must name every
		// node any of them covered, not just the first's
		failedActions := make([]PlannedAction, len(report.Failed))
		for i, entry := range report.Failed {
			failedActions[i] = entry.action
			// a mixed batch has no single cause to name: reason() falls
			// back to "plan" rather than blaming one kind's nodes on another
			if entry.action.Kind != failed.Action.Kind {
				failed.Action.Kind = ""
			}
			// likewise moves to different roles have no one destination to name
			if entry.action.ToRole != failed.Action.ToRole {
				failed.Action.ToRole = ""
			}
		}
		failed.Action.Nodes = unionActionNodes(failedActions)
	}
	if len(failed.Rejected) == 0 && len(failed.Action.Nodes) == 0 {
		failed.Action.Nodes = unionActionNodes(actions)
	}
	return failed
}

// failedHostnames and reason are the executor's own attribution of a
// FailedAction, so every condition built from one names the same who and why
func (f *FailedAction) failedHostnames() []string {
	if len(f.Rejected) > 0 {
		return slices.Sorted(maps.Keys(f.Rejected))
	}
	return hostnamesOf(f.Action.Nodes)
}

func (f *FailedAction) reason() string {
	kind := "plan"
	if f.Action.Kind != "" {
		kind = strings.ToLower(string(f.Action.Kind))
	}
	if f.Action.Kind == ActionMove && f.Action.ToRole != "" {
		kind += " to " + f.Action.ToRole
	}
	return fmt.Sprintf("%s could not be performed: %s", kind, f.Cause)
}

// raisesMoveFailed reports whether the move's script ran or its transport
// failed, the only failures that can strand a node mid-move: a veto, a
// rejection or any failure before the script never touched Slurm, so it stays
// data-only action_failed
func (f *FailedAction) raisesMoveFailed() bool {
	return f.script != nil
}

// errMoveNotStarted is what a placement wraps around a move that failed before
// anything ran, so the executor can tell it from a failure mid-move
var errMoveNotStarted = errors.New("move not started")

const movesBlockedReason = "a node move could not start"

// condition builds the failure raise from this FailedAction's own attribution:
// a move that failed mid-run is its own notified kind, since a node a half-run
// move left in no reservation is invisible to every later tick, while any other
// action stays data-only action_failed
func (f *FailedAction) condition(phase pipeline.PhaseType, group string) NotificationCondition {
	kind := conditionActionFailed
	switch {
	case f.blocked:
		// the cause text can carry per-attempt activity metadata, and the reason
		// feeds the notice's payload hash, so the reason is fixed
		return raiseCondition(conditionMovesBlocked, phase, group, f.failedHostnames(), movesBlockedReason)
	case f.raisesMoveFailed():
		kind = conditionMoveFailed
	}
	return raiseCondition(kind, phase, group, f.failedHostnames(), f.reason())
}

// reachedScontrol reports whether a move got past the scontrol host lookup: it
// performed, or its script ran and failed
func reachedScontrol(performed []PlannedAction, failed *FailedAction) bool {
	return slices.ContainsFunc(performed, func(action PlannedAction) bool { return action.Kind == ActionMove }) ||
		(failed != nil && failed.script != nil)
}

// clearMovesBlocked is the clear a standing moves_blocked is owed once a move
// got past the host lookup; a tick with no such move says nothing
func clearMovesBlocked(tick *TickContext, phase pipeline.PhaseType, performed []PlannedAction, failed *FailedAction) []NotificationCondition {
	standing := slices.ContainsFunc(tick.memo.standing, func(c NotificationCondition) bool { return c.Kind == conditionMovesBlocked })
	if !standing || !reachedScontrol(performed, failed) {
		return nil
	}
	return []NotificationCondition{clearCondition(conditionMovesBlocked, phase, movesBlockedLabel)}
}

// keepMovesBlocked holds a standing moves_blocked through a tick that sent no
// clear for it: settleNotices clears on silence, but silence here only means the
// tick had no move to learn from
func keepMovesBlocked(flat, standing []NotificationCondition) []NotificationCondition {
	if slices.ContainsFunc(flat, func(c NotificationCondition) bool { return c.Kind == conditionMovesBlocked && c.action == actionClear }) {
		return flat
	}
	for _, row := range standing {
		if row.Kind == conditionMovesBlocked {
			return append(flat, keepCondition(row.Kind, row.Phase, row.Group))
		}
	}
	return flat
}

// strandedMove is one failed batch's move, with the groups its failure quarantines
type strandedMove struct {
	groups []string
	failed *FailedAction
}

// moveFailedCondition is the phase's single move_failed raise. It groups the
// failed groups by failing step and quotes each distinct shared output once, so
// a chunk-wide failure posts once and no group's notice shows another group's
// scontrol error. The nodes are the union with the still-open notice's, since
// groups fail on different ticks and the one key would otherwise name only the
// latest; the engine never clears it, so an earlier node stays until an operator
// dismisses it
func moveFailedCondition(phase pipeline.PhaseType, moves []strandedMove, standing []NotificationCondition) NotificationCondition {
	type groupsAndNodes struct {
		groups map[string]bool
		nodes  map[string]bool
	}
	steps := map[string]*groupsAndNodes{}
	outputs := map[string]bool{}
	nodes := map[string]bool{}
	for _, row := range standing {
		if row.Kind == conditionMoveFailed && row.Phase == phase && row.Group == moveBatchLabel {
			for _, hostname := range row.Hostnames {
				nodes[hostname] = true
			}
		}
	}
	var quoted []string
	for _, move := range moves {
		step, output := move.failed.script.step, move.failed.script.shared
		entry := steps[step]
		if entry == nil {
			entry = &groupsAndNodes{groups: map[string]bool{}, nodes: map[string]bool{}}
			steps[step] = entry
		}
		for _, group := range move.groups {
			entry.groups[group] = true
		}
		for _, hostname := range move.failed.failedHostnames() {
			entry.nodes[hostname] = true
			nodes[hostname] = true
		}
		if output != "" && !outputs[output] {
			outputs[output] = true
			quoted = append(quoted, output)
		}
	}
	entries := make([]string, 0, len(steps))
	for _, step := range slices.Sorted(maps.Keys(steps)) {
		entry := steps[step]
		noun := "nodes"
		if len(entry.nodes) == 1 {
			noun = "node"
		}
		entries = append(entries, fmt.Sprintf("%s: %s (%d %s)", step, strings.Join(slices.Sorted(maps.Keys(entry.groups)), ", "), len(entry.nodes), noun))
	}
	reason := strings.Join(entries, "; ")
	if len(quoted) > 0 {
		output := strings.Join(quoted, "\n")
		reason += "\n" + output[:min(len(output), outputCap)]
	}
	return raiseCondition(conditionMoveFailed, phase, moveBatchLabel, slices.Sorted(maps.Keys(nodes)), reason)
}

// validatePlan checks a plan against the action format's structural
// contract: a malformed action anywhere proves the plan corrupt, so callers
// reject the whole plan before performing any of it
func validatePlan(actions []PlannedAction) error {
	for _, action := range actions {
		switch action.Kind {
		case ActionRecord, ActionQuiesce, ActionResume, ActionMove, ActionLaunch, ActionResetPhaseTest:
			if len(action.Nodes) == 0 {
				return fmt.Errorf("%s action for phase %s names no nodes; refusing a producer bug", action.Kind, action.Phase)
			}
			seen := make(map[string]bool, len(action.Nodes))
			for _, node := range action.Nodes {
				if node.Hostname == "" {
					return fmt.Errorf("%s action for phase %s carries a node with no hostname; refusing a producer bug", action.Kind, action.Phase)
				}
				if seen[node.Hostname] {
					return fmt.Errorf("%s action for phase %s names node %s twice; refusing a producer bug", action.Kind, action.Phase, node.Hostname)
				}
				seen[node.Hostname] = true
				needsDurableNodeID := action.Kind == ActionRecord || action.Kind == ActionResetPhaseTest ||
					(action.Kind == ActionLaunch && len(action.Invocations) > 0)
				if needsDurableNodeID && node.DatacenterNodeID == "" {
					return fmt.Errorf("%s action for phase %s carries node %s with no datacenter node id; this action requires durable node identity", action.Kind, action.Phase, node.Hostname)
				}
			}
			if action.Kind == ActionMove && action.ToRole == "" {
				return fmt.Errorf("move action for phase %s names no role; a placement action always names the role it targets", action.Phase)
			}
			if action.Kind == ActionResetPhaseTest && (action.ResetTest.ScriptName == "" || action.ResetTest.WorkflowName == "") {
				return fmt.Errorf("reset action for phase %s does not name the test to reset; refusing a producer bug", action.Phase)
			}
			if action.Kind == ActionLaunch {
				if action.TestScriptName == "" || action.TestWorkflowName == "" {
					return fmt.Errorf("launch action for phase %s does not name the test to dispatch; a launch is exactly one script/workflow", action.Phase)
				}
				if action.Phase == "" {
					return fmt.Errorf("launch action of %s/%s names no phase; refusing a producer bug", action.TestScriptName, action.TestWorkflowName)
				}
				if len(action.RunTags) == 0 {
					return fmt.Errorf("launch action for phase %s carries no run tags; an untagged run is attributable to nothing", action.Phase)
				}
				if action.MinLaunchable < 1 || action.MinLaunchable > len(action.Nodes) {
					return fmt.Errorf("launch action for phase %s carries launch floor %d outside 1..%d; refusing a producer bug", action.Phase, action.MinLaunchable, len(action.Nodes))
				}
			}
			if action.Kind == ActionRecord {
				// the store re-validates at write time; checking here keeps a
				// vocabulary bug from surfacing only at the first flush, after
				// effects already ran
				if !action.TransitionType.Valid() {
					return fmt.Errorf("record action for phase %s carries invalid transition %q; refusing a producer bug", action.Phase, action.TransitionType)
				}
				if !action.PhaseStatus.Valid() {
					return fmt.Errorf("record action for phase %s carries invalid phase status %q; refusing a producer bug", action.Phase, action.PhaseStatus)
				}
				if !action.ReasonCode.Valid() {
					return fmt.Errorf("record action for phase %s carries invalid reason code %q; refusing a producer bug", action.Phase, action.ReasonCode)
				}
			}
		default:
			return fmt.Errorf("unknown planned action kind %q", action.Kind)
		}
	}
	return nil
}

// isEffect is a denylist of the record kinds, so a kind added later counts as
// an effect: a wrong guess costs one extra fresh read
func isEffect(kind ActionKind) bool {
	return kind != ActionRecord && kind != ActionResetPhaseTest
}

// moveGroups is the one move path, so the effect mark has one writer
func (e *executor) moveGroups(ctx workflow.Context, requests []moveRequest) []moveResult {
	e.effected = true
	return moveGroups(ctx, e.deps.Placement, requests)
}

// launchAll is the one batch launch path, so the effect mark has one writer.
// It books each action's report to the batch owners names for it. An answer
// that cannot be paired with its requests may still have started any of them,
// so each reads unknown
func (e *executor) launchAll(ctx workflow.Context, scope pipeline.ResolvedScope, actions []PlannedAction, owners []int, reports []*runReport, errs []error) {
	e.effected = true
	requests := make([]LaunchRequest, len(actions))
	for i, action := range actions {
		requests[i] = launchRequestOf(action)
	}
	answers := e.deps.ScreenTest.LaunchAll(ctx, scope, requests, actions[0].StaggerSeconds)
	launches := make([]launchReport, len(actions))
	for i, action := range actions {
		launches[i].Action = action
		switch {
		case len(answers) != len(actions):
			launches[i].Outcome = unknownOutcome(hostnamesOf(action.Nodes), fmt.Sprintf("launch call answered %d results for %d requests", len(answers), len(actions)))
		case answers[i].Err != nil:
			launches[i].Failure = launchFailure(action, answers[i].Err)
		default:
			launches[i].Outcome = answers[i].Outcome
		}
	}
	bookLaunches(launches, owners, reports, errs)
}

// bookLaunches books each launch to its own batch: a start performed, a
// refusal skipped, and an error or a start that may have happened failed. A
// batch's error stays plain, so its failure names every failed launch's nodes
func bookLaunches(launches []launchReport, owners []int, reports []*runReport, errs []error) {
	failed := make([]int, len(reports))
	for k, launch := range launches {
		report := reports[owners[k]]
		report.Launches = append(report.Launches, launch)
		switch {
		case launch.Failure != nil:
			report.Failed = append(report.Failed, actionFailure{action: launch.Action, cause: launch.Failure})
			failed[owners[k]]++
		case launch.Outcome.Unknown:
			cause := launchFailure(launch.Action, fmt.Errorf("outcome unknown: %s", launch.Outcome.Reason))
			report.Failed = append(report.Failed, actionFailure{action: launch.Action, cause: cause})
			failed[owners[k]]++
		case launch.Outcome.IsRefused:
			report.Skipped = append(report.Skipped, launch.Action)
		default:
			report.Performed = append(report.Performed, launch.Action)
		}
	}
	for i, n := range failed {
		if n > 0 {
			errs[i] = fmt.Errorf("%d launches failed or may have started", n)
		}
	}
}

// unknownOutcome names every requested node as launched, since any of them
// may be under test
func unknownOutcome(hostnames []string, reason string) LaunchOutcome {
	return LaunchOutcome{Unknown: true, Launched: hostnames, Reason: reason}
}

func launchRequestOf(action PlannedAction) LaunchRequest {
	return LaunchRequest{
		Nodes:            action.Nodes,
		TestScriptName:   action.TestScriptName,
		TestWorkflowName: action.TestWorkflowName,
		Invocations:      action.Invocations,
		FrameworkConfig:  action.FrameworkConfig,
		FrameworkName:    action.FrameworkName,
		Phase:            action.Phase,
		Group:            action.Group,
		RunTags:          action.RunTags,
		MinLaunchable:    action.MinLaunchable,
	}
}

func launchFailure(action PlannedAction, err error) error {
	return fmt.Errorf("launch %s (%s/%s) for group %s: %w", action.Phase, action.TestScriptName, action.TestWorkflowName, action.Group, err)
}

func (e *executor) takeEffected() bool {
	effected := e.effected
	e.effected = false
	return effected
}

type executor struct {
	deps Deps
	// effected is set once an effect was attempted, failed or not, and cleared
	// by the next population read; records leave the world as the last read saw it
	effected bool
}

// Change IDs for workflow.GetVersion
const (
	// a launch unit left waiting with no partner on its way raises
	// no_launch_partner, a send a tick recorded before it never made
	noLaunchPartnerChangeID = "touchless_no_launch_partner"
)

// changeVersion takes the new behavior under a nil ctx, which engine unit
// tests use to run workflow code without a workflow
func changeVersion(ctx workflow.Context, changeID string) workflow.Version {
	if ctx == nil {
		return 1
	}
	return workflow.GetVersion(ctx, changeID, workflow.DefaultVersion, 1)
}

func newExecutor(deps Deps) *executor {
	return &executor{deps: deps}
}

// run performs each action in planner list order. Order encodes
// dependencies, which is why a failure stops the batch: executing past it
// would run a plan nobody made. The report is meaningful alongside a
// returned error — it says what already happened. Launches never come here:
// the phase sends them in one call through launchAll
func (e *executor) run(ctx workflow.Context, scope pipeline.ResolvedScope, pipelineRunID int64, actions []PlannedAction) (*runReport, error) {
	report := &runReport{Performed: make([]PlannedAction, 0, len(actions))}
	// the whole batch validates before any effect: executing the well-formed
	// prefix of a corrupt plan would run a plan nobody made. The executor
	// validates its own input even when the engine already pre-flighted it —
	// world mutations are never performed on trust in the caller
	if err := validatePlan(actions); err != nil {
		report.Skipped = slices.Clone(actions)
		return report, err
	}

	// records batch into one write per flush rather than one per row, so a
	// cohort-sized tick does not multiply recorder round-trips
	pending := make([]PlannedAction, 0, len(actions))
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := e.deps.Recorder.RecordTransitions(ctx, pipelineRunID, slices.Clone(pending)); err != nil {
			err = fmt.Errorf("record %d transitions: %w", len(pending), err)
			report.failRecords(pending, err)
			return err
		}
		report.Performed = append(report.Performed, pending...)
		pending = pending[:0]
		return nil
	}

	for i, action := range actions {
		if action.Kind == ActionRecord {
			pending = append(pending, action)
			continue
		}

		// a record planned before an effect is an observation that must land
		// even if the effect then fails; one planned after is a receipt that
		// must not land unless it succeeded. Flushing before each effect keeps
		// both truthful
		if err := flush(); err != nil {
			report.Skipped = append(report.Skipped, actions[i:]...)
			return report, err
		}

		hostnames := hostnamesOf(action.Nodes)
		var effectErr error
		if isEffect(action.Kind) {
			e.effected = true
		}
		switch action.Kind {
		case ActionQuiesce:
			outcome, err := e.deps.Placement.QuiesceNodes(ctx, hostnames, action.Reason)
			if err != nil {
				effectErr = fmt.Errorf("quiesce %d nodes for phase %s: %w", len(hostnames), action.Phase, err)
			} else if rejected := rejectionFor("quiesce", outcome); rejected != nil {
				effectErr = rejected
			}
		case ActionResume:
			outcome, err := e.deps.Placement.ResumeNodes(ctx, hostnames)
			if err != nil {
				effectErr = fmt.Errorf("resume %d nodes for phase %s: %w", len(hostnames), action.Phase, err)
			} else if rejected := rejectionFor("resume", outcome); rejected != nil {
				effectErr = rejected
			}
		case ActionMove:
			request := moveRequest{Hostnames: hostnames, ToRole: action.ToRole, Reason: action.Reason}
			effectErr = moveEffectError(request, e.moveGroups(ctx, []moveRequest{request})[0])
		case ActionResetPhaseTest:
			if err := e.deps.ScreenTest.ResetPhaseTest(ctx, scope, ResetPhaseTestRequest{
				Phase: action.Phase, Test: action.ResetTest, Nodes: action.Nodes,
				DomainName: action.DomainName, RackName: action.RackName,
			}); err != nil {
				// worded as when a reset could carry several tests, so action-failed text stays stable
				effectErr = fmt.Errorf("reset 1 test(s) for phase %s: %w", action.Phase, err)
			}
		default:
			// a launch, or a kind validatePlan let through; the kind contract
			// says executors fail closed on their own, never on trust that
			// validation and execution grew together. The refused action was
			// never attempted, so it is skipped with its successors
			report.Skipped = append(report.Skipped, actions[i:]...)
			return report, fmt.Errorf("no execution for planned action kind %q; refusing to skip a world mutation", action.Kind)
		}
		if effectErr != nil {
			failure := &actionFailure{action: action, cause: effectErr}
			report.Failed = append(report.Failed, *failure)
			report.Skipped = append(report.Skipped, actions[i+1:]...)
			return report, failure
		}
		report.Performed = append(report.Performed, action)
	}

	// nothing follows the final flush, so a failure here skips nothing
	if err := flush(); err != nil {
		return report, err
	}
	return report, nil
}

// cohortFacts is one phase's raw discovery reads
type cohortFacts struct {
	hostnames       []string
	idByHostname    map[string]string
	classifications []NodeClassification
	lockHolders     map[string]lockHolder
	bcmUnavailable  map[string]string
	// owedHere names the registered nodes whose walk owes this phase, the
	// one phase a data key about them is raised at
	owedHere map[string]bool
}
