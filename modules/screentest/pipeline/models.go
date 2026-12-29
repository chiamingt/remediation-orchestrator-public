// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// PipelineRun is the model for a pipeline run
// This maps to screentest_pipeline_runs in the database
// ScriptWorkflowRunID is a foreign key to script_workflow_runs.id
// Temporal Run ID and other workflow metadata can be extracted from the script_workflow_run_id table
// A pipeline run row should not be updated, it only shows the existence of a pipeline run, not the state of the pipeline run
type PipelineRun struct {
	ID                  int64     `db:"id" json:"id"`
	TenantUUID          uuid.UUID `db:"tenant_uuid" json:"tenant_uuid"`
	ScriptWorkflowRunID int64     `db:"script_workflow_run_id" json:"script_workflow_run_id"`
	ScriptName          string    `db:"script_name" json:"script_name"`
	EntrypointName      string    `db:"entrypoint_name" json:"entrypoint_name"`
	CreatedAt           time.Time `db:"created_at" json:"created_at"`
}

// PipelineEligibleNodesFilter is one append-only audit row for a pipeline's
// eligible-node selection. The latest row for a tenant and pipeline scope is
// the active filter used by future pipeline runs.
type PipelineEligibleNodesFilter struct {
	ID             int64     `db:"id" json:"id"`
	TenantUUID     uuid.UUID `db:"tenant_uuid" json:"tenant_uuid"`
	ScriptName     string    `db:"script_name" json:"script_name"`
	EntrypointName string    `db:"entrypoint_name" json:"entrypoint_name"`
	NodeIDFilter   string    `db:"node_id_filter" json:"node_id_filter"`
	Reason         string    `db:"reason" json:"reason"`
	CreatedBy      string    `db:"created_by" json:"created_by"`
	CreatedAt      time.Time `db:"created_at" json:"created_at"`
	UpdatedAt      time.Time `db:"updated_at" json:"updated_at"`
}

const (
	// PipelineEligibleNodesFilterNoMatch is the persisted value for a user-cleared
	// filter. It intentionally does not use the empty string because Slurm treats
	// an empty node filter as "match everything."
	PipelineEligibleNodesFilterNoMatch = "__no_e2e_eligible_nodes__"
	// PipelineEligibleNodesFilterAllObserved is the persisted value for explicit
	// all-node screening; pipeline runtimes translate it at their provider boundary.
	PipelineEligibleNodesFilterAllObserved = "*"
)

// Pipeline notification lifecycle statuses shown in the message header. One
// home for the vocabulary because two packages speak it: the notifier raises
// and clears with it, and the renderer branches on it. A clear travels the
// same path as a raise with the resolved status, so a condition's lifecycle
// is one key's history rather than two message kinds
const (
	NotificationStatusNeedsAction = "NEEDS_ACTION"
	NotificationStatusResolved    = "RESOLVED"
)

// PipelineDomainThresholdOverride is one approval to launch a domain with a
// lower phase minimum than environment config would normally require. Overrides
// are scoped to a registered screentest pipeline and a single domain/phase.
// Active rows have both used_at and invalidated_at unset.
type PipelineDomainThresholdOverride struct {
	ID             int64     `db:"id" json:"id"`
	TenantUUID     uuid.UUID `db:"tenant_uuid" json:"tenant_uuid"`
	ScriptName     string    `db:"script_name" json:"script_name"`
	EntrypointName string    `db:"entrypoint_name" json:"entrypoint_name"`
	DomainName     string    `db:"domain_name" json:"domain_name"`
	Phase          PhaseType `db:"phase" json:"phase"`
	MinNodes       int       `db:"min_nodes" json:"min_nodes"`
	OverrideReason string    `db:"override_reason" json:"override_reason"`
	CreatedBy      string    `db:"created_by" json:"created_by"`
	CreatedAt      time.Time `db:"created_at" json:"created_at"`
	// UsedAt means the pipeline consumed the approval to launch a phase.
	// InvalidatedAt means the approval expired without being used, such as
	// after reset, supersession, or a changed viable cohort.
	UsedAt            *time.Time `db:"used_at" json:"used_at,omitempty"`
	InvalidatedAt     *time.Time `db:"invalidated_at" json:"invalidated_at,omitempty"`
	InvalidatedReason string     `db:"invalidated_reason" json:"invalidated_reason"`
	UpdatedAt         time.Time  `db:"updated_at" json:"updated_at"`
	// ScopeLevel is derived from the phase's scope level in the registered spec
	// (SpecPhase.ScopeLevel in pipeline_registry.go) at write time, never caller-supplied.
	ScopeLevel ScopeLevel `db:"scope_level" json:"scope_level"`
	// Dangling is computed at read time, not persisted: true when the stored phase or
	// scope_level no longer matches the registry -- surfaced, never silently matched or
	// deleted.
	Dangling bool `db:"-" json:"dangling"`
}

// Active reports whether this approval is still eligible for pipeline consumption.
func (o PipelineDomainThresholdOverride) Active() bool {
	return o.UsedAt == nil && o.InvalidatedAt == nil
}

// NodeTransitionType is the type of node transition
// This maps to screentest_pipeline_node_transition_type in the database
type NodeTransitionType string

const (
	NodeTransitionExcluded                    NodeTransitionType = "EXCLUDED"
	NodeTransitionRoutedToBreakfix            NodeTransitionType = "ROUTED_TO_BREAKFIX"
	NodeTransitionRoutedToUnhealthy           NodeTransitionType = "ROUTED_TO_UNHEALTHY"
	NodeTransitionMovedToNextPhaseReservation NodeTransitionType = "MOVED_TO_NEXT_PHASE_RESERVATION"
	NodeTransitionMovedToHealthy              NodeTransitionType = "MOVED_TO_HEALTHY"
	NodeTransitionPhaseStarted                NodeTransitionType = "PHASE_STARTED"
	NodeTransitionPhasePassed                 NodeTransitionType = "PHASE_PASSED"
	NodeTransitionPhaseFailed                 NodeTransitionType = "PHASE_FAILED"
	NodeTransitionPhaseErrored                NodeTransitionType = "PHASE_ERRORED"
	NodeTransitionPhaseSkipped                NodeTransitionType = "PHASE_SKIPPED"
	NodeTransitionPhaseCanceled               NodeTransitionType = "PHASE_CANCELED"
	// NodeTransitionReset is written by a reset, never by a pipeline run. Its
	// pipeline_run_id is NULL and it carries its own scope
	NodeTransitionReset NodeTransitionType = "RESET"
)

// NodeTransitionTypes is the full transition vocabulary; Valid ranges it, so
// a new constant joins here and every totality check downstream sees it
var NodeTransitionTypes = []NodeTransitionType{
	NodeTransitionExcluded,
	NodeTransitionRoutedToBreakfix,
	NodeTransitionRoutedToUnhealthy,
	NodeTransitionMovedToNextPhaseReservation,
	NodeTransitionMovedToHealthy,
	NodeTransitionPhaseStarted,
	NodeTransitionPhasePassed,
	NodeTransitionPhaseFailed,
	NodeTransitionPhaseErrored,
	NodeTransitionPhaseSkipped,
	NodeTransitionPhaseCanceled,
	NodeTransitionReset,
}

func (t NodeTransitionType) Valid() bool {
	return slices.Contains(NodeTransitionTypes, t)
}

// PhaseType identifies a stage in a pipeline's phase sequence (e.g. SNST, MNST).
// It is stored as text and validated against the phases of the pipeline's
// registered spec rather than a closed database enum, so new phases can be
// added without a schema migration.
type PhaseType string

const (
	PhaseNone PhaseType = "NONE"
	PhaseSNST PhaseType = "SNST"
	PhaseMNST PhaseType = "MNST"
	PhaseMRST PhaseType = "MRST"
	PhaseWLST PhaseType = "WLST"
	// PhaseFastInDomain and PhaseFastCrossDomain are the fast suites. They are
	// separate constants rather than aliases of MNST and MRST so the operator
	// surfaces can name what actually ran
	PhaseFastInDomain    PhaseType = "FAST_IN_DOMAIN"
	PhaseFastCrossDomain PhaseType = "FAST_CROSS_DOMAIN"
	PhaseFastInRack      PhaseType = "FAST_IN_RACK"
)

// Valid reports whether p is a well-formed phase token -- non-empty, uppercase
// alphanumerics and underscores. It does not report whether the phase is valid for
// any particular pipeline: the vocabulary is open, so that question can only be
// answered with a scope in hand, against the phases of its registered spec
func (p PhaseType) Valid() bool {
	if p == "" {
		return false
	}
	for _, r := range string(p) {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}

// NormalizePhaseToken canonicalizes a phase name arriving from outside Go -- a
// Starlark argument, a query parameter, a stored row. It deliberately does not
// consult the registry (normalized at the boundary, validated in the store once
// scope is known).
func NormalizePhaseToken(raw string) PhaseType {
	return PhaseType(strings.ToUpper(strings.TrimSpace(raw)))
}

// ScopeLevel is the unit a phase groups nodes by. It determines the scope level a
// threshold override is filed at, and the level a rollup reports.
type ScopeLevel string

const (
	ScopeLevelRack   ScopeLevel = "rack"
	ScopeLevelDomain ScopeLevel = "domain"
)

// ReasonCodeType is the type of reason code
// This maps to screentest_pipeline_reason_code_type in the database
type ReasonCodeType string

const (
	ReasonCodeNone               ReasonCodeType = "NONE"
	ReasonCodeSlurmUnhealthy     ReasonCodeType = "SLURM_UNHEALTHY"
	ReasonCodeNodeLocked         ReasonCodeType = "NODE_LOCKED"
	ReasonCodeNodeNotEligible    ReasonCodeType = "NODE_NOT_ELIGIBLE"
	ReasonCodeFailureCapExceeded ReasonCodeType = "FAILURE_CAP_EXCEEDED"
)

func (r ReasonCodeType) Valid() bool {
	switch r {
	case ReasonCodeNone,
		ReasonCodeSlurmUnhealthy,
		ReasonCodeNodeLocked,
		ReasonCodeNodeNotEligible,
		ReasonCodeFailureCapExceeded:
		return true
	}
	return false
}

// NodeTransition is the model for a node transition
// This maps to screentest_pipeline_node_transitions in the database
// Rows are inserted when a node transition occurs in a pipeline run
type NodeTransition struct {
	ID                        int64              `db:"id" json:"id"`
	TenantUUID                uuid.UUID          `db:"tenant_uuid" json:"tenant_uuid"`
	PipelineRunID             *int64             `db:"pipeline_run_id" json:"pipeline_run_id,omitempty"`
	ScriptName                string             `db:"script_name" json:"script_name"`
	EntrypointName            string             `db:"entrypoint_name" json:"entrypoint_name"`
	DatacenterNodeID          string             `db:"datacenter_node_id" json:"datacenter_node_id"`
	Hostname                  *string            `db:"hostname" json:"hostname,omitempty"`
	DomainName                *string            `db:"domain_name" json:"domain_name,omitempty"`
	RackName                  *string            `db:"rack_name" json:"rack_name,omitempty"`
	TransitionType            NodeTransitionType `db:"transition_type" json:"transition_type"`
	FromReservation           *string            `db:"from_reservation" json:"from_reservation,omitempty"`
	ToReservation             *string            `db:"to_reservation" json:"to_reservation,omitempty"`
	Phase                     PhaseType          `db:"phase" json:"phase"`
	TestWorkflowName          *string            `db:"test_workflow_name" json:"test_workflow_name,omitempty"`
	ScreentestOrchestrationID *string            `db:"screentest_orchestration_id" json:"screentest_orchestration_id,omitempty"`
	ReasonCode                ReasonCodeType     `db:"reason_code" json:"reason_code"`
	Reason                    *string            `db:"reason" json:"reason,omitempty"`
	// CreatedBy attributes the transition to a human actor for manual commands (e.g. RESET).
	// NULL for automated pipeline transitions, which have no human author.
	CreatedBy *string   `db:"created_by" json:"created_by,omitempty"`
	CreatedAt time.Time `db:"created_at" json:"created_at"`
}

// LaunchMode is how a planned launch treats a partially launchable cohort:
// before a test starts, its can_launch gate checks every requested node
// (node locks and the like) and may accept only some of them. The mode is
// spec vocabulary — the planner resolves it into the launch floor dispatch
// actually enforces. Pipeline vocabulary: a manually launched run never
// meets the concept, so it lives with the pipeline's other semantics
type LaunchMode string

const (
	// LaunchModeAllOrNothing demands the whole cohort: it resolves to a
	// floor of the full planned set
	LaunchModeAllOrNothing LaunchMode = "all_or_nothing"
	// LaunchModeAvailable tolerates a subset down to the group's effective
	// quorum: it resolves to that quorum as the floor
	LaunchModeAvailable LaunchMode = "available"
)

// Valid reports whether m is a known launch mode
func (m LaunchMode) Valid() bool {
	switch m {
	case LaunchModeAllOrNothing, LaunchModeAvailable:
		return true
	}
	return false
}

// PhaseStatusType is the type of phase status
// This maps to screentest_pipeline_phase_status_type in the database
type PhaseStatusType string

const (
	PhaseStatusNone       PhaseStatusType = "NONE"
	PhaseStatusDiscovered PhaseStatusType = "DISCOVERED"
	PhaseStatusPassed     PhaseStatusType = "PASSED"
	PhaseStatusFailed     PhaseStatusType = "FAILED"
	PhaseStatusErrored    PhaseStatusType = "ERRORED"
	PhaseStatusSkipped    PhaseStatusType = "SKIPPED"
	PhaseStatusCanceled   PhaseStatusType = "CANCELED"
	PhaseStatusInProgress PhaseStatusType = "IN_PROGRESS"
)

func (s PhaseStatusType) Valid() bool {
	switch s {
	case PhaseStatusNone,
		PhaseStatusDiscovered,
		PhaseStatusPassed,
		PhaseStatusFailed,
		PhaseStatusErrored,
		PhaseStatusSkipped,
		PhaseStatusCanceled,
		PhaseStatusInProgress:
		return true
	}
	return false
}

// NodeState is the model for a node state
// This maps to screentest_pipeline_node_state in the database
// Rows are updated when a node state changes in a pipeline run
type NodeState struct {
	DatacenterNodeID                 string          `db:"datacenter_node_id" json:"datacenter_node_id"`
	TenantUUID                       uuid.UUID       `db:"tenant_uuid" json:"tenant_uuid"`
	ScriptName                       string          `db:"script_name" json:"script_name"`
	EntrypointName                   string          `db:"entrypoint_name" json:"entrypoint_name"`
	Hostname                         *string         `db:"hostname" json:"hostname,omitempty"`
	DomainName                       *string         `db:"domain_name" json:"domain_name,omitempty"`
	RackName                         *string         `db:"rack_name" json:"rack_name,omitempty"`
	CurrentPhase                     PhaseType       `db:"current_phase" json:"current_phase"`
	CurrentPhaseStatus               PhaseStatusType `db:"current_phase_status" json:"current_phase_status"`
	CurrentTestWorkflowName          *string         `db:"current_test_workflow_name" json:"current_test_workflow_name,omitempty"`
	CurrentScreentestOrchestrationID *string         `db:"current_screentest_orchestration_id" json:"current_screentest_orchestration_id,omitempty"`
	NextStep                         PhaseType       `db:"next_step" json:"next_step"`
	LastTransitionID                 *int64          `db:"last_transition_id" json:"last_transition_id,omitempty"`
	LastTransitionAt                 time.Time       `db:"last_transition_at" json:"last_transition_at"`
	UpdatedAt                        time.Time       `db:"updated_at" json:"updated_at"`
}

// GetPipelineTestStatusesArgs asks for one test's latest per-node statuses,
// read for a registered pipeline scope. Tags select runs carrying any of
// them, and PhaseName selects an exact phase when supplied. Lookback zero means no
// age bound, and ApplyResets applies the scope's reset epochs.
type GetPipelineTestStatusesArgs struct {
	ScriptName        string
	WorkflowName      string
	DatacenterNodeIDs []string
	Tags              []string
	PhaseName         string `json:",omitempty"`
	Scope             PipelineScope
	Lookback          time.Duration
	ApplyResets       bool
}

// GetPipelineRunParticipantsArgs selects a test's participating nodes with
// the same tag constraints as the compact status read, so nomination cannot
// pull nodes into a suite from another suite's runs.
type GetPipelineRunParticipantsArgs struct {
	ScriptName   string
	WorkflowName string
	Tags         []string
	PhaseName    string `json:",omitempty"`
	Scope        PipelineScope
}

// PipelineTestStatus is one node's latest recorded status for one test.
// NumberOfRuns counts every attempt; EventType and OccurredAt are only the
// newest — OccurredAt is what the on_return fold compares a breakfix-exit
// attestation against, so a credit never rewrites this row
type PipelineTestStatus struct {
	DatacenterNodeID string
	EventType        string
	OccurredAt       time.Time
	NumberOfRuns     int
	// NumberOfRunsByEventType counts attempts inside NumberOfRuns per event
	// type, from the same per-node aggregate
	NumberOfRunsByEventType map[string]int
}

// GetPipelineTestStatusesResult lists statuses in request order; an id with
// no recorded history is absent
type GetPipelineTestStatusesResult struct {
	Statuses []PipelineTestStatus
}

// RaisedPipelineNotification is one currently raised (not yet cleared) keyed
// pipeline notification, read back so a tick can judge which of its raises
// still name something live. The key's format is the raiser's own; readers
// re-derive their vocabulary from it rather than this package guessing
type RaisedPipelineNotification struct {
	NotificationKey string
	Phase           string
	// Hostnames are the nodes the raise last named, so a producer can extend
	// its own standing notice instead of replacing it
	Hostnames []string
}

// PipelineNotification is one keyed condition of a batched send: the same
// fields the single send takes, so a condition renders alike on either path
type PipelineNotification struct {
	Phase           string
	Condition       string
	Group           string
	Hostnames       []string
	Status          string
	Reason          string
	Action          string
	NotificationKey string
	DomainName      string
}

// PipelineNodeLock names the run holding a node's screen-test lock
type PipelineNodeLock struct {
	Hostname   string
	WorkflowID string
	RunID      string
}
