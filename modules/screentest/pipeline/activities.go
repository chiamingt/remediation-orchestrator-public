// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
)

// NodeIDResolver maps hostnames to datacenter node IDs. The screentest module injects the same
// resolver its history writes use, so batch transitions and history rows attribute a hostname to
// the same registry node. Hostnames the resolver cannot place are absent from the map.
type NodeIDResolver func(ctx context.Context, hostnames []string) (map[string]string, error)

type Activities struct {
	pool           *pgxpool.Pool
	store          store.Store
	resolveNodeIDs NodeIDResolver
}

func NewActivities(pool *pgxpool.Pool, mainStore store.Store, resolveNodeIDs NodeIDResolver) *Activities {
	return &Activities{pool: pool, store: mainStore, resolveNodeIDs: resolveNodeIDs}
}

// resolveResetCreatedBy attributes a reset to whoever actually triggered it. A propagated identity
// always wins, so args.CreatedBy cannot name a different actor in the audit trail. Callers without
// one use args.CreatedBy; the Starlark binding derives it from the workflow rather than letting a
// script supply it. The store rejects a reset with neither.
func resolveResetCreatedBy(ctx context.Context, argCreatedBy string) string {
	if id := identity.FromContext(ctx); id.Valid() {
		return id.ActorID
	}
	return argCreatedBy
}

type ResetPipelineDomainResult struct{}

// ResetPipelineDomain wraps the store-level domain reset.
func (a *Activities) ResetPipelineDomain(ctx context.Context, args ResetPipelineDomainArgs) (*ResetPipelineDomainResult, error) {
	createdBy := resolveResetCreatedBy(ctx, args.CreatedBy)
	if err := ResetPipelineDomain(ctx, a.pool, createdBy, args); err != nil {
		if errors.Is(err, ErrResetValidation) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	return &ResetPipelineDomainResult{}, nil
}

// ResetPipelineTestsResult reports which nodes the reset moved back to IN_PROGRESS. Nodes
// that were already re-running are absent: they were reset like the rest, they just needed no
// projection change.
type ResetPipelineTestsResult struct {
	FlippedDatacenterNodeIDs []string
}

// ResetPipelineTests wraps the store-level test reset
func (a *Activities) ResetPipelineTests(ctx context.Context, args ResetPipelineTestsArgs) (*ResetPipelineTestsResult, error) {
	createdBy := resolveResetCreatedBy(ctx, args.CreatedBy)
	flipped, err := ResetPipelineTests(ctx, a.pool, createdBy, args)
	if err != nil {
		if errors.Is(err, ErrResetValidation) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	return &ResetPipelineTestsResult{FlippedDatacenterNodeIDs: flipped}, nil
}

// ApplyNodeTransitionArgs carries the caller-supplied transition fact and the resulting
// node_state projection. Both come from Starlark — derivation lives there now
type ApplyNodeTransitionArgs struct {
	Transition NodeTransitionArgs
	State      NodeStateArgs
}

// ApplyNodeTransitionResult returns the persisted transition row and post-state projection
type ApplyNodeTransitionResult struct {
	Transition *NodeTransition
	State      *NodeState
}

// ApplyNodeTransition records a transition and upserts the node_state projection in one tx
func (a *Activities) ApplyNodeTransition(ctx context.Context, args ApplyNodeTransitionArgs) (*ApplyNodeTransitionResult, error) {
	transition, state, err := ApplyNodeTransition(ctx, a.pool, args.Transition, args.State)
	if err != nil {
		// A genuinely missing pipeline_run_id or a malformed (blank) pipeline scope
		// are caller/data mistakes retrying can't fix.
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, ErrPipelineScopeRequired) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "InvalidArgument", err)
		}
		return nil, err
	}
	return &ApplyNodeTransitionResult{Transition: transition, State: state}, nil
}

// BatchNodeTransitionNode identifies one node in a batch: the hostname resolves the datacenter
// node ID, and the domain name is the observed display label stamped on both rows.
type BatchNodeTransitionNode struct {
	Hostname   string
	DomainName *string
	RackName   *string
}

// BatchApplyNodeTransitionArgs carries the transition and state ONCE for the whole batch plus a
// thin per-node list, because the recorders emit identical facts for every node in a cohort and
// repeating them per node is what breaks Temporal's payload budget at large cohorts. The header's
// per-node identity fields (DatacenterNodeID, Hostname, DomainName, RackName) are ignored: identity comes
// from Nodes, and the datacenter node ID from the injected resolver.
type BatchApplyNodeTransitionArgs struct {
	Transition NodeTransitionArgs
	State      NodeStateArgs
	Nodes      []BatchNodeTransitionNode
}

// UnwrittenNodes names a record's nodes that did not land: skipped ones had no registry row,
// failed ones had a write error. The rest of the record landed
type UnwrittenNodes struct {
	SkippedHostnames []string
	FailedNodes      []string
}

// BatchApplyNodeTransitionResult returns the rows that were persisted and the nodes that were
// not. A returned error means nothing was written
type BatchApplyNodeTransitionResult struct {
	Transitions []*NodeTransition
	States      []*NodeState
	UnwrittenNodes
}

// ApplyTransitionRecordsArgs carries several records applied in list order, because a later
// record can be the move that an earlier record's pass justifies. Every record must name the same
// pipeline run
type ApplyTransitionRecordsArgs struct {
	Records []BatchApplyNodeTransitionArgs
}

// ApplyTransitionRecordsResult holds each record's unwritten nodes at the record's position,
// so a skipped or failed hostname is attributable to its record; the rows are left out so
// history does not store them
type ApplyTransitionRecordsResult struct {
	Records []UnwrittenNodes
}

// BatchApplyNodeTransition applies one record and returns the rows it wrote
func (a *Activities) BatchApplyNodeTransition(ctx context.Context, args BatchApplyNodeTransitionArgs) (*BatchApplyNodeTransitionResult, error) {
	results, err := a.applyRecords(ctx, ApplyTransitionRecordsArgs{Records: []BatchApplyNodeTransitionArgs{args}})
	if err != nil {
		return nil, err
	}
	return &results[0], nil
}

// ApplyTransitionRecords writes each record's transition and state for its nodes, in record
// order, one transaction per node. Unresolvable hostnames are skipped, and a node whose earlier
// entry failed is not written by its later ones. Malformed input is rejected as non-retryable
func (a *Activities) ApplyTransitionRecords(ctx context.Context, args ApplyTransitionRecordsArgs) (*ApplyTransitionRecordsResult, error) {
	results, err := a.applyRecords(ctx, args)
	if err != nil {
		return nil, err
	}
	unwritten := make([]UnwrittenNodes, len(results))
	for i, result := range results {
		unwritten[i] = result.UnwrittenNodes
	}
	return &ApplyTransitionRecordsResult{Records: unwritten}, nil
}

// applyRecords is the write both batch activities share; only the singular one keeps the rows
func (a *Activities) applyRecords(ctx context.Context, args ApplyTransitionRecordsArgs) ([]BatchApplyNodeTransitionResult, error) {
	results := make([]BatchApplyNodeTransitionResult, len(args.Records))
	firstWithNodes := -1
	for i, record := range args.Records {
		if len(record.Nodes) > 0 {
			firstWithNodes = i
			break
		}
	}
	if firstWithNodes < 0 {
		return results, nil
	}
	// Direct calls from tests run outside an activity, where activity.GetLogger panics.
	var logger log.Logger
	if activity.IsActivity(ctx) {
		logger = activity.GetLogger(ctx)
	}

	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("batch apply node transition: %v", err), "InvalidArgument", err)
	}
	pipelineRunID := args.Records[firstWithNodes].Transition.PipelineRunID
	// Resolved up front (before the hostname-resolution work below) so garbage enum
	// fields are rejected without spending effort on it.
	scope, err := resolvePipelineScope(ctx, a.pool, tenantUUID, pipelineRunID)
	if err != nil {
		// Only "run genuinely doesn't exist" is a caller mistake retrying can't fix.
		// Any other DB error resolving scope (connection blip, timeout, etc.) should
		// retry like the rest of this activity's transient-error handling does.
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("batch apply node transition: %v", err), "InvalidArgument", err)
		}
		return nil, fmt.Errorf("batch apply node transition: %w", err)
	}
	// A blank scope can only come from a malformed screentest_pipeline_runs row --
	// never a legitimate pipeline -- so it must be rejected explicitly.
	if err = scope.Validate(); err != nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("batch apply node transition: %v", err), "InvalidArgument", err)
	}
	var hostnames []string
	seenAcross := map[string]struct{}{}
	for r, record := range args.Records {
		if len(record.Nodes) == 0 {
			continue
		}
		if record.Transition.PipelineRunID != pipelineRunID {
			runErr := fmt.Errorf("batch apply node transition: record %d names pipeline run %d, want %d like the records before it",
				r, record.Transition.PipelineRunID, pipelineRunID)
			return nil, temporal.NewNonRetryableApplicationError(runErr.Error(), "InvalidArgument", runErr)
		}
		if err = validateTransitionAndStateFields(record.Transition, record.State); err != nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("batch apply node transition: %v", err), "InvalidArgument", err)
		}
		seen := make(map[string]struct{}, len(record.Nodes))
		for i, node := range record.Nodes {
			if node.Hostname == "" {
				missingHostnameErr := fmt.Errorf("batch apply node transition: node %d is missing its hostname (used to resolve the datacenter node ID)", i)
				return nil, temporal.NewNonRetryableApplicationError(missingHostnameErr.Error(), "InvalidArgument", missingHostnameErr)
			}
			// a node twice in one record writes one projection twice with the later silently
			// winning; across records each is a different fact
			if _, duplicate := seen[node.Hostname]; duplicate {
				dupHostnameErr := fmt.Errorf("batch apply node transition: hostname %s appears more than once", node.Hostname)
				return nil, temporal.NewNonRetryableApplicationError(dupHostnameErr.Error(), "InvalidArgument", dupHostnameErr)
			}
			seen[node.Hostname] = struct{}{}
			if _, resolvedAlready := seenAcross[node.Hostname]; !resolvedAlready {
				seenAcross[node.Hostname] = struct{}{}
				hostnames = append(hostnames, node.Hostname)
			}
		}
	}

	resolved, err := a.resolveNodeIDs(ctx, hostnames)
	if err != nil {
		return nil, fmt.Errorf("batch apply node transition: failed to resolve %d hostname(s): %w", len(hostnames), err)
	}

	var batch []ApplyNodeTransitionArgs
	var batchRecord []int
	var batchHostname []string
	for r, record := range args.Records {
		if len(record.Nodes) == 0 {
			continue
		}
		results[r].SkippedHostnames = []string{}
		for i := range record.Nodes {
			node := record.Nodes[i]
			datacenterNodeID, ok := resolved[node.Hostname]
			if !ok || datacenterNodeID == "" {
				if logger != nil {
					logger.Warn("apply node transition skipped: hostname has no datacenter node ID",
						"hostname", node.Hostname,
					)
				}
				results[r].SkippedHostnames = append(results[r].SkippedHostnames, node.Hostname)
				continue
			}
			item := ApplyNodeTransitionArgs{Transition: record.Transition, State: record.State}
			item.Transition.DatacenterNodeID = datacenterNodeID
			item.Transition.Hostname = &record.Nodes[i].Hostname
			item.Transition.DomainName = node.DomainName
			item.Transition.RackName = node.RackName
			item.State.DatacenterNodeID = datacenterNodeID
			item.State.Hostname = &record.Nodes[i].Hostname
			item.State.DomainName = node.DomainName
			item.State.RackName = node.RackName
			batch = append(batch, item)
			batchRecord = append(batchRecord, r)
			batchHostname = append(batchHostname, node.Hostname)
		}
	}

	if len(batch) == 0 {
		return results, nil
	}

	transitions, states, failures, err := batchApplyNodeTransitionInScope(ctx, a.pool, tenantUUID, scope, batch)
	if err != nil {
		return nil, err
	}
	failedAt := make(map[int]struct{}, len(failures))
	for _, failure := range failures {
		if logger != nil {
			logger.Error("apply node transition failed",
				"hostname", batchHostname[failure.Index],
				"datacenter_node_id", failure.DatacenterNodeID,
				"error", failure.Err,
			)
		}
		failedAt[failure.Index] = struct{}{}
		r := batchRecord[failure.Index]
		results[r].FailedNodes = append(results[r].FailedNodes, batchHostname[failure.Index])
	}
	// the store returns only the entries that landed, in batch order
	landed := 0
	for i := range batch {
		if _, failed := failedAt[i]; failed {
			continue
		}
		r := batchRecord[i]
		results[r].Transitions = append(results[r].Transitions, transitions[landed])
		results[r].States = append(results[r].States, states[landed])
		landed++
	}
	return results, nil
}

// GetPipelineEligibleNodesFilter reads the active eligible-node filter for a
// pipeline scope from activity code.
func (a *Activities) GetPipelineEligibleNodesFilter(ctx context.Context, args GetPipelineEligibleNodesFilterArgs) (*GetPipelineEligibleNodesFilterResult, error) {
	return GetPipelineEligibleNodesFilter(ctx, a.pool, args)
}

type GetNodeLastTransitionsResult struct {
	Transitions []NodeLastTransition
}

type GetPipelineRetestMarksResult struct {
	Marks []PipelineRetestMarks
}

// GetPipelineRetestMarks is the activity wrapper over the store read
func (a *Activities) GetPipelineRetestMarks(ctx context.Context, args GetPipelineRetestMarksArgs) (*GetPipelineRetestMarksResult, error) {
	marks, err := GetPipelineRetestMarks(ctx, a.pool, args)
	if err != nil {
		return nil, err
	}
	return &GetPipelineRetestMarksResult{Marks: marks}, nil
}

// GetNodeLastTransitions reads each node's current projection and the
// transition it points at, from activity code. Nodes without a state row are
// absent from the result.
func (a *Activities) GetNodeLastTransitions(ctx context.Context, args GetNodeLastTransitionsArgs) (*GetNodeLastTransitionsResult, error) {
	transitions, err := GetNodeLastTransitions(ctx, a.pool, args)
	if err != nil {
		return nil, err
	}
	return &GetNodeLastTransitionsResult{Transitions: transitions}, nil
}

// GetActivePipelineDomainThresholdOverrides reads the active domain-threshold
// approvals for one registered pipeline scope.
func (a *Activities) GetActivePipelineDomainThresholdOverrides(ctx context.Context, args GetActivePipelineDomainThresholdOverridesArgs) (*GetActivePipelineDomainThresholdOverridesResult, error) {
	return GetActivePipelineDomainThresholdOverrides(ctx, a.pool, args)
}

// MarkPipelineDomainThresholdOverridesUsed consumes exact override IDs once
// the overridden domain fully passes its phase.
func (a *Activities) MarkPipelineDomainThresholdOverridesUsed(ctx context.Context, args MarkPipelineDomainThresholdOverridesUsedArgs) (*MarkPipelineDomainThresholdOverridesUsedResult, error) {
	return MarkPipelineDomainThresholdOverridesUsed(ctx, a.pool, args)
}

type RegisterPipelineResult struct{}

// RegisterPipeline wraps the store-level registration. A name another
// pipeline holds stays held until someone renames one, so retrying it only
// delays the failed tick
func (a *Activities) RegisterPipeline(ctx context.Context, args RegisterPipelineArgs) (*RegisterPipelineResult, error) {
	if err := RegisterPipeline(ctx, a.pool, args); err != nil {
		var nameTaken *PipelineNameTakenError
		if errors.As(err, &nameTaken) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "PipelineNameTaken", err)
		}
		if errors.Is(err, ErrPipelineSpecShape) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "PipelineSpecShape", err)
		}
		return nil, err
	}
	return &RegisterPipelineResult{}, nil
}

type ListPipelinesArgs struct{}

type ListPipelinesResult struct {
	Pipelines []PipelineRegistration
}

// ListPipelines lists the tenant's registered pipelines, so a user can find
// one without searching script files
func (a *Activities) ListPipelines(ctx context.Context, _ ListPipelinesArgs) (*ListPipelinesResult, error) {
	pipelines, err := ListPipelineRegistrations(ctx, a.pool)
	if err != nil {
		return nil, err
	}
	return &ListPipelinesResult{Pipelines: pipelines}, nil
}

type GetPipelineArgs struct {
	Name string
}

type GetPipelineResult struct {
	Pipeline PipelineRegistration
	Phases   []SpecPhase
}

// GetPipeline reads a registered pipeline and the phases the store validates
// against, so a user can see what a pipeline runs without searching script
// files. A name no tick has registered stays unknown on retry, so the refusal
// is not retried
func (a *Activities) GetPipeline(ctx context.Context, args GetPipelineArgs) (*GetPipelineResult, error) {
	pipelines, err := ListPipelineRegistrations(ctx, a.pool)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(pipelines, func(p PipelineRegistration) bool { return p.Name == args.Name })
	if i < 0 {
		names := make([]string, len(pipelines))
		for j, p := range pipelines {
			names[j] = p.Name
		}
		unknown := fmt.Errorf("unknown pipeline %q; registered pipelines: [%s]", args.Name, strings.Join(names, ", "))
		return nil, temporal.NewNonRetryableApplicationError(unknown.Error(), "InvalidArgument", unknown)
	}
	phases, err := RegisteredSpecPhases(ctx, a.pool, pipelines[i].Scope)
	if err != nil {
		return nil, err
	}
	return &GetPipelineResult{Pipeline: pipelines[i], Phases: phases}, nil
}

type GetOrCreatePipelineRunActivityArgs struct {
	Scope PipelineScope
}

type GetOrCreatePipelineRunResult struct {
	PipelineRun *PipelineRun
}

func (a *Activities) GetOrCreatePipelineRun(ctx context.Context, args GetOrCreatePipelineRunActivityArgs) (*GetOrCreatePipelineRunResult, error) {
	info := activity.GetInfo(ctx)
	workflowID := info.WorkflowExecution.ID
	runID := info.WorkflowExecution.RunID
	if workflowID == "" || runID == "" {
		return nil, fmt.Errorf("activity missing workflow execution context")
	}
	run, err := a.store.GetWorkflowRun(ctx, workflowID, runID)
	if err != nil {
		return nil, fmt.Errorf("get workflow run (workflow_id=%s, run_id=%s): %w", workflowID, runID, err)
	}
	pipelineRun, err := GetOrCreatePipelineRun(ctx, a.pool, GetOrCreatePipelineRunArgs{
		ScriptWorkflowRunID: run.ID,
		Scope:               args.Scope,
	})
	if err != nil {
		return nil, fmt.Errorf("get or create pipeline run (script_workflow_run_id=%d): %w", run.ID, err)
	}
	return &GetOrCreatePipelineRunResult{PipelineRun: pipelineRun}, nil
}
