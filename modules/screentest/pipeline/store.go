// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

// pgConn is satisfied by *pgx.Conn, *pgxpool.Pool, and pgx.Tx
type pgConn interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, optionsAndArgs ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, optionsAndArgs ...any) pgx.Row
}

// txBeginner extends pgConn with transaction functionality
type txBeginner interface {
	pgConn
	Begin(ctx context.Context) (pgx.Tx, error)
}

// -----------------------------------------------------------------------------
// Screentest resets
// -----------------------------------------------------------------------------

// insertScreentestResetsArgs holds the workflow-supplied inputs for a reset insert.
// ResetAt is captured from workflow time before scheduling the activity so that activity
// retries reuse the same cutoff and cannot push MAX(reset_at) forward past events that
// occurred after the original reset decision.
//
// CreatedBy sets the created_by attribution for automated callers that have no
// propagated user identity (e.g. scheduled workflows), and may be a user actor or a
// string naming the entity (pipeline/workflow) using the API. When empty, the activity
// falls back to the identity on the context, which is the REPL/user path.
type insertScreentestResetsArgs struct {
	Scope             PipelineScope
	DatacenterNodeIDs []string
	ResetAt           time.Time
	CreatedBy         string
	// TestScriptName / TestWorkflowName scope the cutoff to one screen test workflow. Both empty
	// means a domain-wide reset (NULL columns), which get_status applies to every workflow.
	// TestWorkflowName must be the entrypoint-normalized form so it matches the get_status query.
	TestScriptName   string
	TestWorkflowName string
	// SuiteName scopes a test cutoff to one suite; empty applies it in every suite
	SuiteName  string
	ResetPhase PhaseType
}

// insertScreentestResets bulk-inserts a reset record for each datacenter_node_id with the
// caller-supplied reset_at, scoped to the (script_name, entrypoint_name) pipeline.
func insertScreentestResets(ctx context.Context, db pgConn, createdBy string, args insertScreentestResetsArgs) error {
	if err := args.Scope.Validate(); err != nil {
		return fmt.Errorf("insert screentest resets: %w", err)
	}
	if len(args.DatacenterNodeIDs) == 0 {
		return nil
	}
	tenantUUID, resolveTenantErr := resolveTenantFromContext(ctx)
	if resolveTenantErr != nil {
		return fmt.Errorf("failed to resolve tenant UUID: %w", resolveTenantErr)
	}
	// ON CONFLICT DO NOTHING makes the cutoff insert retry-safe: reset_at is pinned before the
	// activity, so a retried ResetPipelineDomain re-inserts identical rows that collide on
	// uq_screentest_pipeline_resets rather than accumulating duplicates. Distinct resets carry a
	// different reset_at and still insert.
	_, err := db.Exec(ctx, `
		INSERT INTO screentest_pipeline_resets (tenant_uuid, script_name, entrypoint_name, datacenter_node_id, created_by, reset_at, test_script_name, test_workflow_name, suite_name, reset_phase)
		SELECT @tenant_uuid, @script_name, @entrypoint_name, unnest(@datacenter_node_ids::text[]), @created_by, @reset_at, @test_script_name, @test_workflow_name, @suite_name, @reset_phase
		ON CONFLICT (tenant_uuid, script_name, entrypoint_name, datacenter_node_id, reset_at, test_script_name, test_workflow_name, suite_name) DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         args.Scope.ScriptName,
			"entrypoint_name":     args.Scope.EntrypointName,
			"datacenter_node_ids": args.DatacenterNodeIDs,
			"created_by":          createdBy,
			"reset_at":            args.ResetAt,
			"test_script_name":    nilIfEmpty(args.TestScriptName),
			"test_workflow_name":  nilIfEmpty(args.TestWorkflowName),
			"suite_name":          nilIfEmpty(args.SuiteName),
			"reset_phase":         nilIfEmpty(string(args.ResetPhase)),
		})
	if err != nil {
		return fmt.Errorf("failed to insert screentest touchless resets: %w", err)
	}
	return nil
}

// ErrResetValidation marks a reset the caller's own inputs or the nodes' recorded state rule
// out, as opposed to an infrastructure failure. Retrying cannot change the answer, so the
// activity surfaces it as non-retryable and the operator sees the reason instead of a workflow
// that spins until its schedule-to-close timeout.
var ErrResetValidation = errors.New("reset validation failed")

// Validator names one screen test a reset clears. WorkflowName may be given with or without
// the screen test entrypoint prefix; the reset normalizes it before matching history or
// writing the cutoff. PhaseName, when set, is the recorded phase name whose runs the reset
// clears; it is matched exactly against the history phase_name, which for a touchless dispatch
// run is its pipeline phase's name. The cutoff then applies to that phase alone, since several
// phases can share one validator
type Validator struct {
	ScriptName   string
	WorkflowName string
	PhaseName    string `json:"SuiteName"` // Preserve the field name in Temporal activity payloads.
}

func (t Validator) label() string {
	if t.PhaseName == "" {
		return t.ScriptName + "/" + t.WorkflowName
	}
	return t.ScriptName + "/" + t.WorkflowName + " in suite " + t.PhaseName
}

// ResetPipelineTestsArgs holds the inputs for a test-level reset. ResetAt is pinned from
// workflow time so retries reuse the same cutoff and marker created_at
type ResetPipelineTestsArgs struct {
	Scope                   PipelineScope
	Phase                   PhaseType
	Tests                   []Validator
	DomainName              string
	RackName                string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	ResetAt                 time.Time
	CreatedBy               string
}

// ResetPipelineTests resets screen tests for a set of nodes in one transaction,
// skipping a test no node has run and refusing a call where none has. Projection state
// is otherwise not checked: the cutoff redefines what counts as fresh, and a run in
// flight straddles it on purpose so its post-reset completion satisfies the rerun
func ResetPipelineTests(ctx context.Context, db txBeginner, createdBy string, args ResetPipelineTestsArgs) ([]string, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("reset pipeline test: %w: %w", ErrResetValidation, err)
	}
	if !args.Phase.Valid() || args.Phase == PhaseNone {
		return nil, fmt.Errorf("reset pipeline test: %w: a concrete phase is required, got %q", ErrResetValidation, args.Phase)
	}
	if len(args.Tests) == 0 {
		return nil, fmt.Errorf("reset pipeline test: %w: at least one test is required", ErrResetValidation)
	}
	for _, test := range args.Tests {
		if strings.TrimSpace(test.ScriptName) == "" || strings.TrimSpace(test.WorkflowName) == "" {
			return nil, fmt.Errorf("reset pipeline test: %w: test_script_name and test_workflow_name are required", ErrResetValidation)
		}
	}
	if strings.TrimSpace(createdBy) == "" {
		return nil, fmt.Errorf("reset pipeline test: %w: created_by is required; a caller with no user identity must supply it", ErrResetValidation)
	}
	if len(args.DatacenterNodeIDs) == 0 {
		return nil, nil
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("reset pipeline test: %w", err)
	}
	domainName := strings.TrimSpace(args.DomainName)
	registered, err := specPhases(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, fmt.Errorf("reset pipeline test: %w", err)
	}
	if registered != nil && domainName == "" {
		return nil, fmt.Errorf("reset pipeline test: %w: domain_name is required for registered pipeline scope", ErrResetValidation)
	}

	var resettable, unrun []Validator
	for _, test := range args.Tests {
		// normalize here rather than trusting the caller: get_status matches a cutoff against
		// history by exact string equality, so an unprefixed name would write a row that matches
		// nothing
		normalized := Validator{
			ScriptName:   test.ScriptName,
			WorkflowName: testnames.NormalizeTestWorkflowName(test.WorkflowName),
			PhaseName:    strings.TrimSpace(test.PhaseName),
		}
		hasHistory, historyErr := testTargetHasHistory(ctx, db, tenantUUID, args.DatacenterNodeIDs, normalized)
		if historyErr != nil {
			return nil, fmt.Errorf("reset pipeline test: %w", historyErr)
		}
		if hasHistory {
			resettable = append(resettable, normalized)
		} else {
			unrun = append(unrun, normalized)
		}
	}
	if len(resettable) == 0 {
		names := make([]string, 0, len(unrun))
		for _, test := range unrun {
			names = append(names, test.label())
		}
		return nil, fmt.Errorf("reset pipeline test: %w: no screentest history for %s on the target nodes; "+
			"check test_script_name, test_workflow_name and suite_name", ErrResetValidation, strings.Join(names, ", "))
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("reset pipeline test: begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// held only as locks: a tick's concurrent transition and the flip below must not
	// interleave, and the cutoff must commit against the projection state it was decided
	// over. Nodes without a projection row have nothing to lock and nothing to flip;
	// the cutoff and marker still land for them
	if _, err := getNodeStatesForUpdate(ctx, tx, args.DatacenterNodeIDs, args.Scope); err != nil {
		return nil, fmt.Errorf("reset pipeline test: %w", err)
	}

	for _, test := range resettable {
		if err := insertScreentestResets(ctx, tx, createdBy, insertScreentestResetsArgs{
			Scope:             args.Scope,
			DatacenterNodeIDs: args.DatacenterNodeIDs,
			ResetAt:           args.ResetAt,
			CreatedBy:         createdBy,
			TestScriptName:    test.ScriptName,
			TestWorkflowName:  test.WorkflowName,
			SuiteName:         test.PhaseName,
		}); err != nil {
			return nil, fmt.Errorf("reset pipeline test: %w", err)
		}
	}
	if err := InsertResetTransitions(ctx, tx, args.Scope, args.DatacenterNodeIDs, args.DatacenterNodeHostnames, domainName, args.RackName, createdBy, args.Phase, args.ResetAt); err != nil {
		return nil, fmt.Errorf("reset pipeline test: %w", err)
	}
	flipped, flipErr := FlipFailedTestPhaseToInProgress(ctx, tx, args.Scope, args.DatacenterNodeIDs, args.Phase, args.ResetAt)
	if flipErr != nil {
		return nil, fmt.Errorf("reset pipeline test: %w", flipErr)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("reset pipeline test: commit: %w", err)
	}
	return flipped, nil
}

// testTargetHasHistory reports whether the named screen test has recorded any history for the
// target nodes, in the test's suite when it names one. get_status matches a cutoff by exact
// (test_script_name, test_workflow_name, suite_name) equality, so a mistyped or wrongly-normalized target writes a row that matches nothing and the
// reset reports success while re-running nothing. One matching node is enough: a node parked
// IN_PROGRESS may not have emitted an event for the test yet, and rejecting the whole set for
// that would fail a legitimate mid-phase reset.
//
// Per-node rows carry the validation child run ID, which has no screentest_runs row, so the
// test is identified through orchestration_id exactly as get_status does: the orchestration
// whose run executed the test, then the target nodes' rows within it.
//
// Nothing in the reset writes screentest history, so this runs before the reset's transaction
// opens rather than inside it: a mistyped target fails without locking any projection rows.
func testTargetHasHistory(ctx context.Context, db pgConn, tenantUUID uuid.UUID, datacenterNodeIDs []string, test Validator) (bool, error) {
	var exists bool
	err := db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM screentest_history h
			WHERE h.tenant_uuid = @tenant_uuid
				AND h.datacenter_node_id = ANY(@datacenter_node_ids::text[])
				AND (@suite_name = '' OR h.phase_name = @suite_name)
				AND h.orchestration_id IN (
					SELECT h2.orchestration_id
					FROM screentest_history h2
					JOIN screentest_runs r ON h2.run_id = r.run_id AND r.tenant_uuid = @tenant_uuid
					WHERE h2.tenant_uuid = @tenant_uuid
						AND r.script_name = @test_script_name
						AND r.entrypoint_name = @test_workflow_name
				)
		)`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"datacenter_node_ids": datacenterNodeIDs,
			"test_script_name":    test.ScriptName,
			"test_workflow_name":  test.WorkflowName,
			"suite_name":          test.PhaseName,
		}).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check screentest history for test target: %w", err)
	}
	return exists, nil
}

// ClearNodeState removes the projection rows for the given nodes in one pipeline scope.
// A reset fully clears state so the orchestrator re-discovers the node fresh; the audit
// trail is preserved on screentest_pipeline_node_transitions.
//
// The delete is bounded by last_transition_at <= resetAt so it only clears state that
// existed as of the reset. This keeps a retried reset activity (same resetAt) from wiping
// a fresh projection that the orchestrator wrote after the first attempt already committed.
func ClearNodeState(ctx context.Context, db pgConn, scope PipelineScope, datacenterNodeIDs []string, resetAt time.Time) error {
	if err := scope.Validate(); err != nil {
		return fmt.Errorf("clear node state: %w", err)
	}
	if len(datacenterNodeIDs) == 0 {
		return nil
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("clear node state: %w", err)
	}
	_, err = db.Exec(ctx, `
		DELETE FROM screentest_pipeline_node_state
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND datacenter_node_id = ANY(@datacenter_node_ids::text[])
			AND last_transition_at <= @reset_at`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         scope.ScriptName,
			"entrypoint_name":     scope.EntrypointName,
			"datacenter_node_ids": datacenterNodeIDs,
			"reset_at":            resetAt,
		})
	if err != nil {
		return fmt.Errorf("failed to clear node state: %w", err)
	}
	return nil
}

// phases starts with the selected phase and includes its successors in pipeline order.
func rewindNodeStateFromPhase(ctx context.Context, tx pgx.Tx, tenant uuid.UUID, scope PipelineScope, nodeIDs, phases []string, resetAt time.Time) error {
	target := phases[0]
	// Link to the same marker on every retry. A later transition wins even if
	// its timestamp ties the reset's at PostgreSQL precision.
	_, err := tx.Exec(ctx, `
		UPDATE screentest_pipeline_node_state ns
		SET current_phase = t.phase, current_phase_status = @status_discovered, next_step = t.phase,
			current_test_workflow_name = NULL, current_screentest_orchestration_id = NULL,
			last_transition_at = t.created_at, last_transition_id = t.id, updated_at = t.created_at
		FROM screentest_pipeline_node_transitions t
		WHERE t.tenant_uuid = @tenant AND t.script_name = @script AND t.entrypoint_name = @entrypoint
			AND t.datacenter_node_id = ANY(@nodes::text[]) AND t.transition_type = @reset_type
			AND t.created_at = @reset_at AND t.phase = @target
			AND ns.tenant_uuid = t.tenant_uuid AND ns.script_name = t.script_name
			AND ns.entrypoint_name = t.entrypoint_name AND ns.datacenter_node_id = t.datacenter_node_id
			AND ns.current_phase = ANY(@phases::text[])
			AND (ns.last_transition_at, COALESCE(ns.last_transition_id,0)) < (t.created_at,t.id)`,
		pgx.NamedArgs{
			"tenant": tenant, "script": scope.ScriptName, "entrypoint": scope.EntrypointName,
			"nodes": nodeIDs, "phases": phases, "target": target, "reset_at": resetAt,
			"status_discovered": PhaseStatusDiscovered, "reset_type": NodeTransitionReset,
		})
	if err != nil {
		return fmt.Errorf("rewind pipeline state to %s: %w", target, err)
	}
	return nil
}

// InsertResetTransitions appends a RESET marker per node, scoped to the pipeline: its
// pipeline_run_id is NULL and it carries its own scope. created_at is pinned to resetAt so
// retried activities collide on uq_screentest_pipeline_node_transitions_reset and DO NOTHING;
// phase is PhaseNone for a domain reset, the test's phase for a test reset,
// or the first phase to repeat for a phase reset.
func InsertResetTransitions(ctx context.Context, db pgConn, scope PipelineScope, datacenterNodeIDs []string, datacenterNodeHostnames map[string]string, domainName, rackName, createdBy string, phase PhaseType, resetAt time.Time) error {
	if err := scope.Validate(); err != nil {
		return fmt.Errorf("insert reset transitions: %w", err)
	}
	if len(datacenterNodeIDs) == 0 {
		return nil
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("insert reset transitions: %w", err)
	}
	hostnames, err := resetTransitionHostnames(datacenterNodeIDs, datacenterNodeHostnames)
	if err != nil {
		return fmt.Errorf("insert reset transitions: %w", err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO screentest_pipeline_node_transitions (
			tenant_uuid, pipeline_run_id, script_name, entrypoint_name, datacenter_node_id, hostname, domain_name, rack_name,
			transition_type, phase, reason_code, created_by, created_at
		)
		SELECT @tenant_uuid, NULL, @script_name, @entrypoint_name, nodes.datacenter_node_id, NULLIF(nodes.hostname, ''), NULLIF(@domain_name, ''), NULLIF(@rack_name, ''),
			@transition_type, @phase, @reason_code, @created_by, @reset_at
		FROM unnest(@datacenter_node_ids::text[], @hostnames::text[]) AS nodes(datacenter_node_id, hostname)
		-- The predicate stays a literal: it must match the partial unique index's own
		-- WHERE transition_type = 'RESET' for Postgres to infer the index, and a parameter
		-- there fails inference.
		ON CONFLICT (tenant_uuid, script_name, entrypoint_name, datacenter_node_id, transition_type, created_at)
			WHERE transition_type = 'RESET'
			DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         scope.ScriptName,
			"entrypoint_name":     scope.EntrypointName,
			"datacenter_node_ids": datacenterNodeIDs,
			"hostnames":           hostnames,
			"domain_name":         strings.TrimSpace(domainName),
			"rack_name":           strings.TrimSpace(rackName),
			"transition_type":     NodeTransitionReset,
			"phase":               string(phase),
			"reason_code":         ReasonCodeNone,
			"created_by":          nilIfEmpty(createdBy),
			"reset_at":            resetAt,
		})
	if err != nil {
		return fmt.Errorf("failed to insert reset transitions: %w", err)
	}
	return nil
}

func resetTransitionHostnames(datacenterNodeIDs []string, datacenterNodeHostnames map[string]string) ([]string, error) {
	hostnames := make([]string, len(datacenterNodeIDs))
	if datacenterNodeHostnames == nil {
		// Reset activities scheduled before hostname reset markers existed deserialize
		// this new field as nil. Let those already-recorded activities complete with
		// empty hostname metadata; current callers pass a non-nil map and are still
		// validated below.
		return hostnames, nil
	}
	var missing []string
	for i, id := range datacenterNodeIDs {
		hostname := strings.TrimSpace(datacenterNodeHostnames[id])
		hostnames[i] = hostname
		if hostname == "" {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: hostnames are required for reset markers: %s", ErrResetValidation, strings.Join(missing, ", "))
	}
	return hostnames, nil
}

type GetPipelineRetestMarksArgs struct {
	Scope             PipelineScope
	Phase             PhaseType
	DatacenterNodeIDs []string
}

// PipelineRetestMarks is one node's newest test reset row at a phase and the newest
// routing to remediation from it
type PipelineRetestMarks struct {
	DatacenterNodeID string     `db:"datacenter_node_id"`
	ResetAt          time.Time  `db:"reset_at"`
	RoutedAt         *time.Time `db:"routed_at"`
}

// GetPipelineRetestMarks reads each node's newest RESET at Phase, whoever wrote it, with
// its newest routing to remediation from Phase. It counts only what postdates the node's
// newest pipeline-wide cutoff, so a domain reset closes earlier chains while a test reset
// does not. A node without a reset at Phase is absent
func GetPipelineRetestMarks(ctx context.Context, db pgConn, args GetPipelineRetestMarksArgs) ([]PipelineRetestMarks, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("get pipeline retest marks: %w", err)
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pipeline retest marks: %w", err)
	}
	if len(args.DatacenterNodeIDs) == 0 {
		return nil, nil
	}
	rows, err := db.Query(ctx, `
		WITH cutoffs AS (
			SELECT datacenter_node_id, MAX(reset_at) AS cutoff_at
			FROM screentest_pipeline_resets
			WHERE tenant_uuid = @tenant_uuid
				AND script_name = @script_name
				AND entrypoint_name = @entrypoint_name
				AND datacenter_node_id = ANY(@datacenter_node_ids::text[])
				AND (test_script_name IS NULL OR reset_phase = @phase)
			GROUP BY datacenter_node_id
		)
		SELECT t.datacenter_node_id,
			MAX(t.created_at) FILTER (WHERE t.transition_type = @reset_type) AS reset_at,
			MAX(t.created_at) FILTER (WHERE t.transition_type = @routed_type) AS routed_at
		FROM screentest_pipeline_node_transitions t
		LEFT JOIN cutoffs c ON c.datacenter_node_id = t.datacenter_node_id
		WHERE t.tenant_uuid = @tenant_uuid
			AND t.script_name = @script_name
			AND t.entrypoint_name = @entrypoint_name
			AND t.datacenter_node_id = ANY(@datacenter_node_ids::text[])
			AND t.transition_type IN (@reset_type, @routed_type)
			AND t.phase = @phase
			AND (c.cutoff_at IS NULL OR t.created_at > c.cutoff_at)
		GROUP BY t.datacenter_node_id
		HAVING MAX(t.created_at) FILTER (WHERE t.transition_type = @reset_type) IS NOT NULL
		ORDER BY t.datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         args.Scope.ScriptName,
			"entrypoint_name":     args.Scope.EntrypointName,
			"datacenter_node_ids": args.DatacenterNodeIDs,
			"reset_type":          NodeTransitionReset,
			"routed_type":         NodeTransitionRoutedToBreakfix,
			"phase":               string(args.Phase),
		})
	if err != nil {
		return nil, fmt.Errorf("failed to get pipeline retest marks: %w", err)
	}
	defer rows.Close()
	marks, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineRetestMarks])
	if err != nil {
		return nil, fmt.Errorf("failed to collect pipeline retest marks: %w", err)
	}
	return marks, nil
}

// FlipFailedTestPhaseToInProgress moves the node_state projection back to IN_PROGRESS for nodes
// parked FAILED or CANCELED at phase, leaving current_phase and next_step untouched. After a
// test-level reset the node is mid-phase with one test pending re-run, which IN_PROGRESS already
// represents. Nodes already IN_PROGRESS are left as-is by the parked-status predicate on
// current_phase_status.
// It returns the node IDs it actually moved, which is what separates a node that was parked
// from one that was already re-running when the reset landed. Both are legitimate targets
// and both get a cutoff, so the returned set is the only way to tell them apart afterwards.
func FlipFailedTestPhaseToInProgress(ctx context.Context, db pgConn, scope PipelineScope, datacenterNodeIDs []string, phase PhaseType, updatedAt time.Time) ([]string, error) {
	if err := scope.Validate(); err != nil {
		return nil, fmt.Errorf("flip failed test phase: %w", err)
	}
	if len(datacenterNodeIDs) == 0 {
		return nil, nil
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("flip failed test phase: %w", err)
	}
	rows, err := db.Query(ctx, `
		UPDATE screentest_pipeline_node_state
		SET current_phase_status = @in_progress_status, updated_at = @updated_at
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND datacenter_node_id = ANY(@datacenter_node_ids::text[])
			AND current_phase = @phase
			AND current_phase_status = ANY(@parked_statuses::screentest_pipeline_phase_status_type[])
		RETURNING datacenter_node_id`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         scope.ScriptName,
			"entrypoint_name":     scope.EntrypointName,
			"datacenter_node_ids": datacenterNodeIDs,
			"phase":               string(phase),
			"in_progress_status":  PhaseStatusInProgress,
			// the two parked verdicts an operator resets: a failure holding for
			// review and a canceled park; both reopen as IN_PROGRESS
			"parked_statuses": []string{string(PhaseStatusFailed), string(PhaseStatusCanceled)},
			"updated_at":      updatedAt,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to flip failed test phase to in-progress: %w", err)
	}
	defer rows.Close()

	flipped, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to collect flipped node ids: %w", err)
	}
	slices.Sort(flipped)
	return flipped, nil
}

// nilIfEmpty returns nil for an empty string so the column stays NULL rather than
// storing an empty string.
func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// ResetPipelineDomainArgs holds the inputs for a full domain reset. ResetAt is captured from
// workflow time before scheduling the activity so retries reuse the same cutoff and the same
// reset-marker created_at.
type ResetPipelineDomainArgs struct {
	Scope      PipelineScope
	DomainName string
	RackName   string
	// OverrideRacks are the racks the reset nodes sit in, whose threshold
	// overrides the reset closes beside the domain's
	OverrideRacks           []string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	ResetAt                 time.Time
	CreatedBy               string
}

// ResetPipelineDomain fully resets the pipeline's view of a domain in one transaction: it
// clears the node_state projection, appends a RESET transition marker per node, and writes the
// get_status reset cutoffs. All three succeed together or none do.
func ResetPipelineDomain(ctx context.Context, db txBeginner, createdBy string, args ResetPipelineDomainArgs) error {
	if err := args.Scope.Validate(); err != nil {
		return fmt.Errorf("reset pipeline domain: %w: %w", ErrResetValidation, err)
	}
	if len(args.DatacenterNodeIDs) == 0 {
		return nil
	}
	if strings.TrimSpace(createdBy) == "" {
		return fmt.Errorf("reset pipeline domain: %w: created_by is required; a caller with no user identity must supply it", ErrResetValidation)
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: %w", err)
	}
	domainName := strings.TrimSpace(args.DomainName)
	registered, err := specPhases(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: %w", err)
	}
	if registered != nil && domainName == "" {
		return fmt.Errorf("reset pipeline domain: %w: domain_name is required for registered pipeline scope", ErrResetValidation)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	err = ClearNodeState(ctx, tx, args.Scope, args.DatacenterNodeIDs, args.ResetAt)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: %w", err)
	}
	err = InsertResetTransitions(ctx, tx, args.Scope, args.DatacenterNodeIDs, args.DatacenterNodeHostnames, domainName, args.RackName, createdBy, PhaseNone, args.ResetAt)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: %w", err)
	}
	err = insertScreentestResets(ctx, tx, createdBy, insertScreentestResetsArgs{
		Scope:             args.Scope,
		DatacenterNodeIDs: args.DatacenterNodeIDs,
		ResetAt:           args.ResetAt,
		CreatedBy:         createdBy,
	})
	if err != nil {
		return fmt.Errorf("reset pipeline domain: %w", err)
	}
	// rows filed before the registry outlive it for a scope that has not
	// ticked since, and a reset must not leave them approving a fresh run; the
	// update matches nothing where the scope has none
	if domainName != "" {
		_, err = invalidatePipelineDomainThresholdOverrides(ctx, tx, tenantUUID, pipelineDomainThresholdOverrideInvalidationArgs{
			mode:          pipelineDomainThresholdOverrideInvalidationByDomains,
			scope:         args.Scope,
			domainNames:   append([]string{domainName}, args.OverrideRacks...),
			invalidatedAt: args.ResetAt,
			reason:        "domain reset",
		})
		if err != nil {
			return fmt.Errorf("reset pipeline domain: %w", err)
		}
	}

	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("reset pipeline domain: commit transaction: %w", err)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Pipeline run / node transition args
// -----------------------------------------------------------------------------

// NodeTransitionArgs are the arguments for recording a node transition.
//
// phase meaning varies by transition_type, callers must follow this convention:
//
// PHASE_STARTED / PASSED / FAILED / ERRORED / SKIPPED / CANCELED / EXCLUDED
// phase = the phase the event is about
//
// MOVED_TO_NEXT_PHASE_RESERVATION
// phase = destination phase, node is queued there next
//
// ROUTED_TO_BREAKFIX
// phase = last-known phase, preserved for audit since breakfix is recoverable
//
// ROUTED_TO_UNHEALTHY / MOVED_TO_HEALTHY
// phase ignored, CurrentPhase resets to PhaseNone (terminal handoff).
// recordNodeTransition collapses any caller-supplied phase to PhaseNone before
// insert so the conflict key (which includes phase) doesn't admit two rows for
// the same handoff when different code paths still have the last-known phase in scope
type NodeTransitionArgs struct {
	PipelineRunID             int64              `json:"pipeline_run_id"`
	DatacenterNodeID          string             `json:"datacenter_node_id"`
	Hostname                  *string            `json:"hostname,omitempty"`
	DomainName                *string            `json:"domain_name,omitempty"`
	RackName                  *string            `json:"rack_name,omitempty"`
	TransitionType            NodeTransitionType `json:"transition_type"`
	FromReservation           *string            `json:"from_reservation,omitempty"`
	ToReservation             *string            `json:"to_reservation,omitempty"`
	Phase                     PhaseType          `json:"phase"`
	TestWorkflowName          *string            `json:"test_workflow_name,omitempty"`
	ScreentestOrchestrationID *string            `json:"screentest_orchestration_id,omitempty"`
	ReasonCode                ReasonCodeType     `json:"reason_code"`
	Reason                    *string            `json:"reason,omitempty"`
}

// NodeStateArgs is the external API for describing the desired node_state row.
// last_transition_id and last_transition_at are intentionally excluded: ApplyNodeTransition
// fills those in from the just-inserted transition. Exposing them on the input type would
// invite callers to set them, letting the projection point at a transition that doesn't
// match the one being recorded in this transaction
type NodeStateArgs struct {
	DatacenterNodeID                 string          `json:"datacenter_node_id"`
	Hostname                         *string         `json:"hostname,omitempty"`
	DomainName                       *string         `json:"domain_name,omitempty"`
	RackName                         *string         `json:"rack_name,omitempty"`
	CurrentPhase                     PhaseType       `json:"current_phase"`
	CurrentPhaseStatus               PhaseStatusType `json:"current_phase_status"`
	CurrentTestWorkflowName          *string         `json:"current_test_workflow_name,omitempty"`
	CurrentScreentestOrchestrationID *string         `json:"current_screentest_orchestration_id,omitempty"`
	NextStep                         PhaseType       `json:"next_step"`
}

// nodeStateUpsertArgs is the internal full row for upsertNodeState. ApplyNodeTransition
// builds this by embedding the external input and setting the transition-derived fields
type nodeStateUpsertArgs struct {
	NodeStateArgs
	ScriptName       string
	EntrypointName   string
	LastTransitionID int64
	LastTransitionAt time.Time
}

type PipelineScope struct {
	ScriptName     string
	EntrypointName string
}

// Validate refuses a scope that names no pipeline; every scoped read and
// write requires one
func (s PipelineScope) Validate() error {
	if s.ScriptName == "" || s.EntrypointName == "" {
		return ErrPipelineScopeRequired
	}
	return nil
}

// ErrPipelineEligibleNodesFilterValidation marks caller input errors that
// should not be retried by Temporal activities.
var ErrPipelineEligibleNodesFilterValidation = errors.New("pipeline eligible nodes filter validation")

// IsPipelineEligibleNodesFilterValidationError reports whether err came from
// invalid eligible-node filter input rather than transient storage failure.
func IsPipelineEligibleNodesFilterValidationError(err error) bool {
	return errors.Is(err, ErrPipelineEligibleNodesFilterValidation)
}

// AppendPipelineEligibleNodesFilterArgs describes node-list syntax to append
// to a registered pipeline's persisted eligible-node filter.
type AppendPipelineEligibleNodesFilterArgs struct {
	Scope        PipelineScope
	NodeIDFilter string
	Reason       string
}

// SetPipelineEligibleNodesFilterArgs describes node-list syntax to store as
// the exact eligible-node filter for a registered pipeline.
type SetPipelineEligibleNodesFilterArgs struct {
	Scope        PipelineScope
	NodeIDFilter string
	Reason       string
}

// PipelineEligibleNodesFilterMutationResult returns the active filter before
// and after a mutation, plus user-facing warnings.
type PipelineEligibleNodesFilterMutationResult struct {
	PreviousNodeIDFilter string
	CurrentNodeIDFilter  string
	Warnings             []string
	CreatedBy            string
	CreatedAt            time.Time
	Reason               string
}

// AppendPipelineEligibleNodesFilterResult is the append operation result.
type AppendPipelineEligibleNodesFilterResult = PipelineEligibleNodesFilterMutationResult

// SetPipelineEligibleNodesFilterResult is the set operation result.
type SetPipelineEligibleNodesFilterResult = PipelineEligibleNodesFilterMutationResult

// GetPipelineEligibleNodesFilterArgs identifies the pipeline scope to read.
type GetPipelineEligibleNodesFilterArgs struct {
	Scope PipelineScope
}

// GetPipelineEligibleNodesFilterResult is the filter shape consumed by
// Starlark pipeline scripts at the start of a pipeline tick.
type GetPipelineEligibleNodesFilterResult struct {
	NodeIDFilter string
}

// ErrPipelineDomainThresholdOverrideValidation marks caller input errors that
// should not be retried by Temporal activities.
var ErrPipelineDomainThresholdOverrideValidation = errors.New("pipeline domain threshold override validation")

// IsPipelineDomainThresholdOverrideValidationError reports whether err came
// from invalid domain-threshold override input rather than transient storage
// failure.
func IsPipelineDomainThresholdOverrideValidationError(err error) bool {
	return errors.Is(err, ErrPipelineDomainThresholdOverrideValidation)
}

// CreatePipelineDomainThresholdOverrideArgs keeps approval creation explicit:
// callers choose the reduced threshold, phases, audit reason, and timestamp
// before the store replaces any active approval for the same domain/phase.
type CreatePipelineDomainThresholdOverrideArgs struct {
	Scope          PipelineScope
	DomainName     string
	Phases         []PhaseType
	MinNodes       int
	OverrideReason string
	CreatedAt      time.Time
}

// CreatePipelineDomainThresholdOverrideResult returns persisted rows so REPL/UI
// callers can show the concrete approval IDs that future pipeline ticks may
// consume.
type CreatePipelineDomainThresholdOverrideResult struct {
	Overrides []PipelineDomainThresholdOverride
}

// GetActivePipelineDomainThresholdOverridesArgs scopes approval reads to one
// registered pipeline identity so similarly named domains in other pipelines do
// not affect launch decisions.
type GetActivePipelineDomainThresholdOverridesArgs struct {
	Scope PipelineScope
}

// GetActivePipelineDomainThresholdOverridesResult is intentionally batched: a
// pipeline tick should take one override snapshot and make deterministic launch
// decisions from it.
type GetActivePipelineDomainThresholdOverridesResult struct {
	Overrides []PipelineDomainThresholdOverride
}

// GetLatestPipelineDomainThresholdOverridesForDomainArgs scopes a UI lifecycle
// read to one domain.
type GetLatestPipelineDomainThresholdOverridesForDomainArgs struct {
	Scope      PipelineScope
	DomainName string
}

// GetLatestPipelineDomainThresholdOverridesForDomainResult contains at most one
// approval per phase: the newest override generation, active or terminal.
type GetLatestPipelineDomainThresholdOverridesForDomainResult struct {
	Overrides []PipelineDomainThresholdOverride
}

// GetPipelineDomainThresholdOverrideArgs identifies one approval within a
// registered pipeline scope. The tenant is resolved from context.
type GetPipelineDomainThresholdOverrideArgs struct {
	Scope      PipelineScope
	OverrideID int64
}

// MarkPipelineDomainThresholdOverridesUsedArgs consumes exact approval IDs
// once the overridden domain fully passes its phase, so failed attempts can
// retry under the same approval. UsedAt is caller-supplied so retries
// preserve the original decision time.
type MarkPipelineDomainThresholdOverridesUsedArgs struct {
	Scope       PipelineScope
	OverrideIDs []int64
	UsedAt      time.Time
}

// MarkPipelineDomainThresholdOverridesUsedResult reports which active rows
// transitioned to used; missing or terminal IDs are intentionally absent.
type MarkPipelineDomainThresholdOverridesUsedResult struct {
	Overrides []PipelineDomainThresholdOverride
}

// InvalidatePipelineDomainThresholdOverridesArgs marks selected active override
// IDs as no longer usable. Use this for precise lifecycle decisions after the
// pipeline has read concrete approval rows, such as revoking one selected
// approval or expiring an approval whose min_nodes no longer matches the viable
// cohort.
type InvalidatePipelineDomainThresholdOverridesArgs struct {
	Scope             PipelineScope
	OverrideIDs       []int64
	InvalidatedAt     time.Time
	InvalidatedReason string
}

// InvalidatePipelineDomainThresholdOverridesResult reports which active rows
// transitioned to invalidated; missing or terminal IDs are intentionally absent.
type InvalidatePipelineDomainThresholdOverridesResult struct {
	Overrides []PipelineDomainThresholdOverride
}

// InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs invalidates
// all active overrides for the named domains in a registered pipeline scope.
// Use this for domain-wide cleanup when callers do not care about specific
// approval IDs, such as reset invalidating every old phase approval for a
// domain before the next fresh run.
type InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs struct {
	Scope             PipelineScope
	DomainNames       []string
	InvalidatedAt     time.Time
	InvalidatedReason string
}

// InvalidateActivePipelineDomainThresholdOverridesForDomainsResult reports the
// active rows expired by a domain-wide state change.
type InvalidateActivePipelineDomainThresholdOverridesForDomainsResult struct {
	Overrides []PipelineDomainThresholdOverride
}

type PhaseActivityInfo struct {
	Phase                    PhaseType `db:"phase"`
	ReadyHostnames           []string  `db:"ready_hostnames"`
	ReadyDatacenterNodeIDs   []string  `db:"ready_datacenter_node_ids"`
	RunningHostnames         []string  `db:"running_hostnames"`
	RunningDatacenterNodeIDs []string  `db:"running_datacenter_node_ids"`
	FailedHostnames          []string  `db:"failed_hostnames"`
	FailedDatacenterNodeIDs  []string  `db:"failed_datacenter_node_ids"`
	ErroredHostnames         []string  `db:"errored_hostnames"`
	ErroredDatacenterNodeIDs []string  `db:"errored_datacenter_node_ids"`
	SkippedHostnames         []string  `db:"skipped_hostnames"`
	SkippedDatacenterNodeIDs []string  `db:"skipped_datacenter_node_ids"`
	// Failed the placement check; empty unless the placement is checked
	MissingHostnames         []string `db:"missing_hostnames"`
	MissingDatacenterNodeIDs []string `db:"missing_datacenter_node_ids"`
	AvgRunningSeconds        float64  `db:"avg_running_seconds"`
}

// HandoffStateInfo is the nodes whose last transition delivered them by
// TransitionType to ToReservation, empty for a release role. The record names
// no role, so roles sharing a binding, or release roles sharing a transition,
// each count the same nodes
type HandoffStateInfo struct {
	TransitionType    NodeTransitionType `db:"transition_type" json:"transition_type"`
	ToReservation     string             `db:"to_reservation" json:"to_reservation"`
	Hostnames         []string           `db:"hostnames" json:"hostnames"`
	DatacenterNodeIDs []string           `db:"datacenter_node_ids" json:"datacenter_node_ids"`
}

// -----------------------------------------------------------------------------
// Writers
// -----------------------------------------------------------------------------

type GetOrCreatePipelineRunArgs struct {
	ScriptWorkflowRunID int64
	Scope               PipelineScope
}

// GetOrCreatePipelineRun is an upsert query to get or create a pipeline run (row is unique by script_workflow_run_id)
func GetOrCreatePipelineRun(ctx context.Context, db pgConn, args GetOrCreatePipelineRunArgs) (*PipelineRun, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get or create pipeline run (script_workflow_run_id=%d): %w", args.ScriptWorkflowRunID, err)
	}
	if validateErr := args.Scope.Validate(); validateErr != nil {
		return nil, fmt.Errorf("get or create pipeline run (script_workflow_run_id=%d): %w", args.ScriptWorkflowRunID, validateErr)
	}

	// source tenant_uuid from script_workflow_runs via INSERT...SELECT...WHERE rather than from the caller
	//
	// the FK only references script_workflow_runs(id), not (id, tenant_uuid), so a plain
	// VALUES INSERT would create a wrongly-anchored row under tenant B for a script_workflow_run
	// owned by tenant A. Filtering at SELECT time ensures the row is only created when the caller's tenant
	// actually owns the referenced script_workflow_run; if not, zero rows are inserted and we surface a
	// clear cross-tenant error
	//
	// ON CONFLICT DO UPDATE with a self-reference no-op SET on tenant_uuid makes RETURNING fire on both
	// the insert and conflict paths so Temporal activity replays get the same row back
	query := `
		INSERT INTO screentest_pipeline_runs (tenant_uuid, script_workflow_run_id, script_name, entrypoint_name)
		SELECT swr.tenant_uuid, swr.id, @script_name, @entrypoint_name
		FROM script_workflow_runs AS swr
		WHERE swr.id = @script_workflow_run_id AND swr.tenant_uuid = @tenant_uuid
		ON CONFLICT (script_workflow_run_id) DO UPDATE
			SET tenant_uuid = screentest_pipeline_runs.tenant_uuid
		RETURNING id, tenant_uuid, script_workflow_run_id, script_name, entrypoint_name, created_at
	`
	rows, err := db.Query(ctx, query, pgx.NamedArgs{
		"tenant_uuid":            tenantUUID,
		"script_workflow_run_id": args.ScriptWorkflowRunID,
		"script_name":            args.Scope.ScriptName,
		"entrypoint_name":        args.Scope.EntrypointName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get or create pipeline run for script workflow run id %d: %w", args.ScriptWorkflowRunID, err)
	}
	defer rows.Close()

	pipelineRun, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[PipelineRun])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("script_workflow_run_id=%d not found for tenant %s", args.ScriptWorkflowRunID, tenantUUID)
		}
		return nil, fmt.Errorf("failed to collect one row from pipeline run for script workflow run id %d: %w", args.ScriptWorkflowRunID, err)
	}
	return &pipelineRun, nil
}

// ApplyNodeTransition records a node transition and upserts the node state projection in a single transaction
//
// the transition's id and created_at populate the node_state row's last_transition_id and last_transition_at
// so the projection always points at the most recent transition for the node
func ApplyNodeTransition(ctx context.Context, db txBeginner, transitionArgs NodeTransitionArgs, stateArgs NodeStateArgs) (*NodeTransition, *NodeState, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("apply node transition (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			transitionArgs.PipelineRunID, transitionArgs.DatacenterNodeID, err)
	}
	// same node, otherwise the transition gets logged for one node and the projection updates a different one
	if transitionArgs.DatacenterNodeID != stateArgs.DatacenterNodeID {
		return nil, nil, fmt.Errorf("transition and state must reference the same node: transition=%s state=%s",
			transitionArgs.DatacenterNodeID, stateArgs.DatacenterNodeID)
	}
	// Resolved via db (not a transaction) so a missing or malformed run is refused
	// before any write begins -- pgConn is satisfied before Begin().
	scope, err := resolvePipelineScope(ctx, db, tenantUUID, transitionArgs.PipelineRunID)
	if err != nil {
		return nil, nil, fmt.Errorf("apply node transition (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			transitionArgs.PipelineRunID, transitionArgs.DatacenterNodeID, err)
	}
	// A blank scope can only come from a malformed screentest_pipeline_runs row --
	// never a legitimate pipeline -- so it must be rejected explicitly.
	if scopeErr := scope.Validate(); scopeErr != nil {
		return nil, nil, fmt.Errorf("apply node transition (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			transitionArgs.PipelineRunID, transitionArgs.DatacenterNodeID, scopeErr)
	}
	if validateErr := validateTransitionAndStateFields(transitionArgs, stateArgs); validateErr != nil {
		return nil, nil, validateErr
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	transition, err := recordNodeTransition(ctx, tx, tenantUUID, transitionArgs)
	if err != nil {
		return nil, nil, err
	}

	state, err := upsertNodeState(ctx, tx, tenantUUID, nodeStateUpsertArgs{
		NodeStateArgs:    stateArgs,
		ScriptName:       scope.ScriptName,
		EntrypointName:   scope.EntrypointName,
		LastTransitionID: transition.ID,
		LastTransitionAt: transition.CreatedAt,
	})
	if err != nil {
		return nil, nil, err
	}

	err = tx.Commit(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to commit apply-node-transition transaction (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			transitionArgs.PipelineRunID, transitionArgs.DatacenterNodeID, err)
	}
	return transition, state, nil
}

// NodeTransitionFailure reports one batch entry whose write failed
type NodeTransitionFailure struct {
	// Index is the entry's position; a node can appear in several entries
	Index            int
	DatacenterNodeID string
	Err              error
}

// BatchApplyNodeTransition records transitions and upserts projections for many nodes in one
// activity, using one transaction per node.
//
// Per-node atomicity is what matters and is preserved: a transition and the projection it anchors
// land together, so node_state is never pinned to a row that does not exist. Atomicity ACROSS nodes
// would protect nothing — the entries are independent — while costing a great deal, because
// event-derived transitions like PHASE_STARTED and MOVED_TO_HEALTHY are only emitted on the tick the
// event happened. Rolling those back for an unrelated node's failure loses them permanently rather
// than delaying them.
//
// Malformed input is still rejected wholesale before any write: that is caller error, and a partial
// write would only obscure it.
func BatchApplyNodeTransition(ctx context.Context, db txBeginner, args []ApplyNodeTransitionArgs) ([]*NodeTransition, []*NodeState, []NodeTransitionFailure, error) {
	if len(args) == 0 {
		return nil, nil, nil, nil
	}

	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("apply node transition batch (node_count=%d): %w", len(args), err)
	}

	pipelineRunID := args[0].Transition.PipelineRunID

	// Resolved once for the batch rather than inside each transaction: every entry shares a
	// pipeline_run_id, so N lookups would return the same row N times.
	scope, err := resolvePipelineScope(ctx, db, tenantUUID, pipelineRunID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("apply node transition batch (pipeline_run_id=%d, node_count=%d): %w",
			pipelineRunID, len(args), err)
	}
	// a blank scope comes only from a malformed run row; refused once here so
	// no node's transaction writes under it
	if err = scope.Validate(); err != nil {
		return nil, nil, nil, fmt.Errorf("apply node transition batch (pipeline_run_id=%d, node_count=%d): %w",
			pipelineRunID, len(args), err)
	}
	return batchApplyNodeTransitionInScope(ctx, db, tenantUUID, scope, args)
}

// batchApplyNodeTransitionInScope is BatchApplyNodeTransition with the pipeline scope already
// resolved by the caller. Activities.BatchApplyNodeTransition needs scope early anyway, to
// validate the shared transition/state header before spending effort on hostname resolution --
// calling here instead of the exported entry point avoids resolving the same pipeline_run_id a
// second time.
func batchApplyNodeTransitionInScope(
	ctx context.Context, db txBeginner, tenantUUID uuid.UUID, scope PipelineScope, args []ApplyNodeTransitionArgs,
) ([]*NodeTransition, []*NodeState, []NodeTransitionFailure, error) {
	if len(args) == 0 {
		return nil, nil, nil, nil
	}

	pipelineRunID := args[0].Transition.PipelineRunID

	for _, item := range args {
		if item.Transition.PipelineRunID != pipelineRunID {
			return nil, nil, nil, fmt.Errorf("apply node transition batch: every transition must share one pipeline_run_id, found %d and %d",
				pipelineRunID, item.Transition.PipelineRunID)
		}
		// same node, otherwise the transition gets logged for one node and the projection updates a different one
		if item.Transition.DatacenterNodeID != item.State.DatacenterNodeID {
			return nil, nil, nil, fmt.Errorf("transition and state must reference the same node: transition=%s state=%s",
				item.Transition.DatacenterNodeID, item.State.DatacenterNodeID)
		}
		// a node may repeat (a pass and the move after it); the transition upsert keys on
		// (run, node, type, phase), so a re-emitted fact collapses to one row
		if validateErr := validateTransitionAndStateFields(item.Transition, item.State); validateErr != nil {
			return nil, nil, nil, validateErr
		}
	}

	transitions := make([]*NodeTransition, 0, len(args))
	states := make([]*NodeState, 0, len(args))
	failures := []NodeTransitionFailure{}
	failedNodes := map[string]struct{}{}
	for i, item := range args {
		nodeID := item.Transition.DatacenterNodeID
		// a later entry can depend on an earlier one for the node (a move justified by a pass)
		if _, failedEarlier := failedNodes[nodeID]; failedEarlier {
			failures = append(failures, NodeTransitionFailure{
				Index:            i,
				DatacenterNodeID: nodeID,
				Err:              fmt.Errorf("not attempted: an earlier entry for node %s failed", nodeID),
			})
			continue
		}
		transition, state, applyErr := applyNodeTransitionInScope(ctx, db, tenantUUID, scope, item)
		if applyErr != nil {
			failedNodes[nodeID] = struct{}{}
			failures = append(failures, NodeTransitionFailure{
				Index:            i,
				DatacenterNodeID: nodeID,
				Err:              applyErr,
			})
			continue
		}
		transitions = append(transitions, transition)
		states = append(states, state)
	}

	return transitions, states, failures, nil
}

// applyNodeTransitionInScope writes one node's transition and projection in its own transaction,
// with the pipeline scope already resolved by the caller.
func applyNodeTransitionInScope(
	ctx context.Context, db txBeginner, tenantUUID uuid.UUID, scope PipelineScope, args ApplyNodeTransitionArgs,
) (*NodeTransition, *NodeState, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	transition, err := recordNodeTransition(ctx, tx, tenantUUID, args.Transition)
	if err != nil {
		return nil, nil, err
	}

	state, err := upsertNodeState(ctx, tx, tenantUUID, nodeStateUpsertArgs{
		NodeStateArgs:    args.State,
		ScriptName:       scope.ScriptName,
		EntrypointName:   scope.EntrypointName,
		LastTransitionID: transition.ID,
		LastTransitionAt: transition.CreatedAt,
	})
	if err != nil {
		return nil, nil, err
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return nil, nil, fmt.Errorf("failed to commit apply-node-transition transaction (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			args.Transition.PipelineRunID, args.Transition.DatacenterNodeID, commitErr)
	}
	return transition, state, nil
}

// AppendPipelineEligibleNodesFilter appends node-list syntax to the persisted
// eligible-node filter for a registered pipeline scope. The table is
// append-only for audit, but this function is retry-safe: if the merged
// selection is already the latest row, it returns that row without inserting
// another copy.
func AppendPipelineEligibleNodesFilter(ctx context.Context, db txBeginner, createdBy string, args AppendPipelineEligibleNodesFilterArgs) (*AppendPipelineEligibleNodesFilterResult, error) {
	return mutatePipelineEligibleNodesFilter(ctx, db, createdBy, args.Scope, args.NodeIDFilter, args.Reason, true)
}

// SetPipelineEligibleNodesFilter stores node-list syntax as the exact
// eligible-node filter for a registered pipeline scope. Empty input is
// normalized to the no-match sentinel so clear operations cannot accidentally
// become provider-level "match all" filters.
func SetPipelineEligibleNodesFilter(ctx context.Context, db txBeginner, createdBy string, args SetPipelineEligibleNodesFilterArgs) (*SetPipelineEligibleNodesFilterResult, error) {
	return mutatePipelineEligibleNodesFilter(ctx, db, createdBy, args.Scope, args.NodeIDFilter, args.Reason, false)
}

// mutatePipelineEligibleNodesFilter owns the shared append/set write path so
// both operations use the same validation, scope lock, idempotency, and audit
// row insertion behavior. appendToCurrent selects whether nodeIDFilter is
// merged with the latest row or stored as the exact next filter.
func mutatePipelineEligibleNodesFilter(ctx context.Context, db txBeginner, createdBy string, scope PipelineScope, nodeIDFilter string, reason string, appendToCurrent bool) (*PipelineEligibleNodesFilterMutationResult, error) {
	operation := "set"
	if appendToCurrent {
		operation = "append"
	}
	errPrefix := operation + " pipeline eligible nodes filter"

	if err := scope.Validate(); err != nil {
		return nil, pipelineEligibleNodesFilterValidationError(fmt.Errorf("%s: %w", errPrefix, err))
	}
	if createdBy == "" {
		return nil, pipelineEligibleNodesFilterValidationError(fmt.Errorf("%s: created_by is required", errPrefix))
	}
	var err error
	if appendToCurrent {
		nodeIDFilter, err = NormalizePipelineEligibleNodesFilterForAppend(nodeIDFilter)
	} else {
		nodeIDFilter, err = NormalizePipelineEligibleNodesFilterForSet(nodeIDFilter)
	}
	if err != nil {
		return nil, pipelineEligibleNodesFilterValidationError(fmt.Errorf("%s: %w", errPrefix, err))
	}

	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	if _, err = requireRegisteredPipeline(ctx, db, tenantUUID, scope, pipelineEligibleNodesFilterValidationError); err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: begin transaction: %w", errPrefix, err)
	}
	defer tx.Rollback(ctx)

	if lockErr := lockPipelineEligibleNodesFilterScope(ctx, tx, tenantUUID, scope); lockErr != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, lockErr)
	}

	previous, err := getLatestPipelineEligibleNodesFilter(ctx, tx, tenantUUID, scope)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}

	previousNodeIDFilter := ""
	if previous != nil {
		previousNodeIDFilter = previous.NodeIDFilter
	}

	currentNodeIDFilter := ""
	if appendToCurrent {
		currentNodeIDFilter, err = mergePipelineEligibleNodeFilters(previousNodeIDFilter, nodeIDFilter)
		if err != nil {
			return nil, pipelineEligibleNodesFilterValidationError(fmt.Errorf("%s: invalid current node_id_filter: %w", errPrefix, err))
		}
	} else {
		currentNodeIDFilter = nodeIDFilter
	}

	warnings := []string{}
	running, err := isPipelineRunning(ctx, tx, tenantUUID, scope)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	if running {
		// do not fail updates during a live run: pipeline duration is variable,
		// and making users wait for an open update window is brittle. The running
		// workflow should keep using the filter it read at tick start, this
		// persisted update takes effect on the next run
		warnings = append(warnings, "pipeline is currently running; this update will take effect on the next run")
	}

	if previous != nil && pipelineEligibleNodesFilterSelectionMatches(previous, currentNodeIDFilter) {
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return nil, fmt.Errorf("%s: commit no-op transaction: %w", errPrefix, commitErr)
		}
		return &PipelineEligibleNodesFilterMutationResult{
			PreviousNodeIDFilter: previousNodeIDFilter,
			CurrentNodeIDFilter:  previous.NodeIDFilter,
			Warnings:             warnings,
			CreatedBy:            previous.CreatedBy,
			CreatedAt:            previous.CreatedAt,
			Reason:               previous.Reason,
		}, nil
	}

	row, err := insertPipelineEligibleNodesFilter(ctx, tx, tenantUUID, createdBy, scope, currentNodeIDFilter, reason)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: commit transaction: %w", errPrefix, err)
	}

	// return the full before/after state so REPL/UI callers get immediate
	// confirmation of the operational change without issuing a separate read
	return &PipelineEligibleNodesFilterMutationResult{
		PreviousNodeIDFilter: previousNodeIDFilter,
		CurrentNodeIDFilter:  row.NodeIDFilter,
		Warnings:             warnings,
		CreatedBy:            row.CreatedBy,
		CreatedAt:            row.CreatedAt,
		Reason:               row.Reason,
	}, nil
}

// CreatePipelineDomainThresholdOverride creates active threshold overrides for
// one domain across one or more later phases. Existing active rows for the same
// domain/phase are invalidated first so there is only one usable approval per
// scope/domain/phase.
func CreatePipelineDomainThresholdOverride(ctx context.Context, db txBeginner, createdBy string, args CreatePipelineDomainThresholdOverrideArgs) (*CreatePipelineDomainThresholdOverrideResult, error) {
	const errPrefix = "create pipeline domain threshold override"
	createdBy = strings.TrimSpace(createdBy)
	domainName := strings.TrimSpace(args.DomainName)
	overrideReason := strings.TrimSpace(args.OverrideReason)

	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: %w", errPrefix, err))
	}
	if createdBy == "" {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: created_by is required", errPrefix))
	}
	if domainName == "" {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: domain_name is required", errPrefix))
	}
	if args.MinNodes <= 0 {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: min_nodes must be greater than 0", errPrefix))
	}
	if args.CreatedAt.IsZero() {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: created_at is required", errPrefix))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	registered, err := requireRegisteredPipeline(ctx, db, tenantUUID, args.Scope, pipelineDomainThresholdOverrideValidationError)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	// scope_level comes from the spec, never from the caller, so a fresh
	// override is never born dangling
	phases, scopeLevels, err := normalizePipelineDomainThresholdOverridePhases(args.Scope, registered, args.Phases)
	if err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: %w", errPrefix, err))
	}
	createdAt := args.CreatedAt.UTC()

	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: begin transaction: %w", errPrefix, err)
	}
	defer tx.Rollback(ctx)

	if lockErr := lockPipelineDomainThresholdOverrideScope(ctx, tx, tenantUUID, args.Scope, domainName); lockErr != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, lockErr)
	}

	_, err = invalidatePipelineDomainThresholdOverrides(ctx, tx, tenantUUID, pipelineDomainThresholdOverrideInvalidationArgs{
		mode:          pipelineDomainThresholdOverrideInvalidationByDomainPhases,
		scope:         args.Scope,
		domainName:    domainName,
		phases:        phases,
		invalidatedAt: createdAt,
		reason:        "superseded by newer override",
	})
	if err != nil {
		return nil, fmt.Errorf("%s: supersede active overrides: %w", errPrefix, err)
	}

	rows, err := tx.Query(ctx, `
		WITH inserted AS (
			INSERT INTO screentest_pipeline_domain_threshold_overrides (
				tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
				min_nodes, override_reason, created_by, created_at
			)
			SELECT
				@tenant_uuid, @script_name, @entrypoint_name, @domain_name, phase, scope_level,
				@min_nodes, @override_reason, @created_by, @created_at
			FROM unnest(@phases::text[], @scope_levels::text[]) AS u(phase, scope_level)
			RETURNING id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
				min_nodes, override_reason, created_by, created_at, used_at,
				invalidated_at, invalidated_reason, updated_at
		)
		SELECT id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
		FROM inserted
		ORDER BY id ASC
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     args.Scope.ScriptName,
		"entrypoint_name": args.Scope.EntrypointName,
		"domain_name":     domainName,
		"phases":          phaseStrings(phases),
		"scope_levels":    scopeLevelStrings(scopeLevels),
		"min_nodes":       args.MinNodes,
		"override_reason": overrideReason,
		"created_by":      createdBy,
		"created_at":      createdAt,
	})
	if err != nil {
		return nil, fmt.Errorf("%s: insert overrides: %w", errPrefix, err)
	}
	defer rows.Close()

	overrides, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		return nil, fmt.Errorf("%s: collect overrides: %w", errPrefix, err)
	}
	err = tx.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: commit transaction: %w", errPrefix, err)
	}
	return &CreatePipelineDomainThresholdOverrideResult{
		Overrides: overrides,
	}, nil
}

// MarkPipelineDomainThresholdOverridesUsed consumes active overrides by ID.
// Missing IDs and already terminal rows are ignored so a retried pipeline tick
// can safely re-submit the same IDs without reactivating anything.
func MarkPipelineDomainThresholdOverridesUsed(ctx context.Context, db pgConn, args MarkPipelineDomainThresholdOverridesUsedArgs) (*MarkPipelineDomainThresholdOverridesUsedResult, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("mark pipeline domain threshold overrides used: %w", err))
	}
	if len(args.OverrideIDs) == 0 {
		return &MarkPipelineDomainThresholdOverridesUsedResult{}, nil
	}
	usedAt := args.UsedAt
	if usedAt.IsZero() {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("mark pipeline domain threshold overrides used: used_at is required"))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("mark pipeline domain threshold overrides used: %w", err)
	}
	registered, err := requireRegisteredPipeline(ctx, db, tenantUUID, args.Scope, pipelineDomainThresholdOverrideValidationError)
	if err != nil {
		return nil, fmt.Errorf("mark pipeline domain threshold overrides used: %w", err)
	}
	overrides, err := markPipelineDomainThresholdOverridesUsed(ctx, db, tenantUUID, args.Scope, args.OverrideIDs, usedAt)
	if err != nil {
		return nil, err
	}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	return &MarkPipelineDomainThresholdOverridesUsedResult{Overrides: overrides}, nil
}

// InvalidatePipelineDomainThresholdOverrides marks active overrides unusable by
// ID with a free-form reason. Missing IDs and already terminal rows are ignored.
func InvalidatePipelineDomainThresholdOverrides(ctx context.Context, db pgConn, args InvalidatePipelineDomainThresholdOverridesArgs) (*InvalidatePipelineDomainThresholdOverridesResult, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("invalidate pipeline domain threshold overrides: %w", err))
	}
	if len(args.OverrideIDs) == 0 {
		return &InvalidatePipelineDomainThresholdOverridesResult{}, nil
	}
	invalidatedAt := args.InvalidatedAt
	if invalidatedAt.IsZero() {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("invalidate pipeline domain threshold overrides: invalidated_at is required"))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("invalidate pipeline domain threshold overrides: %w", err)
	}
	registered, err := requireRegisteredPipeline(ctx, db, tenantUUID, args.Scope, pipelineDomainThresholdOverrideValidationError)
	if err != nil {
		return nil, fmt.Errorf("invalidate pipeline domain threshold overrides: %w", err)
	}
	overrides, err := invalidatePipelineDomainThresholdOverrides(ctx, db, tenantUUID, pipelineDomainThresholdOverrideInvalidationArgs{
		mode:          pipelineDomainThresholdOverrideInvalidationByIDs,
		scope:         args.Scope,
		overrideIDs:   args.OverrideIDs,
		invalidatedAt: invalidatedAt,
		reason:        strings.TrimSpace(args.InvalidatedReason),
	})
	if err != nil {
		return nil, err
	}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	return &InvalidatePipelineDomainThresholdOverridesResult{Overrides: overrides}, nil
}

// InvalidateActivePipelineDomainThresholdOverridesForDomains marks every active
// override for the named domains unusable. Reset uses this so old approvals do
// not survive a fresh domain run.
func InvalidateActivePipelineDomainThresholdOverridesForDomains(ctx context.Context, db pgConn, args InvalidateActivePipelineDomainThresholdOverridesForDomainsArgs) (*InvalidateActivePipelineDomainThresholdOverridesForDomainsResult, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("invalidate active pipeline domain threshold overrides for domains: %w", err))
	}
	domainNames := normalizeStringList(args.DomainNames)
	if len(domainNames) == 0 {
		return &InvalidateActivePipelineDomainThresholdOverridesForDomainsResult{}, nil
	}
	invalidatedAt := args.InvalidatedAt
	if invalidatedAt.IsZero() {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("invalidate active pipeline domain threshold overrides for domains: invalidated_at is required"))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("invalidate active pipeline domain threshold overrides for domains: %w", err)
	}
	registered, err := requireRegisteredPipeline(ctx, db, tenantUUID, args.Scope, pipelineDomainThresholdOverrideValidationError)
	if err != nil {
		return nil, fmt.Errorf("invalidate active pipeline domain threshold overrides for domains: %w", err)
	}
	overrides, err := invalidatePipelineDomainThresholdOverrides(ctx, db, tenantUUID, pipelineDomainThresholdOverrideInvalidationArgs{
		mode:          pipelineDomainThresholdOverrideInvalidationByDomains,
		scope:         args.Scope,
		domainNames:   domainNames,
		invalidatedAt: invalidatedAt,
		reason:        strings.TrimSpace(args.InvalidatedReason),
	})
	if err != nil {
		return nil, err
	}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	return &InvalidateActivePipelineDomainThresholdOverridesForDomainsResult{Overrides: overrides}, nil
}

// -----------------------------------------------------------------------------
// Readers
// -----------------------------------------------------------------------------

// GetPipelineEligibleNodesFilter returns the persisted active eligible-node
// filter for a pipeline scope. It does not synthesize defaults; callers that
// still need legacy config fallback should treat an empty NodeIDFilter as no row.
func GetPipelineEligibleNodesFilter(ctx context.Context, db pgConn, args GetPipelineEligibleNodesFilterArgs) (*GetPipelineEligibleNodesFilterResult, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("get pipeline eligible nodes filter: %w", err)
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pipeline eligible nodes filter: %w", err)
	}
	row, err := getLatestPipelineEligibleNodesFilter(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline eligible nodes filter: %w", err)
	}
	if row == nil {
		return &GetPipelineEligibleNodesFilterResult{}, nil
	}
	return &GetPipelineEligibleNodesFilterResult{
		NodeIDFilter: row.NodeIDFilter,
	}, nil
}

// GetActivePipelineDomainThresholdOverrides returns all currently usable domain
// threshold overrides for a registered pipeline scope. Pipeline ticks should
// read once at startup, then consume IDs they actually apply.
func GetActivePipelineDomainThresholdOverrides(ctx context.Context, db pgConn, args GetActivePipelineDomainThresholdOverridesArgs) (*GetActivePipelineDomainThresholdOverridesResult, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("get active pipeline domain threshold overrides: %w", err))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get active pipeline domain threshold overrides: %w", err)
	}
	overrides, err := getActivePipelineDomainThresholdOverrides(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, err
	}
	registered, err := specPhases(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, err
	}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	return &GetActivePipelineDomainThresholdOverridesResult{Overrides: overrides}, nil
}

// GetLatestPipelineDomainThresholdOverridesForDomain returns the latest
// lifecycle state for each phase in one domain. Pipeline decisions must
// continue to use GetActivePipelineDomainThresholdOverrides.
func GetLatestPipelineDomainThresholdOverridesForDomain(ctx context.Context, db pgConn, args GetLatestPipelineDomainThresholdOverridesForDomainArgs) (*GetLatestPipelineDomainThresholdOverridesForDomainResult, error) {
	const errPrefix = "get latest pipeline domain threshold overrides for domain"
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: %w", errPrefix, err))
	}
	domainName := strings.TrimSpace(args.DomainName)
	if domainName == "" {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("%s: domain_name is required", errPrefix))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	overrides, err := getLatestPipelineDomainThresholdOverridesForDomain(ctx, db, tenantUUID, args.Scope, domainName)
	if err != nil {
		return nil, err
	}
	registered, err := specPhases(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, err
	}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	return &GetLatestPipelineDomainThresholdOverridesForDomainResult{Overrides: overrides}, nil
}

// GetPipelineDomainThresholdOverride returns one approval, including terminal
// lifecycle fields. A nil result means the ID is absent from this tenant and
// pipeline scope.
func GetPipelineDomainThresholdOverride(ctx context.Context, db pgConn, args GetPipelineDomainThresholdOverrideArgs) (*PipelineDomainThresholdOverride, error) {
	if err := args.Scope.Validate(); err != nil {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("get pipeline domain threshold override: %w", err))
	}
	if args.OverrideID <= 0 {
		return nil, pipelineDomainThresholdOverrideValidationError(fmt.Errorf("get pipeline domain threshold override: override ID must be positive"))
	}
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pipeline domain threshold override: %w", err)
	}
	override, err := getPipelineDomainThresholdOverride(ctx, db, tenantUUID, args.Scope, args.OverrideID)
	if err != nil || override == nil {
		return override, err
	}
	registered, err := specPhases(ctx, db, tenantUUID, args.Scope)
	if err != nil {
		return nil, err
	}
	overrides := []PipelineDomainThresholdOverride{*override}
	annotateDanglingPipelineDomainThresholdOverrides(args.Scope, registered, overrides)
	*override = overrides[0]
	return override, nil
}

// annotateDanglingPipelineDomainThresholdOverrides sets Dangling on every override:
// the stored phase is no longer in the scope's spec, or its current scope level
// no longer matches the scope_level stored at write time. Every function in this file
// that returns existing override rows to a caller -- Starlark or HTTP -- calls this
// before returning, so dangling status is surfaced everywhere an override is read, never
// silently matched or deleted. Create skips it: its rows take their scope_level from the
// same spec phases moments earlier, so none can dangle. It takes the spec phases rather
// than reading them so a writer reads the spec before its write: a read after the commit
// could fail and report a committed write as failed, and the retry would write it twice
func annotateDanglingPipelineDomainThresholdOverrides(scope PipelineScope, registered []SpecPhase, overrides []PipelineDomainThresholdOverride) {
	// rows filed before the registry existed outlive it for a scope that has
	// not ticked since, and there is no spec yet to judge them against
	if registered == nil {
		return
	}
	for i := range overrides {
		level, levelErr := specPhaseLevel(scope, registered, overrides[i].Phase)
		overrides[i].Dangling = levelErr != nil || level != overrides[i].ScopeLevel
	}
}

// GetNodeState reads the current projection row for a node, scoped to the tenant resolved from context
func GetNodeState(ctx context.Context, db pgConn, datacenterNodeID string, scope PipelineScope) (*NodeState, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get node state (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	if scopeErr := scope.Validate(); scopeErr != nil {
		return nil, fmt.Errorf("get node state (datacenter_node_id=%s): %w", datacenterNodeID, scopeErr)
	}
	query := `
		SELECT datacenter_node_id, tenant_uuid, script_name, entrypoint_name, hostname, domain_name, rack_name,
			current_phase, current_phase_status, current_test_workflow_name,
			current_screentest_orchestration_id, next_step, last_transition_id, last_transition_at, updated_at
		FROM screentest_pipeline_node_state
		WHERE datacenter_node_id = @datacenter_node_id
			AND tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
	`
	rows, err := db.Query(ctx, query, pgx.NamedArgs{
		"datacenter_node_id": datacenterNodeID,
		"tenant_uuid":        tenantUUID,
		"script_name":        scope.ScriptName,
		"entrypoint_name":    scope.EntrypointName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get node state (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	defer rows.Close()

	state, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[NodeState])
	if err != nil {
		return nil, fmt.Errorf("failed to collect node state row (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	return &state, nil
}

// getNodeStatesForUpdate reads the projection rows for a set of nodes in one query and holds a
// row lock on each until the transaction ends. The reset needs the lock: a pipeline tick landing
// between the cutoff decision and its commit would record a pass that the cutoff then hides, so
// the next tick reruns a test that had already succeeded. Nodes with no projection row are simply
// absent from the map — a row that does not exist cannot be locked, and the reset has nothing to
// flip for it.
func getNodeStatesForUpdate(ctx context.Context, db pgConn, datacenterNodeIDs []string, scope PipelineScope) (map[string]NodeState, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get node states for update: %w", err)
	}
	if scopeErr := scope.Validate(); scopeErr != nil {
		return nil, fmt.Errorf("get node states for update: %w", scopeErr)
	}
	states := make(map[string]NodeState, len(datacenterNodeIDs))
	if len(datacenterNodeIDs) == 0 {
		return states, nil
	}

	// Ordering the rows keeps concurrent resets that overlap on nodes from deadlocking.
	rows, err := db.Query(ctx, `
		SELECT datacenter_node_id, tenant_uuid, script_name, entrypoint_name, hostname, domain_name, rack_name,
			current_phase, current_phase_status, current_test_workflow_name,
			current_screentest_orchestration_id, next_step, last_transition_id, last_transition_at, updated_at
		FROM screentest_pipeline_node_state
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND datacenter_node_id = ANY(@datacenter_node_ids)
		ORDER BY datacenter_node_id
		FOR UPDATE`,
		pgx.NamedArgs{
			"tenant_uuid":         tenantUUID,
			"script_name":         scope.ScriptName,
			"entrypoint_name":     scope.EntrypointName,
			"datacenter_node_ids": datacenterNodeIDs,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to get node states for update: %w", err)
	}
	defer rows.Close()

	collected, err := pgx.CollectRows(rows, pgx.RowToStructByName[NodeState])
	if err != nil {
		return nil, fmt.Errorf("failed to collect node state rows: %w", err)
	}
	for _, state := range collected {
		states[state.DatacenterNodeID] = state
	}
	return states, nil
}

// NodeLastTransition combines a node's current state projection with the
// transition that projection currently points at.
type NodeLastTransition struct {
	DatacenterNodeID   string             `db:"datacenter_node_id"`
	CurrentPhase       PhaseType          `db:"current_phase"`
	CurrentPhaseStatus PhaseStatusType    `db:"current_phase_status"`
	NextStep           PhaseType          `db:"next_step"`
	TransitionType     NodeTransitionType `db:"transition_type"`
	ReasonCode         ReasonCodeType     `db:"reason_code"`
	Reason             *string            `db:"reason"`
	// CreatedAt is the referenced transition's timestamp, not the projection's update time.
	CreatedAt time.Time `db:"created_at"`
	// PassedPhases lists the phases with a PHASE_PASSED transition row under
	// the same cutoffs that admit the story itself; the single current story
	// cannot say whether an earlier phase's verdict already landed
	PassedPhases []PhaseType `db:"passed_phases"`
}

// ProdReadiness is a node's standing with the pipeline: cleared for production,
// still working through the phases, or stopped and waiting on a human.
type ProdReadiness string

const (
	ProdReadinessReady    ProdReadiness = "READY"
	ProdReadinessTesting  ProdReadiness = "TESTING"
	ProdReadinessNotReady ProdReadiness = "NOT_READY"
)

// ProdReadiness reports whether the pipeline has cleared this node for
// production, is still working on it, or has stopped.
//
// Reaching the healthy reservation is READY. Routing to unhealthy or breakfix
// is NOT_READY. Everything else means work is still in progress, so a node
// partway through a phase reads as TESTING, not as a failure.
//
// Three transitions are ambiguous, and each checks next_step — the phase the
// pipeline picked for this node next:
//
//   - EXCLUDED sets next_step to the phase the node was excluded from, meaning
//     it sits out that phase this run. A different phase means it moved on.
//   - PHASE_SKIPPED sets next_step to the phase it will retry, so any phase
//     means another attempt is coming.
//   - PHASE_CANCELED clears next_step, which is always the end.
func (n NodeLastTransition) ProdReadiness() ProdReadiness {
	// The column defaults to 'NONE' and the Go zero value is "". A node cannot
	// run either one, so neither counts as a real next phase.
	hasNextPhase := n.NextStep.Valid() && n.NextStep != PhaseNone
	switch n.TransitionType {
	case NodeTransitionMovedToHealthy:
		return ProdReadinessReady
	case NodeTransitionRoutedToUnhealthy, NodeTransitionRoutedToBreakfix:
		return ProdReadinessNotReady
	case NodeTransitionExcluded:
		if hasNextPhase && n.NextStep != n.CurrentPhase {
			return ProdReadinessTesting
		}
		return ProdReadinessNotReady
	case NodeTransitionPhaseCanceled, NodeTransitionPhaseSkipped:
		if hasNextPhase {
			return ProdReadinessTesting
		}
		return ProdReadinessNotReady
	default:
		return ProdReadinessTesting
	}
}

// GetNodeLastTransitionsArgs names whose recorded stories to read and
// whether reset cutoffs hide them.
type GetNodeLastTransitionsArgs struct {
	Scope             PipelineScope
	DatacenterNodeIDs []string
	// ApplyResets hides a projection whose transition predates the node's newest
	// reset cutoff, pipeline-wide or test-targeted — the same epoch rule the status
	// reads apply. The engine's evidence read requires it: a story a reset disowned
	// must not re-enter its decisions
	ApplyResets bool
	// IncludePassedPhases is opt-in (zero value false): only callers that
	// set it pay for the pass-verdict set's lateral join
	IncludePassedPhases bool
	// TransitionTypes replaces each node's current transition with its latest
	// one of these types, so a later row of another type does not hide it;
	// nodes with none are absent. Empty reads the current projection
	TransitionTypes []NodeTransitionType
}

// LatestHandoffArgs selects the routing record used to pick up a returning host.
// A later hold or wait can update the projection while breakfix still owns it.
func LatestHandoffArgs(scope PipelineScope, nodeIDs []string) GetNodeLastTransitionsArgs {
	return GetNodeLastTransitionsArgs{
		Scope: scope, DatacenterNodeIDs: nodeIDs, ApplyResets: true,
		TransitionTypes: []NodeTransitionType{
			NodeTransitionRoutedToBreakfix, NodeTransitionRoutedToUnhealthy,
			NodeTransitionMovedToHealthy, NodeTransitionMovedToNextPhaseReservation,
		},
	}
}

// GetNodeLastTransitions returns, for each given datacenter node ID with a
// state row in scope, that current state and the transition its projection
// points at. Nodes without a state row (never seen by the pipeline, or reset)
// are absent from the result.
//
// With ApplyResets, any cutoff newer than the referenced transition hides the
// row, so a story the reset forgot reads as no story even when the projection
// row outlived the state clear. Test-targeted cutoffs count the same as
// pipeline-wide ones: a story is the node's single current narrative, and a
// reset that reopens any of the node's work makes an older narrative stale —
// matching a test to the transition's phase would need the spec, and would
// only preserve a story the relaunch is about to walk back anyway.
func GetNodeLastTransitions(ctx context.Context, db pgConn, args GetNodeLastTransitionsArgs) ([]NodeLastTransition, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get node last transitions: %w", err)
	}
	if scopeErr := args.Scope.Validate(); scopeErr != nil {
		return nil, fmt.Errorf("get node last transitions: %w", scopeErr)
	}
	passedPhasesColumn := "'{}'::text[] AS passed_phases"
	if args.IncludePassedPhases {
		passedPhasesColumn = "COALESCE(pv.passed_phases, '{}') AS passed_phases"
	}
	query := `
		SELECT ns.datacenter_node_id, ns.current_phase, ns.current_phase_status, ns.next_step,
			t.transition_type, t.reason_code, t.reason, t.created_at,
			` + passedPhasesColumn + `
		FROM screentest_pipeline_node_state AS ns
	`
	transitionTypes := make([]string, len(args.TransitionTypes))
	for i, transitionType := range args.TransitionTypes {
		transitionTypes[i] = string(transitionType)
	}
	// Legacy resets invalidate the whole recorded story. A phase reset
	// disowns only transitions in the phases whose tests it cleared.
	visibleAfterPhaseReset := func(alias string) string {
		if !args.ApplyResets {
			return ""
		}
		return fmt.Sprintf(` AND NOT EXISTS (
			SELECT 1 FROM screentest_pipeline_resets pr
			WHERE pr.tenant_uuid = ns.tenant_uuid AND pr.script_name = ns.script_name
				AND pr.entrypoint_name = ns.entrypoint_name AND pr.datacenter_node_id = ns.datacenter_node_id
				AND pr.reset_phase = %[1]s.phase AND pr.reset_at > %[1]s.created_at)`, alias)
	}
	if len(transitionTypes) > 0 {
		query += `
		JOIN LATERAL (
			SELECT lt.* FROM screentest_pipeline_node_transitions AS lt
			WHERE lt.tenant_uuid = ns.tenant_uuid
				AND lt.script_name = ns.script_name
				AND lt.entrypoint_name = ns.entrypoint_name
				AND lt.datacenter_node_id = ns.datacenter_node_id
				AND lt.transition_type::text = ANY(@transition_types::text[])
			ORDER BY lt.created_at DESC, lt.id DESC
			LIMIT 1
		) AS t ON true
		`
	} else {
		query += `
		JOIN screentest_pipeline_node_transitions AS t
			ON t.id = ns.last_transition_id
			AND t.tenant_uuid = ns.tenant_uuid
		`
	}
	if args.ApplyResets {
		query += `
		LEFT JOIN (
			SELECT datacenter_node_id, MAX(reset_at) AS last_reset_at
			FROM screentest_pipeline_resets
			WHERE tenant_uuid = @tenant_uuid
				AND script_name = @script_name
				AND entrypoint_name = @entrypoint_name
				AND datacenter_node_id = ANY(@datacenter_node_ids::text[])
				AND reset_phase IS NULL
			GROUP BY datacenter_node_id
		) r ON r.datacenter_node_id = ns.datacenter_node_id
		`
	}
	if args.IncludePassedPhases {
		// the pass-verdict set rides the same cutoffs as the story: a reset that
		// disowns the story disowns its verdicts too, so a rerun's first pass row
		// reads as a first write again
		passedCutoffs := ""
		if args.ApplyResets {
			passedCutoffs += `
				  AND pv_t.created_at >= COALESCE(r.last_reset_at, '-infinity'::timestamptz)`
		}
		query += `
			LEFT JOIN LATERAL (
				SELECT array_agg(DISTINCT pv_t.phase::text) AS passed_phases
				FROM screentest_pipeline_node_transitions AS pv_t
				WHERE pv_t.tenant_uuid = @tenant_uuid
				  AND pv_t.script_name = @script_name
				  AND pv_t.entrypoint_name = @entrypoint_name
				  AND pv_t.datacenter_node_id = ns.datacenter_node_id
				  AND pv_t.transition_type = 'PHASE_PASSED'` + passedCutoffs + visibleAfterPhaseReset("pv_t") + `
			) AS pv ON true
		`
	}
	query += `
		WHERE ns.tenant_uuid = @tenant_uuid
			AND ns.script_name = @script_name
			AND ns.entrypoint_name = @entrypoint_name
			AND ns.datacenter_node_id = ANY(@datacenter_node_ids::text[])
	`
	if args.ApplyResets {
		query += `
			AND t.created_at >= COALESCE(r.last_reset_at, '-infinity'::timestamptz)
		` + visibleAfterPhaseReset("t")
	}
	rows, err := db.Query(ctx, query, pgx.NamedArgs{
		"tenant_uuid":         tenantUUID,
		"script_name":         args.Scope.ScriptName,
		"entrypoint_name":     args.Scope.EntrypointName,
		"datacenter_node_ids": args.DatacenterNodeIDs,
		"transition_types":    transitionTypes,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get node last transitions: %w", err)
	}
	defer rows.Close()

	transitions, err := pgx.CollectRows(rows, pgx.RowToStructByName[NodeLastTransition])
	if err != nil {
		return nil, fmt.Errorf("failed to collect node last transitions: %w", err)
	}
	return transitions, nil
}

// GetNodeTransitions reads the audit trail for a node in chronological order, scoped to the
// tenant resolved from context and to the supplied pipeline identity (script_name,
// entrypoint_name)
func GetNodeTransitions(ctx context.Context, db pgConn, datacenterNodeID string, scope PipelineScope) ([]NodeTransition, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get node transitions (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	if scopeErr := scope.Validate(); scopeErr != nil {
		return nil, fmt.Errorf("get node transitions (datacenter_node_id=%s): %w", datacenterNodeID, scopeErr)
	}
	query := `
		SELECT t.id, t.tenant_uuid, t.pipeline_run_id, t.script_name, t.entrypoint_name, t.datacenter_node_id, t.hostname, t.domain_name, t.rack_name,
		t.transition_type, t.from_reservation, t.to_reservation, t.phase, t.test_workflow_name,
		t.screentest_orchestration_id, t.reason_code, t.reason, t.created_by, t.created_at
		FROM screentest_pipeline_node_transitions AS t
		WHERE t.datacenter_node_id = @datacenter_node_id
			AND t.tenant_uuid = @tenant_uuid
			AND t.script_name = @script_name
			AND t.entrypoint_name = @entrypoint_name
		ORDER BY t.created_at ASC, t.id ASC
	`

	rows, err := db.Query(ctx, query, pgx.NamedArgs{
		"datacenter_node_id": datacenterNodeID,
		"tenant_uuid":        tenantUUID,
		"script_name":        scope.ScriptName,
		"entrypoint_name":    scope.EntrypointName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get node transitions (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	defer rows.Close()
	transitions, err := pgx.CollectRows(rows, pgx.RowToStructByName[NodeTransition])
	if err != nil {
		return nil, fmt.Errorf("failed to collect node transitions (datacenter_node_id=%s): %w", datacenterNodeID, err)
	}
	return transitions, nil
}

// NodeActivityWindowDays bounds every recency check NodeActivityPredicateSQL makes: how long
// since the row's own last activity, and how long since any other node last transitioned on
// the same domain. A row only ages out once it's stale on all three signals -- recency,
// registry-current, and domain-activity -- not just one.
const NodeActivityWindowDays = 10 // days

// NodeActivityPredicateSQL is the one definition of "active" shared by node_live (this file)
// and the touchless log's domain_status=active filter (screentest_ui_touchless_log.go): a row
// counts as active if it has recent activity of its own, its node is still current in the
// registry, or another row on the same domain has recent activity -- so a domain still worth
// an operator's attention doesn't lose a quiet row just because that one row went stale.
// hostnameExpr/domainNameExpr/activityAtExpr are the caller's column references (e.g.
// "ns.hostname" for a node_state row, "t.hostname" for a node_transitions row) -- the
// predicate structure is identical either way, only the source columns differ. Callers must
// bind @tenant_uuid, @script_name, @entrypoint_name, and @node_activity_window_days.
func NodeActivityPredicateSQL(hostnameExpr, domainNameExpr, activityAtExpr string) string {
	return fmt.Sprintf(`(
		%s >= NOW() - MAKE_INTERVAL(days => @node_activity_window_days)
		OR EXISTS (
			SELECT 1 FROM datacenter_nodes dn
			WHERE dn.tenant_uuid = @tenant_uuid
				AND dn.hostname = %s
				AND dn.sync_status = 'current'
		)
		OR (%s IS NOT NULL AND EXISTS (
			SELECT 1 FROM screentest_pipeline_node_transitions t2
			WHERE t2.tenant_uuid = @tenant_uuid
				AND t2.script_name = @script_name
				AND t2.entrypoint_name = @entrypoint_name
				AND t2.domain_name = %s
				AND t2.created_at >= NOW() - MAKE_INTERVAL(days => @node_activity_window_days)
		))
	)`, activityAtExpr, hostnameExpr, domainNameExpr, domainNameExpr)
}

// classifiedNodeStatePhaseCTE derives effective_phase for every tracked node: the phase
// bucket a node's projection currently attributes it to. Shared by every phase-activity read
// path so the classification rules live in one place.
//
// A node is ready for a phase when DISCOVERED there, or PASSED the prior phase with a
// non-NONE next_step. Running means IN_PROGRESS. next_step = NONE always means terminally
// excluded (pipeline finished, routed to breakfix, no path forward); FAILED/ERRORED only
// count as "stuck at this phase" when next_step still equals current_phase.
//
// Relies on a writer invariant: a cross-reservation PHASE_PASSED is always followed by
// MOVED_TO_NEXT_PHASE_RESERVATION in the same tick, so any PASSED row that survives to read
// time is by construction a same-reservation logical readiness.
var classifiedNodeStatePhaseCTE = `
	WITH classified AS (
		SELECT
			ns.datacenter_node_id,
			ns.hostname,
			ns.current_phase_status,
			ns.current_screentest_orchestration_id,
			CASE
				WHEN ns.current_phase_status IN (@status_discovered, @status_in_progress)
					AND ns.current_phase != @phase_none THEN ns.current_phase::text
				WHEN ns.current_phase_status = @status_passed
					AND ns.next_step != @phase_none THEN ns.next_step::text
				WHEN ns.current_phase_status IN (@status_failed, @status_errored)
					AND ns.current_phase != @phase_none
					AND ns.next_step = ns.current_phase THEN ns.current_phase::text
				WHEN ns.current_phase_status = @status_skipped
					AND ns.next_step != @phase_none THEN ns.next_step::text
			END AS effective_phase,
			-- A decommissioned node stops producing transitions, so its node_state row would
			-- otherwise sit at its last phase forever. node_live ages it out via the shared
			-- "active" predicate. Checking sync_status here is safe even though the pipeline
			-- graph's own liveness check avoids it (see touchlessNodeRegistryRefs): that check
			-- has no recency fallback, so a registry-sync race can drop a live node; here the
			-- recency clause already covers any actively-transitioning node long before the
			-- race window could matter.
			` + NodeActivityPredicateSQL("ns.hostname", "ns.domain_name", "ns.last_transition_at") + ` AS node_live
		FROM screentest_pipeline_node_state AS ns
		WHERE ns.tenant_uuid     = @tenant_uuid
			AND ns.script_name     = @script_name
			AND ns.entrypoint_name = @entrypoint_name
			AND ns.hostname IS NOT NULL
	)
`

// PlacedPredicate is a platform's "still placed" check, which the reads embed
// as SQL so the store never needs to know where a platform keeps its placement.
//
// PlacedSQL returns a boolean SQL expression over exactly hostnameExpr, the
// node's hostname, and bindingExpr, the binding the node should be placed at
// (SQL NULL when a read has no binding to check), true while the node is still
// placed there. The expression must filter by tenant with the store's
// @tenant_uuid argument, and the names Args returns must be unique to the
// implementation, by a prefix, so they cannot collide with the store's own
type PlacedPredicate interface {
	PlacedSQL(hostnameExpr, bindingExpr string) string
	// Args are the named arguments the expression reads besides @tenant_uuid
	Args() map[string]any
	// Validate refuses a placement the expression cannot check, such as one
	// that reads the binding but has no phase bindings to read it from, which
	// would otherwise read every node as gone
	Validate(phaseBindings map[PhaseType]string) error
}

// AlwaysPlaced is the predicate of a platform that leaves no placement of its
// own to check: a node counts off its last record alone
var AlwaysPlaced PlacedPredicate = alwaysPlaced{}

type alwaysPlaced struct{}

func (alwaysPlaced) PlacedSQL(string, string) string     { return "TRUE" }
func (alwaysPlaced) Args() map[string]any                { return nil }
func (alwaysPlaced) Validate(map[PhaseType]string) error { return nil }

// ErrPlacementUnset refuses a placement with no predicate: an unset placement
// must never quietly read as unchecked, so a platform with no check states
// AlwaysPlaced
var ErrPlacementUnset = errors.New("placement has no placed predicate; a platform with no check states pipeline.AlwaysPlaced")

// Placement is the one "still placed" check every read applies, and what the
// check needs
type Placement struct {
	Predicate PlacedPredicate
	// PhaseBindings is each phase's role binding, for the phase reads; a phase
	// absent from a non-empty map is dropped from them, since there is nothing
	// to check it against. Empty, the phase reads take every phase
	PhaseBindings map[PhaseType]string
}

func (p Placement) validate() error {
	if p.Predicate == nil {
		return ErrPlacementUnset
	}
	return p.Predicate.Validate(p.PhaseBindings)
}

// addPlacementArgs validates placement and adds its predicate's arguments to
// args, which must already hold the read's own: a name both use would
// silently rebind the read's argument
func addPlacementArgs(placement Placement, args pgx.NamedArgs) error {
	if err := placement.validate(); err != nil {
		return err
	}
	for name, value := range placement.Predicate.Args() {
		if _, taken := args[name]; taken {
			return fmt.Errorf("placement argument %q collides with the read's own", name)
		}
		args[name] = value
	}
	return nil
}

// verifiedNodeStateCTE extends classified with placed per row from the
// placement's predicate, checked at the binding of the row's effective phase,
// and adds the arguments it reads to args
func verifiedNodeStateCTE(placement Placement, args pgx.NamedArgs) (string, error) {
	if len(placement.PhaseBindings) == 0 {
		if err := addPlacementArgs(placement, args); err != nil {
			return "", err
		}
		return `,
		verified AS (
			SELECT c.*, ` + placement.Predicate.PlacedSQL("c.hostname", "NULL") + ` AS placed
			FROM classified AS c
		)
	`, nil
	}
	args["phases"], args["phase_bindings"] = phaseBindingArgs(placement.PhaseBindings)
	if err := addPlacementArgs(placement, args); err != nil {
		return "", err
	}
	placed := placement.Predicate.PlacedSQL("c.hostname", "pb.binding")
	return `,
		phase_bindings AS (
			SELECT
				unnest(@phases::text[]) AS phase,
				unnest(@phase_bindings::text[]) AS binding
		),
		verified AS (
			SELECT c.*, ` + placed + ` AS placed
			FROM classified AS c
			JOIN phase_bindings AS pb ON pb.phase = c.effective_phase
		)
	`, nil
}

// phaseActivityAggregateSelect buckets verified rows by effective_phase and status. placed is
// always TRUE when the placement is unchecked, so missing_* is empty there without a separate
// query.
const phaseActivityAggregateSelect = `
	SELECT
		c.effective_phase                                                                                       AS phase,
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status IN (@status_discovered, @status_passed) AND c.placed), '{}') AS ready_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status IN (@status_discovered, @status_passed) AND c.placed), '{}') AS ready_datacenter_node_ids,
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_in_progress AND c.placed), '{}') AS running_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_in_progress AND c.placed), '{}') AS running_datacenter_node_ids,
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_failed AND c.placed), '{}') AS failed_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_failed AND c.placed), '{}') AS failed_datacenter_node_ids,
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_errored AND c.placed), '{}') AS errored_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_errored AND c.placed), '{}') AS errored_datacenter_node_ids,
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_skipped AND c.placed), '{}') AS skipped_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE c.current_phase_status = @status_skipped AND c.placed), '{}') AS skipped_datacenter_node_ids,
		-- node_live-gated to match GetPipelineOverviewStats' missing_count -- otherwise the
		-- log's is_missing filter would show nodes the MISSING tile has already aged out.
		COALESCE(ARRAY_AGG(c.hostname ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE NOT c.placed AND c.node_live), '{}') AS missing_hostnames,
		COALESCE(ARRAY_AGG(c.datacenter_node_id ORDER BY c.hostname, c.datacenter_node_id) FILTER (WHERE NOT c.placed AND c.node_live), '{}') AS missing_datacenter_node_ids,
		COALESCE(
			AVG(EXTRACT(EPOCH FROM (now() - sr.started_at)))
				FILTER (WHERE c.current_phase_status = @status_in_progress AND c.placed),
			0
		)                                                                                                     AS avg_running_seconds
`

// GetPhaseActivityInfo returns per-phase node IDs bucketed by status.
//
// A checked placement also requires each node to still be placed where its bucketed phase
// runs, so a node that left without the pipeline observing the move (e.g. run manually,
// outside the pipeline) moves to Missing instead of still showing ready/running off a stale
// row. An unchecked placement buckets straight from the node_state projection.
func GetPhaseActivityInfo(ctx context.Context, db pgConn, scope PipelineScope, placement Placement) ([]PhaseActivityInfo, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get phase activity info: %w", err)
	}
	if validateErr := scope.Validate(); validateErr != nil {
		return nil, fmt.Errorf("get phase activity info: %w", validateErr)
	}

	args := pgx.NamedArgs{
		"tenant_uuid":               tenantUUID,
		"script_name":               scope.ScriptName,
		"entrypoint_name":           scope.EntrypointName,
		"status_discovered":         PhaseStatusDiscovered,
		"status_in_progress":        PhaseStatusInProgress,
		"status_passed":             PhaseStatusPassed,
		"status_failed":             PhaseStatusFailed,
		"status_errored":            PhaseStatusErrored,
		"status_skipped":            PhaseStatusSkipped,
		"phase_none":                PhaseNone,
		"node_activity_window_days": NodeActivityWindowDays,
	}

	verified, err := verifiedNodeStateCTE(placement, args)
	if err != nil {
		return nil, fmt.Errorf("get phase activity info: %w", err)
	}
	query := classifiedNodeStatePhaseCTE + verified + phaseActivityAggregateSelect + `
		FROM verified AS c
		LEFT JOIN screentest_runs sr ON c.current_screentest_orchestration_id = sr.run_id
		WHERE c.effective_phase IS NOT NULL
		GROUP BY c.effective_phase
		ORDER BY c.effective_phase
	`

	rows, err := db.Query(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to get phase activity info: %w", err)
	}
	defer rows.Close()
	info, err := pgx.CollectRows(rows, pgx.RowToStructByName[PhaseActivityInfo])
	if err != nil {
		return nil, fmt.Errorf("failed to collect phase activity info: %w", err)
	}
	return info, nil
}

// PipelineOverviewStats holds aggregated metrics for the touchless pipeline overview bar.
// Derived rate fields are computed here so callers are pure pass-throughs.
// All label and unit strings are pre-formatted from the window duration constants so the
// frontend never assembles units from raw numbers — changing a window requires no frontend edits.
// RateUnit is the single canonical rate unit for all rate fields (throughput, averages).
type PipelineOverviewStats struct {
	ShortWindowLabel  string  `json:"shortWindowLabel"`
	LongWindowLabel   string  `json:"longWindowLabel"`
	RateUnit          string  `json:"rateUnit"`
	InPipelineCount   int64   `json:"inPipelineCount"`
	InPipelineRunning int64   `json:"inPipelineRunning"`
	ThroughputCount   int64   `json:"throughputCount"`
	ThroughputRate    float64 `json:"throughputRate"`
	ThroughputAvg     float64 `json:"throughputAvg"`
	// FailureRate is unhealthy / (healthy + unhealthy) over the short window. Breakfix
	// routings are excluded from both sides: a node in breakfix hasn't reached a final
	// outcome yet, so counting it would double-count it once it later resolves to
	// healthy or unhealthy.
	FailureRate      float64 `json:"failureRate"`
	AvgCycleSeconds  float64 `json:"avgCycleSeconds"`
	P95CycleSeconds  float64 `json:"p95CycleSeconds"`
	PrevCycleSeconds float64 `json:"prevCycleSeconds"`
	BreakfixCount    int64   `json:"breakfixCount"`
	BreakfixAvg      float64 `json:"breakfixAvg"`
	UnhealthyCount   int64   `json:"unhealthyCount"`
	// MissingCount is always 0 unless the placement is checked; see GetPhaseActivityInfo.
	MissingCount int64 `json:"missingCount"`
}

// GetPipelineOverviewStatsArgs parameterises GetPipelineOverviewStats.
type GetPipelineOverviewStatsArgs struct {
	Scope PipelineScope
	Now   time.Time
	// Optional; see GetPhaseActivityInfo. A checked placement gates in_pipeline_count/running
	// on live placement too, so this stat can't drift the same way Ready used to.
	Placement Placement
	// EntryPhase is the pipeline's first phase, where cycle time starts; required,
	// since the pipeline's phases come from its spec
	EntryPhase PhaseType
}

// shortWindow and longWindow define the two aggregation windows for the pipeline overview bar.
//
// short = the "recent activity" window: per-count stats (throughput, breakfix, unhealthy).
// long  = the "trend" window: daily averages and cycle-time baseline.
//
// All labels, rate divisors, and SQL cutoffs are derived from these durations, so changing
// either value requires no edits elsewhere.
const (
	shortWindow = 24 * time.Hour
	longWindow  = 7 * 24 * time.Hour
)

// GetPipelineOverviewStats returns aggregate pipeline health metrics in one round-trip.
// AvgCycleSeconds is the mean over completed nodes in the long window; P95CycleSeconds is the
// 95th percentile over the same set, so a stuck tail of nodes shows up even when it's too small
// to move the mean.
func GetPipelineOverviewStats(ctx context.Context, db pgConn, args GetPipelineOverviewStatsArgs) (*PipelineOverviewStats, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pipeline overview stats: %w", err)
	}
	if validateErr := args.Scope.Validate(); validateErr != nil {
		return nil, fmt.Errorf("get pipeline overview stats: %w", validateErr)
	}
	if args.EntryPhase == "" {
		return nil, fmt.Errorf("get pipeline overview stats: no entry phase to measure cycle time from")
	}

	cutoffShort := args.Now.Add(-shortWindow)
	cutoffLong := args.Now.Add(-longWindow)
	cutoffPrev := args.Now.Add(-2 * longWindow) // start of the prior period: [now-2×long, now-long)

	// Single multi-CTE query so all aggregates are consistent to the same snapshot.
	// pipeline_state shares classified/verified with GetPhaseActivityInfo, so "in pipeline"
	// means exactly what the graph shows -- one classification and one placement check, not
	// separately maintained copies.
	//
	// Cycle time uses the latest PHASE_STARTED(entry phase) before each MOVED_TO_HEALTHY to
	// handle nodes that reset and re-entered mid-pipeline.
	queryArgs := pgx.NamedArgs{
		"tenant_uuid":               tenantUUID,
		"script_name":               args.Scope.ScriptName,
		"entrypoint_name":           args.Scope.EntrypointName,
		"cutoff_short":              cutoffShort,
		"cutoff_long":               cutoffLong,
		"cutoff_prev":               cutoffPrev,
		"status_discovered":         PhaseStatusDiscovered,
		"status_in_progress":        PhaseStatusInProgress,
		"status_passed":             PhaseStatusPassed,
		"status_failed":             PhaseStatusFailed,
		"status_errored":            PhaseStatusErrored,
		"status_skipped":            PhaseStatusSkipped,
		"phase_none":                PhaseNone,
		"entry_phase":               args.EntryPhase,
		"t_healthy":                 NodeTransitionMovedToHealthy,
		"t_breakfix":                NodeTransitionRoutedToBreakfix,
		"t_unhealthy":               NodeTransitionRoutedToUnhealthy,
		"t_phase_started":           NodeTransitionPhaseStarted,
		"node_activity_window_days": NodeActivityWindowDays,
	}
	verified, err := verifiedNodeStateCTE(args.Placement, queryArgs)
	if err != nil {
		return nil, fmt.Errorf("get pipeline overview stats: %w", err)
	}
	query := classifiedNodeStatePhaseCTE + verified + `,
		  pipeline_state AS (
		    SELECT
		      COUNT(*) FILTER (WHERE effective_phase IS NOT NULL AND placed AND node_live) AS in_pipeline_count,
		      COUNT(*) FILTER (WHERE current_phase_status = @status_in_progress AND effective_phase IS NOT NULL AND placed AND node_live) AS in_pipeline_running,
		      COUNT(*) FILTER (WHERE effective_phase IS NOT NULL AND NOT placed AND node_live) AS missing_count
		    FROM verified
		  ),

		  transition_agg AS (
		    SELECT
		      COUNT(*) FILTER (WHERE transition_type = @t_healthy    AND created_at >= @cutoff_short) AS completed_short,
		      COUNT(*) FILTER (WHERE transition_type = @t_healthy    AND created_at >= @cutoff_long)  AS completed_long,
		      -- DISTINCT hostname: these labels read "N nodes", so a node routed to breakfix/unhealthy
		      -- more than once in the window (retry, re-flap, or an upstream recorder re-asserting an
		      -- unchanged condition every tick) must still count once, not once per transition row.
		      COUNT(DISTINCT hostname) FILTER (WHERE transition_type = @t_breakfix   AND created_at >= @cutoff_short) AS breakfix_short,
		      COUNT(DISTINCT hostname) FILTER (WHERE transition_type = @t_breakfix   AND created_at >= @cutoff_long)  AS breakfix_long,
		      COUNT(DISTINCT hostname) FILTER (WHERE transition_type = @t_unhealthy  AND created_at >= @cutoff_short) AS unhealthy_short
		    FROM screentest_pipeline_node_transitions
		    WHERE tenant_uuid     = @tenant_uuid
		      AND script_name     = @script_name
		      AND entrypoint_name = @entrypoint_name
		      AND created_at     >= @cutoff_long
		  ),

		  -- Latest PHASE_STARTED(entry phase) before each MOVED_TO_HEALTHY in the current long window.
		  exits_long AS (
		    SELECT datacenter_node_id, created_at AS completed_at
		    FROM screentest_pipeline_node_transitions
		    WHERE tenant_uuid = @tenant_uuid AND script_name = @script_name AND entrypoint_name = @entrypoint_name
		      AND transition_type = @t_healthy
		      AND created_at >= @cutoff_long
		  ),
		  cycle_long AS (
		    SELECT DISTINCT ON (t.datacenter_node_id, e.completed_at)
		      EXTRACT(EPOCH FROM (e.completed_at - t.created_at)) AS secs
		    FROM exits_long e
		    JOIN screentest_pipeline_node_transitions t
		      ON  t.datacenter_node_id = e.datacenter_node_id
		      AND t.tenant_uuid        = @tenant_uuid
		      AND t.script_name        = @script_name
		      AND t.entrypoint_name    = @entrypoint_name
		      AND t.transition_type    = @t_phase_started
		      AND t.phase              = @entry_phase
		      AND t.created_at         < e.completed_at
		    ORDER BY t.datacenter_node_id, e.completed_at, t.created_at DESC
		  ),

		  -- Same for the prior long window used as the baseline.
		  exits_prev AS (
		    SELECT datacenter_node_id, created_at AS completed_at
		    FROM screentest_pipeline_node_transitions
		    WHERE tenant_uuid = @tenant_uuid AND script_name = @script_name AND entrypoint_name = @entrypoint_name
		      AND transition_type = @t_healthy
		      AND created_at >= @cutoff_prev AND created_at < @cutoff_long
		  ),
		  cycle_prev AS (
		    SELECT DISTINCT ON (t.datacenter_node_id, e.completed_at)
		      EXTRACT(EPOCH FROM (e.completed_at - t.created_at)) AS secs
		    FROM exits_prev e
		    JOIN screentest_pipeline_node_transitions t
		      ON  t.datacenter_node_id = e.datacenter_node_id
		      AND t.tenant_uuid        = @tenant_uuid
		      AND t.script_name        = @script_name
		      AND t.entrypoint_name    = @entrypoint_name
		      AND t.transition_type    = @t_phase_started
		      AND t.phase              = @entry_phase
		      AND t.created_at         < e.completed_at
		    ORDER BY t.datacenter_node_id, e.completed_at, t.created_at DESC
		  )

		SELECT
		  ps.in_pipeline_count,
		  ps.in_pipeline_running,
		  ps.missing_count,
		  ta.completed_short,
		  ta.completed_long,
		  COALESCE((SELECT AVG(secs) FROM cycle_long), 0) AS avg_cycle_seconds,
		  COALESCE((SELECT PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY secs) FROM cycle_long), 0) AS p95_cycle_seconds,
		  COALESCE((SELECT AVG(secs) FROM cycle_prev), 0) AS prev_avg_cycle_seconds,
		  ta.breakfix_short,
		  ta.breakfix_long,
		  ta.unhealthy_short
		FROM pipeline_state ps, transition_agg ta
	`

	type row struct {
		InPipelineCount     int64   `db:"in_pipeline_count"`
		InPipelineRunning   int64   `db:"in_pipeline_running"`
		MissingCount        int64   `db:"missing_count"`
		CompletedShort      int64   `db:"completed_short"`
		CompletedLong       int64   `db:"completed_long"`
		AvgCycleSeconds     float64 `db:"avg_cycle_seconds"`
		P95CycleSeconds     float64 `db:"p95_cycle_seconds"`
		PrevAvgCycleSeconds float64 `db:"prev_avg_cycle_seconds"`
		BreakfixShort       int64   `db:"breakfix_short"`
		BreakfixLong        int64   `db:"breakfix_long"`
		UnhealthyShort      int64   `db:"unhealthy_short"`
	}

	rows, err := db.Query(ctx, query, queryArgs)
	if err != nil {
		return nil, fmt.Errorf("get pipeline overview stats: %w", err)
	}
	defer rows.Close()

	r, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[row])
	if err != nil {
		return nil, fmt.Errorf("get pipeline overview stats: %w", err)
	}

	shortDays := shortWindow.Hours() / 24
	longDays := longWindow.Hours() / 24

	var failureRate float64
	if resolved := r.CompletedShort + r.UnhealthyShort; resolved > 0 {
		failureRate = float64(r.UnhealthyShort) / float64(resolved)
	}

	return &PipelineOverviewStats{
		ShortWindowLabel:  fmt.Sprintf("%d", int(shortWindow.Hours())) + "h",
		LongWindowLabel:   fmt.Sprintf("%d", int(longDays)) + "d",
		RateUnit:          "day",
		InPipelineCount:   r.InPipelineCount,
		InPipelineRunning: r.InPipelineRunning,
		MissingCount:      r.MissingCount,
		ThroughputCount:   r.CompletedShort,
		ThroughputRate:    float64(r.CompletedShort) / shortDays,
		ThroughputAvg:     float64(r.CompletedLong) / longDays,
		FailureRate:       failureRate,
		AvgCycleSeconds:   r.AvgCycleSeconds,
		P95CycleSeconds:   r.P95CycleSeconds,
		PrevCycleSeconds:  r.PrevAvgCycleSeconds,
		BreakfixCount:     r.BreakfixShort,
		BreakfixAvg:       float64(r.BreakfixLong) / longDays,
		UnhealthyCount:    r.UnhealthyShort,
	}, nil
}

// GetHandoffStateInfoArgs names the handoffs to count: a node counts at the
// handoff its last transition recorded delivering it to
type GetHandoffStateInfoArgs struct {
	Scope PipelineScope
	// Bindings are the bound roles' bindings, matched against the binding the
	// transition recorded in to_reservation
	Bindings []string
	// ReleaseTransitions are the transition types of deliveries to release
	// roles: a release binds no placement, so its transition records no
	// to_reservation and only its type says where the node went
	ReleaseTransitions []NodeTransitionType
	// FailureBindings are the bindings of every failure role, routed to or
	// not. A node whose last transition routed it to breakfix or unhealthy at
	// one still counts while placed in any of them, since the destination's
	// owner may move it on to a holding role while it repairs it. Any other
	// delivery, such as a graduation into a binding a failure role shares,
	// checks only its recorded binding
	FailureBindings []string
	// Placement is the check a bound delivery's node must still pass to count,
	// so a node that left drops out instead of counting off its last record.
	// Release deliveries bind no placement and are never checked
	Placement Placement
}

// GetHandoffStateInfo returns the pipeline projection rows whose last transition
// delivered the node to one of args' handoffs, one row per transition type and
// recorded binding
//
// Callers that render live views should still verify the projected identities
// against the current inventory
func GetHandoffStateInfo(ctx context.Context, db pgConn, args GetHandoffStateInfoArgs) ([]HandoffStateInfo, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get handoff state info: %w", err)
	}
	if validateErr := args.Scope.Validate(); validateErr != nil {
		return nil, fmt.Errorf("get handoff state info: %w", validateErr)
	}
	releaseTransitions := make([]string, 0, len(args.ReleaseTransitions))
	for _, transition := range args.ReleaseTransitions {
		releaseTransitions = append(releaseTransitions, string(transition))
	}
	queryArgs := pgx.NamedArgs{
		"tenant_uuid":         tenantUUID,
		"script_name":         args.Scope.ScriptName,
		"entrypoint_name":     args.Scope.EntrypointName,
		"bindings":            args.Bindings,
		"release_transitions": releaseTransitions,
		"failure_bindings":    args.FailureBindings,
		"t_breakfix":          NodeTransitionRoutedToBreakfix,
		"t_unhealthy":         NodeTransitionRoutedToUnhealthy,
	}
	if err = addPlacementArgs(args.Placement, queryArgs); err != nil {
		return nil, fmt.Errorf("get handoff state info: %w", err)
	}
	if len(args.Bindings) == 0 && len(args.ReleaseTransitions) == 0 {
		return []HandoffStateInfo{}, nil
	}
	placedAtRecorded := args.Placement.Predicate.PlacedSQL("ns.hostname", "t.to_reservation")
	placedAtFailure := args.Placement.Predicate.PlacedSQL("ns.hostname", "fb.binding")
	query := `
		SELECT
			t.transition_type::text AS transition_type,
			COALESCE(t.to_reservation, '') AS to_reservation,
			ARRAY_AGG(ns.hostname ORDER BY ns.hostname, ns.datacenter_node_id) AS hostnames,
			ARRAY_AGG(ns.datacenter_node_id ORDER BY ns.hostname, ns.datacenter_node_id) AS datacenter_node_ids
		FROM screentest_pipeline_node_state AS ns
		JOIN screentest_pipeline_node_transitions AS t
			ON t.id = ns.last_transition_id
			AND t.tenant_uuid = ns.tenant_uuid
		WHERE ns.tenant_uuid     = @tenant_uuid
			AND ns.script_name     = @script_name
			AND ns.entrypoint_name = @entrypoint_name
			AND ns.hostname IS NOT NULL
			AND (t.to_reservation = ANY(@bindings::text[])
				OR (t.to_reservation IS NULL AND t.transition_type::text = ANY(@release_transitions::text[])))
			-- a release binds nothing to check; a failure delivery still counts
			-- while the node is placed in any failure binding. The transition type
			-- decides it is a failure delivery, since a graduation role may share
			-- its binding with a failure role
			AND (t.to_reservation IS NULL
				OR ` + placedAtRecorded + `
				OR (t.transition_type IN (@t_breakfix, @t_unhealthy)
					AND t.to_reservation = ANY(@failure_bindings::text[]) AND EXISTS (
					SELECT 1 FROM unnest(@failure_bindings::text[]) AS fb(binding)
					WHERE ` + placedAtFailure + `
				)))
		GROUP BY 1, 2
		ORDER BY 1, 2
	`
	rows, err := db.Query(ctx, query, queryArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to get handoff state info: %w", err)
	}
	defer rows.Close()
	stateInfo, err := pgx.CollectRows(rows, pgx.RowToStructByName[HandoffStateInfo])
	if err != nil {
		return nil, fmt.Errorf("failed to collect handoff state info: %w", err)
	}
	return stateInfo, nil
}

// -----------------------------------------------------------------------------
// Internal helpers
// -----------------------------------------------------------------------------

func pipelineEligibleNodesFilterValidationError(err error) error {
	return fmt.Errorf("%w: %w", ErrPipelineEligibleNodesFilterValidation, err)
}

func pipelineDomainThresholdOverrideValidationError(err error) error {
	return fmt.Errorf("%w: %w", ErrPipelineDomainThresholdOverrideValidation, err)
}

func normalizePipelineDomainThresholdOverridePhases(scope PipelineScope, registered []SpecPhase, phases []PhaseType) ([]PhaseType, []ScopeLevel, error) {
	if len(phases) == 0 {
		return nil, nil, fmt.Errorf("phases are required")
	}
	seen := make(map[PhaseType]bool, len(phases))
	normalized := make([]PhaseType, 0, len(phases))
	levels := make([]ScopeLevel, 0, len(phases))
	for _, raw := range phases {
		phase := NormalizePhaseToken(string(raw))
		if phase == PhaseNone {
			return nil, nil, fmt.Errorf("phase %q is not a launch phase", phase)
		}
		level, err := specPhaseLevel(scope, registered, phase)
		if err != nil {
			return nil, nil, err
		}
		if seen[phase] {
			return nil, nil, fmt.Errorf("phase %q is duplicated", phase)
		}
		seen[phase] = true
		normalized = append(normalized, phase)
		levels = append(levels, level)
	}
	return normalized, levels, nil
}

func phaseStrings(phases []PhaseType) []string {
	values := make([]string, 0, len(phases))
	for _, phase := range phases {
		values = append(values, string(phase))
	}
	return values
}

func scopeLevelStrings(units []ScopeLevel) []string {
	values := make([]string, 0, len(units))
	for _, unit := range units {
		values = append(values, string(unit))
	}
	return values
}

func normalizeStringList(values []string) []string {
	seen := make(map[string]bool, len(values))
	normalized := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		normalized = append(normalized, value)
	}
	return normalized
}

func canonicalizePipelineEligibleNodeFilter(nodeIDFilter string) (string, error) {
	expanded, _, err := ExpandPipelineEligibleNodeFilter(nodeIDFilter)
	if err != nil {
		return "", err
	}
	return slurmutil.ConvertToNodeListSyntax(expanded), nil
}

func mergePipelineEligibleNodeFilters(previousNodeIDFilter string, nodeIDFilter string) (string, error) {
	previousNodeIDFilter = strings.TrimSpace(previousNodeIDFilter)
	var previousNodeIDs []string
	switch previousNodeIDFilter {
	case "", PipelineEligibleNodesFilterNoMatch:
	case PipelineEligibleNodesFilterAllObserved:
		return PipelineEligibleNodesFilterAllObserved, nil
	default:
		var err error
		previousNodeIDs, _, err = ExpandPipelineEligibleNodeFilter(previousNodeIDFilter)
		if err != nil {
			return "", err
		}
	}
	nextNodeIDs, _, err := ExpandPipelineEligibleNodeFilter(nodeIDFilter)
	if err != nil {
		return "", err
	}

	seen := make(map[string]bool, len(previousNodeIDs)+len(nextNodeIDs))
	merged := make([]string, 0, len(previousNodeIDs)+len(nextNodeIDs))
	for _, nodeID := range append(previousNodeIDs, nextNodeIDs...) {
		if seen[nodeID] {
			continue
		}
		seen[nodeID] = true
		merged = append(merged, nodeID)
	}
	return slurmutil.ConvertToNodeListSyntax(merged), nil
}

func pipelineEligibleNodesFilterSelectionMatches(row *PipelineEligibleNodesFilter, currentNodeIDFilter string) bool {
	previousNodeIDFilter, err := NormalizePipelineEligibleNodesFilterForSet(row.NodeIDFilter)
	if err != nil {
		return false
	}
	return previousNodeIDFilter == currentNodeIDFilter
}

// NormalizePipelineEligibleNodesFilterForSet converts user-facing set semantics
// into the persisted filter value. Empty input means an explicit no-match filter;
// "*" means an explicit all-observed filter.
func NormalizePipelineEligibleNodesFilterForSet(nodeIDFilter string) (string, error) {
	filter := strings.TrimSpace(nodeIDFilter)
	switch filter {
	case "":
		return PipelineEligibleNodesFilterNoMatch, nil
	case PipelineEligibleNodesFilterNoMatch, PipelineEligibleNodesFilterAllObserved:
		return filter, nil
	default:
		return canonicalizePipelineEligibleNodeFilter(filter)
	}
}

// NormalizePipelineEligibleNodesFilterForAppend canonicalizes append input while
// rejecting control filters whose semantics only make sense for replacement.
func NormalizePipelineEligibleNodesFilterForAppend(nodeIDFilter string) (string, error) {
	filter := strings.TrimSpace(nodeIDFilter)
	switch filter {
	case "":
		return "", fmt.Errorf("node_id_filter is required")
	case PipelineEligibleNodesFilterNoMatch, PipelineEligibleNodesFilterAllObserved:
		return "", fmt.Errorf("node_id_filter %q is only valid for set", filter)
	default:
		return canonicalizePipelineEligibleNodeFilter(filter)
	}
}

// ExpandPipelineEligibleNodeFilter validates and expands Slurm node-list
// syntax. The bool return reports whether nodeIDFilter used node-list syntax,
// which lets callers distinguish a single literal hostname from a parsed list
func ExpandPipelineEligibleNodeFilter(nodeIDFilter string) ([]string, bool, error) {
	filter := strings.TrimSpace(nodeIDFilter)
	if filter == "" {
		return nil, false, nil
	}
	isNodeListSyntax := strings.ContainsAny(filter, "[],")
	if !isNodeListSyntax {
		return []string{filter}, false, nil
	}

	seq, err := slurmutil.EnumerateNodeList(filter)
	if err != nil {
		return nil, true, err
	}
	var expanded []string
	for nodeID := range seq {
		if len(expanded) == slurmutil.MaxNodeListExpansion {
			return nil, true, &slurmutil.NodeListExpansionError{Limit: slurmutil.MaxNodeListExpansion}
		}
		expanded = append(expanded, nodeID)
	}
	if len(expanded) == 0 {
		return nil, true, fmt.Errorf("node_id_filter expands to zero hostnames")
	}
	return expanded, true, nil
}

// EligibleNodeQuery is how an expanded eligible-node filter queries Slurm
// nodes: a node list matches its names exactly, a lone name as a substring
type EligibleNodeQuery struct {
	Exact     []string
	Substring *slurmutil.NodeListFilter
}

// EligibleQuery is the one place that decides list-versus-lone for the
// expansion ExpandPipelineEligibleNodeFilter returned. An empty expansion
// matches nothing; a substring filter that fails to build is an error, since
// the caller would otherwise read unfiltered
func EligibleQuery(names []string, usedNodeListSyntax bool) (EligibleNodeQuery, error) {
	switch {
	case len(names) == 0:
		// an empty query reads every node, never what an empty list means
		return EligibleNodeQuery{}, fmt.Errorf("eligible-node query has no names; refusing a whole-cluster read")
	case usedNodeListSyntax:
		return EligibleNodeQuery{Exact: names}, nil
	}
	substring, err := slurmutil.NewNodeListFilter(names[0])
	if err != nil {
		return EligibleNodeQuery{}, fmt.Errorf("eligible-node filter %q: %w", names[0], err)
	}
	return EligibleNodeQuery{Substring: substring}, nil
}

func lockPipelineEligibleNodesFilterScope(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) error {
	// append updates read the latest filter row before inserting a replacement
	// row, so serialize updates per tenant and pipeline scope to avoid lost
	// appends from concurrent writers
	lockKey := tenantUUID.String() + ":" + scope.ScriptName + ":" + scope.EntrypointName
	if _, err := db.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended(@lock_key, 0))
	`, pgx.NamedArgs{"lock_key": lockKey}); err != nil {
		return fmt.Errorf("failed to lock eligible node filter scope: %w", err)
	}
	return nil
}

func lockPipelineDomainThresholdOverrideScope(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, domainName string) error {
	// creates invalidate then insert active rows, serializing per domain avoids
	// racing writers that would otherwise fight over the active unique index and
	// gives the later writer a clear chance to supersede the earlier one
	lockKey := tenantUUID.String() + ":" + scope.ScriptName + ":" + scope.EntrypointName + ":" + domainName
	if _, err := db.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended(@lock_key, 0))
	`, pgx.NamedArgs{"lock_key": lockKey}); err != nil {
		return fmt.Errorf("failed to lock domain threshold override scope: %w", err)
	}
	return nil
}

func getLatestPipelineEligibleNodesFilter(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) (*PipelineEligibleNodesFilter, error) {
	rows, err := db.Query(ctx, `
		SELECT id, tenant_uuid, script_name, entrypoint_name, node_id_filter, reason, created_by, created_at, updated_at
		FROM screentest_pipeline_eligible_node_filters
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
		ORDER BY id DESC
		LIMIT 1
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query latest eligible node filter: %w", err)
	}
	defer rows.Close()

	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[PipelineEligibleNodesFilter])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to collect latest eligible node filter: %w", err)
	}
	return &row, nil
}

func insertPipelineEligibleNodesFilter(ctx context.Context, db pgConn, tenantUUID uuid.UUID, createdBy string, scope PipelineScope, nodeIDFilter string, reason string) (*PipelineEligibleNodesFilter, error) {
	rows, err := db.Query(ctx, `
		INSERT INTO screentest_pipeline_eligible_node_filters (
			tenant_uuid, script_name, entrypoint_name, node_id_filter, reason, created_by
		)
		VALUES (
			@tenant_uuid, @script_name, @entrypoint_name, @node_id_filter, @reason, @created_by
		)
		RETURNING id, tenant_uuid, script_name, entrypoint_name, node_id_filter, reason, created_by, created_at, updated_at
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
		"node_id_filter":  nodeIDFilter,
		"reason":          reason,
		"created_by":      createdBy,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to insert eligible node filter: %w", err)
	}
	defer rows.Close()

	row, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[PipelineEligibleNodesFilter])
	if err != nil {
		return nil, fmt.Errorf("failed to collect inserted eligible node filter: %w", err)
	}
	return &row, nil
}

func getActivePipelineDomainThresholdOverrides(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) ([]PipelineDomainThresholdOverride, error) {
	rows, err := db.Query(ctx, `
		SELECT id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND used_at IS NULL
			AND invalidated_at IS NULL
		ORDER BY domain_name ASC, phase ASC, id ASC
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query active domain threshold overrides: %w", err)
	}
	defer rows.Close()

	overrides, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		return nil, fmt.Errorf("failed to collect active domain threshold overrides: %w", err)
	}
	return overrides, nil
}

func getLatestPipelineDomainThresholdOverridesForDomain(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, domainName string) ([]PipelineDomainThresholdOverride, error) {
	rows, err := db.Query(ctx, `
		SELECT DISTINCT ON (phase)
			id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND domain_name = @domain_name
		ORDER BY phase ASC, id DESC
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
		"domain_name":     domainName,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query latest domain threshold overrides: %w", err)
	}
	defer rows.Close()

	overrides, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		return nil, fmt.Errorf("failed to collect latest domain threshold overrides: %w", err)
	}
	return overrides, nil
}

func getPipelineDomainThresholdOverride(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, overrideID int64) (*PipelineDomainThresholdOverride, error) {
	rows, err := db.Query(ctx, `
		SELECT id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
		FROM screentest_pipeline_domain_threshold_overrides
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND id = @override_id
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
		"override_id":     overrideID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query domain threshold override: %w", err)
	}
	defer rows.Close()

	override, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to collect domain threshold override: %w", err)
	}
	return &override, nil
}

func markPipelineDomainThresholdOverridesUsed(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, overrideIDs []int64, usedAt time.Time) ([]PipelineDomainThresholdOverride, error) {
	rows, err := db.Query(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET used_at = @used_at
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND id = ANY(@override_ids::bigint[])
			AND used_at IS NULL
			AND invalidated_at IS NULL
		RETURNING id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
		"override_ids":    overrideIDs,
		"used_at":         usedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to mark domain threshold overrides used: %w", err)
	}
	defer rows.Close()

	overrides, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		return nil, fmt.Errorf("failed to collect used domain threshold overrides: %w", err)
	}
	return overrides, nil
}

type pipelineDomainThresholdOverrideInvalidationMode string

const (
	pipelineDomainThresholdOverrideInvalidationByIDs          pipelineDomainThresholdOverrideInvalidationMode = "ids"
	pipelineDomainThresholdOverrideInvalidationByDomains      pipelineDomainThresholdOverrideInvalidationMode = "domains"
	pipelineDomainThresholdOverrideInvalidationByDomainPhases pipelineDomainThresholdOverrideInvalidationMode = "domain_phases"
)

type pipelineDomainThresholdOverrideInvalidationArgs struct {
	// Each mode uses one selector shape:
	//   - ids: overrideIDs
	//   - domains: domainNames
	//   - domain_phases: domainName + phases
	// Other selector fields are ignored and normalized before query binding so
	// unused ANY(...) clauses never depend on nil-slice SQL behavior.
	mode        pipelineDomainThresholdOverrideInvalidationMode
	scope       PipelineScope
	overrideIDs []int64
	domainNames []string
	domainName  string
	phases      []PhaseType
	// Caller-supplied event time keeps audit rows tied to the decision that
	// invalidated the approval: reset uses ResetAt, supersede uses the new
	// approval CreatedAt, and explicit invalidation uses the caller's review
	// time. DB now() would record write time instead, which is less useful
	// during retries or delayed activity execution.
	invalidatedAt time.Time
	reason        string
}

func invalidatePipelineDomainThresholdOverrides(ctx context.Context, db pgConn, tenantUUID uuid.UUID, args pipelineDomainThresholdOverrideInvalidationArgs) ([]PipelineDomainThresholdOverride, error) {
	overrideIDs := args.overrideIDs
	if overrideIDs == nil {
		overrideIDs = []int64{}
	}
	domainNames := args.domainNames
	if domainNames == nil {
		domainNames = []string{}
	}
	phases := phaseStrings(args.phases)

	rows, err := db.Query(ctx, `
		UPDATE screentest_pipeline_domain_threshold_overrides
		SET invalidated_at = @invalidated_at,
			invalidated_reason = @invalidated_reason
		WHERE tenant_uuid = @tenant_uuid
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND used_at IS NULL
			AND invalidated_at IS NULL
			AND (
				(@mode = @mode_ids AND id = ANY(@override_ids::bigint[]))
				OR (@mode = @mode_domains AND domain_name = ANY(@domain_names::text[]))
				OR (
					@mode = @mode_domain_phases
					AND domain_name = @domain_name
					AND phase::text = ANY(@phases::text[])
				)
			)
		RETURNING id, tenant_uuid, script_name, entrypoint_name, domain_name, phase, scope_level,
			min_nodes, override_reason, created_by, created_at, used_at,
			invalidated_at, invalidated_reason, updated_at
	`, pgx.NamedArgs{
		"tenant_uuid":        tenantUUID,
		"script_name":        args.scope.ScriptName,
		"entrypoint_name":    args.scope.EntrypointName,
		"mode":               string(args.mode),
		"mode_ids":           string(pipelineDomainThresholdOverrideInvalidationByIDs),
		"mode_domains":       string(pipelineDomainThresholdOverrideInvalidationByDomains),
		"mode_domain_phases": string(pipelineDomainThresholdOverrideInvalidationByDomainPhases),
		"override_ids":       overrideIDs,
		"domain_names":       domainNames,
		"domain_name":        args.domainName,
		"phases":             phases,
		"invalidated_at":     args.invalidatedAt,
		"invalidated_reason": args.reason,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to invalidate domain threshold overrides: %w", err)
	}
	defer rows.Close()

	overrides, err := pgx.CollectRows(rows, pgx.RowToStructByName[PipelineDomainThresholdOverride])
	if err != nil {
		return nil, fmt.Errorf("failed to collect invalidated domain threshold overrides: %w", err)
	}
	return overrides, nil
}

func isPipelineRunning(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) (bool, error) {
	// Note: callers must read the active eligible-node filter once at the beginning of
	// a pipeline tick. If they re-read this mutable state later in the same tick,
	// an update made mid-run could make logs and launch decisions hard to reason about
	var running bool
	err := db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM screentest_pipeline_runs AS p
			JOIN script_workflow_runs AS r
				ON r.id = p.script_workflow_run_id
				AND r.tenant_uuid = p.tenant_uuid
			WHERE p.tenant_uuid = @tenant_uuid
				AND p.script_name = @script_name
				AND p.entrypoint_name = @entrypoint_name
				AND r.status = 'RUNNING'
		)
	`, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"script_name":     scope.ScriptName,
		"entrypoint_name": scope.EntrypointName,
	}).Scan(&running)
	if err != nil {
		return false, fmt.Errorf("failed to check running live pipeline: %w", err)
	}
	return running, nil
}

// ErrPipelineScopeRequired is a sentinel (not just a message) so callers on a
// Temporal activity path -- where retryability must be classified from the error
// alone -- can detect this exact case with errors.Is instead of matching on string
// content. Most scope-validating callers are outside Temporal and only check
// err != nil; the sentinel is additive for them.
var ErrPipelineScopeRequired = errors.New("script_name and entrypoint_name are required")

func resolvePipelineScope(ctx context.Context, db pgConn, tenantUUID uuid.UUID, pipelineRunID int64) (PipelineScope, error) {
	var scope PipelineScope
	err := db.QueryRow(ctx, `
		SELECT script_name, entrypoint_name
		FROM screentest_pipeline_runs
		WHERE id = @id AND tenant_uuid = @tenant_uuid
	`, pgx.NamedArgs{
		"id":          pipelineRunID,
		"tenant_uuid": tenantUUID,
	}).Scan(&scope.ScriptName, &scope.EntrypointName)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// %w preserves pgx.ErrNoRows so callers can distinguish "run genuinely
			// doesn't exist" (non-retryable) from any other DB error (retryable).
			return PipelineScope{}, fmt.Errorf("pipeline_run_id=%d not found for tenant: %w", pipelineRunID, pgx.ErrNoRows)
		}
		return PipelineScope{}, fmt.Errorf("failed to resolve pipeline scope (pipeline_run_id=%d): %w", pipelineRunID, err)
	}
	return scope, nil
}

// validateTransitionAndStateFields holds phases to token well-formedness only:
// the engine validated its own spec, and checking against the current spec
// would refuse an in-flight older run's transitions once a phase is removed
func validateTransitionAndStateFields(transitionArgs NodeTransitionArgs, stateArgs NodeStateArgs) error {
	if !transitionArgs.TransitionType.Valid() {
		return fmt.Errorf("invalid transition_type: %q", transitionArgs.TransitionType)
	}
	if !transitionArgs.Phase.Valid() {
		return fmt.Errorf("invalid transition.phase: invalid phase: %q", transitionArgs.Phase)
	}
	if !transitionArgs.ReasonCode.Valid() {
		return fmt.Errorf("invalid transition.reason_code: %q", transitionArgs.ReasonCode)
	}
	if !stateArgs.CurrentPhase.Valid() {
		return fmt.Errorf("invalid state.current_phase: invalid phase: %q", stateArgs.CurrentPhase)
	}
	if !stateArgs.CurrentPhaseStatus.Valid() {
		return fmt.Errorf("invalid state.current_phase_status: %q", stateArgs.CurrentPhaseStatus)
	}
	if !stateArgs.NextStep.Valid() {
		return fmt.Errorf("invalid state.next_step: invalid phase: %q", stateArgs.NextStep)
	}
	return nil
}

// phaseBindingArgs converts phase bindings into parallel arrays for the SQL unnest, skipping
// empty values. Sorted since map iteration order isn't stable.
func phaseBindingArgs(bindings map[PhaseType]string) ([]string, []string) {
	phases := make([]string, 0, len(bindings))
	for phase, binding := range bindings {
		if binding == "" {
			continue
		}
		phases = append(phases, string(phase))
	}
	slices.Sort(phases)

	values := make([]string, 0, len(phases))
	for _, phase := range phases {
		values = append(values, bindings[PhaseType(phase)])
	}
	return phases, values
}

// recordNodeTransition inserts a transition row with two safety properties:
//   - tenant_uuid is sourced from screentest_pipeline_runs via INSERT...SELECT...WHERE rather than
//     from the caller. Every transition is therefore anchored to a real run owned by the caller's
//     tenant; if no such run exists, the SELECT returns zero rows and we surface a cross-tenant
//     error rather than poisoning the log with a mis-anchored transition
//   - on conflict, the existing row is what we want, so a
//     self-reference no-op SET makes RETURNING fire on both paths and the caller gets the same row
//
// Note: writing a transition without updating the node_state projection in the same
// transaction lets the event log and the projection drift
func recordNodeTransition(ctx context.Context, tx pgx.Tx, tenantUUID uuid.UUID, args NodeTransitionArgs) (*NodeTransition, error) {
	// terminal handoff types don't carry a phase semantic, but the conflict key
	// (pipeline_run_id, datacenter_node_id, transition_type, phase) is phase-sensitive
	//
	// without this collapse, a replay from a path that still has the last-known phase
	// in scope would land in a different row than one that already reset to NONE,
	// double-counting handoffs in downstream queries
	switch args.TransitionType {
	case NodeTransitionRoutedToUnhealthy, NodeTransitionMovedToHealthy:
		args.Phase = PhaseNone
	}

	query := `
		INSERT INTO screentest_pipeline_node_transitions (
			tenant_uuid, pipeline_run_id, script_name, entrypoint_name, datacenter_node_id, hostname, domain_name, rack_name,
			transition_type, from_reservation, to_reservation, phase,
			test_workflow_name, screentest_orchestration_id, reason_code, reason
		)
		SELECT
			runs.tenant_uuid, runs.id, runs.script_name, runs.entrypoint_name, @datacenter_node_id, @hostname, @domain_name, @rack_name,
			@transition_type, @from_reservation, @to_reservation, @phase,
			@test_workflow_name, @screentest_orchestration_id, @reason_code, @reason
		FROM screentest_pipeline_runs AS runs
		WHERE runs.id = @pipeline_run_id AND runs.tenant_uuid = @tenant_uuid
		ON CONFLICT (pipeline_run_id, datacenter_node_id, transition_type, phase) DO UPDATE
			SET tenant_uuid = screentest_pipeline_node_transitions.tenant_uuid
		RETURNING id, tenant_uuid, pipeline_run_id, script_name, entrypoint_name, datacenter_node_id, hostname, domain_name, rack_name,
			transition_type, from_reservation, to_reservation, phase, test_workflow_name,
			screentest_orchestration_id, reason_code, reason, created_by, created_at
	`
	rows, err := tx.Query(ctx, query, pgx.NamedArgs{
		"tenant_uuid":                 tenantUUID,
		"pipeline_run_id":             args.PipelineRunID,
		"datacenter_node_id":          args.DatacenterNodeID,
		"hostname":                    args.Hostname,
		"domain_name":                 args.DomainName,
		"rack_name":                   args.RackName,
		"transition_type":             args.TransitionType,
		"from_reservation":            args.FromReservation,
		"to_reservation":              args.ToReservation,
		"phase":                       args.Phase,
		"test_workflow_name":          args.TestWorkflowName,
		"screentest_orchestration_id": args.ScreentestOrchestrationID,
		"reason_code":                 args.ReasonCode,
		"reason":                      args.Reason,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to record node transition (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			args.PipelineRunID, args.DatacenterNodeID, err)
	}
	defer rows.Close()

	transition, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[NodeTransition])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("pipeline_run_id=%d not found for tenant %s (datacenter_node_id=%s)",
				args.PipelineRunID, tenantUUID, args.DatacenterNodeID)
		}
		return nil, fmt.Errorf("failed to collect node transition row (pipeline_run_id=%d, datacenter_node_id=%s): %w",
			args.PipelineRunID, args.DatacenterNodeID, err)
	}

	return &transition, nil
}

// upsertNodeState writes the projection row for a node. updated_at is bumped by
// trg_screentest_pipeline_node_state_updated_at
//
// Note: updating the projection without recording the originating transition in the
// same transaction lets the projection get ahead of the event log, so audits cannot reconstruct how
// a node arrived at its current state
func upsertNodeState(ctx context.Context, tx pgx.Tx, tenantUUID uuid.UUID, args nodeStateUpsertArgs) (*NodeState, error) {
	// the WHERE clause on ON CONFLICT DO UPDATE is the actual safety net:
	//   - tenant_uuid check: prevents a wrong-tenant writer from overwriting another tenant's row
	//   - (last_transition_at, last_transition_id) < (EXCLUDED...) strict tuple comparison: prevents
	//     a Temporal replay of an older transition from rewinding the projection past a newer one,
	//     AND prevents exact-replay (same transition_id) from silently rewriting the projection if
	//     the caller passes a different NodeStateArgs than the original write
	//
	// if WHERE is false, no UPDATE happens, RETURNING gives zero rows, and we fetch + return the
	// current row so callers always see the canonical post-state
	query := `
		INSERT INTO screentest_pipeline_node_state (
			datacenter_node_id, tenant_uuid, script_name, entrypoint_name, hostname, domain_name, rack_name,
			current_phase, current_phase_status, current_test_workflow_name,
			current_screentest_orchestration_id, next_step, last_transition_id, last_transition_at
		) VALUES (
			@datacenter_node_id, @tenant_uuid, @script_name, @entrypoint_name, @hostname, @domain_name, @rack_name,
			@current_phase, @current_phase_status, @current_test_workflow_name,
			@current_screentest_orchestration_id, @next_step, @last_transition_id, @last_transition_at
		)
		ON CONFLICT (datacenter_node_id, script_name, entrypoint_name) DO UPDATE SET
			hostname                            = EXCLUDED.hostname,
			domain_name                         = EXCLUDED.domain_name,
			rack_name                           = EXCLUDED.rack_name,
			current_phase                       = EXCLUDED.current_phase,
			current_phase_status                = EXCLUDED.current_phase_status,
			current_test_workflow_name          = EXCLUDED.current_test_workflow_name,
			current_screentest_orchestration_id = EXCLUDED.current_screentest_orchestration_id,
			next_step                           = EXCLUDED.next_step,
			last_transition_id                  = EXCLUDED.last_transition_id,
			last_transition_at                  = EXCLUDED.last_transition_at
		WHERE screentest_pipeline_node_state.tenant_uuid = EXCLUDED.tenant_uuid
			AND (screentest_pipeline_node_state.last_transition_at, screentest_pipeline_node_state.last_transition_id)
				< (EXCLUDED.last_transition_at, EXCLUDED.last_transition_id)
		RETURNING datacenter_node_id, tenant_uuid, script_name, entrypoint_name, hostname, domain_name, rack_name,
			current_phase, current_phase_status, current_test_workflow_name,
			current_screentest_orchestration_id, next_step, last_transition_id, last_transition_at, updated_at
	`
	rows, err := tx.Query(ctx, query, pgx.NamedArgs{
		"datacenter_node_id":                  args.DatacenterNodeID,
		"tenant_uuid":                         tenantUUID,
		"script_name":                         args.ScriptName,
		"entrypoint_name":                     args.EntrypointName,
		"hostname":                            args.Hostname,
		"domain_name":                         args.DomainName,
		"rack_name":                           args.RackName,
		"current_phase":                       args.CurrentPhase,
		"current_phase_status":                args.CurrentPhaseStatus,
		"current_test_workflow_name":          args.CurrentTestWorkflowName,
		"current_screentest_orchestration_id": args.CurrentScreentestOrchestrationID,
		"next_step":                           args.NextStep,
		"last_transition_id":                  args.LastTransitionID,
		"last_transition_at":                  args.LastTransitionAt,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to upsert node state (datacenter_node_id=%s): %w", args.DatacenterNodeID, err)
	}
	defer rows.Close()

	state, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[NodeState])
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// zero rows means the existing row's tenant differs from ours, the incoming transition is
			// stale, or this is an exact replay (same transition_id), fetch the row so the caller sees
			// the canonical post-state
			return GetNodeState(ctx, tx, args.DatacenterNodeID, PipelineScope{
				ScriptName:     args.ScriptName,
				EntrypointName: args.EntrypointName,
			})
		}
		return nil, fmt.Errorf("failed to collect node state row (datacenter_node_id=%s): %w", args.DatacenterNodeID, err)
	}
	return &state, nil
}

// resolveTenantFromContext extracts the tenant UUID from context, with strict semantics:
// it errors when context has no tenant, and errors when the resolved tenant is the zero UUID
//
// uses the no-default variant (ResolveUUIDFromContext) so a missing tenant never silently falls
// back to DefaultTenantUUID, which would poison anchor rows for every downstream reader
func resolveTenantFromContext(ctx context.Context) (uuid.UUID, error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContext(ctx)
	if tenantUUID == nil {
		return uuid.Nil, fmt.Errorf("tenant_uuid not present in context")
	}
	if *tenantUUID == uuid.Nil {
		return uuid.Nil, fmt.Errorf("tenant_uuid is the zero UUID")
	}
	return *tenantUUID, nil
}
